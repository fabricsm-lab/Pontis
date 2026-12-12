package com.acn.pontis.services.poll;

/*
 * Copyright (c) 2026-2027 Pontis for Apache Karaf
 *
 * This library, Pontis bundle for Apache Karaf and the ServiceNow Common Integration Framework (CIF),
 * is free software ("Licensed Software"); you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License as published by the Free Software Foundation;
 * either version 2.1 of the License, or (at your option) any later version.
 *
 * This library is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
 * including but not limited to, the implied warranty of MERCHANTABILITY, NONINFRINGEMENT,
 * or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public License for more details.
 */

import com.acn.pontis.api.connector.ConnectorCall;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Polling of the inbound asynchronous messages (<code>tmf-poll</code>, D-117): fallback for the external systems
 * without hub or webhook. A message with the setting <code>poll.interval</code> reads, at that interval and through the
 * connector of its profile (<code>http</code> or <code>tmf</code>), the list <code>poll.path</code> with the filter
 * <code>poll.filter</code> (default <code>lastUpdate.gt={since}</code>). Each item, in the order of its
 * <code>poll.timeField</code>, is delivered as an inbound message of that message (deduplication, ordering, IN, ECC
 * input record); the watermark <code>{since}</code> is the time of the last change delivered.
 * <ul>
 * <li>First poll of a message: the watermark is the time of the poll; nothing older is delivered.</li>
 * <li>A failed read keeps the watermark: the next poll reads the same changes again.</li>
 * <li>A failed delivery stops the poll; the watermark moves only past the times whose items were all delivered.
 * Items with the time of the watermark may come again: a <code>dedup_rule</code> drops them.</li>
 * <li>A message no longer polled loses its watermark.</li>
 * </ul>
 */
public final class PollService implements Consumer<AgentConfig>, AutoCloseable
{
	/** Shortest polling interval. */
	public static final long MIN_INTERVAL_MS = 10000;

	private static final Logger log = LoggerFactory.getLogger(PollService.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	/**
	 * Delivery of one item as an inbound message.
	 */
	public interface Delivery
	{
		/**
		 * Deliver an item.
		 *
		 * @param interfaceId profile
		 * @param messageId   message
		 * @param item        item, JSON
		 * @return outcome (<code>accepted</code>, <code>duplicate</code>, <code>outdated</code>)
		 * @throws PlatformException when the item is not delivered
		 */
		String deliver(String interfaceId, String messageId, String item);
	}

	private final Function<String, PontisConnector> connectors;
	private final BiFunction<AgentConfig.Profile, String, ConnectorCall> instanceCalls;
	private final Delivery delivery;
	private final PollStore store;
	private final Clock clock;
	private final ScheduledExecutorService executor;
	private final Map<String, ScheduledFuture<?>> scheduled = new LinkedHashMap<>();
	private final Map<String, Long> intervals = new LinkedHashMap<>();
	private volatile AgentConfig current;

	/**
	 * Create the poller.
	 *
	 * @param connectors    connectors deployed on the node, by name
	 * @param instanceCalls call on the connector instance of a profile (secrets resolved) with a URI
	 * @param delivery      delivery of the items as inbound messages
	 * @param store         watermarks
	 * @param clock         clock
	 */
	public PollService(Function<String, PontisConnector> connectors, BiFunction<AgentConfig.Profile, String, ConnectorCall> instanceCalls,
			Delivery delivery, PollStore store, Clock clock)
	{
		this.connectors = connectors;
		this.instanceCalls = instanceCalls;
		this.delivery = delivery;
		this.store = store;
		this.clock = clock;
		this.executor = Executors.newSingleThreadScheduledExecutor(runnable -> new Thread(runnable, "pontis-tmf-poll"));
	}

	/**
	 * Schedule the polled messages of a new configuration snapshot: new ones start, changed intervals restart, the
	 * others stop and lose their watermark.
	 *
	 * @param snapshot configuration of the agent
	 */
	@Override
	public synchronized void accept(AgentConfig snapshot)
	{
		if (snapshot == null) return;
		Map<String, Long> wanted = load(snapshot);
		for (Iterator<Map.Entry<String, ScheduledFuture<?>>> it = scheduled.entrySet().iterator(); it.hasNext(); )
		{
			Map.Entry<String, ScheduledFuture<?>> entry = it.next();
			if (wanted.get(entry.getKey()) != null && wanted.get(entry.getKey()).equals(intervals.get(entry.getKey()))) continue;
			entry.getValue().cancel(false);
			intervals.remove(entry.getKey());
			it.remove();
		}
		for (Map.Entry<String, Long> entry : wanted.entrySet())
		{
			if (scheduled.containsKey(entry.getKey())) continue;
			String key = entry.getKey();
			scheduled.put(key, executor.scheduleWithFixedDelay(() -> safePoll(key), 0, entry.getValue(), TimeUnit.MILLISECONDS));
			intervals.put(key, entry.getValue());
			log.info("{}: polling every {} s", key, entry.getValue() / 1000);
		}
	}

	/**
	 * Take a configuration snapshot without scheduling: the watermarks of the messages no longer polled are removed.
	 *
	 * @param snapshot configuration of the agent
	 * @return interval in ms by <code>&lt;interface_id&gt;.&lt;message_id&gt;</code> of the polled messages
	 */
	synchronized Map<String, Long> load(AgentConfig snapshot)
	{
		current = snapshot;
		Map<String, Long> wanted = new LinkedHashMap<>();
		for (AgentConfig.Profile profile : snapshot.profiles().values())
		{
			for (AgentConfig.Message message : profile.messages())
			{
				Long interval = interval(profile, message);
				if (interval != null) wanted.put(key(profile, message), interval);
			}
		}
		for (String key : store.keys())
		{
			if (!wanted.containsKey(key))
			{
				store.remove(key);
				log.info("{}: polling stopped", key);
			}
		}
		return wanted;
	}

	/**
	 * Stop the polling; the watermarks stay.
	 */
	@Override
	public synchronized void close()
	{
		executor.shutdownNow();
		try
		{
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
		}
		scheduled.clear();
		intervals.clear();
	}

	/**
	 * Get the polled messages and their watermark, for the console.
	 *
	 * @return watermark by <code>&lt;interface_id&gt;.&lt;message_id&gt;</code>
	 */
	public synchronized Map<String, String> state()
	{
		Map<String, String> state = new LinkedHashMap<>();
		for (String key : scheduled.keySet())
		{
			String watermark = store.get(key);
			state.put(key, "every " + intervals.get(key) / 1000 + " s, since " + (watermark != null ? watermark : "-"));
		}
		return state;
	}

	private void safePoll(String key)
	{
		try
		{
			poll(key);
		}
		catch (ConnectorException e)
		{
			log.error("{}: poll failed: {} {}", key, e.getCode(), Masking.mask(e.getMessage()));
		}
		catch (PlatformException e)
		{
			log.error("{}: poll failed: {} {}", key, e.getCode().code(), Masking.mask(e.getMessage()));
		}
		catch (RuntimeException | LinkageError e)
		{
			// anything thrown out of here would cancel the schedule of the message without a trace
			log.error("{}: poll failed: {} {}", key, e.getClass().getName(), Masking.mask(String.valueOf(e.getMessage())));
		}
	}

	/**
	 * Run one poll of a message, on the calling thread.
	 *
	 * @param key <code>&lt;interface_id&gt;.&lt;message_id&gt;</code>
	 * @return number of items delivered
	 */
	public int poll(String key)
	{
		AgentConfig snapshot = current;
		int dot = key.indexOf('.');
		AgentConfig.Profile profile = snapshot != null ? snapshot.profile(key.substring(0, dot)) : null;
		AgentConfig.Message message = profile != null ? profile.message(key.substring(dot + 1)) : null;
		if (profile == null || message == null || profile.connector() == null) return 0;
		if (profile.paused())
		{
			log.debug("{}: profile paused, no poll", key);
			return 0;
		}

		String since = store.get(key);
		if (since == null)
		{
			// first poll: changes from now on
			store.put(key, clock.instant().toString());
			log.info("{}: polling starts, changes since {}", key, store.get(key));
			return 0;
		}

		Map<String, String> settings = settings(message);
		String path = settings.get(HttpConnector.POLL_PATH);
		if (path == null || path.isEmpty()) throw new PlatformException(PlatformException.Code.CIF_400, "poll", HttpConnector.POLL_PATH + " is missing");
		String filter = settings.getOrDefault(HttpConnector.POLL_FILTER, "lastUpdate.gt={since}");
		String timeField = settings.getOrDefault(HttpConnector.POLL_TIME_FIELD, "lastUpdate");
		String query = filter.replace("{since}", URLEncoder.encode(since, StandardCharsets.UTF_8));
		String uri = query.isEmpty() ? path : path + (path.contains("?") ? "&" : "?") + query;

		PontisConnector connector = connectors.apply(profile.connector().connector());
		if (connector == null)
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "connector", "connector " + profile.connector().connector() + " not deployed on this node");
		}
		ConnectorCall instance = instanceCalls.apply(profile, uri);
		Map<String, String> callSettings = new LinkedHashMap<>(settings);
		callSettings.put(PontisConnector.POLL_SINCE, since);
		ConnectorCall call = new ConnectorCall(instance.interfaceId(), "poll", message.messageId(), "GetEntryList", uri, instance.settings(),
				instance.secretSettings(), callSettings, Map.of(), null, null, instance.timeout(), instance.trustCertificate(), instance.clientCertAlias(),
				List.of());
		ConnectorResult result = connector.execute(call);
		if (!result.success())
		{
			throw new ConnectorException(result.failure() != null ? result.failure().getCode() : "CIF-502", "poll",
					result.failure() != null ? result.failure().getMessage() : "HTTP " + result.status(), true);
		}

		List<Item> items = items(result.body(), settings.get("paging.itemsPath"), timeField);
		items.sort(Item::compare);
		int delivered = 0;
		String watermark = since;
		for (int i = 0; i < items.size(); i++)
		{
			Item item = items.get(i);
			try
			{
				String outcome = delivery.deliver(profile.interfaceId(), message.messageId(), item.json);
				delivered++;
				polled(connector, call, key, item, outcome);
			}
			catch (PlatformException e)
			{
				// refused for good: the connector may put the item aside (e.g. a file to its error directory)
				if (e.getCode().code().startsWith("CIF-4")) polled(connector, call, key, item, PontisConnector.REFUSED);
				// the times before the failed item are complete: the next poll starts there
				log.error("{}: item {} of {} not delivered, next poll goes on from {}: {} {}", key, i + 1, items.size(),
						watermark, e.getCode().code(), Masking.mask(e.getMessage()));
				break;
			}
			boolean complete = i + 1 == items.size() || items.get(i + 1).compare(item) > 0;
			if (complete) watermark = item.raw;
		}
		store.put(key, watermark);
		if (!items.isEmpty()) log.info("{}: {} of {} changes delivered, since {}", key, delivered, items.size(), watermark);
		return delivered;
	}

	/**
	 * Tell the connector the outcome of an item; a failure there leaves the item for the next poll (delivered again:
	 * a duplicate).
	 */
	private static void polled(PontisConnector connector, ConnectorCall call, String key, Item item, String outcome)
	{
		try
		{
			connector.polled(call, item.json, outcome == null ? PontisConnector.ACCEPTED : outcome);
		}
		catch (RuntimeException e)
		{
			log.warn("{}: outcome {} of an item not taken by the connector: {}", key, outcome, Masking.mask(String.valueOf(e.getMessage())));
		}
	}

	private static Long interval(AgentConfig.Profile profile, AgentConfig.Message message)
	{
		if (!"inbound".equals(message.direction()) || "sync".equalsIgnoreCase(message.execution())) return null;
		String value = settings(message).get(HttpConnector.POLL_INTERVAL);
		if (value == null || value.trim().isEmpty()) return null;
		try
		{
			return Math.max(MIN_INTERVAL_MS, PontisConfig.parseMillis(value.trim(), TimeUnit.SECONDS));
		}
		catch (IllegalArgumentException e)
		{
			log.error("{}.{}: {} not valid ({}), no polling", profile.interfaceId(), message.messageId(), HttpConnector.POLL_INTERVAL, value);
			return null;
		}
	}

	private static String key(AgentConfig.Profile profile, AgentConfig.Message message)
	{
		return profile.interfaceId() + "." + message.messageId();
	}

	private static Map<String, String> settings(AgentConfig.Message message)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		if (message.connectorSettings() == null || message.connectorSettings().isEmpty()) return settings;
		try
		{
			JsonNode node = MAPPER.readTree(message.connectorSettings());
			if (node == null || !node.isObject()) return settings;
			node.fields().forEachRemaining(field ->
			{
				if (field.getValue().isValueNode() && !field.getValue().isNull()) settings.put(field.getKey(), field.getValue().asText());
			});
		}
		catch (JsonProcessingException e)
		{
			log.warn("{}: connector settings of the message are not JSON", message.messageId());
		}
		return settings;
	}

	/**
	 * One item of the list with its time: an instant when every item has an ISO-8601 time, else the text.
	 */
	private static final class Item
	{
		private final String json;
		private final String raw;
		private final Instant instant;
		private Comparable<?> time;

		private Item(String json, String raw)
		{
			this.json = json;
			this.raw = raw;
			Instant parsed;
			try
			{
				parsed = OffsetDateTime.parse(raw).toInstant();
			}
			catch (DateTimeParseException e)
			{
				parsed = null;
			}
			this.instant = parsed;
		}

		@SuppressWarnings({"unchecked", "rawtypes"})
		private int compare(Item other)
		{
			return ((Comparable) time).compareTo(other.time);
		}
	}

	/**
	 * Items of the answer: the answer itself when it is an array, else the array at <code>paging.itemsPath</code>.
	 */
	static List<Item> items(String body, String itemsPath, String timeField)
	{
		JsonNode root;
		try
		{
			root = body == null || body.isEmpty() ? MAPPER.createArrayNode() : MAPPER.readTree(body);
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-502", "poll", "the list is not JSON", false);
		}
		JsonNode list = root;
		if (!root.isArray() && itemsPath != null && !itemsPath.isEmpty())
		{
			for (String step : itemsPath.split("\\."))
			{
				list = list != null ? list.get(step) : null;
			}
		}
		if (list == null || !list.isArray()) throw new ConnectorException("CIF-502", "poll", "the answer has no list of items", false);

		List<Item> items = new ArrayList<>();
		boolean instants = true;
		for (JsonNode node : list)
		{
			JsonNode time = node.get(timeField);
			if (time == null || time.isNull() || time.asText("").isEmpty())
			{
				throw new ConnectorException("CIF-400", "poll", "an item has no " + timeField + " (" + HttpConnector.POLL_TIME_FIELD + ")", false);
			}
			Item item = new Item(node.toString(), time.asText());
			instants &= item.instant != null;
			items.add(item);
		}
		// mixed or unknown formats: the texts are compared
		for (Item item : items)
		{
			item.time = instants ? item.instant : item.raw;
		}
		return items;
	}
}

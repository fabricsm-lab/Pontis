package com.acn.pontis.connector.salesforce;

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
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Streaming API subscriptions of the salesforce connector (D-128): Change Data Capture (<code>/data/...</code>) and
 * Platform Events (<code>/event/...</code>) read with CometD (Bayeux long polling) on the transport of the http
 * connector, without a CometD or gRPC library. An inbound message with <code>sf.operation = stream</code>,
 * <code>poll.interval</code> and the channel in <code>poll.path</code> has one subscriber: a thread that keeps the
 * Bayeux session (handshake, subscribe, connect) and puts the events it receives in a buffer, in their order. A poll
 * of the message takes the events of the buffer as items; an event leaves the buffer, and its <code>replayId</code> is
 * saved in the replay file of the bundle, once the poll service reports its outcome.
 * <ul>
 * <li>Subscription from the last event received (after a lost session), else the last one delivered (after a
 * restart), else <code>sf.replay</code>: <code>new</code> (-1, default) or <code>retained</code> (-2, every event
 * kept by Salesforce, 72 hours).</li>
 * <li>A saved replayId no longer retained: subscription with -2 and a warning; events may come twice, a
 * <code>dedup_rule</code> removes them.</li>
 * <li>Full buffer (10 x <code>sf.maxEvents</code>): the subscriber stops reading, its session expires and it
 * subscribes again from the last event received once the buffer has room.</li>
 * <li>No poll for 10 minutes: the subscriber stops (the message is no longer polled).</li>
 * </ul>
 * Event payloads, cookies and tokens are never logged.
 */
final class Streaming
{
	static final String REPLAY = "sf.replay";
	static final String MAX_EVENTS = "sf.maxEvents";

	private static final Logger log = LoggerFactory.getLogger(Streaming.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern CHANNEL = Pattern.compile("/(data|event)/[A-Za-z][A-Za-z0-9_]*");
	private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(130);
	private static final long IDLE_MS = 600000;
	private static final long FULL_MS = 30000;
	private static final long MAX_BACKOFF_MS = 60000;

	private final PontisConnector http;
	private final ReplayStore replays;
	private final Map<String, Subscriber> subscribers = new ConcurrentHashMap<>();

	/**
	 * Create the subscriptions of a connector.
	 *
	 * @param http       transport
	 * @param replayFile file of the saved replayIds, null to keep them in memory only
	 */
	Streaming(PontisConnector http, Path replayFile)
	{
		this.http = http;
		this.replays = new ReplayStore(replayFile);
	}

	/**
	 * Take the events received for the polled channel of the message, oldest first, at most <code>sf.maxEvents</code>;
	 * starts the subscriber at the first poll.
	 *
	 * @param call GetEntryList call of the poll
	 * @return JSON array of the events
	 */
	ConnectorResult poll(ConnectorCall call)
	{
		String channel = channel(call.messageSetting(SalesforceConnector.POLL_PATH, null));
		int max = maxEvents(call);
		replay(call);
		String key = key(call, channel);
		Subscriber subscriber = subscribers.computeIfAbsent(key, k -> new Subscriber(k, channel));
		subscriber.call = call;
		subscriber.lastPoll = System.currentTimeMillis();
		subscriber.limit = Math.max(1000, max * 10);
		subscriber.start();
		ArrayNode items = subscriber.pending(max);
		ConnectorException failure = subscriber.failure;
		if (items.isEmpty() && failure != null) throw failure;
		return ConnectorResult.ok(200, Map.of(), items.toString(), "application/json");
	}

	/**
	 * Remove a delivered (or refused) event from the buffer and save its replayId.
	 *
	 * @param call    GetEntryList call of the poll
	 * @param item    item, as returned by the poll
	 * @param outcome outcome
	 */
	void polled(ConnectorCall call, String item, String outcome)
	{
		JsonNode node;
		try
		{
			node = MAPPER.readTree(item);
		}
		catch (JsonProcessingException e)
		{
			return;
		}
		String channel = node.path("channel").asText("");
		long replayId = node.path("replayId").asLong(Long.MIN_VALUE);
		if (replayId == Long.MIN_VALUE) return;
		String key = key(call, channel);
		if (PontisConnector.REFUSED.equals(outcome))
		{
			log.warn("Salesforce stream {}: event {} refused by Pontis, not read again", key, replayId);
		}
		Subscriber subscriber = subscribers.get(key);
		if (subscriber != null) subscriber.acknowledge(replayId);
		replays.put(key, replayId);
	}

	/**
	 * Stop every subscriber; the saved replayIds stay.
	 */
	void close()
	{
		for (Subscriber subscriber : subscribers.values())
		{
			subscriber.stop();
		}
		subscribers.clear();
	}

	/**
	 * Get the state of the subscribers, for the tests and the logs.
	 *
	 * @return state by key
	 */
	Map<String, String> state()
	{
		Map<String, String> state = new LinkedHashMap<>();
		for (Map.Entry<String, Subscriber> entry : subscribers.entrySet())
		{
			state.put(entry.getKey(), entry.getValue().state());
		}
		return state;
	}

	static String channel(String value)
	{
		if (value == null || !CHANNEL.matcher(value.trim()).matches())
		{
			throw SalesforceConnector.config(SalesforceConnector.POLL_PATH + " must be a channel, e.g. /data/CaseChangeEvent, /data/ChangeEvents or /event/Order_Placed__e");
		}
		return value.trim();
	}

	private static int maxEvents(ConnectorCall call)
	{
		String value = call.messageSetting(MAX_EVENTS, "500");
		try
		{
			int max = Integer.parseInt(value.trim());
			if (max >= 1 && max <= 2000) return max;
		}
		catch (NumberFormatException e)
		{
			// refused below
		}
		throw SalesforceConnector.config(MAX_EVENTS + " must be a number from 1 to 2000");
	}

	private static long replay(ConnectorCall call)
	{
		String value = call.messageSetting(REPLAY, "new").trim();
		if ("new".equals(value)) return -1;
		if ("retained".equals(value)) return -2;
		throw SalesforceConnector.config(REPLAY + " must be new or retained");
	}

	private static String key(ConnectorCall call, String channel)
	{
		return call.interfaceId() + "." + call.messageId() + "|" + channel + "|" + call.setting("outbound.host", "");
	}

	private static String errorCode(String error)
	{
		if (error.startsWith("401::")) return "CIF-401";
		if (error.startsWith("403::")) return "CIF-403";
		if (error.startsWith("400::") || error.startsWith("404::")) return "CIF-400";
		return "CIF-502";
	}

	/**
	 * One subscription: the Bayeux session, the reader thread and the events received, not delivered yet.
	 */
	private final class Subscriber implements Runnable
	{
		private final String key;
		private final String channel;
		private final Deque<Event> buffer = new ArrayDeque<>();
		private final Map<String, String> cookies = new LinkedHashMap<>();
		private volatile ConnectorCall call;
		private volatile long lastPoll;
		private volatile int limit = 5000;
		private volatile ConnectorException failure;
		private volatile boolean running;
		private Thread thread;
		private String clientId;
		private Long lastReceived;
		private boolean replayRefused;
		private Instant lastTime = Instant.EPOCH;

		private Subscriber(String key, String channel)
		{
			this.key = key;
			this.channel = channel;
		}

		private synchronized void start()
		{
			if (running) return;
			running = true;
			thread = new Thread(this, "pontis-salesforce-" + call.interfaceId() + "-" + call.messageId());
			thread.setDaemon(true);
			thread.start();
		}

		private void stop()
		{
			running = false;
			Thread reader;
			synchronized (this)
			{
				reader = thread;
			}
			if (reader != null) reader.interrupt();
		}

		private String state()
		{
			synchronized (buffer)
			{
				return (running ? "subscribed" : "stopped") + ", " + buffer.size() + " events" + (failure != null ? ", " + failure.getCode() : "");
			}
		}

		@Override
		public void run()
		{
			long backoff = 0;
			long fullSince = 0;
			log.info("Salesforce stream {}: subscriber started", key);
			while (running)
			{
				try
				{
					if (System.currentTimeMillis() - lastPoll > IDLE_MS)
					{
						log.info("Salesforce stream {}: no poll for 10 minutes, subscriber stopped", key);
						break;
					}
					if (size() >= limit)
					{
						// full: the session is left to expire, the subscription goes on later from the last event received
						if (fullSince == 0) fullSince = System.currentTimeMillis();
						if (clientId != null && System.currentTimeMillis() - fullSince > FULL_MS)
						{
							log.warn("Salesforce stream {}: {} events not delivered yet, reading paused", key, size());
							disconnect();
						}
						Thread.sleep(1000);
						continue;
					}
					fullSince = 0;
					if (clientId == null)
					{
						handshake();
						subscribe();
					}
					long interval = connect();
					failure = null;
					backoff = 0;
					if (interval > 0) Thread.sleep(interval);
				}
				catch (InterruptedException e)
				{
					Thread.currentThread().interrupt();
					break;
				}
				catch (ConnectorException e)
				{
					clientId = null;
					backoff = Math.min(MAX_BACKOFF_MS, Math.max(5000, backoff * 2));
					if (failure == null || !failure.getCode().equals(e.getCode()))
					{
						log.warn("Salesforce stream {}: {} {}, again in {} s", key, e.getCode(), e.getMessage(), backoff / 1000);
					}
					failure = e;
					if (!pause(backoff)) break;
				}
				catch (RuntimeException e)
				{
					clientId = null;
					backoff = Math.min(MAX_BACKOFF_MS, Math.max(5000, backoff * 2));
					log.warn("Salesforce stream {}: {}, again in {} s", key, e.getClass().getSimpleName(), backoff / 1000);
					failure = new ConnectorException("CIF-502", "salesforce", "stream " + channel + ": " + e.getClass().getSimpleName(), true);
					if (!pause(backoff)) break;
				}
			}
			running = false;
			if (clientId != null) disconnect();
			subscribers.remove(key, this);
		}

		private boolean pause(long ms)
		{
			try
			{
				Thread.sleep(ms);
				return running;
			}
			catch (InterruptedException e)
			{
				Thread.currentThread().interrupt();
				return false;
			}
		}

		private void handshake()
		{
			ObjectNode message = MAPPER.createObjectNode();
			message.put("channel", "/meta/handshake");
			message.put("version", "1.0");
			message.put("minimumVersion", "1.0");
			message.putArray("supportedConnectionTypes").add("long-polling");
			message.putObject("ext").put("replay", true);
			cookies.clear();
			JsonNode answer = meta(send(message, call.timeout()), "/meta/handshake");
			if (!answer.path("successful").asBoolean(false) || answer.path("clientId").asText("").isEmpty()) throw refused("handshake", answer);
			clientId = answer.path("clientId").asText();
		}

		private void subscribe()
		{
			long from = from();
			JsonNode answer = subscribe(from);
			String error = answer.path("error").asText("");
			if (!answer.path("successful").asBoolean(false) && from >= 0 && error.toLowerCase().contains("replayid"))
			{
				// the replayId is no longer retained: every retained event, a dedup_rule removes the ones delivered
				log.warn("Salesforce stream {}: replayId {} no longer retained, subscribing to every retained event", key, from);
				synchronized (buffer)
				{
					buffer.clear();
				}
				lastReceived = null;
				replayRefused = true;
				answer = subscribe(-2);
			}
			if (!answer.path("successful").asBoolean(false)) throw refused("subscribe", answer);
			log.info("Salesforce stream {}: subscribed from replayId {}", key, replayRefused ? -2 : from);
			replayRefused = false;
		}

		private JsonNode subscribe(long from)
		{
			ObjectNode message = MAPPER.createObjectNode();
			message.put("channel", "/meta/subscribe");
			message.put("clientId", clientId);
			message.put("subscription", channel);
			message.putObject("ext").putObject("replay").put(channel, from);
			return meta(send(message, call.timeout()), "/meta/subscribe");
		}

		private long from()
		{
			if (replayRefused) return -2;
			if (lastReceived != null) return lastReceived;
			Long saved = replays.get(key);
			return saved != null ? saved : replay(call);
		}

		/**
		 * One long poll; the events go to the buffer.
		 *
		 * @return interval advised before the next connect, ms
		 */
		private long connect()
		{
			ObjectNode message = MAPPER.createObjectNode();
			message.put("channel", "/meta/connect");
			message.put("clientId", clientId);
			message.put("connectionType", "long-polling");
			JsonNode messages = send(message, CONNECT_TIMEOUT);
			for (JsonNode event : messages)
			{
				if (channel.equals(event.path("channel").asText()) && event.has("data")) add(event.path("data"));
			}
			JsonNode answer = meta(messages, "/meta/connect");
			if (answer.path("successful").asBoolean(false)) return answer.path("advice").path("interval").asLong(0);
			String reconnect = answer.path("advice").path("reconnect").asText("handshake");
			if ("none".equals(reconnect)) throw refused("connect", answer);
			// unknown client (session expired): new handshake, subscription from the last event received
			log.info("Salesforce stream {}: session ended ({}), new handshake", key, answer.path("error").asText("-"));
			clientId = null;
			return 0;
		}

		private void disconnect()
		{
			ObjectNode message = MAPPER.createObjectNode();
			message.put("channel", "/meta/disconnect");
			message.put("clientId", clientId);
			clientId = null;
			try
			{
				send(message, Duration.ofSeconds(10));
			}
			catch (RuntimeException e)
			{
				log.debug("Salesforce stream {}: disconnect failed", key);
			}
		}

		private void add(JsonNode data)
		{
			JsonNode payload = data.path("payload");
			long replayId = data.path("event").path("replayId").asLong(Long.MIN_VALUE);
			if (replayId == Long.MIN_VALUE) return;
			ObjectNode item = MAPPER.createObjectNode();
			item.put("channel", channel);
			item.put("replayId", replayId);
			JsonNode header = payload.path("ChangeEventHeader");
			Instant time = time(data, payload, header);
			// never older than the event before it: the poll service orders the items by their time
			if (time.isBefore(lastTime)) time = lastTime;
			lastTime = time;
			item.put("lastUpdate", time.toString());
			if (header.isObject())
			{
				item.put("entityName", header.path("entityName").asText(null));
				item.put("changeType", header.path("changeType").asText(null));
				item.set("recordIds", header.path("recordIds"));
			}
			if (data.has("schema")) item.put("schema", data.path("schema").asText());
			item.set("payload", payload);
			synchronized (buffer)
			{
				buffer.addLast(new Event(replayId, item));
			}
			lastReceived = replayId;
		}

		private Instant time(JsonNode data, JsonNode payload, JsonNode header)
		{
			for (String value : new String[] {data.path("event").path("createdDate").asText(null), payload.path("CreatedDate").asText(null)})
			{
				if (value == null) continue;
				try
				{
					return OffsetDateTime.parse(value.replaceAll("([+-][0-9]{2})([0-9]{2})$", "$1:$2")).toInstant();
				}
				catch (DateTimeParseException e)
				{
					// next one
				}
			}
			if (header.path("commitTimestamp").isNumber()) return Instant.ofEpochMilli(header.path("commitTimestamp").asLong());
			return Instant.now();
		}

		private int size()
		{
			synchronized (buffer)
			{
				return buffer.size();
			}
		}

		private ArrayNode pending(int max)
		{
			ArrayNode items = MAPPER.createArrayNode();
			synchronized (buffer)
			{
				for (Event event : buffer)
				{
					if (items.size() >= max) break;
					items.add(event.item);
				}
			}
			return items;
		}

		private void acknowledge(long replayId)
		{
			synchronized (buffer)
			{
				boolean present = false;
				for (Event event : buffer)
				{
					if (event.replayId == replayId)
					{
						present = true;
						break;
					}
				}
				while (present && !buffer.isEmpty())
				{
					if (buffer.removeFirst().replayId == replayId) break;
				}
			}
		}

		/**
		 * One Bayeux request: POST of the message to <code>cometd/&lt;version&gt;</code> with the cookies of the session
		 * (load balancer affinity); the http transport adds the OAuth2 token.
		 */
		private JsonNode send(ObjectNode message, Duration timeout)
		{
			ConnectorCall base = call;
			ArrayNode messages = MAPPER.createArrayNode().add(message);
			Map<String, String> settings = new LinkedHashMap<>(base.messageSettings());
			settings.put("method", "POST");
			settings.put("paging.type", "none");
			Map<String, String> headers = new LinkedHashMap<>();
			headers.put("Accept", "application/json");
			if (!cookies.isEmpty())
			{
				List<String> pairs = new ArrayList<>();
				for (Map.Entry<String, String> cookie : cookies.entrySet())
				{
					pairs.add(cookie.getKey() + "=" + cookie.getValue());
				}
				headers.put("Cookie", String.join("; ", pairs));
			}
			String version = SalesforceConnector.apiVersion(base).substring(1);
			ConnectorCall bayeux = new ConnectorCall(base.interfaceId(), "stream", base.messageId(), "CreateEntry", "cometd/" + version, base.settings(),
					base.secretSettings(), settings, headers, messages.toString(), "application/json", timeout, base.trustCertificate(),
					base.clientCertAlias(), List.of());
			ConnectorResult answer = http.execute(bayeux);
			for (Map.Entry<String, String> header : answer.headers().entrySet())
			{
				if (!"Set-Cookie".equalsIgnoreCase(header.getKey())) continue;
				for (String line : header.getValue().split("\\n"))
				{
					String pair = line.split(";", 2)[0];
					int equals = pair.indexOf('=');
					if (equals > 0) cookies.put(pair.substring(0, equals).trim(), pair.substring(equals + 1).trim());
				}
			}
			if (!answer.success())
			{
				ConnectorException fault = answer.failure();
				throw fault != null ? fault : new ConnectorException("CIF-502", "salesforce", "stream " + channel + ": HTTP " + answer.status(), true);
			}
			try
			{
				JsonNode body = MAPPER.readTree(answer.body() != null && !answer.body().isEmpty() ? answer.body() : "[]");
				return body.isArray() ? body : MAPPER.createArrayNode().add(body);
			}
			catch (JsonProcessingException e)
			{
				throw new ConnectorException("CIF-502", "salesforce", "stream " + channel + ": the answer is not Bayeux JSON", true);
			}
		}

		private JsonNode meta(JsonNode messages, String metaChannel)
		{
			for (JsonNode message : messages)
			{
				if (metaChannel.equals(message.path("channel").asText())) return message;
			}
			throw new ConnectorException("CIF-502", "salesforce", "stream " + channel + ": no answer to " + metaChannel, true);
		}

		private ConnectorException refused(String step, JsonNode answer)
		{
			String error = answer.path("error").asText("");
			return new ConnectorException(errorCode(error), "salesforce", "stream " + channel + ": " + step + " refused" + (error.isEmpty() ? "" : " (" + error + ")"),
					!error.startsWith("403::") && !error.startsWith("400::"));
		}
	}

	/** An event received, not delivered yet. */
	private static final class Event
	{
		private final long replayId;
		private final ObjectNode item;

		private Event(long replayId, ObjectNode item)
		{
			this.replayId = replayId;
			this.item = item;
		}
	}

	/**
	 * The replayId of the last event delivered by subscription, in a properties file of the bundle data area, written
	 * whole (temporary file, then rename) at each change.
	 */
	static final class ReplayStore
	{
		private final Path file;
		private final Properties values = new Properties();

		ReplayStore(Path file)
		{
			this.file = file;
			if (file != null && Files.exists(file))
			{
				try (InputStream in = Files.newInputStream(file))
				{
					values.load(in);
				}
				catch (IOException e)
				{
					log.warn("Salesforce replay file {} not readable: subscriptions start from sf.replay", file);
				}
			}
		}

		synchronized Long get(String key)
		{
			String value = values.getProperty(key);
			try
			{
				return value != null ? Long.valueOf(value) : null;
			}
			catch (NumberFormatException e)
			{
				return null;
			}
		}

		synchronized void put(String key, long replayId)
		{
			if (String.valueOf(replayId).equals(values.getProperty(key))) return;
			values.setProperty(key, String.valueOf(replayId));
			if (file == null) return;
			try
			{
				Files.createDirectories(file.getParent());
				Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
				try (OutputStream out = Files.newOutputStream(temporary))
				{
					values.store(out, "replayId of the last event delivered, by subscription");
				}
				Files.move(temporary, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			}
			catch (IOException e)
			{
				log.warn("Salesforce replay file {} not written: {}", file, e.getClass().getSimpleName());
			}
		}
	}
}

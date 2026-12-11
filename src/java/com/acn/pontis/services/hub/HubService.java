package com.acn.pontis.services.hub;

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
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.connector.tmf.TmfConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Hub manager of the node (<code>tmf-hub</code>, D-59, D-113): keeps one subscription per profile of the
 * <code>tmf</code> connector at the hub of the external system, for the event types (<code>hub_event_type</code>)
 * of its active inbound messages. Run after each configuration load (start and refresh), on its own thread:
 * <ul>
 * <li>no subscription yet, or another callback, hub, event types or query: the old one is removed, a new one is
 * registered with the callback <code>{listen.publicUrl}{listen.context}/receive/{interfaceId}?hubToken=...</code>
 * and a new hub token (D-114, D-115);</li>
 * <li>same subscription: checked at the hub, registered again when the hub lost it;</li>
 * <li>no event type any more, or a profile no longer active on the node: the subscription is removed.</li>
 * </ul>
 * The id of the subscription is written to <code>hub_subscription</code> of the connector instance in CIF. A failure
 * is logged and the next load tries again.
 */
public final class HubService implements Consumer<AgentConfig>, AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(HubService.class);

	private final Supplier<PontisConfig> config;
	private final Function<String, PontisConnector> connectors;
	private final Function<AgentConfig.Profile, ConnectorCall> instanceCalls;
	private final BiConsumer<String, String> platform;
	private final HubStore store;
	private final Clock clock;
	private final ExecutorService executor;
	private AgentConfig previous;

	/**
	 * Create the hub manager.
	 *
	 * @param config        configuration of the node (<code>listen.publicUrl</code>, <code>listen.context</code>)
	 * @param connectors    connectors deployed on the node, by name
	 * @param instanceCalls call on the connector instance of a profile, secrets resolved
	 * @param platform      writes <code>hub_subscription</code> (connector instance record, subscription id or
	 *                      <code>null</code>) in CIF
	 * @param store         local state of the subscriptions
	 * @param clock         clock
	 */
	public HubService(Supplier<PontisConfig> config, Function<String, PontisConnector> connectors,
			Function<AgentConfig.Profile, ConnectorCall> instanceCalls, BiConsumer<String, String> platform, HubStore store, Clock clock)
	{
		this.config = config;
		this.connectors = connectors;
		this.instanceCalls = instanceCalls;
		this.platform = platform;
		this.store = store;
		this.clock = clock;

		this.executor = Executors.newSingleThreadExecutor(runnable -> new Thread(runnable, "pontis-tmf-hub"));
	}

	/**
	 * Schedule the update of the subscriptions for a new configuration snapshot.
	 *
	 * @param snapshot configuration of the agent
	 */
	@Override
	public void accept(AgentConfig snapshot)
	{
		if (snapshot == null) return;

		executor.execute(() -> update(snapshot));
	}

	/**
	 * Update the subscriptions for a configuration snapshot, on the calling thread.
	 *
	 * @param snapshot configuration of the agent
	 */
	public synchronized void update(AgentConfig snapshot)
	{
		Set<String> tmfProfiles = new TreeSet<>();

		for (AgentConfig.Profile profile : snapshot.profiles().values())
		{
			AgentConfig.ConnectorInstance instance = profile.connector();

            if (instance == null || !TmfConnector.NAME.equals(instance.connector())) continue;
			tmfProfiles.add(profile.interfaceId());

            try
			{
				update(profile);
			}
			catch (ConnectorException e)
			{
				log.error("{}: hub subscription not updated: {} {}", profile.interfaceId(), e.getCode(), Masking.mask(e.getMessage()));
			}
			catch (PlatformException e)
			{
				log.error("{}: hub subscription not updated: {} {}", profile.interfaceId(), e.getCode().code(), Masking.mask(e.getMessage()));
			}
			catch (RuntimeException e)
			{
				log.error("{}: hub subscription not updated: {}", profile.interfaceId(), e.getClass().getName());
			}
		}

		for (String interfaceId : store.profiles())
		{
			if (!tmfProfiles.contains(interfaceId)) removed(interfaceId);
		}

		previous = snapshot;
	}

	/**
	 * Stop the hub manager; the subscriptions stay at the hubs.
	 */
	@Override
	public void close()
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
	}

	private void update(AgentConfig.Profile profile)
	{
		String interfaceId = profile.interfaceId();
		AgentConfig.ConnectorInstance instance = profile.connector();
		Set<String> events = eventTypes(profile);

		HubStore.Subscription current = store.get(interfaceId);

		TmfConnector tmf = tmf();
		if (tmf == null)
		{
			log.warn("{}: connector tmf not deployed on this node, hub subscription not checked", interfaceId);
			return;
		}

		if (events.isEmpty())
		{
			if (current != null)
			{
				unsubscribe(tmf, instanceCalls.apply(profile), current);
				store.remove(interfaceId);
				write(interfaceId, instance.sysId(), null);
			}
			else if (instance.hubSubscription() != null) write(interfaceId, instance.sysId(), null);

            return;
		}

		PontisConfig settings = config.get();
		String publicUrl = settings != null ? settings.getPublicUrl() : null;

        if (publicUrl == null)
		{
			log.error("{}: {} not set, no hub subscription for the events {}", interfaceId, PontisConfig.LISTEN_PUBLIC_URL, events);
			return;
		}

		ConnectorCall call = instanceCalls.apply(profile);
		String callback = publicUrl + settings.getContext() + "/receive/" + encode(interfaceId);
		String query = "eventType=" + String.join(",", events);
		String extra = call.setting(TmfConnector.HUB_QUERY, null);

        if (extra != null) query = query + "&" + extra;

        String fingerprint = HubStore.sha256(String.join("\n", callback, call.setting("outbound.scheme", "https"), call.setting("outbound.host", ""), call.setting("outbound.port", ""), call.setting("outbound.path", ""), call.setting(TmfConnector.HUB_PATH, "hub"), query));

		if (current != null && current.fingerprint().equals(fingerprint))
		{
			if (tmf.exists(call, current.id()))
			{
				if (!current.id().equals(instance.hubSubscription())) write(interfaceId, instance.sysId(), current.id());
				log.debug("{}: hub subscription {} in place", interfaceId, current.id());

                return;
			}

			log.warn("{}: hub subscription {} lost by the hub, registered again", interfaceId, current.id());
		}
		else if (current != null)
		{
			log.info("{}: hub subscription {} changed (callback, hub, event types or query)", interfaceId, current.id());
			unsubscribe(tmf, call, current);
		}

		String token = HubStore.newToken();
		String id = tmf.subscribe(call, callback + "?hubToken=" + token, query);

        try
		{
			store.put(new HubStore.Subscription(interfaceId, id, fingerprint, HubStore.sha256(token), clock.instant()));
		}
		catch (PlatformException e)
		{
			unsubscribe(tmf, call, new HubStore.Subscription(interfaceId, id, fingerprint, "", clock.instant()));
			throw e;
		}
		write(interfaceId, instance.sysId(), id);
	}

	/**
	 * Profile no longer active on the node (or no longer on the tmf connector): its subscription is removed with
	 * the settings of the previous configuration; after a restart they are not known and it stays at the hub.
	 */
	private void removed(String interfaceId)
	{
		HubStore.Subscription current = store.get(interfaceId);
		AgentConfig.Profile profile = previous != null ? previous.profile(interfaceId) : null;

		TmfConnector tmf = tmf();

        if (current != null && profile != null && profile.connector() != null && tmf != null)
		{
			try
			{
				unsubscribe(tmf, instanceCalls.apply(profile), current);
				write(interfaceId, profile.connector().sysId(), null);
			}
			catch (RuntimeException e)
			{
				log.warn("{}: hub subscription {} not removed: {}", interfaceId, current.id(), e.getClass().getSimpleName());
			}
		}
		else if (current != null)
		{
			log.warn("{}: profile no longer active, hub subscription {} left at the hub (settings of the profile not known)", interfaceId, current.id());
		}
		store.remove(interfaceId);
	}

	private void unsubscribe(TmfConnector tmf, ConnectorCall call, HubStore.Subscription subscription)
	{
		try
		{
			tmf.unsubscribe(call, subscription.id());
		}
		catch (ConnectorException e)
		{
			log.warn("{}: hub subscription {} not removed: {} {}", subscription.interfaceId(), subscription.id(), e.getCode(), Masking.mask(e.getMessage()));
		}
	}

	private void write(String interfaceId, String instanceSysId, String subscription)
	{
		try
		{
			platform.accept(instanceSysId, subscription);
		}
		catch (RuntimeException e)
		{
			log.warn("{}: hub_subscription not written in CIF: {}", interfaceId, Masking.mask(e.getMessage()));
		}
	}

	private TmfConnector tmf()
	{
		PontisConnector connector = connectors.apply(TmfConnector.NAME);
		return connector instanceof TmfConnector ? (TmfConnector) connector : null;
	}

	/**
	 * Event types of the active inbound messages of a profile, sorted.
	 *
	 * @param profile profile
	 * @return event types
	 */
	static Set<String> eventTypes(AgentConfig.Profile profile)
	{
		Set<String> events = new TreeSet<>();
		for (AgentConfig.Message message : profile.messages())
		{
			String event = message.hubEventType();
			if ("inbound".equals(message.direction()) && event != null && !event.trim().isEmpty()) events.add(event.trim());
		}
		return events;
	}

	private static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	/**
	 * State of the subscriptions, for the console.
	 *
	 * @return subscription id by profile
	 */
	public Map<String, String> subscriptions()
	{
		Map<String, String> state = new LinkedHashMap<>();

		for (String interfaceId : store.profiles())
		{
			HubStore.Subscription subscription = store.get(interfaceId);
			if (subscription != null) state.put(interfaceId, subscription.id() + " since " + subscription.created());
		}

		return state;
	}
}

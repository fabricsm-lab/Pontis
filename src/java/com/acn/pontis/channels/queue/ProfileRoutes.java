package com.acn.pontis.channels.queue;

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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.transport.ProfileTransport;
import com.acn.pontis.channels.outbound.OutboundExecutor;
import com.acn.pontis.runtime.Masking;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.RouteDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Routes <code>cif-&lt;PROFILE&gt;</code> of the profiles of the node on the broker: one consumer of the queue
 * <code>cif.&lt;PROFILE&gt;</code> per profile (transacted, one at a time, so the order of the queue is kept), with
 * the rate limit of the profile (D-76). Each message runs through the {@link ProfileProcessor}:
 * <ul>
 * 	<li>a response is completed in CIF;</li>
 * 	<li>a technical failure is sent again to the queue with a scheduled delivery (<code>_AMQ_SCHED_DELIVERY</code>,
 * 	persistent, the consumer goes on with the next message) and the attempt number;</li>
 * 	<li>after the last retry the message goes to <code>cif.&lt;PROFILE&gt;.DLQ</code> and the FAILED response is
 * 	completed (rule 4).</li>
 * </ul>
 * A paused profile (D-55) keeps its route stopped: its messages wait in the queue and are sent once it is resumed.
 * The routes follow each configuration snapshot ({@link #apply(AgentConfig)}).
 * <p>
 * A profile with another transport (<code>kafka</code>, D-56, D-127) has its new requests read from the queue of that
 * transport ({@link ProfileTransport}, while its bundle is deployed); its retries and its dead-letter queue stay on
 * the broker of the node, so it keeps its route <code>cif-&lt;PROFILE&gt;</code> too. The two readers of a profile
 * never process at the same time (one request at a time per profile, as on the broker alone).
 */
public final class ProfileRoutes implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(ProfileRoutes.class);

	/** Header: attempt of the message, 1 for the first. */
	public static final String HEADER_ATTEMPT = "PontisAttempt";

	/** Header: correlationId of the message. */
	public static final String HEADER_CORRELATION = "PontisCorrelationId";

	/** Header: error of the last failed attempt. */
	public static final String HEADER_ERROR = "PontisError";

	/** Artemis property of a scheduled delivery (epoch ms). */
	public static final String SCHEDULED_DELIVERY = "_AMQ_SCHED_DELIVERY";

	private final CamelContext camel;
	private final ProfileProcessor processor;
	private final Consumer<Envelope> completer;
	private final String defaultTransport;
	private final ProducerTemplate producer;
	// read without the lock by the consumers: a route is stopped under the lock and waits for its exchange in flight
	private final Map<String, AgentConfig.Profile> profiles = new ConcurrentHashMap<>();
	private final Map<String, String> states = new TreeMap<>();
	private final ProfileTransports transports;
	private final Supplier<Map<String, String>> transportSettings;
	// profile → transport reading its new requests (profiles not on the broker only)
	private final Map<String, ProfileTransport> external = new ConcurrentHashMap<>();
	private final Map<String, Object> locks = new ConcurrentHashMap<>();
	private final Runnable transportsChanged = this::reapply;
	private AgentConfig last;

	/**
	 * Create the routes manager.
	 *
	 * @param camel            Camel context, with the component {@value BrokerConnection#COMPONENT}
	 * @param processor        processor of the attempts
	 * @param completer        completion of a response in CIF (<code>ecc-complete</code>)
	 * @param defaultTransport  <code>transport.default</code>
	 * @param transports        transports other than the broker of the node
	 * @param transportSettings settings of those transports (node configuration, secrets resolved)
	 */
	public ProfileRoutes(CamelContext camel, ProfileProcessor processor, Consumer<Envelope> completer, String defaultTransport,
			ProfileTransports transports, Supplier<Map<String, String>> transportSettings)
	{
		this.camel = camel;
		this.processor = processor;
		this.completer = completer;
		this.defaultTransport = defaultTransport;
		this.transports = transports;
		this.transportSettings = transportSettings;
		this.producer = camel.createProducerTemplate();
		if (transports != null) transports.addListener(transportsChanged);
	}

	/** Shortest wait for the calls in progress when the channel stops (Camel default). */
	public static final long MIN_SHUTDOWN_SECONDS = 45;

	/**
	 * Time the routes are given to end their calls in progress when they stop: the longest <code>send_timeout</code> of
	 * the profiles (default 30 s) plus 15 s, at least {@link #MIN_SHUTDOWN_SECONDS}.
	 *
	 * @param profiles loaded profiles
	 * @return seconds
	 */
	public static long shutdownTimeout(Collection<AgentConfig.Profile> profiles)
	{
		long longest = OutboundExecutor.DEFAULT_TIMEOUT.toMillis();
		for (AgentConfig.Profile profile : profiles)
		{
			if (profile.sendTimeout() != null && profile.sendTimeout() > longest) longest = profile.sendTimeout();
		}
		return Math.max(MIN_SHUTDOWN_SECONDS, (longest + 999) / 1000 + 15);
	}

	/**
	 * Get the route id of a profile.
	 *
	 * @param interfaceId interface id
	 * @return <code>cif-&lt;interfaceId&gt;</code>
	 */
	public static String routeId(String interfaceId)
	{
		return "cif-" + interfaceId;
	}

	/**
	 * Get the queue of a profile.
	 *
	 * @param interfaceId interface id
	 * @return <code>cif.&lt;interfaceId&gt;</code>
	 */
	public static String queue(String interfaceId)
	{
		return "cif." + interfaceId;
	}

	/**
	 * Get the dead-letter queue of a profile.
	 *
	 * @param interfaceId interface id
	 * @return <code>cif.&lt;interfaceId&gt;.DLQ</code>
	 */
	public static String deadLetterQueue(String interfaceId)
	{
		return queue(interfaceId) + ".DLQ";
	}

	/**
	 * Tell whether a profile uses the broker of the node.
	 *
	 * @param profile          profile
	 * @param defaultTransport <code>transport.default</code>
	 * @return <code>true</code> for <code>activemq</code>
	 */
	public static boolean onBroker(AgentConfig.Profile profile, String defaultTransport)
	{
		return "activemq".equals(transport(profile, defaultTransport));
	}

	/**
	 * Get the transport of a profile.
	 *
	 * @param profile          profile
	 * @param defaultTransport <code>transport.default</code>
	 * @return transport name in lower case, <code>activemq</code> by default
	 */
	public static String transport(AgentConfig.Profile profile, String defaultTransport)
	{
		String transport = profile.transport() != null && !profile.transport().isEmpty() ? profile.transport() : defaultTransport;
		return transport != null && !transport.isEmpty() ? transport.toLowerCase(Locale.ROOT) : "activemq";
	}

	/**
	 * Align the routes with a configuration snapshot: add the routes of new profiles, rebuild those whose rate limit
	 * changed, stop the paused ones, start the resumed ones, remove those no longer loaded.
	 *
	 * @param config snapshot
	 */
	public synchronized void apply(AgentConfig config)
	{
		last = config;
		Map<String, AgentConfig.Profile> wanted = new LinkedHashMap<>();
		Map<String, ProfileTransport> readers = new LinkedHashMap<>();
		Map<String, String> unavailable = new LinkedHashMap<>();
		for (AgentConfig.Profile profile : config.profiles().values())
		{
			String transport = transport(profile, defaultTransport);
			ProfileTransport other = "activemq".equals(transport) || transports == null ? null : transports.get(transport);
			if ("activemq".equals(transport) || other != null)
			{
				wanted.put(profile.interfaceId(), profile);
				if (other != null) readers.put(profile.interfaceId(), other);
			}
			else
			{
				unavailable.put(profile.interfaceId(), "transport " + transport + " not available on this node");
			}
		}
		for (String id : new ArrayList<>(external.keySet()))
		{
			// transport changed or gone: stop the reader of the profile
			if (readers.get(id) != external.get(id)) stopReader(id);
		}

		for (String id : new ArrayList<>(profiles.keySet()))
		{
			if (!wanted.containsKey(id)) remove(id);
		}
		// after the removals, which clear the state of a profile
		states.putAll(unavailable);

		for (AgentConfig.Profile profile : wanted.values())
		{
			String id = profile.interfaceId();
			AgentConfig.Profile previous = profiles.get(id);
			try
			{
				if (previous != null && !Objects.equals(previous.rateLimit(), profile.rateLimit())) remove(id);
				profiles.put(id, profile);
				if (camel.getRoute(routeId(id)) == null) add(profile);

				ProfileTransport reader = readers.get(id);
				if (profile.paused())
				{
					if (reader != null) stopReader(id);
					camel.getRouteController().stopRoute(routeId(id));
					states.put(id, "paused");
				}
				else
				{
					camel.getRouteController().startRoute(routeId(id));
					String rate = profile.rateLimit() != null ? ", " + profile.rateLimit() + "/s" : "";
					if (reader != null)
					{
						reader.consume(transportSettings.get(), id, profile.rateLimit() != null ? profile.rateLimit() : 0,
								(correlationId, payload) -> process(id, payload, 1, correlationId));
						external.put(id, reader);
						states.put(id, "running on " + reader.name() + rate + " (retries on the broker)");
					}
					else
					{
						states.put(id, "running" + rate);
					}
				}
			}
			catch (Exception e)
			{
				states.put(id, "not started: " + e.getMessage());
				log.error("Route {} not started: {}", routeId(id), e.getMessage());
			}
		}
	}

	/**
	 * Get the state of the routes.
	 *
	 * @return profile → state
	 */
	public synchronized Map<String, String> states()
	{
		Map<String, String> copy = new TreeMap<>(states);
		for (Map.Entry<String, ProfileTransport> entry : external.entrySet())
		{
			String reading = entry.getValue().state(entry.getKey());
			if (reading != null) copy.put(entry.getKey(), copy.get(entry.getKey()) + "; " + reading);
		}
		return copy;
	}

	/**
	 * Apply the last configuration again (a transport came or went).
	 */
	public synchronized void reapply()
	{
		if (last != null) apply(last);
	}

	private void stopReader(String id)
	{
		ProfileTransport reader = external.remove(id);
		if (reader == null) return;
		try
		{
			reader.stop(id);
		}
		catch (RuntimeException e)
		{
			log.warn("Reader of {} on {} not stopped: {}", id, reader.name(), e.getMessage());
		}
	}

	private void add(AgentConfig.Profile profile) throws Exception
	{
		String id = profile.interfaceId();
		String uri = BrokerConnection.queue(queue(id)) + "?transacted=true&concurrentConsumers=1&maxConcurrentConsumers=1";
		Integer rate = profile.rateLimit();
		camel.addRoutes(new RouteBuilder()
		{
			@Override
			public void configure()
			{
				RouteDefinition route = from(uri).routeId(routeId(id)).autoStartup(false);
				if (rate != null && rate > 0) route.throttle(rate).totalRequestsMode().timePeriodMillis(1000);
				route.process(exchange -> attempt(id, exchange));
			}
		});
		log.info("Route {} added", routeId(id));
	}

	private void remove(String id)
	{
		stopReader(id);
		try
		{
			camel.getRouteController().stopRoute(routeId(id));
			camel.removeRoute(routeId(id));
		}
		catch (Exception e)
		{
			log.warn("Route {} not removed: {}", routeId(id), e.getMessage());
		}
		profiles.remove(id);
		states.remove(id);
	}

	private void attempt(String id, Exchange exchange)
	{
		Message in = exchange.getMessage();
		Integer number = in.getHeader(HEADER_ATTEMPT, Integer.class);
		if (!process(id, in.getBody(String.class), number != null ? number : 1, in.getHeader(HEADER_CORRELATION, String.class)))
		{
			exchange.setRollbackOnly(true);
		}
	}

	/**
	 * Process one attempt of a request, one at a time per profile.
	 *
	 * @return <code>false</code> when the request was not processed and stays on its queue
	 */
	private boolean process(String id, String body, int attempt, String correlationId)
	{
		synchronized (locks.computeIfAbsent(id, key -> new Object()))
		{
			return processLocked(id, body, attempt, correlationId);
		}
	}

	private boolean processLocked(String id, String body, int attempt, String correlationId)
	{
		AgentConfig.Profile profile = profiles.get(id);
		if (profile == null)
		{
			// route being stopped (profile removed or bundle stopping): the message stays on the queue
			log.warn("{} {} not processed: profile no longer loaded, left on the queue", id, correlationId);
			return false;
		}

		ProfileProcessor.Outcome outcome;
		try
		{
			outcome = processor.handle(profile, body, attempt);
		}
		catch (RuntimeException e)
		{
			// never roll back: the broker would deliver it again forever
			log.error("{} {} cannot be processed, moved to the dead-letter queue: {}", id, correlationId, Masking.mask(String.valueOf(e.getMessage())));
			producer.sendBodyAndHeaders(BrokerConnection.queue(deadLetterQueue(id)), body,
					headers(correlationId, attempt, "CIF-500 " + e.getClass().getSimpleName()));
			return true;
		}

		switch (outcome.kind())
		{
			case RETRY:
				Map<String, Object> retry = headers(correlationId, attempt + 1, outcome.error().code() + " " + outcome.error().message());
				retry.put(SCHEDULED_DELIVERY, System.currentTimeMillis() + outcome.delay());
				producer.sendBodyAndHeaders(BrokerConnection.queue(queue(id)), body, retry);
				break;
			case DEAD:
				producer.sendBodyAndHeaders(BrokerConnection.queue(deadLetterQueue(id)), body,
						headers(correlationId, attempt, outcome.error().code() + " " + outcome.error().message()));
				completer.accept(outcome.response());
				break;
			case RESPONSE:
				completer.accept(outcome.response());
				break;
			default:
				break;
		}
		return true;
	}

	private static Map<String, Object> headers(String correlationId, int attempt, String error)
	{
		Map<String, Object> headers = new HashMap<>();
		if (correlationId != null) headers.put(HEADER_CORRELATION, correlationId);
		headers.put(HEADER_ATTEMPT, attempt);
		if (error != null) headers.put(HEADER_ERROR, Masking.mask(error));
		return headers;
	}

	/**
	 * Remove the routes.
	 */
	@Override
	public synchronized void close()
	{
		if (transports != null) transports.removeListener(transportsChanged);
		for (String id : new ArrayList<>(profiles.keySet()))
		{
			remove(id);
		}
		states.clear();
		try
		{
			producer.stop();
		}
		catch (Exception e)
		{
			log.warn("Producer not stopped: {}", e.getMessage());
		}
	}
}

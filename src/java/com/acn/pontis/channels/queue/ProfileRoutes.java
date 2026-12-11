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
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;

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
	private final Map<String, AgentConfig.Profile> profiles = new HashMap<>();
	private final Map<String, String> states = new TreeMap<>();

	/**
	 * Create the routes manager.
	 *
	 * @param camel            Camel context, with the component {@value BrokerConnection#COMPONENT}
	 * @param processor        processor of the attempts
	 * @param completer        completion of a response in CIF (<code>ecc-complete</code>)
	 * @param defaultTransport <code>transport.default</code>
	 */
	public ProfileRoutes(CamelContext camel, ProfileProcessor processor, Consumer<Envelope> completer, String defaultTransport)
	{
		this.camel = camel;
		this.processor = processor;
		this.completer = completer;
		this.defaultTransport = defaultTransport;
		this.producer = camel.createProducerTemplate();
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
		String transport = profile.transport() != null && !profile.transport().isEmpty() ? profile.transport() : defaultTransport;
		return transport == null || "activemq".equalsIgnoreCase(transport);
	}

	/**
	 * Align the routes with a configuration snapshot: add the routes of new profiles, rebuild those whose rate limit
	 * changed, stop the paused ones, start the resumed ones, remove those no longer loaded.
	 *
	 * @param config snapshot
	 */
	public synchronized void apply(AgentConfig config)
	{
		Map<String, AgentConfig.Profile> wanted = new LinkedHashMap<>();
		for (AgentConfig.Profile profile : config.profiles().values())
		{
			if (onBroker(profile, defaultTransport)) wanted.put(profile.interfaceId(), profile);
			else states.put(profile.interfaceId(), "transport " + profile.transport() + " not available on this node");
		}

		for (String id : new ArrayList<>(profiles.keySet()))
		{
			if (!wanted.containsKey(id)) remove(id);
		}

		for (AgentConfig.Profile profile : wanted.values())
		{
			String id = profile.interfaceId();
			AgentConfig.Profile previous = profiles.get(id);
			try
			{
				if (previous != null && !Objects.equals(previous.rateLimit(), profile.rateLimit())) remove(id);
				profiles.put(id, profile);
				if (camel.getRoute(routeId(id)) == null) add(profile);

				if (profile.paused())
				{
					camel.getRouteController().stopRoute(routeId(id));
					states.put(id, "paused");
				}
				else
				{
					camel.getRouteController().startRoute(routeId(id));
					states.put(id, "running" + (profile.rateLimit() != null ? ", " + profile.rateLimit() + "/s" : ""));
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
		return new TreeMap<>(states);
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
		String body = in.getBody(String.class);
		Integer number = in.getHeader(HEADER_ATTEMPT, Integer.class);
		int attempt = number != null ? number : 1;
		String correlationId = in.getHeader(HEADER_CORRELATION, String.class);

		AgentConfig.Profile profile;
		synchronized (this)
		{
			profile = profiles.get(id);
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
			return;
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

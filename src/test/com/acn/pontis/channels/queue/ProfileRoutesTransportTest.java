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
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.api.model.Header;
import com.acn.pontis.api.transport.ProfileTransport;
import com.acn.pontis.channels.ecc.IdempotencyStore;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.security.LocalSecretStore;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.JournalType;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;
import org.apache.camel.CamelContext;
import org.apache.camel.component.jms.JmsComponent;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Profile on the transport kafka (D-127): new requests through the transport, retries through the broker of the node.
 */
class ProfileRoutesTransportTest
{
	@TempDir
	Path dir;

	private EmbeddedActiveMQ broker;
	private CamelContext camel;
	private IdempotencyStore store;
	private ProfileRoutes routes;
	private ProfileTransports transports;
	private FakeTransport kafka;
	private final AtomicReference<RuntimeException> failure = new AtomicReference<>();
	private final List<Envelope> completed = new CopyOnWriteArrayList<>();

	/** Transport that records the calls; the test plays the reader. */
	private static final class FakeTransport implements ProfileTransport
	{
		final List<String> sent = new CopyOnWriteArrayList<>();
		final List<String> calls = new CopyOnWriteArrayList<>();
		volatile RequestHandler handler;
		volatile int rate;

		@Override
		public String name()
		{
			return "kafka";
		}

		@Override
		public void send(Map<String, String> settings, String interfaceId, String correlationId, String payload)
		{
			sent.add(interfaceId + "|" + correlationId + "|" + settings.get("kafka.bootstrapServers"));
		}

		@Override
		public void consume(Map<String, String> settings, String interfaceId, int rateLimit, RequestHandler handler)
		{
			calls.add("consume " + interfaceId);
			this.handler = handler;
			this.rate = rateLimit;
		}

		@Override
		public void stop(String interfaceId)
		{
			calls.add("stop " + interfaceId);
			handler = null;
		}

		@Override
		public String state(String interfaceId)
		{
			return handler != null ? "reading cif." + interfaceId : null;
		}
	}

	@BeforeEach
	void start() throws Exception
	{
		broker = new EmbeddedActiveMQ();
		broker.setConfiguration(new ConfigurationImpl().setPersistenceEnabled(false).setSecurityEnabled(false).setJournalType(JournalType.NIO)
				.addAcceptorConfiguration("in-vm", "vm://1"));
		broker.start();

		camel = new DefaultCamelContext();
		JmsComponent component = new JmsComponent();
		component.setConnectionFactory(new ActiveMQConnectionFactory("vm://1"));
		camel.addComponent(BrokerConnection.COMPONENT, component);
		camel.start();

		LocalSecretStore secrets = new LocalSecretStore();
		secrets.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		store = new IdempotencyStore(dir.resolve("idempotency"), secrets, Clock.systemUTC());
		store.open();

		ProfileProcessor processor = new ProfileProcessor(store, (profile, envelope) ->
		{
			RuntimeException error = failure.getAndSet(null);
			if (error != null) throw error;
			return envelope.success(Map.of("vmId", "vm-4711"));
		});
		transports = new ProfileTransports();
		kafka = new FakeTransport();
		routes = new ProfileRoutes(camel, processor, completed::add, "activemq", transports, () -> Map.of("kafka.bootstrapServers", "kafka1:9092"));
	}

	@AfterEach
	void stop() throws Exception
	{
		routes.close();
		camel.stop();
		broker.stop();
	}

	private static AgentConfig config(boolean paused)
	{
		AgentConfig.Profile profile = new AgentConfig.Profile("p1", "pipeline", "Pipeline", "development", null, "kafka", paused,
				AgentConfig.SecurityLevel.STANDARD, 2, 1, null, null, 5, null, null, 1, null, null);
		return new AgentConfig("karaf.dc1", "a1", "v1", Instant.now(), Map.of("pipeline", profile), Map.of());
	}

	private String admit(String correlationId)
	{
		Header header = new Header("1.0", correlationId, "pipeline", "CREATE_VM", Header.MessageType.CreateEntry, Header.Execution.ASYNC, 2, null,
				"john.doe", "2026-12-12T08:59:00Z", 0);
		Envelope request = new Envelope(header, Map.of("hostname", "app-017"), null, null, null);
		store.admit(request, "o-" + correlationId, "n|t1");
		return EnvelopeCodec.write(request);
	}

	private void waitFor(int responses) throws InterruptedException
	{
		for (int i = 0; i < 100 && completed.size() < responses; i++)
		{
			Thread.sleep(100);
		}
	}

	@Test
	void profileWaitsForItsTransport()
	{
		routes.apply(config(false));
		assertEquals("transport kafka not available on this node", routes.states().get("pipeline"));
		assertNull(camel.getRoute(ProfileRoutes.routeId("pipeline")));

		transports.add(kafka);
		assertEquals(List.of("consume pipeline"), kafka.calls);
		assertEquals(5, kafka.rate);
		assertTrue(routes.states().get("pipeline").startsWith("running on kafka, 5/s (retries on the broker); reading cif.pipeline"),
				routes.states().get("pipeline"));
		assertNotNull(camel.getRoute(ProfileRoutes.routeId("pipeline")));

		routes.apply(config(true));
		assertEquals("stop pipeline", kafka.calls.get(kafka.calls.size() - 1));
		assertEquals("paused", routes.states().get("pipeline"));

		routes.apply(config(false));
		transports.remove(kafka);
		assertEquals("stop pipeline", kafka.calls.get(kafka.calls.size() - 1));
		assertEquals("transport kafka not available on this node", routes.states().get("pipeline"));
	}

	@Test
	void requestFromTheTransportIsRetriedOnTheBroker() throws Exception
	{
		transports.add(kafka);
		routes.apply(config(false));

		// first request succeeds at once
		assertTrue(kafka.handler.handle("CIF-2026-0000101", admit("CIF-2026-0000101")));
		assertEquals(1, completed.size());
		assertEquals(Envelope.Status.SUCCESS, completed.get(0).status());

		// second request fails once: its retry comes from the broker (attempt 2, after 1 s) and succeeds
		failure.set(new PlatformException(PlatformException.Code.CIF_504, "external", "pipeline did not answer"));
		assertTrue(kafka.handler.handle("CIF-2026-0000102", admit("CIF-2026-0000102")));
		assertEquals(1, completed.size());
		waitFor(2);
		Queue queue = broker.getActiveMQServer().locateQueue("cif.pipeline");
		assertEquals(2, completed.size(), "route " + camel.getRouteController().getRouteStatus(ProfileRoutes.routeId("pipeline")) + ", queue "
				+ (queue != null ? queue.getMessageCount() + " messages, " + queue.getScheduledCount() + " scheduled, " + queue.getConsumerCount()
				+ " consumers" : "missing"));
		assertEquals("CIF-2026-0000102", completed.get(1).header().correlationId());
		assertEquals(Envelope.Status.SUCCESS, completed.get(1).status());
	}

	@Test
	void gatewayPutsTheRequestOnTheTransport()
	{
		AgentConfig.Profile profile = config(false).profiles().get("pipeline");
		Header header = new Header("1.0", "CIF-2026-0000103", "pipeline", "CREATE_VM", Header.MessageType.CreateEntry, Header.Execution.ASYNC, 2,
				null, "john.doe", "2026-12-12T08:59:00Z", 0);
		Envelope request = new Envelope(header, Map.of(), null, null, null);
		JmsProfileGateway gateway = new JmsProfileGateway(camel.createProducerTemplate(), "activemq", transports, () -> Map.of("kafka.bootstrapServers", "k:9092"));

		PlatformException missing = assertThrows(PlatformException.class, () -> gateway.send(profile, request, "{}"));
		assertEquals("CIF-503", missing.toError().code());

		transports.add(kafka);
		gateway.send(profile, request, "{}");
		assertEquals(List.of("pipeline|CIF-2026-0000103|k:9092"), kafka.sent);
	}
}

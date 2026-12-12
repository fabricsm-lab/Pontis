package com.acn.pontis.connector.jms;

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
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.apache.activemq.artemis.core.config.Configuration;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.security.CheckType;
import org.apache.activemq.artemis.core.server.JournalType;
import org.apache.activemq.artemis.core.security.Role;
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;
import org.apache.activemq.artemis.spi.core.security.ActiveMQSecurityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class JmsConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String URL = "vm://0";

	private EmbeddedActiveMQ broker;
	private JmsConnector connector;

	@BeforeEach
	void start() throws Exception
	{
		Configuration config = new ConfigurationImpl().setPersistenceEnabled(false).setSecurityEnabled(true).setJournalType(JournalType.NIO);
		config.addAcceptorConfiguration("in-vm", URL);
		broker = new EmbeddedActiveMQ();
		broker.setConfiguration(config);
		broker.setSecurityManager(new ActiveMQSecurityManager()
		{
			@Override
			public boolean validateUser(String user, String password)
			{
				return "pontis".equals(user) && "Jms-Pw-1".equals(password);
			}

			@Override
			public boolean validateUserAndRole(String user, String password, Set<Role> roles, CheckType checkType)
			{
				return validateUser(user, password);
			}
		});
		broker.start();
		connector = new JmsConnector("1.0.1");
	}

	@AfterEach
	void stop() throws Exception
	{
		connector.close();
		broker.stop();
	}

	private Map<String, String> settings()
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("jms.url", URL);
		settings.put("jms.username", "pontis");
		settings.put("jms.password", "Jms-Pw-1");
		return settings;
	}

	private ConnectorCall call(String messageId, String type, String body, Map<String, String> messageSettings)
	{
		return new ConnectorCall("mainframe", "CIF-2026-0200001", messageId, type, null, settings(), Set.of("jms.password"), messageSettings, Map.of(),
				body, "application/json", Duration.ofSeconds(5), null, null, List.of());
	}

	private Connection client() throws Exception
	{
		Connection connection = new ActiveMQConnectionFactory(URL).createConnection("pontis", "Jms-Pw-1");
		connection.start();
		return connection;
	}

	@Test
	void sendWithPropertiesAndDuplicateDetection() throws Exception
	{
		Map<String, String> send = Map.of("jms.destination", "queue:orders.in", "jms.properties", "type=order,orderId={id}");
		ConnectorResult sent = connector.execute(call("SEND_ORDER", "CreateEntry", "{\"id\":\"4711\",\"qty\":2}", send));
		assertTrue(sent.success(), String.valueOf(sent));
		// a retried send of the same message is dropped by the broker
		connector.execute(call("SEND_ORDER", "CreateEntry", "{\"id\":\"4711\",\"qty\":2}", send));

		try (Connection connection = client(); Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
			 MessageConsumer consumer = session.createConsumer(session.createQueue("orders.in")))
		{
			TextMessage message = (TextMessage) consumer.receive(2000);
			assertEquals("{\"id\":\"4711\",\"qty\":2}", message.getText());
			assertEquals("CIF-2026-0200001", message.getJMSCorrelationID());
			assertEquals("4711", message.getStringProperty("orderId"));
			assertEquals("order", message.getStringProperty("type"));
			assertNull(consumer.receive(300), "duplicate dropped");
		}
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call("SEND_ORDER", "CreateEntry", "{}",
				Map.of("jms.destination", "queue:x", "jms.properties", "JMSType=x")))).getCode());
	}

	@Test
	void requestReply() throws Exception
	{
		try (Connection connection = client(); Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE))
		{
			MessageConsumer requests = session.createConsumer(session.createQueue("stock.request"));
			MessageProducer replies = session.createProducer(null);
			requests.setMessageListener(request ->
			{
				try
				{
					TextMessage reply = session.createTextMessage("{\"stock\":12}");
					reply.setJMSCorrelationID(request.getJMSCorrelationID());
					replies.send(request.getJMSReplyTo(), reply);
				}
				catch (Exception e)
				{
					throw new IllegalStateException(e);
				}
			});
			ConnectorResult answer = connector.execute(call("STOCK", "CreateEntry", "{\"sku\":\"A1\"}",
					Map.of("jms.destination", "stock.request", "jms.replyTo", "stock.reply")));
			assertTrue(answer.success(), String.valueOf(answer));
			assertEquals(12, MAPPER.readTree(answer.body()).path("stock").asInt());
		}
		ConnectorException timeout = assertThrows(ConnectorException.class, () -> connector.execute(call("STOCK", "CreateEntry", "{}",
				Map.of("jms.destination", "nobody.listens", "jms.replyTo", "stock.reply"))));
		assertEquals("CIF-504", timeout.getCode());
		assertFalse(timeout.isRetryable());
	}

	@Test
	void polledQueueAcknowledgesOnlyDeliveredMessages() throws Exception
	{
		try (Connection connection = client(); Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
			 MessageProducer producer = session.createProducer(session.createQueue("events")))
		{
			for (int i = 1; i <= 3; i++)
			{
				Message message = session.createTextMessage("{\"event\":" + i + "}");
				message.setStringProperty("source", "mainframe");
				producer.send(message);
			}
		}
		Map<String, String> poll = new LinkedHashMap<>();
		poll.put("poll.path", "events");
		poll.put(PontisConnector.POLL_SINCE, "2026-12-11T00:00:00Z");
		ConnectorCall call = call("EVENT_IN", "GetEntryList", null, poll);
		JsonNode items = MAPPER.readTree(connector.execute(call).body());
		assertEquals(3, items.size());
		assertEquals("{\"event\":1}", items.get(0).path("body").asText());
		assertEquals("mainframe", items.get(0).path("properties").path("source").asText());

		// first delivered, second refused, third failed: the third comes again at the next poll
		connector.polled(call, items.get(0).toString(), PontisConnector.ACCEPTED);
		connector.polled(call, items.get(1).toString(), PontisConnector.REFUSED);
		JsonNode again = MAPPER.readTree(connector.execute(call).body());
		assertEquals(1, again.size(), again.toString());
		assertEquals("{\"event\":3}", again.get(0).path("body").asText());
		assertTrue(again.get(0).path("redelivered").asBoolean());
		connector.polled(call, again.get(0).toString(), PontisConnector.DUPLICATE);
		assertEquals(0, MAPPER.readTree(connector.execute(call).body()).size());

		try (Connection connection = client(); Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
			 MessageConsumer errors = session.createConsumer(session.createQueue("events.error")))
		{
			assertEquals("{\"event\":2}", ((TextMessage) errors.receive(2000)).getText());
		}
	}

	@Test
	void connectivityTestAndRefusedLogin()
	{
		List<TestStep> steps = connector.test(call("X", "Test", null, Map.of()));
		assertEquals(TestStep.OK, steps.get(0).status(), steps.toString());

		Map<String, String> wrong = settings();
		wrong.put("jms.password", "wrong");
		ConnectorCall denied = new ConnectorCall("other", "c", "m", "CreateEntry", null, wrong, Set.of(), Map.of("jms.destination", "q"), Map.of(),
				"{}", null, Duration.ofSeconds(5), null, null, List.of());
		assertEquals("CIF-401", assertThrows(ConnectorException.class, () -> connector.execute(denied)).getCode());
	}
}

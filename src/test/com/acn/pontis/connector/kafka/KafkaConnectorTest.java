package com.acn.pontis.connector.kafka;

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
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class KafkaConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final TopicPartition EVENTS = new TopicPartition("events", 0);

	private MockProducer<String, byte[]> producer;
	private MockConsumer<String, byte[]> consumer;
	private final List<Properties> configurations = new ArrayList<>();
	private KafkaConnector connector;

	@BeforeEach
	void start()
	{
		producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
		consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
		connector = new KafkaConnector("1.0.1", new KafkaClients()
		{
			@Override
			public Producer<String, byte[]> producer(Properties properties)
			{
				configurations.add(properties);
				return producer;
			}

			@Override
			public Consumer<String, byte[]> consumer(Properties properties)
			{
				configurations.add(properties);
				return consumer;
			}
		});
	}

	private Map<String, String> settings()
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("kafka.bootstrapServers", "kafka-1:9093,kafka-2:9093");
		settings.put("kafka.security", "sasl_ssl");
		settings.put("kafka.username", "pontis");
		settings.put("kafka.password", "Kafka-\"Pw\"-1");
		return settings;
	}

	private ConnectorCall call(String messageId, String type, String body, Map<String, String> messageSettings)
	{
		return new ConnectorCall("events", "CIF-2026-0210001", messageId, type, null, settings(), Set.of("kafka.password"), messageSettings, Map.of(),
				body, "application/json", Duration.ofSeconds(5), null, null, List.of());
	}

	@Test
	void produceWithKeyHeadersAndSecureSettings() throws Exception
	{
		ConnectorResult sent = connector.execute(call("ORDER_OUT", "CreateEntry", "{\"id\":\"4711\",\"qty\":2}",
				Map.of("kafka.topic", "orders", "kafka.key", "{id}", "kafka.headers", "type=order")));
		assertTrue(sent.success(), String.valueOf(sent));
		assertEquals("orders", MAPPER.readTree(sent.body()).path("topic").asText());
		ProducerRecord<String, byte[]> record = producer.history().get(0);
		assertEquals("4711", record.key());
		assertEquals("{\"id\":\"4711\",\"qty\":2}", new String(record.value(), StandardCharsets.UTF_8));
		assertEquals("order", new String(record.headers().lastHeader("type").value(), StandardCharsets.UTF_8));
		assertEquals("CIF-2026-0210001", new String(record.headers().lastHeader("pontis-correlation-id").value(), StandardCharsets.UTF_8));

		Properties config = configurations.get(0);
		assertEquals("SASL_SSL", config.get("security.protocol"));
		assertEquals("all", config.get("acks"));
		assertEquals("SCRAM-SHA-512", config.get("sasl.mechanism"));
		assertTrue(String.valueOf(config.get("sasl.jaas.config")).contains("password=\"Kafka-\\\"Pw\\\"-1\""), String.valueOf(config.get("sasl.jaas.config")));

		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call("ORDER_OUT", "CreateEntry", "{}",
				Map.of("kafka.topic", "orders", "kafka.key", "{missing}")))).getCode());
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call("ORDER_OUT", "CreateEntry", "{}",
				Map.of("kafka.topic", "bad topic")))).getCode());
	}

	@Test
	void refusedAccessIsNotRetried()
	{
		producer = new MockProducer<>(false, new StringSerializer(), new ByteArraySerializer());
		Thread failer = new Thread(() ->
		{
			while (!producer.errorNext(new TopicAuthorizationException(Set.of("orders"))))
			{
				Thread.onSpinWait();
			}
		});
		failer.start();
		ConnectorException error = assertThrows(ConnectorException.class, () -> connector.execute(call("ORDER_OUT", "CreateEntry", "{}",
				Map.of("kafka.topic", "orders"))));
		assertEquals("CIF-403", error.getCode());
		assertFalse(error.isRetryable());
	}

	@Test
	void polledTopicCommitsOnlyDeliveredRecords() throws Exception
	{
		consumer.schedulePollTask(() ->
		{
			consumer.rebalance(List.of(EVENTS));
			consumer.updateBeginningOffsets(Map.of(EVENTS, 0L));
			for (int i = 0; i < 3; i++)
			{
				consumer.addRecord(new ConsumerRecord<>("events", 0, i, "k" + i, ("{\"event\":" + i + "}").getBytes(StandardCharsets.UTF_8)));
			}
		});
		Map<String, String> poll = new LinkedHashMap<>();
		poll.put("poll.path", "events");
		poll.put("kafka.errorTopic", "events.error");
		poll.put(PontisConnector.POLL_SINCE, "2026-12-11T00:00:00Z");
		ConnectorCall call = call("EVENT_IN", "GetEntryList", null, poll);
		JsonNode items = MAPPER.readTree(connector.execute(call).body());
		assertEquals(3, items.size());
		assertEquals("{\"event\":0}", items.get(0).path("body").asText());
		assertEquals("k0", items.get(0).path("key").asText());
		assertEquals("pontis-events-EVENT_IN", configurations.get(0).get("group.id"));
		assertEquals("false", configurations.get(0).get("enable.auto.commit"));

		// first delivered, second refused (copied to the error topic), third failed
		connector.polled(call, items.get(0).toString(), PontisConnector.ACCEPTED);
		connector.polled(call, items.get(1).toString(), PontisConnector.REFUSED);
		assertEquals(2L, consumer.committed(Set.of(EVENTS)).get(EVENTS).offset());
		assertEquals("events.error", producer.history().get(0).topic());
		assertEquals("{\"event\":1}", new String(producer.history().get(0).value(), StandardCharsets.UTF_8));

		// the next poll reads again from the record not delivered
		consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>("events", 0, 2, "k2", "{\"event\":2}".getBytes(StandardCharsets.UTF_8))));
		JsonNode again = MAPPER.readTree(connector.execute(call).body());
		assertEquals(1, again.size(), again.toString());
		assertEquals(2, again.get(0).path("offset").asInt());
		connector.polled(call, again.get(0).toString(), PontisConnector.DUPLICATE);
		assertEquals(3L, consumer.committed(Set.of(EVENTS)).get(EVENTS).offset());
	}

	@Test
	void connectivityTestAndMissingSecret()
	{
		consumer.updatePartitions("orders", List.of(new PartitionInfo("orders", 0, null, null, null)));
		List<TestStep> steps = connector.test(call("X", "Test", null, Map.of()));
		assertEquals(TestStep.OK, steps.get(0).status(), steps.toString());

		Map<String, String> noSecret = settings();
		noSecret.remove("kafka.password");
		ConnectorCall call = new ConnectorCall("other", "c", "m", "CreateEntry", null, noSecret, Set.of(), Map.of("kafka.topic", "orders"), Map.of(),
				"{}", null, Duration.ofSeconds(5), null, null, List.of());
		assertEquals("CIF-424", assertThrows(ConnectorException.class, () -> connector.execute(call)).getCode());
	}
}

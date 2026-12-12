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

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class KafkaTransportTest
{
	private static final TopicPartition TOPIC = new TopicPartition("cif.pipeline", 0);

	private final MockProducer<String, byte[]> producer = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
	private final MockConsumer<String, byte[]> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
	private final List<String> created = new CopyOnWriteArrayList<>();
	private final List<Properties> configurations = new CopyOnWriteArrayList<>();
	private final KafkaTransport transport = new KafkaTransport(new KafkaClients()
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

		@Override
		public void createTopic(Properties properties, String topic)
		{
			created.add(topic);
		}
	});

	private static final Map<String, String> SETTINGS = Map.of("kafka.bootstrapServers", "kafka1:9093", "kafka.security", "sasl_ssl",
			"kafka.username", "pontis", "kafka.password", "Kafka-Pw-1", "kafka.trustCertificate", "-----BEGIN CERTIFICATE-----");

	@AfterEach
	void stop()
	{
		transport.close();
	}

	private static ConsumerRecord<String, byte[]> record(long offset, String correlationId)
	{
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("cif.pipeline", 0, offset, null, ("{\"id\":\"" + correlationId + "\"}")
				.getBytes(StandardCharsets.UTF_8));
		record.headers().add("pontis-correlation-id", correlationId.getBytes(StandardCharsets.UTF_8));
		return record;
	}

	@Test
	void sendCreatesTheTopicOnceAndCarriesTheCorrelationId()
	{
		transport.send(SETTINGS, "pipeline", "CIF-2026-0000201", "{}");
		transport.send(SETTINGS, "pipeline", "CIF-2026-0000202", "{}");
		assertEquals(List.of("cif.pipeline"), created);
		ProducerRecord<String, byte[]> first = producer.history().get(0);
		assertEquals("cif.pipeline", first.topic());
		assertEquals("CIF-2026-0000201", new String(first.headers().lastHeader("pontis-correlation-id").value(), StandardCharsets.UTF_8));

		Properties config = configurations.get(0);
		assertEquals("all", config.get("acks"));
		assertEquals("true", config.get("enable.idempotence"));
		assertEquals("SASL_SSL", config.get("security.protocol"));
		assertEquals("PEM", config.get("ssl.truststore.type"));

		assertThrows(IllegalArgumentException.class, () -> transport.send(Map.of(), "other", "c", "{}"));
		assertThrows(IllegalArgumentException.class, () -> transport.send(Map.of("kafka.bootstrapServers", "k:1", "kafka.security", "sasl_ssl",
				"kafka.username", "pontis"), "other", "c", "{}"));
	}

	@Test
	void readsInOrderCommitsEachRequestAndReadsAgainOneNotHandled() throws Exception
	{
		consumer.schedulePollTask(() ->
		{
			consumer.rebalance(List.of(TOPIC));
			consumer.updateBeginningOffsets(Map.of(TOPIC, 0L));
			for (int i = 0; i < 3; i++)
			{
				consumer.addRecord(record(i, "CIF-2026-000030" + i));
			}
		});
		// the broker gives again the records after the seek
		consumer.schedulePollTask(() ->
		{
			consumer.addRecord(record(1, "CIF-2026-0000301"));
			consumer.addRecord(record(2, "CIF-2026-0000302"));
		});

		List<String> handled = new CopyOnWriteArrayList<>();
		transport.consume(SETTINGS, "pipeline", 0, (correlationId, payload) ->
		{
			boolean first = !handled.contains(correlationId);
			handled.add(correlationId);
			// the second request is not handled the first time (profile being reloaded)
			return !(first && correlationId.endsWith("301"));
		});
		for (int i = 0; i < 100 && handled.size() < 4; i++)
		{
			Thread.sleep(50);
		}
		assertEquals(List.of("CIF-2026-0000300", "CIF-2026-0000301", "CIF-2026-0000301", "CIF-2026-0000302"), handled);
		for (int i = 0; i < 50 && (consumer.committed(Set.of(TOPIC)).get(TOPIC) == null
				|| consumer.committed(Set.of(TOPIC)).get(TOPIC).offset() < 3); i++)
		{
			Thread.sleep(50);
		}
		assertEquals(3L, consumer.committed(Set.of(TOPIC)).get(TOPIC).offset());
		assertEquals("reading cif.pipeline", transport.state("pipeline"));

		Properties config = configurations.get(0);
		assertEquals("pontis-cif.pipeline", config.get("group.id"));
		assertEquals("false", config.get("enable.auto.commit"));
		assertEquals("earliest", config.get("auto.offset.reset"));

		transport.stop("pipeline");
		assertNull(transport.state("pipeline"));
		assertTrue(consumer.closed());
	}
}

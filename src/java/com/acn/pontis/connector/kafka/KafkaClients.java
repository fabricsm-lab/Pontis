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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Creates the Kafka clients of the connector and of the transport (replaced by mock clients in the tests). The serializers are given as
 * instances and the context class loader is the one of kafka-clients, so that nothing is loaded by name from the
 * bundle of the caller.
 */
interface KafkaClients
{
	/** Clients of kafka-clients. */
	KafkaClients DEFAULT = new KafkaClients()
	{
		@Override
		public Producer<String, byte[]> producer(Properties properties)
		{
			ClassLoader loader = Thread.currentThread().getContextClassLoader();
			try
			{
				Thread.currentThread().setContextClassLoader(KafkaProducer.class.getClassLoader());
				return new KafkaProducer<>(properties, new StringSerializer(), new ByteArraySerializer());
			}
			finally
			{
				Thread.currentThread().setContextClassLoader(loader);
			}
		}

		@Override
		public Consumer<String, byte[]> consumer(Properties properties)
		{
			ClassLoader loader = Thread.currentThread().getContextClassLoader();
			try
			{
				Thread.currentThread().setContextClassLoader(KafkaConsumer.class.getClassLoader());
				return new KafkaConsumer<>(properties, new StringDeserializer(), new ByteArrayDeserializer());
			}
			finally
			{
				Thread.currentThread().setContextClassLoader(loader);
			}
		}
	};

	/**
	 * Create a producer.
	 *
	 * @param properties client configuration
	 * @return producer
	 */
	Producer<String, byte[]> producer(Properties properties);

	/**
	 * Create a consumer.
	 *
	 * @param properties client configuration
	 * @return consumer
	 */
	Consumer<String, byte[]> consumer(Properties properties);

	/**
	 * Create a topic with one partition (transport of a profile: the order of its requests is kept, D-56), nothing when
	 * it exists.
	 *
	 * @param properties client configuration
	 * @param topic      topic
	 * @throws Exception when it cannot be created
	 */
	default void createTopic(Properties properties, String topic) throws Exception
	{
		ClassLoader loader = Thread.currentThread().getContextClassLoader();
		Thread.currentThread().setContextClassLoader(Admin.class.getClassLoader());
		try (Admin admin = Admin.create(properties))
		{
			admin.createTopics(List.of(new NewTopic(topic, Optional.of(1), Optional.empty()))).all().get(30, TimeUnit.SECONDS);
		}
		catch (ExecutionException e)
		{
			if (!(e.getCause() instanceof TopicExistsException)) throw e;
		}
		catch (TimeoutException e)
		{
			throw new IllegalStateException("topic " + topic + " not created within 30 s");
		}
		finally
		{
			Thread.currentThread().setContextClassLoader(loader);
		}
	}
}

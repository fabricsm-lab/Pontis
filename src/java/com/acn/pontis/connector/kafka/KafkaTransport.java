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

import com.acn.pontis.api.transport.ProfileTransport;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Kafka transport of the profile queues (D-56, D-127), in the bundle of the kafka connector: the new requests of a
 * profile are records of the topic <code>cif.&lt;PROFILE&gt;</code> (one partition, created when missing, so their order
 * is kept), read by one thread per profile in the consumer group <code>pontis-cif.&lt;PROFILE&gt;</code>. The offset of a
 * request is committed once Pontis has handled it (its retries and its dead-letter queue are on the broker of the
 * node); a request not handled is read again. Delivery is at least once: a request read twice is a duplicate for the
 * idempotency of Pontis.
 * <p>
 * Settings (node configuration): <code>kafka.bootstrapServers</code>, <code>kafka.security</code>,
 * <code>kafka.sasl.mechanism</code>, <code>kafka.username</code>, <code>kafka.password</code> (local store),
 * <code>kafka.trustCertificate</code> (PEM text). Kafka masks the SASL configuration and the certificates in its logs.
 */
public final class KafkaTransport implements ProfileTransport, AutoCloseable
{
	/** Name of the transport. */
	public static final String NAME = "kafka";
	/** Header with the correlationId of a request. */
	static final String CORRELATION_HEADER = "pontis-correlation-id";
	static final String SERVERS = "kafka.bootstrapServers";
	static final String SECURITY = "kafka.security";
	static final String MECHANISM = "kafka.sasl.mechanism";
	static final String USERNAME = "kafka.username";
	static final String PASSWORD = "kafka.password";
	static final String TRUST = "kafka.trustCertificate";

	private static final Logger log = LoggerFactory.getLogger(KafkaTransport.class);
	private static final long SEND_TIMEOUT_MS = 20000;
	private static final long RETRY_PAUSE_MS = 1000;
	private static final long ERROR_PAUSE_MS = 5000;

	private final KafkaClients clients;
	private final Map<String, Reader> readers = new ConcurrentHashMap<>();
	private final Set<String> topics = ConcurrentHashMap.newKeySet();
	private String producerFingerprint;
	private Producer<String, byte[]> producer;

	/**
	 * Create the transport.
	 */
	public KafkaTransport()
	{
		this(KafkaClients.DEFAULT);
	}

	KafkaTransport(KafkaClients clients)
	{
		this.clients = clients;
	}

	@Override
	public String name()
	{
		return NAME;
	}

	/**
	 * Get the topic of a profile.
	 *
	 * @param interfaceId profile
	 * @return <code>cif.&lt;interfaceId&gt;</code>
	 */
	static String topic(String interfaceId)
	{
		return "cif." + interfaceId;
	}

	@Override
	public void send(Map<String, String> settings, String interfaceId, String correlationId, String payload)
	{
		String topic = topic(interfaceId);
		ensureTopic(settings, topic);
		ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, null, null, payload.getBytes(StandardCharsets.UTF_8));
		if (correlationId != null) record.headers().add(CORRELATION_HEADER, correlationId.getBytes(StandardCharsets.UTF_8));
		try
		{
			producer(settings).send(record).get(SEND_TIMEOUT_MS, TimeUnit.MILLISECONDS);
		}
		catch (ExecutionException e)
		{
			closeProducer();
			throw new IllegalStateException("request not put on " + topic + " (" + e.getCause().getClass().getSimpleName() + ")");
		}
		catch (TimeoutException e)
		{
			closeProducer();
			throw new IllegalStateException("request not acknowledged by Kafka within " + SEND_TIMEOUT_MS / 1000 + " s");
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			throw new IllegalStateException("send interrupted");
		}
		catch (KafkaException e)
		{
			closeProducer();
			throw new IllegalStateException("request not put on " + topic + " (" + e.getClass().getSimpleName() + ")");
		}
	}

	@Override
	public synchronized void consume(Map<String, String> settings, String interfaceId, int rateLimit, RequestHandler handler)
	{
		String fingerprint = fingerprint(settings) + "|" + rateLimit;
		Reader reader = readers.get(interfaceId);
		if (reader != null && reader.fingerprint.equals(fingerprint) && reader.isAlive()) return;
		stop(interfaceId);
		Properties properties = common(settings);
		ensureTopic(settings, topic(interfaceId));
		reader = new Reader(interfaceId, fingerprint, properties, rateLimit, handler);
		readers.put(interfaceId, reader);
		reader.start();
		log.info("Kafka transport: reading {} ({})", topic(interfaceId), rateLimit > 0 ? rateLimit + "/s" : "no rate limit");
	}

	@Override
	public void stop(String interfaceId)
	{
		Reader reader = readers.remove(interfaceId);
		if (reader == null) return;
		reader.finish();
		log.info("Kafka transport: reading of {} stopped", topic(interfaceId));
	}

	@Override
	public String state(String interfaceId)
	{
		Reader reader = readers.get(interfaceId);
		return reader != null ? reader.state : null;
	}

	@Override
	public void close()
	{
		for (String id : List.copyOf(readers.keySet()))
		{
			stop(id);
		}
		closeProducer();
	}

	private void ensureTopic(Map<String, String> settings, String topic)
	{
		if (topics.contains(topic)) return;
		try
		{
			clients.createTopic(common(settings), topic);
			topics.add(topic);
		}
		catch (IllegalArgumentException e)
		{
			throw e;
		}
		catch (Exception e)
		{
			// not allowed to create topics: it must exist (created by the Kafka administrator with one partition)
			log.warn("Kafka transport: topic {} not created ({}); it must exist with one partition", topic, e.getClass().getSimpleName());
			topics.add(topic);
		}
	}

	private synchronized Producer<String, byte[]> producer(Map<String, String> settings)
	{
		String fingerprint = fingerprint(settings);
		if (producer != null && fingerprint.equals(producerFingerprint)) return producer;
		closeProducer();
		Properties properties = common(settings);
		properties.put("client.id", "pontis-transport");
		properties.put("acks", "all");
		properties.put("enable.idempotence", "true");
		properties.put("linger.ms", "0");
		properties.put("request.timeout.ms", "10000");
		properties.put("delivery.timeout.ms", "15000");
		properties.put("max.block.ms", "10000");
		producer = clients.producer(properties);
		producerFingerprint = fingerprint;
		return producer;
	}

	private synchronized void closeProducer()
	{
		if (producer == null) return;
		try
		{
			producer.close(Duration.ofSeconds(5));
		}
		catch (RuntimeException e)
		{
			log.debug("Kafka producer closed with an error: {}", e.getClass().getSimpleName());
		}
		producer = null;
		producerFingerprint = null;
	}

	/**
	 * Settings shared by producer, consumers and admin: servers, security (TLS with the trusted certificates, SASL
	 * PLAIN or SCRAM).
	 */
	static Properties common(Map<String, String> settings)
	{
		String servers = settings.get(SERVERS);
		if (servers == null || servers.trim().isEmpty()) throw new IllegalArgumentException(SERVERS + " is not set");
		Properties properties = new Properties();
		properties.put("bootstrap.servers", servers.trim());
		String security = settings.getOrDefault(SECURITY, "plaintext").toUpperCase(Locale.ROOT);
		if (!List.of("PLAINTEXT", "SSL", "SASL_SSL", "SASL_PLAINTEXT").contains(security)) throw new IllegalArgumentException(SECURITY + " not valid");
		properties.put("security.protocol", security);
		if (security.startsWith("SASL"))
		{
			String username = settings.get(USERNAME);
			String password = settings.get(PASSWORD);
			if (username == null) throw new IllegalArgumentException(USERNAME + " is not set");
			if (password == null) throw new IllegalArgumentException(PASSWORD + " is not set in the local store");
			String mechanism = settings.getOrDefault(MECHANISM, "SCRAM-SHA-512").toUpperCase(Locale.ROOT);
			String module = "PLAIN".equals(mechanism) ? "org.apache.kafka.common.security.plain.PlainLoginModule"
					: "org.apache.kafka.common.security.scram.ScramLoginModule";
			properties.put("sasl.mechanism", mechanism);
			properties.put("sasl.jaas.config", module + " required username=\"" + jaas(username) + "\" password=\"" + jaas(password) + "\";");
		}
		String trust = settings.get(TRUST);
		if (trust != null && security.contains("SSL"))
		{
			properties.put("ssl.truststore.type", "PEM");
			properties.put("ssl.truststore.certificates", trust);
		}
		return properties;
	}

	private static String jaas(String value)
	{
		return value.replace("\\", "\\\\").replace("\"", "\\\"");
	}

	private static String fingerprint(Map<String, String> settings)
	{
		StringBuilder text = new StringBuilder();
		for (Map.Entry<String, String> setting : new TreeMap<>(settings).entrySet())
		{
			text.append(setting.getKey()).append('=').append(setting.getValue()).append('\n');
		}
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.toString().getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	/**
	 * Reader of the topic of one profile: one thread, one request at a time, the offset committed after each one.
	 */
	private final class Reader extends Thread
	{
		private final String interfaceId;
		private final String fingerprint;
		private final Properties properties;
		private final int rateLimit;
		private final RequestHandler handler;
		private volatile boolean running = true;
		private volatile Consumer<String, byte[]> consumer;
		private volatile String state = "starting";
		private long lastHandled;

		private Reader(String interfaceId, String fingerprint, Properties properties, int rateLimit, RequestHandler handler)
		{
			super("pontis-kafka-" + interfaceId);
			setDaemon(true);
			this.interfaceId = interfaceId;
			this.fingerprint = fingerprint;
			this.properties = properties;
			this.rateLimit = rateLimit;
			this.handler = handler;
		}

		@Override
		public void run()
		{
			while (running)
			{
				try
				{
					read();
				}
				catch (WakeupException e)
				{
					// stopped
				}
				catch (KafkaException | IllegalStateException e)
				{
					state = "error: " + e.getClass().getSimpleName() + ", reconnecting";
					log.error("Kafka transport: reading of {} failed ({}), again in {} s", topic(interfaceId), e.getClass().getSimpleName(), ERROR_PAUSE_MS / 1000);
					pause(ERROR_PAUSE_MS);
				}
				finally
				{
					closeConsumer();
				}
			}
			state = "stopped";
		}

		private void read()
		{
			Properties config = new Properties();
			config.putAll(properties);
			config.put("client.id", "pontis-cif." + interfaceId);
			config.put("group.id", "pontis-cif." + interfaceId);
			config.put("enable.auto.commit", "false");
			// a request put on the topic before the first reading is not lost
			config.put("auto.offset.reset", "earliest");
			config.put("max.poll.records", "10");
			// one request may last as long as the send timeout of its profile, ten of them in one poll
			config.put("max.poll.interval.ms", "3600000");
			consumer = clients.consumer(config);
			consumer.subscribe(List.of(topic(interfaceId)));
			state = "reading " + topic(interfaceId);
			while (running)
			{
				ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(1));
				for (ConsumerRecord<String, byte[]> record : records)
				{
					if (!running) return;
					pace();
					String correlationId = correlationId(record);
					TopicPartition partition = new TopicPartition(record.topic(), record.partition());
					if (handler.handle(correlationId, record.value() != null ? new String(record.value(), StandardCharsets.UTF_8) : ""))
					{
						consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
					}
					else
					{
						// not handled (profile being unloaded): read it again later, the records after it too
						consumer.seek(partition, record.offset());
						pause(RETRY_PAUSE_MS);
						break;
					}
				}
			}
		}

		private void pace()
		{
			if (rateLimit <= 0) return;
			long wait = lastHandled + 1000L / rateLimit - System.currentTimeMillis();
			if (wait > 0) pause(wait);
			lastHandled = System.currentTimeMillis();
		}

		private void finish()
		{
			running = false;
			Consumer<String, byte[]> current = consumer;
			// never interrupted: the request in progress (an external call) ends normally
			if (current != null) current.wakeup();
			try
			{
				// the request in progress ends first
				join(TimeUnit.MINUTES.toMillis(5));
			}
			catch (InterruptedException e)
			{
				Thread.currentThread().interrupt();
			}
		}

		private void closeConsumer()
		{
			Consumer<String, byte[]> current = consumer;
			consumer = null;
			if (current == null) return;
			try
			{
				current.close(Duration.ofSeconds(5));
			}
			catch (RuntimeException e)
			{
				log.debug("Kafka consumer of {} closed with an error: {}", interfaceId, e.getClass().getSimpleName());
			}
		}

		private void pause(long millis)
		{
			try
			{
				Thread.sleep(millis);
			}
			catch (InterruptedException e)
			{
				// stop asked: the loop ends on running
			}
		}
	}

	private static String correlationId(ConsumerRecord<String, byte[]> record)
	{
		Header header = record.headers().lastHeader(CORRELATION_HEADER);
		return header != null ? new String(header.value(), StandardCharsets.UTF_8) : null;
	}
}

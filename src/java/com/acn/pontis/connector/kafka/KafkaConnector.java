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
import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Connector <code>kafka</code> (feature <code>pontis-kafka</code>, D-126): topics of external Kafka clusters
 * (kafka-clients). The Kafka transport of a profile (D-56) is a separate, later step.
 * <ul>
 * <li>Outbound: CreateEntry produces the OUT body to <code>kafka.topic</code>, key <code>kafka.key</code>, headers
 * <code>kafka.headers</code> and <code>pontis-correlation-id</code>; idempotent producer, <code>acks=all</code>; the
 * answer gives topic, partition and offset.</li>
 * <li>Inbound: an inbound asynchronous message with <code>poll.interval</code> and <code>poll.path</code> (a topic)
 * reads at most <code>kafka.maxMessages</code> records per poll in the consumer group <code>kafka.groupId</code>, each
 * record an item. Offsets are committed only up to the first record not delivered yet; the poll after a failed
 * delivery reads again from that record (the records delivered after it come again and are recognised as duplicates).
 * A refused record is copied to <code>kafka.errorTopic</code> when set.</li>
 * </ul>
 */
public class KafkaConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "kafka";
	static final String SERVERS = "kafka.bootstrapServers";
	static final String SECURITY = "kafka.security";
	static final String MECHANISM = "kafka.sasl.mechanism";
	static final String USERNAME = "kafka.username";
	static final String PASSWORD = "kafka.password";
	static final String TOPIC = "kafka.topic";
	static final String KEY = "kafka.key";
	static final String HEADERS = "kafka.headers";
	static final String BODY_TYPE = "kafka.bodyType";
	static final String GROUP_ID = "kafka.groupId";
	static final String OFFSET_RESET = "kafka.offsetReset";
	static final String MAX_MESSAGES = "kafka.maxMessages";
	static final String ERROR_TOPIC = "kafka.errorTopic";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";
	/** Header with the correlation ID of the CIF message. */
	static final String CORRELATION_HEADER = "pontis-correlation-id";

	private static final Logger log = LoggerFactory.getLogger(KafkaConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern TOPIC_NAME = Pattern.compile("[A-Za-z0-9._-]{1,249}");
	private static final Pattern HEADER_NAME = Pattern.compile("[A-Za-z0-9._-]{1,100}");
	private static final Duration TEST_LIMIT = Duration.ofSeconds(10);
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_.]*)\\}");

	private final ConnectorDescriptor descriptor;
	private final KafkaClients clients;
	private final Map<String, Client<Producer<String, byte[]>>> producers = new ConcurrentHashMap<>();
	private final Map<String, Receiver> receivers = new ConcurrentHashMap<>();

	private static class Client<T>
	{
		final String fingerprint;
		final T client;

		Client(String fingerprint, T client)
		{
			this.fingerprint = fingerprint;
			this.client = client;
		}
	}

	/** Consumer of a polled topic with the records read and not acknowledged yet, by partition. */
	private static final class Receiver extends Client<Consumer<String, byte[]>>
	{
		final Map<TopicPartition, TreeSet<Long>> pending = new HashMap<>();
		final Map<TopicPartition, Long> next = new HashMap<>();
		final Map<String, ConsumerRecord<String, byte[]>> records = new HashMap<>();

		Receiver(String fingerprint, Consumer<String, byte[]> consumer)
		{
			super(fingerprint, consumer);
		}
	}

	/**
	 * Create the connector.
	 *
	 * @param version version of the connector bundle
	 */
	public KafkaConnector(String version)
	{
		this(version, KafkaClients.DEFAULT);
	}

	KafkaConnector(String version, KafkaClients clients)
	{
		this.descriptor = descriptor(version);
		this.clients = clients;
	}

	@Override
	public ConnectorDescriptor descriptor()
	{
		return descriptor;
	}

	@Override
	public ConnectorResult execute(ConnectorCall call)
	{
		String type = call.messageType() != null ? call.messageType() : "";
		if ("GetEntryList".equals(type) && call.messageSetting(POLL_PATH, null) != null) return poll(call);
		if ("CreateEntry".equals(type) || "UpdateEntry".equals(type)) return send(call);
		throw config("message type " + type + " not supported by kafka (CreateEntry produces, an inbound message polls a topic)");
	}

	/**
	 * Acknowledge a polled record and commit the offsets up to the first record not acknowledged; a refused record is
	 * copied to the error topic first.
	 */
	@Override
	public void polled(ConnectorCall call, String item, String outcome)
	{
		String id;
		try
		{
			id = MAPPER.readTree(item).path("messageId").asText(null);
		}
		catch (JsonProcessingException e)
		{
			return;
		}
		Receiver receiver = receivers.get(receiverKey(call));
		if (id == null || receiver == null) return;
		synchronized (receiver)
		{
			ConsumerRecord<String, byte[]> record = receiver.records.remove(id);
			if (record == null) return;
			if (PontisConnector.REFUSED.equals(outcome)) toErrorTopic(call, record);
			TopicPartition partition = new TopicPartition(record.topic(), record.partition());
			TreeSet<Long> pending = receiver.pending.get(partition);
			if (pending != null) pending.remove(record.offset());
			long committable = pending != null && !pending.isEmpty() ? pending.first() : receiver.next.get(partition);
			try
			{
				receiver.client.commitSync(Map.of(partition, new OffsetAndMetadata(committable)), call.timeout());
			}
			catch (KafkaException e)
			{
				close(receivers.remove(receiverKey(call)));
				throw failure(e, false);
			}
		}
	}

	/**
	 * Connectivity test: <code>connect</code>, the topics of the cluster read with the settings of the instance (at most
	 * 10 s).
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		long start = System.nanoTime();
		Properties properties = common(call);
		properties.put("group.id", "pontis-test-" + call.interfaceId());
		Consumer<String, byte[]> consumer = null;
		try
		{
			consumer = clients.consumer(properties);
			// a missing cluster is reported within 10 s at most
			Duration limit = call.timeout().compareTo(TEST_LIMIT) < 0 ? call.timeout() : TEST_LIMIT;
			int topics = consumer.listTopics(limit).size();
			return List.of(TestStep.ok("connect", start, topics + " topics visible"));
		}
		catch (KafkaException e)
		{
			return List.of(TestStep.failed("connect", start, failure(e, false)));
		}
		catch (ConnectorException e)
		{
			return List.of(TestStep.failed("connect", start, e));
		}
		finally
		{
			if (consumer != null) consumer.close(Duration.ofSeconds(2));
		}
	}

	/**
	 * Close the Kafka clients (bundle stopped).
	 */
	public void close()
	{
		for (String key : new ArrayList<>(producers.keySet()))
		{
			close(producers.remove(key));
		}
		for (String key : new ArrayList<>(receivers.keySet()))
		{
			close(receivers.remove(key));
		}
	}

	private ConnectorResult send(ConnectorCall call)
	{
		String topic = topic(call.messageSetting(TOPIC, null), TOPIC);
		JsonNode request = request(call.body());
		String key = call.messageSetting(KEY, null) != null ? resolve(call.messageSetting(KEY, null), request) : null;
		ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, null, key, value(call, request));
		headers(call, request, record);
		if (call.correlationId() != null) record.headers().add(CORRELATION_HEADER, call.correlationId().getBytes(StandardCharsets.UTF_8));
		Producer<String, byte[]> producer = producer(call);
		try
		{
			RecordMetadata metadata = producer.send(record).get(Math.max(1, call.timeout().toMillis()), TimeUnit.MILLISECONDS);
			log.info("{} {}: record produced to {}-{}@{}", call.interfaceId(), call.correlationId(), metadata.topic(), metadata.partition(),
					metadata.offset());
			ObjectNode answer = MAPPER.createObjectNode();
			answer.put("topic", metadata.topic());
			answer.put("partition", metadata.partition());
			answer.put("offset", metadata.offset());
			return ConnectorResult.ok(200, Map.of(), answer.toString(), "application/json");
		}
		catch (ExecutionException e)
		{
			Throwable cause = e.getCause();
			if (cause instanceof KafkaException) throw failure((KafkaException) cause, true);
			throw new ConnectorException("CIF-503", "kafka", "record not produced (" + cause.getClass().getSimpleName() + ")", true);
		}
		catch (TimeoutException e)
		{
			throw new ConnectorException("CIF-504", "timeout", "record not acknowledged within the timeout", true);
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			throw new ConnectorException("CIF-503", "kafka", "send interrupted", true);
		}
		catch (KafkaException e)
		{
			close(producers.remove(call.interfaceId()));
			throw failure(e, true);
		}
	}

	private ConnectorResult poll(ConnectorCall call)
	{
		String topic = topic(call.messageSetting(POLL_PATH, null), POLL_PATH);
		Receiver receiver = receiver(call, topic);
		synchronized (receiver)
		{
			try
			{
				// records of the last poll not acknowledged (failed delivery) are read again
				for (Map.Entry<TopicPartition, TreeSet<Long>> entry : receiver.pending.entrySet())
				{
					if (!entry.getValue().isEmpty()) receiver.client.seek(entry.getKey(), entry.getValue().first());
				}
				receiver.pending.clear();
				receiver.records.clear();
				ConsumerRecords<String, byte[]> records = receiver.client.poll(Duration.ofMillis(Math.min(2000, call.timeout().toMillis())));
				ArrayNode items = MAPPER.createArrayNode();
				for (ConsumerRecord<String, byte[]> record : records)
				{
					String id = record.topic() + "-" + record.partition() + "@" + record.offset();
					TopicPartition partition = new TopicPartition(record.topic(), record.partition());
					receiver.pending.computeIfAbsent(partition, p -> new TreeSet<>()).add(record.offset());
					receiver.next.merge(partition, record.offset() + 1, Math::max);
					receiver.records.put(id, record);
					items.add(item(id, record));
				}
				return ConnectorResult.ok(200, Map.of(), items.toString(), "application/json");
			}
			catch (KafkaException e)
			{
				close(receivers.remove(receiverKey(call)));
				throw failure(e, false);
			}
		}
	}

	private static ObjectNode item(String id, ConsumerRecord<String, byte[]> record)
	{
		ObjectNode item = MAPPER.createObjectNode();
		item.put("messageId", id);
		item.put("topic", record.topic());
		item.put("partition", record.partition());
		item.put("offset", record.offset());
		item.put("key", record.key());
		item.put("lastUpdate", Instant.ofEpochMilli(record.timestamp()).toString());
		ObjectNode headers = item.putObject("headers");
		for (Header header : record.headers())
		{
			String text = text(header.value());
			headers.put(header.key(), text != null ? text : Base64.getEncoder().encodeToString(header.value()));
		}
		String text = text(record.value());
		if (text != null) item.put("body", text);
		else item.put("bodyBase64", Base64.getEncoder().encodeToString(record.value()));
		return item;
	}

	private void toErrorTopic(ConnectorCall call, ConsumerRecord<String, byte[]> record)
	{
		String errorTopic = call.messageSetting(ERROR_TOPIC, null);
		if (errorTopic == null)
		{
			log.warn("{} {}: record {}-{}@{} refused and skipped (no {})", call.interfaceId(), call.messageId(), record.topic(), record.partition(),
					record.offset(), ERROR_TOPIC);
			return;
		}
		ProducerRecord<String, byte[]> copy = new ProducerRecord<>(topic(errorTopic, ERROR_TOPIC), null, record.key(), record.value(), record.headers());
		try
		{
			producer(call).send(copy).get(Math.max(1, call.timeout().toMillis()), TimeUnit.MILLISECONDS);
			log.warn("{} {}: record {}-{}@{} copied to {} (refused)", call.interfaceId(), call.messageId(), record.topic(), record.partition(),
					record.offset(), errorTopic);
		}
		catch (ExecutionException | TimeoutException e)
		{
			throw new ConnectorException("CIF-503", "kafka", "refused record not copied to " + errorTopic, true);
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			throw new ConnectorException("CIF-503", "kafka", "copy interrupted", true);
		}
	}

	private synchronized Producer<String, byte[]> producer(ConnectorCall call)
	{
		String fingerprint = fingerprint(call);
		Client<Producer<String, byte[]>> client = producers.get(call.interfaceId());
		if (client != null && client.fingerprint.equals(fingerprint)) return client.client;
		close(producers.remove(call.interfaceId()));
		Properties properties = common(call);
		int timeout = (int) Math.max(1000, call.timeout().toMillis());
		properties.put("acks", "all");
		properties.put("enable.idempotence", "true");
		properties.put("linger.ms", "0");
		properties.put("request.timeout.ms", String.valueOf(timeout));
		properties.put("delivery.timeout.ms", String.valueOf(timeout));
		properties.put("max.block.ms", String.valueOf(timeout));
		client = new Client<>(fingerprint, clients.producer(properties));
		producers.put(call.interfaceId(), client);
		return client.client;
	}

	private synchronized Receiver receiver(ConnectorCall call, String topic)
	{
		String fingerprint = fingerprint(call) + topic + call.messageSetting(GROUP_ID, "") + call.messageSetting(OFFSET_RESET, "")
				+ call.messageSetting(MAX_MESSAGES, "");
		Receiver receiver = receivers.get(receiverKey(call));
		if (receiver != null && receiver.fingerprint.equals(fingerprint)) return receiver;
		close(receivers.remove(receiverKey(call)));
		Properties properties = common(call);
		properties.put("group.id", call.messageSetting(GROUP_ID, "pontis-" + call.interfaceId() + "-" + call.messageId()));
		properties.put("enable.auto.commit", "false");
		String reset = call.messageSetting(OFFSET_RESET, "latest");
		if (!"latest".equals(reset) && !"earliest".equals(reset)) throw config(OFFSET_RESET + " must be latest or earliest");
		properties.put("auto.offset.reset", reset);
		properties.put("max.poll.records", String.valueOf(number(call.messageSetting(MAX_MESSAGES, null), MAX_MESSAGES, 100, 1, 1000)));
		// the poll interval of Pontis may be long: the consumer stays in its group between polls
		properties.put("max.poll.interval.ms", "3600000");
		Consumer<String, byte[]> consumer = clients.consumer(properties);
		consumer.subscribe(List.of(topic));
		receiver = new Receiver(fingerprint, consumer);
		receivers.put(receiverKey(call), receiver);
		return receiver;
	}

	/**
	 * Settings shared by producers and consumers: servers, client ID, security (TLS with the trust certificate of the
	 * instance, SASL PLAIN or SCRAM). Kafka masks the SASL configuration and the certificates in its own logs.
	 */
	private static Properties common(ConnectorCall call)
	{
		String servers = call.setting(SERVERS, null);
		if (servers == null || servers.trim().isEmpty()) throw config(SERVERS + " is missing");
		Properties properties = new Properties();
		properties.put("bootstrap.servers", servers.trim());
		properties.put("client.id", "pontis-" + call.interfaceId());
		int timeout = (int) Math.max(1000, call.timeout().toMillis());
		properties.put("default.api.timeout.ms", String.valueOf(timeout));
		String security = call.setting(SECURITY, "plaintext").toUpperCase(Locale.ROOT);
		if (!List.of("PLAINTEXT", "SSL", "SASL_SSL", "SASL_PLAINTEXT").contains(security)) throw config(SECURITY + " not valid");
		properties.put("security.protocol", security);
		if (security.startsWith("SASL"))
		{
			String username = call.setting(USERNAME, null);
			String password = call.setting(PASSWORD, null);
			if (username == null) throw config(SECURITY + " " + security.toLowerCase(Locale.ROOT) + " needs " + USERNAME);
			if (password == null) throw new ConnectorException("CIF-424", "secrets", PASSWORD + " is not set on this node", false);
			String mechanism = call.setting(MECHANISM, "SCRAM-SHA-512").toUpperCase(Locale.ROOT);
			String module;
			if ("PLAIN".equals(mechanism)) module = "org.apache.kafka.common.security.plain.PlainLoginModule";
			else if ("SCRAM-SHA-256".equals(mechanism) || "SCRAM-SHA-512".equals(mechanism)) module = "org.apache.kafka.common.security.scram.ScramLoginModule";
			else throw config(MECHANISM + " must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512");
			properties.put("sasl.mechanism", mechanism);
			properties.put("sasl.jaas.config", module + " required username=\"" + jaas(username) + "\" password=\"" + jaas(password) + "\";");
		}
		if (call.trustCertificate() != null && security.contains("SSL"))
		{
			properties.put("ssl.truststore.type", "PEM");
			properties.put("ssl.truststore.certificates", call.trustCertificate());
		}
		return properties;
	}

	private static String jaas(String value)
	{
		return value.replace("\\", "\\\\").replace("\"", "\\\"");
	}

	private static byte[] value(ConnectorCall call, JsonNode request)
	{
		String body = call.body() != null ? call.body() : "";
		if (!"bytes".equalsIgnoreCase(call.messageSetting(BODY_TYPE, "text")) || !request.hasNonNull("contentBase64"))
		{
			return body.getBytes(StandardCharsets.UTF_8);
		}
		try
		{
			return Base64.getDecoder().decode(request.get("contentBase64").asText());
		}
		catch (IllegalArgumentException e)
		{
			throw new ConnectorException("CIF-400", "content", "contentBase64 is not base64", false);
		}
	}

	/**
	 * Headers of <code>kafka.headers</code>: <code>name=value</code> pairs separated by commas, a value with
	 * <code>{attribute}</code> of the request.
	 */
	private static void headers(ConnectorCall call, JsonNode request, ProducerRecord<String, byte[]> record)
	{
		String list = call.messageSetting(HEADERS, null);
		if (list == null || list.trim().isEmpty()) return;
		for (String pair : list.split(","))
		{
			int equals = pair.indexOf('=');
			if (equals < 1) throw config(HEADERS + " must be name=value pairs separated by commas");
			String name = pair.substring(0, equals).trim();
			if (!HEADER_NAME.matcher(name).matches() || name.equalsIgnoreCase(CORRELATION_HEADER)) throw config("header " + name + " not allowed");
			record.headers().add(name, resolve(pair.substring(equals + 1).trim(), request).getBytes(StandardCharsets.UTF_8));
		}
	}

	private static String resolve(String template, JsonNode request)
	{
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder out = new StringBuilder();
		while (matcher.find())
		{
			JsonNode node = request;
			for (String step : matcher.group(1).split("\\."))
			{
				node = node != null ? node.get(step) : null;
			}
			if (node == null || node.isNull() || node.isContainerNode())
			{
				throw new ConnectorException("CIF-400", "parameters", "placeholder {" + matcher.group(1) + "} missing in the request", false);
			}
			matcher.appendReplacement(out, Matcher.quoteReplacement(node.asText()));
		}
		matcher.appendTail(out);
		return out.toString();
	}

	private static String text(byte[] value)
	{
		if (value == null) return null;
		try
		{
			return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
					.decode(ByteBuffer.wrap(value)).toString();
		}
		catch (CharacterCodingException e)
		{
			return null;
		}
	}

	/**
	 * CIF code of a Kafka failure: refused login CIF-401, refused access CIF-403, unknown topic CIF-404, record too
	 * large CIF-413, else CIF-503 (retried).
	 */
	static ConnectorException failure(KafkaException e, boolean send)
	{
		if (e instanceof AuthenticationException) return new ConnectorException("CIF-401", "auth", "login refused by the cluster", false);
		if (e instanceof AuthorizationException) return new ConnectorException("CIF-403", "auth", "access refused by the cluster", false);
		if (e instanceof UnknownTopicOrPartitionException) return new ConnectorException("CIF-404", "topic", "topic not found", false);
		if (e instanceof RecordTooLargeException) return new ConnectorException("CIF-413", "size", "record too large for the cluster", false);
		return new ConnectorException("CIF-503", "kafka", (send ? "record not produced (" : "cluster not reachable or failed (")
				+ e.getClass().getSimpleName() + ")", true);
	}

	private static String receiverKey(ConnectorCall call)
	{
		return call.interfaceId() + "|" + call.messageId();
	}

	private static void close(Client<?> client)
	{
		if (client == null) return;
		try
		{
			if (client.client instanceof AutoCloseable) ((AutoCloseable) client.client).close();
		}
		catch (Exception e)
		{
			log.debug("Kafka client closed with an error: {}", e.getClass().getSimpleName());
		}
	}

	private static String topic(String value, String setting)
	{
		if (value == null || !TOPIC_NAME.matcher(value.trim()).matches()) throw config(setting + " missing or not a valid topic name");
		return value.trim();
	}

	private static JsonNode request(String body)
	{
		if (body == null || !body.trim().startsWith("{")) return MAPPER.createObjectNode();
		try
		{
			return MAPPER.readTree(body);
		}
		catch (JsonProcessingException e)
		{
			return MAPPER.createObjectNode();
		}
	}

	private static String fingerprint(ConnectorCall call)
	{
		StringBuilder text = new StringBuilder();
		for (Map.Entry<String, String> setting : new TreeMap<>(call.settings()).entrySet())
		{
			text.append(setting.getKey()).append('=').append(setting.getValue()).append('\n');
		}
		text.append(call.trustCertificate()).append(call.timeout());
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.toString().getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	static int number(String value, String name, int defaultValue, int min, int max)
	{
		if (value == null || value.trim().isEmpty()) return defaultValue;
		try
		{
			int number = Integer.parseInt(value.trim());
			if (number < min || number > max) throw config(name + " must be between " + min + " and " + max);
			return number;
		}
		catch (NumberFormatException e)
		{
			throw config(name + " is not a number");
		}
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	private static ConnectorDescriptor descriptor(String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		properties.add(instance(SERVERS, "Bootstrap servers", PropertyDescriptor.Type.STRING, true, null, order += 10, null,
				"host:port list separated by commas"));
		properties.add(instance(SECURITY, "Security", PropertyDescriptor.Type.CHOICE, false, "plaintext", order += 10,
				List.of("plaintext", "ssl", "sasl_ssl", "sasl_plaintext"), "Security protocol; ssl uses the trust certificate of the instance"));
		properties.add(instance(MECHANISM, "SASL mechanism", PropertyDescriptor.Type.CHOICE, false, "SCRAM-SHA-512", order += 10,
				List.of("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"), "SASL mechanism"));
		properties.add(instance(USERNAME, "User", PropertyDescriptor.Type.STRING, false, null, order += 10, null, "SASL user"));
		properties.add(instance(PASSWORD, "Password", PropertyDescriptor.Type.SECRET, false, null, order += 10, null, "SASL password"));
		properties.add(message(TOPIC, "Topic", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Topic the record is produced to", null));
		properties.add(message(KEY, "Key", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Record key with {attribute} of the request, e.g. {orderId}", null));
		properties.add(message(HEADERS, "Headers", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Record headers name=value separated by commas, a value with {attribute}", null));
		properties.add(message(BODY_TYPE, "Body type", PropertyDescriptor.Type.CHOICE, "text", PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"text (the body, UTF-8) or bytes (contentBase64 of the request)", List.of("text", "bytes")));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: interval of the poll of the topic (at least 10 s)", null));
		properties.add(message(POLL_PATH, "Polled topic", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: topic read", null));
		properties.add(message(GROUP_ID, "Consumer group", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Consumer group; default pontis-<profile>-<message>", null));
		properties.add(message(OFFSET_RESET, "Start", PropertyDescriptor.Type.CHOICE, "latest", PropertyDescriptor.Direction.INBOUND, order += 10,
				"Where a new consumer group starts: latest or earliest", List.of("latest", "earliest")));
		properties.add(message(MAX_MESSAGES, "Records per poll", PropertyDescriptor.Type.INTEGER, "100", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Most records read by one poll", null));
		properties.add(message(ERROR_TOPIC, "Error topic", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Topic of the refused records; none: a refused record is skipped", null));
		return new ConnectorDescriptor(NAME, "Kafka", version, ConnectorDescriptor.Directions.BOTH, "pontis-kafka",
				"Records to and from external Kafka clusters: produce, polled topics with committed offsets", properties);
	}

	private static PropertyDescriptor instance(String name, String label, PropertyDescriptor.Type type, boolean mandatory, String defaultValue,
			int order, List<String> choices, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL, null, mandatory,
				defaultValue, choices, null, true, order, description);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description, List<String> choices)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, false, order, description);
	}
}

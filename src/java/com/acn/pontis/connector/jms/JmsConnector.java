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
import jakarta.jms.BytesMessage;
import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.Destination;
import jakarta.jms.InvalidDestinationException;
import jakarta.jms.JMSException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Connector <code>jms</code> (feature <code>pontis-jms</code>, D-78, D-125): external ActiveMQ Artemis brokers
 * (Jakarta Messaging, Artemis client of the Pontis feature).
 * <ul>
 * <li>Outbound: CreateEntry sends the OUT body to <code>jms.destination</code> (queue or topic), with
 * <code>JMSCorrelationID</code> = correlation ID and the Artemis duplicate ID of the message (a retried send is
 * dropped by the broker); with <code>jms.replyTo</code> it waits for the reply of the same correlation ID within the
 * timeout (request-reply).</li>
 * <li>Inbound: an inbound asynchronous message with <code>poll.interval</code> and <code>poll.path</code> (a queue)
 * receives at most <code>jms.maxMessages</code> per poll, each one an item; a message is acknowledged only once
 * delivered (individual acknowledge), a refused one goes to <code>jms.errorQueue</code>; a message not acknowledged is
 * received again at the next poll.</li>
 * </ul>
 */
public class JmsConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "jms";
	static final String URL = "jms.url";
	static final String USERNAME = "jms.username";
	static final String PASSWORD = "jms.password";
	static final String DESTINATION = "jms.destination";
	static final String BODY_TYPE = "jms.bodyType";
	static final String PROPERTIES = "jms.properties";
	static final String REPLY_TO = "jms.replyTo";
	static final String PERSISTENT = "jms.persistent";
	static final String PRIORITY = "jms.priority";
	static final String TIME_TO_LIVE = "jms.timeToLive";
	static final String MAX_MESSAGES = "jms.maxMessages";
	static final String ERROR_QUEUE = "jms.errorQueue";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";

	private static final Logger log = LoggerFactory.getLogger(JmsConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern NAME_PATTERN = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}");
	private static final Pattern PROPERTY = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_.]*)\\}");
	private static final String DUPLICATE_ID = "_AMQ_DUPL_ID";

	private final ConnectorDescriptor descriptor;
	private final JmsConnections connections = new JmsConnections();

	/**
	 * Create the connector.
	 *
	 * @param version version of the connector bundle
	 */
	public JmsConnector(String version)
	{
		this.descriptor = descriptor(version);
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
		throw config("message type " + type + " not supported by jms (CreateEntry sends, an inbound message polls a queue)");
	}

	/**
	 * Acknowledge a polled message; a refused one is copied to the error queue first.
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
		if (id == null) return;
		JmsConnections.Receiver receiver = connections.receiver(call, queue(call));
		synchronized (receiver)
		{
			Message message = receiver.pending.remove(id);
			if (message == null) return;
			try
			{
				if (PontisConnector.REFUSED.equals(outcome))
				{
					String errorQueue = name(call.messageSetting(ERROR_QUEUE, queue(call) + ".error"), ERROR_QUEUE);
					try (MessageProducer producer = receiver.session.createProducer(receiver.session.createQueue(errorQueue)))
					{
						producer.send(message);
					}
					log.warn("{} {}: message moved to {} (refused)", call.interfaceId(), call.messageId(), errorQueue);
				}
				message.acknowledge();
			}
			catch (JMSException e)
			{
				connections.invalidate(call.interfaceId());
				throw failure(e, false);
			}
		}
	}

	/**
	 * Connectivity test: <code>connect</code>, a connection and login to the broker.
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		long start = System.nanoTime();
		try
		{
			JmsConnections.closeQuietly(JmsConnections.open(call));
			return List.of(TestStep.ok("connect", start, call.setting(URL, "")));
		}
		catch (ConnectorException e)
		{
			return List.of(TestStep.failed("connect", start, e));
		}
	}

	/**
	 * Close the connections (bundle stopped).
	 */
	public void close()
	{
		connections.close();
	}

	private ConnectorResult send(ConnectorCall call)
	{
		String target = call.messageSetting(DESTINATION, null);
		if (target == null) throw config("message " + call.messageId() + " has no " + DESTINATION);
		JsonNode request = request(call.body());
		Connection connection = connections.connection(call);
		boolean sent = false;
		try (Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE))
		{
			Destination destination = destination(session, target);
			Message message = "bytes".equalsIgnoreCase(call.messageSetting(BODY_TYPE, "text")) ? bytes(session, call.body())
					: session.createTextMessage(call.body() != null ? call.body() : "");
			String correlation = call.correlationId() != null ? call.correlationId() : "";
			message.setJMSCorrelationID(correlation);
			message.setStringProperty(DUPLICATE_ID, correlation + "|" + call.messageId());
			properties(call, message, request);
			String replyTo = call.messageSetting(REPLY_TO, null);
			Queue replyQueue = replyTo != null ? session.createQueue(name(replyTo, REPLY_TO)) : null;
			if (replyQueue != null) message.setJMSReplyTo(replyQueue);

			MessageConsumer replies = replyQueue != null
					? session.createConsumer(replyQueue, "JMSCorrelationID = '" + correlation.replace("'", "''") + "'") : null;
			try (MessageProducer producer = session.createProducer(destination))
			{
				producer.setDeliveryMode(Boolean.parseBoolean(call.messageSetting(PERSISTENT, "true")) ? DeliveryMode.PERSISTENT : DeliveryMode.NON_PERSISTENT);
				producer.setPriority(number(call.messageSetting(PRIORITY, null), PRIORITY, 4, 0, 9));
				producer.setTimeToLive(number(call.messageSetting(TIME_TO_LIVE, null), TIME_TO_LIVE, 0, 0, Integer.MAX_VALUE) * 1000L);
				producer.send(message);
				sent = true;
			}
			log.info("{} {}: message sent to {}", call.interfaceId(), call.correlationId(), target);
			ObjectNode answer = MAPPER.createObjectNode();
			answer.put("messageId", message.getJMSMessageID());
			answer.put("destination", target);
			if (replies == null) return json(answer);
			try
			{
				Message reply = replies.receive(Math.max(1, call.timeout().toMillis() - 200));
				if (reply == null) throw new ConnectorException("CIF-504", "timeout", "no reply on " + replyTo + " within the timeout", false);
				return reply(reply);
			}
			finally
			{
				replies.close();
			}
		}
		catch (JMSException e)
		{
			connections.invalidate(call.interfaceId());
			throw failure(e, sent);
		}
	}

	private ConnectorResult poll(ConnectorCall call)
	{
		String queue = queue(call);
		int max = number(call.messageSetting(MAX_MESSAGES, null), MAX_MESSAGES, 100, 1, 1000);
		JmsConnections.Receiver receiver = connections.receiver(call, queue);
		synchronized (receiver)
		{
			try
			{
				// messages of the last poll not acknowledged (failed delivery) come again
				if (!receiver.pending.isEmpty())
				{
					receiver.pending.clear();
					receiver.session.recover();
				}
				ArrayNode items = MAPPER.createArrayNode();
				Message message = receiver.consumer.receive(500);
				while (message != null)
				{
					items.add(item(message, queue));
					receiver.pending.put(message.getJMSMessageID(), message);
					if (items.size() >= max) break;
					message = receiver.consumer.receive(100);
				}
				return json(items);
			}
			catch (JMSException e)
			{
				connections.invalidate(call.interfaceId());
				throw failure(e, false);
			}
		}
	}

	private static ObjectNode item(Message message, String queue) throws JMSException
	{
		ObjectNode item = MAPPER.createObjectNode();
		item.put("messageId", message.getJMSMessageID());
		item.put("correlationId", message.getJMSCorrelationID());
		item.put("destination", queue);
		item.put("lastUpdate", Instant.ofEpochMilli(message.getJMSTimestamp()).toString());
		item.put("redelivered", message.getJMSRedelivered());
		ObjectNode properties = item.putObject("properties");
		Enumeration<?> names = message.getPropertyNames();
		while (names.hasMoreElements())
		{
			String name = String.valueOf(names.nextElement());
			if (name.startsWith("JMSX") || name.startsWith("_AMQ")) continue;
			Object value = message.getObjectProperty(name);
			properties.put(name, value != null ? String.valueOf(value) : null);
		}
		body(message, item);
		return item;
	}

	private static ConnectorResult reply(Message reply) throws JMSException
	{
		if (reply instanceof TextMessage)
		{
			String text = ((TextMessage) reply).getText();
			boolean json = text != null && (text.trim().startsWith("{") || text.trim().startsWith("["));
			return ConnectorResult.ok(200, Map.of(), text != null ? text : "", json ? "application/json" : "text/plain");
		}
		ObjectNode answer = MAPPER.createObjectNode();
		body(reply, answer);
		return json(answer);
	}

	private static void body(Message message, ObjectNode node) throws JMSException
	{
		if (message instanceof TextMessage) node.put("body", ((TextMessage) message).getText());
		else if (message instanceof BytesMessage)
		{
			BytesMessage bytes = (BytesMessage) message;
			bytes.reset();
			byte[] content = new byte[(int) bytes.getBodyLength()];
			bytes.readBytes(content);
			node.put("bodyBase64", Base64.getEncoder().encodeToString(content));
		}
	}

	private static Message bytes(Session session, String body) throws JMSException
	{
		BytesMessage message = session.createBytesMessage();
		JsonNode request = request(body);
		byte[] content;
		try
		{
			content = request.hasNonNull("contentBase64") ? Base64.getDecoder().decode(request.get("contentBase64").asText())
					: (body != null ? body : "").getBytes(StandardCharsets.UTF_8);
		}
		catch (IllegalArgumentException e)
		{
			throw new ConnectorException("CIF-400", "content", "contentBase64 is not base64", false);
		}
		message.writeBytes(content);
		return message;
	}

	/**
	 * Message properties of <code>jms.properties</code>: <code>name=value</code> pairs separated by commas, a value with
	 * <code>{attribute}</code> of the request.
	 */
	private static void properties(ConnectorCall call, Message message, JsonNode request) throws JMSException
	{
		String list = call.messageSetting(PROPERTIES, null);
		if (list == null || list.trim().isEmpty()) return;
		for (String pair : list.split(","))
		{
			int equals = pair.indexOf('=');
			if (equals < 1) throw config(PROPERTIES + " must be name=value pairs separated by commas");
			String name = pair.substring(0, equals).trim();
			if (!PROPERTY.matcher(name).matches() || name.startsWith("JMS") || name.startsWith("_AMQ")) throw config("property " + name + " not allowed");
			message.setStringProperty(name, resolve(pair.substring(equals + 1).trim(), request));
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

	/**
	 * A destination: <code>queue:NAME</code>, <code>topic:NAME</code> or <code>NAME</code> (a queue).
	 */
	static Destination destination(Session session, String value) throws JMSException
	{
		String text = value.trim();
		if (text.startsWith("topic:")) return session.createTopic(name(text.substring(6), DESTINATION));
		if (text.startsWith("queue:")) text = text.substring(6);
		return session.createQueue(name(text, DESTINATION));
	}

	private static String queue(ConnectorCall call)
	{
		String value = call.messageSetting(POLL_PATH, null);
		if (value == null) throw config("message " + call.messageId() + " has no " + POLL_PATH);
		return name(value.startsWith("queue:") ? value.substring(6) : value, POLL_PATH);
	}

	static String name(String value, String setting)
	{
		if (value == null || !NAME_PATTERN.matcher(value.trim()).matches()) throw config(setting + " missing or not a valid destination name");
		return value.trim();
	}

	/**
	 * CIF code of a JMS failure: refused login CIF-401; unknown destination CIF-404; else CIF-503, retried while the
	 * message was not sent (a retried send is dropped by the duplicate detection of Artemis anyway).
	 */
	static ConnectorException failure(JMSException e, boolean sent)
	{
		if (e instanceof JMSSecurityException) return new ConnectorException("CIF-401", "auth", "access refused by the broker", false);
		if (e instanceof InvalidDestinationException) return new ConnectorException("CIF-404", "destination", "destination not found on the broker", false);
		String detail = e.getLinkedException() != null ? e.getLinkedException().getClass().getSimpleName() : e.getClass().getSimpleName();
		return new ConnectorException("CIF-503", "connection", "broker not reachable or failed (" + detail + ")", true, null, null);
	}

	private static ConnectorResult json(JsonNode node)
	{
		return ConnectorResult.ok(200, Map.of(), node.toString(), "application/json");
	}

	private static JsonNode request(String body)
	{
		if (body == null || body.trim().isEmpty() || !body.trim().startsWith("{")) return MAPPER.createObjectNode();
		try
		{
			return MAPPER.readTree(body);
		}
		catch (JsonProcessingException e)
		{
			return MAPPER.createObjectNode();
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
		properties.add(instance(URL, "Broker URL", PropertyDescriptor.Type.STRING, true, null, order += 10,
				"Artemis URL, e.g. tcp://broker:61617?sslEnabled=true or (tcp://a:61616,tcp://b:61616)?ha=true"));
		properties.add(instance(USERNAME, "User", PropertyDescriptor.Type.STRING, false, null, order += 10, "Broker user"));
		properties.add(instance(PASSWORD, "Password", PropertyDescriptor.Type.SECRET, false, null, order += 10, "Password of the broker user"));
		properties.add(message(DESTINATION, "Destination", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"queue:NAME, topic:NAME or NAME (a queue)", null));
		properties.add(message(BODY_TYPE, "Body type", PropertyDescriptor.Type.CHOICE, "text", PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"text (TextMessage) or bytes (BytesMessage: contentBase64 of the request, else the body)", List.of("text", "bytes")));
		properties.add(message(PROPERTIES, "Properties", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Message properties name=value separated by commas, a value with {attribute}, e.g. type=order,orderId={id}", null));
		properties.add(message(REPLY_TO, "Reply queue", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Request-reply: queue of the reply, waited for with the same correlation ID within the timeout", null));
		properties.add(message(PERSISTENT, "Persistent", PropertyDescriptor.Type.BOOLEAN, "true", PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Persistent delivery", null));
		properties.add(message(PRIORITY, "Priority", PropertyDescriptor.Type.INTEGER, "4", PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"JMS priority 0-9", null));
		properties.add(message(TIME_TO_LIVE, "Time to live", PropertyDescriptor.Type.INTEGER, "0", PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Seconds; 0: no expiry", null));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: interval of the poll of the queue (at least 10 s)", null));
		properties.add(message(POLL_PATH, "Polled queue", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: queue read", null));
		properties.add(message(MAX_MESSAGES, "Messages per poll", PropertyDescriptor.Type.INTEGER, "100", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Most messages received by one poll", null));
		properties.add(message(ERROR_QUEUE, "Error queue", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Queue of the refused messages; default <polled queue>.error", null));
		return new ConnectorDescriptor(NAME, "JMS (ActiveMQ Artemis)", version, ConnectorDescriptor.Directions.BOTH, "pontis-jms",
				"Messages to and from external ActiveMQ Artemis brokers: send, request-reply, polled queues", properties);
	}

	private static PropertyDescriptor instance(String name, String label, PropertyDescriptor.Type type, boolean mandatory, String defaultValue,
			int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL, null, mandatory,
				defaultValue, null, null, true, order, description);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description, List<String> choices)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, false, order, description);
	}
}

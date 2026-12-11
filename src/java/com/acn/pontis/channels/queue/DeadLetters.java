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
import com.acn.pontis.channels.ecc.IdempotencyStore;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.transform.JsonPaths;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Dead-letter queues of the profiles (<code>cif.&lt;PROFILE&gt;.DLQ</code>, D-34, D-37, D-106), managed from the console
 * of CIF through the management API (2.6):
 * <ul>
 * <li><b>list</b>: browse, without consuming, with the attributes flagged <code>masked</code> replaced;</li>
 * <li><b>reprocess</b>: in one JMS transaction per message, take it from the DLQ and send it to
 * <code>cif.&lt;PROFILE&gt;</code> with attempt 1, after its idempotency entry was put back in processing
 * ({@link IdempotencyStore#requeue}); its new result is completed with the reprocessing flag (1.2). A message whose
 * entry is unknown (expired) or succeeded stays in the DLQ;</li>
 * <li><b>delete</b>: take it from the DLQ, with a reason.</li>
 * </ul>
 * Each reprocessing and deletion is written to the audit log (<code>com.acn.pontis.audit</code>) with the user and the
 * correlationId, never a body.
 */
public final class DeadLetters
{
	private static final Logger log = LoggerFactory.getLogger(DeadLetters.class);
	private static final Logger audit = LoggerFactory.getLogger("com.acn.pontis.audit");
	private static final Pattern CORRELATION_ID = Pattern.compile("[A-Z]{3}-[0-9]{4}-[A-Z0-9]{7,12}");

	/** Largest page of a list. */
	public static final int MAX_LIMIT = 200;

	/**
	 * Message of a dead-letter queue, without secret or masked value.
	 *
	 * @param correlationId correlationId
	 * @param message       message id
	 * @param errorCode     CIF code of the last failure
	 * @param errorText     text of the last failure (masked)
	 * @param attempts      attempts made
	 * @param failedAt      time the message entered the DLQ
	 * @param body          request envelope with the masked attributes replaced
	 */
	public record Item(String correlationId, String message, String errorCode, String errorText, int attempts, Instant failedAt,
			String body)
	{
	}

	/**
	 * Page of a list.
	 *
	 * @param total messages in the queue
	 * @param items messages of the page
	 */
	public record Page(int total, List<Item> items)
	{
	}

	private final ConnectionFactory factory;
	private final IdempotencyStore store;
	private final Supplier<AgentConfig> config;

	/**
	 * Create the service.
	 *
	 * @param factory connection factory of the broker
	 * @param store   idempotency store of the asynchronous channel
	 * @param config  configuration loaded from CIF (masked attributes), may give <code>null</code>
	 */
	public DeadLetters(ConnectionFactory factory, IdempotencyStore store, Supplier<AgentConfig> config)
	{
		this.factory = factory;
		this.store = store;
		this.config = config;
	}

	/**
	 * List the messages of the DLQ of a profile, oldest first.
	 *
	 * @param interfaceId profile
	 * @param offset      first message
	 * @param limit       page size, at most {@link #MAX_LIMIT}
	 * @return page
	 * @throws PlatformException CIF-503 when the broker cannot be reached
	 */
	public Page list(String interfaceId, int offset, int limit)
	{
		Set<String> masked = masked();
		List<Item> items = new ArrayList<>();
		int total = 0;
		try (Connection connection = factory.createConnection())
		{
			connection.start();
			Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
			try (QueueBrowser browser = session.createBrowser(session.createQueue(ProfileRoutes.deadLetterQueue(interfaceId))))
			{
				Enumeration<?> messages = browser.getEnumeration();
				while (messages.hasMoreElements())
				{
					Message message = (Message) messages.nextElement();
					if (total >= offset && items.size() < Math.min(limit, MAX_LIMIT)) items.add(item(message, masked));
					total++;
				}
			}
		}
		catch (JMSException e)
		{
			throw unavailable(e);
		}
		return new Page(total, items);
	}

	/**
	 * Reprocess messages of the DLQ of a profile.
	 *
	 * @param interfaceId    profile
	 * @param correlationIds messages, <code>null</code> for all
	 * @param requestedBy    user of the console
	 * @return number of messages sent back to the profile queue
	 * @throws PlatformException CIF-400 for a correlationId not valid, CIF-503 when the broker cannot be reached
	 */
	public int reprocess(String interfaceId, Collection<String> correlationIds, String requestedBy)
	{
		int done = 0;
		try (Connection connection = factory.createConnection())
		{
			connection.start();
			Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
			Queue dlq = session.createQueue(ProfileRoutes.deadLetterQueue(interfaceId));
			MessageProducer producer = session.createProducer(session.createQueue(ProfileRoutes.queue(interfaceId)));
			for (String correlationId : selected(session, dlq, correlationIds))
			{
				try (MessageConsumer consumer = session.createConsumer(dlq, selector(correlationId)))
				{
					Message message = consumer.receive(2000);
					if (message == null) continue;
					if (store.requeue(correlationId, requestedBy) == null)
					{
						session.rollback();
						log.warn("DLQ {} {}: not reprocessed, unknown to the idempotency store or already succeeded", interfaceId, correlationId);
						continue;
					}
					TextMessage copy = session.createTextMessage(((TextMessage) message).getText());
					copy.setStringProperty(ProfileRoutes.HEADER_CORRELATION, correlationId);
					copy.setIntProperty(ProfileRoutes.HEADER_ATTEMPT, 1);
					producer.send(copy);
					session.commit();
					done++;
					audit.info("DLQ {} {} reprocessed by {}", interfaceId, correlationId, requestedBy);
				}
			}
		}
		catch (JMSException e)
		{
			throw unavailable(e);
		}
		return done;
	}

	/**
	 * Delete messages of the DLQ of a profile.
	 *
	 * @param interfaceId    profile
	 * @param correlationIds messages, <code>null</code> for all
	 * @param reason         reason given in the console
	 * @param requestedBy    user of the console
	 * @return number of messages deleted
	 * @throws PlatformException CIF-400 for a correlationId not valid, CIF-503 when the broker cannot be reached
	 */
	public int delete(String interfaceId, Collection<String> correlationIds, String reason, String requestedBy)
	{
		int done = 0;
		try (Connection connection = factory.createConnection())
		{
			connection.start();
			Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
			Queue dlq = session.createQueue(ProfileRoutes.deadLetterQueue(interfaceId));
			for (String correlationId : selected(session, dlq, correlationIds))
			{
				try (MessageConsumer consumer = session.createConsumer(dlq, selector(correlationId)))
				{
					if (consumer.receive(2000) == null) continue;
					session.commit();
					done++;
					audit.info("DLQ {} {} deleted by {}: {}", interfaceId, correlationId, requestedBy, Masking.mask(String.valueOf(reason)));
				}
			}
		}
		catch (JMSException e)
		{
			throw unavailable(e);
		}
		return done;
	}

	private List<String> selected(Session session, Queue dlq, Collection<String> correlationIds) throws JMSException
	{
		if (correlationIds != null)
		{
			for (String id : correlationIds)
			{
				if (id == null || !CORRELATION_ID.matcher(id).matches())
				{
					throw new PlatformException(PlatformException.Code.CIF_400, "correlationIds", "correlationId not valid");
				}
			}
			return new ArrayList<>(new LinkedHashSet<>(correlationIds));
		}
		List<String> all = new ArrayList<>();
		Set<String> seen = new HashSet<>();
		try (QueueBrowser browser = session.createBrowser(dlq))
		{
			Enumeration<?> messages = browser.getEnumeration();
			while (messages.hasMoreElements())
			{
				String id = ((Message) messages.nextElement()).getStringProperty(ProfileRoutes.HEADER_CORRELATION);
				if (id != null && CORRELATION_ID.matcher(id).matches() && seen.add(id)) all.add(id);
			}
		}
		return all;
	}

	private static String selector(String correlationId)
	{
		// correlationIds are checked against their pattern: no quote can reach the selector
		return ProfileRoutes.HEADER_CORRELATION + " = '" + correlationId + "'";
	}

	private Item item(Message message, Set<String> masked) throws JMSException
	{
		String correlationId = message.getStringProperty(ProfileRoutes.HEADER_CORRELATION);
		String error = message.getStringProperty(ProfileRoutes.HEADER_ERROR);
		String code = null;
		String text = error;
		if (error != null && error.startsWith("CIF-") && error.indexOf(' ') > 0)
		{
			code = error.substring(0, error.indexOf(' '));
			text = error.substring(error.indexOf(' ') + 1);
		}
		int attempts = message.propertyExists(ProfileRoutes.HEADER_ATTEMPT) ? message.getIntProperty(ProfileRoutes.HEADER_ATTEMPT) : 0;

		String messageId = null;
		String body = null;
		if (message instanceof TextMessage)
		{
			try
			{
				Envelope envelope = EnvelopeCodec.parse(((TextMessage) message).getText());
				messageId = envelope.header().message();
				ObjectNode tree = EnvelopeCodec.toTree(envelope);
				ObjectNode attributes = (ObjectNode) tree.get("attributes");
				if (attributes != null)
				{
					List<String> names = new ArrayList<>();
					attributes.fieldNames().forEachRemaining(names::add);
					for (String name : names)
					{
						if (masked.contains(JsonPaths.generic(name)) || masked.contains(name)) attributes.put(name, Masking.MASK);
					}
				}
				body = tree.toString();
			}
			catch (PlatformException e)
			{
				body = null;
			}
		}
		return new Item(correlationId, messageId, code, text != null ? Masking.mask(text) : null, attempts,
				message.getJMSTimestamp() > 0 ? Instant.ofEpochMilli(message.getJMSTimestamp()) : null, body);
	}

	private Set<String> masked()
	{
		AgentConfig loaded = config.get();
		return loaded != null ? new HashSet<>(loaded.maskedAttributes()) : Set.of();
	}

	private static PlatformException unavailable(JMSException e)
	{
		return new PlatformException(PlatformException.Code.CIF_503, "broker", "dead-letter queue not reachable: " + e.getClass().getSimpleName());
	}
}

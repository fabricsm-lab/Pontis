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
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.apache.activemq.artemis.api.jms.ActiveMQJMSConstants;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Broker connections of the jms connector: one connection per profile, kept and rebuilt when its settings change
 * (secrets compared by their SHA-256 only) or after an error; one receiving session per polled message, with
 * individual acknowledge and the messages received but not acknowledged yet.
 */
final class JmsConnections implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(JmsConnections.class);

	private final Map<String, Entry> connections = new ConcurrentHashMap<>();

	private static final class Entry
	{
		private final String fingerprint;
		private final Connection connection;
		private final Map<String, Receiver> receivers = new ConcurrentHashMap<>();

		private Entry(String fingerprint, Connection connection)
		{
			this.fingerprint = fingerprint;
			this.connection = connection;
		}
	}

	/** Receiving session of a polled queue. */
	static final class Receiver
	{
		final Session session;
		final MessageConsumer consumer;
		final Map<String, Message> pending = new LinkedHashMap<>();

		private Receiver(Session session, MessageConsumer consumer)
		{
			this.session = session;
			this.consumer = consumer;
		}
	}

	/**
	 * Get the started connection of the profile of a call.
	 *
	 * @param call call
	 * @return connection, not to be closed by the caller
	 */
	synchronized Connection connection(ConnectorCall call)
	{
		return entry(call).connection;
	}

	/**
	 * Get the receiving session of a polled queue.
	 *
	 * @param call  call of the poll (or of its outcome)
	 * @param queue queue
	 * @return receiver
	 */
	synchronized Receiver receiver(ConnectorCall call, String queue)
	{
		Entry entry = entry(call);
		Receiver receiver = entry.receivers.get(call.messageId() + "|" + queue);
		if (receiver != null) return receiver;
		try
		{
			Session session = entry.connection.createSession(false, ActiveMQJMSConstants.INDIVIDUAL_ACKNOWLEDGE);
			receiver = new Receiver(session, session.createConsumer(session.createQueue(queue)));
			entry.receivers.put(call.messageId() + "|" + queue, receiver);
			return receiver;
		}
		catch (JMSException e)
		{
			invalidate(call.interfaceId());
			throw JmsConnector.failure(e, false);
		}
	}

	/**
	 * Close the connection of a profile (after an error); its unacknowledged messages go back to their queues.
	 *
	 * @param interfaceId profile
	 */
	void invalidate(String interfaceId)
	{
		Entry entry = connections.remove(interfaceId);
		if (entry != null) closeQuietly(entry.connection);
	}

	@Override
	public void close()
	{
		for (String id : connections.keySet())
		{
			invalidate(id);
		}
	}

	private Entry entry(ConnectorCall call)
	{
		String fingerprint = fingerprint(call);
		Entry entry = connections.get(call.interfaceId());
		if (entry != null && entry.fingerprint.equals(fingerprint)) return entry;
		if (entry != null) invalidate(call.interfaceId());
		Connection connection = open(call);
		try
		{
			connection.setExceptionListener(e -> invalidate(call.interfaceId()));
		}
		catch (JMSException e)
		{
			log.debug("{}: no exception listener on the JMS connection", call.interfaceId());
		}
		entry = new Entry(fingerprint, connection);
		connections.put(call.interfaceId(), entry);
		return entry;
	}

	/**
	 * Open and start a connection with the settings of a call.
	 *
	 * @param call call
	 * @return connection, to be closed by the caller
	 */
	static Connection open(ConnectorCall call)
	{
		String url = call.setting(JmsConnector.URL, null);
		if (url == null || url.trim().isEmpty()) throw JmsConnector.config(JmsConnector.URL + " is missing");
		String username = call.setting(JmsConnector.USERNAME, null);
		String password = call.setting(JmsConnector.PASSWORD, null);
		if (username != null && password == null)
		{
			throw new ConnectorException("CIF-424", "secrets", JmsConnector.PASSWORD + " is not set on this node", false);
		}
		ClassLoader loader = Thread.currentThread().getContextClassLoader();
		try
		{
			Thread.currentThread().setContextClassLoader(ActiveMQConnectionFactory.class.getClassLoader());
			ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(withTrust(call, url.trim()));
			factory.setCallTimeout(Math.max(1000, call.timeout().toMillis()));
			factory.setReconnectAttempts(0);
			factory.setInitialConnectAttempts(1);
			Connection connection = username != null ? factory.createConnection(username, password) : factory.createConnection();
			connection.start();
			return connection;
		}
		catch (JMSException e)
		{
			throw JmsConnector.failure(e, false);
		}
		catch (IllegalArgumentException e)
		{
			throw JmsConnector.config(JmsConnector.URL + " not valid");
		}
		finally
		{
			Thread.currentThread().setContextClassLoader(loader);
		}
	}

	/**
	 * With a trust certificate on the instance: TLS with that certificate (a PEM file of the node, the certificate is
	 * public).
	 */
	private static String withTrust(ConnectorCall call, String url)
	{
		if (call.trustCertificate() == null || url.startsWith("vm:")) return url;
		try
		{
			Path dir = Path.of(System.getProperty("karaf.data", System.getProperty("java.io.tmpdir")), "pontis", "jms");
			Files.createDirectories(dir);
			Path pem = dir.resolve(call.interfaceId().replaceAll("[^A-Za-z0-9_.-]", "_") + "-trust.pem");
			Files.writeString(pem, call.trustCertificate(), StandardCharsets.US_ASCII);
			String separator = url.contains("?") ? "&" : "?";
			return url + separator + "sslEnabled=true&trustStoreType=PEMCA&trustStorePath=" + pem.toAbsolutePath();
		}
		catch (IOException e)
		{
			throw new ConnectorException("CIF-503", "tls", "trust certificate not written on the node", true);
		}
	}

	static void closeQuietly(Connection connection)
	{
		if (connection == null) return;
		try
		{
			connection.close();
		}
		catch (JMSException e)
		{
			log.debug("JMS connection closed with an error: {}", e.getClass().getSimpleName());
		}
	}

	private static String fingerprint(ConnectorCall call)
	{
		StringBuilder text = new StringBuilder();
		for (Map.Entry<String, String> setting : new TreeMap<>(call.settings()).entrySet())
		{
			text.append(setting.getKey()).append('=').append(setting.getValue()).append('\n');
		}
		text.append(call.trustCertificate());
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.toString().getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}
}

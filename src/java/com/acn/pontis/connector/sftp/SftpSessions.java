package com.acn.pontis.connector.sftp;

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
import org.apache.sshd.client.SshClient;
import org.apache.sshd.client.future.AuthFuture;
import org.apache.sshd.client.future.ConnectFuture;
import org.apache.sshd.client.session.ClientSession;
import org.apache.sshd.common.AttributeRepository;
import org.apache.sshd.common.NamedResource;
import org.apache.sshd.common.config.keys.FilePasswordProvider;
import org.apache.sshd.common.util.security.SecurityUtils;
import org.apache.sshd.core.CoreModuleProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * SSH sessions of the sftp connector: one session per profile, kept between calls (a poll of 100 files opens one
 * connection, not 100), closed after {@link #IDLE_MS} without use, when its settings change (secrets compared by their
 * SHA-256 only) or after an I/O error. The host key is checked against <code>sftp.hostKey</code> (no trust on first
 * use); authentication by private key or password from the local store.
 */
final class SftpSessions implements AutoCloseable
{
	/** Idle time after which a session is closed. */
	static final long IDLE_MS = 60000;

	private static final Logger log = LoggerFactory.getLogger(SftpSessions.class);

	private final SshClient client;
	private final Map<String, Entry> sessions = new ConcurrentHashMap<>();
	private final ScheduledExecutorService cleaner;

	private static final class Entry
	{
		private final String fingerprint;
		private final ClientSession session;
		private volatile long used = System.currentTimeMillis();

		private Entry(String fingerprint, ClientSession session)
		{
			this.fingerprint = fingerprint;
			this.session = session;
		}
	}

	SftpSessions()
	{
		client = SshClient.setUpDefaultClient();
		client.setServerKeyVerifier(new HostKeyCheck());
		// a server that stops answering frees the session
		CoreModuleProperties.IDLE_TIMEOUT.set(client, Duration.ofMinutes(2));
		client.start();
		cleaner = Executors.newSingleThreadScheduledExecutor(runnable ->
		{
			Thread thread = new Thread(runnable, "pontis-sftp-sessions");
			thread.setDaemon(true);
			return thread;
		});
		cleaner.scheduleWithFixedDelay(this::closeIdle, 10, 10, TimeUnit.SECONDS);
	}

	/**
	 * Get the open session of the profile of a call, opened when needed.
	 *
	 * @param call     call with the settings of the connector instance
	 * @param deadline end of the call, {@link System#nanoTime()}
	 * @return session, not to be closed by the caller
	 * @throws ConnectorException CIF-400 / 401 / 424 / 502 / 503 as for a connection
	 */
	ClientSession get(ConnectorCall call, long deadline)
	{
		String fingerprint = fingerprint(call);
		Entry entry = sessions.get(call.interfaceId());
		if (entry != null && entry.fingerprint.equals(fingerprint) && entry.session.isOpen() && entry.session.isAuthenticated())
		{
			entry.used = System.currentTimeMillis();
			return entry.session;
		}
		synchronized (this)
		{
			entry = sessions.get(call.interfaceId());
			if (entry != null && entry.fingerprint.equals(fingerprint) && entry.session.isOpen() && entry.session.isAuthenticated())
			{
				entry.used = System.currentTimeMillis();
				return entry.session;
			}
			if (entry != null) close(sessions.remove(call.interfaceId()));
			ClientSession session = open(call, deadline);
			sessions.put(call.interfaceId(), new Entry(fingerprint, session));
			return session;
		}
	}

	/**
	 * Close the session of a profile (after an I/O error).
	 *
	 * @param interfaceId profile
	 */
	void invalidate(String interfaceId)
	{
		close(sessions.remove(interfaceId));
	}

	/**
	 * Open a session outside the pool (connectivity test), with the steps reported to the listener.
	 *
	 * @param call     call
	 * @param deadline end of the call
	 * @param steps    told when a step is done: <code>connect</code>, <code>hostKey</code>, <code>auth</code>
	 * @return session, to be closed by the caller
	 */
	ClientSession open(ConnectorCall call, long deadline, StepListener steps)
	{
		ClientSession session = connect(call, deadline);
		try
		{
			steps.done("connect");
			handshake(session, deadline);
			steps.done("hostKey");
			authenticate(call, session, deadline);
			steps.done("auth");
			return session;
		}
		catch (RuntimeException e)
		{
			closeQuietly(session);
			throw e;
		}
	}

	/** Listener of the steps of a connection. */
	interface StepListener
	{
		/**
		 * A step is done.
		 *
		 * @param step name of the step
		 */
		void done(String step);
	}

	@Override
	public void close()
	{
		cleaner.shutdownNow();
		for (String id : sessions.keySet())
		{
			close(sessions.remove(id));
		}
		client.stop();
	}

	private ClientSession open(ConnectorCall call, long deadline)
	{
		return open(call, deadline, step -> { });
	}

	private void closeIdle()
	{
		long now = System.currentTimeMillis();
		for (Map.Entry<String, Entry> entry : sessions.entrySet())
		{
			if (now - entry.getValue().used > IDLE_MS || !entry.getValue().session.isOpen())
			{
				if (sessions.remove(entry.getKey(), entry.getValue())) close(entry.getValue());
			}
		}
	}

	private ClientSession connect(ConnectorCall call, long deadline)
	{
		String host = call.setting(SftpConnector.HOST, null);
		String username = call.setting(SftpConnector.USERNAME, null);
		if (host == null || host.trim().isEmpty()) throw SftpConnector.config(SftpConnector.HOST + " is missing");
		if (username == null || username.trim().isEmpty()) throw SftpConnector.config(SftpConnector.USERNAME + " is missing");
		String hostKey = call.setting(SftpConnector.HOST_KEY, null);
		if (hostKey == null || hostKey.trim().isEmpty())
		{
			throw SftpConnector.config(SftpConnector.HOST_KEY + " is missing (fingerprint SHA256:... or public key of the host)");
		}
		try
		{
			AttributeRepository context = AttributeRepository.ofKeyValuePair(HostKeyCheck.EXPECTED, new HostKeyCheck.Expected(hostKey));
			ConnectFuture future = client.connect(username.trim(), host.trim(), port(call), context);
			if (!future.await(remaining(deadline))) throw unavailable("no connection to " + host + " within the timeout", null);
			if (!future.isConnected()) throw unavailable("connection to " + host + " refused", future.getException());
			return future.getSession();
		}
		catch (IOException e)
		{
			throw unavailable("no connection to " + host, e);
		}
	}

	private static void handshake(ClientSession session, long deadline)
	{
		Set<ClientSession.ClientSessionEvent> events = session.waitFor(
				EnumSet.of(ClientSession.ClientSessionEvent.WAIT_AUTH, ClientSession.ClientSessionEvent.CLOSED), remaining(deadline));
		AttributeRepository context = session.getConnectionContext();
		HostKeyCheck.Expected expected = context != null ? context.getAttribute(HostKeyCheck.EXPECTED) : null;
		String seen = expected != null ? expected.refused() : null;
		if (seen != null)
		{
			throw new ConnectorException("CIF-502", "hostKey", "host key of the server (" + seen + ") does not match " + SftpConnector.HOST_KEY, false);
		}
		if (events.contains(ClientSession.ClientSessionEvent.TIMEOUT)) throw unavailable("SSH handshake not done within the timeout", null);
		if (events.contains(ClientSession.ClientSessionEvent.CLOSED)) throw unavailable("SSH handshake failed", null);
	}

	private static void authenticate(ConnectorCall call, ClientSession session, long deadline)
	{
		String type = call.setting(SftpConnector.AUTH_TYPE, "key").trim().toLowerCase(Locale.ROOT);
		if ("password".equals(type))
		{
			String password = call.setting(SftpConnector.PASSWORD, null);
			if (password == null) throw new ConnectorException("CIF-424", "secrets", SftpConnector.PASSWORD + " is not set on this node", false);
			session.addPasswordIdentity(password);
		}
		else if ("key".equals(type))
		{
			for (KeyPair key : keys(call))
			{
				session.addPublicKeyIdentity(key);
			}
		}
		else
		{
			throw SftpConnector.config(SftpConnector.AUTH_TYPE + " must be key or password");
		}
		try
		{
			AuthFuture future = session.auth();
			if (!future.await(remaining(deadline))) throw unavailable("authentication not done within the timeout", null);
			if (!future.isSuccess())
			{
				throw new ConnectorException("CIF-401", "auth", "authentication of " + call.setting(SftpConnector.USERNAME, "") + " refused by the host", false);
			}
		}
		catch (IOException e)
		{
			throw unavailable("authentication failed", e);
		}
	}

	private static Iterable<KeyPair> keys(ConnectorCall call)
	{
		String key = call.setting(SftpConnector.PRIVATE_KEY, null);
		if (key == null) throw new ConnectorException("CIF-424", "secrets", SftpConnector.PRIVATE_KEY + " is not set on this node", false);
		String text = key.contains("\n") ? key : key.replace("\\n", "\n");
		String passphrase = call.setting(SftpConnector.PASSPHRASE, null);
		try (InputStream in = new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)))
		{
			Iterable<KeyPair> keys = SecurityUtils.loadKeyPairIdentities(null, NamedResource.ofName(SftpConnector.PRIVATE_KEY), in,
					passphrase != null ? FilePasswordProvider.of(passphrase) : FilePasswordProvider.EMPTY);
			if (keys == null || !keys.iterator().hasNext()) throw SftpConnector.config(SftpConnector.PRIVATE_KEY + " holds no private key");
			return keys;
		}
		catch (IOException | GeneralSecurityException | RuntimeException e)
		{
			if (e instanceof ConnectorException) throw (ConnectorException) e;
			throw SftpConnector.config(SftpConnector.PRIVATE_KEY + " cannot be read (OpenSSH or PEM private key, " + SftpConnector.PASSPHRASE + " when encrypted)");
		}
	}

	private static String fingerprint(ConnectorCall call)
	{
		return String.join("\n", call.setting(SftpConnector.HOST, ""), String.valueOf(port(call)), call.setting(SftpConnector.USERNAME, ""),
				call.setting(SftpConnector.AUTH_TYPE, "key"), call.setting(SftpConnector.HOST_KEY, ""),
				sha256(call.setting(SftpConnector.PASSWORD, "") + "\n" + call.setting(SftpConnector.PRIVATE_KEY, "") + "\n"
						+ call.setting(SftpConnector.PASSPHRASE, "")));
	}

	static int port(ConnectorCall call)
	{
		return SftpConnector.number(call.setting(SftpConnector.PORT, null), SftpConnector.PORT, 22, 1, 65535);
	}

	static long remaining(long deadline)
	{
		return Math.max(1, (deadline - System.nanoTime()) / 1000000);
	}

	static ConnectorException unavailable(String message, Throwable cause)
	{
		String detail = cause != null ? " (" + cause.getClass().getSimpleName() + ")" : "";
		return new ConnectorException("CIF-503", "connection", message + detail, true, null, null);
	}

	private static String sha256(String text)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	private static void close(Entry entry)
	{
		if (entry != null) closeQuietly(entry.session);
	}

	static void closeQuietly(ClientSession session)
	{
		if (session == null) return;
		try
		{
			session.close();
		}
		catch (IOException e)
		{
			log.debug("SSH session closed with an error: {}", e.getClass().getSimpleName());
		}
	}
}

package com.acn.pontis.connector.mail;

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
import jakarta.mail.Store;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * IMAP connections of the mail connector: one per profile, kept between the poll and the moves of its mails, closed
 * after {@link #IDLE_MS} without use, when the settings change (secrets compared by their SHA-256 only) or after an
 * error.
 */
final class MailStores implements AutoCloseable
{
	/** Idle time after which a connection is closed. */
	static final long IDLE_MS = 60000;

	private final Function<ConnectorCall, Store> connect;
	private final Map<String, Entry> stores = new ConcurrentHashMap<>();
	private final ScheduledExecutorService cleaner;

	private static final class Entry
	{
		private final String fingerprint;
		private final Store store;
		private volatile long used = System.currentTimeMillis();

		private Entry(String fingerprint, Store store)
		{
			this.fingerprint = fingerprint;
			this.store = store;
		}
	}

	MailStores(Function<ConnectorCall, Store> connect)
	{
		this.connect = connect;
		cleaner = Executors.newSingleThreadScheduledExecutor(runnable ->
		{
			Thread thread = new Thread(runnable, "pontis-mail-stores");
			thread.setDaemon(true);
			return thread;
		});
		cleaner.scheduleWithFixedDelay(this::closeIdle, 10, 10, TimeUnit.SECONDS);
	}

	/**
	 * Get the open IMAP connection of the profile of a call, opened when needed.
	 *
	 * @param call call with the settings of the connector instance
	 * @return connected store, not to be closed by the caller
	 */
	synchronized Store get(ConnectorCall call)
	{
		String fingerprint = fingerprint(call);
		Entry entry = stores.get(call.interfaceId());
		if (entry != null && entry.fingerprint.equals(fingerprint) && entry.store.isConnected())
		{
			entry.used = System.currentTimeMillis();
			return entry.store;
		}
		if (entry != null) MailConnector.close(stores.remove(call.interfaceId()).store);
		Store store = connect.apply(call);
		stores.put(call.interfaceId(), new Entry(fingerprint, store));
		return store;
	}

	/**
	 * Close the connection of a profile (after an error).
	 *
	 * @param interfaceId profile
	 */
	void invalidate(String interfaceId)
	{
		Entry entry = stores.remove(interfaceId);
		if (entry != null) MailConnector.close(entry.store);
	}

	@Override
	public void close()
	{
		cleaner.shutdownNow();
		for (String id : stores.keySet())
		{
			invalidate(id);
		}
	}

	private void closeIdle()
	{
		long now = System.currentTimeMillis();
		for (Map.Entry<String, Entry> entry : stores.entrySet())
		{
			if (now - entry.getValue().used > IDLE_MS && stores.remove(entry.getKey(), entry.getValue())) MailConnector.close(entry.getValue().store);
		}
	}

	private static String fingerprint(ConnectorCall call)
	{
		StringBuilder text = new StringBuilder();
		for (Map.Entry<String, String> setting : new TreeMap<>(call.settings()).entrySet())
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
}

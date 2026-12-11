package com.acn.pontis.channels.inbound;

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

import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Persistent local store of the deduplication and ordering rules of the inbound messages (D-59, D-103), under
 * <code>data/pontis/inbound</code>: one JSON file per key (file name = SHA-256 of the key, atomic write), kept
 * <code>inbound.retention</code> after its last change.
 * <ul>
 * <li>dedup key = profile, message and event id: an event id already delivered is acknowledged and discarded; an event
 * id in delivery is reserved, so two parallel calls with the same id deliver once;</li>
 * <li>ordering key = profile, message and the values of the key attributes: holds the time of the last event
 * delivered for the target record; an older event is acknowledged and discarded.</li>
 * </ul>
 * Event ids and key values are kept only as hashes; only the event time is written as it is.
 */
public final class InboundStore
{
	private static final Logger log = LoggerFactory.getLogger(InboundStore.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Duration PURGE_INTERVAL = Duration.ofHours(1);

	private record Entry(String kind, String time, Instant updated)
	{
	}

	private final Path dir;
	private final Supplier<Duration> retention;
	private final Clock clock;
	private final Map<String, Entry> entries = new HashMap<>();
	private final Set<String> reserved = new HashSet<>();
	private boolean open;
	private Instant lastPurge;

	/**
	 * Create the store.
	 *
	 * @param dir       directory of the entries, created when missing
	 * @param retention time an entry is kept after its last change (<code>inbound.retention</code>)
	 * @param clock     clock
	 */
	public InboundStore(Path dir, Supplier<Duration> retention, Clock clock)
	{
		this.dir = dir;
		this.retention = retention;
		this.clock = clock;
	}

	/**
	 * Read the entries of the directory and drop the expired ones.
	 *
	 * @return number of entries kept
	 * @throws PlatformException CIF-500 when the directory cannot be read
	 */
	public synchronized int open()
	{
		entries.clear();
		try
		{
			Files.createDirectories(dir);
			try (DirectoryStream<Path> files = Files.newDirectoryStream(dir, "*.json"))
			{
				for (Path file : files)
				{
					String name = file.getFileName().toString();
					try
					{
						JsonNode node = MAPPER.readTree(Files.readAllBytes(file));
						entries.put(name.substring(0, name.length() - 5), new Entry(node.path("kind").asText(), node.path("time").asText(null),
								Instant.parse(node.path("updated").asText())));
					}
					catch (IOException | DateTimeParseException e)
					{
						log.warn("Inbound store: entry {} not readable, removed", name);
						Files.deleteIfExists(file);
					}
				}
			}
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "inbound", "inbound store not readable: " + e.getMessage());
		}
		open = true;
		purge();
		return entries.size();
	}

	/**
	 * Reserve an event id for its delivery.
	 *
	 * @param dedupKey profile, message and event id
	 * @return <code>false</code> when the event was already delivered or is being delivered (duplicate)
	 */
	public synchronized boolean reserve(String dedupKey)
	{
		check();
		String hash = hash("dedup|" + dedupKey);
		if (entries.containsKey(hash) || reserved.contains(hash)) return false;
		reserved.add(hash);
		return true;
	}

	/**
	 * Release a reservation after a failed delivery: the event can be sent again.
	 *
	 * @param dedupKey dedup key
	 */
	public synchronized void release(String dedupKey)
	{
		reserved.remove(hash("dedup|" + dedupKey));
	}

	/**
	 * Tell whether an event is older than the last event delivered for the same target record.
	 *
	 * @param orderKey profile, message and key values
	 * @param time     event time
	 * @return <code>true</code> when strictly older
	 */
	public synchronized boolean outdated(String orderKey, String time)
	{
		check();
		Entry entry = entries.get(hash("order|" + orderKey));
		return entry != null && entry.time() != null && compare(time, entry.time()) < 0;
	}

	/**
	 * Record a delivered event.
	 *
	 * @param dedupKey dedup key, <code>null</code> without dedup rule
	 * @param orderKey ordering key, <code>null</code> without ordering rule
	 * @param time     event time, with the ordering key
	 */
	public synchronized void commit(String dedupKey, String orderKey, String time)
	{
		check();
		Instant now = clock.instant();
		if (dedupKey != null)
		{
			String hash = hash("dedup|" + dedupKey);
			reserved.remove(hash);
			save(hash, new Entry("dedup", null, now));
		}
		if (orderKey != null && time != null)
		{
			String hash = hash("order|" + orderKey);
			Entry previous = entries.get(hash);
			// a parallel delivery may have written a newer time
			if (previous == null || previous.time() == null || compare(time, previous.time()) >= 0) save(hash, new Entry("order", time, now));
		}
		if (lastPurge == null || lastPurge.plus(PURGE_INTERVAL).isBefore(now)) purge();
	}

	/**
	 * Remove the entries older than the retention.
	 *
	 * @return number of entries removed
	 */
	public synchronized int purge()
	{
		Instant now = clock.instant();
		lastPurge = now;
		Instant limit = now.minus(retention.get());
		int removed = 0;
		Iterator<Map.Entry<String, Entry>> iterator = entries.entrySet().iterator();
		while (iterator.hasNext())
		{
			Map.Entry<String, Entry> entry = iterator.next();
			if (!entry.getValue().updated().isBefore(limit)) continue;
			try
			{
				Files.deleteIfExists(dir.resolve(entry.getKey() + ".json"));
			}
			catch (IOException e)
			{
				log.warn("Inbound store: entry not removed: {}", e.getMessage());
				continue;
			}
			iterator.remove();
			removed++;
		}
		if (removed > 0) log.info("Inbound store: {} expired entries removed", removed);
		return removed;
	}

	/**
	 * Get the number of entries.
	 *
	 * @return entries
	 */
	public synchronized int size()
	{
		return entries.size();
	}

	/**
	 * Compare two event times: as ISO 8601 times when both are, as numbers (epoch) when both are, otherwise as texts.
	 *
	 * @param a time
	 * @param b time
	 * @return negative, zero or positive
	 */
	static int compare(String a, String b)
	{
		Instant ia = instant(a);
		Instant ib = instant(b);
		if (ia != null && ib != null) return ia.compareTo(ib);
		try
		{
			return new BigDecimal(a).compareTo(new BigDecimal(b));
		}
		catch (NumberFormatException e)
		{
			return a.compareTo(b);
		}
	}

	private static Instant instant(String text)
	{
		try
		{
			return OffsetDateTime.parse(text).toInstant();
		}
		catch (DateTimeParseException e)
		{
			return null;
		}
	}

	private void check()
	{
		if (!open) throw new PlatformException(PlatformException.Code.CIF_503, "inbound", "inbound store not open");
	}

	private void save(String hash, Entry entry)
	{
		ObjectNode node = MAPPER.createObjectNode();
		node.put("kind", entry.kind());
		if (entry.time() != null) node.put("time", entry.time());
		node.put("updated", entry.updated().toString());

		Path file = dir.resolve(hash + ".json");
		Path temp = dir.resolve(hash + ".json.tmp");
		try
		{
			Files.write(temp, MAPPER.writeValueAsString(node).getBytes(StandardCharsets.UTF_8));
			try
			{
				Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			}
			catch (AtomicMoveNotSupportedException e)
			{
				Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING);
			}
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "inbound", "inbound store entry not written: " + e.getMessage());
		}
		entries.put(hash, entry);
	}

	private static String hash(String key)
	{
		try
		{
			byte[] digest = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
			StringBuilder text = new StringBuilder();
			for (byte b : digest)
			{
				text.append(String.format("%02x", b));
			}
			return text.toString();
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}
}

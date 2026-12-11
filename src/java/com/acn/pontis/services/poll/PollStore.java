package com.acn.pontis.services.poll;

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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Watermarks of the polled inbound messages (D-117): for each <code>&lt;interface_id&gt;.&lt;message_id&gt;</code> the
 * time of the last change already delivered, as written by the external system. One file
 * <code>data/pontis/poll/watermarks.properties</code>, replaced atomically at each change; never a secret.
 */
public final class PollStore
{
	private static final Logger log = LoggerFactory.getLogger(PollStore.class);

	private final Path file;
	private final Map<String, String> watermarks = new TreeMap<>();

	/**
	 * Create the store.
	 *
	 * @param directory directory of the file, created when missing
	 */
	public PollStore(Path directory)
	{
		this.file = directory.resolve("watermarks.properties");
	}

	/**
	 * Read the watermarks.
	 *
	 * @return number of watermarks
	 * @throws PlatformException CIF-500 when the file cannot be read
	 */
	public synchronized int open()
	{
		watermarks.clear();
		if (!Files.exists(file)) return 0;
		Properties properties = new Properties();
		try (InputStream in = Files.newInputStream(file))
		{
			properties.load(in);
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "poll", "poll store " + file + " not readable: " + e.getClass().getSimpleName());
		}
		for (String key : properties.stringPropertyNames())
		{
			watermarks.put(key, properties.getProperty(key));
		}
		return watermarks.size();
	}

	/**
	 * Get the watermark of a message.
	 *
	 * @param key <code>&lt;interface_id&gt;.&lt;message_id&gt;</code>
	 * @return time of the last change delivered, <code>null</code> before the first poll
	 */
	public synchronized String get(String key)
	{
		return watermarks.get(key);
	}

	/**
	 * Get the keys with a watermark.
	 *
	 * @return keys, sorted
	 */
	public synchronized Set<String> keys()
	{
		return new TreeSet<>(watermarks.keySet());
	}

	/**
	 * Set the watermark of a message.
	 *
	 * @param key       key
	 * @param watermark time of the last change delivered
	 */
	public synchronized void put(String key, String watermark)
	{
		if (watermark.equals(watermarks.get(key))) return;
		watermarks.put(key, watermark);
		save();
	}

	/**
	 * Remove the watermark of a message no longer polled: a new activation starts from its time.
	 *
	 * @param key key
	 */
	public synchronized void remove(String key)
	{
		if (watermarks.remove(key) != null) save();
	}

	private void save()
	{
		Properties properties = new Properties();
		properties.putAll(watermarks);
		Path temp = file.resolveSibling(file.getFileName() + ".tmp");
		try
		{
			Files.createDirectories(file.getParent());
			try (OutputStream out = Files.newOutputStream(temp))
			{
				properties.store(out, "Watermarks of the polled inbound messages");
			}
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
			log.error("Poll watermarks not saved in {}: {}", file, e.getClass().getSimpleName());
		}
	}
}

package com.acn.pontis.services.hub;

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
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Local state of the TMF hub subscriptions of the node (D-115), one file per profile in
 * <code>data/pontis/hub/&lt;interface_id&gt;.properties</code>: subscription id, fingerprint of the subscription
 * (callback, hub, event types, query) and the SHA-256 of its hub token. The token itself is only in the callback
 * registered at the hub: it is never stored, logged or sent to CIF.
 */
public final class HubStore
{
	private static final Logger log = LoggerFactory.getLogger(HubStore.class);
	private static final Pattern INTERFACE_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,99}");
	private static final String SUFFIX = ".properties";
	private static final SecureRandom RANDOM = new SecureRandom();

	private final Path directory;
	private final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();

	/**
	 * Subscription of a profile.
	 *
	 * @param interfaceId profile
	 * @param id          id given by the hub
	 * @param fingerprint SHA-256 of the callback, hub, event types and query
	 * @param tokenHash   SHA-256 of the hub token, hex
	 * @param created     time of the subscription
	 */
	public record Subscription(String interfaceId, String id, String fingerprint, String tokenHash, Instant created)
	{
        //nothing to be done here
	}

	/**
	 * Create the store.
	 *
	 * @param directory directory of the state files, created when missing
	 */
	public HubStore(Path directory)
	{
		this.directory = directory;
	}

	/**
	 * Read the state files.
	 *
	 * @throws PlatformException CIF-500 when the directory cannot be created or read
	 */
	public void open()
	{
		try
		{
			Files.createDirectories(directory);

			try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, "*" + SUFFIX))
			{
				for (Path file : files)
				{
					Subscription subscription = read(file);
					if (subscription != null) subscriptions.put(subscription.interfaceId(), subscription);
				}
			}
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "hub", "hub store " + directory + " not readable: " + e.getClass().getSimpleName());
		}

		log.info("Hub store {}: {} subscription(s)", directory, subscriptions.size());
	}

	/**
	 * Get the subscription of a profile.
	 *
	 * @param interfaceId profile
	 * @return subscription, <code>null</code> when none
	 */
	public Subscription get(String interfaceId)
	{
		return interfaceId != null ? subscriptions.get(interfaceId) : null;
	}

	/**
	 * Get the profiles with a subscription.
	 *
	 * @return interface ids, sorted
	 */
	public Set<String> profiles()
	{
		return new TreeSet<>(subscriptions.keySet());
	}

	/**
	 * Check the hub token of an event, in constant time.
	 *
	 * @param interfaceId profile of the path
	 * @param token       query parameter <code>hubToken</code>
	 * @return <code>true</code> when it is the token of the current subscription of the profile
	 */
	public boolean check(String interfaceId, String token)
	{
		Subscription subscription = get(interfaceId);
		if (subscription == null || token == null || token.isEmpty()) return false;

		return MessageDigest.isEqual(sha256(token).getBytes(StandardCharsets.US_ASCII), subscription.tokenHash().getBytes(StandardCharsets.US_ASCII));
	}

	/**
	 * Create a new random hub token (256 bits, URL safe).
	 *
	 * @return token
	 */
	public static String newToken()
	{
		byte[] bytes = new byte[32];
		RANDOM.nextBytes(bytes);

		return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}

	/**
	 * Save the subscription of a profile (atomic replace, owner only).
	 *
	 * @param subscription subscription
	 * @throws PlatformException CIF-500 when the file cannot be written
	 */
	public void put(Subscription subscription)
	{
		if (!INTERFACE_ID.matcher(subscription.interfaceId()).matches())
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "hub", "interface id not valid for the hub store");
		}

		Properties properties = new Properties();
		properties.setProperty("interfaceId", subscription.interfaceId());
		properties.setProperty("subscription", subscription.id());
		properties.setProperty("fingerprint", subscription.fingerprint());
		properties.setProperty("tokenHash", subscription.tokenHash());
		properties.setProperty("created", subscription.created().toString());

		Path file = directory.resolve(subscription.interfaceId() + SUFFIX);
		Path temp = directory.resolve(subscription.interfaceId() + SUFFIX + ".tmp");

        try
		{
			Files.createDirectories(directory);

			try (OutputStream out = Files.newOutputStream(temp))
			{
				properties.store(out, "TMF hub subscription of " + subscription.interfaceId() + " (no secret: SHA-256 of the token)");
			}
			try
			{
				Files.setPosixFilePermissions(temp, PosixFilePermissions.fromString("rw-------"));
			}
			catch (UnsupportedOperationException e)
			{
				// not a POSIX file system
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
			throw new PlatformException(PlatformException.Code.CIF_500, "hub", "hub subscription of " + subscription.interfaceId()
					+ " not saved: " + e.getClass().getSimpleName());
		}

		subscriptions.put(subscription.interfaceId(), subscription);
	}

	/**
	 * Remove the subscription of a profile.
	 *
	 * @param interfaceId profile
	 */
	public void remove(String interfaceId)
	{
		if (subscriptions.remove(interfaceId) == null) return;

		try
		{
			Files.deleteIfExists(directory.resolve(interfaceId + SUFFIX));
		}
		catch (IOException e)
		{
			log.warn("Hub state of {} not deleted: {}", interfaceId, e.getClass().getSimpleName());
		}
	}

	/**
	 * SHA-256 of a text, hex.
	 *
	 * @param text text
	 * @return hash
	 */
	public static String sha256(String text)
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

	private static Subscription read(Path file)
	{
		Properties properties = new Properties();
		try (InputStream in = Files.newInputStream(file))
		{
			properties.load(in);
			String interfaceId = properties.getProperty("interfaceId");
			String id = properties.getProperty("subscription");
			String fingerprint = properties.getProperty("fingerprint");
			String tokenHash = properties.getProperty("tokenHash");
			if (interfaceId == null || id == null || fingerprint == null || tokenHash == null) throw new IOException("incomplete");
			String created = properties.getProperty("created");
			return new Subscription(interfaceId, id, fingerprint, tokenHash, created != null ? Instant.parse(created) : Instant.EPOCH);
		}
		catch (IOException | RuntimeException e)
		{
			log.warn("Hub state {} ignored: {}", file.getFileName(), e.getClass().getSimpleName());
			return null;
		}
	}
}

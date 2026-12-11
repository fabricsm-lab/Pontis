package com.acn.pontis.runtime.security;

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
import org.jasypt.encryption.pbe.StandardPBEStringEncryptor;
import org.jasypt.exceptions.EncryptionOperationNotPossibleException;
import org.jasypt.iv.RandomIvGenerator;
import org.osgi.service.cm.ManagedService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Dictionary;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;

/**
 * Local secrets store of the backend (D-69): <code>etc/com.acn.pontis.secrets.cfg</code>, PID
 * <code>com.acn.pontis.secrets</code>. The only place where the secrets of the on-premises systems and the credentials
 * of Pontis live; CIF holds <code>karaf:&lt;alias&gt;</code> references and their state only.
 * <ul>
 * 	<li>values encrypted with Jasypt, <code>PBEWITHHMACSHA512ANDAES_256</code> with a random IV (D-51), written as
 * 	<code>ENC(...)</code>; the master key comes from an environment variable of the Karaf service, at least
 * 	{@value #MIN_MASTER_KEY} characters, never in a file;</li>
 * 	<li>the file is written by the store (mode 600, atomic replace) and read back through Config Admin, so a change of
 * 	the file made by the platform team is applied without restart, and listeners renew connections and tokens;</li>
 * 	<li>the time and the version of the last change of an alias are kept under
 * 	<code>{@value #CHANGED_PREFIX}&lt;alias&gt; = &lt;time&gt;#&lt;version&gt;</code>; the version, incremented at each
 * 	change, is reported to CIF by the heartbeat (<code>secret_version</code>), never the value;</li>
 * 	<li>a value is never logged, never put in an exception message; only the aliases are.</li>
 * </ul>
 * Aliases: <code>&lt;interface_id&gt;.&lt;parameter&gt;</code> for the profiles, the configuration key for Pontis' own
 * credentials (<code>sn.oauth.clientSecret</code>, <code>auth.system.password</code> ...).
 */
public final class LocalSecretStore implements ManagedService
{
	private static final Logger log = LoggerFactory.getLogger(LocalSecretStore.class);
	private static final Logger audit = LoggerFactory.getLogger("com.acn.pontis.audit");

	/** Persistent identifier of the store. */
	public static final String PID = "com.acn.pontis.secrets";

	/** Encryption algorithm (D-51). */
	public static final String ALGORITHM = "PBEWITHHMACSHA512ANDAES_256";

	/** Minimum length of the master key. */
	public static final int MIN_MASTER_KEY = 32;

	/** Prefix of the keys holding the time of the last change of an alias. */
	public static final String CHANGED_PREFIX = "changed.";

	private static final Pattern ALIAS = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,199}");
	private static final String HEADER = "Local secrets store of Pontis (PID " + PID + "), written by acn:secret-set and the"
			+ " CIF Set secret dialog.\nNever copy this file outside the node, never commit it. Mode 600.";

	/**
	 * Description of an alias, without its value.
	 *
	 * @param alias     alias
	 * @param encrypted <code>true</code> when the value is encrypted (<code>ENC(...)</code>)
	 * @param changed   time of the last change, <code>null</code> when not known (file written by hand)
	 * @param version   version of the value, 1 for the first one, 0 when not known (file written by hand)
	 */
	public record Entry(String alias, boolean encrypted, Instant changed, int version)
	{
	}

	private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
	private volatile Map<String, String> values = Map.of();
	private volatile Path file;
	private volatile StandardPBEStringEncryptor encryptor;

	/**
	 * Set the file and the master key of the store; called with each accepted configuration.
	 *
	 * @param file      store file, <code>etc/com.acn.pontis.secrets.cfg</code>
	 * @param masterKey master key, <code>null</code> when the environment variable is not set (store locked)
	 */
	public void configure(Path file, char[] masterKey)
	{
		this.file = file;

		if (masterKey == null || masterKey.length == 0)
		{
			encryptor = null;
			log.error("Secrets store locked: the master key is not set in the environment of the Karaf service");
			return;
		}

		if (masterKey.length < MIN_MASTER_KEY)
		{
			encryptor = null;
			log.error("Secrets store locked: the master key must have at least {} characters", MIN_MASTER_KEY);
			return;
		}

		StandardPBEStringEncryptor pbe = new StandardPBEStringEncryptor();
		pbe.setAlgorithm(ALGORITHM);
		pbe.setIvGenerator(new RandomIvGenerator());
		pbe.setPasswordCharArray(masterKey);
		pbe.initialize();

        encryptor = pbe;

		log.info("Secrets store {} open ({} aliases)", file, aliases().size());
	}

	/**
	 * Tell whether the store can encrypt and decrypt.
	 *
	 * @return <code>false</code> when the master key is missing or too short
	 */
	public boolean isOpen()
	{
		return encryptor != null;
	}

	@Override
	public void updated(Dictionary<String, ?> properties)
	{
		Map<String, String> map = new TreeMap<>();

		if (properties != null)
		{
			Enumeration<String> keys = properties.keys();
			while (keys.hasMoreElements())
			{
				String key = keys.nextElement();
				Object value = properties.get(key);
				if (value != null && !isSystemKey(key)) map.put(key, String.valueOf(value));
			}
		}

		values = Collections.unmodifiableMap(map);
		log.info("Secrets store reloaded: {} aliases", aliases().size());

        changed();
	}

	/**
	 * Tell whether an alias exists.
	 *
	 * @param alias alias
	 * @return <code>true</code> when the store has a value for it
	 */
	public boolean contains(String alias)
	{
		return alias != null && !alias.startsWith(CHANGED_PREFIX) && values.containsKey(alias);
	}

	/**
	 * Get the value of an alias, decrypted. Use it only to build a connection (authorization header, token request,
	 * key store); never keep it in a field that is logged or exported.
	 *
	 * @param alias alias
	 * @return value
	 * @throws PlatformException CIF-424 when the alias is missing, CIF-500 when the store is locked or the value cannot be
	 *                      decrypted with the master key
	 */
	public String resolve(String alias)
	{
		String raw = contains(alias) ? values.get(alias) : null;

		if (raw == null) throw new PlatformException(PlatformException.Code.CIF_424, "secret", "secret missing: karaf:" + alias);
		if (!isEncrypted(raw)) return raw;

		StandardPBEStringEncryptor pbe = encryptor;
		if (pbe == null) throw new PlatformException(PlatformException.Code.CIF_500, "secret", "secrets store locked (master key missing)");

		try
		{
			return pbe.decrypt(raw.substring(4, raw.length() - 1));
		}
		catch (EncryptionOperationNotPossibleException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "secret", "secret karaf:" + alias
					+ " cannot be decrypted with the master key of this node");
		}
	}

	/**
	 * Set the value of an alias: encrypt it, write the file, apply it at once.
	 *
	 * @param alias alias
	 * @param value value; the array is cleared after use
	 * @param user  user who sets the value, for the audit log
	 * @throws IllegalArgumentException when the alias is not valid
	 * @throws IllegalStateException    when the store is not configured or locked
	 * @throws PlatformException             CIF-500 when the file cannot be written
	 */
	public void set(String alias, char[] value, String user)
	{
		checkAlias(alias);

		StandardPBEStringEncryptor pbe = encryptor;

		if (pbe == null) throw new IllegalStateException("Secrets store locked: master key missing or too short");
		if (value == null || value.length == 0) throw new IllegalArgumentException("Empty value for " + alias);

		String encrypted;
		try
		{
			encrypted = "ENC(" + pbe.encrypt(new String(value)) + ")";
		}
		finally
		{
			Arrays.fill(value, '\0');
		}

		Map<String, String> map = new TreeMap<>(values);
		map.put(alias, encrypted);

		int version = version(map.get(CHANGED_PREFIX + alias)) + 1;
		map.put(CHANGED_PREFIX + alias, Instant.now().truncatedTo(ChronoUnit.SECONDS) + "#" + version);

        write(map);

		audit.info("Secret karaf:{} set by {}", alias, user);
	}

	/**
	 * Encrypt data of the node with the master key (not a secret alias): the responses kept by the idempotency store.
	 *
	 * @param data clear text
	 * @return encrypted text, Base64
	 * @throws IllegalStateException when the store is locked
	 */
	public String seal(String data)
	{
		StandardPBEStringEncryptor pbe = encryptor;
		if (pbe == null) throw new IllegalStateException("Secrets store locked: master key missing or too short");

        return pbe.encrypt(data);
	}

	/**
	 * Decrypt data sealed by {@link #seal(String)}.
	 *
	 * @param sealed encrypted text
	 * @return clear text
	 * @throws PlatformException CIF-500 when the store is locked or the data was sealed with another master key
	 */
	public String unseal(String sealed)
	{
		StandardPBEStringEncryptor pbe = encryptor;

        if (pbe == null) throw new PlatformException(PlatformException.Code.CIF_500, "secret", "secrets store locked (master key missing)");

        try
		{
			return pbe.decrypt(sealed);
		}
		catch (EncryptionOperationNotPossibleException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "secret", "data cannot be decrypted with the master key of this node");
		}
	}

	/**
	 * Delete an alias.
	 *
	 * @param alias alias
	 * @param user  user who deletes it, for the audit log
	 * @return <code>true</code> when the alias existed
	 * @throws PlatformException CIF-500 when the file cannot be written
	 */
	public boolean delete(String alias, String user)
	{
		if (!contains(alias)) return false;

		Map<String, String> map = new TreeMap<>(values);
		map.remove(alias);
		map.remove(CHANGED_PREFIX + alias);
		write(map);

		audit.info("Secret karaf:{} deleted by {}", alias, user);

		return true;
	}

	/**
	 * Get the aliases of the store, without their values.
	 *
	 * @return aliases, sorted
	 */
	public List<Entry> aliases()
	{
		Map<String, String> map = values;
		List<Entry> entries = new ArrayList<>();

        for (Map.Entry<String, String> value : map.entrySet())
		{
			if (value.getKey().startsWith(CHANGED_PREFIX)) continue;

			String change = map.get(CHANGED_PREFIX + value.getKey());
			entries.add(new Entry(value.getKey(), isEncrypted(value.getValue()), time(change), version(change)));
		}

		return entries;
	}

	/**
	 * Add a listener called after each change of the store (rotation: renew connections and tokens).
	 *
	 * @param listener listener
	 */
	public void addListener(Runnable listener)
	{
		listeners.add(listener);
	}

	/**
	 * Remove a listener.
	 *
	 * @param listener listener
	 */
	public void removeListener(Runnable listener)
	{
		listeners.remove(listener);
	}

	/**
	 * Check an alias name.
	 *
	 * @param alias alias
	 * @throws IllegalArgumentException when the alias is not valid
	 */
	public static void checkAlias(String alias)
	{
		if (alias == null || !ALIAS.matcher(alias).matches() || alias.startsWith(CHANGED_PREFIX))
		{
			throw new IllegalArgumentException("Alias not valid: letters, digits, '.', '-', '_', not starting with " + CHANGED_PREFIX);
		}
	}

	private void write(Map<String, String> map)
	{
		Path target = file;
		if (target == null) throw new IllegalStateException("Secrets store not configured yet");

		Path temp = target.resolveSibling(target.getFileName() + ".tmp");
		try
		{
			Files.deleteIfExists(temp);
			createPrivate(temp);

			// keep the keys added by hand (plain values, other entries) that are not in the map of the store
			Properties properties = new Properties();
			if (Files.exists(target))
			{
				try (Reader reader = Files.newBufferedReader(target, StandardCharsets.ISO_8859_1))
				{
					properties.load(reader);
				}
			}
			for (String key : new ArrayList<>(properties.stringPropertyNames()))
			{
				if (!map.containsKey(key) && (values.containsKey(key) || key.startsWith(CHANGED_PREFIX))) properties.remove(key);
			}
			properties.putAll(map);

			try (Writer writer = Files.newBufferedWriter(temp, StandardCharsets.ISO_8859_1))
			{
				properties.store(writer, HEADER);
			}

			try
			{
				Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			}
			catch (AtomicMoveNotSupportedException e)
			{
				Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
			}
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "secret", "secrets store " + target + " cannot be written: "
					+ e.getClass().getSimpleName(), e);
		}

		// applied at once; Config Admin brings the same content back through updated()
		values = Collections.unmodifiableMap(new TreeMap<>(map));

        changed();
	}

	private static void createPrivate(Path path) throws IOException
	{
		try
		{
			Files.createFile(path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
		}
		catch (UnsupportedOperationException e)
		{
			Files.createFile(path);
		}
	}

	/**
	 * Get the entry of an alias, without its value.
	 *
	 * @param alias alias
	 * @return entry, <code>null</code> when the alias is missing
	 */
	public Entry entry(String alias)
	{
		if (!contains(alias)) return null;

		String change = values.get(CHANGED_PREFIX + alias);

        return new Entry(alias, isEncrypted(values.get(alias)), time(change), version(change));
	}

	private static Instant time(String change)
	{
		if (change == null) return null;

		int hash = change.indexOf('#');
		try
		{
			return Instant.parse(hash < 0 ? change : change.substring(0, hash));
		}
		catch (RuntimeException e)
		{
			return null;	// written by hand: time unknown
		}
	}

	private static int version(String change)
	{
		int hash = change != null ? change.indexOf('#') : -1;
		if (hash < 0) return 0;

		try
		{
			return Integer.parseInt(change.substring(hash + 1));
		}
		catch (NumberFormatException e)
		{
			return 0;
		}
	}

	private static boolean isEncrypted(String value)
	{
		return value.startsWith("ENC(") && value.endsWith(")");
	}

	private static boolean isSystemKey(String key)
	{
		return key.equals("service.pid") || key.startsWith("felix.") || key.startsWith("service.");
	}

	private void changed()
	{
		for (Runnable listener : listeners)
		{
			try
			{
				listener.run();
			}
			catch (RuntimeException e)
			{
				log.error("Secrets listener failed: {}", e.getClass().getName());
			}
		}
	}
}

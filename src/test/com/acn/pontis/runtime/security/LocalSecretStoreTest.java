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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Hashtable;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class LocalSecretStoreTest
{
	private static final char[] KEY = "0123456789abcdef0123456789abcdef-master".toCharArray();

	@TempDir
	Path dir;

	private LocalSecretStore open(Path file)
	{
		LocalSecretStore store = new LocalSecretStore();
		store.configure(file, KEY.clone());
		return store;
	}

	/** What Config Admin brings back after the file changed. */
	private static void reload(LocalSecretStore store, Path file) throws IOException
	{
		Properties properties = new Properties();
		try (Reader reader = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1))
		{
			properties.load(reader);
		}
		Hashtable<String, Object> dictionary = new Hashtable<>();
		properties.stringPropertyNames().forEach(key -> dictionary.put(key, properties.getProperty(key)));
		dictionary.put("service.pid", LocalSecretStore.PID);
		store.updated(dictionary);
	}

	@Test
	void setResolveDelete() throws IOException
	{
		Path file = dir.resolve("com.acn.pontis.secrets.cfg");
		LocalSecretStore store = open(file);
		AtomicInteger changes = new AtomicInteger();
		store.addListener(changes::incrementAndGet);

		store.set("pipeline.outbound.password", "s3cr3t-value".toCharArray(), "karaf");

		String content = Files.readString(file, StandardCharsets.ISO_8859_1);
		assertFalse(content.contains("s3cr3t-value"));
		assertTrue(content.contains("pipeline.outbound.password=ENC("));
		assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(file)));
		assertEquals("s3cr3t-value", store.resolve("pipeline.outbound.password"));
		assertEquals(1, changes.get());

		// a new store with the same master key reads the file written by the first one
		LocalSecretStore other = open(file);
		reload(other, file);
		assertEquals("s3cr3t-value", other.resolve("pipeline.outbound.password"));

		List<LocalSecretStore.Entry> aliases = other.aliases();
		assertEquals(1, aliases.size());
		assertTrue(aliases.get(0).encrypted());
		assertNotNull(aliases.get(0).changed());
		assertEquals(1, aliases.get(0).version());

		store.set("pipeline.outbound.password", "rotated".toCharArray(), "karaf");
		assertEquals(2, store.entry("pipeline.outbound.password").version());
		assertNull(store.entry("noc_tt.password"));

		assertTrue(store.delete("pipeline.outbound.password", "karaf"));
		assertFalse(store.delete("pipeline.outbound.password", "karaf"));
		assertFalse(Files.readString(file).contains("pipeline.outbound.password"));
	}

	@Test
	void sameValueEncryptedTwiceDiffers() throws IOException
	{
		Path file = dir.resolve("s.cfg");
		LocalSecretStore store = open(file);
		store.set("a.one", "same".toCharArray(), "karaf");
		store.set("a.two", "same".toCharArray(), "karaf");

		Properties properties = new Properties();
		try (Reader reader = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1))
		{
			properties.load(reader);
		}
		assertNotEquals(properties.getProperty("a.one"), properties.getProperty("a.two"));
	}

	@Test
	void missingAndLocked() throws IOException
	{
		Path file = dir.resolve("s.cfg");
		PlatformException missing = assertThrows(PlatformException.class, () -> open(file).resolve("noc_tt.password"));
		assertEquals(PlatformException.Code.CIF_424, missing.getCode());

		LocalSecretStore locked = new LocalSecretStore();
		locked.configure(file, "short".toCharArray());
		assertFalse(locked.isOpen());
		assertThrows(IllegalStateException.class, () -> locked.set("a.b", "v".toCharArray(), "karaf"));

		LocalSecretStore good = open(file);
		good.set("a.b", "v".toCharArray(), "karaf");
		reload(locked, file);
		assertEquals(PlatformException.Code.CIF_500, assertThrows(PlatformException.class, () -> locked.resolve("a.b")).getCode());

		LocalSecretStore wrongKey = new LocalSecretStore();
		wrongKey.configure(file, "another-master-key-of-32-characters!!".toCharArray());
		reload(wrongKey, file);
		PlatformException e = assertThrows(PlatformException.class, () -> wrongKey.resolve("a.b"));
		assertEquals(PlatformException.Code.CIF_500, e.getCode());
		assertTrue(e.getMessage().contains("a.b"));
	}

	@Test
	void plainValuesWrittenByHandAreKept() throws IOException
	{
		Path file = dir.resolve("s.cfg");
		Files.writeString(file, "pipeline.outbound.username = pipeline-client\n");
		LocalSecretStore store = open(file);
		reload(store, file);

		store.set("pipeline.outbound.password", "p".toCharArray(), "karaf");
		reload(store, file);

		assertEquals("pipeline-client", store.resolve("pipeline.outbound.username"));
		assertEquals("p", store.resolve("pipeline.outbound.password"));
		assertFalse(store.aliases().stream().anyMatch(entry -> entry.alias().startsWith(LocalSecretStore.CHANGED_PREFIX)));
		assertFalse(store.contains("service.pid"));
	}

	@Test
	void aliases()
	{
		LocalSecretStore.checkAlias("pipeline.outbound.password");
		LocalSecretStore.checkAlias("sn.oauth.clientSecret");
		assertThrows(IllegalArgumentException.class, () -> LocalSecretStore.checkAlias("bad alias"));
		assertThrows(IllegalArgumentException.class, () -> LocalSecretStore.checkAlias("changed.x"));
		assertThrows(IllegalArgumentException.class, () -> LocalSecretStore.checkAlias(null));
	}

	@Test
	void resolver()
	{
		LocalSecretStore store = open(dir.resolve("s.cfg"));
		store.set("pipeline.outbound.password", "p".toCharArray(), "karaf");
		store.set("sn.oauth.clientSecret", "c".toCharArray(), "karaf");
		SecretResolver resolver = new SecretResolver(store);

		assertEquals("p", resolver.resolve("karaf:pipeline.outbound.password"));
		assertEquals("plain", resolver.resolve("plain"));
		assertNull(resolver.resolve(null));
		assertEquals("c", resolver.credential("sn.oauth.clientSecret", null));
		assertEquals("p", resolver.credential("sn.oauth.clientSecret", "karaf:pipeline.outbound.password"));
		assertEquals(List.of("karaf:noc_tt.password"), resolver.missing(List.of("karaf:noc_tt.password",
				"karaf:pipeline.outbound.password", "host", "karaf:noc_tt.password")));
		assertEquals(PlatformException.Code.CIF_424, assertThrows(PlatformException.class,
				() -> resolver.resolve("karaf:noc_tt.password")).getCode());
	}
}

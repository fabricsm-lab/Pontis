package com.acn.pontis.channels.ecc;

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

import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.Header;
import com.acn.pontis.runtime.security.LocalSecretStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class IdempotencyStoreTest
{
	@TempDir
	Path dir;

	private LocalSecretStore secrets;
	private MutableClock clock;

	static final class MutableClock extends Clock
	{
		Instant now = Instant.parse("2026-12-10T09:00:00Z");

		@Override
		public ZoneOffset getZone()
		{
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone)
		{
			return this;
		}

		@Override
		public Instant instant()
		{
			return now;
		}
	}

	@BeforeEach
	void start()
	{
		secrets = new LocalSecretStore();
		secrets.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		clock = new MutableClock();
	}

	private static Envelope request(String correlationId)
	{
		Header header = new Header("1.0", correlationId, "pipeline", "CREATE_VM", Header.MessageType.CreateEntry, Header.Execution.ASYNC, 2,
				null, "john.doe", "2026-12-10T08:59:00Z", 0);
		return new Envelope(header, Map.of("password", "secret-attr"), null, null, null);
	}

	private IdempotencyStore open()
	{
		IdempotencyStore store = new IdempotencyStore(dir.resolve("idempotency"), secrets, clock);
		store.open();
		return store;
	}

	@Test
	void entriesSurviveARestartButNotTheResponse() throws IOException
	{
		IdempotencyStore store = open();
		assertFalse(store.admit(request("CIF-2026-0000001"), "out1", "n|t1").duplicate());
		assertEquals(1, store.inFlight());
		store.done("CIF-2026-0000001", "SUCCESS", null, "{\"attributes\":{\"vmId\":\"vm-4711\"}}");
		assertEquals(1, store.pending().size());
		assertTrue(store.response("CIF-2026-0000001").contains("vm-4711"));

		try (Stream<Path> files = Files.list(dir.resolve("idempotency")))
		{
			Path file = files.findFirst().orElseThrow();
			String raw = Files.readString(file);
			assertFalse(raw.contains("vm-4711"));
			assertFalse(raw.contains("secret-attr"));
			assertFalse(file.getFileName().toString().contains("CIF-2026-0000001"));
		}

		IdempotencyStore again = open();
		assertEquals(1, again.size());
		assertEquals(0, again.inFlight());
		assertEquals("SUCCESS", again.get("CIF-2026-0000001").status());
		assertNull(again.response("CIF-2026-0000001"));
		assertTrue(again.get("CIF-2026-0000001").pending());
		Envelope header = again.request("CIF-2026-0000001");
		assertEquals("CREATE_VM", header.header().message());
		assertTrue(header.attributes().isEmpty());
	}

	@Test
	void deliveredResponseLeavesTheMemory()
	{
		IdempotencyStore store = open();
		store.admit(request("CIF-2026-0000001"), "out1", "n|t1");
		store.done("CIF-2026-0000001", "SUCCESS", null, "{}");
		store.delivery("CIF-2026-0000001", "out1", "n|t1", true);
		assertNull(store.response("CIF-2026-0000001"));
		assertFalse(store.get("CIF-2026-0000001").pending());
	}

	@Test
	void aNewClaimReplacesTheRecordToComplete()
	{
		IdempotencyStore store = open();
		store.admit(request("CIF-2026-0000001"), "out1", "n|t1");
		store.done("CIF-2026-0000001", "SUCCESS", null, "{}");
		store.delivery("CIF-2026-0000001", "out1", "n|t1", false);
		assertTrue(store.get("CIF-2026-0000001").blocked());
		assertTrue(store.pending().isEmpty());

		IdempotencyStore.Admission admission = store.admit(request("CIF-2026-0000001"), "out1", "n|t2");
		assertTrue(admission.duplicate());
		assertEquals("n|t2", admission.entry().claimMarker());
		assertTrue(admission.entry().pending());

		// late answer for the old claim: ignored
		store.delivery("CIF-2026-0000001", "out1", "n|t1", true);
		assertTrue(store.get("CIF-2026-0000001").pending());
		store.delivery("CIF-2026-0000001", "out1", "n|t2", true);
		assertTrue(store.get("CIF-2026-0000001").delivered());
	}

	@Test
	void requeueOnlyAFailedOrStuckMessage()
	{
		IdempotencyStore store = open();
		store.admit(request("CIF-2026-0000001"), "o1", "m");
		store.done("CIF-2026-0000001", "SUCCESS", null, "{}");
		assertNull(store.requeue("CIF-2026-0000001", "admin"));
		assertNull(store.requeue("CIF-2026-0000009", "admin"));

		store.admit(request("CIF-2026-0000002"), "o2", "m");
		store.done("CIF-2026-0000002", "FAILED", "CIF-502", "{}");
		store.delivery("CIF-2026-0000002", "o2", "m", true);
		IdempotencyStore.Entry entry = store.requeue("CIF-2026-0000002", "admin");
		assertEquals(IdempotencyStore.State.QUEUED, entry.state());
		assertEquals("o2", entry.outputSysId());
		assertEquals(1, entry.reprocess());
		assertEquals("admin", entry.reprocessedBy());
		assertFalse(entry.delivered());
		assertNull(store.response("CIF-2026-0000002"));

		// an entry left QUEUED by an internal error can be requeued too; the count survives a restart
		assertEquals(2, store.requeue("CIF-2026-0000002", "ops").reprocess());
		IdempotencyStore reopened = open();
		assertEquals(2, reopened.get("CIF-2026-0000002").reprocess());
		assertEquals("ops", reopened.get("CIF-2026-0000002").reprocessedBy());
	}

	@Test
	void purgeKeepsWhatIsNotDelivered()
	{
		IdempotencyStore store = open();
		store.admit(request("CIF-2026-0000001"), "o1", "m");
		store.done("CIF-2026-0000001", "SUCCESS", null, "{}");
		store.delivery("CIF-2026-0000001", "o1", "m", true);
		store.admit(request("CIF-2026-0000002"), "o2", "m");
		store.done("CIF-2026-0000002", "SUCCESS", null, "{}");
		store.admit(request("CIF-2026-0000003"), "o3", "m");

		clock.now = clock.now.plus(Duration.ofDays(8));
		assertEquals(1, store.purge(Duration.ofDays(7)));
		assertNull(store.get("CIF-2026-0000001"));
		assertNotNull(store.get("CIF-2026-0000002"));
		assertNotNull(store.get("CIF-2026-0000003"));
		assertEquals(2, open().size());
	}
}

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
import com.acn.pontis.api.model.Header;
import com.acn.pontis.channels.ecc.IdempotencyStore;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.security.LocalSecretStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ProfileProcessorTest
{
	@TempDir
	Path dir;

	private IdempotencyStore store;
	private final AtomicReference<RuntimeException> failure = new AtomicReference<>();
	private ProfileProcessor processor;
	private String payload;

	static AgentConfig.Profile profile(Integer retries, Integer interval)
	{
		return new AgentConfig.Profile("p1", "pipeline", "Pipeline", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, retries, interval, null, null, null, null, null, 2, null, null);
	}

	@BeforeEach
	void start()
	{
		LocalSecretStore secrets = new LocalSecretStore();
		secrets.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		store = new IdempotencyStore(dir.resolve("idempotency"), secrets, Clock.systemUTC());
		store.open();

		Header header = new Header("1.0", "CIF-2026-0000001", "pipeline", "CREATE_VM", Header.MessageType.CreateEntry, Header.Execution.ASYNC,
				2, null, "john.doe", "2026-12-10T08:59:00Z", 0);
		Envelope request = new Envelope(header, Map.of("hostname", "app-017"), null, null, null);
		payload = EnvelopeCodec.write(request);
		store.admit(request, "o1", "n|t1");

		processor = new ProfileProcessor(store, (profile, envelope) ->
		{
			if (failure.get() != null) throw failure.get();
			return envelope.success(Map.of("vmId", "vm-4711"));
		});
	}

	@Test
	void successGivesTheResponse()
	{
		ProfileProcessor.Outcome outcome = processor.handle(profile(null, null), payload, 1);
		assertEquals(ProfileProcessor.Kind.RESPONSE, outcome.kind());
		assertEquals(Envelope.Status.SUCCESS, outcome.response().status());
	}

	@Test
	void technicalFailureIsRetriedThenDeadLettered()
	{
		failure.set(new PlatformException(PlatformException.Code.CIF_504, "external", "pipeline did not answer in 6 s"));
		AgentConfig.Profile profile = profile(2, 10);

		ProfileProcessor.Outcome first = processor.handle(profile, payload, 1);
		assertEquals(ProfileProcessor.Kind.RETRY, first.kind());
		assertEquals(10_000, first.delay());
		assertEquals("CIF-504", first.error().code());

		assertEquals(40_000, processor.handle(profile, payload, 2).delay());

		ProfileProcessor.Outcome last = processor.handle(profile, payload, 3);
		assertEquals(ProfileProcessor.Kind.DEAD, last.kind());
		assertEquals(Envelope.Status.FAILED, last.response().status());
		assertEquals("CIF-504", last.response().error().code());
	}

	@Test
	void defaultRetriesAndDelays()
	{
		failure.set(new IllegalStateException("connection reset, password=abc"));
		AgentConfig.Profile profile = profile(null, null);
		ProfileProcessor.Outcome outcome = processor.handle(profile, payload, 1);
		assertEquals(5_000, outcome.delay());
		assertEquals("CIF-500", outcome.error().code());
		assertFalse(outcome.error().message().contains("abc"));
		assertEquals(5_000L * 4 * 4 * 4 * 4, ProfileProcessor.delay(profile, 5));
		assertEquals(ProfileProcessor.Kind.RETRY, processor.handle(profile, payload, 5).kind());
		assertEquals(ProfileProcessor.Kind.DEAD, processor.handle(profile, payload, 6).kind());
	}

	@Test
	void functionalFailureClosesAtOnce()
	{
		failure.set(new PlatformException(PlatformException.Code.CIF_400, "mapping", "hostname missing"));
		ProfileProcessor.Outcome outcome = processor.handle(profile(5, 5), payload, 1);
		assertEquals(ProfileProcessor.Kind.RESPONSE, outcome.kind());
		assertEquals("CIF-400", outcome.response().error().code());
	}

	@Test
	void doneOrUnknownMessageIsSkipped()
	{
		store.done("CIF-2026-0000001", "SUCCESS", null, "{}");
		assertEquals(ProfileProcessor.Kind.SKIP, processor.handle(profile(null, null), payload, 1).kind());

		String other = payload.replace("CIF-2026-0000001", "CIF-2026-0000002");
		assertEquals(ProfileProcessor.Kind.SKIP, processor.handle(profile(null, null), other, 1).kind());
	}

	@Test
	void retryAfterWinsWhenLonger()
	{
		failure.set(new PlatformException(PlatformException.Code.CIF_503, "http", "HTTP 429", true, Duration.ofSeconds(120), null));
		ProfileProcessor.Outcome outcome = processor.handle(profile(5, 5), payload, 1);
		assertEquals(ProfileProcessor.Kind.RETRY, outcome.kind());
		assertEquals(120000, outcome.delay());

		failure.set(new PlatformException(PlatformException.Code.CIF_502, "http", "HTTP 404", false, null, null));
		assertEquals(ProfileProcessor.Kind.RESPONSE, processor.handle(profile(5, 5), payload, 1).kind());
	}

	@Test
	void shutdownWaitsForTheLongestCall()
	{
		assertEquals(45, ProfileRoutes.shutdownTimeout(List.of()));
		assertEquals(45, ProfileRoutes.shutdownTimeout(List.of(profile(5, 5))));
		AgentConfig.Profile slow = new AgentConfig.Profile("p2", "slow", "Slow", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, null, null, 90500, null, null, null, null, 1, null, null);
		assertEquals(106, ProfileRoutes.shutdownTimeout(List.of(profile(5, 5), slow)));
	}
}

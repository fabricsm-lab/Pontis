package com.acn.pontis.channels.sync;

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

import com.acn.pontis.api.control.Management;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.channels.outbound.MessageExecutor;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.transform.TransformAnalyzer;
import com.acn.pontis.runtime.transform.TransformEngine;
import com.acn.pontis.services.pairing.PairingService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests of the synchronous channel: timeout cascade, checks of the call, answers.
 */
class SyncServiceTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String INSTANCE_ID = "a1b2c3d4e5f60718293a4b5c6d7e8f90";

	@TempDir
	Path dir;

	private final Map<String, String> config = new HashMap<>();
	private final AtomicReference<Duration> limit = new AtomicReference<>();
	private final AtomicReference<MessageExecutor> behaviour = new AtomicReference<>();
	private SyncService sync;

	@BeforeEach
	void start()
	{
		config.put(PontisConfig.SN_AGENT, "karaf.dc1");
		config.put(PontisConfig.NODE_ID, "pontis-dc1-01");
		config.put(PontisConfig.SN_INSTANCE_URL, "https://client.service-now.com");
		config.put(PontisConfig.PLATFORM_INSTANCE_ID, INSTANCE_ID);
		config.put(PontisConfig.AUTH_SYSTEM_USER, "cif-dc1");
		config.put(PontisConfig.SYNC_AUTH_TYPE, "BASIC");

		LocalSecretStore store = new LocalSecretStore();
		store.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		store.set(PontisConfig.AUTH_SYSTEM_PASSWORD, "Cif-Pw-123".toCharArray(), "test");
		PairingService pairing = new PairingService(() -> new PontisConfig(config), store, keys -> { }, (url, body, headers) ->
				new PairingService.Answer(403, ""), Runnable::run, () -> null, Clock.systemUTC());
		Management.Node node = new Management.Node()
		{
			@Override
			public boolean isUp()
			{
				return true;
			}

			@Override
			public AgentConfig refresh()
			{
				return null;
			}
		};
		Management api = new Management(() -> new PontisConfig(config), pairing, store, node, () -> null,
				new TransformAnalyzer(new TransformEngine(Duration.ofSeconds(2))), "1.0.1");

		AgentConfig.Profile pipeline = new AgentConfig.Profile("p1", "pipeline", "Pipeline", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, null, null, null, null, null, null, null, 2, null,
				List.of(message("LOOKUP_VM", "sync", 2000), message("CREATE_VM", "async", null)));
		AgentConfig loaded = new AgentConfig("karaf.dc1", "a1", "v1", Instant.now(), Map.of("pipeline", pipeline), Map.of());

		behaviour.set((profile, request) -> request.success(Map.of("id", "vm-42", "state", "running")));
		MessageExecutor executor = new MessageExecutor()
		{
			@Override
			public Envelope execute(AgentConfig.Profile profile, Envelope request)
			{
				return behaviour.get().execute(profile, request);
			}

			@Override
			public Envelope execute(AgentConfig.Profile profile, Envelope request, Duration timeout)
			{
				limit.set(timeout);
				return execute(profile, request);
			}
		};
		sync = new SyncService(() -> new PontisConfig(config), () -> loaded, () -> executor, api);
	}

	@AfterEach
	void stop()
	{
		sync.close();
	}

	private static AgentConfig.Message message(String id, String execution, Integer timeout)
	{
		return new AgentConfig.Message("m-" + id, id, "GetEntry", execution, "outbound", null, null, null, null, null, null, null, null, 1,
				timeout, "/vms/{hostname}", null, null, List.of(), List.of(), List.of());
	}

	private static String envelope(String message, String execution)
	{
		return "{\"header\":{\"contractVersion\":\"1.0\",\"correlationId\":\"CIF-2026-0014101\",\"profile\":\"pipeline\",\"message\":\""
				+ message + "\",\"messageType\":\"GetEntry\",\"execution\":\"" + execution + "\",\"profileVersion\":2,"
				+ "\"timestamp\":\"2026-12-10T09:00:00Z\"},\"attributes\":{\"hostname\":\"app-tst-017\"}}";
	}

	private Management.Reply call(String method, String message, String body, String password)
	{
		Map<String, String> headers = new HashMap<>();
		headers.put("X-CIF-Contract", "1.0");
		headers.put("X-CIF-Instance", INSTANCE_ID);
		headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString(("cif-dc1:" + password).getBytes(StandardCharsets.UTF_8)));
		return sync.handle(new Management.Request(method, "/cif/v1/sync/" + message, headers,
				body != null ? body.getBytes(StandardCharsets.UTF_8) : null, null));
	}

	private static String code(Management.Reply reply) throws IOException
	{
		return MAPPER.readTree(reply.body()).path("error").path("code").asText();
	}

	@Test
	void timeoutCascade()
	{
		SyncService.Limits standard = SyncService.limits(null, 30000, null);
		assertEquals(Duration.ofSeconds(8), standard.cif());
		assertEquals(Duration.ofSeconds(7), standard.pontis());
		assertEquals(Duration.ofSeconds(6), standard.external());

		assertEquals(Duration.ofSeconds(5), SyncService.limits(8000, 5000, null).pontis());
		assertEquals(Duration.ofSeconds(4), SyncService.limits(8000, 5000, null).external());
		assertEquals(Duration.ofSeconds(3), SyncService.limits(8000, 30000, 3000).external());
		assertEquals(Duration.ofMillis(750), SyncService.limits(1000, 30000, null).pontis());
		assertEquals(Duration.ofMillis(500), SyncService.limits(1000, 30000, null).external());
		assertEquals("/cif/v1/sync/", SyncService.prefix(new PontisConfig(config)));
	}

	@Test
	void success() throws IOException
	{
		Management.Reply reply = call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "sync"), "Cif-Pw-123");
		assertEquals(200, reply.status(), reply.body());
		assertEquals("CIF-2026-0014101", reply.headers().get("X-Correlation-ID"));
		assertEquals("1.0", reply.headers().get("X-CIF-Contract"));
		JsonNode body = MAPPER.readTree(reply.body());
		assertEquals("SUCCESS", body.path("status").asText());
		assertEquals("vm-42", body.path("attributes").path("id").asText());
		assertEquals(Duration.ofMillis(1500), limit.get());
	}

	@Test
	void refusedCalls() throws IOException
	{
		assertEquals(401, call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "sync"), "wrong").status());
		assertEquals("CIF-400", code(call("GET", "LOOKUP_VM", null, "Cif-Pw-123")));
		assertEquals("CIF-400", code(call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "async"), "Cif-Pw-123")));
		assertEquals("CIF-400", code(call("POST", "OTHER", envelope("LOOKUP_VM", "sync"), "Cif-Pw-123")));
		assertEquals("CIF-400", code(call("POST", "CREATE_VM", envelope("CREATE_VM", "sync"), "Cif-Pw-123")));
		assertEquals(404, call("POST", "UNKNOWN", envelope("UNKNOWN", "sync"), "Cif-Pw-123").status());
		assertEquals(400, call("POST", "LOOKUP_VM", "{not json", "Cif-Pw-123").status());
		assertNull(limit.get());

		config.put(PontisConfig.SYNC_AUTH_TYPE, "OAUTH2");
		assertEquals(401, call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "sync"), "Cif-Pw-123").status());
	}

	@Test
	void errorsOfTheExternalSystem() throws IOException
	{
		behaviour.set((profile, request) -> request.failed(new PlatformError("CIF-404", "fault", "VM unknown", false)));
		Management.Reply reply = call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "sync"), "Cif-Pw-123");
		assertEquals(404, reply.status());
		assertEquals("VM unknown", MAPPER.readTree(reply.body()).path("error").path("message").asText());

		behaviour.set((profile, request) ->
		{
			throw new PlatformException(PlatformException.Code.CIF_502, "http", "pipeline answered 503");
		});
		reply = call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "sync"), "Cif-Pw-123");
		assertEquals(502, reply.status());
		assertTrue(MAPPER.readTree(reply.body()).path("error").path("retryable").asBoolean());

		behaviour.set((profile, request) ->
		{
			throw new IllegalStateException("password Secret-1 leaked?");
		});
		reply = call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "sync"), "Cif-Pw-123");
		assertEquals(500, reply.status());
		assertFalse(reply.body().contains("Secret-1"));
	}

	@Test
	void pontisAnswersBeforePlatform()
	{
		behaviour.set((profile, request) ->
		{
			try
			{
				Thread.sleep(5000);
			}
			catch (InterruptedException e)
			{
				Thread.currentThread().interrupt();
			}
			return request.success(Map.of());
		});
		long start = System.nanoTime();
		Management.Reply reply = call("POST", "LOOKUP_VM", envelope("LOOKUP_VM", "sync"), "Cif-Pw-123");
		long elapsed = (System.nanoTime() - start) / 1000000;
		assertEquals(504, reply.status());
		assertTrue(elapsed >= 1700 && elapsed < 2000, "answered after " + elapsed + " ms");
	}
}

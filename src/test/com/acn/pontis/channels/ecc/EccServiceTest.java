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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.acn.pontis.services.platform.PlatformClient;
import com.acn.pontis.services.platform.ServiceNowService;
import com.acn.pontis.services.platform.TestServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class EccServiceTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String CLAIM = "/api/x_1234_acn_cif/v1/claim";
	private static final String COMPLETE = "/api/x_1234_acn_cif/v1/complete";

	@TempDir
	Path dir;

	private TestServer server;
	private ServiceNowService service;
	private IdempotencyStore store;
	private final List<Envelope> sent = new ArrayList<>();
	private final Deque<List<String[]>> claims = new ArrayDeque<>();
	private String request;
	private AgentConfig config;
	private EccService ecc;

	@BeforeEach
	void start() throws IOException
	{
		try (InputStream in = getClass().getResourceAsStream("/com/acn/pontis/api/model/samples/outbound-request-async.json"))
		{
			request = new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}

		server = new TestServer();
		LocalSecretStore secrets = new LocalSecretStore();
		secrets.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		secrets.set(PontisConfig.SN_PASSWORD, "pw-of-pontis".toCharArray(), "test");

		Map<String, String> map = new HashMap<>();
		map.put(PontisConfig.SN_INSTANCE_URL, server.url().toString());
		map.put(PontisConfig.SN_AUTH_TYPE, "BASIC");
		map.put(PontisConfig.SN_USERNAME, "pontis.karaf.dc1");
		map.put(PontisConfig.SN_AGENT, "karaf.dc1");
		map.put(PontisConfig.PLATFORM_SCOPE, "x_1234_acn_cif");
		service = ServiceNowService.connect(new PontisConfig(map), new SecretResolver(secrets));

		AgentConfig.Message createVm = new AgentConfig.Message("m1", "CREATE_VM", "CreateEntry", "async", "outbound", null, null, null,
				null, null, null, null, null, 1, null, null, null, null, null, null, null);
		AgentConfig.Profile pipeline = new AgentConfig.Profile("p1", "pipeline", "Pipeline", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, null, null, null, null, null, null, null, 2, null, List.of(createVm));
		config = new AgentConfig("karaf.dc1", "a1", "v1", Instant.now(), Map.of("pipeline", pipeline),
				Map.of("noc_tt", "connector sftp not deployed on this node"));

		store = new IdempotencyStore(dir.resolve("idempotency"), secrets, Clock.systemUTC());
		store.open();
		ecc = settings(50, 500);

		server.on(CLAIM, r ->
		{
			List<String[]> records = claims.isEmpty() ? List.of() : claims.poll();
			ObjectNode answer = MAPPER.createObjectNode();
			answer.put("claimMarker", "pontis-dc1-01|" + server.requests(CLAIM).size());
			ArrayNode list = answer.putArray("records");
			for (String[] record : records)
			{
				ObjectNode item = list.addObject();
				item.put("sysId", record[0]);
				item.put("name", record[1]);
				item.put("source", record[2]);
				item.put("createdOn", "2026-12-10T08:59:58Z");
				item.put("payload", record[3]);
			}
			return TestServer.Reply.json(200, answer.toString());
		});
		server.on(COMPLETE, r -> TestServer.Reply.json(200, "{\"inputSysId\":\"in1\",\"alreadyClosed\":false}"));
	}

	private EccService settings(int batch, int maxInFlight)
	{
		PlatformClient platform = new PlatformClient(service, "karaf.dc1", "pontis-dc1-01");
		return new EccService(platform, () -> config, store, (profile, envelope, payload) -> sent.add(envelope),
				new EccService.Settings(batch, maxInFlight, Duration.ofSeconds(300), Duration.ofDays(7)), Clock.systemUTC());
	}

	@AfterEach
	void stop()
	{
		service.close();
		server.close();
	}

	private String payload(String correlationId)
	{
		return request.replace("CIF-2026-0001042", correlationId);
	}

	private String[] record(String sysId, String correlationId)
	{
		return new String[]{sysId, "CREATE_VM", correlationId, payload(correlationId)};
	}

	private static List<String[]> batch(String[]... records)
	{
		return Arrays.asList(records);
	}

	private JsonNode completion(int index) throws IOException
	{
		return MAPPER.readTree(server.requests(COMPLETE).get(index).bodyText());
	}

	@Test
	void claimDispatchAndComplete() throws IOException
	{
		claims.add(batch(record("out1", "CIF-2026-0000001")));
		assertEquals(1, ecc.poll());

		JsonNode claim = MAPPER.readTree(server.requests(CLAIM).get(0).bodyText());
		assertEquals("karaf.dc1", claim.path("agent").asText());
		assertEquals("pontis-dc1-01", claim.path("nodeId").asText());
		assertEquals(50, claim.path("max").asInt());
		assertEquals(300, claim.path("leaseSeconds").asInt());

		assertEquals(1, sent.size());
		assertEquals("CIF-2026-0000001", sent.get(0).header().correlationId());
		assertEquals(1, store.inFlight());
		assertTrue(server.requests(COMPLETE).isEmpty());

		ecc.complete(sent.get(0).success(Map.of("vmId", "vm-4711")));
		JsonNode body = completion(0);
		assertEquals("out1", body.path("outputSysId").asText());
		assertEquals("pontis-dc1-01|1", body.path("claimMarker").asText());
		assertEquals("processed", body.path("state").asText());
		assertEquals("SUCCESS", body.path("response").path("status").asText());
		assertEquals("vm-4711", body.path("response").path("attributes").path("vmId").asText());
		assertEquals("CIF-2026-0000001", server.requests(COMPLETE).get(0).header("X-Correlation-ID"));
		assertTrue(store.get("CIF-2026-0000001").delivered());
		assertEquals(0, store.inFlight());
	}

	@Test
	void fullBatchClaimsAgainUntilTheNodeIsFull() throws IOException
	{
		ecc = settings(2, 3);
		claims.add(batch(record("o1", "CIF-2026-0000001"), record("o2", "CIF-2026-0000002")));
		claims.add(batch(record("o3", "CIF-2026-0000003")));
		assertEquals(3, ecc.poll());
		assertEquals(2, server.requests(CLAIM).size());
		assertEquals(1, MAPPER.readTree(server.requests(CLAIM).get(1).bodyText()).path("max").asInt());

		// node full: no claim
		assertEquals(0, ecc.poll());
		assertEquals(2, server.requests(CLAIM).size());
	}

	@Test
	void profileLimitStopsTheClaims()
	{
		AgentConfig.Profile pipeline = config.profile("pipeline");
		AgentConfig.Profile limited = new AgentConfig.Profile(pipeline.sysId(), pipeline.interfaceId(), pipeline.name(),
				pipeline.configurationProfile(), null, "activemq", false, AgentConfig.SecurityLevel.STANDARD, null, null, null, 1, null, null,
				null, 2, null, pipeline.messages());
		config = new AgentConfig("karaf.dc1", "a1", "v2", Instant.now(), Map.of("pipeline", limited), Map.of());

		claims.add(batch(record("o1", "CIF-2026-0000001")));
		assertEquals(1, ecc.poll());
		assertEquals(0, ecc.poll());
		assertEquals(1, server.requests(CLAIM).size());

		ecc.complete(sent.get(0).success(Map.of()));
		ecc.poll();
		assertEquals(2, server.requests(CLAIM).size());
	}

	@Test
	void unreadableEnvelopeClosesTheRecordWithError() throws IOException
	{
		claims.add(batch(new String[]{"o1", "CREATE_VM", "CIF-2026-0000001", "{not json"},
				new String[]{"o2", "DELETE_VM", "CIF-2026-0000002", payload("CIF-2026-0000002")}));
		ecc.poll();

		assertTrue(sent.isEmpty());
		assertEquals(0, store.size());
		assertEquals("error", completion(0).path("state").asText());
		assertTrue(completion(0).path("errorString").asText().startsWith("CIF-400"));
		assertTrue(completion(0).path("response").isNull());
		assertTrue(completion(1).path("errorString").asText().contains("does not match"));
	}

	@Test
	void profileThatCannotRunGetsAFailedResponse() throws IOException
	{
		claims.add(batch(new String[]{"o1", "CREATE_VM", "CIF-2026-0000001", payload("CIF-2026-0000001").replace("\"pipeline\"", "\"noc_tt\"")},
				new String[]{"o2", "CREATE_VM", "CIF-2026-0000002", payload("CIF-2026-0000002").replace("\"pipeline\"", "\"ghost\"")},
				new String[]{"o3", "STOP_VM", "CIF-2026-0000003", payload("CIF-2026-0000003").replace("CREATE_VM", "STOP_VM")}));
		ecc.poll();

		assertTrue(sent.isEmpty());
		assertEquals("processed", completion(0).path("state").asText());
		assertEquals("FAILED", completion(0).path("response").path("status").asText());
		assertEquals("CIF-503", completion(0).path("response").path("error").path("code").asText());
		assertEquals("CIF-404", completion(1).path("response").path("error").path("code").asText());
		assertEquals("message", completion(2).path("response").path("error").path("reason").asText());
		assertEquals("FAILED", store.get("CIF-2026-0000001").status());
	}

	@Test
	void duplicateGetsThePreviousResult() throws IOException
	{
		claims.add(batch(record("o1", "CIF-2026-0000001")));
		ecc.poll();
		ecc.complete(sent.get(0).success(Map.of("vmId", "vm-4711")));

		claims.add(batch(record("o2", "CIF-2026-0000001")));
		ecc.poll();
		assertEquals(1, sent.size());
		JsonNode second = completion(1);
		assertEquals("o2", second.path("outputSysId").asText());
		assertEquals("processed", second.path("state").asText());
		assertEquals("FAILED", second.path("response").path("status").asText());
		assertEquals("CIF-409", second.path("response").path("error").path("code").asText());
		assertTrue(second.path("response").path("error").path("message").asText().contains("SUCCESS"));
		assertEquals("SUCCESS", store.get("CIF-2026-0000001").status());
	}

	@Test
	void responseLostByARestartClosesTheRecordWithThePreviousStatus() throws IOException
	{
		claims.add(batch(record("o1", "CIF-2026-0000001")));
		ecc.poll();
		server.onSequence(COMPLETE, TestServer.Reply.status(503), TestServer.Reply.json(200, "{\"inputSysId\":\"in1\"}"));
		ecc.complete(sent.get(0).success(Map.of("vmId", "vm-4711")));
		assertTrue(store.get("CIF-2026-0000001").pending());

		// restart of the node: the response was only in memory
		store.open();
		assertNull(store.response("CIF-2026-0000001"));
		ecc.poll();
		JsonNode body = completion(1);
		assertEquals("o1", body.path("outputSysId").asText());
		assertEquals("CIF-409", body.path("response").path("error").path("code").asText());
		assertEquals("CREATE_VM", body.path("response").path("header").path("message").asText());
		assertTrue(store.get("CIF-2026-0000001").delivered());
	}

	@Test
	void claimedAgainWhileQueuedCompletesTheLatestRecord() throws IOException
	{
		claims.add(batch(record("o1", "CIF-2026-0000001")));
		ecc.poll();
		claims.add(batch(record("o1", "CIF-2026-0000001")));
		ecc.poll();
		assertEquals(1, sent.size());
		assertTrue(server.requests(COMPLETE).isEmpty());

		ecc.complete(sent.get(0).success(Map.of()));
		assertEquals("pontis-dc1-01|2", completion(0).path("claimMarker").asText());
	}

	@Test
	void refusedCompletionWaitsForTheNewClaim() throws IOException
	{
		claims.add(batch(record("o1", "CIF-2026-0000001")));
		ecc.poll();
		server.onSequence(COMPLETE, TestServer.Reply.json(409, "{\"error\":{\"code\":\"CIF-409\",\"reason\":\"claim\",\"message\":\"claimed again\",\"retryable\":false}}"),
				TestServer.Reply.json(200, "{\"inputSysId\":\"in2\"}"));
		ecc.complete(sent.get(0).success(Map.of("vmId", "vm-4711")));
		assertTrue(store.get("CIF-2026-0000001").blocked());

		ecc.poll();
		assertEquals(1, server.requests(COMPLETE).size());

		claims.add(batch(record("o1", "CIF-2026-0000001")));
		ecc.poll();
		assertEquals(2, server.requests(COMPLETE).size());
		assertEquals("vm-4711", completion(1).path("response").path("attributes").path("vmId").asText());
		assertTrue(store.get("CIF-2026-0000001").delivered());
	}

	@Test
	void completionIsRetriedWhenPlatformIsDown() throws IOException
	{
		claims.add(batch(record("o1", "CIF-2026-0000001")));
		ecc.poll();
		server.onSequence(COMPLETE, TestServer.Reply.status(503), TestServer.Reply.json(200, "{\"inputSysId\":\"in1\"}"));
		ecc.complete(sent.get(0).failed(new PlatformError("CIF-502", "external", "pipeline answered 500", true)));
		assertTrue(store.get("CIF-2026-0000001").pending());

		ecc.poll();
		assertTrue(store.get("CIF-2026-0000001").delivered());
		assertEquals("FAILED", completion(1).path("response").path("status").asText());
		assertEquals("CIF-502", store.get("CIF-2026-0000001").errorCode());
	}
}

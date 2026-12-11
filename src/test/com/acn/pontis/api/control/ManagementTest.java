package com.acn.pontis.api.control;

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

import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.TokenService;
import com.acn.pontis.runtime.transform.TransformAnalyzer;
import com.acn.pontis.runtime.transform.TransformEngine;
import com.acn.pontis.services.pairing.PairingService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ManagementTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String INSTANCE_ID = "a1b2c3d4e5f60718293a4b5c6d7e8f90";

	@TempDir
	Path dir;

	private final Map<String, String> config = new HashMap<>();
	private final AtomicBoolean up = new AtomicBoolean(true);
	private final AtomicReference<X509Certificate> pinned = new AtomicReference<>();
	private LocalSecretStore store;
	private PairingService pairing;
	private Management api;

	static X509Certificate certificate(String name) throws IOException, GeneralSecurityException
	{
		try (InputStream in = ManagementTest.class.getResourceAsStream(name + ".pem"))
		{
			return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
		}
	}

	@BeforeEach
	void start()
	{
		config.put(PontisConfig.SN_AGENT, "karaf.dc1");
		config.put(PontisConfig.NODE_ID, "pontis-dc1-01");
		config.put(PontisConfig.SN_INSTANCE_URL, "https://client.service-now.com");
		config.put(PontisConfig.PLATFORM_INSTANCE_ID, INSTANCE_ID);
		config.put(PontisConfig.AUTH_SYSTEM_USER, "cif-dc1");
		config.put(PontisConfig.SYNC_AUTH_TYPE, "BASIC");

		store = new LocalSecretStore();
		store.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		store.set(PontisConfig.AUTH_SYSTEM_PASSWORD, "Cif-Pw-123".toCharArray(), "test");

		pairing = new PairingService(() -> new PontisConfig(config), store, keys -> { }, (url, body, headers) ->
				new PairingService.Answer(403, ""), Runnable::run, () -> null, Clock.systemUTC());

		AgentConfig.Profile pipeline = new AgentConfig.Profile("p1", "pipeline", "Pipeline", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, null, null, null, null, null, null, null, 41,
				new AgentConfig.ConnectorInstance("c1", "Pipeline", "http", "outbound", null, null, null, 3,
						List.of(new AgentConfig.Parameter("password", "secret", "call", "karaf:pipeline.password")), null), null);
		AgentConfig.Profile vault = new AgentConfig.Profile("p2", "vault", "Vault", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.HIGH, null, null, null, null, null, null, null, 41,
				new AgentConfig.ConnectorInstance("c2", "Vault", "sftp", "outbound", null, null, null, 1,
						List.of(new AgentConfig.Parameter("password", "secret", "call", "karaf:vault.password")), null), null);
		AgentConfig loaded = new AgentConfig("karaf.dc1", "a1", "v42", Instant.now(), Map.of("pipeline", pipeline, "vault", vault),
				Map.of("noc_tt", "connector sftp not deployed on this node (feature pontis-sftp)"));

		Management.Node node = new Management.Node()
		{
			@Override
			public boolean isUp()
			{
				return up.get();
			}

			@Override
			public AgentConfig refresh()
			{
				return loaded;
			}

			@Override
			public AgentConfig configuration()
			{
				return loaded;
			}

			@Override
			public List<TestStep> test(AgentConfig.Profile profile, String healthPath)
			{
				return List.of(new TestStep("dns", TestStep.OK, 2, null, null),
						new TestStep("tls", TestStep.FAILED, 10, "CIF-502", "TLS failure with host: password=Hidden-1 rejected"),
						TestStep.skipped("health", healthPath));
			}

			@Override
			public List<ConnectorDescriptor> catalog()
			{
				return List.of(new HttpConnector("1.0.1", () -> dir, alias -> null, Clock.systemUTC()).descriptor());
			}
		};
		api = new Management(() -> new PontisConfig(config), pairing, store, node, pinned::get,
				new TransformAnalyzer(new TransformEngine(Duration.ofSeconds(2))), "1.0.1");
	}

	private static Map<String, String> cif(String user, String password)
	{
		Map<String, String> headers = new HashMap<>();
		headers.put("X-CIF-Contract", "1.0");
		headers.put("x-cif-instance", INSTANCE_ID);
		headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)));
		return headers;
	}

	private Management.Reply call(String method, String path, Map<String, String> headers, String body, X509Certificate certificate)
	{
		return api.handle(new Management.Request(method, path, headers, body != null ? body.getBytes(StandardCharsets.UTF_8) : null, certificate));
	}

	private static String code(Management.Reply reply) throws IOException
	{
		return MAPPER.readTree(reply.body()).path("error").path("code").asText();
	}

	@Test
	void health() throws IOException
	{
		Management.Reply reply = call("GET", "/cif/v1/health", cif("cif-dc1", "Cif-Pw-123"), null, null);
		assertEquals(200, reply.status());
		assertEquals("1.0", reply.headers().get("X-CIF-Contract"));
		JsonNode body = MAPPER.readTree(reply.body());
		assertEquals("up", body.path("status").asText());
		assertEquals("pontis-dc1-01", body.path("nodeId").asText());
		assertEquals("karaf.dc1", body.path("agent").asText());

		up.set(false);
		Management.Reply down = call("GET", "/cif/v1/health/", cif("cif-dc1", "Cif-Pw-123"), null, null);
		assertEquals(503, down.status());
		assertEquals("down", MAPPER.readTree(down.body()).path("status").asText());
	}

	@Test
	void callsOfPlatformAreChecked() throws IOException
	{
		Management.Reply wrongPassword = call("GET", "/cif/v1/health", cif("cif-dc1", "guess"), null, null);
		assertEquals(401, wrongPassword.status());
		assertEquals("CIF-401", code(wrongPassword));
		assertNotNull(wrongPassword.headers().get("WWW-Authenticate"));
		assertFalse(wrongPassword.body().contains("Cif-Pw-123"));

		assertEquals(401, call("GET", "/cif/v1/health", cif("admin", "Cif-Pw-123"), null, null).status());

		Map<String, String> noAuth = cif("x", "y");
		noAuth.remove("Authorization");
		assertEquals(401, call("GET", "/cif/v1/health", noAuth, null, null).status());

		Map<String, String> clone = cif("cif-dc1", "Cif-Pw-123");
		clone.put("X-CIF-Instance", "f".repeat(32));
		Management.Reply refused = call("GET", "/cif/v1/health", clone, null, null);
		assertEquals(403, refused.status());
		assertEquals("instance", MAPPER.readTree(refused.body()).path("error").path("reason").asText());

		Map<String, String> contract = cif("cif-dc1", "Cif-Pw-123");
		contract.put("X-CIF-Contract", "2.0");
		assertEquals(426, call("GET", "/cif/v1/health", contract, null, null).status());
		contract.remove("X-CIF-Contract");
		assertEquals(426, call("GET", "/cif/v1/health", contract, null, null).status());
	}

	@Test
	void pinnedClientCertificate() throws IOException, GeneralSecurityException
	{
		pinned.set(certificate("instance"));

		assertEquals(403, call("GET", "/cif/v1/health", cif("cif-dc1", "Cif-Pw-123"), null, null).status());
		assertEquals(403, call("GET", "/cif/v1/health", cif("cif-dc1", "Cif-Pw-123"), null, certificate("other")).status());
		assertEquals(200, call("GET", "/cif/v1/health", cif("cif-dc1", "Cif-Pw-123"), null, certificate("instance")).status());
	}

	@Test
	void refreshConfig() throws IOException
	{
		Management.Reply reply = call("POST", "/refresh-config", cif("cif-dc1", "Cif-Pw-123"),
				"{\"profiles\":[\"pipeline\",\"noc_tt\",\"ghost\"],\"reason\":\"activation\",\"requestedBy\":\"admin.user\"}", null);
		assertEquals(200, reply.status());

		JsonNode body = MAPPER.readTree(reply.body());
		assertEquals("v42", body.path("configVersion").asText());
		assertEquals("pipeline", body.path("applied").get(0).asText());
		assertEquals(1, body.path("applied").size());

		Map<String, String> errors = new HashMap<>();
		for (JsonNode error : body.path("errors"))
		{
			errors.put(error.path("profile").asText() + " " + error.path("code").asText(), error.path("message").asText());
		}
		assertEquals("secret missing: karaf:pipeline.password", errors.get("pipeline CIF-424"));
		assertTrue(errors.get("noc_tt CIF-500").contains("not deployed"));
		assertTrue(errors.containsKey("ghost CIF-404"));

		JsonNode all = MAPPER.readTree(call("POST", "/refresh-config", cif("cif-dc1", "Cif-Pw-123"), null, null).body());
		assertEquals(2, all.path("applied").size());
		// secrets missing for pipeline and vault, connector of noc_tt not deployed
		assertEquals(3, all.path("errors").size());
	}

	@Test
	void pairingNeedsNoCredentials() throws IOException
	{
		config.remove(PontisConfig.SN_INSTANCE_URL);
		String pairingCode = pairing.generateCode("https://client.service-now.com", false, "test");
		String request = "{\"pairingId\":\"c0ffee00-1234\",\"code\":\"%s\",\"instanceUrl\":\"https://client.service-now.com\","
				+ "\"instanceId\":\"" + INSTANCE_ID + "\",\"agent\":\"karaf.dc1\",\"contractVersions\":[\"1.0\"]}";

		Management.Reply wrong = call("POST", "/cif/v1/pairing", Map.of("X-CIF-Contract", "1.0"), String.format(request, "AAAA-BBBB-CC"), null);
		assertEquals(403, wrong.status());
		assertEquals("CIF-403", code(wrong));

		Management.Reply reply = call("POST", "/cif/v1/pairing", Map.of(), String.format(request, pairingCode), null);
		assertEquals(202, reply.status());
		assertEquals("pontis-dc1-01", MAPPER.readTree(reply.body()).path("nodeId").asText());
	}

	@Test
	void analyzeASource() throws IOException
	{
		String request = "{\"source\":\"{\\\"h\\\": $attr('hostnme')}\",\"language\":\"jsonata\",\"type\":\"OUT\","
				+ "\"attributes\":[{\"name\":\"hostname\",\"part\":\"request\",\"type\":\"string\",\"mandatory\":true}]}";
		Management.Reply reply = call("POST", "/cif/v1/analyze", cif("cif-dc1", "Cif-Pw-123"), request, null);
		assertEquals(200, reply.status());
		JsonNode body = MAPPER.readTree(reply.body());
		assertEquals("error", body.path("status").asText());
		assertEquals("hostnme", body.path("attributes").get(0).asText());
		assertTrue(body.path("messages").toString().contains("did you mean hostname"));

		assertEquals(401, call("POST", "/cif/v1/analyze", cif("cif-dc1", "guess"), request, null).status());
	}

	@Test
	void badRequests() throws IOException
	{
		assertEquals(404, call("GET", "/cif/v1/unknown", Map.of(), null, null).status());
		assertEquals(400, call("GET", "/cif/v1/pairing", Map.of(), null, null).status());
		Management.Reply notJson = call("POST", "/cif/v1/pairing", Map.of(), "{code", null);
		assertEquals(400, notJson.status());
		assertEquals("CIF-400", code(notJson));
	}

	@Test
	void bearerOfPlatformAndTokenRevocation() throws IOException
	{
		TokenService tokens = new TokenService(() -> Duration.ofMinutes(15), () -> Duration.ofHours(1),
				profile -> "f-" + profile, Clock.systemUTC());
		api.setTokens(tokens);
		String token = tokens.issue("cif-dc1", Set.of("cif")).accessToken();
		String other = tokens.issue("noc-system", Set.of("noc_tt")).accessToken();

		config.put(PontisConfig.SYNC_AUTH_TYPE, "OAUTH2");
		Map<String, String> headers = cif("cif-dc1", "Cif-Pw-123");
		assertEquals(401, call("GET", "/cif/v1/health", headers, null, null).status());
		headers.put("Authorization", "Bearer " + token);
		assertEquals(200, call("GET", "/cif/v1/health", headers, null, null).status());
		headers.put("Authorization", "Bearer " + other);
		assertEquals(403, call("GET", "/cif/v1/health", headers, null, null).status());

		headers.put("Authorization", "Bearer " + token);
		Management.Reply reply = call("POST", "/cif/v1/tokens/revoke", headers, "{\"interfaceId\":\"noc_tt\",\"requestedBy\":\"admin\"}", null);
		assertEquals(200, reply.status(), reply.body());
		assertEquals(2, MAPPER.readTree(reply.body()).path("revoked").asInt());
		assertEquals("CIF-400", code(call("POST", "/cif/v1/tokens/revoke", headers, "{}", null)));
	}

	@Test
	void connectivityTest() throws IOException
	{
		Management.Reply reply = call("POST", "/cif/v1/test/pipeline", cif("cif-dc1", "Cif-Pw-123"), "{\"healthPath\":\"/health\"}", null);
		assertEquals(200, reply.status());
		JsonNode body = MAPPER.readTree(reply.body());
		assertEquals("failed", body.path("status").asText());
		assertEquals("pontis-dc1-01", body.path("nodeId").asText());
		assertEquals("tls", body.path("steps").get(1).path("name").asText());
		assertEquals("CIF-502", body.path("steps").get(1).path("code").asText());
		assertFalse(reply.body().contains("Hidden-1"));
		assertEquals("/health", body.path("steps").get(2).path("message").asText());

		assertEquals(404, call("POST", "/cif/v1/test/unknown", cif("cif-dc1", "Cif-Pw-123"), "{}", null).status());
		assertEquals(400, call("POST", "/cif/v1/test/pipeline", cif("cif-dc1", "Cif-Pw-123"), "{\"healthPath\":\"http://evil/x\"}", null).status());
		assertEquals(401, call("POST", "/cif/v1/test/pipeline", cif("cif-dc1", "guess"), "{}", null).status());
	}

	@Test
	void secretSetFromPlatform() throws IOException
	{
		String body = "{\"interfaceId\":\"pipeline\",\"property\":\"password\",\"alias\":\"pipeline.password\",\"value\":\"Ext-Pw-9\","
				+ "\"requestedBy\":\"admin.user\"}";
		Management.Reply reply = call("POST", "/cif/v1/secrets", cif("cif-dc1", "Cif-Pw-123"), body, null);
		assertEquals(200, reply.status());
		JsonNode answer = MAPPER.readTree(reply.body());
		assertEquals("pipeline.password", answer.path("alias").asText());
		assertEquals(1, answer.path("version").asInt());
		assertFalse(answer.path("setAt").asText().isEmpty());
		assertEquals("Ext-Pw-9", store.resolve("pipeline.password"));
		assertFalse(reply.body().contains("Ext-Pw-9"));
		assertEquals(2, MAPPER.readTree(call("POST", "/cif/v1/secrets", cif("cif-dc1", "Cif-Pw-123"), body, null).body()).path("version").asInt());

		Management.Reply high = call("POST", "/cif/v1/secrets", cif("cif-dc1", "Cif-Pw-123"),
				body.replace("pipeline", "vault"), null);
		assertEquals(403, high.status());
		assertEquals("security_level", MAPPER.readTree(high.body()).path("error").path("reason").asText());
		assertNull(store.entry("vault.password"));

		assertEquals(404, call("POST", "/cif/v1/secrets", cif("cif-dc1", "Cif-Pw-123"), body.replace("\"password\"", "\"user\""), null).status());
		assertEquals(400, call("POST", "/cif/v1/secrets", cif("cif-dc1", "Cif-Pw-123"), body.replace("\"pipeline.password\"", "\"other\""), null).status());
		assertEquals(400, call("POST", "/cif/v1/secrets", cif("cif-dc1", "Cif-Pw-123"), body.replace("\"Ext-Pw-9\"", "\"\""), null).status());
		assertEquals(401, call("POST", "/cif/v1/secrets", cif("cif-dc1", "guess"), body, null).status());
	}

	@Test
	void connectorsAndDeadLetters() throws IOException
	{
		Management.Reply reply = call("GET", "/cif/v1/connectors", cif("cif-dc1", "Cif-Pw-123"), null, null);
		assertEquals(200, reply.status());
		JsonNode body = MAPPER.readTree(reply.body());
		assertEquals("http", body.path("connectors").get(0).path("name").asText());
		JsonNode pipeline = body.path("instances").get(0);
		assertEquals("pipeline", pipeline.path("interfaceId").asText());
		assertEquals(3, pipeline.path("settingsVersion").asInt());
		assertEquals("applied", pipeline.path("applyState").asText());
		JsonNode vault = body.path("instances").get(1);
		assertEquals("error", vault.path("applyState").asText());
		assertTrue(vault.path("error").asText().contains("sftp"));

		// no asynchronous channel in this test: the DLQ answers 503; paths and parameters are checked before
		assertEquals(503, call("GET", "/cif/v1/dlq/pipeline", cif("cif-dc1", "Cif-Pw-123"), null, null).status());
		assertEquals(404, call("GET", "/cif/v1/dlq/pipeline/x/y", cif("cif-dc1", "Cif-Pw-123"), null, null).status());
		assertEquals(400, call("POST", "/cif/v1/dlq/pipeline/delete", cif("cif-dc1", "Cif-Pw-123"), "{\"all\":true}", null).status());
		assertEquals(400, call("POST", "/cif/v1/dlq/pipeline/reprocess", cif("cif-dc1", "Cif-Pw-123"), "{}", null).status());
		assertEquals(401, call("GET", "/cif/v1/dlq/pipeline", cif("cif-dc1", "guess"), null, null).status());

		Management.Request request = new Management.Request("GET", "/cif/v1/dlq/pipeline", Map.of(), null, null, "offset=5&limit=a%20b&x");
		assertEquals("5", request.parameter("offset"));
		assertEquals("a b", request.parameter("limit"));
		assertEquals("", request.parameter("x"));
		assertNull(request.parameter("y"));
	}
}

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

import com.acn.pontis.api.control.Management;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests of the clients, tokens and inbound authentication of the node (D-102).
 */
class AuthTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	@TempDir
	Path dir;

	private final Map<String, String> config = new HashMap<>();
	private final AtomicReference<AgentConfig> loaded = new AtomicReference<>();
	private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-11T09:00:00Z"));
	private LocalSecretStore store;
	private Clients clients;
	private TokenService tokens;
	private AuthProcess api;
	private InboundAuthenticator inbound;

	@BeforeEach
	void start()
	{
		config.put(PontisConfig.AUTH_SYSTEM_USER, "cif-dc1");
		store = new LocalSecretStore();
		store.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		store.set(PontisConfig.AUTH_SYSTEM_PASSWORD, "Cif-Pw-123".toCharArray(), "test");
		store.set("noc_tt.inbound.password", "Noc-Secret-1".toCharArray(), "test");
		store.set("hooks.inbound.password", "hook-key".toCharArray(), "test");
		store.set("legacy.inbound.password", "Legacy-Pw".toCharArray(), "test");
		loaded.set(config(true));

		Clock clock = new Clock()
		{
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
				return now.get();
			}
		};
		clients = new Clients(() -> new PontisConfig(config), loaded::get, store);
		tokens = new TokenService(() -> Duration.ofMinutes(15), () -> Duration.ofHours(24), clients::fingerprint, clock);
		api = new AuthProcess(clients, tokens);
		inbound = new InboundAuthenticator(clients, tokens);
	}

	private static AgentConfig config(boolean nocActive)
	{
		Map<String, AgentConfig.Profile> profiles = new HashMap<>();
		if (nocActive)
		{
			profiles.put("noc_tt", profile("noc_tt", List.of(parameter("inbound.authType", "oauth2"), parameter("inbound.username", "noc-system"),
					secret("inbound.password", "karaf:noc_tt.inbound.password"))));
		}
		profiles.put("hooks", profile("hooks", List.of(parameter("inbound.authType", "hmac"), parameter("inbound.hmac.prefix", "sha256="),
				secret("inbound.password", "karaf:hooks.inbound.password"))));
		profiles.put("legacy", profile("legacy", List.of(parameter("inbound.authType", "basic"), parameter("inbound.username", "legacy-user"),
				secret("inbound.password", "karaf:legacy.inbound.password"))));
		profiles.put("closed", profile("closed", List.of()));
		return new AgentConfig("karaf.dc1", "a1", "v1", Instant.now(), profiles, Map.of());
	}

	private static AgentConfig.Parameter parameter(String name, String value)
	{
		return new AgentConfig.Parameter(name, "string", "call", value);
	}

	private static AgentConfig.Parameter secret(String name, String value)
	{
		return new AgentConfig.Parameter(name, "secret", "call", value);
	}

	private static AgentConfig.Profile profile(String id, List<AgentConfig.Parameter> parameters)
	{
		return new AgentConfig.Profile("p-" + id, id, id, "development", null, "activemq", false, AgentConfig.SecurityLevel.STANDARD, null, null,
				null, null, null, null, null, 1, new AgentConfig.ConnectorInstance("c-" + id, id, "http", "both", null, null, null, 1, parameters, null),
				List.of());
	}

	private Management.Reply post(String path, String form, String basic)
	{
		Map<String, String> headers = new HashMap<>();
		headers.put("Content-Type", "application/x-www-form-urlencoded");
		if (basic != null) headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString(basic.getBytes(StandardCharsets.UTF_8)));
		return api.handle(new Management.Request("POST", path, headers, form.getBytes(StandardCharsets.UTF_8), null));
	}

	private static JsonNode json(Management.Reply reply) throws IOException
	{
		return MAPPER.readTree(reply.body());
	}

	private static Map<String, String> bearer(String token)
	{
		return Map.of("Authorization", "Bearer " + token);
	}

	@Test
	void clientCredentialsAndUse() throws IOException
	{
		Management.Reply reply = post("/auth/token", "grant_type=client_credentials", "noc-system:Noc-Secret-1");
		assertEquals(200, reply.status(), reply.body());
		assertEquals("no-store", reply.headers().get("Cache-Control"));
		JsonNode body = json(reply);
		assertEquals("Bearer", body.path("token_type").asText());
		assertEquals(900, body.path("expires_in").asInt());
		assertEquals("noc_tt", body.path("scope").asText());
		String access = body.path("access_token").asText();
		assertTrue(access.length() >= 43);

		assertEquals("noc-system", inbound.authenticate("noc_tt", bearer(access), null));
		PlatformException other = assertThrows(PlatformException.class, () -> inbound.authenticate("legacy", bearer(access), null));
		assertEquals(PlatformException.Code.CIF_401, other.getCode());
		assertEquals(PlatformException.Code.CIF_403, assertThrows(PlatformException.class, () -> tokens.validate(access, "hooks")).getCode());

		// expiry
		now.set(now.get().plus(Duration.ofMinutes(16)));
		assertEquals(PlatformException.Code.CIF_401, assertThrows(PlatformException.class, () -> inbound.authenticate("noc_tt", bearer(access), null)).getCode());
	}

	@Test
	void refusedClients() throws IOException
	{
		Management.Reply reply = post("/auth/token", "grant_type=client_credentials", "noc-system:wrong");
		assertEquals(401, reply.status());
		assertEquals("invalid_client", json(reply).path("error").asText());
		assertEquals(401, post("/auth/token", "grant_type=client_credentials", "legacy-user:Legacy-Pw").status());
		assertEquals("unsupported_grant_type", json(post("/auth/token", "grant_type=password", "noc-system:Noc-Secret-1")).path("error").asText());
		assertEquals("invalid_scope", json(post("/auth/token", "grant_type=client_credentials&scope=legacy", "noc-system:Noc-Secret-1"))
				.path("error").asText());
		assertEquals(400, api.handle(new Management.Request("POST", "/auth/token", Map.of("Content-Type", "application/json"),
				"{}".getBytes(StandardCharsets.UTF_8), null)).status());
		// client_secret_post
		assertEquals(200, post("/auth/token", "grant_type=client_credentials&client_id=noc-system&client_secret=Noc-Secret-1", null).status());
		// CIF itself
		assertEquals("cif", json(post("/auth/token", "grant_type=client_credentials", "cif-dc1:Cif-Pw-123")).path("scope").asText());
	}

	@Test
	void refreshTokenIsUsedOnce() throws IOException
	{
		JsonNode first = json(post("/auth/token", "grant_type=client_credentials", "noc-system:Noc-Secret-1"));
		String refresh = first.path("refresh_token").asText();

		JsonNode second = json(post("/auth/token", "grant_type=refresh_token&refresh_token=" + refresh, "noc-system:Noc-Secret-1"));
		String access = second.path("access_token").asText();
		assertNotEquals(refresh, second.path("refresh_token").asText());
		assertEquals("noc-system", inbound.authenticate("noc_tt", bearer(access), null));

		// second use of the same refresh token: the chain is revoked
		Management.Reply reused = post("/auth/token", "grant_type=refresh_token&refresh_token=" + refresh, "noc-system:Noc-Secret-1");
		assertEquals(400, reused.status());
		assertEquals("invalid_grant", json(reused).path("error").asText());
		assertThrows(PlatformException.class, () -> inbound.authenticate("noc_tt", bearer(access), null));
		assertThrows(PlatformException.class, () -> inbound.authenticate("noc_tt", bearer(first.path("access_token").asText()), null));
	}

	@Test
	void revocation() throws IOException
	{
		String a = json(post("/auth/token", "grant_type=client_credentials", "noc-system:Noc-Secret-1")).path("access_token").asText();
		String b = json(post("/auth/token", "grant_type=client_credentials", "noc-system:Noc-Secret-1")).path("access_token").asText();

		// RFC 7009: by the client, always 200
		assertEquals(200, post("/auth/revoke", "token=" + a, "noc-system:Noc-Secret-1").status());
		assertEquals(200, post("/auth/revoke", "token=unknown", "noc-system:Noc-Secret-1").status());
		assertThrows(PlatformException.class, () -> tokens.validate(a, "noc_tt"));
		assertEquals("noc-system", tokens.validate(b, "noc_tt").clientId());

		// manual, per profile (CIF console, acn:token-revoke): access and refresh token of b
		assertEquals(2, tokens.revoke("noc_tt", null, "test"));
		assertThrows(PlatformException.class, () -> tokens.validate(b, "noc_tt"));
	}

	@Test
	void changedCredentialsOrInactiveProfileRevoke() throws IOException
	{
		String a = json(post("/auth/token", "grant_type=client_credentials", "noc-system:Noc-Secret-1")).path("access_token").asText();
		store.set("noc_tt.inbound.password", "Noc-Secret-2".toCharArray(), "test");
		assertThrows(PlatformException.class, () -> tokens.validate(a, "noc_tt"));
		assertEquals(401, post("/auth/token", "grant_type=client_credentials", "noc-system:Noc-Secret-1").status());

		String b = json(post("/auth/token", "grant_type=client_credentials", "noc-system:Noc-Secret-2")).path("access_token").asText();
		assertEquals("noc-system", tokens.validate(b, "noc_tt").clientId());
		loaded.set(config(false));
		assertThrows(PlatformException.class, () -> tokens.validate(b, "noc_tt"));
	}

	@Test
	void basicAndHmac() throws Exception
	{
		String basic = "Basic " + Base64.getEncoder().encodeToString("legacy-user:Legacy-Pw".getBytes(StandardCharsets.UTF_8));
		assertEquals("legacy-user", inbound.authenticate("legacy", Map.of("authorization", basic), null));
		String wrong = "Basic " + Base64.getEncoder().encodeToString("legacy-user:nope".getBytes(StandardCharsets.UTF_8));
		assertEquals(PlatformException.Code.CIF_401, assertThrows(PlatformException.class, () -> inbound.authenticate("legacy", Map.of("Authorization", wrong), null)).getCode());

		byte[] body = "{\"event\":\"created\"}".getBytes(StandardCharsets.UTF_8);
		Mac mac = Mac.getInstance("HmacSHA256");
		mac.init(new SecretKeySpec("hook-key".getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
		String signature = "sha256=" + HexFormat.of().formatHex(mac.doFinal(body));
		assertEquals("hmac", inbound.authenticate("hooks", Map.of("x-signature", signature), body));
		byte[] changed = "{\"event\":\"deleted\"}".getBytes(StandardCharsets.UTF_8);
		assertThrows(PlatformException.class, () -> inbound.authenticate("hooks", Map.of("X-Signature", signature), changed));
		assertThrows(PlatformException.class, () -> inbound.authenticate("hooks", Map.of(), body));

		assertEquals(PlatformException.Code.CIF_403, assertThrows(PlatformException.class, () -> inbound.authenticate("closed", Map.of(), body)).getCode());
		assertEquals(PlatformException.Code.CIF_404, assertThrows(PlatformException.class, () -> inbound.authenticate("unknown", Map.of(), body)).getCode());
	}

	@Test
	void hubTokenAuthenticatesTheEventsOfTheProfile()
	{
		InboundAuthenticator hub = new InboundAuthenticator(clients, tokens, (interfaceId, token) -> "closed".equals(interfaceId) && "t0k3n".equals(token));
		// the hub token is accepted even on a profile without inbound authentication type
		assertEquals("hub", hub.authenticate("closed", Map.of(), null, "t0k3n"));
		assertEquals(PlatformException.Code.CIF_401, assertThrows(PlatformException.class, () -> hub.authenticate("closed", Map.of(), null, "wrong")).getCode());
		assertEquals(PlatformException.Code.CIF_401, assertThrows(PlatformException.class, () -> hub.authenticate("legacy", Map.of(), null, "t0k3n")).getCode());
		assertEquals(PlatformException.Code.CIF_404, assertThrows(PlatformException.class, () -> hub.authenticate("unknown", Map.of(), null, "t0k3n")).getCode());
		// without the parameter the authentication of the profile applies
		assertEquals(PlatformException.Code.CIF_403, assertThrows(PlatformException.class, () -> hub.authenticate("closed", Map.of(), null, null)).getCode());
		assertEquals(PlatformException.Code.CIF_401, assertThrows(PlatformException.class, () -> inbound.authenticate("closed", Map.of(), null, "t0k3n")).getCode());
	}

	@Test
	void tokensNeverPrinted()
	{
		TokenService.Tokens issued = tokens.issue("noc-system", Set.of("noc_tt"));
		assertFalse(issued.toString().contains(issued.accessToken()));
		assertFalse(issued.toString().contains(issued.refreshToken()));
	}
}

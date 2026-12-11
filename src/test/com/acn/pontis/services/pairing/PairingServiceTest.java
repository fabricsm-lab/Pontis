package com.acn.pontis.services.pairing;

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
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.services.platform.TestServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class PairingServiceTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String INSTANCE = "https://client.service-now.com";
	private static final String INSTANCE_ID = "a1b2c3d4e5f60718293a4b5c6d7e8f90";

	@TempDir
	Path dir;

	private final Map<String, String> config = new HashMap<>();
	private final AtomicReference<String> confirmBody = new AtomicReference<>();
	private final AtomicReference<URI> confirmUrl = new AtomicReference<>();
	private final AtomicReference<Map<String, String>> confirmHeaders = new AtomicReference<>();
	private final AtomicReference<PairingService.Answer> confirmAnswer = new AtomicReference<>();
	private final MutableClock clock = new MutableClock();
	private LocalSecretStore store;
	private PairingService pairing;

	/** Clock moved by the tests. */
	private static final class MutableClock extends Clock
	{
		private Instant now = Instant.parse("2026-12-10T09:00:00Z");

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
		config.put(PontisConfig.SN_AGENT, "karaf.dc1");
		config.put(PontisConfig.NODE_ID, "pontis-dc1-01");
		config.put(PontisConfig.KEYSTORE_DIR, dir.resolve("keystores").toString());

		store = new LocalSecretStore();
		store.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());

		confirmAnswer.set(new PairingService.Answer(200, "{\"instanceId\":\"" + INSTANCE_ID + "\",\"instanceUrl\":\"" + INSTANCE + "\","
				+ "\"agent\":\"karaf.dc1\",\"integrationUser\":{\"type\":\"basic\",\"username\":\"pontis.karaf.dc1\",\"password\":\"Instance-Pw-77\"},"
				+ "\"instanceClientCertificate\":\"-----BEGIN CERTIFICATE-----\\nMIIB\\n-----END CERTIFICATE-----\\n\"}"));

		PairingService.Transport transport = (url, body, headers) ->
		{
			confirmUrl.set(url);
			confirmBody.set(body);
			confirmHeaders.set(headers);
			return confirmAnswer.get();
		};

		// the executor runs the confirmation at once, so the tests see its result
		pairing = new PairingService(() -> new PontisConfig(config), store, keys -> keys.forEach((key, value) ->
		{
			if (value == null) config.remove(key);
			else config.put(key, value);
		}), transport, Runnable::run, () -> "-----BEGIN CERTIFICATE-----server", clock);
	}

	private static ObjectNode request(String code)
	{
		ObjectNode request = MAPPER.createObjectNode();
		request.put("pairingId", "c0ffee00-1234");
		request.put("code", code);
		request.put("instanceUrl", INSTANCE + "/");
		request.put("instanceId", INSTANCE_ID);
		request.put("agent", "karaf.dc1");
		request.putArray("contractVersions").add("1.0");
		return request;
	}

	@Test
	void pairing() throws IOException
	{
		String code = pairing.generateCode("https://Client.Service-Now.com", false, "karaf");
		assertTrue(code.matches("[0-9A-Z]{4}-[0-9A-Z]{4}-[0-9A-Z]{2}"), code);
		assertEquals("code", pairing.state().state());

		ObjectNode answer = pairing.start(request(code.toLowerCase()));
		assertEquals("pontis-dc1-01", answer.path("nodeId").asText());
		assertEquals(32, answer.path("nonce").asText().length());
		assertEquals("1.0", answer.path("contractVersions").get(0).asText());

		// confirmation towards the instance the code was bound to
		assertEquals(URI.create(INSTANCE + "/api/acn_cif/v1/pairing/confirm"), confirmUrl.get());
		assertEquals("1.0", confirmHeaders.get().get("X-CIF-Contract"));
		JsonNode body = MAPPER.readTree(confirmBody.get());
		String expected = PairingService.proof(code.replace("-", "").toCharArray(), "c0ffee00-1234", answer.path("nonce").asText(), "pontis-dc1-01");
		assertEquals(expected, body.path("proof").asText());
		assertFalse(confirmBody.get().contains(code.replace("-", "")), "the code itself never leaves the node");
		assertEquals("cif-dc1", body.path("endpointAuth").path("username").asText());

		// credentials in the local store, identity in the configuration
		assertEquals("paired", pairing.state().state());
		assertEquals("Instance-Pw-77", store.resolve(PontisConfig.SN_PASSWORD));
		assertEquals(body.path("endpointAuth").path("password").asText(), store.resolve(PontisConfig.AUTH_SYSTEM_PASSWORD));
		assertEquals(INSTANCE, config.get(PontisConfig.SN_INSTANCE_URL));
		assertEquals(INSTANCE_ID, config.get(PontisConfig.PLATFORM_INSTANCE_ID));
		assertEquals("BASIC", config.get(PontisConfig.SN_AUTH_TYPE));
		assertEquals("pontis.karaf.dc1", config.get(PontisConfig.SN_USERNAME));
		assertFalse(config.containsValue("Instance-Pw-77"));
		assertTrue(Files.readString(dir.resolve("keystores").resolve(PairingService.INSTANCE_CERTIFICATE)).contains("BEGIN CERTIFICATE"));
		assertTrue(new PontisConfig(config).validate().isEmpty(), new PontisConfig(config).validate().toString());

		// single use; a paired node needs --force
		assertEquals(PlatformException.Code.CIF_403, assertThrows(PlatformException.class, () -> pairing.start(request(code))).getCode());
		assertThrows(IllegalStateException.class, () -> pairing.generateCode(INSTANCE, false, "karaf"));
		assertNotNull(pairing.generateCode(INSTANCE, true, "karaf"));

		// identity of the calls of CIF
		pairing.checkInstance(INSTANCE_ID);
		PlatformException clone = assertThrows(PlatformException.class, () -> pairing.checkInstance("ffffffffffffffffffffffffffffffff"));
		assertEquals("instance", clone.getReason());
	}

	@Test
	void fiveWrongCodesBlock()
	{
		String code = pairing.generateCode(INSTANCE, false, "karaf");
		for (int i = 0; i < PairingService.MAX_FAILURES; i++)
		{
			assertThrows(PlatformException.class, () -> pairing.start(request("AAAA-BBBB-CC")));
		}
		assertEquals("blocked", pairing.state().state());
		assertThrows(PlatformException.class, () -> pairing.start(request(code)), "even the right code, until a new one");

		String fresh = pairing.generateCode(INSTANCE, false, "karaf");
		pairing.start(request(fresh));
		assertEquals("paired", pairing.state().state());
	}

	@Test
	void codeBoundToTheInstanceAndTheAgent()
	{
		String code = pairing.generateCode(INSTANCE, false, "karaf");

		ObjectNode other = request(code);
		other.put("instanceUrl", "https://clone.service-now.com");
		assertThrows(PlatformException.class, () -> pairing.start(other));

		ObjectNode agent = request(code);
		agent.put("agent", "karaf.dc2");
		assertEquals("agent", assertThrows(PlatformException.class, () -> pairing.start(agent)).getReason());

		ObjectNode contract = request(code);
		contract.putArray("contractVersions").add("2.0");
		assertEquals(426, assertThrows(PlatformException.class, () -> pairing.start(contract)).getHttpStatus());

		clock.now = clock.now.plus(Duration.ofMinutes(PairingService.CODE_MINUTES + 1));
		assertThrows(PlatformException.class, () -> pairing.start(request(code)));
		assertEquals("unpaired", pairing.state().state());
	}

	@Test
	void refusedConfirmation()
	{
		confirmAnswer.set(new PairingService.Answer(403, ""));
		pairing.start(request(pairing.generateCode(INSTANCE, false, "karaf")));

		assertEquals("failed", pairing.state().state());
		assertTrue(pairing.state().detail().startsWith("CIF-403"));
		assertFalse(config.containsKey(PontisConfig.SN_INSTANCE_URL));
		assertFalse(store.contains(PontisConfig.SN_PASSWORD));
	}

	@Test
	void confirmationForAnotherInstance()
	{
		confirmAnswer.set(new PairingService.Answer(200, "{\"instanceId\":\"" + "0".repeat(32) + "\",\"instanceUrl\":\"" + INSTANCE
				+ "\",\"agent\":\"karaf.dc1\",\"integrationUser\":{\"type\":\"basic\",\"username\":\"u\",\"password\":\"p\"}}"));
		pairing.start(request(pairing.generateCode(INSTANCE, false, "karaf")));

		assertEquals("failed", pairing.state().state());
		assertFalse(store.contains(PontisConfig.SN_PASSWORD));
	}

	@Test
	void revoke()
	{
		pairing.start(request(pairing.generateCode(INSTANCE, false, "karaf")));
		pairing.revoke("karaf");

		assertEquals("unpaired", pairing.state().state());
		assertFalse(config.containsKey(PontisConfig.SN_INSTANCE_URL));
		assertFalse(store.contains(PontisConfig.SN_PASSWORD));
		assertFalse(store.contains(PontisConfig.AUTH_SYSTEM_PASSWORD));
		assertThrows(PlatformException.class, () -> pairing.checkInstance(INSTANCE_ID));

		// paired again by hand in etc/com.acn.pontis.cfg: the configuration decides
		config.put(PontisConfig.SN_INSTANCE_URL, INSTANCE);
		assertEquals("paired", pairing.state().state());
	}

	@Test
	void instanceUrls()
	{
		assertEquals(INSTANCE, PairingService.normalize("https://CLIENT.service-now.com/"));
		assertEquals("https://snow.client.local:8443", PairingService.normalize("https://snow.client.local:8443"));
		assertNull(PairingService.normalize("http://client.service-now.com"));
		assertNull(PairingService.normalize("https://client.service-now.com/navpage.do"));
		assertNull(PairingService.normalize("https://user@client.service-now.com"));
		assertThrows(IllegalArgumentException.class, () -> pairing.generateCode("client.service-now.com", false, "karaf"));
	}

	@Test
	void smeasyTransportSendsNoAuthorization() throws IOException
	{
		try (TestServer server = new TestServer())
		{
			server.on("/api/acn_cif/v1/pairing/confirm", request -> TestServer.Reply.json(200, "{\"instanceId\":\"x\"}"));

			PairingService.Answer answer = PairingService.smeasyTransport(Duration.ofSeconds(5)).post(
					URI.create(server.url() + "/api/acn_cif/v1/pairing/confirm"), "{\"proof\":\"p\"}", Map.of("X-CIF-Contract", "1.0"));

			assertEquals(200, answer.status());
			TestServer.Request request = server.requests("/api/acn_cif/v1/pairing/confirm").get(0);
			assertNull(request.header("Authorization"));
			assertEquals("1.0", request.header("X-CIF-Contract"));
			assertEquals("{\"proof\":\"p\"}", request.bodyText());
		}
	}
}

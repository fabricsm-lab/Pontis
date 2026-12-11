package com.acn.pontis.services.heartbeat;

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
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.ConfigLoader;
import com.acn.pontis.runtime.config.ConfigService;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.services.platform.PlatformClient;
import com.acn.pontis.services.platform.ServiceNowService;
import com.acn.pontis.services.platform.TestPlatform;
import com.acn.pontis.services.platform.TestServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.smeasy.core.api.config.AuthConfig;
import org.smeasy.core.api.config.ConnectorConfig;
import org.smeasy.snow.ServiceNowConnector;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatServiceTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String HEARTBEAT = "/api/acn_cif/v1/heartbeat";
	private static final String CATALOG = "/api/acn_cif/v1/catalog";

	@TempDir
	Path dir;

	private TestServer server;
	private ServiceNowService service;
	private LocalSecretStore store;
	private ConfigService config;
	private HeartbeatService heartbeat;
	private final AtomicReference<String> platformVersion = new AtomicReference<>("2026-12-10T08:30:00Z#42");

	@BeforeEach
	void start() throws IOException
	{
		server = new TestServer();
		TestPlatform.tables(server, "paired");
		server.on(HEARTBEAT, request -> TestServer.Reply.json(200, "{\"configVersion\":\"" + platformVersion.get()
				+ "\",\"agentStatus\":\"up\",\"serverTime\":\"2026-12-10T09:00:01Z\"}"));
		server.on(CATALOG, request -> TestServer.Reply.json(200, "{\"connectors\":1,\"properties\":0}"));

		service = new ServiceNowService(ServiceNowConnector.create(ConnectorConfig.builder().name("test").type(ServiceNowConnector.TYPE)
				.url(server.url()).auth(AuthConfig.basic("u", "p")).build()), null);
		store = new LocalSecretStore();
		store.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());

		config = new ConfigService(new ConfigLoader(service, "karaf.dc1", "http"::equals), "karaf.dc1");
		ConnectorDescriptor http = new ConnectorDescriptor("http", "HTTP", "1.0.1", ConnectorDescriptor.Directions.BOTH, "pontis", null, null);
		heartbeat = new HeartbeatService(new PlatformClient(service, "karaf.dc1", "pontis-dc1-01"), config, store, () -> List.of(http),
				Map.of("pontis", "1.0.1", "java", "17"), "pontis-dc1.client.local", 60000);
	}

	@AfterEach
	void stop()
	{
		heartbeat.close();
		service.close();
		server.close();
	}

	private JsonNode sent(int index) throws IOException
	{
		return MAPPER.readTree(server.requests(HEARTBEAT).get(index).body());
	}

	private static JsonNode profile(JsonNode body, String interfaceId)
	{
		for (JsonNode profile : body.path("profiles"))
		{
			if (profile.path("profile").asText().equals(interfaceId)) return profile;
		}
		return null;
	}

	@Test
	void firstHeartbeatLoadsTheConfiguration() throws IOException
	{
		heartbeat.beat();

		assertEquals(1, server.requests(CATALOG).size());
		assertEquals(2, server.requests(HEARTBEAT).size(), "heartbeat, load, heartbeat with the new state");
		assertTrue(sent(0).path("configVersion").isNull());
		assertEquals("2026-12-10T08:30:00Z#42", config.current().version());

		JsonNode body = sent(1);
		assertEquals("2026-12-10T08:30:00Z#42", body.path("configVersion").asText());
		assertEquals("degraded", body.path("status").asText(), "two profiles in error");
		assertEquals("karaf.dc1", body.path("agent").asText());
		assertEquals("pontis-dc1-01", body.path("nodeId").asText());
		assertEquals("1.0", body.path("contractVersions").get(0).asText());
		assertEquals(60, body.path("heartbeatInterval").asInt());

		JsonNode pipeline = profile(body, "pipeline");
		assertEquals("secret_missing", pipeline.path("state").asText());
		assertEquals("karaf:pipeline.outbound.password", pipeline.path("missingSecrets").get(0).asText());
		assertEquals("41", pipeline.path("configVersion").asText());
		assertEquals(3, pipeline.path("settingsVersion").asInt());
		assertEquals("error", profile(body, "noc_tt").path("state").asText());
		assertTrue(profile(body, "noc_tt").path("settingsError").asText().contains("not deployed"));
	}

	@Test
	void sameVersionNoReload() throws IOException
	{
		heartbeat.beat();
		store.set("pipeline.outbound.password", "Very-Secret-1".toCharArray(), "karaf");
		heartbeat.beat();

		assertEquals(3, server.requests(HEARTBEAT).size());
		assertEquals(1, server.requests("/api/now/table/acn_cif_profile").size());
		assertEquals(1, server.requests(CATALOG).size(), "catalog published only when it changes");

		JsonNode pipeline = profile(sent(2), "pipeline");
		assertEquals("active", pipeline.path("state").asText());
		assertEquals(0, pipeline.path("missingSecrets").size());
		assertEquals("pipeline.outbound.password", pipeline.path("secrets").get(0).path("alias").asText());
		assertEquals(1, pipeline.path("secrets").get(0).path("version").asInt());
		for (TestServer.Request request : server.requests(HEARTBEAT))
		{
			assertFalse(request.bodyText().contains("Very-Secret-1"));
		}

		platformVersion.set("2026-12-10T09:10:00Z#43");
		heartbeat.beat();
		assertEquals(2, server.requests("/api/now/table/acn_cif_profile").size());
		assertEquals("2026-12-10T09:10:00Z#43", config.current().version());
	}

	@Test
	void failedLoadIsReported() throws IOException
	{
		server.on("/api/now/table/acn_cif_agent", request -> TestServer.Reply.json(200, "{\"result\":[]}"));
		heartbeat.beat();

		JsonNode body = sent(1);
		assertEquals("degraded", body.path("status").asText());
		assertTrue(body.path("lastError").asText().startsWith("CIF-404"));
		assertTrue(body.path("configVersion").isNull());
	}

	@Test
	void catalogRetriedAfterAFailure()
	{
		server.onSequence(CATALOG, TestServer.Reply.status(503), TestServer.Reply.json(200, "{\"connectors\":1,\"properties\":0}"));

		assertThrows(PlatformException.class, () -> heartbeat.beat());
		assertEquals(0, server.requests(HEARTBEAT).size());

		heartbeat.beat();
		assertEquals(2, server.requests(CATALOG).size());
	}

	@Test
	void refreshOnRequest()
	{
		heartbeat.beat();
		heartbeat.refresh();

		assertEquals(2, server.requests("/api/now/table/acn_cif_profile").size());
		assertEquals(4, server.requests(HEARTBEAT).size());
	}
}

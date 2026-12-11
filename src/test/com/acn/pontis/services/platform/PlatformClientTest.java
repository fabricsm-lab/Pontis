package com.acn.pontis.services.platform;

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
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class PlatformClientTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	@TempDir
	Path dir;

	private TestServer server;
	private ServiceNowService service;
	private PlatformClient client;

	@BeforeEach
	void start() throws IOException
	{
		server = new TestServer();

		LocalSecretStore store = new LocalSecretStore();
		store.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		store.set(PontisConfig.SN_PASSWORD, "pw-of-pontis".toCharArray(), "test");

		Map<String, String> map = new HashMap<>();
		map.put(PontisConfig.SN_INSTANCE_URL, server.url().toString());
		map.put(PontisConfig.SN_AUTH_TYPE, "BASIC");
		map.put(PontisConfig.SN_USERNAME, "pontis.karaf.dc1");
		map.put(PontisConfig.SN_AGENT, "karaf.dc1");
		map.put(PontisConfig.PLATFORM_SCOPE, "x_1234_acn_cif");

		service = ServiceNowService.connect(new PontisConfig(map), new SecretResolver(store));
		client = new PlatformClient(service, "karaf.dc1", "pontis-dc1-01");
	}

	@AfterEach
	void stop()
	{
		service.close();
		server.close();
	}

	@Test
	void heartbeatCarriesTheContractHeaders() throws IOException
	{
		server.on("/api/x_1234_acn_cif/v1/heartbeat", request -> TestServer.Reply.json(200,
				"{\"configVersion\":\"2026-12-10T08:30:00Z#42\",\"agentStatus\":\"up\",\"serverTime\":\"2026-12-10T09:00:01Z\"}"));

		PlatformClient.HeartbeatAnswer answer = client.heartbeat(MAPPER.createObjectNode().put("status", "up"));
		assertEquals("2026-12-10T08:30:00Z#42", answer.configVersion());
		assertEquals("up", answer.agentStatus());

		TestServer.Request request = server.requests("/api/x_1234_acn_cif/v1/heartbeat").get(0);
		assertEquals("POST", request.method());
		assertEquals("1.0", request.header("X-CIF-Contract"));
		assertEquals("karaf.dc1", request.header("X-Pontis-Agent"));
		assertEquals("pontis-dc1-01", request.header("X-Pontis-Node"));
		assertNotNull(request.header("X-Correlation-ID"));
		assertEquals("Basic " + Base64.getEncoder().encodeToString("pontis.karaf.dc1:pw-of-pontis".getBytes(StandardCharsets.UTF_8)),
				request.header("Authorization"));

		JsonNode body = MAPPER.readTree(request.body());
		assertEquals("karaf.dc1", body.path("agent").asText());
		assertEquals("pontis-dc1-01", body.path("nodeId").asText());
	}

	@Test
	void refusedCalls()
	{
		String path = "/api/x_1234_acn_cif/v1/heartbeat";
		server.onSequence(path,
				TestServer.Reply.json(426, "{\"error\":{\"code\":\"CIF-400\",\"reason\":\"contract\",\"message\":\"contract 1.0 not supported\",\"retryable\":false}}"),
				TestServer.Reply.json(409, "{\"error\":{\"code\":\"CIF-409\",\"reason\":\"agent\",\"message\":\"agent karaf.dc1 not paired\",\"retryable\":false}}"),
				TestServer.Reply.status(503),
				new TestServer.Reply(500, Map.of("Content-Type", "text/html"), "<html>password=hunter2</html>".getBytes(StandardCharsets.UTF_8), 0));

		PlatformException contract = assertThrows(PlatformException.class, () -> client.heartbeat(MAPPER.createObjectNode()));
		assertEquals(PlatformException.Code.CIF_400, contract.getCode());
		assertEquals(426, contract.getHttpStatus());

		PlatformException conflict = assertThrows(PlatformException.class, () -> client.heartbeat(MAPPER.createObjectNode()));
		assertEquals(PlatformException.Code.CIF_409, conflict.getCode());
		assertEquals("agent", conflict.getReason());

		assertEquals(PlatformException.Code.CIF_503, assertThrows(PlatformException.class, () -> client.heartbeat(MAPPER.createObjectNode())).getCode());

		PlatformException server500 = assertThrows(PlatformException.class, () -> client.heartbeat(MAPPER.createObjectNode()));
		assertEquals(PlatformException.Code.CIF_502, server500.getCode());
		assertFalse(server500.getMessage().contains("hunter2"));
	}

	@Test
	void instanceNotReachable()
	{
		server.close();

		PlatformException e = assertThrows(PlatformException.class, () -> client.heartbeat(MAPPER.createObjectNode()));
		assertTrue(e.getCode() == PlatformException.Code.CIF_503 || e.getCode() == PlatformException.Code.CIF_504, e.getCode().code());
		assertTrue(e.getCode().retryable());
	}

	@Test
	void catalog() throws IOException
	{
		server.on("/api/x_1234_acn_cif/v1/catalog", request -> TestServer.Reply.json(200, "{\"connectors\":1,\"properties\":3}"));

		ConnectorDescriptor sftp = new ConnectorDescriptor("sftp", "SFTP files", "1.0.0", ConnectorDescriptor.Directions.BOTH,
				"pontis-sftp", null, List.of(
				PropertyDescriptor.builder().name("host").label("Host").mandatory().environmentSpecific().order(10).build(),
				PropertyDescriptor.builder().name("password").label("Password").type(PropertyDescriptor.Type.SECRET).order(30).build(),
				PropertyDescriptor.builder().name("mode").label("Mode").type(PropertyDescriptor.Type.CHOICE).choices("binary", "ascii")
						.defaultValue("binary").order(40).build()));

		assertEquals(new PlatformClient.CatalogAnswer(1, 3), client.catalog(List.of(sftp)));

		JsonNode body = MAPPER.readTree(server.requests("/api/x_1234_acn_cif/v1/catalog").get(0).body());
		JsonNode connector = body.path("connectors").get(0);
		assertEquals("both", connector.path("directions").asText());
		assertEquals("pontis-sftp", connector.path("feature").asText());

		JsonNode host = connector.path("properties").get(0);
		assertEquals("instance", host.path("level").asText());
		assertEquals("call", host.path("scope").asText());
		assertEquals("string", host.path("type").asText());
		assertTrue(host.path("mandatory").asBoolean());
		assertTrue(host.path("environmentSpecific").asBoolean());
		assertEquals("secret", connector.path("properties").get(1).path("type").asText());
		assertFalse(connector.path("properties").get(1).has("defaultValue"));
		assertEquals("binary,ascii", connector.path("properties").get(2).path("choices").asText());
	}

	@Test
	void tableApiReadsAllPages()
	{
		String path = "/api/now/table/x_1234_acn_cif_profile";
		server.on(path, request ->
		{
			int offset = request.rawQuery().contains("sysparm_offset=0") ? 0 : ServiceNowService.PAGE_SIZE;
			int count = offset == 0 ? ServiceNowService.PAGE_SIZE : 2;
			StringBuilder json = new StringBuilder("{\"result\":[");
			for (int i = 0; i < count; i++)
			{
				if (i > 0) json.append(',');
				json.append("{\"sys_id\":\"").append(offset + i).append("\",\"interface_id\":\"p").append(offset + i)
						.append("\",\"agent\":\"a1\",\"paused\":null}");
			}
			return TestServer.Reply.json(200, json.append("]}").toString());
		});

		List<Map<String, String>> records = service.query(service.table("profile"), "agent=a1^status=active",
				"sys_id", "interface_id", "paused");

		assertEquals(ServiceNowService.PAGE_SIZE + 2, records.size());
		assertEquals("p501", records.get(501).get("interface_id"));
		assertEquals("", records.get(0).get("paused"));

		String query = server.requests(path).get(0).rawQuery();
		assertTrue(query.contains("sysparm_exclude_reference_link=true"), query);
		assertTrue(query.contains("sysparm_fields=sys_id%2Cinterface_id%2Cpaused") || query.contains("sysparm_fields=sys_id,interface_id,paused"), query);
		assertEquals(2, server.requests(path).size());
		assertThrows(IllegalArgumentException.class, () -> service.query("profile;drop", null, "sys_id"));
	}

	@Test
	void missingCredential()
	{
		Map<String, String> map = new HashMap<>();
		map.put(PontisConfig.SN_INSTANCE_URL, server.url().toString());
		map.put(PontisConfig.SN_AGENT, "karaf.dc1");
		map.put(PontisConfig.SN_OAUTH_CLIENT_ID, "pontis");

		LocalSecretStore empty = new LocalSecretStore();
		empty.configure(dir.resolve("empty.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());

		PlatformException e = assertThrows(PlatformException.class, () -> ServiceNowService.connect(new PontisConfig(map), new SecretResolver(empty)));
		assertEquals(PlatformException.Code.CIF_424, e.getCode());
		assertTrue(e.getMessage().contains("sn.oauth.clientSecret"));
	}
}

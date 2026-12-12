package com.acn.pontis.connector.odata;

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

import com.acn.pontis.api.connector.ConnectorCall;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.TestStep;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class ODataConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector http;
	private ODataConnector connector;
	private final List<String> requests = new CopyOnWriteArrayList<>();
	private volatile String csrf = "tok-1";
	private volatile int fetches;

	@BeforeEach
	void start() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/sap/opu/odata4/srv", this::handle);
		server.start();
		http = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
		connector = new ODataConnector(http, "1.0.1");
	}

	@AfterEach
	void stop()
	{
		http.close();
		server.stop(0);
	}

	private void handle(HttpExchange exchange) throws IOException
	{
		String method = exchange.getRequestMethod();
		String path = exchange.getRequestURI().getRawPath().substring("/sap/opu/odata4/srv".length());
		String query = exchange.getRequestURI().getRawQuery();
		String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
		String token = exchange.getRequestHeaders().getFirst("X-CSRF-Token");
		requests.add(method + " " + URLDecoder.decode(path, StandardCharsets.UTF_8) + (query != null ? "?" + URLDecoder.decode(query, StandardCharsets.UTF_8) : "")
				+ " if-match=" + exchange.getRequestHeaders().getFirst("If-Match") + " body=" + body);
		int status = 200;
		String answer = "{}";
		if ("Fetch".equals(token))
		{
			fetches++;
			exchange.getResponseHeaders().add("X-CSRF-Token", csrf);
		}
		else if (!"GET".equals(method) && !csrf.equals(token))
		{
			exchange.getResponseHeaders().add("X-CSRF-Token", "Required");
			status = 403;
		}
		else if (path.equals("/$metadata")) answer = "<edmx:Edmx/>";
		else if (path.equals("/Accounts('A''1')")) answer = "{\"@odata.etag\":\"W/\\\"1\\\"\",\"Id\":\"A'1\",\"Name\":\"Acme\"}";
		else if (path.startsWith("/Accounts(") && "GET".equals(method))
		{
			status = 404;
			answer = "{\"error\":{\"code\":\"404\",\"message\":\"not found\"}}";
		}
		else if (path.equals("/Accounts") && "GET".equals(method))
		{
			boolean second = query != null && query.contains("skiptoken");
			String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/sap/opu/odata4/srv/";
			answer = second ? "{\"value\":[{\"Id\":\"3\"}]}"
					: "{\"value\":[{\"Id\":\"1\"},{\"Id\":\"2\"}],\"@odata.nextLink\":\"" + base + "Accounts?$skiptoken=2\"}";
		}
		else if (path.equals("/Accounts") && "POST".equals(method)) { status = 201; answer = body; }
		else if ("PATCH".equals(method)) { status = 204; exchange.getResponseHeaders().add("OData-EntityId", "Accounts('A1')"); }
		else if ("DELETE".equals(method)) status = 204;
		byte[] bytes = answer.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", answer.startsWith("<") ? "application/xml" : "application/json");
		exchange.sendResponseHeaders(status, status == 204 ? -1 : bytes.length);
		if (status != 204) exchange.getResponseBody().write(bytes);
		exchange.close();
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("outbound.scheme", "http");
		settings.put("outbound.host", "127.0.0.1");
		settings.put("outbound.port", String.valueOf(server.getAddress().getPort()));
		settings.put("outbound.path", "/sap/opu/odata4/srv");
		settings.put("outbound.authType", "none");
		settings.put("odata.csrf", "true");
		return new ConnectorCall("sap_bp", "CIF-2026-0170001", "ACCOUNT", type, null, settings, Set.of(), messageSettings, Map.of(), body,
				"application/json", Duration.ofSeconds(5), null, null, List.of());
	}

	@Test
	void readQueryAndPaging() throws Exception
	{
		Map<String, String> get = Map.of("odata.entitySet", "Accounts", "odata.key", "'{id}'", "odata.select", "Id,Name");
		ConnectorResult found = connector.execute(call("GetEntry", "{\"id\":\"A'1\"}", get));
		assertTrue(found.success(), String.valueOf(found));
		assertEquals("Acme", MAPPER.readTree(found.body()).path("Name").asText());
		assertTrue(requests.get(0).startsWith("GET /Accounts('A''1')?$select=Id,Name"), requests.get(0));
		assertEquals("CIF-404", connector.execute(call("GetEntry", "{\"id\":\"zz\"}", get)).failure().getCode());

		JsonNode list = MAPPER.readTree(connector.execute(call("GetEntryList", "{\"status\":\"open\"}",
				Map.of("odata.entitySet", "Accounts", "odata.filter", "Status eq '{status}'", "odata.top", "50"))).body());
		assertEquals(3, list.size());
		assertTrue(requests.stream().anyMatch(r -> r.startsWith("GET /Accounts?$filter=Status eq 'open'&$top=50")), requests.toString());
	}

	@Test
	void valuesNeverChangeTheUrl()
	{
		Map<String, String> unquoted = Map.of("odata.entitySet", "Accounts", "odata.key", "{id}");
		assertEquals("CIF-400", assertThrows(ConnectorException.class,
				() -> connector.execute(call("GetEntry", "{\"id\":\"1)/Secrets(2\"}", unquoted))).getCode());
		assertEquals("Name eq 'a'' or 1 eq 1 or ''x'", ODataConnector.resolve("Name eq '{v}'", MAPPER.createObjectNode().put("v", "a' or 1 eq 1 or 'x")));
		assertEquals("Id eq 5d0f7c2e-0000-4000-8000-000000000001", ODataConnector.resolve("Id eq {v}",
				MAPPER.createObjectNode().put("v", "5d0f7c2e-0000-4000-8000-000000000001")));
	}

	@Test
	void writesWithCsrfTokenAndIfMatch() throws Exception
	{
		Map<String, String> write = Map.of("odata.entitySet", "Accounts", "odata.key", "'{Id}'", "odata.exclude", "Id");
		ConnectorResult created = connector.execute(call("CreateEntry", "{\"Id\":\"A1\",\"Name\":\"New\",\"@odata.context\":\"x\"}", write));
		assertTrue(created.success(), String.valueOf(created));
		assertEquals(1, fetches);
		assertTrue(requests.get(requests.size() - 1).endsWith("body={\"Name\":\"New\"}"), requests.toString());

		ConnectorResult updated = connector.execute(call("UpdateEntry", "{\"Id\":\"A1\",\"Name\":\"Changed\",\"@odata.etag\":\"W/\\\"3\\\"\"}", write));
		assertTrue(updated.success(), String.valueOf(updated));
		assertEquals("Accounts('A1')", MAPPER.readTree(updated.body()).path("entityId").asText());
		assertTrue(requests.get(requests.size() - 1).contains("if-match=W/\"3\""), requests.toString());
		assertEquals(1, fetches, "token kept");

		// the server renews its token: refused once, fetched again
		csrf = "tok-2";
		assertTrue(connector.execute(call("DeleteEntry", "{\"Id\":\"A1\"}", write)).success());
		assertEquals(2, fetches);
		assertTrue(requests.get(requests.size() - 1).contains("if-match=*"));
	}

	@Test
	void pollAndConnectivityTest() throws Exception
	{
		Map<String, String> poll = new LinkedHashMap<>();
		poll.put("poll.path", "Accounts");
		poll.put("odata.filter", "modifiedon gt {since}");
		poll.put(PontisConnector.POLL_SINCE, "2026-12-11T09:00:00Z");
		ConnectorCall base = call("GetEntryList", null, poll);
		ConnectorCall call = new ConnectorCall(base.interfaceId(), "poll", "ACCOUNT_CHANGED", "GetEntryList", "Accounts?lastUpdate.gt=x", base.settings(),
				Set.of(), poll, Map.of(), null, null, base.timeout(), null, null, List.of());
		assertEquals(3, MAPPER.readTree(connector.execute(call).body()).size());
		assertTrue(requests.get(0).startsWith("GET /Accounts?$filter=modifiedon gt 2026-12-11T09:00:00Z"), requests.get(0));

		List<TestStep> steps = connector.test(call("Test", null, Map.of()));
		assertEquals("metadata", steps.get(steps.size() - 1).name());
		assertTrue(steps.stream().noneMatch(step -> TestStep.FAILED.equals(step.status())), steps.toString());
	}
}

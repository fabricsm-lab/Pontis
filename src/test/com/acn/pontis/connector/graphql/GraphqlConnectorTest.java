package com.acn.pontis.connector.graphql;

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

class GraphqlConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector http;
	private GraphqlConnector connector;
	private final List<JsonNode> requests = new CopyOnWriteArrayList<>();
	private final List<String> auth = new CopyOnWriteArrayList<>();

	@BeforeEach
	void start() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/api/graphql", this::handle);
		server.start();
		http = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
		connector = new GraphqlConnector(http, "1.0.1");
	}

	@AfterEach
	void stop()
	{
		http.close();
		server.stop(0);
	}

	private void handle(HttpExchange exchange) throws IOException
	{
		JsonNode request = MAPPER.readTree(exchange.getRequestBody().readAllBytes());
		requests.add(request);
		auth.add(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
		String query = request.path("query").asText();
		String answer;
		if (query.contains("__typename")) answer = "{\"data\":{\"__typename\":\"Query\"}}";
		else if (query.contains("ticket(id"))
		{
			String id = request.path("variables").path("id").asText();
			answer = "42".equals(id) ? "{\"data\":{\"ticket\":{\"id\":\"42\",\"state\":\"open\"}}}" : "{\"data\":{\"ticket\":null}}";
		}
		else if (query.contains("changes(since"))
		{
			answer = "{\"data\":{\"changes\":{\"nodes\":[{\"id\":\"7\",\"lastUpdate\":\"2026-12-11T10:00:00Z\"}]}}}";
		}
		else if (query.contains("closeTicket"))
		{
			answer = "{\"data\":null,\"errors\":[{\"message\":\"ticket 9 is locked\",\"extensions\":{\"code\":\"FORBIDDEN\"}}]}";
		}
		else answer = "{\"errors\":[{\"message\":\"Cannot query field\",\"extensions\":{\"code\":\"GRAPHQL_VALIDATION_FAILED\"}}]}";
		byte[] bytes = answer.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(200, bytes.length);
		exchange.getResponseBody().write(bytes);
		exchange.close();
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("outbound.scheme", "http");
		settings.put("outbound.host", "127.0.0.1");
		settings.put("outbound.port", String.valueOf(server.getAddress().getPort()));
		settings.put("outbound.path", "/api");
		settings.put("outbound.authType", "basic");
		settings.put("outbound.username", "svc");
		settings.put("outbound.password", "Gql-Pw-1");
		return new ConnectorCall("tickets", "CIF-2026-0160001", "TICKET", type, null, settings, Set.of("outbound.password"), messageSettings, Map.of(),
				body, "application/json", Duration.ofSeconds(5), null, null, List.of());
	}

	@Test
	void requestIsTheVariablesAndResultPathTheAnswer() throws Exception
	{
		Map<String, String> get = Map.of("graphql.query", "query($id: ID!) { ticket(id: $id) { id state } }", "graphql.resultPath", "ticket");
		ConnectorResult found = connector.execute(call("GetEntry", "{\"id\":\"42\"}", get));
		assertTrue(found.success(), String.valueOf(found));
		assertEquals("open", MAPPER.readTree(found.body()).path("state").asText());
		JsonNode sent = requests.get(0);
		assertEquals("42", sent.path("variables").path("id").asText());
		assertTrue(sent.path("query").asText().startsWith("query($id"));
		assertTrue(auth.get(0).startsWith("Basic "));

		// a value that looks like GraphQL stays a variable
		connector.execute(call("GetEntry", "{\"id\":\"1) { secrets }\"}", get));
		assertEquals("1) { secrets }", requests.get(1).path("variables").path("id").asText());
		assertEquals("query($id: ID!) { ticket(id: $id) { id state } }", requests.get(1).path("query").asText());

		ConnectorResult missing = connector.execute(call("GetEntry", "{\"id\":\"9\"}", get));
		assertEquals("CIF-404", missing.failure().getCode());
	}

	@Test
	void errorsGiveTheCifCode()
	{
		ConnectorResult locked = connector.execute(call("UpdateEntry", "{\"id\":\"9\"}",
				Map.of("graphql.query", "mutation($id: ID!) { closeTicket(id: $id) { id } }")));
		assertFalse(locked.success());
		assertEquals("CIF-403", locked.failure().getCode());
		assertTrue(locked.failure().getMessage().contains("locked"));

		ConnectorResult invalid = connector.execute(call("GetEntry", "{}", Map.of("graphql.query", "{ nope }")));
		assertEquals("CIF-400", invalid.failure().getCode());
	}

	@Test
	void pollGetsTheWatermarkAsVariable() throws Exception
	{
		Map<String, String> poll = new LinkedHashMap<>();
		poll.put("graphql.query", "query($since: String!) { changes(since: $since) { nodes { id lastUpdate } } }");
		poll.put("graphql.resultPath", "changes.nodes");
		poll.put("poll.path", "graphql");
		poll.put(PontisConnector.POLL_SINCE, "2026-12-11T09:00:00Z");
		ConnectorCall base = call("GetEntryList", null, poll);
		ConnectorCall call = new ConnectorCall(base.interfaceId(), "poll", base.messageId(), "GetEntryList", "graphql?lastUpdate.gt=x", base.settings(),
				base.secretSettings(), poll, Map.of(), null, null, base.timeout(), null, null, List.of());
		JsonNode items = MAPPER.readTree(connector.execute(call).body());
		assertEquals(1, items.size());
		assertEquals("2026-12-11T09:00:00Z", requests.get(0).path("variables").path("since").asText());
	}

	@Test
	void connectivityTestEndsWithTheEndpoint()
	{
		List<TestStep> steps = connector.test(call("Test", null, Map.of()));
		assertEquals("graphql", steps.get(steps.size() - 1).name());
		assertTrue(steps.stream().allMatch(step -> !TestStep.FAILED.equals(step.status())), steps.toString());
		assertTrue(connector.descriptor().properties().stream().anyMatch(p -> "outbound.host".equals(p.name())));
	}
}

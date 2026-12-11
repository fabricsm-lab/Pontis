package com.acn.pontis.runtime.connector.tmf;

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
import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PropertyDescriptor;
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
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class TmfConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String BASE = "/tmf-api/troubleTicket/v4";

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector http;
	private TmfConnector tmf;
	private final List<String> requests = new CopyOnWriteArrayList<>();
	private final List<String> contentTypes = new CopyOnWriteArrayList<>();
	private final List<String> bodies = new CopyOnWriteArrayList<>();
	private volatile boolean hubLost;

	@BeforeEach
	void start() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.start();
		http = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
		tmf = new TmfConnector(http, "1");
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
		String path = exchange.getRequestURI().getPath().substring(BASE.length());
		String query = exchange.getRequestURI().getRawQuery();
		requests.add(method + " " + path + (query != null ? "?" + query : ""));
		contentTypes.add(String.valueOf(exchange.getRequestHeaders().getFirst("Content-Type")));
		bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));

		int code;
		String body;
		if ("POST".equals(method) && "/troubleTicket".equals(path))
		{
			code = 201;
			body = "{\"id\":\"42\",\"href\":\"" + BASE + "/troubleTicket/42\",\"status\":\"acknowledged\"}";
		}
		else if ("PATCH".equals(method) && "/troubleTicket/42".equals(path))
		{
			code = 200;
			body = "{\"id\":\"42\",\"status\":\"inProgress\"}";
		}
		else if ("DELETE".equals(method) && "/troubleTicket/42".equals(path))
		{
			code = 204;
			body = "";
		}
		else if ("GET".equals(method) && "/troubleTicket".equals(path))
		{
			Map<String, String> params = params(query);
			int offset = Integer.parseInt(params.getOrDefault("offset", "0"));
			int limit = Integer.parseInt(params.getOrDefault("limit", "100"));
			StringBuilder items = new StringBuilder();
			// 9 resources exist, but the API reports 6 (X-Total-Count): reading stops there
			for (int i = offset; i < Math.min(offset + limit, 9); i++)
			{
				if (items.length() > 0) items.append(',');
				items.append("{\"id\":\"").append(i).append("\"}");
			}
			exchange.getResponseHeaders().add("X-Total-Count", "6");
			code = 200;
			body = "[" + items + "]";
		}
		else if ("GET".equals(method) && "/troubleTicket/42".equals(path))
		{
			code = 200;
			body = "{\"id\":\"42\",\"status\":\"resolved\"}";
		}
		else if ("POST".equals(method) && "/hub".equals(path))
		{
			code = 201;
			body = "{\"id\":\"sub-1\",\"callback\":\"x\"}";
		}
		else if ("GET".equals(method) && "/hub/sub-1".equals(path))
		{
			code = hubLost ? 404 : 200;
			body = hubLost ? "" : "{\"id\":\"sub-1\"}";
		}
		else if ("DELETE".equals(method) && path.startsWith("/hub/"))
		{
			code = 204;
			body = "";
		}
		else if ("/troubleTicket/conflict".equals(path))
		{
			code = 409;
			body = "{\"code\":\"TT-409\",\"reason\":\"Ticket already closed\",\"message\":\"state resolved\",\"status\":\"409\"}";
		}
		else if ("/troubleTicket/broken".equals(path))
		{
			code = 500;
			body = "{\"code\":\"500\",\"reason\":\"Internal error\"}";
		}
		else
		{
			code = 404;
			body = "{\"code\":\"60\",\"reason\":\"Resource not found\",\"message\":\"no ticket " + path + "\"}";
		}

		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(code, bytes.length == 0 ? -1 : bytes.length);
		if (bytes.length > 0)
		{
			try (OutputStream out = exchange.getResponseBody())
			{
				out.write(bytes);
			}
		}
		exchange.close();
	}

	private static Map<String, String> params(String query)
	{
		Map<String, String> params = new LinkedHashMap<>();
		if (query == null) return params;
		for (String pair : query.split("&"))
		{
			int i = pair.indexOf('=');
			params.put(pair.substring(0, i), pair.substring(i + 1));
		}
		return params;
	}

	private ConnectorCall call(String type, String uri, Map<String, String> messageSettings, String body)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("outbound.scheme", "http");
		settings.put("outbound.host", "127.0.0.1");
		settings.put("outbound.port", String.valueOf(server.getAddress().getPort()));
		settings.put("outbound.path", BASE);
		settings.put("outbound.authType", "basic");
		settings.put("outbound.username", "tt-user");
		settings.put("outbound.password", "Tt-Secret-1");
		return new ConnectorCall("TMF_TT", "c-1", "TT_" + type, type, uri, settings, Set.of("outbound.password"), messageSettings, Map.of(), body,
				"application/json", Duration.ofSeconds(5), null, null);
	}

	@Test
	void operationsFollowTheTmfConventions() throws Exception
	{
		ConnectorResult created = tmf.execute(call("CreateEntry", null, Map.of("resource", "troubleTicket"), "{\"name\":\"Router down\"}"));
		assertTrue(created.success());
		assertEquals(201, created.status());
		assertEquals("42", MAPPER.readTree(created.body()).path("id").asText());
		assertEquals("POST /troubleTicket", requests.get(0));

		ConnectorResult updated = tmf.execute(call("UpdateEntry", "troubleTicket/42", Map.of(), "{\"status\":\"inProgress\"}"));
		assertTrue(updated.success());
		assertEquals("PATCH /troubleTicket/42", requests.get(1));
		assertTrue(contentTypes.get(1).startsWith("application/merge-patch+json"), contentTypes.get(1));
		assertEquals("{\"status\":\"inProgress\"}", bodies.get(1));

		ConnectorResult read = tmf.execute(call("GetEntry", "troubleTicket/42", Map.of("fields", "id,status"), null));
		assertTrue(read.success());
		assertEquals("GET /troubleTicket/42?fields=id%2Cstatus", requests.get(2));

		ConnectorResult deleted = tmf.execute(call("DeleteEntry", "troubleTicket/42", Map.of(), null));
		assertTrue(deleted.success());
		assertEquals(204, deleted.status());
		assertEquals("DELETE /troubleTicket/42", requests.get(3));
	}

	@Test
	void listIsReadPageByPageUpToTheTotalCount() throws Exception
	{
		ConnectorResult list = tmf.execute(call("GetEntryList", "troubleTicket?status=acknowledged", Map.of("paging.pageSize", "3"), null));
		assertTrue(list.success());
		JsonNode items = MAPPER.readTree(list.body());
		assertTrue(items.isArray());
		assertEquals(6, items.size());
		assertEquals(2, requests.size(), requests.toString());
		assertTrue(requests.get(0).contains("limit=3") && requests.get(0).contains("offset=0") && requests.get(0).contains("status=acknowledged"),
				requests.get(0));
		assertTrue(requests.get(1).contains("offset=3"), requests.get(1));
	}

	@Test
	void errorsKeepTheirCodeAndTheTmfReason()
	{
		ConnectorResult missing = tmf.execute(call("GetEntry", "troubleTicket/7", Map.of(), null));
		assertFalse(missing.success());
		assertEquals("CIF-404", missing.failure().getCode());
		assertTrue(missing.failure().getMessage().contains("Resource not found"), missing.failure().getMessage());

		ConnectorResult conflict = tmf.execute(call("UpdateEntry", "troubleTicket/conflict", Map.of(), "{}"));
		assertEquals("CIF-409", conflict.failure().getCode());
		assertTrue(conflict.failure().getMessage().contains("TT-409 - Ticket already closed - state resolved"), conflict.failure().getMessage());
		assertFalse(conflict.failure().isRetryable());

		ConnectorResult broken = tmf.execute(call("GetEntry", "troubleTicket/broken", Map.of(), null));
		assertEquals("CIF-502", broken.failure().getCode());
		assertTrue(broken.failure().isRetryable());
	}

	@Test
	void messageWithoutPathOrIdIsRefused()
	{
		ConnectorException noPath = assertThrows(ConnectorException.class, () -> tmf.execute(call("CreateEntry", null, Map.of(), "{}")));
		assertEquals("CIF-400", noPath.getCode());
		ConnectorException noId = assertThrows(ConnectorException.class,
				() -> tmf.execute(call("UpdateEntry", null, Map.of("resource", "troubleTicket"), "{}")));
		assertTrue(noId.getMessage().contains("troubleTicket/{id}"), noId.getMessage());
		assertTrue(requests.isEmpty());
	}

	@Test
	void hubSubscriptions() throws Exception
	{
		ConnectorCall instance = call("Hub", null, Map.of(), null);
		String id = tmf.subscribe(instance, "https://pontis.example:4569/pontis/receive/TMF_TT?hubToken=abc", "eventType=TroubleTicketCreateEvent");
		assertEquals("sub-1", id);
		assertEquals("POST /hub", requests.get(0));
		JsonNode body = MAPPER.readTree(bodies.get(0));
		assertEquals("https://pontis.example:4569/pontis/receive/TMF_TT?hubToken=abc", body.path("callback").asText());
		assertEquals("eventType=TroubleTicketCreateEvent", body.path("query").asText());

		assertTrue(tmf.exists(instance, "sub-1"));
		hubLost = true;
		assertFalse(tmf.exists(instance, "sub-1"));

		tmf.unsubscribe(instance, "sub-1");
		assertEquals("DELETE /hub/sub-1", requests.get(requests.size() - 1));
	}

	@Test
	void catalogHasTheInstanceSettingsOfHttpAndTheTmfSettings()
	{
		ConnectorDescriptor descriptor = tmf.descriptor();
		assertEquals("tmf", descriptor.name());
		Set<String> names = new HashSet<>();
		for (PropertyDescriptor property : descriptor.properties())
		{
			names.add(property.name());
		}
		assertTrue(names.containsAll(Set.of("outbound.host", "outbound.authType", "inbound.authType", "hub.path", "hub.query", "resource", "fields",
				"paging.pageSize", "paging.maxPages")), names.toString());
		assertFalse(names.contains("soapAction"));
		assertFalse(names.contains("paging.type"));
	}
}

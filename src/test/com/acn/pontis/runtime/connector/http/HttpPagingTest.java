package com.acn.pontis.runtime.connector.http;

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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class HttpPagingTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final int TOTAL = 7;

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector connector;
	private final List<String> uris = new CopyOnWriteArrayList<>();
	private volatile int failOnPage = -1;

	@BeforeEach
	void start() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.start();
		connector = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
	}

	@AfterEach
	void stop()
	{
		connector.close();
		server.stop(0);
	}

	private static Map<String, String> query(String raw)
	{
		Map<String, String> query = new LinkedHashMap<>();
		if (raw == null) return query;
		for (String pair : raw.split("&"))
		{
			int i = pair.indexOf('=');
			query.put(pair.substring(0, i), pair.substring(i + 1));
		}
		return query;
	}

	private void handle(HttpExchange exchange) throws IOException
	{
		String path = exchange.getRequestURI().getPath();
		Map<String, String> query = query(exchange.getRequestURI().getRawQuery());
		uris.add(exchange.getRequestURI().toString());
		int size = Integer.parseInt(query.getOrDefault("limit", "3"));
		int from;
		if (path.endsWith("/offset")) from = Integer.parseInt(query.getOrDefault("offset", "0"));
		else if (path.endsWith("/cursor")) from = query.containsKey("cursor") ? Integer.parseInt(query.get("cursor").substring(1)) : 0;
		else from = Integer.parseInt(query.getOrDefault("page", "0")) * 3;

		int code = 200;
		StringBuilder items = new StringBuilder();
		for (int i = from; i < Math.min(from + size, TOTAL); i++)
		{
			if (items.length() > 0) items.append(',');
			items.append("{\"id\":").append(i).append('}');
		}
		int pageNumber = from / size;
		String body;
		if (path.endsWith("/offset")) body = "{\"total\":" + TOTAL + ",\"data\":{\"items\":[" + items + "]}}";
		else if (path.endsWith("/cursor")) body = "{\"items\":[" + items + "],\"next\":" + (from + size < TOTAL ? "\"c" + (from + size) + "\"" : "null") + "}";
		else if (path.endsWith("/header"))
		{
			body = "[" + items + "]";
			if (from + 3 < TOTAL) exchange.getResponseHeaders().add("Link", "</api/header?page=" + (pageNumber + 1) + ">; rel=\"next\"");
		}
		else if (path.endsWith("/away")) body = "{\"items\":[" + items + "],\"next\":\"https://evil.example/api/away?page=1\"}";
		else body = "{\"items\":[" + items + "],\"links\":{\"next\":" + (from + 3 < TOTAL ? "\"/api/link?page=" + (pageNumber + 1) + "\"" : "null") + "}}";
		if (pageNumber == failOnPage)
		{
			code = 500;
			body = "{\"message\":\"boom\"}";
		}

		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(code, bytes.length);
		try (OutputStream out = exchange.getResponseBody())
		{
			out.write(bytes);
		}
	}

	private ConnectorResult list(String uri, Map<String, String> paging)
	{
		Map<String, String> settings = Map.of("outbound.scheme", "http", "outbound.host", "127.0.0.1", "outbound.port",
				String.valueOf(server.getAddress().getPort()), "outbound.path", "/api");
		return connector.execute(new ConnectorCall("pipeline", "CIF-2026-0000001", "LIST_VMS", "GetEntryList", uri, settings, Set.of(), paging,
				Map.of(), null, null, Duration.ofSeconds(2), null, null));
	}

	private static List<Integer> ids(JsonNode items)
	{
		List<Integer> ids = new ArrayList<>();
		items.forEach(item -> ids.add(item.path("id").asInt()));
		return ids;
	}

	@Test
	void offsetPagesAreMerged() throws IOException
	{
		ConnectorResult result = list("/offset?state=on", Map.of("paging.type", "offset", "paging.itemsPath", "data.items", "paging.pageSize", "3"));
		JsonNode body = MAPPER.readTree(result.body());
		assertEquals(List.of(0, 1, 2, 3, 4, 5, 6), ids(body.path("data").path("items")));
		assertEquals(7, body.path("total").asInt());
		assertEquals(List.of("/api/offset?state=on&limit=3&offset=0", "/api/offset?state=on&limit=3&offset=3", "/api/offset?state=on&limit=3&offset=6"), uris);
	}

	@Test
	void cursorAndNextLinks() throws IOException
	{
		JsonNode cursor = MAPPER.readTree(list("/cursor", Map.of("paging.type", "cursor", "paging.itemsPath", "items", "paging.pageSize", "3",
				"paging.cursorPath", "next")).body());
		assertEquals(7, cursor.path("items").size());
		assertEquals("/api/cursor?limit=3&cursor=c3", uris.get(1));

		JsonNode link = MAPPER.readTree(list("/link", Map.of("paging.type", "nextLink", "paging.itemsPath", "items", "paging.nextPath", "links.next")).body());
		assertEquals(List.of(0, 1, 2, 3, 4, 5, 6), ids(link.path("items")));

		JsonNode header = MAPPER.readTree(list("/header", Map.of("paging.type", "nextLink")).body());
		assertEquals(7, header.size());
	}

	@Test
	void limitsAndFailures()
	{
		ConnectorException tooMany = assertThrows(ConnectorException.class, () -> list("/offset", Map.of("paging.type", "offset",
				"paging.itemsPath", "data.items", "paging.pageSize", "2", "paging.maxPages", "3")));
		assertEquals("CIF-413", tooMany.getCode());
		assertFalse(tooMany.isRetryable());

		ConnectorException away = assertThrows(ConnectorException.class, () -> list("/away", Map.of("paging.type", "nextLink", "paging.itemsPath",
				"items", "paging.nextPath", "next")));
		assertTrue(away.getMessage().contains("evil.example"));

		assertEquals("CIF-502", assertThrows(ConnectorException.class, () -> list("/offset", Map.of("paging.type", "offset",
				"paging.itemsPath", "wrong.path"))).getCode());

		failOnPage = 1;
		ConnectorResult failed = list("/offset", Map.of("paging.type", "offset", "paging.itemsPath", "data.items", "paging.pageSize", "3"));
		assertFalse(failed.success());
		assertEquals(500, failed.status());

		assertThrows(ConnectorException.class, () -> list("/cursor", Map.of("paging.type", "cursor")));
	}
}

package com.acn.pontis.services.hub;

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
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.acn.pontis.runtime.connector.tmf.TmfConnector;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class HubServiceTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String CALLBACK = "https://pontis-dc1.client.example:4569/pontis/receive/TMF_TT?hubToken=";

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector http;
	private TmfConnector tmf;
	private HubStore store;
	private HubService hub;
	private final Map<String, String> settings = new HashMap<>();
	private final List<String> requests = new CopyOnWriteArrayList<>();
	private final List<JsonNode> subscriptions = new CopyOnWriteArrayList<>();
	private final List<String> written = new CopyOnWriteArrayList<>();
	private final Set<String> lost = new CopyOnWriteArraySet<>();
	private final AtomicInteger ids = new AtomicInteger();

	@BeforeEach
	void start() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.start();
		http = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
		tmf = new TmfConnector(http, "1");
		settings.put(PontisConfig.LISTEN_PUBLIC_URL, "https://pontis-dc1.client.example:4569/");
		store = new HubStore(dir.resolve("hub"));
		store.open();
		hub = hub(store);
	}

	@AfterEach
	void stop()
	{
		hub.close();
		http.close();
		server.stop(0);
	}

	private HubService hub(HubStore hubStore)
	{
		Map<String, PontisConnector> connectors = Map.of("tmf", tmf);
		return new HubService(() -> new PontisConfig(settings), connectors::get, HubServiceTest::instanceCall,
				(sysId, id) -> written.add(sysId + "=" + id), hubStore, Clock.systemUTC());
	}

	private void handle(HttpExchange exchange) throws IOException
	{
		String method = exchange.getRequestMethod();
		String path = exchange.getRequestURI().getPath();
		requests.add(method + " " + path);
		int code;
		String body = "";
		if ("POST".equals(method) && path.endsWith("/hub"))
		{
			subscriptions.add(MAPPER.readTree(exchange.getRequestBody()));
			code = 201;
			body = "{\"id\":\"sub-" + ids.incrementAndGet() + "\"}";
		}
		else if ("GET".equals(method) && path.contains("/hub/"))
		{
			code = lost.contains(path.substring(path.lastIndexOf('/') + 1)) ? 404 : 200;
			if (code == 200) body = "{\"id\":\"x\"}";
		}
		else if ("DELETE".equals(method) && path.contains("/hub/"))
		{
			code = 204;
		}
		else code = 404;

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

	private static ConnectorCall instanceCall(AgentConfig.Profile profile)
	{
		Map<String, String> values = new LinkedHashMap<>();
		for (AgentConfig.Parameter parameter : profile.connector().parameters())
		{
			values.put(parameter.property(), parameter.value());
		}
		return new ConnectorCall(profile.interfaceId(), "hub", null, "Hub", null, values, Set.of(), Map.of(), Map.of(), null, null,
				Duration.ofSeconds(5), null, null);
	}

	private AgentConfig config(String... events)
	{
		List<AgentConfig.Message> messages = new ArrayList<>();
		int i = 0;
		for (String event : events)
		{
			messages.add(new AgentConfig.Message("m" + i, "TT_EVENT_" + i, "UpdateEntry", "async", "inbound", "incident", "update", null,
					"/fn:map/fn:string[@key='eventType'] = '" + event + "'", null, null, 201, null, i++, null, null, null, null, List.of(), List.of(),
					List.of(), null, event));
		}
		// an outbound message never subscribes, even with an event type
		messages.add(new AgentConfig.Message("mo", "TT_CREATE", "CreateEntry", "async", "outbound", null, null, null, null, null, null, null, null,
				9, null, "troubleTicket", null, null, List.of(), List.of(), List.of(), null, "IgnoredEvent"));
		AgentConfig.ConnectorInstance instance = new AgentConfig.ConnectorInstance("ci-1", "TMF TT", "tmf", "both", null, null, null, 1,
				List.of(new AgentConfig.Parameter("outbound.scheme", "string", "call", "http"),
						new AgentConfig.Parameter("outbound.host", "string", "call", "127.0.0.1"),
						new AgentConfig.Parameter("outbound.port", "integer", "call", String.valueOf(server.getAddress().getPort())),
						new AgentConfig.Parameter("outbound.path", "string", "call", "/tmf-api/troubleTicket/v4")), null);
		AgentConfig.Profile profile = new AgentConfig.Profile("p1", "TMF_TT", "TMF Trouble Ticket", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, null, null, null, null, null, null, List.of(), 1, instance, messages);
		return new AgentConfig("karaf.dc1", "a1", "v1", Instant.now(), Map.of("TMF_TT", profile), Map.of());
	}

	private static AgentConfig empty()
	{
		return new AgentConfig("karaf.dc1", "a1", "v2", Instant.now(), Map.of(), Map.of());
	}

	private String token(int subscription)
	{
		String callback = subscriptions.get(subscription).path("callback").asText();
		assertTrue(callback.startsWith(CALLBACK), callback);
		return callback.substring(CALLBACK.length());
	}

	@Test
	void subscribesOncePerProfileWithTheEventTypesOfItsInboundMessages()
	{
		hub.update(config("TroubleTicketStateChangeEvent", "TroubleTicketCreateEvent"));
		assertEquals(List.of("POST /tmf-api/troubleTicket/v4/hub"), requests);
		assertEquals("eventType=TroubleTicketCreateEvent,TroubleTicketStateChangeEvent", subscriptions.get(0).path("query").asText());
		String token = token(0);
		assertTrue(store.check("TMF_TT", token));
		assertFalse(store.check("TMF_TT", token + "x"));
		assertFalse(store.check("OTHER", token));
		assertEquals(List.of("ci-1=sub-1"), written);

		// same configuration: only checked at the hub
		requests.clear();
		hub.update(config("TroubleTicketCreateEvent", "TroubleTicketStateChangeEvent"));
		assertEquals(List.of("GET /tmf-api/troubleTicket/v4/hub/sub-1"), requests);
		assertEquals(1, subscriptions.size());
	}

	@Test
	void lostSubscriptionIsRegisteredAgainWithANewToken()
	{
		hub.update(config("TroubleTicketCreateEvent"));
		String first = token(0);
		lost.add("sub-1");
		hub.update(config("TroubleTicketCreateEvent"));
		assertEquals(2, subscriptions.size());
		assertEquals("sub-2", store.get("TMF_TT").id());
		assertFalse(store.check("TMF_TT", first));
		assertTrue(store.check("TMF_TT", token(1)));
	}

	@Test
	void changedEventTypesReplaceTheSubscription()
	{
		hub.update(config("TroubleTicketCreateEvent"));
		requests.clear();
		hub.update(config("TroubleTicketCreateEvent", "TroubleTicketResolvedEvent"));
		assertEquals(List.of("DELETE /tmf-api/troubleTicket/v4/hub/sub-1", "POST /tmf-api/troubleTicket/v4/hub"), requests);
		assertEquals("eventType=TroubleTicketCreateEvent,TroubleTicketResolvedEvent", subscriptions.get(1).path("query").asText());
		assertEquals("sub-2", store.get("TMF_TT").id());

		settings.put(PontisConfig.LISTEN_PUBLIC_URL, "https://pontis.other.example");
		hub.update(config("TroubleTicketCreateEvent", "TroubleTicketResolvedEvent"));
		assertTrue(subscriptions.get(2).path("callback").asText().startsWith("https://pontis.other.example/pontis/receive/TMF_TT?hubToken="));
	}

	@Test
	void noEventTypeOrInactiveProfileRemovesTheSubscription()
	{
		hub.update(config("TroubleTicketCreateEvent"));
		requests.clear();
		hub.update(config());
		assertEquals(List.of("DELETE /tmf-api/troubleTicket/v4/hub/sub-1"), requests);
		assertNull(store.get("TMF_TT"));
		assertEquals("ci-1=null", written.get(written.size() - 1));

		hub.update(config("TroubleTicketCreateEvent"));
		requests.clear();
		hub.update(empty());
		assertEquals(List.of("DELETE /tmf-api/troubleTicket/v4/hub/sub-2"), requests);
		assertTrue(store.profiles().isEmpty());
	}

	@Test
	void withoutPublicUrlNothingIsSubscribed()
	{
		settings.remove(PontisConfig.LISTEN_PUBLIC_URL);
		hub.update(config("TroubleTicketCreateEvent"));
		assertTrue(requests.isEmpty());
		assertNull(store.get("TMF_TT"));
	}

	@Test
	void stateSurvivesARestartWithoutTheToken() throws IOException
	{
		hub.update(config("TroubleTicketCreateEvent"));
		String token = token(0);

		HubStore reopened = new HubStore(dir.resolve("hub"));
		reopened.open();
		assertTrue(reopened.check("TMF_TT", token));
		String file = Files.readString(dir.resolve("hub").resolve("TMF_TT.properties"));
		assertFalse(file.contains(token));
		assertTrue(file.contains("subscription=sub-1"));

		// after a restart the same configuration keeps the subscription
		HubService restarted = hub(reopened);
		requests.clear();
		restarted.update(config("TroubleTicketCreateEvent"));
		restarted.close();
		assertEquals(List.of("GET /tmf-api/troubleTicket/v4/hub/sub-1"), requests);
	}
}

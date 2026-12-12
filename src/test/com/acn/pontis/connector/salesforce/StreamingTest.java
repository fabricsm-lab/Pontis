package com.acn.pontis.connector.salesforce;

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
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Change Data Capture through a simulated CometD endpoint of Salesforce: subscription, order, acknowledgement and
 * replay after a lost session, a restart and a replayId no longer retained.
 */
class StreamingTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String CHANNEL = "/data/CaseChangeEvent";

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector http;
	private SalesforceConnector connector;
	private Path replayFile;

	private final List<ObjectNode> events = new ArrayList<>();
	private final List<String> subscriptions = new CopyOnWriteArrayList<>();
	private final List<String> cookies = new CopyOnWriteArrayList<>();
	private volatile String clientId;
	private volatile long position;
	private volatile int handshakes;

	@BeforeEach
	void start() throws Exception
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/cometd/62.0", this::bayeux);
		server.start();
		http = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
		replayFile = dir.resolve("data/salesforce-replay.properties");
		connector = new SalesforceConnector(http, "1.0.1", replayFile);
	}

	@AfterEach
	void stop()
	{
		connector.close();
		http.close();
		server.stop(0);
	}

	private void bayeux(HttpExchange exchange) throws IOException
	{
		JsonNode message = MAPPER.readTree(exchange.getRequestBody()).get(0);
		String channel = message.path("channel").asText();
		ArrayNode answer = MAPPER.createArrayNode();
		ObjectNode reply = answer.addObject().put("channel", channel);
		if (!"/meta/handshake".equals(channel)) cookies.add(String.valueOf(exchange.getRequestHeaders().getFirst("Cookie")));
		switch (channel)
		{
			case "/meta/handshake":
				handshakes++;
				clientId = "client-" + handshakes;
				exchange.getResponseHeaders().add("Set-Cookie", "BAYEUX_BROWSER=b" + handshakes + "; Path=/; Secure");
				exchange.getResponseHeaders().add("Set-Cookie", "sfdc-stream=!node1; Expires=Sat, 12 Dec 2026 10:00:00 GMT; Path=/");
				reply.put("successful", message.path("ext").path("replay").asBoolean()).put("clientId", clientId).put("version", "1.0");
				break;
			case "/meta/subscribe":
				long from = message.path("ext").path("replay").path(CHANNEL).asLong();
				subscriptions.add(String.valueOf(from));
				if (!message.path("clientId").asText().equals(clientId))
				{
					reply.put("successful", false).put("error", "403::Unknown client");
				}
				else if (from == 999)
				{
					reply.put("successful", false).put("error", "400::The replayId {999} you provided was invalid.  Please provide a valid ID, -2 to replay "
							+ "all events, or -1 to replay only new events.");
				}
				else
				{
					synchronized (events)
					{
						position = from == -1 ? events.size() : from == -2 ? 0 : from;
					}
					reply.put("successful", true).put("subscription", CHANNEL);
				}
				break;
			case "/meta/connect":
				if (!message.path("clientId").asText().equals(clientId))
				{
					reply.put("successful", false).put("error", "403::Unknown client").putObject("advice").put("reconnect", "handshake");
					break;
				}
				for (int i = 0; i < 10 && available() == 0; i++)
				{
					pause(50);
				}
				synchronized (events)
				{
					while (position < events.size())
					{
						answer.add(events.get((int) position++));
					}
				}
				reply.put("successful", true).putObject("advice").put("interval", 0).put("timeout", 110000);
				break;
			default:
				reply.put("successful", true);
		}
		byte[] bytes = answer.toString().getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(200, bytes.length);
		try (OutputStream out = exchange.getResponseBody())
		{
			out.write(bytes);
		}
	}

	private long available()
	{
		synchronized (events)
		{
			return events.size() - position;
		}
	}

	private void publish(int count)
	{
		synchronized (events)
		{
			for (int i = 0; i < count; i++)
			{
				int replayId = events.size() + 1;
				ObjectNode event = MAPPER.createObjectNode().put("channel", CHANNEL);
				ObjectNode data = event.putObject("data").put("schema", "s-case");
				ObjectNode payload = data.putObject("payload");
				ObjectNode header = payload.putObject("ChangeEventHeader").put("entityName", "Case").put("changeType", "UPDATE")
						.put("commitTimestamp", 1797000000000L + replayId);
				header.putArray("recordIds").add("5000X0000000" + replayId);
				payload.put("Status", "Status " + replayId);
				data.putObject("event").put("replayId", replayId);
				events.add(event);
			}
		}
	}

	private static void pause(long ms)
	{
		try
		{
			Thread.sleep(ms);
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
		}
	}

	private ConnectorCall call(Map<String, String> extra)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("outbound.scheme", "http");
		settings.put("outbound.host", "127.0.0.1");
		settings.put("outbound.port", String.valueOf(server.getAddress().getPort()));
		settings.put("outbound.authType", "none");
		Map<String, String> message = new LinkedHashMap<>(Map.of("sf.operation", "stream", "poll.interval", "10", "poll.path", CHANNEL,
				PontisConnector.POLL_SINCE, "2026-12-12T10:00:00Z"));
		message.putAll(extra);
		return new ConnectorCall("crm", "poll", "CASE_CHANGES", "GetEntryList", "x", settings, Set.of(), message, Map.of(), null, null,
				Duration.ofSeconds(10), null, null, List.of());
	}

	/** Polls until the expected number of events is buffered (the subscriber reads in the background). */
	private JsonNode poll(ConnectorCall call, int expected) throws Exception
	{
		JsonNode items = null;
		for (int i = 0; i < 100; i++)
		{
			items = MAPPER.readTree(connector.execute(call).body());
			if (items.size() >= expected) break;
			pause(50);
		}
		return items;
	}

	private static List<Long> replayIds(JsonNode items)
	{
		List<Long> ids = new ArrayList<>();
		for (JsonNode item : items)
		{
			ids.add(item.path("replayId").asLong());
		}
		return ids;
	}

	@Test
	void eventsComeInOrderAndAreReadAgainUntilDelivered() throws Exception
	{
		publish(2);
		ConnectorCall call = call(Map.of());
		assertEquals("[]", connector.execute(call).body());
		for (int i = 0; i < 100 && subscriptions.isEmpty(); i++)
		{
			pause(20);
		}
		assertEquals(List.of("-1"), subscriptions, "sf.replay new: events from now on");
		publish(2);
		JsonNode items = poll(call, 2);
		assertEquals(List.of(3L, 4L), replayIds(items));
		JsonNode first = items.get(0);
		assertEquals(CHANNEL, first.path("channel").asText());
		assertEquals("Case", first.path("entityName").asText());
		assertEquals("UPDATE", first.path("changeType").asText());
		assertEquals("5000X00000003", first.path("recordIds").get(0).asText());
		assertEquals("Status 3", first.path("payload").path("Status").asText());
		assertEquals(Instant.ofEpochMilli(1797000000003L).toString(), first.path("lastUpdate").asText(), "time of the commit");
		assertTrue(cookies.contains("BAYEUX_BROWSER=b1; sfdc-stream=!node1"), cookies.toString());

		// the first one delivered: the next poll has only the second
		connector.polled(call, first.toString(), PontisConnector.ACCEPTED);
		assertEquals(List.of(4L), replayIds(MAPPER.readTree(connector.execute(call).body())));

		// session lost: new handshake, subscription from the last event received
		clientId = "expired";
		for (int i = 0; i < 100 && subscriptions.size() < 2; i++)
		{
			pause(20);
		}
		assertEquals(List.of("-1", "4"), subscriptions);
		assertEquals(2, handshakes);
		publish(1);
		items = poll(call, 2);
		assertEquals(List.of(4L, 5L), replayIds(items));
		for (JsonNode item : items)
		{
			connector.polled(call, item.toString(), PontisConnector.ACCEPTED);
		}
		assertEquals(0, MAPPER.readTree(connector.execute(call).body()).size());
		Properties saved = new Properties();
		saved.load(Files.newBufferedReader(replayFile));
		assertEquals("5", saved.getProperty("crm.CASE_CHANGES|" + CHANNEL + "|127.0.0.1"));

		// restart: the subscription goes on from the last event delivered
		connector.close();
		connector = new SalesforceConnector(http, "1.0.1", replayFile);
		publish(1);
		assertEquals(List.of(6L), replayIds(poll(call, 1)));
		assertEquals("5", subscriptions.get(subscriptions.size() - 1));
	}

	@Test
	void replayIdNoLongerRetainedReadsEveryRetainedEvent() throws Exception
	{
		publish(3);
		Files.createDirectories(replayFile.getParent());
		Properties saved = new Properties();
		saved.setProperty("crm.CASE_CHANGES|" + CHANNEL + "|127.0.0.1", "999");
		saved.store(Files.newBufferedWriter(replayFile), null);
		connector.close();
		connector = new SalesforceConnector(http, "1.0.1", replayFile);
		assertEquals(List.of(1L, 2L, 3L), replayIds(poll(call(Map.of()), 3)));
		assertEquals(List.of("999", "-2"), subscriptions);
	}

	@Test
	void retainedFirstSubscriptionAndSettingsChecked() throws Exception
	{
		publish(2);
		assertEquals(List.of(1L), replayIds(poll(call(Map.of("sf.replay", "retained", "sf.maxEvents", "1")), 1)));
		assertEquals(List.of("-2"), subscriptions);
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of("poll.path", "/topic/Cases")))).getCode());
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of("sf.replay", "all")))).getCode());
		ConnectorCall outbound = new ConnectorCall("crm", "CIF-2026-0180002", "CASE", "CreateEntry", null, Map.of(), Set.of(),
				Map.of("sf.operation", "stream"), Map.of(), "{}", "application/json", Duration.ofSeconds(5), null, null, List.of());
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(outbound)).getCode());
	}
}

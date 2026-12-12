package com.acn.pontis.services.poll;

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
import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.acn.pontis.runtime.connector.tmf.TmfConnector;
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
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class PollServiceTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String START = "2026-12-11T10:00:00Z";
	private static final String KEY = "tmf_tt.TT_CHANGED";

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector http;
	private PollStore store;
	private PollService poller;
	private final List<String> resources = new CopyOnWriteArrayList<>();
	private final List<String> queries = new CopyOnWriteArrayList<>();
	private final List<String> delivered = new CopyOnWriteArrayList<>();
	private final List<String> outcomes = new CopyOnWriteArrayList<>();
	private volatile String failOn;
	private volatile String refuseOn;
	private volatile boolean broken;

	@BeforeEach
	void start() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.start();
		http = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
		TmfConnector tmf = new TmfConnector(http, "1");
		// the tmf connector, telling the outcomes of the items
		PontisConnector recorder = new PontisConnector()
		{
			@Override
			public ConnectorDescriptor descriptor()
			{
				return tmf.descriptor();
			}

			@Override
			public ConnectorResult execute(ConnectorCall call)
			{
				return tmf.execute(call);
			}

			@Override
			public void polled(ConnectorCall call, String item, String outcome)
			{
				String id = item.substring(item.indexOf("\"id\":\"") + 6, item.indexOf("\"", item.indexOf("\"id\":\"") + 6));
				outcomes.add(id + ":" + outcome);
			}
		};
		Map<String, PontisConnector> connectors = Map.of("tmf", recorder, "http", http);
		store = new PollStore(dir.resolve("poll"));
		store.open();
		poller = new PollService(connectors::get, PollServiceTest::instanceCall, (interfaceId, messageId, item) ->
		{
			String id = item.substring(item.indexOf("\"id\":\"") + 6, item.indexOf("\"", item.indexOf("\"id\":\"") + 6));
			if (id.equals(failOn)) throw new PlatformException(PlatformException.Code.CIF_503, "instance", "CIF not reachable");
			if (id.equals(refuseOn)) throw new PlatformException(PlatformException.Code.CIF_400, "payload", "not valid");
			delivered.add(interfaceId + "." + messageId + ":" + id);
			return "accepted";
		}, store, Clock.fixed(Instant.parse(START), ZoneOffset.UTC));
	}

	@AfterEach
	void stop()
	{
		poller.close();
		http.close();
		server.stop(0);
	}

	private void handle(HttpExchange exchange) throws IOException
	{
		String query = exchange.getRequestURI().getRawQuery();
		queries.add(exchange.getRequestURI().getPath() + "?" + query);
		String since = null;
		boolean wrapped = exchange.getRequestURI().getPath().endsWith("/wrapped");
		for (String pair : query != null ? query.split("&") : new String[0])
		{
			if (pair.startsWith("lastUpdate.gt=") || pair.startsWith("changedSince=")) since = URLDecoder.decode(pair.substring(pair.indexOf('=') + 1), StandardCharsets.UTF_8);
		}
		StringBuilder items = new StringBuilder();
		for (String resource : resources)
		{
			String time = MAPPER.readTree(resource).path("lastUpdate").asText();
			if (since != null && OffsetDateTime.parse(time).toInstant().compareTo(Instant.parse(since)) <= 0) continue;
			if (items.length() > 0) items.append(',');
			items.append(resource);
		}
		int code = broken ? 500 : 200;
		String body = broken ? "{\"code\":\"500\",\"reason\":\"down\"}" : wrapped ? "{\"data\":{\"items\":[" + items + "]}}" : "[" + items + "]";
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		exchange.sendResponseHeaders(code, bytes.length);
		try (OutputStream out = exchange.getResponseBody())
		{
			out.write(bytes);
		}
		exchange.close();
	}

	private static ConnectorCall instanceCall(AgentConfig.Profile profile, String uri)
	{
		Map<String, String> values = new LinkedHashMap<>();
		for (AgentConfig.Parameter parameter : profile.connector().parameters())
		{
			values.put(parameter.property(), parameter.value());
		}
		return new ConnectorCall(profile.interfaceId(), "poll", null, "GetEntryList", uri, values, Set.of(), Map.of(), Map.of(), null, null,
				Duration.ofSeconds(5), null, null);
	}

	private AgentConfig config(String connector, String settings, boolean polled)
	{
		List<AgentConfig.Message> messages = new ArrayList<>();
		messages.add(new AgentConfig.Message("m1", "TT_CHANGED", "UpdateEntry", "async", "inbound", "incident", "update", null, "true()", null, null,
				201, null, 1, null, null, polled ? settings : null, null, List.of(), List.of(), List.of()));
		// a synchronous or outbound message never polls
		messages.add(new AgentConfig.Message("m2", "TT_LOOKUP", "GetEntry", "sync", "inbound", "incident", null, null, "true()", null, null, null,
				null, 2, null, null, settings, null, List.of(), List.of(), List.of()));
		messages.add(new AgentConfig.Message("m3", "TT_CREATE", "CreateEntry", "async", "outbound", null, null, null, null, null, null, null, null,
				3, null, "troubleTicket", settings, null, List.of(), List.of(), List.of()));
		AgentConfig.ConnectorInstance instance = new AgentConfig.ConnectorInstance("ci-1", "TT", connector, "both", null, null, null, 1,
				List.of(new AgentConfig.Parameter("outbound.scheme", "string", "call", "http"),
						new AgentConfig.Parameter("outbound.host", "string", "call", "127.0.0.1"),
						new AgentConfig.Parameter("outbound.port", "integer", "call", String.valueOf(server.getAddress().getPort())),
						new AgentConfig.Parameter("outbound.path", "string", "call", "/tmf-api/troubleTicket/v4")), null);
		AgentConfig.Profile profile = new AgentConfig.Profile("p1", "tmf_tt", "TT", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, null, null, null, null, null, null, List.of(), 1, instance, messages);
		return new AgentConfig("karaf.dc1", "a1", "v1", Instant.now(), Map.of("tmf_tt", profile), Map.of());
	}

	private AgentConfig tmf()
	{
		return config("tmf", "{\"poll.interval\":\"5m\",\"poll.path\":\"troubleTicket\"}", true);
	}

	private static String ticket(String id, String lastUpdate)
	{
		return "{\"id\":\"" + id + "\",\"status\":\"inProgress\",\"lastUpdate\":\"" + lastUpdate + "\"}";
	}

	@Test
	void onlyAsynchronousInboundMessagesArePolled()
	{
		Map<String, Long> polled = poller.load(tmf());
		assertEquals(Map.of(KEY, 300000L), polled);
		Map<String, Long> fast = poller.load(config("tmf", "{\"poll.interval\":\"1s\",\"poll.path\":\"troubleTicket\"}", true));
		assertEquals(PollService.MIN_INTERVAL_MS, fast.get(KEY));
	}

	@Test
	void firstPollStartsFromNowThenDeliversTheChangesInTimeOrder() throws Exception
	{
		resources.add(ticket("old", "2026-12-11T09:00:00Z"));
		poller.load(tmf());
		assertEquals(0, poller.poll(KEY));
		assertTrue(queries.isEmpty());
		assertEquals(START, store.get(KEY));

		resources.add(ticket("t2", "2026-12-11T10:05:00Z"));
		resources.add(ticket("t1", "2026-12-11T10:01:00+00:00"));
		assertEquals(2, poller.poll(KEY));
		assertEquals(List.of("tmf_tt.TT_CHANGED:t1", "tmf_tt.TT_CHANGED:t2"), delivered);
		assertEquals("2026-12-11T10:05:00Z", store.get(KEY));
		assertTrue(queries.get(0).startsWith("/tmf-api/troubleTicket/v4/troubleTicket?lastUpdate.gt=2026-12-11T10%3A00%3A00Z"), queries.get(0));
		assertTrue(queries.get(0).contains("limit=100"), queries.get(0));

		// nothing new: the watermark stays
		assertEquals(0, poller.poll(KEY));
		assertEquals("2026-12-11T10:05:00Z", store.get(KEY));
	}

	@Test
	void failedDeliveryKeepsTheIncompleteTimes()
	{
		store.put(KEY, START);
		resources.add(ticket("a", "2026-12-11T10:01:00Z"));
		resources.add(ticket("b", "2026-12-11T10:02:00Z"));
		resources.add(ticket("c", "2026-12-11T10:02:00Z"));
		resources.add(ticket("d", "2026-12-11T10:03:00Z"));
		poller.load(tmf());
		failOn = "c";
		assertEquals(2, poller.poll(KEY));
		// b and c share their time: the watermark stays before it, b comes again
		assertEquals("2026-12-11T10:01:00Z", store.get(KEY));

		failOn = null;
		delivered.clear();
		assertEquals(3, poller.poll(KEY));
		assertEquals(List.of("tmf_tt.TT_CHANGED:b", "tmf_tt.TT_CHANGED:c", "tmf_tt.TT_CHANGED:d"), delivered);
		assertEquals("2026-12-11T10:03:00Z", store.get(KEY));
	}

	@Test
	void connectorLearnsTheOutcomeOfEachItem()
	{
		store.put(KEY, START);
		resources.add(ticket("a", "2026-12-11T10:01:00Z"));
		resources.add(ticket("b", "2026-12-11T10:02:00Z"));
		resources.add(ticket("c", "2026-12-11T10:03:00Z"));
		poller.load(tmf());
		refuseOn = "b";
		assertEquals(1, poller.poll(KEY));
		// refused for good: told, the poll stops there
		assertEquals(List.of("a:accepted", "b:refused"), outcomes);

		outcomes.clear();
		refuseOn = null;
		failOn = "c";
		poller.poll(KEY);
		// a transient failure is not told: the item comes again
		assertEquals(List.of("b:accepted"), outcomes);
	}

	@Test
	void failedReadKeepsTheWatermark()
	{
		store.put(KEY, START);
		poller.load(tmf());
		broken = true;
		ConnectorException e = assertThrows(ConnectorException.class, () -> poller.poll(KEY));
		assertEquals("CIF-502", e.getCode());
		assertEquals(START, store.get(KEY));
		assertTrue(delivered.isEmpty());
	}

	@Test
	void httpConnectorWithItsOwnFilterAndItemsPath()
	{
		store.put(KEY, START);
		resources.add(ticket("h1", "2026-12-11T10:10:00Z"));
		poller.load(config("http", "{\"poll.interval\":\"1m\",\"poll.path\":\"wrapped\",\"poll.filter\":\"changedSince={since}\","
				+ "\"paging.itemsPath\":\"data.items\"}", true));
		assertEquals(1, poller.poll(KEY));
		assertTrue(queries.get(0).equals("/tmf-api/troubleTicket/v4/wrapped?changedSince=2026-12-11T10%3A00%3A00Z"), queries.get(0));
		assertEquals("2026-12-11T10:10:00Z", store.get(KEY));
	}

	@Test
	void itemWithoutTimeIsRefused()
	{
		store.put(KEY, START);
		resources.add("{\"id\":\"x\",\"lastUpdate\":\"2026-12-11T10:10:00Z\"}");
		poller.load(config("tmf", "{\"poll.interval\":\"5m\",\"poll.path\":\"troubleTicket\",\"poll.timeField\":\"statusChangeDate\"}", true));
		ConnectorException e = assertThrows(ConnectorException.class, () -> poller.poll(KEY));
		assertEquals("CIF-400", e.getCode());
		assertTrue(delivered.isEmpty());
	}

	@Test
	void messageNoLongerPolledLosesItsWatermark() throws IOException
	{
		poller.load(tmf());
		poller.poll(KEY);
		assertEquals(START, store.get(KEY));
		PollStore reopened = new PollStore(dir.resolve("poll"));
		assertEquals(1, reopened.open());

		poller.load(config("tmf", null, false));
		assertNull(store.get(KEY));
		assertEquals(0, new PollStore(dir.resolve("poll")).open());
	}
}

package com.acn.pontis.channels.inbound;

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

import com.acn.pontis.api.control.Management;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.api.model.Header;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.Clients;
import com.acn.pontis.runtime.security.InboundAuthenticator;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.acn.pontis.runtime.security.TokenService;
import com.acn.pontis.runtime.transform.TransformEngine;
import com.acn.pontis.services.platform.PlatformClient;
import com.acn.pontis.services.platform.ServiceNowService;
import com.acn.pontis.services.platform.TestServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class InboundServiceTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String ECC = "/api/now/table/ecc_queue";
	private static final String SYNC = "/api/x_1234_acn_cif/v1/sync/LOOKUP_TICKET";
	private static final String UPLOAD = "/api/now/attachment/file";
	private static final String ATTACHMENT = "abcdefabcdefabcdefabcdefabcdef01";
	private static final String TARGET = "fedcba9876543210fedcba9876543210";

	@TempDir
	Path dir;

	private TestServer server;
	private ServiceNowService service;
	private InboundService inbound;
	private InboundStore store;

	@BeforeEach
	void start() throws IOException
	{
		server = new TestServer();
		LocalSecretStore secrets = new LocalSecretStore();
		secrets.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		secrets.set(PontisConfig.SN_PASSWORD, "pw-of-pontis".toCharArray(), "test");
		secrets.set("pipeline.inbound.password", "Pipe-Client-77".toCharArray(), "test");

		Map<String, String> map = new HashMap<>();
		map.put(PontisConfig.SN_INSTANCE_URL, server.url().toString());
		map.put(PontisConfig.SN_AUTH_TYPE, "BASIC");
		map.put(PontisConfig.SN_USERNAME, "pontis.karaf.dc1");
		map.put(PontisConfig.SN_AGENT, "karaf.dc1");
		map.put(PontisConfig.NODE_ID, "pontis-dc1-01");
		map.put(PontisConfig.PLATFORM_SCOPE, "x_1234_acn_cif");
		PontisConfig config = new PontisConfig(map);
		service = ServiceNowService.connect(config, new SecretResolver(secrets));

		List<AgentConfig.Attribute> eventAttributes = List.of(
				new AgentConfig.Attribute("inbound", "pipelineRunId", "string", true, true, false, null),
				new AgentConfig.Attribute("inbound", "state", "integer", false, false, false, null));
		AgentConfig.Message event = new AgentConfig.Message("m1", "PIPELINE_STATUS_EVENT", "UpdateEntry", "async", "inbound", "sc_req_item",
				"update", null, "/fn:map/fn:string[@key='eventType'] = 'PipelineStatus'", "/fn:map/fn:string[@key='eventId']",
				"/fn:map/fn:string[@key='eventTime']", 201, null, 2, null, null, null, null, eventAttributes, List.of(), List.of());
		AgentConfig.Message lookup = new AgentConfig.Message("m2", "LOOKUP_TICKET", "GetEntry", "sync", "inbound", "incident", null, null,
				"/fn:map/fn:string[@key='query'] = 'ticket'", null, null, null, null, 1, 3000, null, "{\"attachments.mode\":\"base64\"}", null,
				List.of(new AgentConfig.Attribute("inbound_response", "incidentNumber", "string", false, false, false, null)),
				List.of(new AgentConfig.Transformation("fault", "FAULT", "jsonata", 1, 1, "{\"faultCode\": $lookup($, 'error.code')}")), List.of());
		AgentConfig.Message outbound = new AgentConfig.Message("m3", "CREATE_VM", "CreateEntry", "async", "outbound", null, null, null,
				"true()", null, null, null, null, 0, null, null, null, null, List.of(), List.of(), List.of());
		AgentConfig.ConnectorInstance connector = new AgentConfig.ConnectorInstance("c1", "pipeline", "http", "both", null, null, null, 1,
				List.of(new AgentConfig.Parameter("inbound.authType", "string", "call", "basic"),
						new AgentConfig.Parameter("inbound.username", "string", "call", "pipeline-client"),
						new AgentConfig.Parameter("inbound.password", "secret", "call", "karaf:pipeline.inbound.password")), null);
		AgentConfig.Profile pipeline = new AgentConfig.Profile("p1", "pipeline", "Pipeline", "development", null, "activemq", false,
				AgentConfig.SecurityLevel.STANDARD, null, null, null, null, null, 1, List.of("pdf", "txt"), 2, connector, List.of(outbound, lookup, event));
		AgentConfig loaded = new AgentConfig("karaf.dc1", "a1", "v1", Instant.now(), Map.of("pipeline", pipeline), Map.of());

		Clients clients = new Clients(() -> config, () -> loaded, secrets);
		TokenService tokens = new TokenService(() -> Duration.ofMinutes(15), () -> Duration.ofHours(24), clients::fingerprint, Clock.systemUTC());
		store = new InboundStore(dir.resolve("inbound"), () -> Duration.ofDays(7), Clock.systemUTC());
		store.open();
		inbound = new InboundService(() -> config, () -> loaded, () -> new PlatformClient(service, "karaf.dc1", "pontis-dc1-01"),
				new InboundAuthenticator(clients, tokens), clients, new TransformEngine(Duration.ofSeconds(2)), store, Clock.systemUTC());

		server.on(ECC, r -> TestServer.Reply.json(201, "{\"result\":{\"sys_id\":\"0123456789abcdef0123456789abcdef\"}}"));
		server.on(ECC + "/0123456789abcdef0123456789abcdef", r -> TestServer.Reply.json(200, "{\"result\":{\"sys_id\":\"0123456789abcdef0123456789abcdef\"}}"));
		server.on(UPLOAD, r -> TestServer.Reply.json(201, "{\"result\":{\"sys_id\":\"" + ATTACHMENT + "\"}}"));
	}

	@AfterEach
	void stop()
	{
		inbound.close();
		service.close();
		server.close();
	}

	private Management.Reply post(String path, String body, String password)
	{
		Map<String, String> headers = new HashMap<>();
		headers.put("Content-Type", "application/json");
		headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString(("pipeline-client:" + password).getBytes(StandardCharsets.UTF_8)));
		return inbound.handle(new Management.Request("POST", path, headers, body.getBytes(StandardCharsets.UTF_8), null));
	}

	private static String event(String id, String time, String run)
	{
		return "{\"eventType\":\"PipelineStatus\",\"eventId\":\"" + id + "\",\"eventTime\":\"" + time + "\",\"pipelineRunId\":\"" + run
				+ "\",\"state\":\"3\"}";
	}

	private static JsonNode json(Management.Reply reply) throws IOException
	{
		return MAPPER.readTree(reply.body());
	}

	@Test
	void asyncEventDeliveredOnceAndInOrder() throws IOException
	{
		Management.Reply first = post("/receive/pipeline", event("e-1", "2026-12-11T10:00:00Z", "run-88213"), "Pipe-Client-77");
		assertEquals(201, first.status());
		String correlationId = json(first).path("correlationId").asText();
		assertTrue(CorrelationIds.PATTERN.matcher(correlationId).matches(), correlationId);
		assertEquals("accepted", json(first).path("status").asText());
		assertEquals(correlationId, first.headers().get("X-Correlation-ID"));

		assertEquals(1, server.requests(ECC).size());
		JsonNode record = MAPPER.readTree(server.requests(ECC).get(0).bodyText());
		assertEquals("karaf.dc1", record.path("agent").asText());
		assertEquals("CIF_IN", record.path("topic").asText());
		assertEquals("input", record.path("queue").asText());
		assertEquals("PIPELINE_STATUS_EVENT", record.path("name").asText());
		assertEquals(correlationId, record.path("source").asText());
		Envelope envelope = EnvelopeCodec.parse(record.path("payload").asText());
		assertEquals(correlationId, envelope.header().correlationId());
		assertEquals("async", envelope.header().execution().code());
		assertEquals("sc_req_item", envelope.header().source().table());
		assertEquals("pipeline-client", envelope.header().requestedBy());
		assertEquals("run-88213", envelope.attributes().get("pipelineRunId"));
		assertEquals(3L, envelope.attributes().get("state"));

		Management.Reply duplicate = post("/receive/pipeline", event("e-1", "2026-12-11T10:00:00Z", "run-88213"), "Pipe-Client-77");
		assertEquals(201, duplicate.status());
		assertEquals("duplicate", json(duplicate).path("status").asText());

		Management.Reply older = post("/receive/pipeline", event("e-0", "2026-12-11T09:59:00Z", "run-88213"), "Pipe-Client-77");
		assertEquals("outdated", json(older).path("status").asText());
		Management.Reply otherRecord = post("/receive/pipeline", event("e-2", "2026-12-11T09:00:00Z", "run-1"), "Pipe-Client-77");
		assertEquals("accepted", json(otherRecord).path("status").asText());
		Management.Reply newer = post("/receive/pipeline", event("e-3", "2026-12-11T10:05:00+01:00", "run-88213"), "Pipe-Client-77");
		assertEquals("outdated", json(newer).path("status").asText(), "09:05Z is older than 10:00Z");
		Management.Reply latest = post("/receive/pipeline", event("e-4", "2026-12-11T10:01:00Z", "run-88213"), "Pipe-Client-77");
		assertEquals("accepted", json(latest).path("status").asText());

		assertEquals(3, server.requests(ECC).size());
	}

	@Test
	void polledItemDeliveredLikeAnEvent() throws IOException
	{
		assertEquals("accepted", inbound.deliver("pipeline", "PIPELINE_STATUS_EVENT", event("e-1", "2026-12-11T10:00:00Z", "run-88213")));
		assertEquals("duplicate", inbound.deliver("pipeline", "PIPELINE_STATUS_EVENT", event("e-1", "2026-12-11T10:00:00Z", "run-88213")));
		assertEquals("outdated", inbound.deliver("pipeline", "PIPELINE_STATUS_EVENT", event("e-0", "2026-12-11T09:00:00Z", "run-88213")));
		assertEquals(1, server.requests(ECC).size());
		Envelope envelope = EnvelopeCodec.parse(MAPPER.readTree(server.requests(ECC).get(0).bodyText()).path("payload").asText());
		assertEquals("poll", envelope.header().requestedBy());
		assertEquals("run-88213", envelope.attributes().get("pipelineRunId"));

		// only the asynchronous inbound messages of an active profile
		assertEquals(PlatformException.Code.CIF_404, assertThrows(PlatformException.class,
				() -> inbound.deliver("pipeline", "LOOKUP_TICKET", "{}")).getCode());
		assertEquals(PlatformException.Code.CIF_404, assertThrows(PlatformException.class,
				() -> inbound.deliver("pipeline", "CREATE_VM", "{}")).getCode());
		assertEquals(PlatformException.Code.CIF_404, assertThrows(PlatformException.class,
				() -> inbound.deliver("other", "PIPELINE_STATUS_EVENT", "{}")).getCode());
	}

	@Test
	void refusedCalls() throws IOException
	{
		Management.Reply wrong = post("/receive/pipeline", event("e-1", "2026-12-11T10:00:00Z", "r"), "wrong");
		assertEquals(401, wrong.status());
		assertEquals("Basic realm=\"pontis\"", wrong.headers().get("WWW-Authenticate"));

		assertEquals(404, post("/receive/unknown", "{}", "Pipe-Client-77").status());
		assertEquals(404, post("/receive/Bad-Id", "{}", "Pipe-Client-77").status());

		Management.Reply none = post("/receive/pipeline", "{\"eventType\":\"Other\"}", "Pipe-Client-77");
		assertEquals(404, none.status());
		assertEquals("message", json(none).path("error").path("reason").asText());

		assertEquals(400, post("/receive/pipeline", "not json", "Pipe-Client-77").status());

		// the outbound message (rule true()) is never identified
		assertEquals(0, server.requests(ECC).size());
	}

	@Test
	void failedDeliveryCanBeSentAgain() throws IOException
	{
		String missing = "{\"eventType\":\"PipelineStatus\",\"eventId\":\"e-9\",\"eventTime\":\"2026-12-11T10:00:00Z\"}";
		Management.Reply invalid = post("/receive/pipeline", missing, "Pipe-Client-77");
		assertEquals(400, invalid.status());
		assertEquals("attributes", json(invalid).path("error").path("reason").asText());

		server.on(ECC, r -> TestServer.Reply.json(500, "{\"error\":{\"message\":\"down\"}}"));
		Management.Reply down = post("/receive/pipeline", event("e-9", "2026-12-11T10:00:00Z", "run-9"), "Pipe-Client-77");
		assertTrue(down.status() >= 500, "status " + down.status());

		server.on(ECC, r -> TestServer.Reply.json(201, "{\"result\":{\"sys_id\":\"0123456789abcdef0123456789abcdef\"}}"));
		Management.Reply again = post("/receive/pipeline", event("e-9", "2026-12-11T10:00:00Z", "run-9"), "Pipe-Client-77");
		assertEquals(201, again.status());
		assertEquals("accepted", json(again).path("status").asText());
	}

	@Test
	void syncAnsweredByPlatform() throws IOException
	{
		server.on(SYNC, r ->
		{
			Envelope request = EnvelopeCodec.parse(r.bodyText());
			return TestServer.Reply.json(200, EnvelopeCodec.write(request.success(Map.of("incidentNumber", "INC0010001"))));
		});
		Management.Reply reply = post("/receive/pipeline", "{\"query\":\"ticket\",\"ticketId\":\"T-1\"}", "Pipe-Client-77");
		assertEquals(200, reply.status(), reply.body());
		assertEquals("INC0010001", json(reply).path("incidentNumber").asText());

		Envelope sent = EnvelopeCodec.parse(server.requests(SYNC).get(0).bodyText());
		assertEquals("sync", sent.header().execution().code());
		assertEquals("T-1", sent.attributes().get("ticketId"));
		assertEquals(sent.header().correlationId(), server.requests(SYNC).get(0).header("X-Correlation-ID"));
		assertEquals(0, server.requests(ECC).size());

		// an error of CIF goes through the FAULT transformation, with the HTTP status of the CIF error code
		server.on(SYNC, r -> TestServer.Reply.json(404, "{\"error\":{\"code\":\"CIF-404\",\"reason\":\"record\",\"message\":\"not found\"}}"));
		Management.Reply fault = post("/receive/pipeline", "{\"query\":\"ticket\",\"ticketId\":\"T-2\"}", "Pipe-Client-77");
		assertEquals(404, fault.status());
		assertEquals("CIF-404", json(fault).path("faultCode").asText());

		// without FAULT transformation: canonical error, without the internal context of the call to the instance
		server.on(ECC, r -> TestServer.Reply.json(503, "{\"error\":{\"code\":\"CIF-503\",\"message\":\"maintenance\"}}"));
		Management.Reply busy = post("/receive/pipeline", event("e-7", "2026-12-11T10:00:00Z", "run-7"), "Pipe-Client-77");
		assertEquals(503, busy.status());
		assertEquals("maintenance", json(busy).path("error").path("message").asText());
		assertEquals("30", busy.headers().get("Retry-After"));

		server.on(SYNC, r -> TestServer.Reply.json(200, "{}").delayed(4000));
		Management.Reply late = post("/receive/pipeline", "{\"query\":\"ticket\",\"ticketId\":\"T-3\"}", "Pipe-Client-77");
		assertEquals(504, late.status());
	}

	@Test
	void soapCallerGetsEmptyAcknowledgement()
	{
		Map<String, String> headers = new HashMap<>();
		headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString("pipeline-client:Pipe-Client-77".getBytes(StandardCharsets.UTF_8)));
		String soap = "<soap:Envelope xmlns:soap=\"http://schemas.xmlsoap.org/soap/envelope/\"><soap:Body><x/></soap:Body></soap:Envelope>";
		Management.Reply reply = inbound.handle(new Management.Request("POST", "/receive/pipeline", headers,
				soap.getBytes(StandardCharsets.UTF_8), null));
		// no inbound message of the profile identifies this SOAP call
		assertEquals(404, reply.status());
	}

	@Test
	void correlationIdsAndStore() throws IOException
	{
		Clock clock = Clock.fixed(Instant.parse("2026-12-11T10:00:00Z"), ZoneOffset.UTC);
		String id = CorrelationIds.generate(clock);
		assertTrue(id.startsWith("PNT-2026-"));
		assertNotEquals(id, CorrelationIds.generate(clock));

		assertTrue(InboundStore.compare("2026-12-11T10:00:00Z", "2026-12-11T10:30:00+01:00") > 0);
		assertTrue(InboundStore.compare("9", "10") < 0);
		assertTrue(InboundStore.compare("b", "a") > 0);

		assertTrue(store.reserve("pipeline|e-1"));
		assertFalse(store.reserve("pipeline|e-1"));
		store.commit("pipeline|e-1", "pipeline|sc_req_item|run-1", "2026-12-11T10:00:00Z");
		InboundStore reopened = new InboundStore(dir.resolve("inbound"), () -> Duration.ofDays(7), Clock.systemUTC());
		assertEquals(2, reopened.open());
		assertFalse(reopened.reserve("pipeline|e-1"));
		assertTrue(reopened.outdated("pipeline|sc_req_item|run-1", "2026-12-11T09:00:00Z"));
		assertFalse(reopened.outdated("pipeline|sc_req_item|run-1", "2026-12-11T10:00:00Z"));

		InboundStore later = new InboundStore(dir.resolve("inbound"), () -> Duration.ofDays(7),
				Clock.fixed(Instant.now().plus(Duration.ofDays(8)), ZoneOffset.UTC));
		assertEquals(0, later.open());
	}

	private Management.Reply multipart(String fileName, byte[] content)
	{
		String boundary = "----pontis42";
		String head = "--" + boundary + "\r\nContent-Disposition: form-data; name=\"payload\"\r\nContent-Type: application/json\r\n\r\n"
				+ event("e-50", "2026-12-11T10:00:00Z", "run-50") + "\r\n--" + boundary + "\r\nContent-Disposition: form-data; name=\"file\"; filename=\""
				+ fileName + "\"\r\nContent-Type: application/pdf\r\n\r\n";
		byte[] tail = ("\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8);
		byte[] start = head.getBytes(StandardCharsets.UTF_8);
		byte[] body = new byte[start.length + content.length + tail.length];
		System.arraycopy(start, 0, body, 0, start.length);
		System.arraycopy(content, 0, body, start.length, content.length);
		System.arraycopy(tail, 0, body, start.length + content.length, tail.length);

		Map<String, String> headers = new HashMap<>();
		headers.put("Content-Type", "multipart/form-data; boundary=" + boundary);
		headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString("pipeline-client:Pipe-Client-77".getBytes(StandardCharsets.UTF_8)));
		return inbound.handle(new Management.Request("POST", "/receive/pipeline", headers, body, null));
	}

	@Test
	void asyncFilesAttachedToTheEccRecord() throws Exception
	{
		byte[] pdf = "%PDF-1.7 quote\r\n--not a boundary".getBytes(StandardCharsets.UTF_8);
		Management.Reply reply = multipart("C:\\docs\\quote.pdf", pdf);
		assertEquals(201, reply.status(), reply.body());

		JsonNode inserted = MAPPER.readTree(server.requests(ECC).get(0).bodyText());
		assertEquals("processing", inserted.path("state").asText());
		TestServer.Request upload = server.requests(UPLOAD).get(0);
		assertTrue(upload.rawQuery().contains("table_name=ecc_queue"), upload.rawQuery());
		assertTrue(upload.rawQuery().contains("table_sys_id=0123456789abcdef0123456789abcdef"));
		assertTrue(upload.rawQuery().contains("file_name=quote.pdf"), upload.rawQuery());
		assertArrayEquals(pdf, upload.body());

		JsonNode ready = MAPPER.readTree(server.requests(ECC + "/0123456789abcdef0123456789abcdef").get(0).bodyText());
		assertEquals("ready", ready.path("state").asText());
		Envelope envelope = EnvelopeCodec.parse(ready.path("payload").asText());
		assertEquals(1, envelope.attachments().size());
		assertEquals("quote.pdf", envelope.attachments().get(0).name());
		assertEquals(ATTACHMENT, envelope.attachments().get(0).ref());
		assertEquals(pdf.length, envelope.attachments().get(0).size());
		assertEquals("run-50", envelope.attributes().get("pipelineRunId"));

		Management.Reply refused = multipart("tool.exe", pdf);
		assertEquals(413, refused.status());
		assertEquals(1, server.requests(ECC).size());
		Management.Reply large = multipart("big.pdf", new byte[1048577]);
		assertEquals(413, large.status());
	}

	@Test
	void syncBase64FilesUploadedToTheTarget() throws Exception
	{
		server.on(SYNC, r ->
		{
			Envelope request = EnvelopeCodec.parse(r.bodyText());
			Header h = request.header();
			Header answer = new Header(h.contractVersion(), h.correlationId(), h.profile(), h.message(),
					h.messageType(), h.execution(), h.profileVersion(), new Header.Source("incident", TARGET, "INC0010002"),
					h.requestedBy(), h.timestamp(), 0);
			return TestServer.Reply.json(200, EnvelopeCodec.write(new Envelope(answer, Map.of("incidentNumber", "INC0010002"),
					Envelope.Status.SUCCESS, null, null)));
		});
		String note = Base64.getEncoder().encodeToString("hello".getBytes(StandardCharsets.UTF_8));
		Management.Reply reply = post("/receive/pipeline", "{\"query\":\"ticket\",\"ticketId\":\"T-5\",\"attachments\":[{\"name\":\"note.txt\","
				+ "\"contentType\":\"text/plain\",\"content\":\"" + note + "\"}]}", "Pipe-Client-77");
		assertEquals(200, reply.status(), reply.body());

		Envelope sent = EnvelopeCodec.parse(server.requests(SYNC).get(0).bodyText());
		assertEquals("pending", sent.attachments().get(0).ref());
		assertEquals(5, sent.attachments().get(0).size());
		assertFalse(sent.attributes().keySet().stream().anyMatch(name -> name.startsWith("attachments")), sent.attributes().toString());
		TestServer.Request upload = server.requests(UPLOAD).get(0);
		assertTrue(upload.rawQuery().contains("table_name=incident") && upload.rawQuery().contains("table_sys_id=" + TARGET), upload.rawQuery());
		assertEquals("hello", upload.bodyText());

		// an answer without target record: the files cannot be delivered
		server.on(SYNC, r -> TestServer.Reply.json(200, EnvelopeCodec.write(EnvelopeCodec.parse(r.bodyText()).success(Map.of()))));
		assertEquals(502, post("/receive/pipeline", "{\"query\":\"ticket\",\"ticketId\":\"T-6\",\"attachments\":[{\"name\":\"n.txt\",\"content\":\""
				+ note + "\"}]}", "Pipe-Client-77").status());
	}
}

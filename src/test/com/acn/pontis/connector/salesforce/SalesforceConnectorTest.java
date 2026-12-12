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
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class SalesforceConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String DATA = "/services/data/v62.0";

	@TempDir
	Path dir;

	private HttpServer server;
	private HttpConnector http;
	private SalesforceConnector connector;
	private KeyPair key;
	private final List<String> requests = new CopyOnWriteArrayList<>();
	private volatile int jobPolls;

	@BeforeEach
	void start() throws Exception
	{
		KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
		generator.initialize(2048);
		key = generator.generateKeyPair();
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.start();
		http = new HttpConnector("1", () -> dir, alias -> null, Clock.systemUTC());
		connector = new SalesforceConnector(http, "1.0.1");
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
		String path = exchange.getRequestURI().getRawPath();
		String query = exchange.getRequestURI().getRawQuery();
		String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
		String auth = String.valueOf(exchange.getRequestHeaders().getFirst("Authorization"));
		requests.add(method + " " + path + (query != null ? "?" + URLDecoder.decode(query, StandardCharsets.UTF_8) : "") + " " + body);
		int status = 200;
		String answer = "{}";
		String type = "application/json";
		if (path.equals("/services/oauth2/token"))
		{
			answer = token(body) ? "{\"access_token\":\"00Dtoken\",\"instance_url\":\"x\",\"token_type\":\"Bearer\"}" : "{\"error\":\"invalid_grant\"}";
			status = answer.contains("access_token") ? 200 : 400;
		}
		else if (!"Bearer 00Dtoken".equals(auth)) { status = 401; answer = "[{\"errorCode\":\"INVALID_SESSION_ID\"}]"; }
		else if (path.equals(DATA + "/limits")) answer = "{\"DailyApiRequests\":{\"Max\":15000,\"Remaining\":14990}}";
		else if (path.equals(DATA + "/sobjects/Case") && "POST".equals(method))
		{
			if (body.contains("dup")) { status = 400; answer = "[{\"errorCode\":\"DUPLICATE_VALUE\",\"message\":\"duplicate value found\"}]"; }
			else { status = 201; answer = "{\"id\":\"5000X00000AbCdEQAZ\",\"success\":true,\"errors\":[]}"; }
		}
		else if (path.equals(DATA + "/sobjects/Case/5000X00000AbCdEQAZ") && "PATCH".equals(method)) status = 204;
		else if (path.equals(DATA + "/sobjects/Case/5000X00000AbCdEQAZ") && "GET".equals(method))
		{
			answer = "{\"attributes\":{\"type\":\"Case\"},\"Id\":\"5000X00000AbCdEQAZ\",\"Subject\":\"Printer\"}";
		}
		else if (path.equals(DATA + "/sobjects/Case/Ext_Id__c/INC%2F42") && "PATCH".equals(method)) { status = 201; answer = "{\"id\":\"5000X00000AbCdEQAZ\",\"success\":true}"; }
		else if (path.equals(DATA + "/sobjects/Case/5000X00000NotThere") ) { status = 404; answer = "[{\"errorCode\":\"NOT_FOUND\",\"message\":\"not found\"}]"; }
		else if (path.equals(DATA + "/query"))
		{
			answer = "{\"totalSize\":3,\"done\":false,\"nextRecordsUrl\":\"" + DATA + "/query/01g-2000\",\"records\":[{\"attributes\":{},\"Id\":\"1\"},{\"attributes\":{},\"Id\":\"2\"}]}";
		}
		else if (path.equals(DATA + "/query/01g-2000")) answer = "{\"done\":true,\"records\":[{\"attributes\":{},\"Id\":\"3\",\"Account\":{\"attributes\":{},\"Name\":\"Acme\"}}]}";
		else if (path.equals(DATA + "/composite"))
		{
			answer = "{\"compositeResponse\":[{\"httpStatusCode\":201,\"body\":{\"id\":\"001\"}},{\"httpStatusCode\":400,\"body\":[{\"errorCode\":\"REQUIRED_FIELD_MISSING\",\"message\":\"Name\"}]}]}";
		}
		else if (path.equals("/services/apexrest/Tickets/A%20B")) answer = "{\"ok\":true}";
		else if (path.equals(DATA + "/jobs/ingest") && "POST".equals(method)) answer = "{\"id\":\"7500X00000Job01QAA\",\"state\":\"Open\"}";
		else if (path.equals(DATA + "/jobs/ingest/7500X00000Job01QAA/batches")) status = 201;
		else if (path.equals(DATA + "/jobs/ingest/7500X00000Job01QAA") && "PATCH".equals(method)) answer = "{\"state\":\"UploadComplete\"}";
		else if (path.equals(DATA + "/jobs/ingest/7500X00000Job01QAA"))
		{
			answer = jobPolls++ < 1 ? "{\"id\":\"7500X00000Job01QAA\",\"state\":\"InProgress\"}"
					: "{\"id\":\"7500X00000Job01QAA\",\"state\":\"JobComplete\",\"object\":\"Contact\",\"numberRecordsProcessed\":2,\"numberRecordsFailed\":1}";
		}
		else if (path.equals(DATA + "/jobs/ingest/7500X00000Job01QAA/failedResults/"))
		{
			type = "text/csv";
			answer = "\"sf__Id\",\"sf__Error\",LastName\n\"\",\"REQUIRED_FIELD_MISSING:Required fields are missing: [LastName]\",\n";
		}
		else if (path.equals(DATA + "/jobs/query") && "POST".equals(method)) answer = "{\"id\":\"7500X00000Job02QAA\"}";
		else if (path.equals(DATA + "/jobs/query/7500X00000Job02QAA")) answer = "{\"id\":\"7500X00000Job02QAA\",\"state\":\"JobComplete\"}";
		else if (path.equals(DATA + "/jobs/query/7500X00000Job02QAA/results"))
		{
			type = "text/csv";
			boolean second = query != null && query.contains("locator=");
			exchange.getResponseHeaders().add("Sforce-Locator", second ? "null" : "MTAwMDA");
			answer = second ? "Id,Name\n3,\"Three, Inc\"\n" : "Id,Name\n1,One\n2,\"Two \"\"quoted\"\"\"\n";
		}
		else { status = 404; answer = "[{\"errorCode\":\"NOT_FOUND\",\"message\":\"" + path + "\"}]"; }
		byte[] bytes = answer.getBytes(StandardCharsets.UTF_8);
		exchange.getResponseHeaders().add("Content-Type", type);
		exchange.sendResponseHeaders(status, status == 204 ? -1 : bytes.length);
		if (status != 204) exchange.getResponseBody().write(bytes);
		exchange.close();
	}

	/**
	 * The JWT bearer grant: assertion signed with the private key of the connected app, claims as Salesforce wants.
	 */
	private boolean token(String form) throws IOException
	{
		Map<String, String> fields = new LinkedHashMap<>();
		for (String pair : form.split("&"))
		{
			String[] parts = pair.split("=", 2);
			fields.put(URLDecoder.decode(parts[0], StandardCharsets.UTF_8), URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
		}
		if (!"urn:ietf:params:oauth:grant-type:jwt-bearer".equals(fields.get("grant_type"))) return false;
		String[] jwt = fields.get("assertion").split("\\.");
		try
		{
			Signature signature = Signature.getInstance("SHA256withRSA");
			signature.initVerify(key.getPublic());
			signature.update((jwt[0] + "." + jwt[1]).getBytes(StandardCharsets.US_ASCII));
			if (!signature.verify(Base64.getUrlDecoder().decode(jwt[2]))) return false;
		}
		catch (Exception e)
		{
			return false;
		}
		JsonNode claims = MAPPER.readTree(Base64.getUrlDecoder().decode(jwt[1]));
		return "3MVG9-client".equals(claims.path("iss").asText()) && "integration@acme.com".equals(claims.path("sub").asText())
				&& "https://login.salesforce.com".equals(claims.path("aud").asText()) && claims.path("exp").asLong() > System.currentTimeMillis() / 1000;
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("outbound.scheme", "http");
		settings.put("outbound.host", "127.0.0.1");
		settings.put("outbound.port", String.valueOf(server.getAddress().getPort()));
		settings.put("outbound.authType", "oauth2");
		settings.put("outbound.authPath", "/services/oauth2/token");
		settings.put("outbound.oauth.grant", "jwt_bearer");
		settings.put("outbound.username", "3MVG9-client");
		settings.put("outbound.oauth.user", "integration@acme.com");
		settings.put("outbound.oauth.audience", "https://login.salesforce.com");
		settings.put("outbound.oauth.privateKey", "-----BEGIN PRIVATE KEY-----\n" + Base64.getMimeEncoder().encodeToString(key.getPrivate().getEncoded())
				+ "\n-----END PRIVATE KEY-----\n");
		return new ConnectorCall("crm", "CIF-2026-0180001", "CASE", type, null, settings, Set.of("outbound.oauth.privateKey"), messageSettings,
				Map.of(), body, "application/json", Duration.ofSeconds(20), null, null, List.of());
	}

	@Test
	void sobjectsWithJwtBearerToken() throws Exception
	{
		ConnectorResult created = connector.execute(call("CreateEntry", "{\"Subject\":\"Printer\",\"Origin\":\"Web\"}", Map.of("sf.object", "Case")));
		assertTrue(created.success(), String.valueOf(created));
		assertEquals("5000X00000AbCdEQAZ", MAPPER.readTree(created.body()).path("id").asText());

		Map<String, String> byId = Map.of("sf.object", "Case", "sf.id", "{caseId}", "sf.exclude", "caseId", "sf.fields", "Id,Subject");
		ConnectorResult updated = connector.execute(call("UpdateEntry", "{\"caseId\":\"5000X00000AbCdEQAZ\",\"Status\":\"Closed\"}", byId));
		assertTrue(MAPPER.readTree(updated.body()).path("updated").asBoolean());
		assertTrue(requests.stream().anyMatch(r -> r.equals("PATCH " + DATA + "/sobjects/Case/5000X00000AbCdEQAZ {\"Status\":\"Closed\"}")), requests.toString());

		JsonNode record = MAPPER.readTree(connector.execute(call("GetEntry", "{\"caseId\":\"5000X00000AbCdEQAZ\"}", byId)).body());
		assertEquals("Printer", record.path("Subject").asText());
		assertFalse(record.has("attributes"));
		assertEquals("CIF-404", connector.execute(call("GetEntry", "{\"caseId\":\"5000X00000NotThere\"}", byId)).failure().getCode());

		ConnectorResult upserted = connector.execute(call("CreateEntry", "{\"Ext_Id__c\":\"INC/42\",\"Subject\":\"x\"}",
				Map.of("sf.object", "Case", "sf.externalIdField", "Ext_Id__c")));
		assertTrue(MAPPER.readTree(upserted.body()).path("created").asBoolean(), upserted.body());

		assertEquals("CIF-409", connector.execute(call("CreateEntry", "{\"Subject\":\"dup\"}", Map.of("sf.object", "Case"))).failure().getCode());
		assertEquals("CIF-400", assertThrows(ConnectorException.class,
				() -> connector.execute(call("GetEntry", "{\"caseId\":\"x/../../limits\"}", byId))).getCode());
	}

	@Test
	void soqlKeepsValuesAsLiterals() throws Exception
	{
		Map<String, String> query = Map.of("sf.operation", "query", "sf.soql", "SELECT Id FROM Case WHERE Subject = '{subject}' AND Priority = {level}");
		JsonNode records = MAPPER.readTree(connector.execute(call("GetEntryList", "{\"subject\":\"a' OR Name != '\",\"level\":3}", query)).body());
		assertEquals(3, records.size());
		assertEquals("Acme", records.get(2).path("Account").path("Name").asText());
		assertFalse(records.get(0).has("attributes"));
		assertTrue(requests.stream().anyMatch(r -> r.contains("WHERE Subject = 'a\\' OR Name != \\'' AND Priority = 3")), requests.toString());

		assertEquals("CIF-400", assertThrows(ConnectorException.class,
				() -> connector.execute(call("GetEntryList", "{\"subject\":\"x\",\"level\":\"1 OR Id != null\"}", query))).getCode());
		assertEquals("2026-12-11T10:00:00Z", SalesforceConnector.soqlTime("2026-12-11T10:00:00.000+0000"));
		assertEquals("2026-12-11T08:00:00Z", SalesforceConnector.soqlTime("2026-12-11T10:00:00+02:00"));
	}

	@Test
	void pollCompositeAndApex() throws Exception
	{
		Map<String, String> poll = new LinkedHashMap<>();
		poll.put("poll.path", "Case");
		poll.put("sf.soql", "SELECT Id, SystemModstamp FROM Case WHERE SystemModstamp > {since}");
		poll.put(PontisConnector.POLL_SINCE, "2026-12-11T10:00:00.000+0000");
		ConnectorCall base = call("GetEntryList", null, poll);
		ConnectorCall call = new ConnectorCall("crm", "poll", "CASE_CHANGED", "GetEntryList", "Case?lastUpdate.gt=x", base.settings(),
				base.secretSettings(), poll, Map.of(), null, null, base.timeout(), null, null, List.of());
		assertEquals(3, MAPPER.readTree(connector.execute(call).body()).size());
		assertTrue(requests.stream().anyMatch(r -> r.contains("SystemModstamp > 2026-12-11T10:00:00Z")), requests.toString());

		ConnectorResult composite = connector.execute(call("CreateEntry", "{\"allOrNone\":false,\"compositeRequest\":[]}", Map.of("sf.operation", "composite")));
		assertFalse(composite.success());
		assertEquals("CIF-400", composite.failure().getCode());

		ConnectorResult apex = connector.execute(call("GetEntry", "{\"key\":\"A B\"}", Map.of("sf.operation", "apex", "sf.path", "Tickets/{key}")));
		assertTrue(apex.success(), String.valueOf(apex));
	}

	@Test
	void bulkIngestAndQuery() throws Exception
	{
		String records = "{\"records\":[{\"LastName\":\"Doe\",\"Email\":\"j@acme.com\"},{\"Email\":\"x@acme.com\",\"Phone\":null}]}";
		JsonNode job = MAPPER.readTree(connector.execute(call("CreateEntry", records, Map.of("sf.operation", "bulkIngest", "sf.object", "Contact"))).body());
		assertEquals("JobComplete", job.path("state").asText());
		assertEquals(1, job.path("numberRecordsFailed").asInt());
		assertTrue(job.path("failedResults").get(0).path("sf__Error").asText().startsWith("REQUIRED_FIELD_MISSING"));
		assertTrue(requests.stream().anyMatch(r -> r.contains("/batches LastName,Email,Phone\nDoe,j@acme.com,\n,x@acme.com,#N/A\n")), requests.toString());

		JsonNode rows = MAPPER.readTree(connector.execute(call("GetEntryList", "{}", Map.of("sf.operation", "bulkQuery", "sf.soql", "SELECT Id, Name FROM Account"))).body());
		assertEquals(3, rows.size());
		assertEquals("Two \"quoted\"", rows.get(1).path("Name").asText());
		assertEquals("Three, Inc", rows.get(2).path("Name").asText());
	}

	@Test
	void connectivityTest()
	{
		List<TestStep> steps = connector.test(call("Test", null, Map.of()));
		assertEquals("api", steps.get(steps.size() - 1).name());
		assertTrue(steps.stream().noneMatch(step -> TestStep.FAILED.equals(step.status())), steps.toString());
	}
}

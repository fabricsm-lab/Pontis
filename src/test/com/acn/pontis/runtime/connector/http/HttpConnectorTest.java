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
import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class HttpConnectorTest
{
	@TempDir
	Path dir;

	private HttpServer server;
	private final List<Map<String, String>> requests = new CopyOnWriteArrayList<>();
	private final AtomicInteger tokens = new AtomicInteger();
	private volatile int status = 201;
	private volatile String answer = "{\"id\":\"vm-4711\"}";
	private volatile Map<String, String> answerHeaders = Map.of();
	private volatile long delay;
	private volatile int refuseBearer = -1;
	private HttpConnector connector;

	@BeforeEach
	void start() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.start();
		connector = new HttpConnector("1.0.1", () -> dir, alias -> "pipeline.keystore.password".equals(alias) ? "changeit".toCharArray() : null,
				Clock.systemUTC());
	}

	@AfterEach
	void stop()
	{
		connector.close();
		server.stop(0);
	}

	private void handle(HttpExchange exchange) throws IOException
	{
		Map<String, String> request = new LinkedHashMap<>();
		request.put("method", exchange.getRequestMethod());
		request.put("uri", exchange.getRequestURI().toString());
		exchange.getRequestHeaders().forEach((name, values) -> request.put(name.toLowerCase(), values.get(0)));
		try (InputStream in = exchange.getRequestBody())
		{
			request.put("body", new String(in.readAllBytes(), StandardCharsets.UTF_8));
		}
		requests.add(request);

		int code = status;
		String text = answer;
		if (exchange.getRequestURI().getPath().endsWith("/oauth/token"))
		{
			code = 200;
			text = "{\"access_token\":\"tok-" + tokens.incrementAndGet() + "\",\"token_type\":\"Bearer\",\"expires_in\":3600}";
		}
		else if (refuseBearer > 0 && ("Bearer tok-" + refuseBearer).equals(request.get("authorization")))
		{
			code = 401;
		}
		if (delay > 0)
		{
			try
			{
				Thread.sleep(delay);
			}
			catch (InterruptedException e)
			{
				Thread.currentThread().interrupt();
			}
		}
		answerHeaders.forEach((name, value) -> exchange.getResponseHeaders().add(name, value));
		exchange.getResponseHeaders().add("Content-Type", "application/json");
		byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(code, bytes.length == 0 ? -1 : bytes.length);
		try (OutputStream out = exchange.getResponseBody())
		{
			out.write(bytes);
		}
	}

	private ConnectorCall call(Map<String, String> settings, Map<String, String> messageSettings, String type, String uri)
	{
		Map<String, String> all = new LinkedHashMap<>();
		all.put("outbound.scheme", "http");
		all.put("outbound.host", "127.0.0.1");
		all.put("outbound.port", String.valueOf(server.getAddress().getPort()));
		all.put("outbound.path", "/api/v1");
		all.putAll(settings);
		return new ConnectorCall("pipeline", "CIF-2026-0000001", "CREATE_VM", type, uri, all, Set.of("outbound.password"), messageSettings,
				Map.of("X-Correlation-ID", "CIF-2026-0000001"), "{\"name\":\"app-017\"}", "application/json", Duration.ofMillis(800), null, null);
	}

	@Test
	void restCallWithBasicAuthentication()
	{
		ConnectorResult result = connector.execute(call(Map.of("outbound.authType", "basic", "outbound.username", "svc", "outbound.password", "pw"),
				Map.of(), "CreateEntry", "/vms/app%20017"));
		assertTrue(result.success());
		assertEquals(201, result.status());
		assertEquals("{\"id\":\"vm-4711\"}", result.body());

		Map<String, String> request = requests.get(0);
		assertEquals("POST", request.get("method"));
		assertEquals("/api/v1/vms/app%20017", request.get("uri"));
		assertEquals("Basic " + Base64.getEncoder().encodeToString("svc:pw".getBytes(StandardCharsets.UTF_8)), request.get("authorization"));
		assertEquals("CIF-2026-0000001", request.get("x-correlation-id"));
		assertTrue(request.get("content-type").startsWith("application/json"));
		assertEquals("{\"name\":\"app-017\"}", request.get("body"));
	}

	@Test
	void methodsAndApiKeys()
	{
		connector.execute(call(Map.of("outbound.authType", "apikey", "outbound.apiKey.name", "X-Api-Key", "outbound.password", "k1"), Map.of(),
				"GetEntry", "/vms?name=a"));
		connector.execute(call(Map.of("outbound.authType", "apikey", "outbound.apiKey.name", "api_key", "outbound.apiKey.in", "query",
				"outbound.password", "k 2"), Map.of("method", "PUT"), "UpdateEntry", "/vms/1"));
		connector.execute(call(Map.of(), Map.of(), "UpdateEntry", null));

		assertEquals("GET", requests.get(0).get("method"));
		assertEquals("", requests.get(0).get("body"));
		assertEquals("k1", requests.get(0).get("x-api-key"));
		assertEquals("/api/v1/vms?name=a", requests.get(0).get("uri"));
		assertEquals("PUT", requests.get(1).get("method"));
		assertEquals("/api/v1/vms/1?api_key=k%202", requests.get(1).get("uri"));
		assertNull(requests.get(1).get("authorization"));
		assertEquals("PATCH", requests.get(2).get("method"));
		assertEquals("/api/v1", requests.get(2).get("uri"));
	}

	@Test
	void oauth2TokenIsCachedAndRenewedOn401()
	{
		Map<String, String> settings = Map.of("outbound.authType", "oauth2", "outbound.authPath", "/oauth/token", "outbound.username", "client",
				"outbound.password", "secret", "outbound.oauth.scope", "vm.write");
		connector.execute(call(settings, Map.of(), "CreateEntry", "/vms"));
		connector.execute(call(settings, Map.of(), "CreateEntry", "/vms"));
		assertEquals(1, tokens.get());
		Map<String, String> token = requests.get(0);
		assertEquals("grant_type=client_credentials&scope=vm.write", token.get("body"));
		assertEquals("Basic " + Base64.getEncoder().encodeToString("client:secret".getBytes(StandardCharsets.UTF_8)), token.get("authorization"));
		assertEquals("Bearer tok-1", requests.get(1).get("authorization"));

		refuseBearer = 1;
		ConnectorResult result = connector.execute(call(settings, Map.of(), "CreateEntry", "/vms"));
		assertTrue(result.success());
		assertEquals(2, tokens.get());
		assertEquals("Bearer tok-2", requests.get(requests.size() - 1).get("authorization"));
	}

	@Test
	void answersAreMapped()
	{
		status = 429;
		answerHeaders = Map.of("Retry-After", "30");
		ConnectorException limited = assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of(), Map.of(), "CreateEntry", "/vms")));
		assertEquals("CIF-503", limited.getCode());
		assertTrue(limited.isRetryable());
		assertEquals(Duration.ofSeconds(30), limited.getRetryAfter());

		answerHeaders = Map.of();
		status = 504;
		assertEquals("CIF-504", assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of(), Map.of(), "CreateEntry", "/vms"))).getCode());

		status = 404;
		answer = "{\"error\":\"template unknown\"}";
		ConnectorResult notFound = connector.execute(call(Map.of(), Map.of(), "CreateEntry", "/vms"));
		assertFalse(notFound.success());
		assertEquals("{\"error\":\"template unknown\"}", notFound.body());
		assertEquals("CIF-502", notFound.failure().getCode());
		assertFalse(notFound.failure().isRetryable());

		status = 500;
		assertTrue(connector.execute(call(Map.of(), Map.of(), "CreateEntry", "/vms")).failure().isRetryable());

		status = 403;
		ConnectorException forbidden = assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of(), Map.of(), "CreateEntry", "/vms")));
		assertEquals("CIF-403", forbidden.getCode());
		assertFalse(forbidden.isRetryable());
		assertFalse(forbidden.getMessage().contains("template"));
	}

	@Test
	void retryAfterAsDate()
	{
		HttpConnector fixed = new HttpConnector("1", () -> dir, alias -> null, Clock.fixed(Instant.parse("2026-12-10T10:00:00Z"),
				ZoneOffset.UTC));
		assertEquals(Duration.ofSeconds(120), fixed.retryAfter("Thu, 10 Dec 2026 10:02:00 GMT"));
		assertEquals(Duration.ofHours(1), fixed.retryAfter("86400"));
		assertNull(fixed.retryAfter("soon"));
	}

	@Test
	void timeoutsAndConnectionFailures() throws IOException
	{
		delay = 2000;
		ConnectorException slow = assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of(), Map.of(), "CreateEntry", "/vms")));
		assertEquals("CIF-504", slow.getCode());
		assertTrue(slow.isRetryable());
		delay = 0;

		int closed;
		try (ServerSocket socket = new ServerSocket(0))
		{
			closed = socket.getLocalPort();
		}
		ConnectorException refused = assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of("outbound.port", String.valueOf(closed)),
				Map.of(), "CreateEntry", "/vms")));
		assertEquals("CIF-502", refused.getCode());
		assertTrue(refused.isRetryable());

		ConnectorException absolute = assertThrows(ConnectorException.class, () -> connector.execute(call(Map.of(), Map.of(), "CreateEntry",
				"http://elsewhere.example/x")));
		assertEquals("CIF-400", absolute.getCode());
		assertFalse(absolute.isRetryable());
	}

	@Test
	void soapCall()
	{
		status = 200;
		connector.execute(new ConnectorCall("pipeline", "CIF-2026-0000001", "CREATE_VM", "CreateEntry", null, Map.of("outbound.scheme", "http",
				"outbound.host", "127.0.0.1", "outbound.port", String.valueOf(server.getAddress().getPort()), "outbound.path", "/soap"), Set.of(),
				Map.of("soapAction", "urn:createVm"), Map.of(), "<Envelope/>", "application/xml", Duration.ofSeconds(2), null, null));
		Map<String, String> request = requests.get(0);
		assertEquals("POST", request.get("method"));
		assertEquals("\"urn:createVm\"", request.get("soapaction"));
		assertTrue(request.get("content-type").startsWith("text/xml"));
	}

	@Test
	void filesAsMultipartOrBase64() throws IOException
	{
		List<ConnectorFile> list = List.of(new ConnectorFile("quote.pdf", "application/pdf", "%PDF-1.7".getBytes(StandardCharsets.UTF_8), "ab12"));
		Map<String, String> settings = Map.of("outbound.scheme", "http", "outbound.host", "127.0.0.1", "outbound.port",
				String.valueOf(server.getAddress().getPort()));
		connector.execute(new ConnectorCall("pipeline", "CIF-2026-0000001", "CREATE_VM", "CreateEntry", "/docs", settings, Set.of(),
				Map.of("attachments.field", "document"), Map.of("Content-Type", "application/json"), "{\"name\":\"a\"}", "application/json",
				Duration.ofSeconds(2), null, null, list));
		Map<String, String> multipart = requests.get(0);
		assertTrue(multipart.get("content-type").startsWith("multipart/form-data;"), multipart.get("content-type"));
		assertTrue(multipart.get("content-type").contains("charset=UTF-8") && multipart.get("content-type").contains("boundary="), multipart.get("content-type"));
		assertTrue(multipart.get("body").contains("name=\"payload\""), multipart.get("body"));
		assertTrue(multipart.get("body").contains("{\"name\":\"a\"}"), multipart.get("body"));
		assertTrue(multipart.get("body").contains("name=\"document\"; filename=\"quote.pdf\""), multipart.get("body"));
		assertTrue(multipart.get("body").contains("%PDF-1.7"), multipart.get("body"));

		connector.execute(new ConnectorCall("pipeline", "CIF-2026-0000001", "CREATE_VM", "CreateEntry", "/docs", settings, Set.of(),
				Map.of("attachments.mode", "base64", "attachments.path", "ticket.files"), Map.of(), "{\"name\":\"a\"}", "application/json",
				Duration.ofSeconds(2), null, null, list));
		JsonNode body = new ObjectMapper().readTree(requests.get(1).get("body"));
		assertEquals("a", body.path("name").asText());
		JsonNode file = body.path("ticket").path("files").get(0);
		assertEquals("quote.pdf", file.path("name").asText());
		assertEquals("%PDF-1.7", new String(Base64.getDecoder().decode(file.path("content").asText()), StandardCharsets.UTF_8));

		assertThrows(ConnectorException.class, () -> connector.execute(new ConnectorCall("pipeline", "CIF-2026-0000001", "LIST", "GetEntry", "/docs",
				settings, Set.of(), Map.of(), Map.of(), null, null, Duration.ofSeconds(2), null, null, list)));
	}

	@Test
	void httpProxyWithAuthentication() throws IOException
	{
		List<String> proxied = new ArrayList<>();
		HttpServer proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		proxy.createContext("/", exchange ->
		{
			String credentials = exchange.getRequestHeaders().getFirst("Proxy-Authorization");
			if (credentials == null)
			{
				exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"proxy\"");
				exchange.sendResponseHeaders(407, -1);
				exchange.close();
				return;
			}
			proxied.add(exchange.getRequestURI() + " " + credentials);
			byte[] bytes = "{}".getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(200, bytes.length);
			exchange.getResponseBody().write(bytes);
			exchange.close();
		});
		proxy.start();
		try
		{
			ConnectorResult result = connector.execute(call(Map.of("outbound.host", "target.example", "outbound.port", "8080",
					"outbound.proxy.type", "http", "outbound.proxy.host", "127.0.0.1", "outbound.proxy.port", String.valueOf(proxy.getAddress().getPort()),
					"outbound.proxy.username", "pu", "outbound.proxy.password", "pp"), Map.of(), "CreateEntry", "/vms"));
			assertTrue(result.success());
			assertEquals(1, proxied.size());
			assertEquals("http://target.example:8080/api/v1/vms Basic " + Base64.getEncoder().encodeToString("pu:pp".getBytes(StandardCharsets.UTF_8)),
					proxied.get(0));
		}
		finally
		{
			proxy.stop(0);
		}
	}

	@Test
	void mutualTls() throws Exception
	{
		keytool("-genkeypair", "-alias", "server", "-keyalg", "EC", "-dname", "CN=localhost", "-ext", "SAN=ip:127.0.0.1", "-validity", "2",
				"-keystore", dir.resolve("server.p12").toString(), "-storepass", "changeit", "-storetype", "PKCS12");
		keytool("-exportcert", "-rfc", "-alias", "server", "-keystore", dir.resolve("server.p12").toString(), "-storepass", "changeit",
				"-file", dir.resolve("server.pem").toString());
		keytool("-genkeypair", "-alias", "client", "-keyalg", "EC", "-dname", "CN=pontis-pipeline", "-validity", "2",
				"-keystore", dir.resolve("pipeline.p12").toString(), "-storepass", "changeit", "-storetype", "PKCS12");
		keytool("-exportcert", "-alias", "client", "-keystore", dir.resolve("pipeline.p12").toString(), "-storepass", "changeit",
				"-file", dir.resolve("client.cer").toString());
		keytool("-importcert", "-noprompt", "-alias", "client", "-file", dir.resolve("client.cer").toString(),
				"-keystore", dir.resolve("server-trust.p12").toString(), "-storepass", "changeit", "-storetype", "PKCS12");

		HttpsServer https = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		https.setHttpsConfigurator(new HttpsConfigurator(serverTls())
		{
			@Override
			public void configure(HttpsParameters parameters)
			{
				SSLParameters ssl = getSSLContext().getDefaultSSLParameters();
				ssl.setNeedClientAuth(true);
				parameters.setSSLParameters(ssl);
			}
		});
		https.createContext("/", this::handle);
		https.start();
		try
		{
			String pem = Files.readString(dir.resolve("server.pem"));
			Map<String, String> settings = Map.of("outbound.scheme", "https", "outbound.host", "127.0.0.1", "outbound.port",
					String.valueOf(https.getAddress().getPort()));
			ConnectorCall withKey = new ConnectorCall("pipeline", "CIF-2026-0000001", "CREATE_VM", "CreateEntry", "/vms", settings, Set.of(), Map.of(),
					Map.of(), "{}", "application/json", Duration.ofSeconds(3), pem, "client");
			assertTrue(connector.execute(withKey).success());

			ConnectorCall withoutKey = new ConnectorCall("other", "CIF-2026-0000002", "CREATE_VM", "CreateEntry", "/vms", settings, Set.of(), Map.of(),
					Map.of(), "{}", "application/json", Duration.ofSeconds(3), pem, null);
			ConnectorException refused = assertThrows(ConnectorException.class, () -> connector.execute(withoutKey));
			assertTrue(refused.isRetryable());

			ConnectorCall untrusted = new ConnectorCall("third", "CIF-2026-0000003", "CREATE_VM", "CreateEntry", "/vms", settings, Set.of(), Map.of(),
					Map.of(), "{}", "application/json", Duration.ofSeconds(3), null, null);
			assertEquals("tls", assertThrows(ConnectorException.class, () -> connector.execute(untrusted)).getReason());

			ConnectorCall noStore = new ConnectorCall("fourth", "CIF-2026-0000004", "CREATE_VM", "CreateEntry", "/vms", settings, Set.of(), Map.of(),
					Map.of(), "{}", "application/json", Duration.ofSeconds(3), pem, "client");
			assertEquals("CIF-424", assertThrows(ConnectorException.class, () -> connector.execute(noStore)).getCode());
		}
		finally
		{
			https.stop(0);
		}
	}

	private SSLContext serverTls() throws Exception
	{
		KeyStore keys = KeyStore.getInstance(dir.resolve("server.p12").toFile(), "changeit".toCharArray());
		KeyManagerFactory keyFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
		keyFactory.init(keys, "changeit".toCharArray());
		KeyStore trust = KeyStore.getInstance(dir.resolve("server-trust.p12").toFile(), "changeit".toCharArray());
		TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		trustFactory.init(trust);
		SSLContext context = SSLContext.getInstance("TLS");
		context.init(keyFactory.getKeyManagers(), trustFactory.getTrustManagers(), null);
		return context;
	}

	private static void keytool(String... arguments) throws Exception
	{
		List<String> command = new ArrayList<>();
		command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
		command.addAll(List.of(arguments));
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
		assertEquals(0, process.waitFor(), output);
	}

	@Test
	void connectivityTest() throws IOException
	{
		Map<String, String> settings = Map.of("outbound.authType", "oauth2", "outbound.authPath", "/oauth/token", "outbound.username", "client",
				"outbound.password", "secret");
		status = 200;
		List<TestStep> steps = connector.test(call(settings, Map.of(), "Test", "/health"));
		assertEquals(List.of("dns", "tcp", "token", "health"), steps.stream().map(TestStep::name).toList());
		assertTrue(steps.stream().allMatch(step -> TestStep.OK.equals(step.status())));
		assertEquals("HEAD", requests.get(0).get("method"));
		assertEquals("GET", requests.get(2).get("method"));
		assertEquals("/api/v1/health", requests.get(2).get("uri"));
		assertEquals("Bearer tok-1", requests.get(2).get("authorization"));

		status = 503;
		steps = connector.test(call(Map.of(), Map.of(), "Test", "/health"));
		assertEquals(TestStep.FAILED, steps.get(steps.size() - 1).status());
		assertEquals("CIF-503", steps.get(steps.size() - 1).code());

		steps = connector.test(call(Map.of(), Map.of(), "Test", null));
		assertEquals(TestStep.SKIPPED, steps.get(steps.size() - 1).status());

		int closed;
		try (ServerSocket socket = new ServerSocket(0))
		{
			closed = socket.getLocalPort();
		}
		steps = connector.test(call(Map.of("outbound.port", String.valueOf(closed)), Map.of(), "Test", "/health"));
		assertEquals(List.of("dns", "tcp"), steps.stream().map(TestStep::name).toList());
		assertEquals("CIF-502", steps.get(1).code());

		steps = connector.test(call(Map.of("outbound.host", "no-such-host.invalid"), Map.of(), "Test", null));
		assertEquals("dns", steps.get(steps.size() - 1).name());
		assertEquals(TestStep.FAILED, steps.get(steps.size() - 1).status());
	}
}

package com.acn.pontis.channels.outbound;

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
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.Header;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.connector.ConnectorRegistry;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.acn.pontis.runtime.transform.TransformEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class OutboundExecutorTest
{
	private static final String XSL = "<xsl:stylesheet version=\"3.0\" expand-text=\"yes\" xmlns:xsl=\"http://www.w3.org/1999/XSL/Transform\" "
			+ "xmlns:cif=\"urn:pontis:cif\" xmlns:fn=\"http://www.w3.org/2005/xpath-functions\" exclude-result-prefixes=\"#all\">";

	@TempDir
	Path dir;

	private final AtomicReference<ConnectorCall> last = new AtomicReference<>();
	private Function<ConnectorCall, ConnectorResult> answer;
	private OutboundExecutor executor;
	private LocalSecretStore store;
	private final Map<String, byte[]> files = new HashMap<>();

	@BeforeEach
	void start()
	{
		store = new LocalSecretStore();
		store.configure(dir.resolve("s.cfg"), "0123456789abcdef0123456789abcdef-test".toCharArray());
		store.set("pipeline.outbound.password", "S3cret-Value".toCharArray(), "test");

		ConnectorRegistry registry = new ConnectorRegistry();
		registry.add(new PontisConnector()
		{
			@Override
			public ConnectorDescriptor descriptor()
			{
				return new ConnectorDescriptor("fake", "Fake", "1.0.0", ConnectorDescriptor.Directions.OUTBOUND, "pontis", null, List.of());
			}

			@Override
			public ConnectorResult execute(ConnectorCall call)
			{
				last.set(call);
				return answer.apply(call);
			}
		});
		executor = new OutboundExecutor(registry, new SecretResolver(store), new TransformEngine(Duration.ofSeconds(2)), files::get);
		answer = call -> ConnectorResult.ok(201, Map.of(), "{\"id\":\"vm-4711\",\"mem\":\"16\"}", "application/json");
	}

	private static AgentConfig.Message message(List<AgentConfig.Transformation> transformations, String settings)
	{
		List<AgentConfig.Attribute> attributes = List.of(
				new AgentConfig.Attribute("request", "hostname", "string", true, false, false, null),
				new AgentConfig.Attribute("request", "cpu", "integer", false, false, false, "2"),
				new AgentConfig.Attribute("response", "id", "string", false, false, false, null),
				new AgentConfig.Attribute("response", "mem", "integer", false, false, false, null));
		List<AgentConfig.HttpHeader> headers = List.of(
				new AgentConfig.HttpHeader("X-Env", "static", "test"),
				new AgentConfig.HttpHeader("X-Host", "attribute", "hostname"),
				new AgentConfig.HttpHeader("X-Correlation-ID", "generator", "correlationId"),
				new AgentConfig.HttpHeader("Authorization", "static", "Bearer forged"));
		return new AgentConfig.Message("m1", "CREATE_VM", "CreateEntry", "async", "outbound", null, null, null, null, null, null, null, null, 1,
				null, "/vms/{hostname}/create", settings, null, attributes, transformations, headers);
	}

	private static AgentConfig.Profile profile(AgentConfig.Message message)
	{
		return profile(message, null, null);
	}

	private static AgentConfig.Profile profile(AgentConfig.Message message, Integer maxMb, List<String> types)
	{
		AgentConfig.ConnectorInstance instance = new AgentConfig.ConnectorInstance("c1", "pipeline http", "fake", "outbound", null, null, null, 1,
				List.of(new AgentConfig.Parameter("outbound.host", "string", "call", "pipeline.example"),
						new AgentConfig.Parameter("outbound.password", "secret", "call", "karaf:pipeline.outbound.password")),
				List.of(new AgentConfig.HttpHeader("X-Env", "static", "profile"),
						new AgentConfig.HttpHeader("X-Key", "secret", "outbound.password"),
						new AgentConfig.HttpHeader("X-Target", "parameter", "outbound.host")));
		return new AgentConfig.Profile("p1", "pipeline", "Pipeline", "development", null, "activemq", false, AgentConfig.SecurityLevel.STANDARD,
				null, null, 4000, null, null, maxMb, types, 2, instance, List.of(message));
	}

	private static Envelope request(Map<String, Object> attributes)
	{
		Header header = new Header("1.0", "CIF-2026-0000001", "pipeline", "CREATE_VM", Header.MessageType.CreateEntry, Header.Execution.ASYNC,
				2, null, "john.doe", "2026-12-10T08:59:00Z", 3);
		return new Envelope(header, attributes, null, null, null);
	}

	@Test
	void runsOutConnectorAndIn()
	{
		AgentConfig.Message message = message(List.of(), "{\"method\":\"PUT\",\"retries\":2}");
		Envelope response = executor.execute(profile(message), request(Map.of("hostname", "app 017")));

		assertEquals(Envelope.Status.SUCCESS, response.status());
		assertEquals("vm-4711", response.attributes().get("id"));
		assertEquals(16L, response.attributes().get("mem"));
		assertEquals(3, response.header().chainDepth());

		ConnectorCall call = last.get();
		assertEquals("/vms/app%20017/create", call.uri());
		assertEquals("{\"hostname\":\"app 017\",\"cpu\":2}", call.body());
		assertEquals("application/json", call.contentType());
		assertEquals("PUT", call.messageSetting("method", "POST"));
		assertEquals("2", call.messageSetting("retries", null));
		assertEquals("S3cret-Value", call.setting("outbound.password", null));
		assertEquals(Duration.ofMillis(4000), call.timeout());
		assertEquals("test", call.headers().get("X-Env"));
		assertEquals("app 017", call.headers().get("X-Host"));
		assertEquals("CIF-2026-0000001", call.headers().get("X-Correlation-ID"));
		assertEquals("S3cret-Value", call.headers().get("X-Key"));
		assertEquals("pipeline.example", call.headers().get("X-Target"));
		assertFalse(call.headers().keySet().stream().anyMatch("Authorization"::equalsIgnoreCase));
		assertFalse(call.toString().contains("S3cret"));
	}

	private static AgentConfig.Profile simulated(AgentConfig.Simulator sample)
	{
		AgentConfig.Message base = message(List.of(), null);
		AgentConfig.Message message = new AgentConfig.Message(base.sysId(), base.messageId(), base.messageType(), base.execution(),
				base.direction(), null, null, null, null, null, null, null, null, 1, null, base.outboundUri(), null, null, base.attributes(),
				List.of(), List.of(), sample);
		return new AgentConfig.Profile("p1", "pipeline", "Pipeline", "simulator", null, "activemq", false, AgentConfig.SecurityLevel.STANDARD,
				null, null, 1000, null, null, null, null, 2, null, List.of(message));
	}

	@Test
	void simulatorAnswersWithTheSample()
	{
		Envelope ok = executor.execute(simulated(new AgentConfig.Simulator("{\"id\":\"vm-sim\",\"mem\":\"8\"}", 201, 0)),
				request(Map.of("hostname", "h")));
		assertEquals(Envelope.Status.SUCCESS, ok.status());
		assertEquals("vm-sim", ok.attributes().get("id"));
		assertEquals(8L, ok.attributes().get("mem"));
		assertNull(last.get(), "the connector is never called");

		Envelope fault = executor.execute(simulated(new AgentConfig.Simulator("{\"message\":\"no template\"}", 404, 0)), request(Map.of("hostname", "h")));
		assertEquals(Envelope.Status.FAILED, fault.status());
		assertEquals("CIF-502", fault.error().code());

		PlatformException busy = assertThrows(PlatformException.class, () -> executor.execute(simulated(new AgentConfig.Simulator(null, 503, 0)),
				request(Map.of("hostname", "h"))));
		assertTrue(busy.isRetryable());

		long start = System.nanoTime();
		PlatformException slow = assertThrows(PlatformException.class, () -> executor.execute(simulated(new AgentConfig.Simulator("{}", 200, 5000)),
				request(Map.of("hostname", "h"))));
		assertEquals(PlatformException.Code.CIF_504, slow.getCode());
		assertTrue((System.nanoTime() - start) / 1000000 < 3000, "stopped at the send timeout");

		PlatformException none = assertThrows(PlatformException.class, () -> executor.execute(simulated(null), request(Map.of("hostname", "h"))));
		assertEquals(PlatformException.Code.CIF_400, none.getCode());
		assertFalse(none.isRetryable());
	}

	@Test
	void mandatoryAttributeClosesTheMessage()
	{
		PlatformException e = assertThrows(PlatformException.class, () -> executor.execute(profile(message(List.of(), null)), request(Map.of("cpu", 4))));
		assertEquals(PlatformException.Code.CIF_400, e.getCode());
		assertFalse(e.isRetryable());
		assertNull(last.get());
	}

	@Test
	void transientFailureIsRetriedWithRetryAfter()
	{
		answer = call ->
		{
			throw new ConnectorException("CIF-503", "http", "HTTP 429 from the external system", true, Duration.ofSeconds(90), null);
		};
		PlatformException e = assertThrows(PlatformException.class, () -> executor.execute(profile(message(List.of(), null)), request(Map.of("hostname", "h"))));
		assertTrue(e.isRetryable());
		assertEquals(Duration.ofSeconds(90), e.getRetryAfter());
	}

	@Test
	void faultAnswers()
	{
		answer = call -> ConnectorResult.fault(404, Map.of(), "<Fault><faultstring>template unknown</faultstring></Fault>", "text/xml",
				new ConnectorException("CIF-502", "http", "HTTP 404 from the external system", false));
		Envelope plain = executor.execute(profile(message(List.of(), null)), request(Map.of("hostname", "h")));
		assertEquals(Envelope.Status.FAILED, plain.status());
		assertEquals("CIF-502", plain.error().code());
		assertEquals("HTTP 404 from the external system", plain.error().message());

		AgentConfig.Transformation fault = new AgentConfig.Transformation("fault", "FAULT", "xslt3", 1, 1, XSL + "<xsl:template match=\"/\">"
				+ "<cif:attributes><cif:attribute name=\"error.code\">CIF-404</cif:attribute>"
				+ "<cif:attribute name=\"error.message\">{//faultstring}</cif:attribute></cif:attributes></xsl:template></xsl:stylesheet>");
		Envelope mapped = executor.execute(profile(message(List.of(fault), null)), request(Map.of("hostname", "h")));
		assertEquals("CIF-404", mapped.error().code());
		assertEquals("template unknown", mapped.error().message());
		assertEquals("external", mapped.error().reason());

		answer = call -> ConnectorResult.fault(500, Map.of(), "oops", "text/plain",
				new ConnectorException("CIF-502", "http", "HTTP 500 from the external system", true));
		PlatformException e = assertThrows(PlatformException.class, () -> executor.execute(profile(message(List.of(), null)), request(Map.of("hostname", "h"))));
		assertTrue(e.isRetryable());
	}

	@Test
	void filesAreDownloadedAndChecked() throws Exception
	{
		byte[] pdf = "%PDF-1.7 quote".getBytes(StandardCharsets.UTF_8);
		String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(pdf));
		String ref = "0123456789abcdef0123456789abcdef";
		files.put(ref, pdf);
		AgentConfig.Profile profile = profile(message(List.of(), null), 1, List.of("pdf", "txt"));

		Envelope ok = withFiles(new Envelope.Attachment("quote.PDF", "application/pdf", pdf.length, sha, ref));
		assertEquals(Envelope.Status.SUCCESS, executor.execute(profile, ok).status());
		assertEquals(1, last.get().files().size());
		assertArrayEquals(pdf, last.get().files().get(0).content());
		assertEquals(sha, last.get().files().get(0).sha256());

		assertEquals(PlatformException.Code.CIF_413, assertThrows(PlatformException.class, () -> executor.execute(profile,
				withFiles(new Envelope.Attachment("run.exe", "application/octet-stream", 3, null, ref)))).getCode());
		assertEquals(PlatformException.Code.CIF_413, assertThrows(PlatformException.class, () -> executor.execute(profile,
				withFiles(new Envelope.Attachment("big.pdf", "application/pdf", 2L * 1024 * 1024, null, ref)))).getCode());
		PlatformException changed = assertThrows(PlatformException.class, () -> executor.execute(profile,
				withFiles(new Envelope.Attachment("quote.pdf", "application/pdf", pdf.length, "00" + sha.substring(2), ref))));
		assertEquals(PlatformException.Code.CIF_400, changed.getCode());
		assertFalse(changed.isRetryable());
		assertEquals(PlatformException.Code.CIF_413, assertThrows(PlatformException.class, () -> executor.execute(profile(message(List.of(), null)),
				withFiles(new Envelope.Attachment("quote.pdf", "application/pdf", pdf.length, sha, ref)))).getCode());
	}

	private static Envelope withFiles(Envelope.Attachment attachment)
	{
		Envelope request = request(Map.of("hostname", "h"));
		return new Envelope(request.header(), request.attributes(), null, null, List.of(attachment));
	}

	@Test
	void configurationErrors()
	{
		store.delete("pipeline.outbound.password", "test");
		PlatformException missing = assertThrows(PlatformException.class, () -> executor.execute(profile(message(List.of(), null)), request(Map.of("hostname", "h"))));
		assertEquals(PlatformException.Code.CIF_424, missing.getCode());
		assertTrue(missing.isRetryable());

		AgentConfig.Message other = message(List.of(), null);
		Envelope unknown = new Envelope(new Header("1.0", "CIF-2026-0000002", "pipeline", "DELETE_VM", Header.MessageType.CreateEntry,
				Header.Execution.ASYNC, 2, null, "john.doe", "2026-12-10T08:59:00Z", 0), Map.of(), null, null, null);
		PlatformException notActive = assertThrows(PlatformException.class, () -> executor.execute(profile(other), unknown));
		assertEquals(PlatformException.Code.CIF_404, notActive.getCode());
		assertFalse(notActive.isRetryable());

		List<String> bad = new ArrayList<>();
		bad.add("[1,2]");
		bad.add("{nope");
		for (String settings : bad)
		{
			assertThrows(PlatformException.class, () -> executor.execute(profile(message(List.of(), settings)), request(Map.of("hostname", "h"))));
		}
	}
}

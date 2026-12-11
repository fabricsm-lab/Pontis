package com.acn.pontis.api.model;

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

import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class EnvelopeCodecTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private static String sample(String name) throws IOException
	{
		try (InputStream in = EnvelopeCodecTest.class.getResourceAsStream("samples/" + name))
		{
			assertNotNull(in, name);
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
	}

	private static String request()
	{
		return "{\"header\":{\"contractVersion\":\"1.0\",\"correlationId\":\"CIF-2026-0001042\",\"profile\":\"pipeline\","
				+ "\"message\":\"CREATE_VM\",\"messageType\":\"CreateEntry\",\"execution\":\"async\",\"profileVersion\":2,"
				+ "\"timestamp\":\"2026-12-09T16:40:12Z\"},\"attributes\":{\"cpu\":4}}";
	}

	private static PlatformException refused(String json)
	{
		PlatformException e = assertThrows(PlatformException.class, () -> EnvelopeCodec.parse(json));
		assertEquals(PlatformException.Code.CIF_400, e.getCode());
		return e;
	}

	@ParameterizedTest
	@ValueSource(strings = {"inbound-async.json", "outbound-request-async.json", "outbound-response-failed.json",
			"outbound-response-success.json"})
	void samplesOfTheContractRoundTrip(String name) throws IOException
	{
		String json = sample(name);
		Envelope envelope = EnvelopeCodec.parse(json);

		assertEquals(MAPPER.readTree(json), MAPPER.readTree(EnvelopeCodec.write(envelope)), name);
	}

	@Test
	void outboundRequest() throws IOException
	{
		Envelope envelope = EnvelopeCodec.parse(sample("outbound-request-async.json"));

		assertFalse(envelope.isResponse());
		assertEquals("pipeline", envelope.header().profile());
		assertEquals(Header.MessageType.CreateEntry, envelope.header().messageType());
		assertEquals(Header.Execution.ASYNC, envelope.header().execution());
		assertEquals("9d3c1e2a1b2f4c10a8e7f00c3a9b1d22", envelope.header().source().sysId());
		assertEquals(4L, envelope.attributes().get("cpu"));
		assertEquals(200L, envelope.attributes().get("disks[1].sizeGb"));
		assertEquals("hostname", envelope.attributes().keySet().iterator().next());
		assertEquals(0, envelope.header().chainDepth());
	}

	@Test
	void failedResponse() throws IOException
	{
		Envelope envelope = EnvelopeCodec.parse(sample("outbound-response-failed.json"));

		assertEquals(Envelope.Status.FAILED, envelope.status());
		assertEquals("CIF-504", envelope.error().code());
		assertTrue(envelope.error().retryable());
	}

	@Test
	void responsesBuiltFromTheRequest()
	{
		Envelope request = EnvelopeCodec.parse(request());

		Envelope success = request.success(Map.of("runId", "run-1"));
		assertEquals(Envelope.Status.SUCCESS, success.status());
		assertEquals("CIF-2026-0001042", success.header().correlationId());
		assertEquals(success, EnvelopeCodec.parse(EnvelopeCodec.write(success)));

		PlatformError error = new PlatformException(PlatformException.Code.CIF_502, null, "pipeline answered 500").toError();
		Envelope failed = request.failed(error);
		assertEquals(failed, EnvelopeCodec.parse(EnvelopeCodec.write(failed)));
		assertTrue(failed.attributes().isEmpty());
	}

	@Test
	void valuesKeepTheirTypeAndPrecision()
	{
		String json = request().replace("{\"cpu\":4}", "{\"price\":12.50,\"big\":123456789012345678901234567890,"
				+ "\"flag\":true,\"none\":null,\"text\":\"x\"}");
		Envelope envelope = EnvelopeCodec.parse(json);

		assertEquals(new BigDecimal("12.50"), envelope.attributes().get("price"));
		assertEquals("123456789012345678901234567890", envelope.attributes().get("big").toString());
		assertEquals(Boolean.TRUE, envelope.attributes().get("flag"));
		assertTrue(envelope.attributes().containsKey("none"));
		assertNull(envelope.attributes().get("none"));
		assertTrue(EnvelopeCodec.write(envelope).contains("\"price\":12.50"));
	}

	@Test
	void chainDepthAndAttachments()
	{
		String json = request().replace("\"timestamp\":\"2026-12-09T16:40:12Z\"}", "\"timestamp\":\"2026-12-09T16:40:12Z\","
				+ "\"chainDepth\":2},\"attachments\":[{\"name\":\"a.pdf\",\"contentType\":\"application/pdf\",\"size\":10,"
				+ "\"sha256\":\"" + "ab".repeat(32) + "\",\"ref\":\"0123456789abcdef0123456789abcdef\"}]");
		Envelope envelope = EnvelopeCodec.parse(json);

		assertEquals(2, envelope.header().chainDepth());
		assertEquals("a.pdf", envelope.attachments().get(0).name());
		assertEquals(envelope, EnvelopeCodec.parse(EnvelopeCodec.write(envelope)));
	}

	@Test
	void rulesOfTheSchema()
	{
		assertEquals("json", refused("{not json").getReason());
		assertEquals("envelope", refused("[]").getReason());
		assertEquals("header", refused("{\"attributes\":{}}").getReason());
		assertEquals("header.correlationId", refused(request().replace("CIF-2026-0001042", "42")).getReason());
		assertEquals("header.profile", refused(request().replace("\"pipeline\"", "\"Pipeline\"")).getReason());
		assertEquals("header.messageType", refused(request().replace("CreateEntry", "Create")).getReason());
		assertEquals("header.execution", refused(request().replace("\"async\"", "\"later\"")).getReason());
		assertEquals("header.profileVersion", refused(request().replace("\"profileVersion\":2", "\"profileVersion\":0")).getReason());
		assertEquals("header.profileVersion", refused(request().replace("\"profileVersion\":2", "\"profileVersion\":\"2\"")).getReason());
		assertEquals("header.timestamp", refused(request().replace("2026-12-09T16:40:12Z", "yesterday")).getReason());
		assertEquals("attributes.cpu", refused(request().replace("{\"cpu\":4}", "{\"cpu\":{\"n\":4}}")).getReason());
		assertEquals("attributes", refused(request().replace(",\"attributes\":{\"cpu\":4}", "")).getReason());
		assertEquals("error", refused(request().replace(",\"attributes\"", ",\"status\":\"FAILED\",\"attributes\"")).getReason());
		assertEquals("status", refused(request().replace(",\"attributes\"", ",\"status\":\"DONE\",\"attributes\"")).getReason());
	}

	@Test
	void unsupportedContractVersion()
	{
		PlatformException e = refused(request().replace("\"1.0\"", "\"2.0\""));

		assertEquals(PlatformException.REASON_CONTRACT, e.getReason());
		assertEquals(426, e.getHttpStatus());
	}

	@Test
	void valuesNeverInTheErrors()
	{
		PlatformException e = refused(request().replace("{\"cpu\":4}", "{\"password\":[\"s3cr3t\"]}"));

		assertFalse(e.getMessage().contains("s3cr3t"));
	}

	@Test
	void errorBody()
	{
		PlatformError error = new PlatformException(PlatformException.Code.CIF_404, "profile", "profile noc_tt unknown").toError();

		assertEquals("{\"error\":{\"code\":\"CIF-404\",\"reason\":\"profile\",\"message\":\"profile noc_tt unknown\",\"retryable\":false}}",
				EnvelopeCodec.errorBody(error));
	}
}

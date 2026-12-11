package com.acn.pontis.runtime.transform;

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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TransformEngineTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final String XSL = "<xsl:stylesheet version=\"3.0\" expand-text=\"yes\" xmlns:xsl=\"http://www.w3.org/1999/XSL/Transform\" "
			+ "xmlns:cif=\"urn:pontis:cif\" xmlns:fn=\"http://www.w3.org/2005/xpath-functions\" exclude-result-prefixes=\"#all\">";

	private final TransformEngine engine = new TransformEngine(Duration.ofMillis(500));

	static AgentConfig.Message message(List<AgentConfig.Transformation> transformations)
	{
		List<AgentConfig.Attribute> attributes = List.of(
				new AgentConfig.Attribute("request", "hostname", "string", true, false, false, null),
				new AgentConfig.Attribute("request", "cpu", "integer", false, false, false, null),
				new AgentConfig.Attribute("request", "disks[*].sizeGb", "integer", false, false, false, null),
				new AgentConfig.Attribute("response", "vmId", "string", true, false, false, null),
				new AgentConfig.Attribute("response", "memoryGb", "decimal", false, false, false, null),
				new AgentConfig.Attribute("response", "active", "boolean", false, false, false, null));
		return new AgentConfig.Message("m" + transformations.hashCode(), "CREATE_VM", "CreateEntry", "async", "outbound", null, null, null,
				null, null, null, null, null, 1, null, null, null, null, attributes, transformations, null);
	}

	static AgentConfig.Transformation xslt(String type, String body)
	{
		return new AgentConfig.Transformation(type + " xslt", type, "xslt3", 100, 1, XSL + body + "</xsl:stylesheet>");
	}

	static AgentConfig.Transformation jsonata(String type, String source)
	{
		return new AgentConfig.Transformation(type + " jsonata", type, "jsonata", 100, 1, source);
	}

	private static Map<String, Object> request()
	{
		Map<String, Object> attributes = new LinkedHashMap<>();
		attributes.put("hostname", "app-017");
		attributes.put("cpu", 4);
		attributes.put("disks[0].sizeGb", 80);
		attributes.put("disks[1].sizeGb", 200);
		return attributes;
	}

	@Test
	void outXsltBuildsJsonWithTheFunctions() throws IOException
	{
		AgentConfig.Message message = message(List.of(xslt("OUT", "<xsl:template match=\"/\"><fn:map>"
				+ "<fn:string key=\"name\">{cif:attr('hostname')}</fn:string><fn:number key=\"vcpu\">{cif:attr('cpu')}</fn:number>"
				+ "<fn:array key=\"disks\"><xsl:for-each select=\"cif:group('disks')\"><fn:number>{?sizeGb}</fn:number></xsl:for-each></fn:array>"
				+ "</fn:map></xsl:template>")));
		TransformEngine.Result result = engine.out(message, "request", request());
		assertEquals("application/json", result.contentType());
		JsonNode body = MAPPER.readTree(result.body());
		assertEquals("app-017", body.path("name").asText());
		assertEquals(4, body.path("vcpu").asInt());
		assertEquals(200, body.path("disks").get(1).asInt());
	}

	@Test
	void outXsltBuildsSoap()
	{
		AgentConfig.Message message = message(List.of(xslt("OUT", "<xsl:template match=\"/\"><Envelope xmlns=\"http://schemas.xmlsoap.org/soap/envelope/\">"
				+ "<Body><CreateVm><Name><xsl:value-of select=\"cif:attr('hostname')\"/></Name></CreateVm></Body></Envelope></xsl:template>")));
		TransformEngine.Result result = engine.out(message, "request", request());
		assertEquals("application/xml", result.contentType());
		assertTrue(result.body().contains("<Name>app-017</Name>"));
	}

	@Test
	void undeclaredAttributeIsRefused()
	{
		AgentConfig.Message message = message(List.of(xslt("OUT", "<xsl:template match=\"/\"><x>{cif:attr('rootPassword')}</x></xsl:template>")));
		PlatformException e = assertThrows(PlatformException.class, () -> engine.out(message, "request", request()));
		assertEquals(PlatformException.Code.CIF_400, e.getCode());
		assertTrue(e.getMessage().contains("rootPassword not declared"));

		AgentConfig.Message json = message(List.of(jsonata("OUT", "{\"x\": $attr('vmId')}")));
		assertTrue(assertThrows(PlatformException.class, () -> engine.out(json, "request", request())).getMessage().contains("vmId not declared"));
	}

	@Test
	void outWithoutTransformationUsesThePaths() throws IOException
	{
		JsonNode body = MAPPER.readTree(engine.out(message(List.of()), "request", request()).body());
		assertEquals(80, body.path("disks").get(0).path("sizeGb").asInt());
		assertEquals("app-017", body.path("hostname").asText());
	}

	@Test
	void outJsonata() throws IOException
	{
		AgentConfig.Message message = message(List.of(jsonata("OUT", "{\"name\": $uppercase($attr('hostname')), \"disks\": $group('disks').sizeGb}")));
		JsonNode body = MAPPER.readTree(engine.out(message, "request", request()).body());
		assertEquals("APP-017", body.path("name").asText());
		assertEquals(2, body.path("disks").size());
	}

	@Test
	void inXsltReadsJsonAndTypesTheValues()
	{
		AgentConfig.Message message = message(List.of(xslt("IN", "<xsl:template match=\"/\"><cif:attributes>"
				+ "<cif:attribute name=\"vmId\">{//fn:string[@key='id']}</cif:attribute>"
				+ "<cif:attribute name=\"memoryGb\">{//fn:number[@key='mem']}</cif:attribute>"
				+ "<cif:attribute name=\"active\">{//fn:string[@key='state'] = 'up'}</cif:attribute>"
				+ "</cif:attributes></xsl:template>")));
		Map<String, Object> attributes = engine.in(message, "IN", "response", "{\"id\":\"vm-4711\",\"mem\":16.5,\"state\":\"up\"}");
		assertEquals("vm-4711", attributes.get("vmId"));
		assertEquals(new BigDecimal("16.5"), attributes.get("memoryGb"));
		assertEquals(Boolean.TRUE, attributes.get("active"));
	}

	@Test
	void inJsonataAndWithoutTransformation()
	{
		AgentConfig.Message message = message(List.of(jsonata("IN", "{\"vmId\": id, \"vm\": {\"host\": name}}")));
		Map<String, Object> attributes = engine.in(message, "IN", "response", "{\"id\":\"vm-1\",\"name\":\"h1\"}");
		assertEquals("vm-1", attributes.get("vmId"));
		assertEquals("h1", attributes.get("vm.host"));

		Map<String, Object> plain = engine.in(message(List.of()), "IN", "response", "{\"vmId\":\"vm-2\",\"nics\":[{\"ip\":\"10.0.0.1\"}]}");
		assertEquals("10.0.0.1", plain.get("nics[0].ip"));
		assertThrows(PlatformException.class, () -> engine.in(message(List.of()), "IN", "response", "<a/>"));
	}

	@Test
	void faultGivesTheCanonicalError()
	{
		AgentConfig.Message message = message(List.of(xslt("FAULT", "<xsl:template match=\"/\"><cif:attributes>"
				+ "<cif:attribute name=\"error.code\">CIF-404</cif:attribute><cif:attribute name=\"error.message\">{//*:faultstring}</cif:attribute>"
				+ "</cif:attributes></xsl:template>")));
		Map<String, Object> attributes = engine.in(message, "FAULT", "response", "<Fault><faultstring>VM template unknown</faultstring></Fault>");
		PlatformError error = TransformEngine.fault(attributes, "external error");
		assertEquals("CIF-404", error.code());
		assertEquals("external", error.reason());
		assertEquals("VM template unknown", error.message());
		assertEquals("CIF-502", TransformEngine.fault(Map.of("error.code", "E17"), "HTTP 500").code());
	}

	@Test
	void sandboxRefusesFilesNetworkAndOutputs()
	{
		List<String> bodies = new ArrayList<>();
		bodies.add("<xsl:template match=\"/\"><x>{document('file:///etc/hosts')}</x></xsl:template>");
		bodies.add("<xsl:template match=\"/\"><x>{unparsed-text('file:///etc/hosts')}</x></xsl:template>");
		bodies.add("<xsl:template match=\"/\"><x>{count(collection('file:///etc'))}</x></xsl:template>");
		bodies.add("<xsl:template match=\"/\"><xsl:result-document href=\"file:///tmp/pontis-out.xml\"><x/></xsl:result-document></xsl:template>");
		bodies.add("<xsl:template match=\"/\"><x>{doc('http://127.0.0.1:9/x')}</x></xsl:template>");
		for (String body : bodies)
		{
			AgentConfig.Message message = message(List.of(xslt("OUT", body)));
			assertThrows(PlatformException.class, () -> engine.out(message, "request", request()), body);
		}

		AgentConfig.Message include = message(List.of(new AgentConfig.Transformation("inc", "OUT", "xslt3", 1, 1,
				XSL + "<xsl:include href=\"file:///etc/other.xsl\"/></xsl:stylesheet>")));
		assertTrue(assertThrows(PlatformException.class, () -> engine.out(include, "request", request())).getMessage().contains("does not compile"));
	}

	@Test
	void xmlWithDoctypeIsRefused()
	{
		AgentConfig.Message message = message(List.of(xslt("IN", "<xsl:template match=\"/\"><cif:attributes/></xsl:template>")));
		String xxe = "<?xml version=\"1.0\"?><!DOCTYPE a [<!ENTITY x SYSTEM \"file:///etc/hosts\">]><a>&x;</a>";
		assertThrows(PlatformException.class, () -> engine.in(message, "IN", "response", xxe));
	}

	@Test
	void runsAreLimitedInTime()
	{
		AgentConfig.Message loop = message(List.of(xslt("OUT", "<xsl:template match=\"/\"><x><xsl:iterate select=\"1 to 2000000000\">"
				+ "<xsl:next-iteration/></xsl:iterate></x></xsl:template>")));
		long start = System.currentTimeMillis();
		PlatformException e = assertThrows(PlatformException.class, () -> engine.out(loop, "request", request()));
		assertTrue(e.getMessage().contains("time limit"), e.getMessage());
		assertTrue(System.currentTimeMillis() - start < 5000);

		AgentConfig.Message recursion = message(List.of(jsonata("OUT", "($f := function($x){ $f($x + 1) }; $f(0))")));
		assertThrows(PlatformException.class, () -> engine.out(recursion, "request", request()));
	}
}

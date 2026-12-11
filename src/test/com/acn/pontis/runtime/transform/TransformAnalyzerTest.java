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

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TransformAnalyzerTest
{
	private static final String XSL = "<xsl:stylesheet version=\"3.0\" expand-text=\"yes\" xmlns:xsl=\"http://www.w3.org/1999/XSL/Transform\" "
			+ "xmlns:p=\"urn:pontis:cif\">\n";

	private final TransformAnalyzer analyzer = new TransformAnalyzer(new TransformEngine(Duration.ofSeconds(1)));

	private static final List<TransformAnalyzer.Declared> DECLARED = List.of(
			new TransformAnalyzer.Declared("hostname", "request", "string", true),
			new TransformAnalyzer.Declared("costCenter", "request", "string", true),
			new TransformAnalyzer.Declared("disks[*].sizeGb", "request", "integer", false),
			new TransformAnalyzer.Declared("vmId", "response", "string", true));

	private static boolean has(TransformAnalyzer.Analysis analysis, String level, String text)
	{
		return analysis.messages().stream().anyMatch(n -> n.level().equals(level) && n.message().contains(text));
	}

	@Test
	void outIsChecked()
	{
		TransformAnalyzer.Analysis analysis = analyzer.analyze(XSL + "<xsl:template match=\"/\"><x n=\"{p:attr('hostnme')}\" "
				+ "v=\"{p:attr('vmId')}\"><xsl:for-each select=\"p:group('nics')\"/><xsl:value-of select=\"p:attr($name)\"/>"
				+ "<xsl:value-of select=\"//p:attribute\"/></x></xsl:template></xsl:stylesheet>", "xslt3", "OUT", DECLARED);
		assertEquals("error", analysis.status());
		assertTrue(has(analysis, "error", "unknown attribute hostnme (did you mean hostname?)"));
		assertTrue(has(analysis, "error", "vmId belongs to the response"));
		assertTrue(has(analysis, "error", "group nics"));
		assertTrue(has(analysis, "warning", "dynamic attribute name"));
		assertTrue(has(analysis, "warning", "direct XPath on p:attribute"));
		assertTrue(has(analysis, "warning", "mandatory attribute costCenter not used"));
		assertTrue(analysis.attributes().contains("nics[*]"));
	}

	@Test
	void cleanOutIsOk()
	{
		TransformAnalyzer.Analysis analysis = analyzer.analyze("{\"h\": $attr('hostname'), \"c\": $attr(\"costCenter\"), \"d\": $group('disks').sizeGb}",
				"jsonata", "OUT", DECLARED);
		assertEquals("ok", analysis.status(), analysis.messages().toString());
		assertEquals(List.of("costCenter", "disks[*]", "hostname"), analysis.attributes());
	}

	@Test
	void compileErrorsHaveTheirLine()
	{
		TransformAnalyzer.Analysis analysis = analyzer.analyze(XSL + "<xsl:template match=\"/\">\n<xsl:value-of select=\"1 +\"/>\n</xsl:template></xsl:stylesheet>",
				"xslt3", "OUT", DECLARED);
		assertEquals("error", analysis.status());
		assertTrue(analysis.messages().stream().anyMatch(n -> "error".equals(n.level()) && n.line() != null), analysis.messages().toString());

		assertEquals("error", analyzer.analyze("{ \"a\": ", "jsonata", "OUT", DECLARED).status());
		assertEquals("error", analyzer.analyze("x", "groovy", "OUT", DECLARED).status());
	}

	@Test
	void inListsTheProducedAttributes()
	{
		TransformAnalyzer.Analysis analysis = analyzer.analyze(XSL + "<xsl:template match=\"/\"><p:attributes><p:attribute name=\"vmId\">1</p:attribute>"
				+ "<p:attribute name=\"ipAddress\">2</p:attribute><p:attribute name=\"{local-name()}\"/></p:attributes></xsl:template></xsl:stylesheet>",
				"xslt3", "IN", DECLARED);
		assertEquals(List.of("vmId", "ipAddress"), analysis.attributes());
		assertEquals("warning", analysis.status());
		assertTrue(has(analysis, "info", "ipAddress not declared: proposed"));

		assertEquals(List.of("vmId", "state"), analyzer.analyze("{\"vmId\": id, \"state\": status}", "jsonata", "IN", DECLARED).attributes());
	}
}

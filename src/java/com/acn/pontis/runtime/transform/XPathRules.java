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

import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import net.sf.saxon.s9api.Processor;
import net.sf.saxon.s9api.SaxonApiException;
import net.sf.saxon.s9api.SaxonApiUncheckedException;
import net.sf.saxon.s9api.XPathCompiler;
import net.sf.saxon.s9api.XPathExecutable;
import net.sf.saxon.s9api.XPathSelector;
import net.sf.saxon.s9api.XdmAtomicValue;
import net.sf.saxon.s9api.XdmNode;
import net.sf.saxon.s9api.XdmValue;
import net.sf.saxon.trans.UncheckedXPathException;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * XPath rules of the inbound messages (identification, dedup, ordering, D-103), compiled once per configuration and
 * run in the sandbox of the transformations.
 */
final class XPathRules
{
	private final Processor processor;
	private final Map<String, XPathExecutable> cache = new ConcurrentHashMap<>();

	/**
	 * Create the rules.
	 *
	 * @param processor sandboxed processor of the engine
	 */
	XPathRules(Processor processor)
	{
		this.processor = processor;
	}

	/**
	 * Evaluate an XPath rule of an inbound message (identification, dedup, ordering) on a document. Prefixes known to
	 * the rules: <code>fn</code> (JSON representation), <code>soap</code> (SOAP 1.1), <code>soap12</code> (SOAP 1.2);
	 * other namespaces with <code>*:name</code> or <code>Q{uri}name</code>. Same sandbox as the transformations.
	 *
	 * @param document document of {@link TransformEngine#representation}
	 * @param rule     XPath expression
	 * @return result of the rule
	 * @throws PlatformException CIF-400 (<code>rule</code>) when the rule does not compile or fails
	 */
	XdmValue evaluate(XdmNode document, String rule)
	{
		XPathExecutable executable = cache.computeIfAbsent(rule, key -> compileRule(rule));

		try
		{
			XPathSelector selector = executable.load();
			selector.setContextItem(document);

			return selector.evaluate();
		}
		catch (SaxonApiException | SaxonApiUncheckedException | UncheckedXPathException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "rule", Masking.mask("rule " + rule + " failed: " + TransformEngine.cause(e)));
		}
	}

	/**
	 * Tell whether an identification rule matches (effective boolean value).
	 *
	 * @param document document
	 * @param rule     XPath expression
	 * @return <code>true</code> when it matches
	 */
	boolean matches(XdmNode document, String rule)
	{
		XdmValue value = evaluate(document, rule);

		if (value.size() == 0) return false;

        if (value.size() == 1 && value.itemAt(0).isAtomicValue())
		{
			XdmAtomicValue atomic = (XdmAtomicValue) value.itemAt(0);
			try
			{
				return atomic.getBooleanValue();
			}
			catch (SaxonApiException e)
			{
				return !atomic.getStringValue().isEmpty();
			}
		}

		return true;
	}

	/**
	 * Get the text value of a rule (event id, event time): string value of the first item.
	 *
	 * @param document document
	 * @param rule     XPath expression
	 * @return value, <code>null</code> when the rule selects nothing or an empty text
	 */
	String text(XdmNode document, String rule)
	{
		XdmValue value = evaluate(document, rule);

        if (value.size() == 0) return null;
		String text = value.itemAt(0).getStringValue().trim();

        return text.isEmpty() ? null : text;
	}

	private XPathExecutable compileRule(String rule)
	{
		XPathCompiler compiler = processor.newXPathCompiler();
		compiler.declareNamespace("fn", TransformEngine.FN_NS);
		compiler.declareNamespace("soap", "http://schemas.xmlsoap.org/soap/envelope/");
		compiler.declareNamespace("soap12", "http://www.w3.org/2003/05/soap-envelope");

        try
		{
			return compiler.compile(rule);
		}
		catch (SaxonApiException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "rule", Masking.mask("rule " + rule + " does not compile: " + TransformEngine.cause(e)));
		}
	}

	/**
	 * Remove the compiled rules (configuration refresh).
	 */
	void clear()
	{
		cache.clear();
	}
}

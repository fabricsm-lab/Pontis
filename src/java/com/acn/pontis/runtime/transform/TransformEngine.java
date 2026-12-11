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
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.dashjoin.jsonata.Jsonata;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.sf.saxon.expr.XPathContext;
import net.sf.saxon.lib.Feature;
import net.sf.saxon.lib.TraceListener;
import net.sf.saxon.om.Item;
import net.sf.saxon.s9api.DocumentBuilder;
import net.sf.saxon.s9api.Processor;
import net.sf.saxon.s9api.QName;
import net.sf.saxon.s9api.SaxonApiException;
import net.sf.saxon.s9api.SaxonApiUncheckedException;
import net.sf.saxon.s9api.Serializer;
import net.sf.saxon.s9api.XPathCompiler;
import net.sf.saxon.s9api.XPathExecutable;
import net.sf.saxon.s9api.XPathSelector;
import net.sf.saxon.s9api.XdmAtomicValue;
import net.sf.saxon.s9api.XdmDestination;
import net.sf.saxon.s9api.XdmItem;
import net.sf.saxon.s9api.XdmNode;
import net.sf.saxon.s9api.XdmNodeKind;
import net.sf.saxon.s9api.XdmValue;
import net.sf.saxon.s9api.XmlProcessingError;
import net.sf.saxon.s9api.XsltCompiler;
import net.sf.saxon.s9api.XsltExecutable;
import net.sf.saxon.s9api.Xslt30Transformer;
import net.sf.saxon.trace.Traceable;
import net.sf.saxon.trans.UncheckedXPathException;
import net.sf.saxon.trans.XPathException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.XMLReader;

import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import javax.xml.transform.sax.SAXSource;
import javax.xml.transform.stream.StreamSource;
import java.io.StringReader;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Transformation engine of the node (LLD 2.4.8, D-28, D-29, D-53, D-95): runs the OUT, IN and FAULT transformations of
 * a message, XSLT 2.0 / 3.0 with Saxon-HE or JSONata, in their order, on the same engine as the analysis.
 * <ul>
 * 	<li>OUT reads the canonical attributes only through <code>cif:attr('name')</code> and
 * 	<code>cif:group('prefix')</code> (JSONata: <code>$attr</code>, <code>$group</code>); the source document of XSLT is
 * 	<code>&lt;cif:attributes&gt;</code>. A result in the W3C XML representation of JSON is turned into JSON.</li>
 * 	<li>IN and FAULT read the external answer (XML, or JSON as its W3C XML representation for XSLT) and produce
 * 	<code>&lt;cif:attributes&gt;&lt;cif:attribute name="…"&gt;</code> (JSONata: an object, read by paths).</li>
 * 	<li>Without transformation the attributes are the JSON paths of the body (simple REST targets).</li>
 * </ul>
 * Sandbox (D-53): no extension function other than the Pontis ones, no file or network access, no
 * <code>xsl:result-document</code>; each run is limited to <code>transform.timeout</code>. Errors are CIF-400 with a
 * masked message; nothing of the payload is logged.
 */
public final class TransformEngine
{
	private static final Logger log = LoggerFactory.getLogger(TransformEngine.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	/** Namespace of the canonical form and of the Pontis functions. */
	public static final String NS = "urn:pontis:cif";

	/** Namespace of the W3C XML representation of JSON. */
	public static final String FN_NS = "http://www.w3.org/2005/xpath-functions";

	/** Maximum depth of the JSONata recursion. */
	public static final int JSONATA_MAX_DEPTH = 200;

	private static final Set<String> ERROR_ATTRIBUTES = Set.of("error.code", "error.reason", "error.message");

	/**
	 * Result of an OUT transformation.
	 *
	 * @param body        body for the external system
	 * @param contentType <code>application/json</code>, <code>application/xml</code> or <code>text/plain</code>
	 */
	public record Result(String body, String contentType)
	{
        //nothing to be done here
	}

	private final Processor processor;
	private final Supplier<Duration> timeout;
	private final XPathExecutable jsonToXml;
	private final XPathExecutable xmlToJson;
	private final XPathExecutable canonical;
	private final Map<String, Object> cache = new ConcurrentHashMap<>();
	private final XPathRules rules;

	/**
	 * Create the engine.
	 *
	 * @param timeout limit of one transformation run (<code>transform.timeout</code>)
	 */
	public TransformEngine(Duration timeout)
	{
		this(() -> timeout);
	}

	/**
	 * Create the engine with a limit read at each run (configuration changes need no restart).
	 *
	 * @param timeout limit of one transformation run (<code>transform.timeout</code>)
	 */
	public TransformEngine(Supplier<Duration> timeout)
	{
		this.timeout = timeout;

		processor = new Processor(false);
		processor.setConfigurationProperty(Feature.ALLOW_EXTERNAL_FUNCTIONS, false);
		processor.setConfigurationProperty(Feature.ALLOWED_PROTOCOLS, "");
		processor.getUnderlyingConfiguration().setResourceResolver(request -> refuse("access to " + request.uri));
		processor.getUnderlyingConfiguration().setCollectionFinder((context, uri) -> refuse("collection()"));
		processor.registerExtensionFunction(PontisFunctions.attrFunction());
		processor.registerExtensionFunction(PontisFunctions.groupFunction());
		rules = new XPathRules(processor);

		try
		{
			XPathCompiler xpath = processor.newXPathCompiler();
			xpath.declareVariable(new QName("in"));

            jsonToXml = xpath.compile("json-to-xml($in)");
			xmlToJson = xpath.compile("xml-to-json($in)");

            XPathCompiler cif = processor.newXPathCompiler();
			cif.declareNamespace("cif", NS);

            canonical = cif.compile("//cif:attribute");
		}
		catch (SaxonApiException e)
		{
			throw new IllegalStateException(e);
		}
	}

	/**
	 * Get the Saxon processor (analysis).
	 *
	 * @return processor
	 */
	Processor processor()
	{
		return processor;
	}

	/**
	 * Run the OUT transformations of a message.
	 *
	 * @param message    message
	 * @param part       part read: <code>request</code> (outbound) or <code>inbound_response</code> (answer of an inbound message)
	 * @param attributes canonical attributes
	 * @return external body
	 * @throws PlatformException CIF-400 for an error of a transformation, an undeclared attribute or a timeout
	 */
	public Result out(AgentConfig.Message message, String part, Map<String, Object> attributes)
	{
		return out(message, "OUT", part, attributes);
	}

	/**
	 * Run the OUT or FAULT transformations of a message that produce an external body: OUT for a request or the answer
	 * of an inbound message, FAULT for the error of an inbound synchronous message (D-103), whose attributes are the
	 * reserved <code>error.code</code>, <code>error.reason</code> and <code>error.message</code>.
	 *
	 * @param message    message
	 * @param type       <code>OUT</code> or <code>FAULT</code>
	 * @param part       part read: <code>request</code>, <code>inbound_response</code>, or <code>error</code> for FAULT
	 * @param attributes canonical attributes
	 * @return external body; without transformation the attributes as JSON
	 * @throws PlatformException CIF-400 for an error of a transformation, an undeclared attribute or a timeout
	 */
	public Result out(AgentConfig.Message message, String type, String part, Map<String, Object> attributes)
	{
		List<AgentConfig.Transformation> list = message.transformations(type);
		if (list.isEmpty()) return new Result(json(JsonPaths.unflatten(attributes)), "application/json");

		Set<String> declared = declared(message, part);

        if ("FAULT".equals(type)) declared.addAll(ERROR_ATTRIBUTES);

        PontisFunctions.Call call = new PontisFunctions.Call(attributes, declared, part);
		String body = null;

        for (AgentConfig.Transformation transformation : list)
		{
			if (isXslt(transformation.language()))
			{
				XdmNode source = body == null ? attributesDocument(attributes) : document(body, transformation);
				body = runXslt(message, transformation, source, call, true).body();
			}
			else
			{
				Object input = body == null ? new LinkedHashMap<>(attributes) : parseJson(body, transformation);
				body = json(runJsonata(message, transformation, input, call));
			}
		}
		return new Result(body, contentType(body));
	}

	/**
	 * Read an external body as XML: SOAP / XML as it is, JSON in its W3C XML representation (D-09, namespace
	 * {@link #FN_NS}, prefix <code>fn</code> in the rules).
	 *
	 * @param body external body
	 * @return document
	 * @throws PlatformException CIF-400 when the body is neither XML nor JSON
	 */
	public XdmNode representation(String body)
	{
		if (body == null || body.trim().isEmpty()) throw new PlatformException(PlatformException.Code.CIF_400, "body", "empty body");

        if (!isJson(body) && !body.trim().startsWith("<"))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "body", "the body is neither JSON nor XML");
		}
		try
		{
			return document(body, null);
		}
		catch (PlatformException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "body", "the body cannot be read as " + (isJson(body) ? "JSON" : "XML"));
		}
	}

	/**
	 * Evaluate an XPath rule of an inbound message (identification, dedup, ordering) on a document. Prefixes known to
	 * the rules: <code>fn</code> (JSON representation), <code>soap</code> (SOAP 1.1), <code>soap12</code> (SOAP 1.2);
	 * other namespaces with <code>*:name</code> or <code>Q{uri}name</code>. Same sandbox as the transformations.
	 *
	 * @param document document of {@link #representation}
	 * @param rule     XPath expression
	 * @return result of the rule
	 * @throws PlatformException CIF-400 (<code>rule</code>) when the rule does not compile or fails
	 */
	public XdmValue evaluate(XdmNode document, String rule)
	{
		return rules.evaluate(document, rule);
	}

	/**
	 * Tell whether an identification rule matches (effective boolean value).
	 *
	 * @param document document
	 * @param rule     XPath expression
	 * @return <code>true</code> when it matches
	 */
	public boolean matches(XdmNode document, String rule)
	{
		return rules.matches(document, rule);
	}

	/**
	 * Get the text value of a rule (event id, event time): string value of the first item.
	 *
	 * @param document document
	 * @param rule     XPath expression
	 * @return value, <code>null</code> when the rule selects nothing or an empty text
	 */
	public String text(XdmNode document, String rule)
	{
		return rules.text(document, rule);
	}

	/**
	 * Run the IN or FAULT transformations of a message on an external answer.
	 *
	 * @param message message
	 * @param type    <code>IN</code> or <code>FAULT</code>
	 * @param part    part produced: <code>response</code> or <code>inbound</code> (for FAULT: the error)
	 * @param body    external body, XML or JSON
	 * @return canonical attributes, typed as declared
	 * @throws PlatformException CIF-400 for an error of a transformation, an answer that cannot be read or a timeout
	 */
	public Map<String, Object> in(AgentConfig.Message message, String type, String part, String body)
	{
		List<AgentConfig.Transformation> list = message.transformations(type);
		Map<String, Object> attributes;

        if (list.isEmpty())
		{
			if (!isJson(body))
			{
				throw new PlatformException(PlatformException.Code.CIF_400, "transformation", "an XML answer needs an " + type + " transformation");
			}

			attributes = JsonPaths.flatten(parseJson(body, null));
		}
		else
		{
			PontisFunctions.Call call = new PontisFunctions.Call(Map.of(), Set.of(), part);

            String current = body;
			attributes = null;

			for (int i = 0; i < list.size(); i++)
			{
				AgentConfig.Transformation transformation = list.get(i);
				boolean last = i == list.size() - 1;

				if (isXslt(transformation.language()))
				{
					XsltRun run = runXslt(message, transformation, document(current, transformation), call, !last);
					if (last) attributes = canonicalAttributes(run.node(), transformation);
					else current = run.body();
				}
				else
				{
					Object result = runJsonata(message, transformation, parseJson(current, transformation), call);
					if (last)
					{
						if (!(result instanceof Map)) throw failure(transformation, "the result must be an object of attributes");
						attributes = JsonPaths.flatten(result);
					}
					else current = json(result);
				}
			}
		}

		return typed(attributes, message.attributes(part));
	}

	/**
	 * Build the canonical error of a FAULT result: reserved attributes <code>error.code</code> (a CIF code, default
	 * CIF-502), <code>error.reason</code> (default <code>external</code>) and <code>error.message</code>.
	 *
	 * @param attributes result of the FAULT transformations
	 * @param fallback   message used when <code>error.message</code> is missing
	 * @return error
	 */
	public static PlatformError fault(Map<String, Object> attributes, String fallback)
	{
		String code = text(attributes.get("error.code"), PlatformException.Code.CIF_502.code());

        PlatformException.Code known = PlatformException.Code.of(code);

        if (known == null) known = PlatformException.Code.CIF_502;

        return new PlatformError(known.code(), text(attributes.get("error.reason"), "external"),
				Masking.mask(text(attributes.get("error.message"), fallback)), known.retryable());
	}

	/**
	 * Build the canonical error of a FAULT result, with the default failure of the connector: its code and retry are
	 * used when the transformation gives no (known) <code>error.code</code>.
	 *
	 * @param attributes result of the FAULT transformations
	 * @param fallback   default failure of the answer
	 * @return error
	 */
	public static PlatformException fault(Map<String, Object> attributes, PlatformException fallback)
	{
		PlatformException.Code known = PlatformException.Code.of(text(attributes.get("error.code"), ""));

        String reason = text(attributes.get("error.reason"), "external");
		String message = text(attributes.get("error.message"), fallback.getMessage());

        if (known == null) return new PlatformException(fallback.getCode(), reason, message, fallback.isRetryable(), fallback.getRetryAfter(), null);

        return new PlatformException(known, reason, message);
	}

	/**
	 * Compile an XSLT source with the sandbox of the engine.
	 *
	 * @param source source
	 * @param errors compilation errors and warnings, filled
	 * @return executable, <code>null</code> when the source does not compile
	 */
	XsltExecutable compile(String source, List<XmlProcessingError> errors)
	{
		XsltCompiler compiler = processor.newXsltCompiler();
		compiler.setCompileWithTracing(true);
		compiler.setResourceResolver(request -> refuse("access to " + request.uri));
		compiler.setErrorReporter(errors::add);

        try
		{
			return compiler.compile(new StreamSource(new StringReader(source)));
		}
		catch (SaxonApiException e)
		{
			return null;
		}
	}

	private record XsltRun(XdmNode node, String body)
	{
        //nothing to be done here
	}

	private XsltRun runXslt(AgentConfig.Message message, AgentConfig.Transformation transformation, XdmNode source, PontisFunctions.Call call, boolean serialize)
	{
		XsltExecutable executable = (XsltExecutable) cache.computeIfAbsent(key(message, transformation), k ->
		{
			List<XmlProcessingError> errors = new ArrayList<>();
			XsltExecutable compiled = compile(transformation.source(), errors);

            if (compiled == null) throw failure(transformation, "does not compile: " + firstError(errors));

            return compiled;
		});

		Xslt30Transformer transformer = executable.load30();
		transformer.setResourceResolver(request -> refuse("access to " + request.uri));
		transformer.setResultDocumentHandler(uri ->
		{
			throw new SaxonApiUncheckedException(new SaxonApiException("xsl:result-document is not allowed"));
		});

		transformer.setMessageHandler(msg -> log.debug("{}: xsl:message {}", transformation.name(), Masking.mask(msg.getStringValue())));
		transformer.setErrorReporter(error -> log.debug("{}: {}", transformation.name(), Masking.mask(error.getMessage())));
		transformer.setTraceListener(new Deadline(System.currentTimeMillis() + timeout.get().toMillis()));

		PontisFunctions.CALL.set(call);
		try
		{
			if (serialize)
			{
				StringWriter writer = new StringWriter();
				Serializer serializer = transformer.newSerializer(writer);
				transformer.applyTemplates(source, serializer);
				String body = writer.toString();

                return new XsltRun(null, jsonRepresentation(body) ? toJson(body, transformation) : body);
			}

			XdmDestination destination = new XdmDestination();
			transformer.applyTemplates(source, destination);

            return new XsltRun(destination.getXdmNode(), null);
		}
		catch (SaxonApiException | SaxonApiUncheckedException | UncheckedXPathException e)
		{
			throw failure(transformation, cause(e));
		}
		catch (StackOverflowError e)
		{
			throw failure(transformation, "recursion too deep");
		}
		finally
		{
			PontisFunctions.CALL.remove();
		}
	}

	private Object runJsonata(AgentConfig.Message message, AgentConfig.Transformation transformation, Object input, PontisFunctions.Call call)
	{
		Jsonata expression = (Jsonata) cache.computeIfAbsent(key(message, transformation), k ->
		{
			try
			{
				return Jsonata.jsonata(transformation.source());
			}
			catch (RuntimeException e)
			{
				throw failure(transformation, "does not compile: " + e.getMessage());
			}
		});

		Jsonata.Frame frame = expression.createFrame();
		frame.setRuntimeBounds(timeout.get().toMillis(), JSONATA_MAX_DEPTH);
		frame.bind("attr", (Jsonata.Fn1<String, Object>) name -> PontisFunctions.attr(call, name));
		frame.bind("group", (Jsonata.Fn1<String, Object>) prefix -> PontisFunctions.group(call, prefix));

        try
		{
			return plain(expression.evaluate(input, frame));
		}
		catch (PlatformException e)
		{
			throw e;
		}
		catch (RuntimeException | StackOverflowError e)
		{
			if (e.getCause() instanceof PlatformException) throw (PlatformException) e.getCause();

            throw failure(transformation, e.getMessage());
		}
	}

	private XdmNode attributesDocument(Map<String, Object> attributes)
	{
		StringBuilder xml = new StringBuilder("<cif:attributes xmlns:cif=\"" + NS + "\">");

		for (Map.Entry<String, Object> attribute : attributes.entrySet())
		{
			xml.append("<cif:attribute name=\"").append(escape(attribute.getKey())).append("\">");
			if (attribute.getValue() != null) xml.append(escape(String.valueOf(attribute.getValue())));
			xml.append("</cif:attribute>");
		}

		xml.append("</cif:attributes>");

		return parseXml(xml.toString(), null);
	}

	private XdmNode document(String body, AgentConfig.Transformation transformation)
	{
		if (!isJson(body)) return parseXml(body, transformation);
		try
		{
			XPathSelector selector = jsonToXml.load();
			selector.setVariable(new QName("in"), new XdmAtomicValue(body));

            return (XdmNode) selector.evaluateSingle();
		}
		catch (SaxonApiException e)
		{
			throw failure(transformation, "the JSON input cannot be read: " + e.getMessage());
		}
	}

	private XdmNode parseXml(String xml, AgentConfig.Transformation transformation)
	{
		try
		{
			SAXParserFactory factory = SAXParserFactory.newInstance();

			factory.setNamespaceAware(true);
			factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
			factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
			factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);

            XMLReader reader = factory.newSAXParser().getXMLReader();
			DocumentBuilder builder = processor.newDocumentBuilder();

            return builder.build(new SAXSource(reader, new InputSource(new StringReader(xml))));
		}
		catch (SaxonApiException | ParserConfigurationException | SAXException e)
		{
			String message = "the XML input cannot be read: " + e.getMessage();

            if (transformation == null) throw new PlatformException(PlatformException.Code.CIF_400, "transformation", Masking.mask(message));

            throw failure(transformation, message);
		}
	}

	private boolean jsonRepresentation(String body)
	{
		String text = body.trim();

		if (!text.startsWith("<")) return false;

		try
		{
			XdmNode document = parseXml(text, null);

			for (XdmNode child : document.children())
			{
				if (child.getNodeKind() == XdmNodeKind.ELEMENT) return FN_NS.equals(child.getNodeName().getNamespace());
			}
		}
		catch (PlatformException e)
		{
			return false;
		}
		return false;
	}

	private String toJson(String xml, AgentConfig.Transformation transformation)
	{
		try
		{
			XPathSelector selector = xmlToJson.load();
			selector.setVariable(new QName("in"), parseXml(xml, transformation));

			return selector.evaluateSingle().getStringValue();
		}
		catch (SaxonApiException e)
		{
			throw failure(transformation, "the result is not a valid JSON representation: " + e.getMessage());
		}
	}

	private Map<String, Object> canonicalAttributes(XdmNode result, AgentConfig.Transformation transformation)
	{
		Map<String, Object> attributes = new LinkedHashMap<>();

		try
		{
			XPathSelector selector = canonical.load();
			selector.setContextItem(result);

			for (XdmItem item : selector.evaluate())
			{
				XdmNode node = (XdmNode) item;
				String name = node.getAttributeValue(new QName("name"));

                if (name == null || name.isEmpty()) throw failure(transformation, "cif:attribute without name");

                attributes.put(name, node.getStringValue());
			}
		}
		catch (SaxonApiException e)
		{
			throw failure(transformation, e.getMessage());
		}

		return attributes;
	}

	/**
	 * Convert the values to the declared types of the part (<code>integer</code>, <code>decimal</code>,
	 * <code>boolean</code>); other values stay as they are.
	 */
	private static Map<String, Object> typed(Map<String, Object> attributes, List<AgentConfig.Attribute> declared)
	{
		Map<String, String> types = new LinkedHashMap<>();

		for (AgentConfig.Attribute attribute : declared)
		{
			types.put(JsonPaths.generic(attribute.name()), attribute.type());
		}

		Map<String, Object> result = new LinkedHashMap<>();
		for (Map.Entry<String, Object> attribute : attributes.entrySet())
		{
			Object value = attribute.getValue();
			String type = types.get(JsonPaths.generic(attribute.getKey()));

            if (value instanceof String && type != null && !((String) value).isEmpty())
			{
				String text = ((String) value).trim();
				try
				{
					if ("integer".equals(type)) value = Long.valueOf(text);
					    else if ("decimal".equals(type)) value = new BigDecimal(text);
					        else if ("boolean".equals(type)) value = Boolean.valueOf(text);
				}
				catch (NumberFormatException e)
				{
					throw new PlatformException(PlatformException.Code.CIF_400, "attributes", "attribute " + attribute.getKey() + " is not " + type);
				}
			}

			result.put(attribute.getKey(), value);
		}

		return result;
	}

	private static Set<String> declared(AgentConfig.Message message, String part)
	{
		Set<String> names = new HashSet<>();

		for (AgentConfig.Attribute attribute : message.attributes(part))
		{
			names.add(JsonPaths.generic(attribute.name()));
		}

		return names;
	}

	@SuppressWarnings("unchecked")
	private static Object plain(Object value)
	{
		if (value == null || value == Jsonata.NULL_VALUE) return null;

		if (value instanceof Map)
		{
			Map<String, Object> map = new LinkedHashMap<>();
			((Map<String, Object>) value).forEach((k, v) -> map.put(k, plain(v)));
			return map;
		}

		if (value instanceof List)
		{
			List<Object> list = new ArrayList<>();

			for (Object item : (List<Object>) value)
			{
				list.add(plain(item));
			}

			return list;
		}

		return value;
	}

	private static Object parseJson(String body, AgentConfig.Transformation transformation)
	{
		try
		{
			return MAPPER.readValue(body, Object.class);
		}
		catch (JsonProcessingException e)
		{
			String message = "the input is not JSON (line " + e.getLocation().getLineNr() + ")";

            if (transformation == null) throw new PlatformException(PlatformException.Code.CIF_400, "transformation", message);

            throw failure(transformation, message);
		}
	}

	private static String json(Object value)
	{
		try
		{
			return MAPPER.writeValueAsString(value);
		}
		catch (JsonProcessingException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "transformation", "result cannot be written as JSON");
		}
	}

	/**
	 * Tell whether a body is JSON.
	 *
	 * @param body body
	 * @return <code>true</code> when it starts with <code>{</code> or <code>[</code>
	 */
	public static boolean isJson(String body)
	{
		String text = body == null ? "" : body.trim();

        return text.startsWith("{") || text.startsWith("[");
	}

	/**
	 * Tell whether a language is XSLT.
	 *
	 * @param language <code>xslt2</code>, <code>xslt3</code>, <code>jsonata</code>
	 * @return <code>true</code> for XSLT
	 */
	public static boolean isXslt(String language)
	{
		return language != null && language.toLowerCase().startsWith("xslt");
	}

	private static String contentType(String body)
	{
		if (isJson(body)) return "application/json";

        return body != null && body.trim().startsWith("<") ? "application/xml" : "text/plain";
	}

	private static String key(AgentConfig.Message message, AgentConfig.Transformation transformation)
	{
		return message.sysId() + "|" + transformation.type() + "|" + transformation.name() + "|" + transformation.version() + "|"
				+ transformation.order();
	}

	/**
	 * Remove the compiled transformations (configuration refresh).
	 */
	public void clear()
	{
		cache.clear();
		rules.clear();
	}

	private static PlatformException failure(AgentConfig.Transformation transformation, String message)
	{
		return new PlatformException(PlatformException.Code.CIF_400, "transformation", Masking.mask("transformation " + transformation.name() + " v"
				+ transformation.version() + ": " + message));
	}

	static String cause(Throwable e)
	{
		Throwable cause = e;

        while (cause.getCause() != null && cause.getCause() != cause) cause = cause.getCause();

        String message = cause.getMessage() != null ? cause.getMessage() : e.getMessage();

        return message != null ? message : e.getClass().getSimpleName();
	}

	private static String firstError(List<XmlProcessingError> errors)
	{
		for (XmlProcessingError error : errors)
		{
			if (!error.isWarning())
			{
				return error.getMessage() + (error.getLocation() != null ? " (line " + error.getLocation().getLineNumber() + ")" : "");
			}
		}

		return "unknown error";
	}

	private static String text(Object value, String fallback)
	{
		return value != null && !String.valueOf(value).isEmpty() ? String.valueOf(value) : fallback;
	}

	private static String escape(String text)
	{
		return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
	}

	private static <T> T refuse(String what) throws XPathException
	{
		throw new XPathException(what + " is not allowed in a transformation");
	}

	/**
	 * Limit of one XSLT run: checked at each instruction (stylesheets are compiled with tracing).
	 */
	private static final class Deadline implements TraceListener
	{
		private final long deadline;

		Deadline(long deadline)
		{
			this.deadline = deadline;
		}

		@Override
		public void enter(Traceable traceable, Map<String, Object> properties, XPathContext context)
		{
			check();
		}

		@Override
		public void startCurrentItem(Item item)
		{
			check();
		}

		private void check()
		{
			if (System.currentTimeMillis() > deadline) throw new UncheckedXPathException(new XPathException("time limit of the transformation exceeded"));
		}
	}
}

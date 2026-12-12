package com.acn.pontis.connector.odata;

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
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Connector <code>odata</code> (feature <code>pontis-odata</code>, D-122): OData v4 services (SAP Gateway and S/4HANA,
 * Microsoft Dynamics 365 / Dataverse, other services), on the transport of the http connector (address, authentication,
 * OAuth2 tokens, proxy, certificates and HTTP errors as for http). The service root is the base URL of the instance.
 * <ul>
 * <li>GetEntry reads <code>EntitySet(key)</code>, GetEntryList queries the entity set with <code>$filter</code>,
 * <code>$select</code>, <code>$expand</code>, <code>$orderby</code>, <code>$top</code> and follows
 * <code>@odata.nextLink</code>; CreateEntry posts, UpdateEntry patches, DeleteEntry deletes.</li>
 * <li>Keys and filters are templates with <code>{attribute}</code>: a value inside quotes is an OData string (quotes
 * doubled), outside quotes it must be a number, a GUID or a boolean; a request never changes the structure of a URL.</li>
 * <li>Writes send <code>If-Match</code> (the <code>@odata.etag</code> of the request, else <code>*</code>) and, with
 * <code>odata.csrf</code>, the CSRF token of SAP Gateway, fetched once and renewed when refused.</li>
 * </ul>
 */
public class ODataConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "odata";
	static final String CSRF = "odata.csrf";
	static final String ENTITY_SET = "odata.entitySet";
	static final String KEY = "odata.key";
	static final String FILTER = "odata.filter";
	static final String SELECT = "odata.select";
	static final String EXPAND = "odata.expand";
	static final String ORDER_BY = "odata.orderby";
	static final String TOP = "odata.top";
	static final String MAX_PAGES = "odata.maxPages";
	static final String EXCLUDE = "odata.exclude";
	static final String RETURN = "odata.returnRepresentation";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";
	static final String POLL_TIME_FIELD = "poll.timeField";

	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_.]*)\\}");
	private static final Pattern LITERAL = Pattern.compile("-?[0-9]+(\\.[0-9]+)?([eE][+-]?[0-9]+)?|[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}|true|false|null"
			+ "|[0-9]{4}-[0-9]{2}-[0-9]{2}(T[0-9:.]+(Z|[+-][0-9]{2}:[0-9]{2}))?");
	private static final String CSRF_HEADER = "X-CSRF-Token";

	private final PontisConnector http;
	private final ConnectorDescriptor descriptor;
	private final Map<String, String> csrfTokens = new ConcurrentHashMap<>();

	/**
	 * Create the connector.
	 *
	 * @param http    the built-in http connector, its transport
	 * @param version version of the connector bundle
	 */
	public ODataConnector(PontisConnector http, String version)
	{
		this.http = http;
		this.descriptor = descriptor(http.descriptor(), version);
	}

	@Override
	public ConnectorDescriptor descriptor()
	{
		return descriptor;
	}

	@Override
	public ConnectorResult execute(ConnectorCall call)
	{
		String type = call.messageType() != null ? call.messageType() : "";
		boolean poll = call.messageSetting(PontisConnector.POLL_SINCE, null) != null && call.messageSetting(POLL_PATH, null) != null;
		String set = poll ? path(call.messageSetting(POLL_PATH, null)) : call.messageSetting(ENTITY_SET, null);
		if (set == null || set.trim().isEmpty()) set = call.uri() != null ? path(call.uri()) : null;
		if (set == null || set.trim().isEmpty()) throw config("message " + call.messageId() + " has no " + ENTITY_SET);
		if (!set.matches("[A-Za-z0-9_./]+")) throw config(ENTITY_SET + " not valid");
		JsonNode request = request(call.body());
		switch (type)
		{
			case "GetEntry":
				return send(call, "GET", set + "(" + key(call, request) + ")" + options(call, request, false), null);
			case "GetEntryList":
				return list(call, set, request);
			case "CreateEntry":
				return send(call, "POST", set, body(call, request));
			case "UpdateEntry":
				return send(call, "PATCH", set + "(" + key(call, request) + ")", body(call, request));
			case "DeleteEntry":
				return send(call, "DELETE", set + "(" + key(call, request) + ")", null);
			default:
				throw config("message type " + type + " not supported by odata");
		}
	}

	/**
	 * Connectivity test: the steps of the http connector (dns, tcp / tls, token), then <code>metadata</code>: the
	 * service document <code>$metadata</code> with the authentication.
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		for (TestStep step : http.test(withUri(call, null)))
		{
			if (!"health".equals(step.name())) steps.add(step);
			if (TestStep.FAILED.equals(step.status())) return steps;
		}
		long start = System.nanoTime();
		ConnectorResult answer = http.execute(httpCall(call, "GET", "$metadata", null, Map.of("Accept", "application/xml")));
		if (answer.success()) steps.add(TestStep.ok("metadata", start, "$metadata"));
		else steps.add(TestStep.failed("metadata", start, answer.failure() != null ? answer.failure()
				: new ConnectorException("CIF-502", "metadata", "HTTP " + answer.status(), false)));
		return steps;
	}

	/**
	 * Query an entity set, following <code>@odata.nextLink</code>; the answer is the array of the entities.
	 */
	private ConnectorResult list(ConnectorCall call, String set, JsonNode request)
	{
		int maxPages = number(call.messageSetting(MAX_PAGES, null), MAX_PAGES, 20, 1, 1000);
		String uri = set + options(call, request, true);
		ArrayNode items = MAPPER.createArrayNode();
		ConnectorResult last = null;
		for (int page = 0; page < maxPages && uri != null; page++)
		{
			last = send(call, "GET", uri, null);
			if (!last.success()) return last;
			JsonNode json = parse(last.body());
			JsonNode value = json.get("value");
			if (value == null || !value.isArray()) throw new ConnectorException("CIF-502", "odata", "answer without value", false);
			items.addAll((ArrayNode) value);
			String next = json.path("@odata.nextLink").asText(null);
			uri = next != null ? relative(call, next) : null;
			if (uri != null && page + 1 == maxPages)
			{
				throw new ConnectorException("CIF-413", "paging", "more than " + maxPages + " pages (" + MAX_PAGES + ")", false);
			}
		}
		return ConnectorResult.ok(200, last != null ? last.headers() : Map.of(), items.toString(), "application/json");
	}

	private ConnectorResult send(ConnectorCall call, String method, String uri, String body)
	{
		Map<String, String> headers = new LinkedHashMap<>(call.headers());
		headers.putIfAbsent("Accept", "application/json");
		headers.putIfAbsent("OData-Version", "4.0");
		boolean write = !"GET".equals(method);
		if (write && !"POST".equals(method))
		{
			JsonNode etag = request(call.body()).get("@odata.etag");
			headers.putIfAbsent("If-Match", etag != null && etag.isTextual() ? etag.asText() : "*");
		}
		if (write && !"DELETE".equals(method) && Boolean.parseBoolean(call.messageSetting(RETURN, "true")))
		{
			headers.putIfAbsent("Prefer", "return=representation");
		}
		boolean csrf = write && Boolean.parseBoolean(call.setting(CSRF, "false"));
		if (csrf) headers.put(CSRF_HEADER, csrfToken(call, false));
		ConnectorResult answer;
		try
		{
			answer = http.execute(httpCall(call, method, uri, body, headers));
		}
		catch (ConnectorException e)
		{
			// SAP Gateway refuses an expired CSRF token with 403: one new token, one more attempt
			if (!csrf || !"CIF-403".equals(e.getCode())) throw e;
			headers.put(CSRF_HEADER, csrfToken(call, true));
			answer = http.execute(httpCall(call, method, uri, body, headers));
		}
		if (!answer.success()) return fault(answer);
		if (answer.success() && answer.status() == 204 && !"DELETE".equals(method))
		{
			// no representation: the key of the entity, from OData-EntityId
			String entity = header(answer, "OData-EntityId");
			return ConnectorResult.ok(200, answer.headers(), MAPPER.createObjectNode().put("entityId", entity).toString(), "application/json");
		}
		if (answer.success() && "DELETE".equals(method))
		{
			return ConnectorResult.ok(200, answer.headers(), "{\"deleted\":true}", "application/json");
		}
		return answer;
	}

	/**
	 * CIF code of an OData error answer: 400 → CIF-400, 404 → CIF-404, 409 and 412 (ETag) → CIF-409, with the message
	 * of the OData error; other answers keep the failure of the http connector.
	 */
	private static ConnectorResult fault(ConnectorResult answer)
	{
		String code;
		switch (answer.status())
		{
			case 400:
				code = "CIF-400";
				break;
			case 404:
				code = "CIF-404";
				break;
			case 409:
			case 412:
				code = "CIF-409";
				break;
			default:
				return answer;
		}
		String message = "HTTP " + answer.status();
		try
		{
			JsonNode error = MAPPER.readTree(answer.body() != null ? answer.body() : "{}").path("error");
			message = error.path("message").isTextual() ? error.path("message").asText() : error.path("message").path("value").asText(message);
		}
		catch (JsonProcessingException e)
		{
			// not an OData error body
		}
		return ConnectorResult.fault(answer.status(), answer.headers(), answer.body(), answer.contentType(),
				new ConnectorException(code, "odata", message, false));
	}

	/**
	 * CSRF token of SAP Gateway: <code>GET</code> on the service root with <code>X-CSRF-Token: Fetch</code>, kept per
	 * profile (the session cookie is kept by the HTTP client of the profile).
	 */
	private String csrfToken(ConnectorCall call, boolean renew)
	{
		String token = renew ? null : csrfTokens.get(call.interfaceId());
		if (token != null) return token;
		ConnectorResult answer = http.execute(httpCall(call, "GET", "", null, Map.of(CSRF_HEADER, "Fetch", "Accept", "application/json")));
		token = header(answer, CSRF_HEADER);
		if (token == null || "required".equalsIgnoreCase(token))
		{
			throw new ConnectorException("CIF-502", "csrf", "the service gives no CSRF token (HTTP " + answer.status() + ")", answer.status() >= 500);
		}
		csrfTokens.put(call.interfaceId(), token);
		return token;
	}

	/**
	 * Query options; a poll adds the watermark to the filter (<code>{since}</code> in <code>odata.filter</code>).
	 */
	private static String options(ConnectorCall call, JsonNode request, boolean list)
	{
		List<String> options = new ArrayList<>();
		String filter = call.messageSetting(FILTER, null);
		String since = call.messageSetting(PontisConnector.POLL_SINCE, null);
		if (list && filter != null)
		{
			String text = since != null ? filter.replace("{since}", since) : filter;
			options.add("$filter=" + encode(resolve(text, request)));
		}
		add(options, "$select", call.messageSetting(SELECT, null));
		add(options, "$expand", call.messageSetting(EXPAND, null));
		if (list)
		{
			add(options, "$orderby", call.messageSetting(ORDER_BY, null));
			add(options, "$top", call.messageSetting(TOP, null));
		}
		return options.isEmpty() ? "" : "?" + String.join("&", options);
	}

	private static void add(List<String> options, String name, String value)
	{
		if (value == null || value.trim().isEmpty()) return;
		if (!value.matches("[A-Za-z0-9_.,/() $'*-]+")) throw config(name + " not valid");
		options.add(name + "=" + encode(value.trim()));
	}

	/**
	 * Key of the entity: <code>odata.key</code> with its placeholders as literals, e.g. <code>'{id}'</code>,
	 * <code>{guid}</code>, <code>CompanyCode='{cc}',FiscalYear={year}</code>; URL encoded.
	 */
	static String key(ConnectorCall call, JsonNode request)
	{
		String template = call.messageSetting(KEY, null);
		if (template == null) throw config("message " + call.messageId() + " has no " + KEY);
		return encode(resolve(template, request)).replace("%2C", ",").replace("%3D", "=").replace("%27", "'");
	}

	/**
	 * Resolve placeholders as OData literals: inside single quotes a string (quotes doubled), outside a number, GUID,
	 * date, boolean or null.
	 */
	static String resolve(String template, JsonNode request)
	{
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder out = new StringBuilder();
		while (matcher.find())
		{
			String name = matcher.group(1);
			JsonNode node = request;
			for (String step : name.split("\\."))
			{
				node = node != null ? node.get(step) : null;
			}
			if (node == null || node.isNull() || node.isContainerNode())
			{
				throw new ConnectorException("CIF-400", "parameters", "placeholder {" + name + "} missing in the request", false);
			}
			String value = node.asText();
			boolean quoted = quotes(template, matcher.start()) % 2 == 1;
			if (quoted) value = value.replace("'", "''");
			else if (!LITERAL.matcher(value).matches())
			{
				throw new ConnectorException("CIF-400", "parameters", "value of {" + name + "} is not an OData literal (quote it in the template)", false);
			}
			matcher.appendReplacement(out, Matcher.quoteReplacement(value));
		}
		matcher.appendTail(out);
		return out.toString();
	}

	private static int quotes(String text, int end)
	{
		int count = 0;
		for (int i = 0; i < end; i++)
		{
			if (text.charAt(i) == '\'') count++;
		}
		return count;
	}

	/**
	 * Body of a write: the request without the properties of <code>odata.exclude</code> (e.g. the key) and the OData
	 * annotations.
	 */
	private static String body(ConnectorCall call, JsonNode request)
	{
		if (!request.isObject()) throw new ConnectorException("CIF-400", "parameters", "the request of odata must be a JSON object", false);
		ObjectNode body = ((ObjectNode) request).deepCopy();
		Set<String> excluded = new TreeSet<>();
		String exclude = call.messageSetting(EXCLUDE, null);
		if (exclude != null)
		{
			for (String name : exclude.split(","))
			{
				excluded.add(name.trim());
			}
		}
		List<String> names = new ArrayList<>();
		body.fieldNames().forEachRemaining(names::add);
		for (String name : names)
		{
			// @odata.bind (navigation links) stays, the other annotations go
			boolean annotation = name.startsWith("@odata.") || (name.contains("@odata.") && !name.endsWith("@odata.bind"));
			if (excluded.contains(name) || annotation) body.remove(name);
		}
		return body.toString();
	}

	/**
	 * A next link of the service as a URI relative to the service root (<code>outbound.path</code>).
	 */
	static String relative(ConnectorCall call, String next)
	{
		if (!next.matches("(?i)[a-z][a-z0-9+.-]*://.*")) return next;
		URI uri = URI.create(next);
		String path = uri.getRawPath() + (uri.getRawQuery() != null ? "?" + uri.getRawQuery() : "");
		String root = "/" + call.setting("outbound.path", "").replaceAll("^/+|/+$", "");
		if ("/".equals(root)) return path.substring(1);
		if (path.startsWith(root + "/")) return path.substring(root.length() + 1);
		throw new ConnectorException("CIF-502", "paging", "next link outside the service root", false);
	}

	private static ConnectorCall httpCall(ConnectorCall call, String method, String uri, String body, Map<String, String> headers)
	{
		Map<String, String> settings = new LinkedHashMap<>(call.messageSettings());
		settings.put("method", method);
		settings.put("paging.type", "none");
		return new ConnectorCall(call.interfaceId(), call.correlationId(), call.messageId(), "GET".equals(method) ? "GetEntry" : "CreateEntry", uri,
				call.settings(), call.secretSettings(), settings, headers, body, body != null ? "application/json" : null, call.timeout(),
				call.trustCertificate(), call.clientCertAlias(), List.of());
	}

	private static ConnectorCall withUri(ConnectorCall call, String uri)
	{
		return new ConnectorCall(call.interfaceId(), call.correlationId(), call.messageId(), call.messageType(), uri, call.settings(),
				call.secretSettings(), call.messageSettings(), call.headers(), null, null, call.timeout(), call.trustCertificate(),
				call.clientCertAlias(), List.of());
	}

	private static String header(ConnectorResult answer, String name)
	{
		for (Map.Entry<String, String> header : answer.headers().entrySet())
		{
			if (header.getKey().equalsIgnoreCase(name)) return header.getValue();
		}
		return null;
	}

	private static String path(String uri)
	{
		int query = uri.indexOf('?');
		return (query >= 0 ? uri.substring(0, query) : uri).replaceAll("^/+", "");
	}

	private static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	private static JsonNode parse(String body)
	{
		try
		{
			return MAPPER.readTree(body);
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-502", "odata", "the answer of the service is not JSON", false);
		}
	}

	private static JsonNode request(String body)
	{
		if (body == null || body.trim().isEmpty()) return MAPPER.createObjectNode();
		try
		{
			return MAPPER.readTree(body);
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-400", "parameters", "the request of odata must be JSON", false);
		}
	}

	static int number(String value, String name, int defaultValue, int min, int max)
	{
		if (value == null || value.trim().isEmpty()) return defaultValue;
		try
		{
			int number = Integer.parseInt(value.trim());
			if (number < min || number > max) throw config(name + " must be between " + min + " and " + max);
			return number;
		}
		catch (NumberFormatException e)
		{
			throw config(name + " is not a number");
		}
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	private static ConnectorDescriptor descriptor(ConnectorDescriptor http, String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		for (PropertyDescriptor property : http.properties())
		{
			if (property.level() == PropertyDescriptor.Level.INSTANCE && property.direction() != PropertyDescriptor.Direction.INBOUND)
			{
				properties.add(property);
				order = Math.max(order, property.order());
			}
		}
		properties.add(new PropertyDescriptor(CSRF, "CSRF token", PropertyDescriptor.Type.BOOLEAN, PropertyDescriptor.Level.INSTANCE,
				PropertyDescriptor.Scope.CALL, null, false, "false", null, null, false, order += 10,
				"SAP Gateway: fetch the X-CSRF-Token before the writes"));
		properties.add(message(ENTITY_SET, "Entity set", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Entity set, e.g. A_BusinessPartner or accounts (else the outbound URI of the message)"));
		properties.add(message(KEY, "Key", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Key template: '{id}' (string), {guid} (number, GUID), CompanyCode='{cc}',FiscalYear={year}"));
		properties.add(message(FILTER, "Filter", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"$filter template, e.g. Status eq '{status}'; a poll: modifiedon gt {since}"));
		properties.add(message(SELECT, "Select", PropertyDescriptor.Type.STRING, null, null, order += 10, "$select, e.g. name,accountnumber"));
		properties.add(message(EXPAND, "Expand", PropertyDescriptor.Type.STRING, null, null, order += 10, "$expand"));
		properties.add(message(ORDER_BY, "Order by", PropertyDescriptor.Type.STRING, null, null, order += 10, "$orderby, e.g. modifiedon asc"));
		properties.add(message(TOP, "Top", PropertyDescriptor.Type.INTEGER, null, null, order += 10, "$top: most entities"));
		properties.add(message(MAX_PAGES, "Maximum pages", PropertyDescriptor.Type.INTEGER, "20", null, order += 10,
				"Pages followed by @odata.nextLink; beyond: CIF-413"));
		properties.add(message(EXCLUDE, "Excluded properties", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND,
				order += 10, "Properties of the request left out of the body of a write (e.g. the key)"));
		properties.add(message(RETURN, "Return representation", PropertyDescriptor.Type.BOOLEAN, "true", PropertyDescriptor.Direction.OUTBOUND,
				order += 10, "Writes ask for the entity in the answer (Prefer: return=representation)"));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: interval of the poll (at least 10 s)"));
		properties.add(message(POLL_PATH, "Polled entity set", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: entity set read; odata.filter with {since} selects the changes"));
		properties.add(message(POLL_TIME_FIELD, "Time field", PropertyDescriptor.Type.STRING, "lastUpdate", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: property with the time of change, e.g. modifiedon"));
		return new ConnectorDescriptor(NAME, "OData v4", version, ConnectorDescriptor.Directions.BOTH, "pontis-odata",
				"OData v4 services (SAP Gateway / S/4HANA, Dynamics 365): read, query, create, update, delete; polled changes", properties);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, null, null, false, order, description);
	}
}

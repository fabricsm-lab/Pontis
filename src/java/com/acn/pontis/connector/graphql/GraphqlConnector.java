package com.acn.pontis.connector.graphql;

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
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Connector <code>graphql</code> (feature <code>pontis-graphql</code>, D-122): queries and mutations of GraphQL APIs,
 * on the transport of the http connector (address, authentication, OAuth2 tokens, proxy, certificates and HTTP errors
 * as for http). The document of the operation is a setting of the message (<code>graphql.query</code>); the request
 * rendered by OUT is its <code>variables</code>, so a value of the request is never GraphQL syntax. The answer is
 * <code>data</code>, or the value at <code>graphql.resultPath</code>; <code>errors</code> give a fault with the CIF
 * code of their <code>extensions.code</code>.
 */
public class GraphqlConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "graphql";
	static final String ENDPOINT = "graphql.path";
	static final String QUERY = "graphql.query";
	static final String OPERATION = "graphql.operationName";
	static final String RESULT_PATH = "graphql.resultPath";
	static final String PARTIAL = "graphql.partial";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";
	static final String POLL_TIME_FIELD = "poll.timeField";

	private static final ObjectMapper MAPPER = new ObjectMapper();

	private final PontisConnector http;
	private final ConnectorDescriptor descriptor;

	/**
	 * Create the connector.
	 *
	 * @param http    the built-in http connector, its transport
	 * @param version version of the connector bundle
	 */
	public GraphqlConnector(PontisConnector http, String version)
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
		String query = call.messageSetting(QUERY, null);
		JsonNode request = request(call.body());
		ObjectNode body;
		if (query != null && !query.trim().isEmpty())
		{
			body = MAPPER.createObjectNode();
			body.put("query", query);
			ObjectNode variables = request.isObject() ? ((ObjectNode) request).deepCopy() : MAPPER.createObjectNode();
			String since = call.messageSetting(PontisConnector.POLL_SINCE, null);
			if (since != null) variables.put("since", since);
			body.set("variables", variables);
			String operation = call.messageSetting(OPERATION, null);
			if (operation != null) body.put("operationName", operation);
		}
		else if (request.isObject() && request.hasNonNull("query"))
		{
			// the OUT transformation renders the whole GraphQL request
			body = (ObjectNode) request;
		}
		else
		{
			throw config("message " + call.messageId() + " has no " + QUERY);
		}

		ConnectorResult answer = http.execute(post(call, body.toString()));
		if (!answer.success()) return answer;
		return answer(call, answer);
	}

	/**
	 * Connectivity test: the steps of the http connector (dns, tcp / tls, token), then <code>graphql</code>: the
	 * query <code>{ __typename }</code> on the endpoint, with the authentication.
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		for (TestStep step : http.test(withUri(call, null, null)))
		{
			if (!"health".equals(step.name())) steps.add(step);
			if (TestStep.FAILED.equals(step.status())) return steps;
		}
		long start = System.nanoTime();
		try
		{
			ConnectorResult answer = http.execute(post(call, "{\"query\":\"{ __typename }\"}"));
			if (!answer.success())
			{
				throw answer.failure() != null ? answer.failure() : new ConnectorException("CIF-502", "graphql", "HTTP " + answer.status(), false);
			}
			JsonNode json = MAPPER.readTree(answer.body());
			if (json.hasNonNull("errors") && !json.hasNonNull("data")) throw errors(json.get("errors"));
			steps.add(TestStep.ok("graphql", start, json.path("data").path("__typename").asText(null)));
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed("graphql", start, e));
		}
		catch (JsonProcessingException e)
		{
			steps.add(TestStep.failed("graphql", start, new ConnectorException("CIF-502", "graphql", "the endpoint does not answer JSON", false)));
		}
		return steps;
	}

	private ConnectorResult answer(ConnectorCall call, ConnectorResult answer)
	{
		JsonNode json;
		try
		{
			json = MAPPER.readTree(answer.body());
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-502", "graphql", "the answer of the endpoint is not JSON", false);
		}
		JsonNode errors = json.get("errors");
		boolean hasErrors = errors != null && errors.isArray() && !errors.isEmpty();
		JsonNode data = json.get("data");
		boolean partial = "data".equalsIgnoreCase(call.messageSetting(PARTIAL, "fault"));
		if (hasErrors && (data == null || data.isNull() || !partial))
		{
			ConnectorException failure = errors(errors);
			int status = Integer.parseInt(failure.getCode().substring(4));
			return ConnectorResult.fault(status, answer.headers(), json.toString(), "application/json", failure);
		}
		JsonNode result = data;
		String path = call.messageSetting(RESULT_PATH, null);
		if (path != null && !path.trim().isEmpty())
		{
			for (String step : path.trim().split("\\."))
			{
				result = result != null ? result.get(step) : null;
			}
		}
		if (result == null || result.isNull())
		{
			if ("GetEntry".equals(call.messageType()))
			{
				return ConnectorResult.fault(404, answer.headers(), "{}", "application/json",
						new ConnectorException("CIF-404", "graphql", "no result at " + (path != null ? path : "data"), false));
			}
			result = MAPPER.nullNode();
		}
		return ConnectorResult.ok(200, answer.headers(), result.toString(), "application/json");
	}

	/**
	 * CIF code of the first GraphQL error: <code>extensions.code</code> (Apollo and most servers) or
	 * <code>extensions.classification</code> (graphql-java).
	 */
	static ConnectorException errors(JsonNode errors)
	{
		JsonNode first = errors.isArray() && !errors.isEmpty() ? errors.get(0) : errors;
		String code = first.path("extensions").path("code").asText(first.path("extensions").path("classification").asText("")).toUpperCase(Locale.ROOT);
		String message = first.path("message").asText("GraphQL error");
		String cif;
		switch (code)
		{
			case "UNAUTHENTICATED":
				cif = "CIF-401";
				break;
			case "FORBIDDEN":
			case "UNAUTHORIZED":
				cif = "CIF-403";
				break;
			case "NOT_FOUND":
			case "NOTFOUND":
				cif = "CIF-404";
				break;
			case "CONFLICT":
				cif = "CIF-409";
				break;
			case "BAD_USER_INPUT":
			case "GRAPHQL_VALIDATION_FAILED":
			case "GRAPHQL_PARSE_FAILED":
			case "VALIDATIONERROR":
			case "BAD_REQUEST":
				cif = "CIF-400";
				break;
			default:
				cif = "CIF-502";
		}
		return new ConnectorException(cif, "graphql", message + (errors.size() > 1 ? " (+" + (errors.size() - 1) + " errors)" : ""), false);
	}

	private static ConnectorCall post(ConnectorCall call, String body)
	{
		Map<String, String> settings = new LinkedHashMap<>(call.messageSettings());
		settings.put("method", "POST");
		// the poll service lists items with the GraphQL answer, not with HTTP paging
		settings.put("paging.type", "none");
		Map<String, String> headers = new LinkedHashMap<>(call.headers());
		headers.putIfAbsent("Accept", "application/json");
		String path = endpoint(call);
		return new ConnectorCall(call.interfaceId(), call.correlationId(), call.messageId(), "CreateEntry", path, call.settings(),
				call.secretSettings(), settings, headers, body, "application/json", call.timeout(), call.trustCertificate(),
				call.clientCertAlias(), List.of());
	}

	private static ConnectorCall withUri(ConnectorCall call, String uri, String body)
	{
		return new ConnectorCall(call.interfaceId(), call.correlationId(), call.messageId(), call.messageType(), uri, call.settings(),
				call.secretSettings(), call.messageSettings(), call.headers(), body, call.contentType(), call.timeout(), call.trustCertificate(),
				call.clientCertAlias(), call.files());
	}

	/**
	 * Path of the endpoint: the outbound URI of the message (the poll path for a poll, without its query), else
	 * <code>graphql.path</code> of the instance.
	 */
	private static String endpoint(ConnectorCall call)
	{
		String path = call.uri();
		if (path == null || path.trim().isEmpty()) path = call.setting(ENDPOINT, "graphql");
		int query = path.indexOf('?');
		return query >= 0 ? path.substring(0, query) : path;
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
			throw new ConnectorException("CIF-400", "parameters", "the request of graphql must be JSON (the variables)", false);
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
		properties.add(new PropertyDescriptor(ENDPOINT, "Endpoint path", PropertyDescriptor.Type.STRING, PropertyDescriptor.Level.INSTANCE,
				PropertyDescriptor.Scope.CALL, null, false, "graphql", null, null, false, order += 10,
				"Path of the GraphQL endpoint, relative to the base URL (the outbound URI of a message replaces it)"));
		properties.add(message(QUERY, "Query", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"GraphQL document (query or mutation) with its variables, e.g. mutation($id: ID!) { close(id: $id) { id state } }; "
						+ "the OUT request is the variables, $since the watermark of a poll"));
		properties.add(message(OPERATION, "Operation name", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Operation of a document with several operations"));
		properties.add(message(RESULT_PATH, "Result path", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Dotted path in data of the answer, e.g. tickets.nodes (a list for GetEntryList and a poll)"));
		properties.add(message(PARTIAL, "Partial answers", PropertyDescriptor.Type.CHOICE, "fault", null, order += 10,
				"Answer with data and errors: fault (default) or data"));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: interval of the poll (at least 10 s); graphql.query reads the changes since $since"));
		properties.add(message(POLL_PATH, "Polled endpoint", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: endpoint path of the poll (usually graphql)"));
		properties.add(message(POLL_TIME_FIELD, "Time field", PropertyDescriptor.Type.STRING, "lastUpdate", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: field of an item with its time of change (ISO-8601)"));
		return new ConnectorDescriptor(NAME, "GraphQL", version, ConnectorDescriptor.Directions.BOTH, "pontis-graphql",
				"GraphQL queries and mutations over HTTP, with the authentication of the http connector; polled changes", properties);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description)
	{
		List<String> choices = PARTIAL.equals(name) ? List.of("fault", "data") : null;
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, false, order, description);
	}
}

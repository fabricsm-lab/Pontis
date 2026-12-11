package com.acn.pontis.runtime.connector.tmf;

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
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Built-in <code>tmf</code> connector (D-81, D-82): the TMF Open API conventions on top of the transport of the
 * <code>http</code> connector (authentication, TLS, client certificate, proxy, OAuth2 tokens).
 * <ul>
 * <li>Paths: <code>{base}/{resource}</code> and <code>{base}/{resource}/{id}</code>; the base URL is the
 * <code>outbound.*</code> of the connector instance (e.g. <code>/tmf-api/troubleTicket/v4</code>), the path is the
 * outbound URI of the message (e.g. <code>troubleTicket/{id}</code>), else its <code>resource</code> setting.</li>
 * <li>Operations: CreateEntry → POST, UpdateEntry → PATCH <code>application/merge-patch+json</code>, GetEntry →
 * GET, GetEntryList → GET with offset / limit paging (stops at <code>X-Total-Count</code>), DeleteEntry →
 * DELETE.</li>
 * <li>Errors: the TMF error body (code, reason, message) gives the text; 400, 404 and 409 keep their CIF code,
 * 401 / 403 refuse the call, 5xx and the others are CIF-502.</li>
 * <li>Hub (TMF630): {@link #subscribe}, {@link #exists} and {@link #unsubscribe} on <code>{base}/hub</code>, used by
 * the hub manager of the node.</li>
 * </ul>
 */
public class TmfConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "tmf";
	/** Message setting: resource of the message, e.g. <code>troubleTicket</code>. */
	public static final String RESOURCE = "resource";
	/** Message setting: attributes of a partial answer (<code>fields</code> query parameter). */
	public static final String FIELDS = "fields";
	/** Instance setting: path of the hub, relative to the base URL. */
	public static final String HUB_PATH = "hub.path";
	/** Instance setting: query added to the event types of the subscription. */
	public static final String HUB_QUERY = "hub.query";

	static final String MERGE_PATCH = "application/merge-patch+json";

	private static final Logger log = LoggerFactory.getLogger(TmfConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Set<String> MESSAGE_KEPT = Set.of("paging.pageSize", "paging.maxPages");

	private final HttpConnector http;
	private final ConnectorDescriptor descriptor;

	/**
	 * Create the connector.
	 *
	 * @param http    built-in http connector, transport of the calls
	 * @param version version of Pontis
	 */
	public TmfConnector(HttpConnector http, String version)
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
		ConnectorResult result = http.execute(translate(call));
		return result.success() ? result : fault(call, result);
	}

	/**
	 * Connectivity test: the steps of the http connector (dns, tls / tcp, token, health).
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		return http.test(call);
	}

	/**
	 * Register a listener at the hub of the external system (<code>POST {base}/hub</code>).
	 *
	 * @param instance call with the settings of the connector instance
	 * @param callback URL of the listener, never logged (it carries the hub token)
	 * @param query    query of the subscription, e.g. <code>eventType=TroubleTicketCreateEvent</code>
	 * @return id of the subscription
	 * @throws ConnectorException when the hub refuses the subscription or gives no id
	 */
	public String subscribe(ConnectorCall instance, String callback, String query)
	{
		ObjectNode body = MAPPER.createObjectNode();
		body.put("callback", callback);

        if (query != null && !query.isEmpty()) body.put("query", query);

        ConnectorResult result;

        try
		{
			result = http.execute(hubCall(instance, "CreateEntry", "POST", hubPath(instance), MAPPER.writeValueAsString(body)));
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-500", "hub", "subscription not written", false);
		}

		if (!result.success()) throw hubFailure(instance, result, "subscription refused");

        String id = text(read(result.body()), "id");

        if (id == null) throw new ConnectorException("CIF-502", "hub", "the hub of " + host(instance) + " gave no subscription id", false);

        log.info("{}: subscribed at the hub of {} (id {}, {})", instance.interfaceId(), host(instance), id, query);

        return id;
	}

	/**
	 * Check that a subscription still exists (<code>GET {base}/hub/{id}</code>). A hub without the GET operation
	 * (405, 501) cannot be checked: the subscription is taken as existing.
	 *
	 * @param instance call with the settings of the connector instance
	 * @param id       id of the subscription
	 * @return <code>false</code> only when the hub answers 404
	 */
	public boolean exists(ConnectorCall instance, String id)
	{
		ConnectorResult result = http.execute(hubCall(instance, "GetEntry", "GET", hubPath(instance) + "/" + encode(id), null));

        if (result.success() || result.status() == 405 || result.status() == 501) return true;

        if (result.status() == 404) return false;

        throw hubFailure(instance, result, "subscription not checked");
	}

	/**
	 * Remove a subscription (<code>DELETE {base}/hub/{id}</code>); an unknown subscription (404) is already removed.
	 *
	 * @param instance call with the settings of the connector instance
	 * @param id       id of the subscription
	 */
	public void unsubscribe(ConnectorCall instance, String id)
	{
		ConnectorResult result = http.execute(hubCall(instance, "DeleteEntry", "DELETE", hubPath(instance) + "/" + encode(id), null));

        if (!result.success() && result.status() != 404) throw hubFailure(instance, result, "subscription not removed");

        log.info("{}: subscription {} removed from the hub of {}", instance.interfaceId(), id, host(instance));
	}

	/**
	 * Call of the http connector with the TMF conventions.
	 */
	static ConnectorCall translate(ConnectorCall call)
	{
		String type = call.messageType();
		String path = call.uri() != null && !call.uri().isEmpty() ? call.uri() : call.messageSetting(RESOURCE, null);

        if (path == null) throw config("message " + call.messageId() + " has neither an outbound URI nor a resource");
		boolean byId = "UpdateEntry".equals(type) || "GetEntry".equals(type) || "DeleteEntry".equals(type);

        if (byId && call.uri() == null) throw config(type + " message " + call.messageId() + " needs the id in its outbound URI, e.g. "
				+ path + "/{id}");

		String fields = call.messageSetting(FIELDS, null);
		if (fields != null && ("GetEntry".equals(type) || "GetEntryList".equals(type)))
		{
			path = path + (path.contains("?") ? "&" : "?") + "fields=" + encode(fields);
		}

		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("method", method(type));

        if ("GetEntryList".equals(type))
		{
			settings.put("paging.type", "offset");
			settings.put("paging.itemsPath", "");
			settings.put("paging.limitParam", "limit");
			settings.put("paging.offsetParam", "offset");
			settings.put("paging.totalHeader", "X-Total-Count");
			settings.put("paging.pageSize", call.messageSetting("paging.pageSize", "100"));
			settings.put("paging.maxPages", call.messageSetting("paging.maxPages", "50"));
		}

		Map<String, String> headers = new LinkedHashMap<>(call.headers());
		if ("UpdateEntry".equals(type) && headers.keySet().stream().noneMatch("Content-Type"::equalsIgnoreCase))
		{
			headers.put("Content-Type", MERGE_PATCH);
		}

		return new ConnectorCall(call.interfaceId(), call.correlationId(), call.messageId(), type, path, call.settings(), call.secretSettings(),
				settings, headers, call.body(), "UpdateEntry".equals(type) ? MERGE_PATCH : call.contentType(), call.timeout(),
				call.trustCertificate(), call.clientCertAlias(), call.files());
	}

	static String method(String messageType)
	{
		if (messageType == null) throw config("message type missing");
		switch (messageType)
		{
			case "CreateEntry":
				return "POST";
			case "UpdateEntry":
				return "PATCH";
			case "GetEntry":
			case "GetEntryList":
				return "GET";
			case "DeleteEntry":
				return "DELETE";
			default:
				throw config("message type " + messageType + " is not a TMF operation");
		}
	}

	/**
	 * Unsuccessful answer: CIF code of the HTTP status, text of the TMF error body.
	 */
	static ConnectorResult fault(ConnectorCall call, ConnectorResult result)
	{
		int status = result.status();
		String code = status == 400 || status == 404 || status == 409 ? "CIF-" + status
				: result.failure() != null ? result.failure().getCode() : "CIF-502";

        boolean retryable = result.failure() != null ? result.failure().isRetryable() : status >= 500;
		ConnectorException failure = new ConnectorException(code, "tmf", "HTTP " + status + " from " + host(call) + errorText(result.body()), retryable);

        return ConnectorResult.fault(status, result.headers(), result.body(), result.contentType(), failure);
	}

	/**
	 * Text of a TMF error body (<code>code</code>, <code>reason</code>, <code>message</code>), masked and short.
	 */
	static String errorText(String body)
	{
		JsonNode error = read(body);
		if (error == null) return "";
		StringBuilder text = new StringBuilder();

        for (String field : new String[]{"code", "reason", "message"})
		{
			String value = text(error, field);
			if (value == null) continue;
			text.append(text.length() == 0 ? ": " : " - ").append(value);
		}

		String masked = Masking.mask(text.toString().replaceAll("[\\r\\n\\t]+", " "));

        return masked.length() > 300 ? masked.substring(0, 300) + "..." : masked;
	}

	private ConnectorCall hubCall(ConnectorCall instance, String type, String method, String path, String body)
	{
		return new ConnectorCall(instance.interfaceId(), "hub", null, type, path, instance.settings(), instance.secretSettings(),
				Map.of("method", method), Map.of(), body, body != null ? "application/json" : null, instance.timeout(),
				instance.trustCertificate(), instance.clientCertAlias(), List.of());
	}

	private static String hubPath(ConnectorCall instance)
	{
		String path = instance.setting(HUB_PATH, "hub");
		return path.startsWith("/") ? path.substring(1) : path;
	}

	private static ConnectorException hubFailure(ConnectorCall instance, ConnectorResult result, String what)
	{
		return new ConnectorException("CIF-502", "hub",
				what + ": HTTP " + result.status() + " from the hub of " + host(instance) + errorText(result.body()), result.status() >= 500);
	}

	private static JsonNode read(String body)
	{
		if (body == null || body.isEmpty()) return null;

        try
		{
			JsonNode node = MAPPER.readTree(body);
			return node != null && node.isObject() ? node : null;
		}
		catch (JsonProcessingException e)
		{
			return null;
		}
	}

	private static String text(JsonNode node, String field)
	{
		if (node == null) return null;
		JsonNode value = node.get(field);

        return value != null && !value.isNull() && !value.isContainerNode() && !value.asText("").isEmpty() ? value.asText() : null;
	}

	private static String host(ConnectorCall call)
	{
		return call.setting("outbound.host", "the external system");
	}

	private static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	private static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	/**
	 * Instance settings of the http connector, the TMF settings, and the page size and limit of the http connector.
	 */
	private static ConnectorDescriptor descriptor(ConnectorDescriptor http, String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;

        for (PropertyDescriptor property : http.properties())
		{
			if (property.level() == PropertyDescriptor.Level.INSTANCE)
			{
				properties.add(property);
				order = Math.max(order, property.order());
			}
		}

		properties.add(new PropertyDescriptor(HUB_PATH, "Hub path", PropertyDescriptor.Type.STRING, PropertyDescriptor.Level.INSTANCE,
				PropertyDescriptor.Scope.CALL, PropertyDescriptor.Direction.INBOUND, false, "hub", null, null, false, order += 10,
				"Path of the hub, relative to the base URL (TMF688 topic hub: topic/{id}/hub)"));
		properties.add(new PropertyDescriptor(HUB_QUERY, "Hub query", PropertyDescriptor.Type.STRING, PropertyDescriptor.Level.INSTANCE,
				PropertyDescriptor.Scope.CALL, PropertyDescriptor.Direction.INBOUND, false, null, null, null, false, order += 10,
				"Filter added to the event types of the subscription, e.g. severity=critical"));
		properties.add(message(RESOURCE, "Resource", PropertyDescriptor.Type.STRING, null, order += 10,
				"TMF resource when the message has no outbound URI, e.g. troubleTicket"));
		properties.add(message(FIELDS, "Fields", PropertyDescriptor.Type.STRING, null, order += 10,
				"GetEntry / GetEntryList: attributes of a partial answer, e.g. id,status"));

        for (PropertyDescriptor property : http.properties())
		{
			if (property.level() == PropertyDescriptor.Level.MESSAGE && MESSAGE_KEPT.contains(property.name()))
			{
				properties.add(message(property.name(), property.label(), property.type(), property.defaultValue(), order += 10,
						property.description()));
			}
		}

		properties.addAll(HttpConnector.pollProperties(order));
		return new ConnectorDescriptor(NAME, "TMF Open API", version, ConnectorDescriptor.Directions.BOTH, "pontis",
				"TMF Open API conventions (resources, merge-patch, paging, errors) and hub subscriptions; events on /pontis/receive/{interfaceId}",
				properties);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue, int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL,
				PropertyDescriptor.Direction.OUTBOUND, false, defaultValue, null, null, false, order, description);
	}
}

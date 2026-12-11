package com.acn.pontis.services.platform;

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
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.SecretResolver;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.smeasy.core.api.config.AuthConfig;
import org.smeasy.core.api.config.ConnectorConfig;
import org.smeasy.core.api.exception.ConnectorTimeoutException;
import org.smeasy.core.api.exception.SMEasyException;
import org.smeasy.core.http.HttpConnector;
import org.smeasy.core.http.InvokeRequest;
import org.smeasy.core.http.InvokeResponse;
import org.smeasy.snow.ServiceNowConnector;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Boundary of Pontis towards the ServiceNow instance, over SMEasy (D-30): the Table API (configuration load, error
 * log, ECC input records) and the calls of the CIF REST API, which {@link PlatformClient} builds. Every call goes through
 * the SMEasy transport of one {@link HttpConnector}: authentication (Basic or OAuth2, token cache), TLS, proxy,
 * retries of idempotent calls.
 * <p>
 * No Jackson object crosses the boundary Pontis &harr; SMEasy (M0): bodies are passed as bytes and read as text.
 * Failures become {@link PlatformException}s: transport failure CIF-503, timeout CIF-504, refused call with the code the
 * CIF API gave, or the code of its HTTP status.
 * <p>
 * Names: the tables of the application are <code>&lt;scope&gt;_&lt;table&gt;</code> and its REST API is
 * <code>/api/&lt;scope&gt;/v1</code>; the scope is <code>acn_cif</code>, or <code>x_&lt;prefix&gt;_acn_cif</code> on a
 * developer instance (key <code>cif.scope</code>).
 */
public final class ServiceNowService implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(ServiceNowService.class);

	/** Scope of the CIF application. */
	public static final String DEFAULT_SCOPE = "acn_cif";

	/** Records read per Table API page. */
	public static final int PAGE_SIZE = 500;

	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9_]{0,79}");

	private final HttpConnector connector;
	private final String scope;

	/**
	 * Create the service over an SMEasy connector.
	 *
	 * @param connector SMEasy connector of the instance
	 * @param scope     scope of the CIF application, <code>null</code> for {@value #DEFAULT_SCOPE}
	 */
	public ServiceNowService(HttpConnector connector, String scope)
	{
		this.connector = connector;
		this.scope = scope != null ? scope : DEFAULT_SCOPE;
		if (!NAME.matcher(this.scope).matches()) throw new IllegalArgumentException("Scope not valid: " + scope);
	}

	/**
	 * Connect to the instance of the configuration with Pontis' own credentials, taken from the local store
	 * (non-negotiable rule 2): <code>BASIC</code> with <code>sn.username</code> / <code>sn.password</code>,
	 * <code>OAUTH2</code> with <code>sn.oauth.clientId</code> / <code>sn.oauth.clientSecret</code> (password grant when
	 * <code>sn.username</code> is set, client credentials otherwise).
	 *
	 * @param config  configuration of the node, paired (<code>sn.instanceUrl</code> set)
	 * @param secrets resolver of the local store
	 * @return new service
	 * @throws PlatformException CIF-424 when a credential is missing in the local store
	 */
	public static ServiceNowService connect(PontisConfig config, SecretResolver secrets)
	{
		String url = config.get(PontisConfig.SN_INSTANCE_URL);
		if (url == null) throw new IllegalStateException("Node not paired: " + PontisConfig.SN_INSTANCE_URL + " is not set");

		String username = config.get(PontisConfig.SN_USERNAME);
		AuthConfig auth;
		if ("BASIC".equalsIgnoreCase(config.get(PontisConfig.SN_AUTH_TYPE, "OAUTH2")))
		{
			auth = AuthConfig.basic(username, secrets.credential(PontisConfig.SN_PASSWORD, config.get(PontisConfig.SN_PASSWORD)));
		}
		else
		{
			String tokenUrl = config.get(PontisConfig.SN_OAUTH_TOKEN_URL, ServiceNowConnector.TOKEN_PATH);
			String clientId = config.get(PontisConfig.SN_OAUTH_CLIENT_ID);
			String clientSecret = secrets.credential(PontisConfig.SN_OAUTH_CLIENT_SECRET, config.get(PontisConfig.SN_OAUTH_CLIENT_SECRET));
			auth = username != null
					? AuthConfig.oauthPassword(tokenUrl, clientId, clientSecret, username,
							secrets.credential(PontisConfig.SN_PASSWORD, config.get(PontisConfig.SN_PASSWORD)), null)
					: AuthConfig.oauthClientCredentials(tokenUrl, clientId, clientSecret, null);
		}

		ConnectorConfig connectorConfig = ConnectorConfig.builder()
				.name("pontis-" + config.getAgent())
				.type(ServiceNowConnector.TYPE)
				.url(url)
				.auth(auth)
				.timeout(Duration.ofSeconds(30))
				.build();

		return new ServiceNowService(ServiceNowConnector.create(connectorConfig), config.get(PontisConfig.PLATFORM_SCOPE));
	}

	/**
	 * Get the scope of the CIF application.
	 *
	 * @return scope
	 */
	public String scope()
	{
		return scope;
	}

	/**
	 * Get the name of a table of the CIF application.
	 *
	 * @param name table name without scope, e.g. <code>profile</code>
	 * @return full table name, e.g. <code>acn_cif_profile</code>
	 */
	public String table(String name)
	{
		return scope + "_" + name;
	}

	/**
	 * Get the path of an operation of the CIF REST API.
	 *
	 * @param operation operation, e.g. <code>heartbeat</code> or <code>pairing/confirm</code>
	 * @return path, e.g. <code>/api/acn_cif/v1/heartbeat</code>
	 */
	public String api(String operation)
	{
		return "/api/" + scope + "/v1/" + operation;
	}

	/**
	 * Read the records of a table matching an encoded query, all pages, values as stored (no display values, references
	 * as <code>sys_id</code>, dot-walked fields under their dotted name).
	 *
	 * @param table  full table name
	 * @param query  encoded query, <code>null</code> for all records
	 * @param fields fields to read
	 * @return records, each a map field &rarr; value (empty text for an empty field)
	 * @throws PlatformException when the instance refuses the call or cannot be reached
	 */
	public List<Map<String, String>> query(String table, String query, String... fields)
	{
		if (!NAME.matcher(table).matches()) throw new IllegalArgumentException("Table name not valid: " + table);

		List<Map<String, String>> records = new ArrayList<>();
		for (int offset = 0; ; offset += PAGE_SIZE)
		{
			InvokeRequest request = InvokeRequest.get("/api/now/table/" + table)
					.withQuery("sysparm_fields", String.join(",", fields))
					.withQuery("sysparm_exclude_reference_link", "true")
					.withQuery("sysparm_display_value", "false")
					.withQuery("sysparm_limit", String.valueOf(PAGE_SIZE))
					.withQuery("sysparm_offset", String.valueOf(offset));
			if (query != null && !query.isEmpty()) request = request.withQuery("sysparm_query", query);

			JsonNode result = json(call(request, "query " + table)).path("result");
			for (JsonNode record : result)
			{
				Map<String, String> values = new LinkedHashMap<>();
				for (String field : fields)
				{
					JsonNode value = record.get(field);
					values.put(field, value == null || value.isNull() ? "" : value.isValueNode() ? value.asText() : value.toString());
				}
				records.add(Collections.unmodifiableMap(values));
			}

			if (result.size() < PAGE_SIZE) break;
		}

		log.debug("Table API {}: {} records", table, records.size());
		return records;
	}

	/**
	 * Download the content of an attachment (Attachment API, D-67).
	 *
	 * @param sysId sys_id of the attachment
	 * @return content
	 * @throws PlatformException when the instance refuses the call (CIF-404 unknown attachment) or cannot be reached
	 */
	public byte[] attachment(String sysId)
	{
		if (sysId == null || !sysId.matches("[0-9a-f]{32}")) throw new PlatformException(PlatformException.Code.CIF_400, "attachments", "attachment ref is not a sys_id");
		return call(InvokeRequest.of("GET", "/api/now/attachment/" + sysId + "/file").withHeader("Accept", "*/*"), "attachment").body();
	}

	/**
	 * Insert a record through the Table API (ECC input records of the inbound messages, D-13).
	 *
	 * @param table   full table name
	 * @param fields  field values, written as they are
	 * @param headers headers of the contract (correlation)
	 * @return sys_id of the new record
	 * @throws PlatformException when the instance refuses the call or cannot be reached
	 */
	public String insert(String table, Map<String, String> fields, Map<String, String> headers)
	{
		if (!NAME.matcher(table).matches()) throw new IllegalArgumentException("Table name not valid: " + table);

		byte[] body;
		try
		{
			body = MAPPER.writeValueAsBytes(fields);
		}
		catch (JsonProcessingException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, null, "insert " + table + ": body cannot be written");
		}
		InvokeRequest request = InvokeRequest.of("POST", "/api/now/table/" + table).withBody(body, InvokeRequest.JSON)
				.withHeader("Accept", InvokeRequest.JSON).withQuery("sysparm_fields", "sys_id");
		for (Map.Entry<String, String> header : headers.entrySet())
		{
			request = request.withHeader(header.getKey(), header.getValue());
		}

		String sysId = json(call(request, "insert " + table)).path("result").path("sys_id").asText("");
		if (sysId.isEmpty()) throw new PlatformException(PlatformException.Code.CIF_502, "instance", "insert " + table + ": no sys_id in the answer");
		return sysId;
	}

	/**
	 * Update fields of a record through the Table API.
	 *
	 * @param table   full table name
	 * @param sysId   record
	 * @param fields  field values
	 * @param headers headers of the contract (correlation)
	 * @throws PlatformException when the instance refuses the call or cannot be reached
	 */
	public void update(String table, String sysId, Map<String, String> fields, Map<String, String> headers)
	{
		if (!NAME.matcher(table).matches()) throw new IllegalArgumentException("Table name not valid: " + table);
		if (sysId == null || !sysId.matches("[0-9a-f]{32}")) throw new PlatformException(PlatformException.Code.CIF_400, "record", "sys_id not valid");

		byte[] body;
		try
		{
			body = MAPPER.writeValueAsBytes(fields);
		}
		catch (JsonProcessingException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, null, "update " + table + ": body cannot be written");
		}
		InvokeRequest request = InvokeRequest.of("PATCH", "/api/now/table/" + table + "/" + sysId).withBody(body, InvokeRequest.JSON)
				.withHeader("Accept", InvokeRequest.JSON).withQuery("sysparm_fields", "sys_id");
		for (Map.Entry<String, String> header : headers.entrySet())
		{
			request = request.withHeader(header.getKey(), header.getValue());
		}
		call(request, "update " + table);
	}

	/**
	 * Upload a file to a record (Attachment API, D-67, D-104).
	 *
	 * @param table       full table name of the record
	 * @param sysId       record
	 * @param name        file name
	 * @param contentType content type
	 * @param content     content
	 * @param headers     headers of the contract (correlation)
	 * @return sys_id of the attachment
	 * @throws PlatformException when the instance refuses the call or cannot be reached
	 */
	public String upload(String table, String sysId, String name, String contentType, byte[] content, Map<String, String> headers)
	{
		if (!NAME.matcher(table).matches()) throw new IllegalArgumentException("Table name not valid: " + table);
		if (sysId == null || !sysId.matches("[0-9a-f]{32}")) throw new PlatformException(PlatformException.Code.CIF_400, "record", "sys_id not valid");

		InvokeRequest request = InvokeRequest.of("POST", "/api/now/attachment/file").withQuery("table_name", table)
				.withQuery("table_sys_id", sysId).withQuery("file_name", name).withBody(content, contentType)
				.withHeader("Accept", InvokeRequest.JSON);
		for (Map.Entry<String, String> header : headers.entrySet())
		{
			request = request.withHeader(header.getKey(), header.getValue());
		}

		String attachment = json(call(request, "attachment upload")).path("result").path("sys_id").asText("");
		if (attachment.isEmpty()) throw new PlatformException(PlatformException.Code.CIF_502, "instance", "attachment upload: no sys_id in the answer");
		return attachment;
	}

	/**
	 * Call the CIF REST API: POST of a JSON body.
	 *
	 * @param operation operation, e.g. <code>heartbeat</code>
	 * @param body      JSON body, written by Pontis
	 * @param headers   headers of the contract (<code>X-CIF-Contract</code>, <code>X-Pontis-*</code>, correlation)
	 * @return JSON answer, as text
	 * @throws PlatformException when the instance refuses the call or cannot be reached
	 */
	public String post(String operation, byte[] body, Map<String, String> headers)
	{
		InvokeRequest request = InvokeRequest.of("POST", api(operation)).withBody(body, InvokeRequest.JSON).withHeader("Accept", InvokeRequest.JSON);

        for (Map.Entry<String, String> header : headers.entrySet())
		{
			request = request.withHeader(header.getKey(), header.getValue());
		}

		return call(request, operation).bodyAsString();
	}

	private InvokeResponse call(InvokeRequest request, String operation)
	{
		InvokeResponse response;

		try
		{
			response = connector.invoke(request);
		}
		catch (ConnectorTimeoutException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_504, "instance", "ServiceNow " + operation + ": timeout", e);
		}
		catch (SMEasyException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "instance", "ServiceNow " + operation + ": " + e.getClass().getSimpleName() + " " + e.getMessage(), e);
		}

		if (response.isSuccess()) return response;

        throw failure(response.status(), response.bodyAsString(), "ServiceNow " + operation);
	}

	/**
	 * Turn a refused call of the instance into a CIF exception: the code of the CIF error body when there is one,
	 * otherwise the code of the HTTP status (<code>426</code> = unsupported contract version).
	 *
	 * @param status  HTTP status
	 * @param body    answer body, may be empty
	 * @param context what was called, for the message
	 * @return exception to throw
	 */
	public static PlatformException failure(int status, String body, String context)
	{
		String reason = null;
		String message = null;

		PlatformException.Code code = null;

        try
		{
			JsonNode error = body == null || body.isEmpty() ? null : MAPPER.readTree(body).path("error");

            if (error != null && error.isObject())
			{
				code = PlatformException.Code.of(error.path("code").asText(null));
				reason = error.path("reason").asText(null);
				message = error.path("message").asText(null);
			}
		}
		catch (IOException e)
		{
			// not JSON (platform error page): the HTTP status decides
		}

		if (code == null) code = code(status);
		if (status == 426) reason = PlatformException.REASON_CONTRACT;

		return new PlatformException(code, reason, context + ": HTTP " + status + (message != null ? " " + Masking.mask(message) : ""));
	}

	private static PlatformException.Code code(int status)
	{
		switch (status)
		{
			case 400:
			case 426:
				return PlatformException.Code.CIF_400;
			case 401:
				return PlatformException.Code.CIF_401;
			case 403:
				return PlatformException.Code.CIF_403;
			case 404:
				return PlatformException.Code.CIF_404;
			case 409:
				return PlatformException.Code.CIF_409;
			case 413:
				return PlatformException.Code.CIF_413;
			case 429:
			case 503:
				return PlatformException.Code.CIF_503;
			case 504:
				return PlatformException.Code.CIF_504;
			default:
				return PlatformException.Code.CIF_502;
		}
	}

	private static JsonNode json(InvokeResponse response)
	{
		try
		{
			return MAPPER.readTree(response.body());
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_502, "instance", "ServiceNow answer is not JSON");
		}
	}

	/**
	 * Close the SMEasy connector.
	 */
	@Override
	public void close()
	{
		connector.close();
	}
}

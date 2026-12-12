package com.acn.pontis.connector.mail;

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
import com.acn.pontis.api.connector.ConnectorException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * OAuth2 access tokens of the mailboxes (XOAUTH2): client credentials grant on <code>mail.oauth.tokenUrl</code>,
 * client <code>mail.oauth.clientId</code> / <code>mail.password</code>. In memory only, per profile, renewed one
 * minute before they expire; never logged.
 */
final class OAuthToken
{
	private static final Logger log = LoggerFactory.getLogger(OAuthToken.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private record Token(String key, String value, Instant renewAt)
	{
	}

	private final Map<String, Token> tokens = new ConcurrentHashMap<>();
	private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

	/**
	 * Get a valid token for the profile of a call.
	 *
	 * @param call call with the settings of the connector instance
	 * @return access token
	 */
	String get(ConnectorCall call)
	{
		String url = call.setting(MailConnector.TOKEN_URL, null);
		String clientId = call.setting(MailConnector.CLIENT_ID, null);
		String secret = call.setting(MailConnector.PASSWORD, null);
		if (url == null || clientId == null) throw MailConnector.config("oauth2 needs " + MailConnector.TOKEN_URL + " and " + MailConnector.CLIENT_ID);
		if (secret == null) throw new ConnectorException("CIF-424", "secrets", MailConnector.PASSWORD + " is not set on this node", false);
		String key = url + "|" + clientId + "|" + Integer.toHexString(secret.hashCode());
		Token token = tokens.get(call.interfaceId());
		if (token != null && token.key().equals(key) && Instant.now().isBefore(token.renewAt())) return token.value();

		String form = "grant_type=client_credentials&client_id=" + encode(clientId) + "&client_secret=" + encode(secret)
				+ "&scope=" + encode(call.setting(MailConnector.SCOPE, ""));
		HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(call.timeout()).header("Content-Type", "application/x-www-form-urlencoded")
				.header("Accept", "application/json").POST(HttpRequest.BodyPublishers.ofString(form)).build();
		try
		{
			HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
			if (response.statusCode() >= 500) throw new ConnectorException("CIF-503", "oauth2", "token endpoint answered HTTP " + response.statusCode(), true);
			if (response.statusCode() != 200) throw new ConnectorException("CIF-401", "oauth2", "token refused (HTTP " + response.statusCode() + ")", false);
			JsonNode json = MAPPER.readTree(response.body());
			String value = json.path("access_token").asText(null);
			if (value == null) throw new ConnectorException("CIF-401", "oauth2", "token answer without access_token", false);
			long lifetime = Math.max(120, json.path("expires_in").asLong(3600));
			tokens.put(call.interfaceId(), new Token(key, value, Instant.now().plusSeconds(lifetime - 60)));
			log.info("{}: mail OAuth2 token obtained (valid {} s)", call.interfaceId(), lifetime);
			return value;
		}
		catch (IOException e)
		{
			throw new ConnectorException("CIF-503", "oauth2", "token endpoint not reachable (" + e.getClass().getSimpleName() + ")", true);
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			throw new ConnectorException("CIF-503", "oauth2", "token request interrupted", true);
		}
	}

	private static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8);
	}
}

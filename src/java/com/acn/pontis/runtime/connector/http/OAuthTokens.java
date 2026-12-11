package com.acn.pontis.runtime.connector.http;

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
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.support.ClassicRequestBuilder;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * OAuth2 tokens of the outbound calls (D-76, D-97): client credentials or password grant on
 * <code>outbound.authPath</code>, client authentication <code>client_secret_basic</code> with
 * <code>outbound.username</code> / <code>outbound.password</code>. Tokens are kept in memory only, per profile and
 * credentials, and renewed before they expire (one minute, or a tenth of the lifetime when shorter).
 */
final class OAuthTokens
{
	private static final Logger log = LoggerFactory.getLogger(OAuthTokens.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Duration DEFAULT_LIFETIME = Duration.ofHours(1);

	private record Token(String value, Instant renewAt)
	{
	}

	private final Map<String, Token> tokens = new ConcurrentHashMap<>();
	private final Clock clock;

	/**
	 * Create the cache.
	 *
	 * @param clock clock
	 */
	OAuthTokens(Clock clock)
	{
		this.clock = clock;
	}

	/**
	 * Get a valid token of a call, requested when needed.
	 *
	 * @param call   call
	 * @param client HTTP client of the profile
	 * @param base   base URL of the external system
	 * @return access token
	 * @throws ConnectorException CIF-401 when the token is refused, CIF-502 / CIF-504 (retryable) when the token
	 *                            endpoint cannot be reached
	 */
	String token(ConnectorCall call, CloseableHttpClient client, String base)
	{
		String key = key(call);
		Token token = tokens.get(key);
		if (token != null && clock.instant().isBefore(token.renewAt())) return token.value();

		synchronized (this)
		{
			token = tokens.get(key);
			if (token != null && clock.instant().isBefore(token.renewAt())) return token.value();
			token = request(call, client, base);
			tokens.put(key, token);
			return token.value();
		}
	}

	/**
	 * Drop the token of a call (refused by the external system).
	 *
	 * @param call call
	 */
	void invalidate(ConnectorCall call)
	{
		tokens.remove(key(call));
	}

	/**
	 * Drop the tokens of a profile.
	 *
	 * @param interfaceId profile
	 */
	void remove(String interfaceId)
	{
		tokens.keySet().removeIf(key -> key.startsWith(interfaceId + "|"));
	}

	private Token request(ConnectorCall call, CloseableHttpClient client, String base)
	{
		String path = call.setting(HttpConnector.AUTH_PATH, null);
		if (path == null) throw HttpClientPool.config("outbound.authPath is missing for OAuth2");
		String url = path.matches("(?i)https?://.*") ? path : HttpConnector.join(base, path);

		Map<String, String> form = new LinkedHashMap<>();
		String grant = call.setting(HttpConnector.OAUTH_GRANT, "client_credentials");
		form.put("grant_type", grant);
		if ("password".equals(grant))
		{
			form.put("username", call.setting(HttpConnector.OAUTH_USER, ""));
			form.put("password", call.setting(HttpConnector.OAUTH_USER_PASSWORD, ""));
		}
		else if (!"client_credentials".equals(grant))
		{
			throw HttpClientPool.config("outbound.oauth.grant must be client_credentials or password");
		}
		String scope = call.setting(HttpConnector.OAUTH_SCOPE, null);
		if (scope != null) form.put("scope", scope);

		StringBuilder body = new StringBuilder();
		for (Map.Entry<String, String> entry : form.entrySet())
		{
			if (body.length() > 0) body.append('&');
			body.append(encode(entry.getKey())).append('=').append(encode(entry.getValue()));
		}
		String client64 = Base64.getEncoder().encodeToString((call.setting(HttpConnector.USERNAME, "") + ":" + call.setting(HttpConnector.PASSWORD, ""))
				.getBytes(StandardCharsets.UTF_8));

		ClassicHttpRequest request = ClassicRequestBuilder.post(url).addHeader("Authorization", "Basic " + client64)
				.addHeader("Accept", "application/json").setEntity(body.toString(), ContentType.APPLICATION_FORM_URLENCODED).build();
		HttpClientContext context = HttpClientContext.create();
		context.setRequestConfig(RequestConfig.custom().setResponseTimeout(Timeout.of(call.timeout())).build());

		try
		{
			return client.execute(request, context, response ->
			{
				String text = HttpConnector.read(response.getEntity());
				int status = response.getCode();
				if (status >= 500 || status == 429 || status == 408)
				{
					throw new ConnectorException(HttpConnector.transientCode(status), "oauth2", "token endpoint answered HTTP " + status, true);
				}
				if (status != 200) throw new ConnectorException("CIF-401", "oauth2", "token refused by the external system (HTTP " + status + ")", false);
				JsonNode json = MAPPER.readTree(text);
				String value = json.path("access_token").asText(null);
				if (value == null || value.isEmpty()) throw new ConnectorException("CIF-401", "oauth2", "token answer without access_token", false);
				Duration lifetime = json.path("expires_in").canConvertToLong() && json.path("expires_in").asLong() > 0
						? Duration.ofSeconds(json.path("expires_in").asLong()) : DEFAULT_LIFETIME;
				Duration margin = lifetime.dividedBy(10).compareTo(Duration.ofMinutes(1)) < 0 ? lifetime.dividedBy(10) : Duration.ofMinutes(1);
				log.info("{}: OAuth2 token obtained ({} grant, valid {} s)", call.interfaceId(), form.get("grant_type"), lifetime.toSeconds());
				return new Token(value, clock.instant().plus(lifetime).minus(margin));
			});
		}
		catch (ConnectorException e)
		{
			throw e;
		}
		catch (IOException e)
		{
			throw HttpConnector.ioFailure("token endpoint", e);
		}
	}

	private static String key(ConnectorCall call)
	{
		return call.interfaceId() + "|" + call.setting(HttpConnector.AUTH_PATH, "") + "|" + call.setting(HttpConnector.USERNAME, "") + "|"
				+ call.setting(HttpConnector.OAUTH_GRANT, "") + "|" + call.setting(HttpConnector.OAUTH_USER, "") + "|"
				+ Integer.toHexString((call.setting(HttpConnector.PASSWORD, "") + call.setting(HttpConnector.OAUTH_USER_PASSWORD, "")).hashCode());
	}

	private static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8);
	}
}

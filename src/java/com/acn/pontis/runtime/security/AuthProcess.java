package com.acn.pontis.runtime.security;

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

import com.acn.pontis.api.control.Management;
import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * OAuth 2.0 endpoints of the node for its clients (route <code>inbound-token</code>, D-42, D-43, D-44, D-102):
 * <ul>
 * 	<li><code>POST /auth/token</code> (RFC 6749): grants <code>client_credentials</code> (optional
 * 	<code>scope</code> = space-separated interface ids, to narrow the profiles of the client) and
 * 	<code>refresh_token</code>;</li>
 * 	<li><code>POST /auth/revoke</code> (RFC 7009): revocation of a token of the client, always 200.</li>
 * </ul>
 * Form bodies (<code>application/x-www-form-urlencoded</code>); client authentication <code>client_secret_basic</code>
 * or <code>client_secret_post</code>. Answers and errors follow RFC 6749 (<code>{"error": "invalid_client"}</code>), with
 * <code>Cache-Control: no-store</code>. Tokens, secrets and bodies are never logged.
 */
public final class AuthProcess
{
	private static final Logger log = LoggerFactory.getLogger(AuthProcess.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	/** Route id of the token endpoints. */
	public static final String ROUTE_ID = "inbound-token";

	/** Path prefix of the token endpoints under <code>listen.context</code>. */
	public static final String PREFIX = "/auth/";

	private final Clients clients;
	private final TokenService tokens;

	/**
	 * Create the endpoints.
	 *
	 * @param clients clients of the node
	 * @param tokens  token registry
	 */
	public AuthProcess(Clients clients, TokenService tokens)
	{
		this.clients = clients;
		this.tokens = tokens;
	}

	/**
	 * Handle a call.
	 *
	 * @param request request, path under <code>listen.context</code>
	 * @return reply
	 */
	public Management.Reply handle(Management.Request request)
	{
		String path = request.path();
		Management.Reply reply;
		String client = "?";

        try
		{
			if (!"POST".equalsIgnoreCase(request.method())) throw new OAuthError(405, "invalid_request", "use POST");
			String type = request.header("Content-Type");

            if (type == null || !type.toLowerCase(Locale.ROOT).startsWith("application/x-www-form-urlencoded"))
			{
				throw new OAuthError(400, "invalid_request", "body must be application/x-www-form-urlencoded");
			}

			Map<String, String> form = form(new String(request.body(), StandardCharsets.UTF_8));

            String[] credentials = credentials(request, form);
			client = credentials[0];

            Set<String> profiles = clients.authenticate(credentials[0], credentials[1]);

            if (profiles.isEmpty()) throw new OAuthError(401, "invalid_client", "client authentication failed");

			if (path.equals(PREFIX + "token")) reply = token(form, credentials[0], profiles);
			    else if (path.equals(PREFIX + "revoke")) reply = revoke(form, credentials[0]);
			        else throw new OAuthError(404, "invalid_request", "unknown path");
		}
		catch (OAuthError e)
		{
			reply = error(e.status, e.error, e.getMessage());
		}
		catch (PlatformException e)
		{
			reply = e.getCode() == PlatformException.Code.CIF_401 && e.getReason() != null && e.getReason().startsWith("invalid_")
					? error(e.getReason().equals("invalid_client") ? 401 : 400, e.getReason(), e.getMessage())
					: error(e.getHttpStatus(), "server_error", e.getMessage());
		}
		catch (RuntimeException e)
		{
			log.error("{} failed: {}", path, e.getClass().getName());
			reply = error(500, "server_error", "internal error");
		}

		log.info("POST {} client {} -> {}", path, client, reply.status());
		return reply;
	}

	private Management.Reply token(Map<String, String> form, String clientId, Set<String> profiles)
	{
		String grant = form.get("grant_type");
		TokenService.Tokens issued;

		if ("client_credentials".equals(grant))
		{
			String scope = form.get("scope");
			Set<String> granted = profiles;

            if (scope != null && !scope.isBlank())
			{
				granted = new LinkedHashSet<>();
				for (String item : scope.trim().split("\\s+"))
				{
					if (!profiles.contains(item)) throw new OAuthError(400, "invalid_scope", "scope " + item + " not granted to the client");
					granted.add(item);
				}
			}

			issued = tokens.issue(clientId, granted);
		}
		else if ("refresh_token".equals(grant))
		{
			issued = tokens.refresh(form.get("refresh_token"), clientId);
		}
		else
		{
			throw new OAuthError(400, "unsupported_grant_type", "grant_type must be client_credentials or refresh_token");
		}

		ObjectNode body = MAPPER.createObjectNode();
        body.put("access_token", issued.accessToken());
		body.put("token_type", "Bearer");
		body.put("expires_in", issued.expiresIn().toSeconds());
		body.put("refresh_token", issued.refreshToken());
		body.put("scope", String.join(" ", issued.profiles()));

        return new Management.Reply(200, body.toString(), Map.of("Cache-Control", "no-store", "Pragma", "no-cache"));
	}

	private Management.Reply revoke(Map<String, String> form, String clientId)
	{
		String token = form.get("token");

        if (token == null || token.isEmpty()) throw new OAuthError(400, "invalid_request", "token required");
		tokens.revoke(token, clientId);

        return new Management.Reply(200, "{}", Map.of("Cache-Control", "no-store"));
	}

	private static String[] credentials(Management.Request request, Map<String, String> form)
	{
		String authorization = request.header("Authorization");

        if (authorization != null && authorization.regionMatches(true, 0, "Basic ", 0, 6))
		{
			String decoded;
			try
			{
				decoded = new String(Base64.getDecoder().decode(authorization.substring(6).trim()), StandardCharsets.UTF_8);
			}
			catch (IllegalArgumentException e)
			{
				throw new OAuthError(401, "invalid_client", "client authentication failed");
			}
			int colon = decoded.indexOf(':');
			if (colon <= 0) throw new OAuthError(401, "invalid_client", "client authentication failed");
			// RFC 6749 2.3.1: client id and secret are form-encoded before the Basic encoding
			return new String[]{decode(decoded.substring(0, colon)), decode(decoded.substring(colon + 1))};
		}

		if (form.get("client_id") != null && form.get("client_secret") != null)
		{
			return new String[]{form.get("client_id"), form.get("client_secret")};
		}

		throw new OAuthError(401, "invalid_client", "client authentication required");
	}

	private static Map<String, String> form(String body)
	{
		Map<String, String> form = new HashMap<>();

		for (String pair : body.split("&"))
		{
			if (pair.isEmpty()) continue;

			int equal = pair.indexOf('=');

			String name = decode(equal >= 0 ? pair.substring(0, equal) : pair);
			String value = equal >= 0 ? decode(pair.substring(equal + 1)) : "";

            if (form.put(name, value) != null) throw new OAuthError(400, "invalid_request", "parameter " + name + " repeated");
		}

		return form;
	}

	private static String decode(String text)
	{
		try
		{
			return URLDecoder.decode(text, StandardCharsets.UTF_8);
		}
		catch (IllegalArgumentException e)
		{
			throw new OAuthError(400, "invalid_request", "malformed form");
		}
	}

	private static Management.Reply error(int status, String error, String description)
	{
		ObjectNode body = MAPPER.createObjectNode();
		body.put("error", error);
		body.put("error_description", description);

        Map<String, String> headers = status == 401
				? Map.of("Cache-Control", "no-store", "WWW-Authenticate", "Basic realm=\"pontis\"")
				: Map.of("Cache-Control", "no-store");

        return new Management.Reply(status, body.toString(), headers);
	}

	/**
	 * Error of RFC 6749 5.2.
	 */
	private static final class OAuthError extends RuntimeException
	{
		final int status;
		final String error;

		OAuthError(int status, String error, String description)
		{
			super(description, null, false, false);
			this.status = status;
			this.error = error;
		}
	}
}

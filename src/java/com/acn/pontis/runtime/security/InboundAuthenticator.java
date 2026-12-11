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

import com.acn.pontis.runtime.PlatformException;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiPredicate;

/**
 * Authentication of the external systems that call the node (<code>/pontis/receive/{interfaceId}</code>, TMF
 * notifications included; D-102), by the <code>inbound.authType</code> of the profile:
 * <ul>
 * 	<li><code>basic</code>: <code>inbound.username</code> and <code>inbound.password</code>;</li>
 * 	<li><code>oauth2</code>: bearer access token of <code>/pontis/auth/token</code> valid for the profile;</li>
 * 	<li><code>hmac</code>: signature of the raw body with <code>inbound.password</code> in the header
 * 	<code>inbound.hmac.header</code> (D-76).</li>
 * </ul>
 * A call with the query parameter <code>hubToken</code> is an event of a TMF hub (D-115): the token registered
 * with the subscription of the profile authenticates it, whatever the authentication type of the profile.
 * A profile without an inbound authentication type refuses every other call. Errors never tell which part was wrong.
 */
public final class InboundAuthenticator
{
	private static final Set<String> ALGORITHMS = Set.of("HmacSHA256", "HmacSHA512", "HmacSHA1");

	private final Clients clients;
	private final TokenService tokens;
	private final BiPredicate<String, String> hubTokens;

	/**
	 * Create the authenticator without hub tokens.
	 *
	 * @param clients clients of the node
	 * @param tokens  token registry
	 */
	public InboundAuthenticator(Clients clients, TokenService tokens)
	{
		this(clients, tokens, (interfaceId, token) -> false);
	}

	/**
	 * Create the authenticator.
	 *
	 * @param clients   clients of the node
	 * @param tokens    token registry
	 * @param hubTokens check of a hub token for a profile
	 */
	public InboundAuthenticator(Clients clients, TokenService tokens, BiPredicate<String, String> hubTokens)
	{
		this.clients = clients;
		this.tokens = tokens;
		this.hubTokens = hubTokens;
	}

	/**
	 * Authenticate a call of an external system, the event of a TMF hub included.
	 *
	 * @param interfaceId profile of the path
	 * @param headers     headers of the call
	 * @param body        raw body
	 * @param hubToken    query parameter <code>hubToken</code>, <code>null</code> when absent
	 * @return client of the call; <code>hub</code> for a hub event
	 * @throws PlatformException as {@link #authenticate(String, Map, byte[])}, CIF-401 for a wrong hub token
	 */
	public String authenticate(String interfaceId, Map<String, String> headers, byte[] body, String hubToken)
	{
		if (hubToken == null) return authenticate(interfaceId, headers, body);
		if (clients.inbound(interfaceId) == null) throw new PlatformException(PlatformException.Code.CIF_404, "profile", "profile " + interfaceId + " not active on this node");
		if (!hubTokens.test(interfaceId, hubToken)) throw refused("hub token not valid");

        return "hub";
	}

	/**
	 * Authenticate a call of an external system.
	 *
	 * @param interfaceId profile of the path
	 * @param headers     headers of the call
	 * @param body        raw body
	 * @return client of the call (user, client ID, or <code>hmac</code>)
	 * @throws PlatformException CIF-404 when the profile is not active on this node, CIF-401 / CIF-403 when the call is
	 *                      refused, CIF-424 when the secret of the profile is not set on this node
	 */
	public String authenticate(String interfaceId, Map<String, String> headers, byte[] body)
	{
		Clients.Inbound inbound = clients.inbound(interfaceId);
		if (inbound == null) throw new PlatformException(PlatformException.Code.CIF_404, "profile", "profile " + interfaceId + " not active on this node");

		Map<String, String> h = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
		if (headers != null) h.putAll(headers);
		String authorization = h.get("Authorization");

		switch (inbound.authType())
		{
			case "basic":
				return basic(inbound, authorization);
			case "oauth2":
				if (authorization == null || !authorization.regionMatches(true, 0, "Bearer ", 0, 7)) throw refused("Bearer token required");
				return tokens.validate(authorization.substring(7).trim(), interfaceId).clientId();
			case "hmac":
				hmac(inbound, h, body);
				return inbound.username() != null && !inbound.username().isEmpty() ? inbound.username() : "hmac";
			default:
				throw new PlatformException(PlatformException.Code.CIF_403, "authentication", "profile " + interfaceId + " accepts no inbound call");
		}
	}

	private String basic(Clients.Inbound inbound, String authorization)
	{
		if (authorization == null || !authorization.regionMatches(true, 0, "Basic ", 0, 6)) throw refused("Basic authentication required");
		String decoded;

		try
		{
			decoded = new String(Base64.getDecoder().decode(authorization.substring(6).trim()), StandardCharsets.UTF_8);
		}
		catch (IllegalArgumentException e)
		{
			throw refused("authentication refused");
		}

		int colon = decoded.indexOf(':');
		String secret = clients.secret(inbound);
		boolean user = colon > 0 && Clients.equal(decoded.substring(0, colon), inbound.username());
		boolean password = colon > 0 && Clients.equal(decoded.substring(colon + 1), secret);
		if (!user || !password) throw refused("authentication refused");

        return inbound.username();
	}

	private void hmac(Clients.Inbound inbound, Map<String, String> headers, byte[] body)
	{
		String algorithm = inbound.setting(Clients.HMAC_ALGORITHM, "HmacSHA256");
		if (!ALGORITHMS.contains(algorithm))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "configuration", "HMAC algorithm " + algorithm + " not supported");
		}
		String given = headers.get(inbound.setting(Clients.HMAC_HEADER, "X-Signature"));
		String prefix = inbound.setting(Clients.HMAC_PREFIX, "");
		if (given == null || !given.startsWith(prefix)) throw refused("signature required");
		given = given.substring(prefix.length()).trim();

		byte[] expected;
		try
		{
			Mac mac = Mac.getInstance(algorithm);
			mac.init(new SecretKeySpec(clients.secret(inbound).getBytes(StandardCharsets.UTF_8), algorithm));
			expected = mac.doFinal(body != null ? body : new byte[0]);
		}
		catch (GeneralSecurityException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "hmac", "signature not computed: " + e.getClass().getSimpleName());
		}

		byte[] presented;
		try
		{
			presented = "base64".equals(inbound.setting(Clients.HMAC_ENCODING, "hex").toLowerCase(Locale.ROOT))
					? Base64.getDecoder().decode(given) : HexFormat.of().parseHex(given.toLowerCase(Locale.ROOT));
		}
		catch (IllegalArgumentException e)
		{
			throw refused("signature refused");
		}

		if (!MessageDigest.isEqual(expected, presented)) throw refused("signature refused");
	}

	private static PlatformException refused(String message)
	{
		return new PlatformException(PlatformException.Code.CIF_401, "authentication", message);
	}
}

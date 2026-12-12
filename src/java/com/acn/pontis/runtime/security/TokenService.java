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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Tokens of the clients of the node (D-42, D-43, D-44, D-102): opaque access and refresh tokens (32 random bytes,
 * base64url), registered in memory by their SHA-256 with the client, the profiles, the fingerprint of the credentials of
 * each profile, the expiry and the chain; the token itself is never kept or logged. A restart empties the registry
 * (release 1, D-70): the clients request new tokens.
 * <p>
 * A refresh token is used once: its use returns a new pair of the same chain; a second use revokes the whole chain. A
 * token whose profile changed its credentials, or is no longer active or OAuth2, is revoked at its next use.
 */
public final class TokenService
{
	private static final Logger log = LoggerFactory.getLogger(TokenService.class);
	private static final Logger audit = LoggerFactory.getLogger("com.acn.pontis.audit");

	/**
	 * Pair issued to a client.
	 *
	 * @param accessToken  access token
	 * @param refreshToken refresh token
	 * @param expiresIn    lifetime of the access token
	 * @param profiles     profiles the tokens give access to
	 */
	public record Tokens(String accessToken, String refreshToken, Duration expiresIn, Set<String> profiles)
	{
		/**
		 * Hides the tokens.
		 *
		 * @return description without the tokens
		 */
		@Override
		public String toString()
		{
			return "Tokens[profiles=" + profiles + ", expiresIn=" + expiresIn + "]";
		}
	}

	/**
	 * Holder of a valid access token.
	 *
	 * @param clientId client
	 * @param profiles profiles of the token
	 */
	public record Holder(String clientId, Set<String> profiles)
	{
        //nothing to be done
	}

	private static final class Entry
	{
		final boolean refresh;
		final String clientId;
		final Map<String, String> fingerprints;
		final Instant expires;
		final String chain;
		volatile boolean revoked;
		volatile boolean used;

		Entry(boolean refresh, String clientId, Map<String, String> fingerprints, Instant expires, String chain)
		{
			this.refresh = refresh;
			this.clientId = clientId;
			this.fingerprints = fingerprints;
			this.expires = expires;
			this.chain = chain;
		}
	}

	private final Map<String, Entry> registry = new ConcurrentHashMap<>();
	private final SecureRandom random = new SecureRandom();
	private final Supplier<Duration> accessLifetime;
	private final Supplier<Duration> refreshLifetime;
	private final Function<String, String> fingerprint;
	private final Clock clock;

	/**
	 * Create the service.
	 *
	 * @param accessLifetime  lifetime of the access tokens (<code>auth.token.lifetime</code>)
	 * @param refreshLifetime lifetime of the refresh tokens (<code>auth.refreshToken.lifetime</code>)
	 * @param fingerprint     current fingerprint of the credentials of a profile, <code>null</code> when it cannot hold
	 *                        tokens ({@link Clients#fingerprint})
	 * @param clock           clock
	 */
	public TokenService(Supplier<Duration> accessLifetime, Supplier<Duration> refreshLifetime, Function<String, String> fingerprint, Clock clock)
	{
		this.accessLifetime = accessLifetime;
		this.refreshLifetime = refreshLifetime;
		this.fingerprint = fingerprint;
		this.clock = clock;
	}

	/**
	 * Issue a pair of tokens.
	 *
	 * @param clientId client
	 * @param profiles profiles of the client, at least one
	 * @return tokens
	 * @throws PlatformException CIF-401 when a profile cannot hold tokens
	 */
	public Tokens issue(String clientId, Set<String> profiles)
	{
		sweep();
		Map<String, String> fingerprints = fingerprints(profiles);
		Tokens tokens = pair(clientId, fingerprints, UUID.randomUUID().toString());
		log.info("Tokens issued to client {} for {} (access {} s)", clientId, profiles, tokens.expiresIn().toSeconds());
		return tokens;
	}

	/**
	 * Use a refresh token: a new pair of the same chain.
	 *
	 * @param refreshToken refresh token
	 * @param clientId     authenticated client
	 * @return tokens
	 * @throws PlatformException CIF-401 (<code>reason = invalid_grant</code>) when the token is unknown, expired, revoked,
	 *                      of another client or already used (the chain is then revoked)
	 */
	public Tokens refresh(String refreshToken, String clientId)
	{
		Entry entry = refreshToken != null ? registry.get(hash(refreshToken)) : null;
		if (entry == null || !entry.refresh || !entry.clientId.equals(clientId))
		{
			throw invalid("invalid_grant", "refresh token not valid");
		}
		synchronized (entry)
		{
			if (entry.used)
			{
				int count = revokeChain(entry.chain);
				audit.warn("Refresh token of client {} used twice: chain revoked ({} tokens)", clientId, count);
				throw invalid("invalid_grant", "refresh token not valid");
			}
			entry.used = true;
		}
		if (entry.revoked || !clock.instant().isBefore(entry.expires)) throw invalid("invalid_grant", "refresh token not valid");

		Map<String, String> fingerprints = fingerprints(entry.fingerprints.keySet());
		if (!fingerprints.equals(entry.fingerprints))
		{
			revokeChain(entry.chain);
			throw invalid("invalid_grant", "credentials of the client changed");
		}
		// the access token of the previous pair stays valid until its expiry
		return pair(clientId, fingerprints, entry.chain);
	}

	/**
	 * Validate an access token for a profile.
	 *
	 * @param token   access token
	 * @param profile profile of the call, or {@link Clients#PLATFORM}
	 * @return holder
	 * @throws PlatformException CIF-401 when the token is not valid, CIF-403 when it is valid for other profiles only
	 */
	public Holder validate(String token, String profile)
	{
		Entry entry = token != null ? registry.get(hash(token)) : null;

		if (entry == null || entry.refresh || entry.revoked || !clock.instant().isBefore(entry.expires))
		{
			throw new PlatformException(PlatformException.Code.CIF_401, "token", "access token not valid");
		}

		String expected = entry.fingerprints.get(profile);

        if (expected == null) throw new PlatformException(PlatformException.Code.CIF_403, "token", "access token not valid for " + profile);

        if (!expected.equals(fingerprint.apply(profile)))
		{
			int count = revoke(profile, entry.clientId, "credentials changed or profile not active");
			log.info("Tokens of client {} for {} revoked at use ({}): credentials changed", entry.clientId, profile, count);
			throw new PlatformException(PlatformException.Code.CIF_401, "token", "access token not valid");
		}

		return new Holder(entry.clientId, Collections.unmodifiableSet(entry.fingerprints.keySet()));
	}

	/**
	 * Revoke one token of a client (RFC 7009): its whole chain.
	 *
	 * @param token    access or refresh token
	 * @param clientId client, <code>null</code> for any
	 * @return <code>true</code> when the token was known and belonged to the client
	 */
	public boolean revoke(String token, String clientId)
	{
		Entry entry = token != null ? registry.get(hash(token)) : null;

        if (entry == null || (clientId != null && !entry.clientId.equals(clientId))) return false;

        int count = revokeChain(entry.chain);
		audit.info("Token chain of client {} revoked by the client ({} tokens)", entry.clientId, count);

        return true;
	}

	/**
	 * Revoke the tokens of a profile, of a client, or of a client for a profile.
	 *
	 * @param profile  profile, <code>null</code> for any
	 * @param clientId client, <code>null</code> for any
	 * @param reason   reason, for the audit log
	 * @return number of tokens revoked
	 */
	public int revoke(String profile, String clientId, String reason)
	{
		if (profile == null && clientId == null) throw new IllegalArgumentException("profile or client required");

        int count = 0;

        for (Entry entry : registry.values())
		{
			if (entry.revoked) continue;
			if (profile != null && !entry.fingerprints.containsKey(profile)) continue;
			if (clientId != null && !entry.clientId.equals(clientId)) continue;
			entry.revoked = true;
			count++;
		}

		audit.info("Tokens revoked (profile {}, client {}): {} – {}", profile != null ? profile : "*", clientId != null ? clientId : "*", count, reason);

        return count;
	}

	/**
	 * Get the number of tokens in the registry, revoked and expired ones not yet removed included.
	 *
	 * @return number of tokens
	 */
	public int size()
	{
		return registry.size();
	}

	/**
	 * Remove the expired tokens.
	 */
	public void sweep()
	{
		Instant now = clock.instant();

		registry.values().removeIf(entry -> !now.isBefore(entry.expires));
	}

	private Tokens pair(String clientId, Map<String, String> fingerprints, String chain)
	{
		Instant now = clock.instant();
		Duration access = accessLifetime.get();

        String accessToken = token();
		String refreshToken = token();

        registry.put(hash(accessToken), new Entry(false, clientId, fingerprints, now.plus(access), chain));
		registry.put(hash(refreshToken), new Entry(true, clientId, fingerprints, now.plus(refreshLifetime.get()), chain));

        return new Tokens(accessToken, refreshToken, access, Collections.unmodifiableSet(new LinkedHashSet<>(fingerprints.keySet())));
	}

	private Map<String, String> fingerprints(Set<String> profiles)
	{
		if (profiles.isEmpty()) throw invalid("invalid_client", "client has no profile");
		Map<String, String> fingerprints = new LinkedHashMap<>();

        for (String profile : profiles)
		{
			String value = fingerprint.apply(profile);
			if (value == null) throw invalid("invalid_grant", "profile " + profile + " does not accept tokens");
			fingerprints.put(profile, value);
		}

		return Collections.unmodifiableMap(fingerprints);
	}

	private int revokeChain(String chain)
	{
		int count = 0;

        for (Entry entry : registry.values())
		{
			if (entry.chain.equals(chain) && !entry.revoked)
			{
				entry.revoked = true;
				count++;
			}
		}

		return count;
	}

	private String token()
	{
		byte[] bytes = new byte[32];
		random.nextBytes(bytes);

        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}

	private static String hash(String token)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	private static PlatformException invalid(String reason, String message)
	{
		return new PlatformException(PlatformException.Code.CIF_401, reason, message);
	}
}

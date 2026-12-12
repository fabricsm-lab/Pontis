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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Clients that call the node (D-102): the external systems of each profile, with the inbound settings of the connector
 * instance (<code>inbound.authType</code>, <code>inbound.username</code>, <code>inbound.password</code> in the local
 * store), and CIF itself, client <code>auth.system.user</code> of the pseudo-profile {@link #PLATFORM}.
 * <p>
 * The fingerprint of a profile changes with its authentication type, its user or the version of its secret in the local
 * store, never with the secret value itself: a token issued under another fingerprint is revoked at its next use.
 */
public final class Clients
{
	/** Pseudo-profile of the calls of CIF (management API, synchronous channel). */
	public static final String PLATFORM = "cif";

	/** Inbound authentication type of a profile: <code>basic</code>, <code>oauth2</code>, <code>hmac</code>. */
	public static final String AUTH_TYPE = "inbound.authType";
	/** Basic: user; OAuth2: client ID; HMAC: name of the client in the logs. */
	public static final String USERNAME = "inbound.username";
	/** Basic: password; OAuth2: client secret; HMAC: signing key (secret). */
	public static final String PASSWORD = "inbound.password";
	/** HMAC: header of the signature (default <code>X-Signature</code>). */
	public static final String HMAC_HEADER = "inbound.hmac.header";
	/** HMAC: algorithm, <code>HmacSHA256</code> (default), <code>HmacSHA512</code> or <code>HmacSHA1</code>. */
	public static final String HMAC_ALGORITHM = "inbound.hmac.algorithm";
	/** HMAC: encoding of the signature, <code>hex</code> (default) or <code>base64</code>. */
	public static final String HMAC_ENCODING = "inbound.hmac.encoding";
	/** HMAC: prefix of the signature value, e.g. <code>sha256=</code>. */
	public static final String HMAC_PREFIX = "inbound.hmac.prefix";

	/**
	 * Inbound settings of a profile.
	 *
	 * @param interfaceId profile
	 * @param authType    authentication type, lower case
	 * @param username    user or client ID
	 * @param password    value of <code>inbound.password</code> as configured (<code>karaf:&lt;alias&gt;</code>)
	 * @param settings    every <code>inbound.*</code> setting, secrets as references
	 */
	public record Inbound(String interfaceId, String authType, String username, String password, Map<String, String> settings)
	{
		/**
		 * Get a setting.
		 *
		 * @param name         name
		 * @param defaultValue value when missing or empty
		 * @return value
		 */
		public String setting(String name, String defaultValue)
		{
			String value = settings.get(name);
			return value == null || value.isEmpty() ? defaultValue : value;
		}
	}

	private final Supplier<PontisConfig> config;
	private final Supplier<AgentConfig> agentConfig;
	private final LocalSecretStore store;

	/**
	 * Create the clients.
	 *
	 * @param config      configuration of the node
	 * @param agentConfig configuration loaded from CIF, <code>null</code> while none is loaded
	 * @param store       local secrets store
	 */
	public Clients(Supplier<PontisConfig> config, Supplier<AgentConfig> agentConfig, LocalSecretStore store)
	{
		this.config = config;
		this.agentConfig = agentConfig;
		this.store = store;
	}

	/**
	 * Get the inbound settings of a profile.
	 *
	 * @param interfaceId profile
	 * @return settings, <code>null</code> when the profile is not active on this node or has no connector instance
	 */
	public Inbound inbound(String interfaceId)
	{
		AgentConfig loaded = agentConfig.get();
		AgentConfig.Profile profile = loaded != null ? loaded.profile(interfaceId) : null;

        if (profile == null || profile.connector() == null) return null;

		Map<String, String> settings = new LinkedHashMap<>();
		for (AgentConfig.Parameter parameter : profile.connector().parameters())
		{
			if (parameter.property() != null && parameter.property().startsWith("inbound.")) settings.put(parameter.property(), parameter.value());
		}

		String type = settings.getOrDefault(AUTH_TYPE, "");

        return new Inbound(interfaceId, type == null ? "" : type.trim().toLowerCase(Locale.ROOT), settings.get(USERNAME), settings.get(PASSWORD), settings);
	}

	/**
	 * Resolve the inbound secret of a profile.
	 *
	 * @param inbound inbound settings
	 * @return secret
	 * @throws PlatformException CIF-424 when the secret is not set on this node, CIF-400 when it is not a reference
	 */
	public String secret(Inbound inbound)
	{
		if (!SecretResolver.isReference(inbound.password()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "configuration", PASSWORD + " of " + inbound.interfaceId() + " must be a karaf: reference");
		}

		return new SecretResolver(store).resolve(inbound.password());
	}

	/**
	 * Find the profiles of a client of the token endpoint: the profiles with <code>inbound.authType = oauth2</code>
	 * whose client ID and secret match, and {@link #PLATFORM} for <code>auth.system.user</code>.
	 *
	 * @param clientId client ID
	 * @param secret   client secret
	 * @return profiles, empty when the credentials match none
	 */
	public Set<String> authenticate(String clientId, String secret)
	{
		Set<String> profiles = new LinkedHashSet<>();
		if (clientId == null || secret == null || clientId.isEmpty()) return profiles;

		if (equal(clientId, config.get().get(PontisConfig.AUTH_SYSTEM_USER)))
		{
			try
			{
				if (equal(secret, new SecretResolver(store).credential(PontisConfig.AUTH_SYSTEM_PASSWORD, config.get().get(PontisConfig.AUTH_SYSTEM_PASSWORD))))
				{
					profiles.add(PLATFORM);
				}
			}
			catch (PlatformException e)
			{
				// password of CIF not set: CIF cannot get a token
			}
		}

		AgentConfig loaded = agentConfig.get();
		if (loaded == null) return profiles;
		for (String interfaceId : loaded.interfaceIds())
		{
			Inbound inbound = inbound(interfaceId);
			if (inbound == null || !"oauth2".equals(inbound.authType()) || !equal(clientId, inbound.username())) continue;

            try
			{
				if (equal(secret, secret(inbound))) profiles.add(interfaceId);
			}
			catch (PlatformException e)
			{
				// secret missing on this node: the profile cannot issue tokens
			}
		}
		return profiles;
	}

	/**
	 * Get the fingerprint of the credentials of a profile.
	 *
	 * @param interfaceId profile or {@link #PLATFORM}
	 * @return fingerprint, <code>null</code> when the profile is not active or not OAuth2 (its tokens are invalid)
	 */
	public String fingerprint(String interfaceId)
	{
		if (PLATFORM.equals(interfaceId))
		{
			String value = config.get().get(PontisConfig.AUTH_SYSTEM_PASSWORD);
			String alias = SecretResolver.isReference(value) ? SecretResolver.alias(value) : PontisConfig.AUTH_SYSTEM_PASSWORD;
			return digest("cif|" + config.get().get(PontisConfig.AUTH_SYSTEM_USER) + "|" + alias + "|" + version(alias));
		}

		Inbound inbound = inbound(interfaceId);
		if (inbound == null || !"oauth2".equals(inbound.authType())) return null;
		String alias = SecretResolver.isReference(inbound.password()) ? SecretResolver.alias(inbound.password()) : "";

        return digest(inbound.authType() + "|" + inbound.username() + "|" + alias + "|" + version(alias));
	}

	private String version(String alias)
	{
		if (alias.isEmpty() || !store.isOpen()) return "-";
		LocalSecretStore.Entry entry = store.entry(alias);

		return entry == null ? "-" : entry.version() + "@" + entry.changed();
	}

	private static String digest(String text)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	/**
	 * Compare two values in constant time.
	 *
	 * @param a first value
	 * @param b second value
	 * @return <code>true</code> when both are set and equal
	 */
	public static boolean equal(String a, String b)
	{
		return a != null && b != null && MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
	}
}

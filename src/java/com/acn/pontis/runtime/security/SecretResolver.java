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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * Resolves the secret references of the configuration: a value <code>karaf:&lt;alias&gt;</code> (parameter of a
 * connector instance, key of <code>com.acn.pontis.cfg</code>) is replaced by the value of the alias in the
 * {@link LocalSecretStore}; any other value is returned unchanged. A Pontis credential left empty in the configuration
 * is read under its standard alias (the configuration key).
 */
public final class SecretResolver
{
	/** Prefix of a reference to the local store. */
	public static final String PREFIX = "karaf:";

	private final LocalSecretStore store;

	/**
	 * Create a resolver.
	 *
	 * @param store local store
	 */
	public SecretResolver(LocalSecretStore store)
	{
		this.store = store;
	}

	/**
	 * Tell whether a value is a reference to the local store.
	 *
	 * @param value value, can be <code>null</code>
	 * @return <code>true</code> for <code>karaf:&lt;alias&gt;</code>
	 */
	public static boolean isReference(String value)
	{
		return value != null && value.startsWith(PREFIX) && value.length() > PREFIX.length();
	}

	/**
	 * Get the alias of a reference.
	 *
	 * @param reference <code>karaf:&lt;alias&gt;</code>
	 * @return alias
	 * @throws IllegalArgumentException when the value is not a reference
	 */
	public static String alias(String reference)
	{
		if (!isReference(reference)) throw new IllegalArgumentException("Not a karaf: reference");
		return reference.substring(PREFIX.length());
	}

	/**
	 * Resolve a value.
	 *
	 * @param value value or reference, can be <code>null</code>
	 * @return resolved value
	 * @throws PlatformException CIF-424 when the alias is missing on this node, CIF-500 when the store is locked
	 */
	public String resolve(String value)
	{
		return isReference(value) ? store.resolve(alias(value)) : value;
	}

	/**
	 * Resolve a Pontis credential: the reference given in the configuration, or the standard alias when it is empty.
	 *
	 * @param key   configuration key, e.g. <code>sn.oauth.clientSecret</code>
	 * @param value value of the key, <code>null</code> or empty for the standard alias
	 * @return resolved value
	 * @throws PlatformException CIF-424 when the alias is missing on this node
	 */
	public String credential(String key, String value)
	{
		return value == null || value.isEmpty() ? store.resolve(key) : resolve(value);
	}

	/**
	 * Get the references that do not resolve on this node (<code>acn:secret-check</code>, heartbeat state
	 * <i>secret missing</i>).
	 *
	 * @param values values or references
	 * @return missing references, <code>karaf:&lt;alias&gt;</code>
	 */
	public List<String> missing(Collection<String> values)
	{
		List<String> missing = new ArrayList<>();

		for (String value : values)
		{
			if (isReference(value) && !store.contains(alias(value)) && !missing.contains(value)) missing.add(value);
		}

		return missing;
	}
}

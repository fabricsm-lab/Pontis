package com.acn.pontis.runtime;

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

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Masking rules of Pontis: a secret value never reaches a log, an envelope, a transaction or error log, the
 * heartbeat, an export or an exception message (non-negotiable rule 1). The rules are applied:
 * <ul>
 * 	<li>by key: a configuration key, parameter, header or attribute whose name says it holds a secret
 * 	({@link #isSecretKey(String)}) is always shown as {@link #MASK};</li>
 * 	<li>by content: free text (a message, a payload excerpt, an HTTP trace) is cleaned with {@link #mask(String)}
 * 	before it is logged or written to CIF.</li>
 * </ul>
 * Attributes flagged <code>masked</code> in CIF are masked by their flag, not by these rules.
 */
public final class Masking
{
	/** Text shown in place of a secret value. */
	public static final String MASK = "******";

	/** Parts of a key name that mark a secret value (compared in lower case). */
	private static final String[] SECRET_KEY_PARTS = {
			"password", "passwd", "secret", "token", "apikey", "api-key", "api_key", "passphrase", "privatekey",
			"private-key", "private_key", "credential", "masterkey", "signature", "authorization", "cookie"
	};

	/** Endings of a key name that describe a secret without holding it (URL, lifetime, alias, state ...). */
	private static final String[] NOT_SECRET_SUFFIXES = {
			"url", "uri", "lifetime", "type", "env", "path", "dir", "file", "alias", "state", "version", "header", "name"
	};

	/** Jasypt values: <code>ENC(...)</code>. */
	private static final Pattern ENCRYPTED = Pattern.compile("ENC\\([^)]*\\)");

	/** Authorization schemes followed by a credential: <code>Basic xxx</code>, <code>Bearer xxx</code>. */
	private static final Pattern AUTH_SCHEME = Pattern.compile("(?i)\\b(Basic|Bearer|Digest|Negotiate)\\s+[A-Za-z0-9._~+/=-]{6,}");

	/** <code>key=value</code>, <code>key: value</code>, <code>"key":"value"</code> with a secret key name. */
	private static final Pattern KEY_VALUE = Pattern.compile(
			"(?i)(\"?[A-Za-z0-9_.-]*(?:password|passwd|secret|token|apikey|api-key|api_key|passphrase|authorization|cookie)[A-Za-z0-9_.-]*\"?\\s*[:=]\\s*)(\"[^\"]*\"|[^\\s,;&}]+)");

	private Masking()
	{
		// static helpers only
	}

	/**
	 * Tell whether a key (configuration key, parameter, header or property name) holds a secret value.
	 *
	 * @param key key name, can be <code>null</code>
	 * @return <code>true</code> when the value must never be shown
	 */
	public static boolean isSecretKey(String key)
	{
		if (key == null) return false;

		// only the last segment counts: "auth.token.lifetime" or "sn.oauth.tokenUrl" describe a secret, they are none
		String name = key.toLowerCase(Locale.ROOT);
		int dot = name.lastIndexOf('.');

        if (dot >= 0 && dot < name.length() - 1 && !"key".equals(name.substring(dot + 1))) name = name.substring(dot + 1);

        for (String suffix : NOT_SECRET_SUFFIXES)
		{
			if (name.endsWith(suffix)) return false;
		}

		for (String part : SECRET_KEY_PARTS)
		{
			if (name.contains(part)) return true;
		}

		return name.endsWith(".key") || name.endsWith("_key");
	}

	/**
	 * Get the value to show for a key: {@link #MASK} for a secret key with a value, the value otherwise.
	 *
	 * @param key   key name
	 * @param value value, can be <code>null</code>
	 * @return value to log
	 */
	public static String value(String key, String value)
	{
		if (value == null || value.isEmpty()) return value;

		return isSecretKey(key) ? MASK : value;
	}

	/**
	 * Clean a free text: Jasypt values, authorization credentials and <code>key=value</code> pairs with a secret
	 * key name are replaced by {@link #MASK}.
	 *
	 * @param text text to log, can be <code>null</code>
	 * @return masked text
	 */
	public static String mask(String text)
	{
		if (text == null || text.isEmpty()) return text;

		String result = ENCRYPTED.matcher(text).replaceAll("ENC(" + MASK + ")");
		result = AUTH_SCHEME.matcher(result).replaceAll("$1 " + MASK);

		Matcher matcher = KEY_VALUE.matcher(result);
		StringBuilder buffer = new StringBuilder();

		while (matcher.find())
		{
			String value = matcher.group(2);
			String masked = value.startsWith("\"") ? "\"" + MASK + "\"" : MASK;
			matcher.appendReplacement(buffer, Matcher.quoteReplacement(matcher.group(1) + masked));
		}

		matcher.appendTail(buffer);

		return buffer.toString();
	}
}

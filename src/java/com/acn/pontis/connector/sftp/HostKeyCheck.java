package com.acn.pontis.connector.sftp;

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

import org.apache.sshd.client.keyverifier.ServerKeyVerifier;
import org.apache.sshd.client.session.ClientSession;
import org.apache.sshd.common.AttributeRepository;
import org.apache.sshd.common.config.keys.AuthorizedKeyEntry;
import org.apache.sshd.common.config.keys.KeyUtils;
import org.apache.sshd.common.config.keys.PublicKeyEntryResolver;
import org.apache.sshd.common.digest.BuiltinDigests;

import java.net.SocketAddress;
import java.security.PublicKey;

/**
 * Check of the host key of the external system against the setting <code>sftp.hostKey</code> of the connector
 * instance: an OpenSSH fingerprint (<code>SHA256:...</code>) or a public key line (<code>ssh-ed25519 AAAA...</code>,
 * as in <code>known_hosts</code> without the host names). There is no trust on first use: a host key that does not
 * match refuses the connection.
 */
final class HostKeyCheck implements ServerKeyVerifier
{
	/** Check of one connection, put in its context (it outlives the session, closed when the key is refused). */
	static final AttributeRepository.AttributeKey<Expected> EXPECTED = new AttributeRepository.AttributeKey<>();

	/**
	 * Expected host key of one connection, and the fingerprint seen when the key was refused.
	 */
	static final class Expected
	{
		private final String value;
		private volatile String refused;

		Expected(String value)
		{
			this.value = value;
		}

		/**
		 * Get the fingerprint of a refused host key.
		 *
		 * @return fingerprint, <code>null</code> when no key was refused
		 */
		String refused()
		{
			return refused;
		}
	}

	@Override
	public boolean verifyServerKey(ClientSession session, SocketAddress remoteAddress, PublicKey serverKey)
	{
		AttributeRepository context = session.getConnectionContext();
		Expected expected = context != null ? context.getAttribute(EXPECTED) : null;
		boolean ok = expected != null && matches(expected.value, serverKey);
		if (!ok && expected != null) expected.refused = fingerprint(serverKey);
		return ok;
	}

	/**
	 * Tell whether a host key matches the setting.
	 *
	 * @param expected  fingerprint or public key line
	 * @param serverKey key of the server
	 * @return <code>true</code> when it matches
	 */
	static boolean matches(String expected, PublicKey serverKey)
	{
		if (expected == null || expected.trim().isEmpty()) return false;
		String value = expected.trim();
		if (value.regionMatches(true, 0, "SHA256:", 0, 7))
		{
			return strip(fingerprint(serverKey)).equals(strip(value.substring(0, 7).toUpperCase() + value.substring(7)));
		}
		try
		{
			PublicKey key = AuthorizedKeyEntry.parseAuthorizedKeyEntry(value).resolvePublicKey(null, null, PublicKeyEntryResolver.IGNORING);
			return key != null && KeyUtils.compareKeys(key, serverKey);
		}
		catch (Exception e)
		{
			return false;
		}
	}

	/**
	 * OpenSSH fingerprint of a key.
	 *
	 * @param key public key
	 * @return <code>SHA256:...</code>
	 */
	static String fingerprint(PublicKey key)
	{
		return KeyUtils.getFingerPrint(BuiltinDigests.sha256, key);
	}

	private static String strip(String fingerprint)
	{
		String value = fingerprint;
		while (value.endsWith("=")) value = value.substring(0, value.length() - 1);
		return value;
	}
}

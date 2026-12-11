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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MaskingTest
{
	@Test
	void secretKeys()
	{
		assertTrue(Masking.isSecretKey("sn.password"));
		assertTrue(Masking.isSecretKey("sn.oauth.clientSecret"));
		assertTrue(Masking.isSecretKey("auth.system.password"));
		assertTrue(Masking.isSecretKey("X-Api-Key"));
		assertTrue(Masking.isSecretKey("proxy.password"));
		assertTrue(Masking.isSecretKey("hmac.key"));
		assertTrue(Masking.isSecretKey("Authorization"));
	}

	@Test
	void keysThatOnlyDescribeASecret()
	{
		assertFalse(Masking.isSecretKey("auth.token.lifetime"));
		assertFalse(Masking.isSecretKey("auth.refreshToken.lifetime"));
		assertFalse(Masking.isSecretKey("sn.oauth.tokenUrl"));
		assertFalse(Masking.isSecretKey("secrets.masterKey.env"));
		assertFalse(Masking.isSecretKey("secrets.file"));
		assertFalse(Masking.isSecretKey("ssl.keystore"));
		assertFalse(Masking.isSecretKey("sn.username"));
		assertFalse(Masking.isSecretKey(null));
	}

	@Test
	void valueByKey()
	{
		assertEquals(Masking.MASK, Masking.value("sn.password", "s3cr3t"));
		assertEquals("cif-admin", Masking.value("auth.system.user", "cif-admin"));
		assertNull(Masking.value("sn.password", null));
	}

	@Test
	void freeText()
	{
		String text = "password=s3cr3t user=bob Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.x.y value ENC(abc123)"
				+ " {\"clientSecret\":\"xyz\",\"name\":\"n\"}";
		String masked = Masking.mask(text);

		assertFalse(masked.contains("s3cr3t"));
		assertFalse(masked.contains("eyJhbGciOiJIUzI1NiJ9"));
		assertFalse(masked.contains("abc123"));
		assertFalse(masked.contains("xyz"));
		assertTrue(masked.contains("user=bob"));
		assertTrue(masked.contains("\"name\":\"n\""));
	}

	@Test
	void basicCredentials()
	{
		assertEquals("Basic " + Masking.MASK, Masking.mask("Basic dXNlcjpwYXNzd29yZA=="));
	}
}

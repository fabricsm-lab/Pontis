package com.acn.pontis.runtime.config;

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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PontisConfigTest
{
	private static Map<String, String> valid()
	{
		Map<String, String> map = new HashMap<>();
		map.put(PontisConfig.SN_INSTANCE_URL, "https://dev12345.service-now.com");
		map.put(PontisConfig.SN_AGENT, "karaf.dc1");
		map.put(PontisConfig.ECC_POLL_INTERVAL, "2000");
		map.put(PontisConfig.ECC_CLAIM_LEASE, "300");
		map.put(PontisConfig.AUTH_TOKEN_LIFETIME, "900s");
		map.put(PontisConfig.SN_OAUTH_TOKEN_URL, "/oauth_token.do");
		map.put(PontisConfig.SECRETS_MASTER_KEY_ENV, "ACN_SECRETS_KEY");
		return map;
	}

	@Test
	void validConfiguration()
	{
		PontisConfig config = new PontisConfig(valid());

		assertTrue(config.validate().isEmpty(), config.validate().toString());
		assertEquals("karaf.dc1", config.getAgent());
		assertEquals("/pontis", config.getContext());
		assertEquals(4569, config.getInt(PontisConfig.LISTEN_PORT, 4569));
	}

	@Test
	void publicUrl()
	{
		Map<String, String> values = valid();
		assertNull(new PontisConfig(values).getPublicUrl());
		values.put(PontisConfig.LISTEN_PUBLIC_URL, "https://pontis-dc1.client.example:4569/");
		PontisConfig config = new PontisConfig(values);
		assertTrue(config.validate().isEmpty(), config.validate().toString());
		assertEquals("https://pontis-dc1.client.example:4569", config.getPublicUrl());
		values.put(PontisConfig.LISTEN_PUBLIC_URL, "pontis-dc1:4569");
		assertTrue(new PontisConfig(values).validate().stream().anyMatch(problem -> problem.startsWith(PontisConfig.LISTEN_PUBLIC_URL)));
		values.put(PontisConfig.LISTEN_PUBLIC_URL, "https://pontis-dc1/x?token=1");
		assertTrue(new PontisConfig(values).validate().stream().anyMatch(problem -> problem.startsWith(PontisConfig.LISTEN_PUBLIC_URL)));
	}

	@Test
	void durations()
	{
		PontisConfig config = new PontisConfig(valid());

		assertEquals(2000L, config.getMillis(PontisConfig.ECC_POLL_INTERVAL, "2000", TimeUnit.MILLISECONDS));
		assertEquals(300000L, config.getMillis(PontisConfig.ECC_CLAIM_LEASE, "300", TimeUnit.SECONDS));
		assertEquals(900000L, config.getMillis(PontisConfig.AUTH_TOKEN_LIFETIME, "900", TimeUnit.SECONDS));
		assertEquals(60000L, config.getMillis(PontisConfig.HEARTBEAT_INTERVAL, "60", TimeUnit.SECONDS));
		assertEquals(2000L, PontisConfig.parseMillis("2000ms", TimeUnit.SECONDS));
		assertEquals(120000L, PontisConfig.parseMillis("2m", TimeUnit.SECONDS));
		assertThrows(IllegalArgumentException.class, () -> PontisConfig.parseMillis("soon", TimeUnit.SECONDS));
		assertThrows(IllegalArgumentException.class, () -> PontisConfig.parseMillis("-5s", TimeUnit.SECONDS));
	}

	@Test
	void mandatoryValues()
	{
		List<String> problems = new PontisConfig(new HashMap<>()).validate();

		// an unpaired node has no instance URL yet (D-65)
		assertFalse(problems.stream().anyMatch(p -> p.startsWith(PontisConfig.SN_INSTANCE_URL)));
		assertFalse(new PontisConfig(new HashMap<>()).isPaired());
		assertTrue(problems.stream().anyMatch(p -> p.startsWith(PontisConfig.SN_AGENT)));
	}

	@Test
	void wrongValues()
	{
		Map<String, String> map = valid();
		map.put(PontisConfig.SN_INSTANCE_URL, "http://dev12345.service-now.com");
		map.put(PontisConfig.LISTEN_PORT, "99999");
		map.put(PontisConfig.TRANSPORT_DEFAULT, "kafka");
		map.put(PontisConfig.ECC_CLAIM_LEASE, "later");
		List<String> problems = new PontisConfig(map).validate();

		assertEquals(4, problems.size(), problems.toString());
	}

	@Test
	void noSecretInTheFile()
	{
		Map<String, String> map = valid();
		map.put("sn.oauth.clientSecret", "s3cr3t");
		map.put("auth.system.password", "karaf:auth.system.password");
		PontisConfig config = new PontisConfig(map);
		List<String> problems = config.validate();

		assertEquals(1, problems.size(), problems.toString());
		assertTrue(problems.get(0).startsWith("sn.oauth.clientSecret"));
		assertFalse(problems.get(0).contains("s3cr3t"));
		assertFalse(config.toString().contains("s3cr3t"));
	}

	@Test
	void serviceKeepsThePreviousConfiguration()
	{
		PontisConfigService service = new PontisConfigService();
		List<PontisConfig> received = new ArrayList<>();
		service.addListener(received::add);

		service.updated(null);
		assertNull(service.getConfig());

		Hashtable<String, Object> good = new Hashtable<>(valid());
		service.updated(good);
		PontisConfig first = service.getConfig();
		assertEquals(1, received.size());

		Hashtable<String, Object> bad = new Hashtable<>(valid());
		bad.put(PontisConfig.SN_INSTANCE_URL, "ftp://nowhere");
		service.updated(bad);
		assertSame(first, service.getConfig());
		assertEquals(1, received.size());
	}
}

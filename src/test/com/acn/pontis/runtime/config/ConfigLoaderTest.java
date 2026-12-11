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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.services.platform.ServiceNowService;
import com.acn.pontis.services.platform.TestPlatform;
import com.acn.pontis.services.platform.TestServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.smeasy.core.api.config.AuthConfig;
import org.smeasy.core.api.config.ConnectorConfig;
import org.smeasy.snow.ServiceNowConnector;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ConfigLoaderTest
{
	private static final String T = "/api/now/table/acn_cif_";

	private TestServer server;
	private ServiceNowService service;

	@BeforeEach
	void start() throws IOException
	{
		server = new TestServer();
		service = new ServiceNowService(ServiceNowConnector.create(ConnectorConfig.builder().name("test").type(ServiceNowConnector.TYPE)
				.url(server.url()).auth(AuthConfig.basic("u", "p")).build()), null);
	}

	@AfterEach
	void stop()
	{
		service.close();
		server.close();
	}

	@Test
	void loadsTheProfilesOfTheAgent()
	{
		TestPlatform.tables(server, "paired");
		AgentConfig config = new ConfigLoader(service, "karaf.dc1", Set.of("http", "tmf")::contains).load("2026-12-10T08:30:00Z#42");

		assertEquals("a1", config.agentId());
		assertEquals("2026-12-10T08:30:00Z#42", config.version());
		assertEquals(Set.of("pipeline"), config.profiles().keySet());
		assertTrue(config.errors().get("noc_tt").contains("sftp not deployed"));
		assertEquals("no connector instance", config.errors().get("orphan"));
		assertEquals(List.of("noc_tt", "orphan", "pipeline"), config.interfaceIds());

		AgentConfig.Profile pipeline = config.profile("pipeline");
		assertEquals(41, pipeline.version());
		assertEquals(Integer.valueOf(3), pipeline.retryCount());
		assertNull(pipeline.retryInterval());
		assertEquals(List.of("pdf", "txt"), pipeline.attachmentTypes());
		assertEquals(AgentConfig.SecurityLevel.STANDARD, pipeline.securityLevel());
		assertNull(pipeline.channelOverride());

		AgentConfig.ConnectorInstance connector = pipeline.connector();
		assertEquals("http", connector.connector());
		assertEquals(3, connector.settingsVersion());
		assertEquals("pipeline.client.local", connector.parameter("host"));
		assertEquals(List.of("karaf:pipeline.outbound.password"), pipeline.secretReferences());
		assertEquals(1, connector.headers().size(), "Authorization is never loaded");
		assertEquals("X-Api-Version", connector.headers().get(0).name());

		AgentConfig.Message message = pipeline.message("CREATE_VM");
		assertEquals("async", message.execution());
		assertNull(message.timeout());
		assertEquals(2, message.attributes("request").size());
		assertEquals("string", message.attributes("request").get(1).type());
		assertEquals(1, message.transformations("OUT").size());
		assertEquals("uuid", message.headers().get(0).value());
		assertEquals(List.of("rootPassword"), config.maskedAttributes());
		assertFalse(message.transformations("OUT").get(0).toString().contains("$"));
	}

	@Test
	void queriesOfTheTableApi()
	{
		TestPlatform.tables(server, "paired");
		new ConfigLoader(service, "karaf.dc1", name -> true).load(null);

		assertEquals("name=karaf.dc1", query(T + "agent"));
		assertEquals("agent=a1^status=active^ORDERBYinterface_id", query(T + "profile"));
		assertEquals("profileINp1,p2,p3", query(T + "connector_instance"));
		assertEquals("status=active^profileINp1,p2,p3^ORDERBYorder^ORDERBYmessage_id", query(T + "message"));
		assertEquals("active=true^messageINm1^ORDERBYorder", query(T + "transformation"));
		assertEquals(2, server.requests(T + "header").size());
	}

	@Test
	void agentNotPaired()
	{
		TestPlatform.tables(server, "pending");
		PlatformException e = assertThrows(PlatformException.class, () -> new ConfigLoader(service, "karaf.dc1", name -> true).load(null));
		assertEquals(PlatformException.Code.CIF_409, e.getCode());

		server.on(T + "agent", request -> TestServer.Reply.json(200, "{\"result\":[]}"));
		assertEquals(PlatformException.Code.CIF_404, assertThrows(PlatformException.class,
				() -> new ConfigLoader(service, "karaf.dc1", name -> true).load(null)).getCode());
	}

	@Test
	void failedRefreshKeepsThePreviousConfiguration()
	{
		TestPlatform.tables(server, "paired");
		ConfigService cache = new ConfigService(new ConfigLoader(service, "karaf.dc1", name -> true), "karaf.dc1");
		AtomicReference<AgentConfig> seen = new AtomicReference<>();
		cache.addListener(seen::set);

		assertTrue(cache.current().profiles().isEmpty());
		AgentConfig first = cache.refresh("v1");
		assertSame(first, seen.get());
		assertNotNull(cache.lastRefresh());

		server.on(T + "profile", request -> TestServer.Reply.status(503));
		assertThrows(PlatformException.class, () -> cache.refresh("v2"));
		assertSame(first, cache.current());
		assertTrue(cache.lastError().startsWith("CIF-503"), cache.lastError());

		TestPlatform.tables(server, "paired");
		cache.refresh("v3");
		assertNull(cache.lastError());
		assertEquals("v3", cache.current().version());
	}

	private String query(String path)
	{
		String raw = server.requests(path).get(0).rawQuery();
		for (String pair : raw.split("&"))
		{
			if (pair.startsWith("sysparm_query=")) return URLDecoder.decode(pair.substring(14), StandardCharsets.UTF_8);
		}
		return null;
	}
}

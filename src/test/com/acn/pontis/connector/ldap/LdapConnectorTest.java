package com.acn.pontis.connector.ldap;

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

import com.acn.pontis.api.connector.ConnectorCall;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.unboundid.ldap.listener.InMemoryDirectoryServer;
import com.unboundid.ldap.listener.InMemoryDirectoryServerConfig;
import com.unboundid.ldap.listener.InMemoryListenerConfig;
import com.unboundid.ldap.sdk.Entry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class LdapConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private InMemoryDirectoryServer server;
	private final LdapConnector connector = new LdapConnector("1.0.1");

	@BeforeEach
	void start() throws Exception
	{
		InMemoryDirectoryServerConfig config = new InMemoryDirectoryServerConfig("dc=acme,dc=com");
		config.addAdditionalBindCredentials("cn=pontis,dc=acme,dc=com", "Ldap-Pw-1");
		config.setListenerConfigs(InMemoryListenerConfig.createLDAPConfig("ldap", 0));
		server = new InMemoryDirectoryServer(config);
		server.add(new Entry("dn: dc=acme,dc=com", "objectClass: top", "objectClass: domain", "dc: acme"));
		server.add(new Entry("dn: ou=Users,dc=acme,dc=com", "objectClass: organizationalUnit", "ou: Users"));
		server.add(new Entry("dn: ou=Groups,dc=acme,dc=com", "objectClass: organizationalUnit", "ou: Groups"));
		server.add(new Entry("dn: uid=jdoe,ou=Users,dc=acme,dc=com", "objectClass: inetOrgPerson", "uid: jdoe", "cn: John Doe", "sn: Doe",
				"mail: john.doe@acme.com"));
		server.add(new Entry("dn: uid=asmith,ou=Users,dc=acme,dc=com", "objectClass: inetOrgPerson", "uid: asmith", "cn: Anna Smith", "sn: Smith"));
		server.add(new Entry("dn: cn=operators,ou=Groups,dc=acme,dc=com", "objectClass: groupOfNames", "cn: operators",
				"member: uid=asmith,ou=Users,dc=acme,dc=com"));
		server.startListening();
	}

	@AfterEach
	void stop()
	{
		server.shutDown(true);
	}

	private Map<String, String> settings()
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("ldap.url", "ldap://127.0.0.1:" + server.getListenPort());
		settings.put("ldap.bindDn", "cn=pontis,dc=acme,dc=com");
		settings.put("ldap.password", "Ldap-Pw-1");
		settings.put("ldap.baseDn", "dc=acme,dc=com");
		return settings;
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings)
	{
		return call(type, body, messageSettings, settings());
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings, Map<String, String> settings)
	{
		return new ConnectorCall("directory", "CIF-2026-0150001", "USER", type, null, settings, Set.of("ldap.password"), messageSettings, Map.of(),
				body, "application/json", Duration.ofSeconds(10), null, null, List.of());
	}

	@Test
	void readSearchCreateUpdateDelete() throws Exception
	{
		JsonNode user = MAPPER.readTree(connector.execute(call("GetEntry", "{\"userId\":\"jdoe\"}", Map.of("ldap.dn", "uid={userId},ou=Users"))).body());
		assertEquals("uid=jdoe,ou=Users,dc=acme,dc=com", user.path("dn").asText());
		assertEquals("john.doe@acme.com", user.path("mail").asText());

		JsonNode byFilter = MAPPER.readTree(connector.execute(call("GetEntry", "{\"mail\":\"john.doe@acme.com\"}",
				Map.of("ldap.filter", "(&(objectClass=inetOrgPerson)(mail={mail}))", "ldap.attributes", "uid,cn"))).body());
		assertEquals("jdoe", byFilter.path("uid").asText());
		assertTrue(byFilter.path("mail").isMissingNode());

		JsonNode list = MAPPER.readTree(connector.execute(call("GetEntryList", "{}", Map.of("ldap.base", "ou=Users", "ldap.filter",
				"(objectClass=inetOrgPerson)", "ldap.scope", "one"))).body());
		assertEquals(2, list.size());

		ConnectorResult created = connector.execute(call("CreateEntry", "{\"uid\":\"bwayne\",\"cn\":\"Bruce Wayne\",\"sn\":\"Wayne\",\"mail\":[\"bw@acme.com\",\"batman@acme.com\"]}",
				Map.of("ldap.dn", "uid={uid},ou=Users", "ldap.objectClasses", "top,person,organizationalPerson,inetOrgPerson")));
		assertTrue(created.success(), String.valueOf(created));
		assertEquals(2, server.getEntry("uid=bwayne,ou=Users,dc=acme,dc=com").getAttributeValues("mail").length);
		assertEquals("CIF-409", assertThrows(ConnectorException.class, () -> connector.execute(call("CreateEntry",
				"{\"uid\":\"bwayne\",\"cn\":\"B\",\"sn\":\"W\"}", Map.of("ldap.dn", "uid={uid},ou=Users", "ldap.objectClasses", "inetOrgPerson")))).getCode());

		// group membership and attribute changes
		String member = "{\"group\":\"operators\",\"add\":{\"member\":\"uid=bwayne,ou=Users,dc=acme,dc=com\"}}";
		assertTrue(connector.execute(call("UpdateEntry", member, Map.of("ldap.dn", "cn={group},ou=Groups"))).success());
		assertEquals(2, server.getEntry("cn=operators,ou=Groups,dc=acme,dc=com").getAttributeValues("member").length);
		assertTrue(connector.execute(call("UpdateEntry", "{\"uid\":\"bwayne\",\"replace\":{\"cn\":\"The Batman\"},\"remove\":{\"mail\":\"batman@acme.com\"}}",
				Map.of("ldap.dn", "uid={uid},ou=Users"))).success());
		Entry changed = server.getEntry("uid=bwayne,ou=Users,dc=acme,dc=com");
		assertEquals("The Batman", changed.getAttributeValue("cn"));
		assertEquals(1, changed.getAttributeValues("mail").length);

		assertTrue(connector.execute(call("DeleteEntry", "{\"uid\":\"bwayne\"}", Map.of("ldap.dn", "uid={uid},ou=Users"))).success());
		assertNull(server.getEntry("uid=bwayne,ou=Users,dc=acme,dc=com"));
		assertEquals("CIF-404", connector.execute(call("DeleteEntry", "{\"uid\":\"bwayne\"}", Map.of("ldap.dn", "uid={uid},ou=Users"))).failure().getCode());
		assertEquals("CIF-404", connector.execute(call("GetEntry", "{\"userId\":\"nobody\"}", Map.of("ldap.dn", "uid={userId},ou=Users"))).failure().getCode());
	}

	@Test
	void requestValuesNeverChangeAFilterOrADn() throws Exception
	{
		// a wildcard or a closing parenthesis is a value, not filter syntax
		JsonNode none = MAPPER.readTree(connector.execute(call("GetEntryList", "{\"uid\":\"*\"}", Map.of("ldap.filter", "(uid={uid})"))).body());
		assertEquals(0, none.size());
		JsonNode injected = MAPPER.readTree(connector.execute(call("GetEntryList", "{\"uid\":\"x)(objectClass=*\"}", Map.of("ldap.filter", "(uid={uid})"))).body());
		assertEquals(0, injected.size());
		assertEquals("(uid=a\\2a\\29\\28\\5c)", LdapConnector.filter("(uid={v})", MAPPER.readTree("{\"v\":\"a*)(\\\\\"}"), call("GetEntryList", "{}", Map.of())));

		// a comma in a value is part of the RDN value, not a new RDN
		assertEquals("uid=a\\,ou\\=Admins,ou=Users,dc=acme,dc=com",
				LdapConnector.dn(call("GetEntry", "{}", Map.of()), "uid={v},ou=Users", MAPPER.readTree("{\"v\":\"a,ou=Admins\"}")).toString());
		assertEquals("CIF-400", assertThrows(ConnectorException.class,
				() -> connector.execute(call("GetEntry", "{}", Map.of("ldap.dn", "uid={userId},ou=Users")))).getCode());
	}

	@Test
	void pollReturnsTheChangesSinceTheWatermark() throws Exception
	{
		Map<String, String> poll = new LinkedHashMap<>();
		poll.put("poll.interval", "30s");
		poll.put("poll.path", "ou=Users");
		poll.put("ldap.filter", "(objectClass=inetOrgPerson)");
		poll.put(PontisConnector.POLL_SINCE, Instant.now().minusSeconds(3600).toString());
		JsonNode changes = MAPPER.readTree(connector.execute(call("GetEntryList", null, poll)).body());
		assertEquals(2, changes.size());
		assertTrue(changes.get(0).path("lastUpdate").asText().endsWith("Z"), changes.toString());

		poll.put(PontisConnector.POLL_SINCE, Instant.now().plusSeconds(3600).toString());
		assertEquals(0, MAPPER.readTree(connector.execute(call("GetEntryList", null, poll)).body()).size());
	}

	@Test
	void authenticationAndConnectivityTest()
	{
		List<TestStep> steps = connector.test(call("Test", null, Map.of()));
		assertEquals(List.of("connect", "auth", "baseDn"), steps.stream().map(TestStep::name).toList());
		assertTrue(steps.stream().allMatch(step -> TestStep.OK.equals(step.status())), steps.toString());

		Map<String, String> wrong = settings();
		wrong.put("ldap.password", "wrong");
		List<TestStep> refused = connector.test(call("Test", null, Map.of(), wrong));
		assertEquals("auth", refused.get(refused.size() - 1).name());
		assertEquals("CIF-401", refused.get(refused.size() - 1).code());
		assertEquals("CIF-401", assertThrows(ConnectorException.class, () -> connector.execute(call("GetEntry", "{\"userId\":\"jdoe\"}",
				Map.of("ldap.dn", "uid={userId},ou=Users"), wrong))).getCode());

		Map<String, String> down = settings();
		down.put("ldap.url", "ldap://127.0.0.1:1");
		ConnectorException unreachable = assertThrows(ConnectorException.class, () -> connector.execute(call("GetEntry", "{\"userId\":\"jdoe\"}",
				Map.of("ldap.dn", "uid={userId},ou=Users"), down)));
		assertEquals("CIF-503", unreachable.getCode());
		assertTrue(unreachable.isRetryable());
	}
}

package com.acn.pontis.runtime.connector;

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

import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.PropertyDescriptor;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ConnectorRegistryTest
{
	private static PontisConnector connector(String name)
	{
		ConnectorDescriptor descriptor = new ConnectorDescriptor(name, name.toUpperCase(), "1.0.0",
				ConnectorDescriptor.Directions.BOTH, "pontis-" + name, null, List.of(
				PropertyDescriptor.builder().name("host").label("Host").mandatory().environmentSpecific().order(10).build(),
				PropertyDescriptor.builder().name("password").label("Password").type(PropertyDescriptor.Type.SECRET).order(20).build()));

		return () -> descriptor;
	}

	@Test
	void catalogFollowsTheConnectors()
	{
		ConnectorRegistry registry = new ConnectorRegistry();
		AtomicInteger changes = new AtomicInteger();
		registry.addListener(changes::incrementAndGet);

		PontisConnector sftp = connector("sftp");
		assertTrue(registry.add(sftp));
		assertTrue(registry.add(connector("mail")));
		assertFalse(registry.add(connector("sftp")));

		assertEquals(2, registry.catalog().size());
		assertEquals("mail", registry.catalog().get(0).name());
		assertEquals(2, changes.get());

		registry.remove(sftp);
		assertNull(registry.get("sftp"));
		assertEquals(1, registry.catalog().size());
		assertEquals(3, changes.get());
	}

	@Test
	void descriptorRules()
	{
		assertThrows(IllegalArgumentException.class, () -> new ConnectorDescriptor("SFTP-conn", "x", "1",
				ConnectorDescriptor.Directions.OUTBOUND, null, null, null));
		assertThrows(IllegalArgumentException.class, () -> PropertyDescriptor.builder().name("password").label("Password")
				.type(PropertyDescriptor.Type.SECRET).defaultValue("changeit").build());
		assertThrows(IllegalArgumentException.class, () -> PropertyDescriptor.builder().name("port").label("Port")
				.type(PropertyDescriptor.Type.INTEGER).validation("[0-9").build());
		assertThrows(IllegalArgumentException.class, () -> PropertyDescriptor.builder().name("mode").label("Mode")
				.type(PropertyDescriptor.Type.CHOICE).build());

		PropertyDescriptor host = PropertyDescriptor.builder().name("host").label("Host").build();
		assertThrows(IllegalArgumentException.class, () -> new ConnectorDescriptor("sftp", "SFTP", "1",
				ConnectorDescriptor.Directions.BOTH, null, null, List.of(host, host)));

		ConnectorDescriptor http = new ConnectorDescriptor("http", "HTTP", "1", ConnectorDescriptor.Directions.BOTH, "pontis", null, null);
		assertTrue(http.properties().isEmpty());
		assertEquals("both", http.directions().code());
		assertEquals("instance", host.level().code());
	}
}

package com.acn.pontis.connector.jdbc;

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

import com.acn.pontis.api.connector.PontisConnector;
import org.osgi.framework.BundleActivator;
import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceRegistration;

/**
 * Activator of the bundle <code>com.acn.pontis.connector.jdbc</code>: registers the <code>jdbc</code> connector
 * service (picked up by the connector registry of Pontis) and closes its pools when the bundle stops.
 */
public class Activator implements BundleActivator
{
	private JdbcConnector connector;
	private ServiceRegistration<PontisConnector> registration;

	@Override
	public void start(BundleContext context)
	{
		connector = new JdbcConnector(context.getBundle().getVersion().toString());
		registration = context.registerService(PontisConnector.class, connector, null);
	}

	@Override
	public void stop(BundleContext context)
	{
		if (registration != null) registration.unregister();
		if (connector != null) connector.close();
		registration = null;
		connector = null;
	}
}

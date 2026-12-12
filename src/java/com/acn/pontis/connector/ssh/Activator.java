package com.acn.pontis.connector.ssh;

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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

/**
 * Activator of the bundle <code>com.acn.pontis.connector.ssh</code>: registers the <code>ssh</code> connector service,
 * with the approved scripts of <code>etc/pontis/scripts</code>, and stops its SSH client when the bundle stops.
 */
public class Activator implements BundleActivator
{
	private static final Logger log = LoggerFactory.getLogger(Activator.class);

	private SshConnector connector;
	private ServiceRegistration<PontisConnector> registration;

	@Override
	public void start(BundleContext context)
	{
		Path scripts = Path.of(System.getProperty("karaf.etc", "etc"), "pontis", "scripts");
		connector = new SshConnector(context.getBundle().getVersion().toString(), scripts);
		registration = context.registerService(PontisConnector.class, connector, null);
		log.info("Approved scripts of the ssh connector: {}", scripts);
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

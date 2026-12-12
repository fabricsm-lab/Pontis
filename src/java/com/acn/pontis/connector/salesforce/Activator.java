package com.acn.pontis.connector.salesforce;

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
import org.osgi.framework.InvalidSyntaxException;
import org.osgi.framework.ServiceReference;
import org.osgi.framework.ServiceRegistration;
import org.osgi.util.tracker.ServiceTracker;

import java.io.File;

/**
 * Activator of the bundle <code>com.acn.pontis.connector.salesforce</code>: the <code>salesforce</code> connector runs on
 * the transport of the built-in http connector (D-122, D-123); it is registered while that service is present. The
 * replayIds of its stream subscriptions (D-128) are saved in the data area of the bundle.
 */
public class Activator implements BundleActivator
{
	private ServiceTracker<PontisConnector, ServiceRegistration<PontisConnector>> tracker;
	private volatile SalesforceConnector connector;

	@Override
	public void start(BundleContext context) throws InvalidSyntaxException
	{
		String version = context.getBundle().getVersion().toString();
		tracker = new ServiceTracker<>(context, context.createFilter("(&(objectClass=" + PontisConnector.class.getName() + ")("
				+ PontisConnector.SERVICE_PROPERTY + "=http))"), null)
		{
			@Override
			public ServiceRegistration<PontisConnector> addingService(ServiceReference<PontisConnector> reference)
			{
				PontisConnector http = context.getService(reference);
				if (http == null) return null;
				File replays = context.getDataFile("salesforce-replay.properties");
				connector = new SalesforceConnector(http, version, replays != null ? replays.toPath() : null);
				return context.registerService(PontisConnector.class, connector, null);
			}

			@Override
			public void removedService(ServiceReference<PontisConnector> reference, ServiceRegistration<PontisConnector> registration)
			{
				registration.unregister();
				if (connector != null) connector.close();
				connector = null;
				context.ungetService(reference);
			}
		};
		tracker.open();
	}

	@Override
	public void stop(BundleContext context)
	{
		if (tracker != null) tracker.close();
		tracker = null;
	}
}

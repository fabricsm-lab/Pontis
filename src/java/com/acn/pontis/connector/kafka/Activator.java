package com.acn.pontis.connector.kafka;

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
import com.acn.pontis.api.transport.ProfileTransport;
import org.osgi.framework.BundleActivator;
import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceRegistration;

import java.util.Hashtable;

/**
 * Activator of the bundle <code>com.acn.pontis.connector.kafka</code>: registers the <code>kafka</code> connector
 * (D-126) and the Kafka transport of the profile queues, a {@link ProfileTransport} with
 * <code>pontis.transport=kafka</code> (D-127); when the bundle stops, the transport readers stop and the Kafka clients
 * are closed.
 */
public class Activator implements BundleActivator
{
	private KafkaConnector connector;
	private KafkaTransport transport;
	private ServiceRegistration<PontisConnector> registration;
	private ServiceRegistration<ProfileTransport> transportRegistration;

	@Override
	public void start(BundleContext context)
	{
		connector = new KafkaConnector(context.getBundle().getVersion().toString());
		registration = context.registerService(PontisConnector.class, connector, null);
		transport = new KafkaTransport();
		Hashtable<String, Object> properties = new Hashtable<>();
		properties.put(ProfileTransport.SERVICE_PROPERTY, KafkaTransport.NAME);
		transportRegistration = context.registerService(ProfileTransport.class, transport, properties);
	}

	@Override
	public void stop(BundleContext context)
	{
		if (transportRegistration != null) transportRegistration.unregister();
		if (transport != null) transport.close();
		if (registration != null) registration.unregister();
		if (connector != null) connector.close();
		transportRegistration = null;
		transport = null;
		registration = null;
		connector = null;
	}
}

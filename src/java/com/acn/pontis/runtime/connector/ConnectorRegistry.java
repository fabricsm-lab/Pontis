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
import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceReference;
import org.osgi.util.tracker.ServiceTracker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Connectors present on the node: the {@link PontisConnector} services, registered by the Pontis bundle (built-in
 * connectors) and by the connector bundles (D-84). Listeners are told when the list changes, so the catalog is
 * published again to CIF (D-71). A second connector with a code already present is ignored and logged.
 */
public final class ConnectorRegistry
{
	private static final Logger log = LoggerFactory.getLogger(ConnectorRegistry.class);

	private final Map<String, PontisConnector> connectors = new TreeMap<>();
	private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
	private ServiceTracker<PontisConnector, PontisConnector> tracker;

	/**
	 * Start tracking the connector services.
	 *
	 * @param context context of the Pontis bundle
	 */
	public void open(BundleContext context)
	{
		tracker = new ServiceTracker<>(context, PontisConnector.class, null)
		{
			@Override
			public PontisConnector addingService(ServiceReference<PontisConnector> reference)
			{
				PontisConnector connector = super.addingService(reference);
				return connector != null && ConnectorRegistry.this.add(connector) ? connector : null;
			}

			@Override
			public void removedService(ServiceReference<PontisConnector> reference, PontisConnector connector)
			{
				ConnectorRegistry.this.remove(connector);
				super.removedService(reference, connector);
			}
		};

		tracker.open();
	}

	/**
	 * Stop tracking the connector services.
	 */
	public void close()
	{
		if (tracker != null) tracker.close();
		tracker = null;
	}

	/**
	 * Add a connector.
	 *
	 * @param connector connector
	 * @return <code>true</code> when added, <code>false</code> when its descriptor is not valid or its code is taken
	 */
	public boolean add(PontisConnector connector)
	{
		ConnectorDescriptor descriptor;

		try
		{
			descriptor = connector.descriptor();
		}
		catch (RuntimeException e)
		{
			log.error("Connector {} ignored: invalid descriptor ({})", connector.getClass().getName(), e.getMessage());
			return false;
		}

		synchronized (connectors)
		{
			// the built-in http connector is added directly and seen again as a service (D-122)
			if (connectors.get(descriptor.name()) == connector) return true;
			if (connectors.containsKey(descriptor.name()))
			{
				log.error("Connector {} ignored: the code {} is already registered", connector.getClass().getName(), descriptor.name());
				return false;
			}

			connectors.put(descriptor.name(), connector);
		}

		log.info("Connector {} {} available ({} settings)", descriptor.name(), descriptor.version(), descriptor.properties().size());
		changed();

		return true;
	}

	/**
	 * Remove a connector.
	 *
	 * @param connector connector
	 */
	public void remove(PontisConnector connector)
	{
		String name;

		synchronized (connectors)
		{
			name = connectors.entrySet().stream().filter(e -> e.getValue() == connector).map(Map.Entry::getKey)
					.findFirst().orElse(null);
			if (name != null) connectors.remove(name);
		}

		if (name != null)
		{
			log.info("Connector {} removed", name);
			changed();
		}
	}

	/**
	 * Get a connector.
	 *
	 * @param name connector code
	 * @return connector, <code>null</code> when it is not present on the node
	 */
	public PontisConnector get(String name)
	{
		synchronized (connectors)
		{
			return connectors.get(name);
		}
	}

	/**
	 * Get the descriptors of the connectors present on the node (the catalog).
	 *
	 * @return descriptors, sorted by code
	 */
	public List<ConnectorDescriptor> catalog()
	{
		List<ConnectorDescriptor> list = new ArrayList<>();

		synchronized (connectors)
		{
			for (PontisConnector connector : connectors.values())
			{
				list.add(connector.descriptor());
			}
		}

		return list;
	}

	/**
	 * Add a listener called after each change of the catalog.
	 *
	 * @param listener listener
	 */
	public void addListener(Runnable listener)
	{
		listeners.add(listener);
	}

	/**
	 * Remove a listener.
	 *
	 * @param listener listener
	 */
	public void removeListener(Runnable listener)
	{
		listeners.remove(listener);
	}

	private void changed()
	{
		for (Runnable listener : listeners)
		{
			try
			{
				listener.run();
			}
			catch (RuntimeException e)
			{
				log.error("Catalog listener failed: {}", e.getMessage());
			}
		}
	}
}

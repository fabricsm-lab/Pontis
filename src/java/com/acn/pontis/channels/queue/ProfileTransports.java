package com.acn.pontis.channels.queue;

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

import com.acn.pontis.api.transport.ProfileTransport;
import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceReference;
import org.osgi.util.tracker.ServiceTracker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Transports of the profile queues offered by other bundles ({@link ProfileTransport} services, D-127), by name.
 * Listeners are told when a transport comes or goes, so the profile routes follow.
 */
public final class ProfileTransports implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(ProfileTransports.class);

	private final Map<String, ProfileTransport> transports = new ConcurrentHashMap<>();
	private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
	private ServiceTracker<ProfileTransport, ProfileTransport> tracker;

	/**
	 * Track the transport services.
	 *
	 * @param context context of the Pontis bundle
	 */
	public void open(BundleContext context)
	{
		tracker = new ServiceTracker<>(context, ProfileTransport.class, null)
		{
			@Override
			public ProfileTransport addingService(ServiceReference<ProfileTransport> reference)
			{
				ProfileTransport transport = super.addingService(reference);
				if (transport != null) ProfileTransports.this.add(transport);
				return transport;
			}

			@Override
			public void removedService(ServiceReference<ProfileTransport> reference, ProfileTransport transport)
			{
				ProfileTransports.this.remove(transport);
				super.removedService(reference, transport);
			}
		};
		tracker.open();
	}

	/**
	 * Add a transport (tests, or the tracker).
	 *
	 * @param transport transport
	 */
	public void add(ProfileTransport transport)
	{
		transports.put(transport.name().toLowerCase(Locale.ROOT), transport);
		log.info("Profile transport {} available", transport.name());
		changed();
	}

	/**
	 * Remove a transport.
	 *
	 * @param transport transport
	 */
	public void remove(ProfileTransport transport)
	{
		if (transports.remove(transport.name().toLowerCase(Locale.ROOT), transport))
		{
			log.info("Profile transport {} no longer available", transport.name());
			changed();
		}
	}

	/**
	 * Get a transport.
	 *
	 * @param name name, case ignored
	 * @return transport, <code>null</code> when not deployed
	 */
	public ProfileTransport get(String name)
	{
		return name != null ? transports.get(name.toLowerCase(Locale.ROOT)) : null;
	}

	/**
	 * Add a listener called after each change.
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
				log.error("Listener of the profile transports failed: {}", e.getMessage());
			}
		}
	}

	@Override
	public void close()
	{
		if (tracker != null) tracker.close();
		transports.clear();
	}
}

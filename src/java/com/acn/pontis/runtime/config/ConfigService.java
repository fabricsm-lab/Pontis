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
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Local configuration cache of the node (D-70): the last snapshot loaded from CIF. A refresh loads the whole
 * configuration of the agent and replaces the snapshot at once (D-89); when the load fails, the node keeps the previous
 * snapshot and reports the error (heartbeat <code>lastError</code>, answer of <code>/pontis/refresh-config</code>).
 * Listeners (profile routes, connections) receive each new snapshot.
 */
public final class ConfigService
{
	private static final Logger log = LoggerFactory.getLogger(ConfigService.class);

	private final ConfigLoader loader;
	private final List<Consumer<AgentConfig>> listeners = new CopyOnWriteArrayList<>();
	private volatile AgentConfig current;
	private volatile Instant lastRefresh;
	private volatile String lastError;

	/**
	 * Create the cache.
	 *
	 * @param loader loader of the configuration
	 * @param agent  ECC agent of the backend
	 */
	public ConfigService(ConfigLoader loader, String agent)
	{
		this.loader = loader;
		this.current = AgentConfig.empty(agent);
	}

	/**
	 * Get the current snapshot.
	 *
	 * @return snapshot, empty before the first load
	 */
	public AgentConfig current()
	{
		return current;
	}

	/**
	 * Get the time of the last successful refresh.
	 *
	 * @return time, <code>null</code> before the first one
	 */
	public Instant lastRefresh()
	{
		return lastRefresh;
	}

	/**
	 * Get the error of the last refresh.
	 *
	 * @return error text, <code>null</code> when the last refresh succeeded
	 */
	public String lastError()
	{
		return lastError;
	}

	/**
	 * Load the configuration and replace the snapshot.
	 *
	 * @param version configuration version of CIF the load is made for, <code>null</code> when not known
	 * @return new snapshot
	 * @throws PlatformException when the load fails; the previous snapshot stays
	 */
	public synchronized AgentConfig refresh(String version)
	{
		AgentConfig config;
		try
		{
			config = loader.load(version);
		}
		catch (PlatformException e)
		{
			lastError = e.getCode().code() + " " + e.getMessage();
			log.error("Configuration refresh failed, previous configuration kept: {}", lastError);

			throw e;
		}

		current = config;
		lastRefresh = config.loadedAt();
		lastError = null;

		for (Consumer<AgentConfig> listener : listeners)
		{
			try
			{
				listener.accept(config);
			}
			catch (RuntimeException e)
			{
				log.error("Configuration listener failed: {}", Masking.mask(String.valueOf(e)));
			}
		}

		return config;
	}

	/**
	 * Add a listener of the new snapshots.
	 *
	 * @param listener listener
	 */
	public void addListener(Consumer<AgentConfig> listener)
	{
		listeners.add(listener);
	}
}

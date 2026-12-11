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

import com.acn.pontis.runtime.Masking;
import org.osgi.service.cm.ManagedService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Dictionary;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Holder of the current {@link PontisConfig}, registered as Config Admin <code>ManagedService</code> for the PID
 * <code>com.acn.pontis</code>. A changed file is validated first: a configuration with problems is refused (each
 * problem is logged) and the node keeps the previous one, so a typing error never stops a running node. Listeners
 * get every accepted configuration; no restart is needed.
 */
public final class PontisConfigService implements ManagedService
{
	private static final Logger log = LoggerFactory.getLogger(PontisConfigService.class);

	/**
	 * Receiver of the accepted configurations.
	 */
	public interface Listener
	{
		/**
		 * Called with each accepted configuration, in the Config Admin thread.
		 *
		 * @param config new configuration
		 */
		void configChanged(PontisConfig config);
	}

	private final List<Listener> listeners = new CopyOnWriteArrayList<>();
	private volatile PontisConfig current;

	@Override
	public void updated(Dictionary<String, ?> properties)
	{
		if (properties == null)
		{
			log.warn("No configuration {}: create etc/{}.cfg from etc/{}.cfg.example", PontisConfig.PID,
					PontisConfig.PID, PontisConfig.PID);
			return;
		}

		apply(new PontisConfig(properties));
	}

	/**
	 * Validate and apply a configuration.
	 *
	 * @param config configuration
	 * @return <code>true</code> when the configuration was accepted
	 */
	public boolean apply(PontisConfig config)
	{
		List<String> problems = config.validate();

        if (!problems.isEmpty())
		{
			for (String problem : problems)
			{
				log.error("Configuration {} refused: {}", PontisConfig.PID, problem);
			}

			if (current != null) log.warn("The node keeps its previous configuration");

            return false;
		}

		current = config;
		log.info("Configuration {} accepted: agent {}, instance {}", PontisConfig.PID, config.getAgent(),
				config.get(PontisConfig.SN_INSTANCE_URL));
		log.debug("{}", config);

		for (Listener listener : listeners)
		{
			try
			{
				listener.configChanged(config);
			}
			catch (RuntimeException e)
			{
				log.error("Listener {} failed on the new configuration: {}", listener.getClass().getName(),
						Masking.mask(e.getMessage()));
			}
		}

		return true;
	}

	/**
	 * Get the current configuration.
	 *
	 * @return configuration, <code>null</code> until a valid one is received
	 */
	public PontisConfig getConfig()
	{
		return current;
	}

	/**
	 * Add a listener; it gets the current configuration at once when there is one.
	 *
	 * @param listener listener
	 */
	public void addListener(Listener listener)
	{
		listeners.add(listener);

		PontisConfig config = current;
		if (config != null) listener.configChanged(config);
	}

	/**
	 * Remove a listener.
	 *
	 * @param listener listener
	 */
	public void removeListener(Listener listener)
	{
		listeners.remove(listener);
	}
}

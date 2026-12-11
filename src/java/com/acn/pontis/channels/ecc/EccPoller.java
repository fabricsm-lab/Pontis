package com.acn.pontis.channels.ecc;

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

import com.acn.pontis.runtime.PlatformException;
import org.apache.camel.CamelContext;
import org.apache.camel.builder.RouteBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.BooleanSupplier;

/**
 * Route <code>ecc-poll</code>: calls {@link EccService#poll()} every <code>ecc.poll.interval</code> after an empty
 * poll (a full batch is claimed again at once by the poll itself), once the configuration of the agent is loaded. A
 * failure of CIF is logged once, until a poll works again.
 */
public final class EccPoller implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(EccPoller.class);

	/** Route id. */
	public static final String ROUTE_ID = "ecc-poll";

	private final CamelContext camel;
	private final EccService ecc;
	private final BooleanSupplier ready;
	private String lastFailure;

	/**
	 * Create the poller.
	 *
	 * @param camel Camel context of Pontis
	 * @param ecc   channel
	 * @param ready <code>true</code> once the configuration of the agent is loaded
	 */
	public EccPoller(CamelContext camel, EccService ecc, BooleanSupplier ready)
	{
		this.camel = camel;
		this.ecc = ecc;
		this.ready = ready;
	}

	/**
	 * Add and start the route.
	 *
	 * @param intervalMillis <code>ecc.poll.interval</code>
	 * @throws PlatformException CIF-500 when the route cannot be added
	 */
	public void start(long intervalMillis)
	{
		try
		{
			camel.addRoutes(new RouteBuilder()
			{
				@Override
				public void configure()
				{
					from("timer:" + ROUTE_ID + "?delay=" + intervalMillis + "&period=" + intervalMillis).routeId(ROUTE_ID).process(exchange -> poll());
				}
			});
		}
		catch (Exception e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "ecc", "route " + ROUTE_ID + " not started: " + e.getMessage(), e);
		}
		log.info("ECC poll started, every {} ms when idle", intervalMillis);
	}

	/**
	 * One poll, never throws.
	 */
	public void poll()
	{
		if (!ready.getAsBoolean()) return;
		try
		{
			int claimed = ecc.poll();
			if (lastFailure != null) log.info("ECC poll works again");
			lastFailure = null;
			if (claimed > 0) log.debug("ECC poll: {} records claimed", claimed);
		}
		catch (RuntimeException e)
		{
			String failure = e.getMessage();
			if (lastFailure == null) log.error("ECC poll failed: {} (logged once until it works again)", failure);
			lastFailure = failure;
		}
	}

	/**
	 * Tell why the last poll failed.
	 *
	 * @return failure, <code>null</code> when the last poll worked
	 */
	public String lastFailure()
	{
		return lastFailure;
	}

	/**
	 * Remove the route.
	 */
	@Override
	public void close()
	{
		try
		{
			camel.getRouteController().stopRoute(ROUTE_ID);
			camel.removeRoute(ROUTE_ID);
		}
		catch (Exception e)
		{
			log.warn("Route {} not removed: {}", ROUTE_ID, e.getMessage());
		}
	}
}

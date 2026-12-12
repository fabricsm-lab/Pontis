package com.acn.pontis.api.transport;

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

import java.util.Map;

/**
 * Transport of the profile queues other than the broker of the node (D-56, D-127), registered as an OSGi service
 * with the property {@value #SERVICE_PROPERTY} = its name (e.g. <code>kafka</code>, feature <code>pontis-kafka</code>).
 * <p>
 * A profile with this transport has its new requests on the queue of the transport, read one at a time in their
 * order; the retries (scheduled) and the dead-letter queue of the profile stay on the broker of the node. Values cross
 * the boundary as String and Map only; a failure is a {@link RuntimeException}, reported by Pontis as CIF-503. Secret
 * values in the settings are never logged by an implementation.
 */
public interface ProfileTransport
{
	/** Service property with the name of the transport. */
	String SERVICE_PROPERTY = "pontis.transport";

	/**
	 * Handler of the requests read from the queue of a profile.
	 */
	interface RequestHandler
	{
		/**
		 * Handle one request.
		 *
		 * @param correlationId correlationId of the request
		 * @param payload       request envelope
		 * @return <code>true</code> when handled (the transport moves past it); <code>false</code> to read it again later
		 */
		boolean handle(String correlationId, String payload);
	}

	/**
	 * Get the name of the transport.
	 *
	 * @return name, the value of <code>transport</code> of a profile
	 */
	String name();

	/**
	 * Put a request on the queue of a profile, durably (returns once the transport has acknowledged it).
	 *
	 * @param settings      settings of the transport (node configuration, secrets resolved)
	 * @param interfaceId   profile
	 * @param correlationId correlationId of the request
	 * @param payload       request envelope
	 */
	void send(Map<String, String> settings, String interfaceId, String correlationId, String payload);

	/**
	 * Start reading the queue of a profile (nothing when already reading it with the same settings and rate).
	 *
	 * @param settings    settings of the transport
	 * @param interfaceId profile
	 * @param rateLimit   most requests per second, 0 for no limit
	 * @param handler     handler of each request, called by one thread at a time, in the order of the queue
	 */
	void consume(Map<String, String> settings, String interfaceId, int rateLimit, RequestHandler handler);

	/**
	 * Stop reading the queue of a profile, after the request in progress; its other requests wait on the queue.
	 *
	 * @param interfaceId profile
	 */
	void stop(String interfaceId);

	/**
	 * Get the state of the reading of a profile, for the console.
	 *
	 * @param interfaceId profile
	 * @return state, <code>null</code> when not reading it
	 */
	String state(String interfaceId);
}

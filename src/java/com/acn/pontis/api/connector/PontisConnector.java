package com.acn.pontis.api.connector;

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

import java.util.List;

/**
 * A connector of Pontis (D-66, D-84). The built-in connectors (<code>http</code>, <code>tmf</code>) are registered
 * by the Pontis bundle; every other connector is its own bundle <code>com.acn.pontis.connector.&lt;name&gt;</code>,
 * in the feature <code>pontis-&lt;name&gt;</code>, which registers one service of this type in its activator.
 * The catalog published to CIF is the list of these services present on the node: installing or removing a
 * connector feature changes the catalog, CIF instantiates only the connectors it contains (D-71).
 * <p>
 * Outbound calls go through {@link #execute(ConnectorCall)} (D-97); the connectivity test and the inbound source are
 * added later. A connector that only describes itself keeps the default {@link #execute(ConnectorCall)}.
 */
public interface PontisConnector
{
	/**
	 * Get the description of the connector and of its settings, published in the catalog.
	 *
	 * @return descriptor
	 */
	ConnectorDescriptor descriptor();

	/**
	 * Run one outbound call. Called by the route of the profile, one call at a time per profile; the implementation must
	 * be thread safe across profiles, must not log the body, the headers values or the secrets, and must not repeat the
	 * call itself (the profile route redelivers).
	 *
	 * @param call call
	 * @return answer of the external system
	 * @throws ConnectorException transient failure (retryable) or a call that cannot be made
	 */
	default ConnectorResult execute(ConnectorCall call)
	{
		throw new ConnectorException("CIF-503", "connector", "connector " + descriptor().name() + " does not run outbound calls", false);
	}

	/**
	 * Test the connection of a connector instance (D-33, management API 2.5): the connection steps with the real
	 * settings, secrets, proxy and certificates, without a business message. The call has no message; its URI is the
	 * optional health path. A connector without a test keeps this default, one skipped step.
	 *
	 * @param call call with the settings of the instance
	 * @return steps, in order; after a failed step the next ones are not run
	 */
	default List<TestStep> test(ConnectorCall call)
	{
		return List.of(TestStep.skipped("connector", "connector " + descriptor().name() + " has no connectivity test"));
	}
}

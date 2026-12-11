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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.channels.ecc.EccService;
import com.acn.pontis.runtime.PlatformException;
import org.apache.camel.ProducerTemplate;

/**
 * Profile queue on the broker of the node: <code>ecc-dispatch</code> puts each admitted request on
 * <code>cif.&lt;PROFILE&gt;</code> (persistent). The Kafka transport (feature <code>pontis-kafka</code>) comes later.
 */
public final class JmsProfileGateway implements EccService.ProfileGateway
{
	private final ProducerTemplate producer;
	private final String defaultTransport;

	/**
	 * Create the gateway.
	 *
	 * @param producer         producer template of the Camel context of Pontis
	 * @param defaultTransport <code>transport.default</code>
	 */
	public JmsProfileGateway(ProducerTemplate producer, String defaultTransport)
	{
		this.producer = producer;
		this.defaultTransport = defaultTransport;
	}

	@Override
	public void send(AgentConfig.Profile profile, Envelope request, String payload)
	{
		if (!ProfileRoutes.onBroker(profile, defaultTransport))
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "transport", "transport " + profile.transport() + " not available on this node");
		}
		producer.sendBodyAndHeader(BrokerConnection.queue(ProfileRoutes.queue(profile.interfaceId())), payload,
				ProfileRoutes.HEADER_CORRELATION, request.header().correlationId());
	}
}

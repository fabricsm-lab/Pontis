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
import com.acn.pontis.api.transport.ProfileTransport;
import com.acn.pontis.channels.ecc.EccService;
import com.acn.pontis.runtime.PlatformException;
import org.apache.camel.ProducerTemplate;

import java.util.Map;
import java.util.function.Supplier;

/**
 * Profile queue of a request: <code>ecc-dispatch</code> puts each admitted request on <code>cif.&lt;PROFILE&gt;</code>
 * (persistent), on the broker of the node, or on the transport of the profile (<code>kafka</code>, feature
 * <code>pontis-kafka</code>, D-127) when it has another one.
 */
public final class JmsProfileGateway implements EccService.ProfileGateway
{
	private final ProducerTemplate producer;
	private final String defaultTransport;
	private final ProfileTransports transports;
	private final Supplier<Map<String, String>> transportSettings;

	/**
	 * Create the gateway.
	 *
	 * @param producer          producer template of the Camel context of Pontis
	 * @param defaultTransport  <code>transport.default</code>
	 * @param transports        transports other than the broker of the node
	 * @param transportSettings settings of those transports
	 */
	public JmsProfileGateway(ProducerTemplate producer, String defaultTransport, ProfileTransports transports, Supplier<Map<String, String>> transportSettings)
	{
		this.producer = producer;
		this.defaultTransport = defaultTransport;
		this.transports = transports;
		this.transportSettings = transportSettings;
	}

	@Override
	public void send(AgentConfig.Profile profile, Envelope request, String payload)
	{
		String transport = ProfileRoutes.transport(profile, defaultTransport);
		if (!"activemq".equals(transport))
		{
			ProfileTransport other = transports != null ? transports.get(transport) : null;
			if (other == null)
			{
				throw new PlatformException(PlatformException.Code.CIF_503, "transport", "transport " + transport + " not available on this node");
			}
			try
			{
				other.send(transportSettings.get(), profile.interfaceId(), request.header().correlationId(), payload);
			}
			catch (RuntimeException e)
			{
				throw new PlatformException(PlatformException.Code.CIF_503, "transport", "request not put on " + transport + " ("
						+ e.getClass().getSimpleName() + ")");
			}
			return;
		}
		producer.sendBodyAndHeader(BrokerConnection.queue(ProfileRoutes.queue(profile.interfaceId())), payload,
				ProfileRoutes.HEADER_CORRELATION, request.header().correlationId());
	}
}

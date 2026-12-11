package com.acn.pontis.channels.outbound;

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

import com.acn.pontis.api.connector.ConnectorCall;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.model.AgentConfig;

import java.util.Map;

/**
 * Simulator of the external system (D-105, LLD 2.3.8): a profile with <code>configuration_profile = simulator</code>
 * runs its outbound messages as usual (request defaults, OUT, headers, URI, files) but the connector call is replaced
 * by the sample answer of the message (<code>simulator_response</code>, <code>simulator_status</code>,
 * <code>simulator_delay</code>); IN or FAULT then run on the sample, so the transformations are tested without the
 * external system. Statuses are mapped like the http connector: 2xx success; 401 / 403 FAULT CIF-401 / CIF-403;
 * 408, 429, 502, 503, 504 retried; other statuses FAULT CIF-502 (retried from 500). A delay longer than the timeout
 * of the call ends as a retried CIF-504.
 */
public final class Simulator
{
	private Simulator()
	{
		// static only
	}

	/**
	 * Tell whether a profile runs in simulator mode.
	 *
	 * @param profile profile
	 * @return <code>true</code> for <code>configuration_profile = simulator</code>
	 */
	public static boolean active(AgentConfig.Profile profile)
	{
		return "simulator".equalsIgnoreCase(profile.configurationProfile());
	}

	/**
	 * Answer a call with the sample of its message.
	 *
	 * @param message message
	 * @param call    call prepared for the connector
	 * @return sample answer
	 * @throws ConnectorException for a message without sample (CIF-400, not retried), a transient status or a delay
	 *                            beyond the timeout
	 */
	public static ConnectorResult answer(AgentConfig.Message message, ConnectorCall call)
	{
		AgentConfig.Simulator sample = message.simulator();
		if (sample == null)
		{
			throw new ConnectorException("CIF-400", "simulator", "message " + message.messageId() + " has no simulator response", false);
		}

		long timeout = call.timeout() != null ? call.timeout().toMillis() : Long.MAX_VALUE;
		try
		{
			Thread.sleep(Math.min(sample.delay(), timeout));
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			throw new ConnectorException("CIF-503", "simulator", "simulator interrupted", true);
		}
		if (sample.delay() > timeout) throw new ConnectorException("CIF-504", "timeout", "simulator: no answer within " + timeout + " ms", true);

		int status = sample.status();
		String body = sample.response() != null ? sample.response() : "";
		String contentType = body.trim().startsWith("<") ? "application/xml" : "application/json";
		Map<String, String> headers = Map.of("Content-Type", contentType);
		if (status >= 200 && status < 300) return ConnectorResult.ok(status, headers, body, contentType);
		if (status == 401 || status == 403)
		{
			return ConnectorResult.fault(status, headers, body, contentType, new ConnectorException("CIF-" + status, "http", "HTTP " + status + " from the simulator", false));
		}
		if (status == 408 || status == 429 || status == 502 || status == 503 || status == 504)
		{
			String code = status == 408 || status == 504 ? "CIF-504" : status == 502 ? "CIF-502" : "CIF-503";
			throw new ConnectorException(code, "http", "HTTP " + status + " from the simulator", true);
		}
		return ConnectorResult.fault(status, headers, body, contentType,
				new ConnectorException("CIF-502", "http", "HTTP " + status + " from the simulator", status >= 500));
	}
}

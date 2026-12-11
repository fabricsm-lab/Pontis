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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.runtime.PlatformException;

import java.time.Duration;

/**
 * Execution of one outbound message of a profile: transformation OUT, connector call, transformation IN or FAULT
 * (steps 12 and 13 of M3). Called by the route <code>cif-&lt;PROFILE&gt;</code> for each attempt.
 * <p>
 * A functional failure (refused by the external system, mapping error) is returned as a FAILED response, or thrown as
 * a {@link PlatformException} that is not retryable: the message is closed at once. A technical failure
 * (retryable {@link PlatformException}, any other exception) is retried as the profile says, then the
 * message goes to the dead-letter queue with a FAILED response.
 */
public interface MessageExecutor
{
	/**
	 * Execute a message.
	 *
	 * @param profile profile
	 * @param request request envelope
	 * @return SUCCESS or FAILED response
	 * @throws RuntimeException technical failure, retried
	 */
	Envelope execute(AgentConfig.Profile profile, Envelope request);

	/**
	 * Execute a message with a limit for the external call (synchronous channel, D-101).
	 *
	 * @param profile profile
	 * @param request request envelope
	 * @param timeout limit of the external call, <code>null</code> for the <code>send_timeout</code> of the profile
	 * @return SUCCESS or FAILED response
	 * @throws RuntimeException technical failure
	 */
	default Envelope execute(AgentConfig.Profile profile, Envelope request, Duration timeout)
	{
		return execute(profile, request);
	}
}

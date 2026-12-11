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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Answer of the external system to a connector call (D-97). A transient failure (connection, timeout, HTTP 408, 429,
 * 502 to 504) is thrown as a {@link ConnectorException}; an answer of the system that reports an error is returned with
 * <code>success = false</code> and the default failure, so that Pontis runs the FAULT transformations of the message
 * on its body.
 *
 * @param success     the external system accepted the call
 * @param status      protocol status (HTTP status), 0 when the protocol has none
 * @param headers     headers of the answer
 * @param body        raw body, <code>null</code> when none
 * @param contentType content type of the body, <code>null</code> when unknown
 * @param failure     default failure of an unsuccessful answer (used without FAULT transformation), <code>null</code>
 *                    on success
 */
public record ConnectorResult(boolean success, int status, Map<String, String> headers, String body, String contentType,
							  ConnectorException failure)
{
	/**
	 * Copies the headers, read-only; a failure is required for an unsuccessful answer.
	 */
	public ConnectorResult
	{
		headers = headers != null ? Collections.unmodifiableMap(new LinkedHashMap<>(headers)) : Map.of();
		if (!success && failure == null) throw new IllegalArgumentException("An unsuccessful answer needs its failure");
	}

	/**
	 * Create a successful answer.
	 *
	 * @param status      status
	 * @param headers     headers
	 * @param body        body
	 * @param contentType content type
	 * @return result
	 */
	public static ConnectorResult ok(int status, Map<String, String> headers, String body, String contentType)
	{
		return new ConnectorResult(true, status, headers, body, contentType, null);
	}

	/**
	 * Create an unsuccessful answer.
	 *
	 * @param status      status
	 * @param headers     headers
	 * @param body        body
	 * @param contentType content type
	 * @param failure     default failure
	 * @return result
	 */
	public static ConnectorResult fault(int status, Map<String, String> headers, String body, String contentType, ConnectorException failure)
	{
		return new ConnectorResult(false, status, headers, body, contentType, failure);
	}

	/**
	 * Text of the answer without its body.
	 *
	 * @return text
	 */
	@Override
	public String toString()
	{
		return "ConnectorResult[" + (success ? "ok" : "fault") + ", " + status + ", body " + (body != null ? body.length() + " chars" : "none") + "]";
	}
}

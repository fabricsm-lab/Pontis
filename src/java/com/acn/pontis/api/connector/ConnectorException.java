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

import java.time.Duration;
import java.util.regex.Pattern;

/**
 * Failure of a connector call (D-97): a CIF error code, whether the call may be repeated by the redelivery of the
 * profile route, and the delay asked by the external system (HTTP 429 <code>Retry-After</code>). The message must not
 * contain a secret or the payload.
 */
public class ConnectorException extends RuntimeException
{
	private static final long serialVersionUID = 1L;
	private static final Pattern CODE = Pattern.compile("CIF-\\d{3}");

	private final String code;
	private final String reason;
	private final boolean retryable;
	private final Duration retryAfter;

	/**
	 * Create a failure.
	 *
	 * @param code       CIF code, e.g. <code>CIF-502</code>
	 * @param reason     reason, e.g. <code>connection</code>, <code>http</code>
	 * @param message    message, without secret or payload
	 * @param retryable  the call may be repeated
	 * @param retryAfter delay asked by the external system, <code>null</code> when none
	 * @param cause      cause, <code>null</code> when none
	 */
	public ConnectorException(String code, String reason, String message, boolean retryable, Duration retryAfter, Throwable cause)
	{
		super(message, cause);
		if (code == null || !CODE.matcher(code).matches()) throw new IllegalArgumentException("Not a CIF code: " + code);
		this.code = code;
		this.reason = reason;
		this.retryable = retryable;
		this.retryAfter = retryAfter;
	}

	/**
	 * Create a failure without delay or cause.
	 *
	 * @param code      CIF code
	 * @param reason    reason
	 * @param message   message, without secret or payload
	 * @param retryable the call may be repeated
	 */
	public ConnectorException(String code, String reason, String message, boolean retryable)
	{
		this(code, reason, message, retryable, null, null);
	}

	/**
	 * Get the CIF code.
	 *
	 * @return code
	 */
	public String getCode()
	{
		return code;
	}

	/**
	 * Get the reason.
	 *
	 * @return reason, <code>null</code> when none
	 */
	public String getReason()
	{
		return reason;
	}

	/**
	 * Tell whether the call may be repeated.
	 *
	 * @return <code>true</code> when retryable
	 */
	public boolean isRetryable()
	{
		return retryable;
	}

	/**
	 * Get the delay asked by the external system.
	 *
	 * @return delay, <code>null</code> when none
	 */
	public Duration getRetryAfter()
	{
		return retryAfter;
	}
}

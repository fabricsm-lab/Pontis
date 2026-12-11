package com.acn.pontis.api.model;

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

import java.util.Objects;

/**
 * Error of a FAILED response envelope and body of an HTTP error: <code>{"code","reason","message","retryable"}</code>.
 * Never carries a secret value or a stack trace.
 *
 * @param code      CIF code, e.g. <code>CIF-504</code>
 * @param reason    short reason, <code>null</code> if none
 * @param message   message for the operator
 * @param retryable <code>true</code> when a retry can succeed
 */
public record PlatformError(String code, String reason, String message, boolean retryable)
{
	/**
	 * Validates the error.
	 *
	 * @param code      CIF code
	 * @param reason    reason
	 * @param message   message
	 * @param retryable retryable flag
	 */
	public PlatformError
	{
		Objects.requireNonNull(code, "code");
		Objects.requireNonNull(message, "message");
	}
}

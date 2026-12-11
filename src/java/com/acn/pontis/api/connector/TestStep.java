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

/**
 * Step of a connectivity test of a connector instance (D-33): <code>dns</code>, <code>tcp</code>, <code>tls</code>,
 * <code>token</code>, <code>health</code> ... The message never holds a secret value.
 *
 * @param name       step name
 * @param status     <code>ok</code>, <code>failed</code> or <code>skipped</code>
 * @param durationMs duration
 * @param code       CIF error code of a failed step, <code>null</code> otherwise
 * @param message    detail, <code>null</code> when none
 */
public record TestStep(String name, String status, long durationMs, String code, String message)
{
	/** Status of a successful step. */
	public static final String OK = "ok";

	/** Status of a failed step: the next steps are skipped. */
	public static final String FAILED = "failed";

	/** Status of a step not run. */
	public static final String SKIPPED = "skipped";

	/**
	 * Successful step.
	 *
	 * @param name    step
	 * @param start   start, from {@link System#nanoTime()}
	 * @param message detail, may be <code>null</code>
	 * @return step
	 */
	public static TestStep ok(String name, long start, String message)
	{
		return new TestStep(name, OK, (System.nanoTime() - start) / 1000000, null, message);
	}

	/**
	 * Failed step.
	 *
	 * @param name  step
	 * @param start start, from {@link System#nanoTime()}
	 * @param error failure
	 * @return step
	 */
	public static TestStep failed(String name, long start, ConnectorException error)
	{
		return new TestStep(name, FAILED, (System.nanoTime() - start) / 1000000, error.getCode(), error.getMessage());
	}

	/**
	 * Step not run.
	 *
	 * @param name    step
	 * @param message reason
	 * @return step
	 */
	public static TestStep skipped(String name, String message)
	{
		return new TestStep(name, SKIPPED, 0, null, message);
	}
}

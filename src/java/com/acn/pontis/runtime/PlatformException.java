package com.acn.pontis.runtime;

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

import com.acn.pontis.api.model.PlatformError;

import java.time.Duration;

/**
 * Error of Pontis with its CIF code (LLD 2.5, <code>04-envelope-and-errors</code>). It becomes the <code>error</code>
 * of a FAILED response envelope, the body of an HTTP error and a record of <code>acn_cif_error_log</code>. The message
 * is masked when it is created, so a secret given by mistake never leaves the node.
 */
public class PlatformException extends RuntimeException
{
	private static final long serialVersionUID = 1L;

	/** Reason of a CIF-400 for a contract version that the node does not support (HTTP 426). */
	public static final String REASON_CONTRACT = "contract";

	/**
	 * CIF error codes, with their HTTP status on the synchronous endpoint (D-50) and whether a retry can help.
	 */
	public enum Code
	{
		/** Envelope or attribute validation error. */
		CIF_400("CIF-400", 400, false),

		/** Authentication error. */
		CIF_401("CIF-401", 401, false),

		/** Authorization error. */
		CIF_403("CIF-403", 403, false),

		/** Profile or message unknown or inactive on the node; inbound: target record not found. */
		CIF_404("CIF-404", 404, false),

		/** Duplicate correlationId already processed: the previous result is returned. */
		CIF_409("CIF-409", 409, false),

		/** File too large or of a type not allowed for the profile (D-67). */
		CIF_413("CIF-413", 413, false),

		/** Secret missing: a <code>karaf:</code> reference does not resolve on the node; retried after acn:secret-set. */
		CIF_424("CIF-424", 503, true),

		/** Technical error in Pontis. */
		CIF_500("CIF-500", 500, true),

		/** External system error. */
		CIF_502("CIF-502", 502, true),

		/** Profile paused or external system unavailable. */
		CIF_503("CIF-503", 503, true),

		/** External system timeout. */
		CIF_504("CIF-504", 504, true),

		/** Chain depth above the limit: loop detected, message not sent (D-68). */
		CIF_508("CIF-508", 508, false);

		private final String code;
		private final int httpStatus;
		private final boolean retryable;

		Code(String code, int httpStatus, boolean retryable)
		{
			this.code = code;
			this.httpStatus = httpStatus;
			this.retryable = retryable;
		}

		/**
		 * Get the code written in CIF, e.g. <code>CIF-400</code>.
		 *
		 * @return code
		 */
		public String code()
		{
			return code;
		}

		/**
		 * Get the HTTP status on the synchronous endpoint.
		 *
		 * @return HTTP status
		 */
		public int httpStatus()
		{
			return httpStatus;
		}

		/**
		 * Tell whether a retry can succeed.
		 *
		 * @return <code>true</code> when retryable
		 */
		public boolean retryable()
		{
			return retryable;
		}

		/**
		 * Find a code by its text.
		 *
		 * @param code code, e.g. <code>CIF-504</code>
		 * @return code, <code>null</code> when unknown
		 */
		public static Code of(String code)
		{
			for (Code value : values())
			{
				if (value.code.equals(code)) return value;
			}

			return null;
		}
	}

	private final Code code;
	private final String reason;
	private final boolean retryable;
	private final Duration retryAfter;

	/**
	 * Create an error.
	 *
	 * @param code    CIF code
	 * @param reason  short reason, e.g. <code>contract</code>, <code>instance</code>, <code>header.profile</code>;
	 *                <code>null</code> if none
	 * @param message message for the operator (masked)
	 */
	public PlatformException(Code code, String reason, String message)
	{
		this(code, reason, message, null);
	}

	/**
	 * Create an error with its cause. The cause stays on the node (log); it is never sent to CIF.
	 *
	 * @param code    CIF code
	 * @param reason  short reason, <code>null</code> if none
	 * @param message message for the operator (masked)
	 * @param cause   cause
	 */
	public PlatformException(Code code, String reason, String message, Throwable cause)
	{
		this(code, reason, message, code.retryable(), null, cause);
	}

	/**
	 * Create an exception whose retry differs from the default of its code (D-97: an HTTP 500 is CIF-502 retryable,
	 * another 4xx CIF-502 not retryable), with the delay asked by the external system.
	 *
	 * @param code       code
	 * @param reason     reason, can be <code>null</code>
	 * @param message    message, masked
	 * @param retryable  the message may be redelivered
	 * @param retryAfter delay asked by the external system (HTTP 429 <code>Retry-After</code>), <code>null</code> when none
	 * @param cause      cause, can be <code>null</code>
	 */
	public PlatformException(Code code, String reason, String message, boolean retryable, Duration retryAfter, Throwable cause)
	{
		super(Masking.mask(message), cause);
		this.code = code;
		this.reason = reason;
		this.retryable = retryable;
		this.retryAfter = retryAfter;
	}

	/**
	 * Get the CIF code.
	 *
	 * @return code
	 */
	public Code getCode()
	{
		return code;
	}

	/**
	 * Tell whether the message may be redelivered (default: the retry of the code).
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
	 * Get the HTTP status of the error: the status of the code, 426 for an unsupported contract version.
	 *
	 * @return HTTP status
	 */
	public int getHttpStatus()
	{
		return code == Code.CIF_400 && REASON_CONTRACT.equals(reason) ? 426 : code.httpStatus();
	}

	/**
	 * Get the error as it is sent to CIF (envelope, HTTP body, error log).
	 *
	 * @return error
	 */
	public PlatformError toError()
	{
		return new PlatformError(code.code(), reason, getMessage(), retryable);
	}

	@Override
	public String toString()
	{
		return code.code() + (reason != null ? " (" + reason + ")" : "") + ": " + getMessage();
	}
}

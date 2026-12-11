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

import java.util.Locale;

/**
 * Header of the canonical envelope, built by CIF from the profile and the message (or by Pontis for an inbound
 * message). The rules of <code>envelope.schema.json</code> are checked by {@link EnvelopeCodec}.
 *
 * @param contractVersion version of the CIF / Pontis contract, e.g. <code>1.0</code> (D-74)
 * @param correlationId   unique id of the exchange, <code>CIF-yyyy-nnnnnnn</code> (CIF) or <code>PNT-yyyy-xxxxxxxxxxxx</code> (inbound, Pontis, D-103); idempotency key
 * @param profile         interface id of the profile
 * @param message         message id
 * @param messageType     message type
 * @param execution       asynchronous or synchronous
 * @param profileVersion  configuration version used to build the message
 * @param source          target record, <code>null</code> if none
 * @param requestedBy     user that started the message, <code>null</code> if none
 * @param timestamp       time of the message, ISO 8601 UTC, as written by the sender
 * @param chainDepth      depth in a chain of messages (D-68), 0 for a message started by a user or a record change
 */
public record Header(String contractVersion, String correlationId, String profile, String message,
					 MessageType messageType, Execution execution, int profileVersion, Source source, String requestedBy,
					 String timestamp, int chainDepth)
{
	/**
	 * Message types.
	 */
	public enum MessageType
	{
		/** Create a record. */
		CreateEntry,

		/** Update a record. */
		UpdateEntry,

		/** Read one record. */
		GetEntry,

		/** Read a list of records. */
		GetEntryList,

		/** Delete a record (TMF, where allowed). */
		DeleteEntry
	}

	/**
	 * Execution modes.
	 */
	public enum Execution
	{
		/** Through the ECC Queue and the profile queue. */
		ASYNC,

		/** Through the synchronous HTTPS endpoint, answer in the same call. */
		SYNC;

		/**
		 * Get the value written in the envelope.
		 *
		 * @return <code>async</code> or <code>sync</code>
		 */
		public String code()
		{
			return name().toLowerCase(Locale.ROOT);
		}

		/**
		 * Find a mode by its envelope value.
		 *
		 * @param code <code>async</code> or <code>sync</code>
		 * @return mode, <code>null</code> when unknown
		 */
		public static Execution of(String code)
		{
			for (Execution value : values())
			{
				if (value.code().equals(code)) return value;
			}

			return null;
		}
	}

	/**
	 * Target record of the message.
	 *
	 * @param table  table name
	 * @param sysId  sys_id, <code>null</code> if not known yet
	 * @param number display number, <code>null</code> if none
	 */
	public record Source(String table, String sysId, String number)
	{
	}

	/**
	 * Get a copy of the header with another chain depth.
	 *
	 * @param depth chain depth
	 * @return header
	 */
	public Header withChainDepth(int depth)
	{
		return new Header(contractVersion, correlationId, profile, message, messageType, execution, profileVersion, source,
				requestedBy, timestamp, depth);
	}

	/**
	 * Get a copy of the header with another timestamp (response written by Pontis).
	 *
	 * @param time timestamp, ISO 8601 UTC
	 * @return header
	 */
	public Header withTimestamp(String time)
	{
		return new Header(contractVersion, correlationId, profile, message, messageType, execution, profileVersion, source,
				requestedBy, time, chainDepth);
	}
}

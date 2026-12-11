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

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Canonical envelope exchanged between CIF and Pontis, whatever the channel and the external format
 * (<code>envelope.schema.json</code>, contract {@value #CONTRACT_VERSION}). A request (outbound or inbound) has
 * attributes and no status; a response has a status, its attributes and, when FAILED, an error.
 * <p>
 * Attributes are a flat map name → value (repeating data with indexed names, <code>disks[0].sizeGb</code>); a value is
 * a <code>String</code>, a <code>Long</code> / <code>BigInteger</code>, a <code>BigDecimal</code>, a <code>Boolean</code>
 * or <code>null</code>, in the order received. Files are references only (D-67).
 *
 * @param header      header
 * @param attributes  canonical attributes, never <code>null</code>
 * @param status      status of a response, <code>null</code> for a request
 * @param error       error of a FAILED or PARTIAL response, <code>null</code> if none
 * @param attachments file references, never <code>null</code>
 */
public record Envelope(Header header, Map<String, Object> attributes, Status status, PlatformError error, List<Attachment> attachments)
{
	/** Version of the contract written by this node. */
	public static final String CONTRACT_VERSION = "1.0";

	/** Versions of the contract this node reads (D-74). */
	public static final List<String> CONTRACT_VERSIONS = List.of(CONTRACT_VERSION);

	/**
	 * Status of a response.
	 */
	public enum Status
	{
		/** Processed. */
		SUCCESS,

		/** Not processed; the envelope carries the error. */
		FAILED,

		/** Processed in part. */
		PARTIAL
	}

	/**
	 * Reference to a file of the message; the content never travels in the envelope (D-67).
	 *
	 * @param name        file name
	 * @param contentType MIME type, <code>null</code> if not known
	 * @param size        size in bytes
	 * @param sha256      SHA-256 of the content, hexadecimal
	 * @param ref         attachment sys_id (outbound) or temporary reference (inbound)
	 */
	public record Attachment(String name, String contentType, long size, String sha256, String ref)
	{
	}

	/**
	 * Validates the envelope and copies the collections.
	 *
	 * @param header      header
	 * @param attributes  attributes
	 * @param status      status
	 * @param error       error
	 * @param attachments attachments
	 */
	public Envelope
	{
		Objects.requireNonNull(header, "header");
		attributes = attributes != null ? Collections.unmodifiableMap(new LinkedHashMap<>(attributes)) : Map.of();
		attachments = attachments != null ? List.copyOf(attachments) : List.of();
		if (status == Status.FAILED && error == null) throw new IllegalArgumentException("A FAILED response needs an error");
	}

	/**
	 * Tell whether the envelope is a response.
	 *
	 * @return <code>true</code> when it has a status
	 */
	public boolean isResponse()
	{
		return status != null;
	}

	/**
	 * Create the SUCCESS response of this request.
	 *
	 * @param responseAttributes attributes of the response
	 * @return response envelope
	 */
	public Envelope success(Map<String, Object> responseAttributes)
	{
		return new Envelope(header.withTimestamp(now()), responseAttributes, Status.SUCCESS, null, null);
	}

	/**
	 * Create the FAILED response of this request.
	 *
	 * @param failure error
	 * @return response envelope
	 */
	public Envelope failed(PlatformError failure)
	{
		return new Envelope(header.withTimestamp(now()), null, Status.FAILED, failure, null);
	}

	/**
	 * Get the current time as written in a header.
	 *
	 * @return ISO 8601 UTC time, seconds precision
	 */
	public static String now()
	{
		return Instant.now().truncatedTo(ChronoUnit.SECONDS).toString();
	}
}

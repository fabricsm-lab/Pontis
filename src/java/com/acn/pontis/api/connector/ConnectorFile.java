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
 * File sent with an outbound call (D-67, D-99): downloaded by Pontis from the ServiceNow Attachment API and checked
 * (size, type, SHA-256) before the call; kept in memory for the call only.
 *
 * @param name        file name
 * @param contentType content type
 * @param content     content
 * @param sha256      SHA-256 of the content, hexadecimal
 */
public record ConnectorFile(String name, String contentType, byte[] content, String sha256)
{
	/**
	 * Text of the file without its content.
	 *
	 * @return text
	 */
	@Override
	public String toString()
	{
		return "ConnectorFile[" + name + ", " + contentType + ", " + (content != null ? content.length : 0) + " bytes]";
	}
}

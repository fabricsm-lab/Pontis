package com.acn.pontis.api.control;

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
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.services.platform.PlatformClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Helpers of the management API: JSON bodies, error replies, checks of the calls.
 */
final class Replies
{
	/** JSON mapper of the API. */
	static final ObjectMapper MAPPER = new ObjectMapper();

	/** Pattern of an <code>interface_id</code> in a path. */
	static final Pattern INTERFACE_ID = Pattern.compile("[A-Za-z0-9_.-]{1,100}");

	private Replies()
	{
	}

	/**
	 * Read the JSON object of a body.
	 *
	 * @param request request
	 * @return object, empty for no body
	 * @throws PlatformException CIF-400 when the body is not a JSON object
	 */
	static JsonNode read(Management.Request request)
	{
		if (request.body().length == 0) return MAPPER.createObjectNode();
		try
		{
			JsonNode node = MAPPER.readTree(request.body());
			if (node == null || !node.isObject()) throw new PlatformException(PlatformException.Code.CIF_400, "body", "body must be a JSON object");
			return node;
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "json", "body is not JSON");
		}
	}

	/**
	 * JSON reply with the contract header.
	 *
	 * @param status HTTP status
	 * @param body   body
	 * @return reply
	 */
	static Management.Reply json(int status, JsonNode body)
	{
		return new Management.Reply(status, body.toString(), Map.of(PlatformClient.HEADER_CONTRACT, Envelope.CONTRACT_VERSION));
	}

	/**
	 * Error reply (<code>WWW-Authenticate</code> on 401).
	 *
	 * @param e error
	 * @return reply
	 */
	static Management.Reply error(PlatformException e)
	{
		Map<String, String> headers = e.getCode() == PlatformException.Code.CIF_401
				? Map.of(PlatformClient.HEADER_CONTRACT, Envelope.CONTRACT_VERSION, "WWW-Authenticate", "Basic realm=\"pontis\"")
				: Map.of(PlatformClient.HEADER_CONTRACT, Envelope.CONTRACT_VERSION);
		return new Management.Reply(e.getHttpStatus(), EnvelopeCodec.errorBody(e.toError()), headers);
	}

	/**
	 * Check the method of a call.
	 *
	 * @param method  method of the call
	 * @param allowed allowed method
	 * @throws PlatformException CIF-405 otherwise
	 */
	static void allow(String method, String allowed)
	{
		if (!allowed.equalsIgnoreCase(method))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "method", "method " + method + " not allowed, use " + allowed);
		}
	}

	/**
	 * Read a number of the query string.
	 *
	 * @param value    value, <code>null</code> when missing
	 * @param fallback default
	 * @return number, at least 0
	 * @throws PlatformException CIF-400 when not a number
	 */
	static int number(String value, int fallback)
	{
		if (value == null || value.isEmpty()) return fallback;
		try
		{
			return Math.max(0, Integer.parseInt(value));
		}
		catch (NumberFormatException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "query", "not a number: offset / limit");
		}
	}

	/**
	 * Get a profile of the loaded configuration.
	 *
	 * @param node        node
	 * @param interfaceId profile
	 * @return profile
	 * @throws PlatformException CIF-404 when unknown
	 */
	static AgentConfig.Profile profile(Management.Node node, String interfaceId)
	{
		AgentConfig loaded = node.configuration();
		AgentConfig.Profile profile = loaded != null && INTERFACE_ID.matcher(interfaceId).matches() ? loaded.profile(interfaceId) : null;
		if (profile == null) throw new PlatformException(PlatformException.Code.CIF_404, "interfaceId", "unknown profile " + interfaceId);
		return profile;
	}
}

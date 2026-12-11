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

import com.acn.pontis.channels.queue.DeadLetters;
import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Dead-letter queues of the profiles (2.6, D-34, D-106).
 */
final class DeadLetter
{
	private final Management.Node node;

	/**
	 * Create the resource.
	 *
	 * @param node node
	 */
	DeadLetter(Management.Node node)
	{
		this.node = node;
	}

	/**
	 * Dead-letter queue of a profile (2.6): <code>GET {interfaceId}?offset&amp;limit</code>,
	 * <code>POST {interfaceId}/reprocess</code>, <code>POST {interfaceId}/delete</code>.
	 */
	Management.Reply handle(Management.Request request, String method, String rest)
	{
		String[] parts = rest.split("/");
		String interfaceId = parts[0];
		if (interfaceId.isEmpty() || parts.length > 2 || !Replies.INTERFACE_ID.matcher(interfaceId).matches())
		{
			throw new PlatformException(PlatformException.Code.CIF_404, "path", "unknown path");
		}
		ObjectNode body = Replies.MAPPER.createObjectNode();
		if (parts.length == 1)
		{
			Replies.allow(method, "GET");
			DeadLetters.Page page = node.deadLetters().list(interfaceId, Replies.number(request.parameter("offset"), 0),
					Replies.number(request.parameter("limit"), 50));
			body.put("total", page.total());
			ArrayNode items = body.putArray("items");
			for (DeadLetters.Item item : page.items())
			{
				ObjectNode entry = items.addObject();
				entry.put("correlationId", item.correlationId());
				entry.put("message", item.message());
				entry.put("errorCode", item.errorCode());
				entry.put("errorText", item.errorText());
				entry.put("attempts", item.attempts());
				entry.put("failedAt", item.failedAt() != null ? item.failedAt().toString() : null);
				if (item.body() != null)
				{
					try
					{
						entry.set("body", Replies.MAPPER.readTree(item.body()));
					}
					catch (IOException e)
					{
						entry.putNull("body");
					}
				}
				else entry.putNull("body");
			}
			return Replies.json(200, body);
		}

		Replies.allow(method, "POST");
		JsonNode input = Replies.read(request);
		List<String> ids = null;
		if (!input.path("all").asBoolean(false))
		{
			ids = new ArrayList<>();
			for (JsonNode id : input.path("correlationIds"))
			{
				ids.add(id.asText());
			}
			if (ids.isEmpty()) throw new PlatformException(PlatformException.Code.CIF_400, "body", "correlationIds or all required");
		}
		String requestedBy = input.path("requestedBy").asText("cif");
		if (parts[1].equals("reprocess"))
		{
			body.put("reprocessed", node.deadLetters().reprocess(interfaceId, ids, requestedBy));
			return Replies.json(200, body);
		}
		if (parts[1].equals("delete"))
		{
			String reason = input.path("reason").asText("");
			if (reason.isBlank()) throw new PlatformException(PlatformException.Code.CIF_400, "reason", "reason required");
			body.put("deleted", node.deadLetters().delete(interfaceId, ids, reason, requestedBy));
			return Replies.json(200, body);
		}
		throw new PlatformException(PlatformException.Code.CIF_404, "path", "unknown path");
	}
}

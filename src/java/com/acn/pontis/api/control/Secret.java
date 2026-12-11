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
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Secret of a connector instance set from CIF (2.7, D-69, D-107).
 */
final class Secret
{
	private final LocalSecretStore store;
	private final Management.Node node;

	/**
	 * Create the resource.
	 *
	 * @param store local secrets store
	 * @param node node
	 */
	Secret(LocalSecretStore store, Management.Node node)
	{
		this.store = store;
		this.node = node;
	}

	/**
	 * Secret of a connector instance set from the CIF dialog (2.7, D-69). The body is never logged; the value is
	 * encrypted into the local store at once. Refused for a profile of level High and for a property that is not a
	 * secret of the connector instance, or whose reference names another alias.
	 */
	Management.Reply handle(JsonNode request)
	{
		String interfaceId = request.path("interfaceId").asText("");
		String property = request.path("property").asText("");
		String alias = request.path("alias").asText("");
		JsonNode value = request.path("value");
		if (!value.isTextual() || value.asText().isEmpty() || alias.isEmpty() || property.isEmpty())
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "body", "interfaceId, property, alias and value required");
		}
		AgentConfig.Profile profile = Replies.profile(node, interfaceId);
		if (profile.securityLevel() == AgentConfig.SecurityLevel.HIGH)
		{
			throw new PlatformException(PlatformException.Code.CIF_403, "security_level", "secrets of profile " + interfaceId
					+ " are set only on the node (acn:secret-set)");
		}
		AgentConfig.Parameter parameter = null;
		if (profile.connector() != null)
		{
			for (AgentConfig.Parameter candidate : profile.connector().parameters())
			{
				if (candidate.property().equals(property) && candidate.isSecret()) parameter = candidate;
			}
		}
		if (parameter == null) throw new PlatformException(PlatformException.Code.CIF_404, "property", "no secret property " + property + " in profile " + interfaceId);
		if (SecretResolver.isReference(parameter.value()) && !SecretResolver.alias(parameter.value()).equals(alias))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "alias", "alias differs from the reference of the property");
		}

		String requestedBy = request.path("requestedBy").asText("cif");
		try
		{
			store.set(alias, value.asText().toCharArray(), requestedBy + " (CIF)");
		}
		catch (IllegalArgumentException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "alias", "alias not valid");
		}
		catch (IllegalStateException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "store", "local secrets store locked");
		}
		LocalSecretStore.Entry entry = store.entry(alias);
		ObjectNode body = Replies.MAPPER.createObjectNode();
		body.put("alias", alias);
		body.put("version", entry != null ? entry.version() : 0);
		body.put("setAt", entry != null && entry.changed() != null ? entry.changed().toString() : null);
		return Replies.json(200, body);
	}
}

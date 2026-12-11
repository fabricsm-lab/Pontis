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

import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Connectors of the node (2.8, D-66) and connectivity test of a profile (2.5, D-33, D-107).
 */
final class Connector
{
	private final Supplier<PontisConfig> config;
	private final Management.Node node;

	/**
	 * Create the resource.
	 *
	 * @param config current configuration
	 * @param node node
	 */
	Connector(Supplier<PontisConfig> config, Management.Node node)
	{
		this.config = config;
		this.node = node;
	}

	/**
	 * Connectivity test (2.5): <code>{healthPath}</code>, optional.
	 */
	Management.Reply test(String interfaceId, JsonNode request)
	{
		AgentConfig.Profile profile = Replies.profile(node, interfaceId);
		String healthPath = request.path("healthPath").asText(null);
		if (healthPath != null && (!healthPath.startsWith("/") || healthPath.contains("://")))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "healthPath", "healthPath must be a path relative to the base URL");
		}
		List<TestStep> steps = node.test(profile, healthPath);
		ObjectNode body = Replies.MAPPER.createObjectNode();
		body.put("interfaceId", interfaceId);
		body.put("nodeId", config.get().getNodeId());
		body.put("status", steps.stream().anyMatch(step -> TestStep.FAILED.equals(step.status())) ? "failed" : "ok");
		ArrayNode items = body.putArray("steps");
		for (TestStep step : steps)
		{
			ObjectNode item = items.addObject();
			item.put("name", step.name());
			item.put("status", step.status());
			item.put("durationMs", step.durationMs());
			if (step.code() != null) item.put("code", step.code());
			if (step.message() != null) item.put("message", Masking.mask(step.message()));
		}
		return Replies.json(200, body);
	}

	/**
	 * Connectors deployed on the node and state of the connector instances of its profiles (2.8).
	 */
	Management.Reply connectors()
	{
		ObjectNode body = Replies.MAPPER.createObjectNode();
		ArrayNode list = body.putArray("connectors");
		List<String> deployed = new ArrayList<>();
		for (ConnectorDescriptor descriptor : node.catalog())
		{
			deployed.add(descriptor.name());
			ObjectNode item = list.addObject();
			item.put("name", descriptor.name());
			item.put("version", descriptor.version());
			item.put("feature", descriptor.feature());
		}
		ArrayNode instances = body.putArray("instances");
		AgentConfig loaded = node.configuration();
		if (loaded != null)
		{
			for (AgentConfig.Profile profile : loaded.sortedProfiles())
			{
				AgentConfig.ConnectorInstance instance = profile.connector();
				if (instance == null) continue;
				ObjectNode item = instances.addObject();
				item.put("interfaceId", profile.interfaceId());
				item.put("connector", instance.connector());
				item.put("settingsVersion", instance.settingsVersion());
				boolean ok = deployed.contains(instance.connector());
				item.put("applyState", ok ? "applied" : "error");
				if (ok) item.putNull("error");
				else item.put("error", "connector " + instance.connector() + " not deployed on this node");
			}
		}
		return Replies.json(200, body);
	}
}

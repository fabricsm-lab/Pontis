package com.acn.pontis.runtime.config;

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
import com.acn.pontis.services.platform.ServiceNowService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * Loads the configuration of the profiles of the agent from CIF through the Table API (A1 of
 * <code>13-management-operations.md</code>): the agent record, its active profiles, their connector instances,
 * parameters and headers, the active messages with their attributes, headers and active transformations. Nine queries,
 * whatever the number of profiles (<code>IN</code> lists of at most {@value #IN_BATCH} ids).
 * <p>
 * A profile that cannot be used (no connector instance, connector not deployed on this node) is left out and reported
 * in {@link AgentConfig#errors()}; the other profiles are loaded. An <code>Authorization</code> header is never loaded
 * (non-negotiable rule 8).
 */
public final class ConfigLoader
{
	private static final Logger log = LoggerFactory.getLogger(ConfigLoader.class);

	/** Maximum ids in one <code>IN</code> condition. */
	public static final int IN_BATCH = 100;

	/** Text of the error of a profile whose connector is not deployed on this node. */
	public static final String NOT_DEPLOYED = "not deployed on this node";

	private final ServiceNowService service;
	private final String agent;
	private final Predicate<String> deployed;

	/**
	 * Create a loader.
	 *
	 * @param service  ServiceNow boundary
	 * @param agent    ECC agent of the backend
	 * @param deployed tells whether a connector is deployed on this node
	 */
	public ConfigLoader(ServiceNowService service, String agent, Predicate<String> deployed)
	{
		this.service = service;
		this.agent = agent;
		this.deployed = deployed;
	}

	/**
	 * Load the configuration of the agent.
	 *
	 * @param version configuration version of CIF the load is made for (heartbeat answer), <code>null</code> when not
	 *                known
	 * @return snapshot
	 * @throws PlatformException CIF-404 when the agent does not exist in CIF, CIF-409 when it is not paired or not active,
	 *                      or the failure of the Table API
	 */
	public AgentConfig load(String version)
	{
		List<Map<String, String>> agents = service.query(service.table("agent"), "name=" + agent, "sys_id", "active", "pairing_state");
		if (agents.isEmpty()) throw new PlatformException(PlatformException.Code.CIF_404, "agent", "agent " + agent + " not found in CIF");

		Map<String, String> agentRecord = agents.get(0);
		if (!"paired".equals(agentRecord.get("pairing_state")) || !"true".equals(agentRecord.get("active")))
		{
			throw new PlatformException(PlatformException.Code.CIF_409, "agent", "agent " + agent + " not paired or not active in CIF");
		}

		String agentId = agentRecord.get("sys_id");

		// profiles
		Map<String, Map<String, String>> profiles = new LinkedHashMap<>();
		for (Map<String, String> record : service.query(service.table("profile"), "agent=" + agentId + "^status=active^ORDERBYinterface_id",
				"sys_id", "interface_id", "name", "configuration_profile", "channel_override", "transport", "paused", "security_level",
				"retry_count", "retry_interval", "send_timeout", "max_in_flight", "rate_limit", "attachment_max_size",
				"attachment_types", "version"))
		{
			profiles.put(record.get("sys_id"), record);
		}

		// connector instances, parameters, connection headers
		Map<String, Map<String, String>> instances = new LinkedHashMap<>();
		for (Map<String, String> record : in("connector_instance", "profile", profiles.keySet(), null, "sys_id", "profile", "name",
				"connector.name", "direction", "trust_certificate.pem_certificate", "client_cert_alias", "hub_subscription", "settings_version"))
		{
			instances.put(record.get("sys_id"), record);
		}

		Map<String, List<AgentConfig.Parameter>> parameters = new TreeMap<>();
		for (Map<String, String> record : in("parameter", "connector_instance", instances.keySet(), null, "connector_instance",
				"property.name", "property.type", "property.scope", "value"))
		{
			parameters.computeIfAbsent(record.get("connector_instance"), id -> new ArrayList<>()).add(new AgentConfig.Parameter(
					record.get("property.name"), record.get("property.type"), record.get("property.scope"), text(record.get("value"))));
		}

		// messages, attributes, transformations, message headers
		Map<String, Map<String, String>> messages = new LinkedHashMap<>();
		for (Map<String, String> record : in("message", "profile", profiles.keySet(), "status=active^ORDERBYorder^ORDERBYmessage_id",
				"sys_id", "profile", "message_id", "message_type", "execution_type", "direction", "target_table", "operation", "route",
				"identification_rule", "dedup_rule", "ordering_rule", "ack_status", "write_channel", "order", "timeout",
				"outbound_uri", "connector_settings", "attachments", "simulator_response", "simulator_status", "simulator_delay", "hub_event_type"))
		{
			messages.put(record.get("sys_id"), record);
		}

		Map<String, List<AgentConfig.Attribute>> attributes = new TreeMap<>();
		for (Map<String, String> record : in("attribute", "message", messages.keySet(), "ORDERBYpart^ORDERBYname",
				"message", "part", "name", "type", "mandatory", "key", "masked", "default_value"))
		{
			attributes.computeIfAbsent(record.get("message"), id -> new ArrayList<>()).add(new AgentConfig.Attribute(
					record.get("part"), record.get("name"), record.get("type").isEmpty() ? "string" : record.get("type"),
					bool(record.get("mandatory")), bool(record.get("key")), bool(record.get("masked")), text(record.get("default_value"))));
		}

		Map<String, List<AgentConfig.Transformation>> transformations = new TreeMap<>();
		for (Map<String, String> record : in("transformation", "message", messages.keySet(), "active=true^ORDERBYorder",
				"message", "name", "type", "language", "order", "version", "source"))
		{
			transformations.computeIfAbsent(record.get("message"), id -> new ArrayList<>()).add(new AgentConfig.Transformation(
					record.get("name"), record.get("type"), record.get("language"), number(record.get("order"), 100),
					number(record.get("version"), 1), record.get("source")));
		}

		Map<String, List<AgentConfig.HttpHeader>> headers = new TreeMap<>();
		List<Map<String, String>> headerRecords = new ArrayList<>(in("header", "connector_instance", instances.keySet(), "active=true",
				"connector_instance", "message", "name", "value_type", "value"));
		headerRecords.addAll(in("header", "message", messages.keySet(), "active=true", "connector_instance", "message", "name",
				"value_type", "value"));
		for (Map<String, String> record : headerRecords)
		{
			if ("authorization".equalsIgnoreCase(record.get("name").trim()))
			{
				log.warn("Header Authorization ignored: it is always built by Pontis from the authentication of the profile");
				continue;
			}

			String owner = record.get("message").isEmpty() ? record.get("connector_instance") : record.get("message");
			headers.computeIfAbsent(owner, id -> new ArrayList<>()).add(new AgentConfig.HttpHeader(record.get("name").trim(),
					record.get("value_type"), text(record.get("value"))));
		}

		// assembly
		Map<String, AgentConfig.Profile> loaded = new TreeMap<>();
		Map<String, String> errors = new TreeMap<>();
		for (Map<String, String> profile : profiles.values())
		{
			String interfaceId = profile.get("interface_id");

			AgentConfig.ConnectorInstance connector = null;
			for (Map<String, String> instance : instances.values())
			{
				if (!instance.get("profile").equals(profile.get("sys_id"))) continue;

				connector = new AgentConfig.ConnectorInstance(instance.get("sys_id"), instance.get("name"), instance.get("connector.name"),
						instance.get("direction"), text(instance.get("trust_certificate.pem_certificate")), text(instance.get("client_cert_alias")),
						text(instance.get("hub_subscription")), number(instance.get("settings_version"), 0),
						parameters.get(instance.get("sys_id")), headers.get(instance.get("sys_id")));
			}

			if (connector == null)
			{
				errors.put(interfaceId, "no connector instance");
				continue;
			}
			if (!deployed.test(connector.connector()))
			{
				errors.put(interfaceId, "connector " + connector.connector() + " " + NOT_DEPLOYED + " (feature pontis-"
						+ connector.connector() + ")");
				continue;
			}

			List<AgentConfig.Message> list = new ArrayList<>();
			for (Map<String, String> message : messages.values())
			{
				if (!message.get("profile").equals(profile.get("sys_id"))) continue;

				String id = message.get("sys_id");
				list.add(new AgentConfig.Message(id, message.get("message_id"), message.get("message_type"),
						message.get("execution_type"), message.get("direction"), message.get("target_table"), text(message.get("operation")),
						text(message.get("route")), text(message.get("identification_rule")), text(message.get("dedup_rule")),
						text(message.get("ordering_rule")), integer(message.get("ack_status")), text(message.get("write_channel")),
						number(message.get("order"), 100), integer(message.get("timeout")), text(message.get("outbound_uri")),
						text(message.get("connector_settings")), text(message.get("attachments")), attributes.get(id),
						transformations.get(id), headers.get(id), simulator(message), text(message.get("hub_event_type"))));
			}

			loaded.put(interfaceId, new AgentConfig.Profile(profile.get("sys_id"), interfaceId, profile.get("name"),
					profile.get("configuration_profile"), text(profile.get("channel_override")), profile.get("transport"),
					bool(profile.get("paused")), AgentConfig.SecurityLevel.of(profile.get("security_level")), integer(profile.get("retry_count")),
					integer(profile.get("retry_interval")), integer(profile.get("send_timeout")), integer(profile.get("max_in_flight")),
					integer(profile.get("rate_limit")), integer(profile.get("attachment_max_size")), list(profile.get("attachment_types")),
					number(profile.get("version"), 1), connector, list));
		}

		AgentConfig config = new AgentConfig(agent, agentId, version, Instant.now(), loaded, errors);
		log.info("Configuration of agent {} loaded (version {}): {} profiles, {} in error {}", agent, version, loaded.size(), errors.size(), errors.keySet());

        return config;
	}

	private List<Map<String, String>> in(String table, String field, Collection<String> ids, String condition, String... fields)
	{
		// filter ^ id list ^ order
		String filter = condition != null ? condition : "";
		String order = "";

        int at = filter.indexOf("ORDERBY");

        if (at >= 0)
		{
			order = "^" + filter.substring(at);
			filter = filter.substring(0, at);
		}

		if (!filter.isEmpty() && !filter.endsWith("^")) filter += "^";

		List<Map<String, String>> records = new ArrayList<>();
		List<String> list = new ArrayList<>(ids);

        for (int start = 0; start < list.size(); start += IN_BATCH)
		{
			String query = filter + field + "IN" + String.join(",", list.subList(start, Math.min(start + IN_BATCH, list.size()))) + order;
			records.addAll(service.query(service.table(table), query, fields));
		}

		return records;
	}

	/**
	 * Sample answer of a message (D-105): set when a response or a status is given.
	 */
	private static AgentConfig.Simulator simulator(Map<String, String> message)
	{
		String response = text(message.get("simulator_response"));
		Integer status = integer(message.get("simulator_status"));
		if (response == null && status == null) return null;

		return new AgentConfig.Simulator(response, status != null ? status : 200, Math.max(0, number(message.get("simulator_delay"), 0)));
	}

	private static String text(String value)
	{
		return value == null || value.isEmpty() ? null : value;
	}

	private static boolean bool(String value)
	{
		return "true".equalsIgnoreCase(value);
	}

	private static Integer integer(String value)
	{
		if (value == null || value.trim().isEmpty()) return null;
		try
		{
			return Integer.valueOf(value.trim());
		}
		catch (NumberFormatException e)
		{
			return null;
		}
	}

	private static int number(String value, int defaultValue)
	{
		Integer number = integer(value);

		return number != null ? number : defaultValue;
	}

	private static List<String> list(String value)
	{
		List<String> list = new ArrayList<>();

		if (value == null) return list;

		for (String item : value.split(","))
		{
			if (!item.trim().isEmpty()) list.add(item.trim().toLowerCase());
		}

		return list;
	}
}

package com.acn.pontis.shell;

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
import com.acn.pontis.runtime.PontisNode;
import com.acn.pontis.runtime.config.ConfigService;
import org.apache.karaf.shell.api.action.Action;
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;
import org.apache.karaf.shell.support.table.ShellTable;

import java.util.Map;

/**
 * <code>acn:config-info</code>: state of the node and configuration loaded from CIF: version, profiles, connectors,
 * messages, profiles in error. Never a secret value.
 */
@Command(scope = "acn", name = "config-info", description = "Show the configuration loaded from CIF")
@Service
public class ConfigInfoCommand implements Action
{
	@Reference
	PontisNode node;

	@Override
	public Object execute()
	{
		System.out.println("Node:     " + node.state());
		System.out.println("Listener: " + node.listenerState());
		System.out.println("Channel:  " + node.channelState());

        for (Map.Entry<String, String> route : node.profileStates().entrySet())
		{
			System.out.println("  cif-" + route.getKey() + ": " + route.getValue());
		}

		Map<String, String> polls = node.pollStates();
		if (!polls.isEmpty()) System.out.println("Polling:");

        for (Map.Entry<String, String> poll : polls.entrySet())
		{
			System.out.println("  " + poll.getKey() + ": " + poll.getValue());
		}

		Map<String, String> hubs = node.hubSubscriptions();
		if (!hubs.isEmpty()) System.out.println("TMF hub subscriptions:");

        for (Map.Entry<String, String> subscription : hubs.entrySet())
		{
			System.out.println("  " + subscription.getKey() + ": " + subscription.getValue());
		}

		ConfigService cache = node.configService();
		AgentConfig config = node.agentConfig();
		if (cache == null || config == null) return null;

		System.out.println("Agent:   " + config.agent());
		System.out.println("Version: " + (config.version() != null ? config.version() : "not loaded"));
		System.out.println("Loaded:  " + (cache.lastRefresh() != null ? cache.lastRefresh() : "-"));
		if (cache.lastError() != null) System.out.println("Error:   " + cache.lastError());

		ShellTable table = new ShellTable();
		table.column("Profile");
		table.column("Version");
		table.column("Connector");
		table.column("Messages");
		table.column("State");

		for (AgentConfig.Profile profile : config.sortedProfiles())
		{
			table.addRow().addContent(profile.interfaceId(), profile.version(), profile.connector().connector(),
					profile.messages().size(), profile.paused() ? "paused" : "loaded");
		}

		for (Map.Entry<String, String> error : config.errors().entrySet())
		{
			table.addRow().addContent(error.getKey(), "", "", "", "error: " + error.getValue());
		}

		table.print(System.out);

		return null;
	}
}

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
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.PontisNode;
import org.apache.karaf.shell.api.action.Action;
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;

/**
 * <code>acn:config-refresh</code>: reload the configuration of the agent from CIF, as
 * <code>/pontis/refresh-config</code> does.
 */
@Command(scope = "acn", name = "config-refresh", description = "Reload the configuration from CIF")
@Service
public class ConfigRefreshCommand implements Action
{
	@Reference
	PontisNode node;

	@Override
	public Object execute()
	{
		try
		{
			AgentConfig config = node.refresh();
			System.out.println("Configuration " + config.version() + " loaded: " + config.profiles().size() + " profiles, " + config.errors().size() + " in error.");
		}
		catch (IllegalStateException e)
		{
			System.err.println(e.getMessage());
		}
		catch (PlatformException e)
		{
			System.err.println("Refresh failed, previous configuration kept: " + e.getCode().code() + " " + e.getMessage());
		}

		return null;
	}
}

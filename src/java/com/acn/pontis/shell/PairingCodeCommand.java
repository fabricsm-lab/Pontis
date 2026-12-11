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

import com.acn.pontis.services.pairing.PairingService;
import org.apache.karaf.shell.api.action.Action;
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.Option;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;
import org.apache.karaf.shell.support.ShellUtil;

/**
 * <code>acn:pairing-code --instance &lt;url&gt; [--force]</code>: generate the one-time code of the pairing with a
 * ServiceNow instance (D-65), valid 15 minutes, bound to the instance URL. The code is shown once and never logged; the
 * CIF backend administrator enters it with the endpoint of the node in the agent record.
 */
@Command(scope = "acn", name = "pairing-code", description = "Generate a one-time code to pair this node with a ServiceNow instance")
@Service
public class PairingCodeCommand implements Action
{
	@Option(name = "--instance", description = "URL of the instance, e.g. https://client.service-now.com", required = true)
	String instance;

	@Option(name = "--force", description = "Pair again a node already paired")
	boolean force;

	@Reference
	PairingService pairing;

	@Override
	public Object execute()
	{
		try
		{
			String code = pairing.generateCode(instance, force, ShellUtil.getCurrentUserName());
			PairingService.State state = pairing.state();

			System.out.println("Pairing code: " + code);
			System.out.println("Instance:     " + state.instanceUrl());
			System.out.println("Valid until:  " + state.expires() + " (single use; 5 wrong codes block the pairing)");
			System.out.println("Enter it in CIF, Operations > Agents, with the endpoint URL of this node.");
		}
		catch (IllegalArgumentException | IllegalStateException e)
		{
			System.err.println(e.getMessage());
		}
		return null;
	}
}

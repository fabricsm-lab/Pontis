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
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;

/**
 * <code>acn:pairing-info</code>: pairing state of the node; never a code or a credential.
 */
@Command(scope = "acn", name = "pairing-info", description = "Show the pairing state of this node")
@Service
public class PairingInfoCommand implements Action
{
	@Reference
	PairingService pairing;

	@Override
	public Object execute()
	{
		PairingService.State state = pairing.state();

		System.out.println("State:       " + state.state());

		if (state.instanceUrl() != null) System.out.println("Instance:    " + state.instanceUrl());
		if (state.instanceId() != null) System.out.println("Instance id: " + state.instanceId());
		if (state.expires() != null) System.out.println("Code valid until: " + state.expires());
		if (state.detail() != null) System.out.println("Detail:      " + state.detail());

        return null;
	}
}

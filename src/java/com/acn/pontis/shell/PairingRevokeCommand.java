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
 * <code>acn:pairing-revoke --force</code>: remove the pairing on this node: instance URL and identity removed from the
 * configuration, Pontis' credentials deleted from the local store. The agent stays in CIF until it is revoked there.
 */
@Command(scope = "acn", name = "pairing-revoke", description = "Remove the pairing of this node with its instance")
@Service
public class PairingRevokeCommand implements Action
{
	@Option(name = "--force", description = "Confirm the removal")
	boolean force;

	@Reference
	PairingService pairing;

	@Override
	public Object execute()
	{
		if (!force)
		{
			System.out.println("This removes the instance URL and identity from etc/com.acn.pontis.cfg and deletes sn.password,");
			System.out.println("sn.oauth.clientSecret and auth.system.password from the local store. Run again with --force.");
			return null;
		}

		pairing.revoke(ShellUtil.getCurrentUserName());
		System.out.println("Pairing removed. Revoke the agent in CIF too (Operations > Agents).");

        return null;
	}
}

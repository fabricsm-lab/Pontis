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

import com.acn.pontis.runtime.security.TokenService;
import org.apache.karaf.shell.api.action.Action;
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.Option;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;
import org.apache.karaf.shell.support.ShellUtil;

/**
 * Revoke the tokens of a profile or of a client (D-44, D-102), e.g. <code>acn:token-revoke --profile noc_tt</code>.
 */
@Command(scope = "acn", name = "token-revoke", description = "Revoke the tokens issued by /pontis/auth/token for a profile or a client")
@Service
public class TokenRevokeCommand implements Action
{
	@Option(name = "--profile", aliases = "-p", description = "Interface id of the profile (cif for the calls of CIF)")
	String profile;

	@Option(name = "--client", aliases = "-c", description = "Client id")
	String client;

	@Reference
	TokenService tokens;

	@Override
	public Object execute()
	{
		if ((profile == null || profile.isEmpty()) && (client == null || client.isEmpty()))
		{
			System.err.println("Give --profile, --client or both");
			return null;
		}

		int count = tokens.revoke(profile == null || profile.isEmpty() ? null : profile, client == null || client.isEmpty() ? null : client, "acn:token-revoke by " + ShellUtil.getCurrentUserName());
		System.out.println(count + " tokens revoked");

        return null;
	}
}

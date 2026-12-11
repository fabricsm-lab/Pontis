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

import com.acn.pontis.runtime.security.LocalSecretStore;
import org.apache.karaf.shell.api.action.Action;
import org.apache.karaf.shell.api.action.Argument;
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;
import org.apache.karaf.shell.api.console.Session;
import org.apache.karaf.shell.support.ShellUtil;

import java.util.Arrays;

/**
 * <code>acn:secret-set &lt;alias&gt;</code>: set the value of an alias of the local secrets store. The value is asked
 * twice without echo, never taken from the command line (it would stay in the shell history); the command is
 * audit-logged without the value. The only way to set a secret of a profile with security level High (D-69).
 */
@Command(scope = "acn", name = "secret-set", description = "Set a secret of the local store (value asked without echo)")
@Service
public class SecretSetCommand implements Action
{
	@Argument(index = 0, name = "alias", description = "Alias, e.g. pipeline.outbound.password or sn.oauth.clientSecret", required = true)
	String alias;

	@Reference
	LocalSecretStore store;

	@Reference
	Session session;

	@Override
	public Object execute() throws Exception
	{
		LocalSecretStore.checkAlias(alias);
		if (!store.isOpen())
		{
			System.err.println("The secrets store is locked: set the master key in the environment of the Karaf service.");
			return null;
		}

		char[] value = session.readLine("Value of " + alias + ": ", '*').toCharArray();
		char[] confirm = session.readLine("Confirm: ", '*').toCharArray();

        try
		{
			if (value.length == 0)
			{
				System.err.println("Empty value: nothing changed.");
				return null;
			}
			if (!Arrays.equals(value, confirm))
			{
				System.err.println("The values differ: nothing changed.");
				return null;
			}

			boolean existed = store.contains(alias);
			store.set(alias, value, ShellUtil.getCurrentUserName());

            System.out.println("Secret karaf:" + alias + (existed ? " changed" : " created"));
		}
		finally
		{
			Arrays.fill(value, '\0');
			Arrays.fill(confirm, '\0');
		}

		return null;
	}
}

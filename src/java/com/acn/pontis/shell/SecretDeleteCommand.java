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
import org.apache.karaf.shell.support.ShellUtil;

/**
 * <code>acn:secret-delete &lt;alias&gt;</code>: remove an alias of the local secrets store (audit-logged).
 */
@Command(scope = "acn", name = "secret-delete", description = "Delete a secret of the local store")
@Service
public class SecretDeleteCommand implements Action
{
	@Argument(index = 0, name = "alias", description = "Alias to delete", required = true)
	String alias;

	@Reference
	LocalSecretStore store;

	@Override
	public Object execute()
	{
		if (store.delete(alias, ShellUtil.getCurrentUserName())) System.out.println("Secret karaf:" + alias + " deleted");
		    else System.out.println("No alias " + alias);

		return null;
	}
}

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
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;
import org.apache.karaf.shell.support.table.ShellTable;

/**
 * <code>acn:secret-list</code>: aliases of the local secrets store with the time of their last change; never a value.
 */
@Command(scope = "acn", name = "secret-list", description = "List the aliases of the local secrets store (never the values)")
@Service
public class SecretListCommand implements Action
{
	@Reference
	LocalSecretStore store;

	@Override
	public Object execute()
	{
		ShellTable table = new ShellTable();

		table.column("Alias");
		table.column("Encrypted");
		table.column("Version");
		table.column("Changed");

		for (LocalSecretStore.Entry entry : store.aliases())
		{
			table.addRow().addContent(entry.alias(), entry.encrypted() ? "yes" : "no",
					entry.version() > 0 ? String.valueOf(entry.version()) : "", entry.changed() != null ? entry.changed().toString() : "");
		}

		table.print(System.out);

		if (!store.isOpen()) System.out.println("The store is locked: the master key is not set in the environment of the Karaf service.");

        return null;
	}
}

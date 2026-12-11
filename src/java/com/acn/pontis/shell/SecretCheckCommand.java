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
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.config.PontisConfigService;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import org.apache.karaf.shell.api.action.Action;
import org.apache.karaf.shell.api.action.Argument;
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.Option;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;

import java.util.ArrayList;
import java.util.List;

/**
 * <code>acn:secret-check [alias ...]</code>: verify that aliases resolve on this node, without showing their values.
 * Without argument, the credentials of Pontis required by the configuration; with <code>--profile
 * &lt;interface_id&gt;</code>, every secret reference of the connector instance of the profile loaded from CIF.
 */
@Command(scope = "acn", name = "secret-check", description = "Check that secrets resolve on this node (never shows the values)")
@Service
public class SecretCheckCommand implements Action
{
	@Argument(index = 0, name = "aliases", description = "Aliases or karaf: references; default: the credentials of Pontis",
			required = false, multiValued = true)
	List<String> aliases;

	@Option(name = "--profile", description = "Check the secret references of a profile loaded from CIF (interface_id)")
	String profile;

	@Reference
	PontisNode node;

	@Reference
	LocalSecretStore store;

	@Reference
	PontisConfigService configService;

	@Override
	public Object execute()
	{
		List<String> checked = new ArrayList<>();
		if (profile != null)
		{
			AgentConfig config = node.agentConfig();
			AgentConfig.Profile loaded = config != null ? config.profile(profile) : null;

            if (loaded == null)
			{
				System.err.println("Profile " + profile + " not loaded on this node (acn:config-info)");
				return null;
			}

			for (String reference : loaded.secretReferences())
			{
				checked.add(SecretResolver.alias(reference));
			}
		}
		else if (aliases != null && !aliases.isEmpty())
		{
			for (String alias : aliases)
			{
				checked.add(SecretResolver.isReference(alias) ? SecretResolver.alias(alias) : alias);
			}
		}
		else
		{
			checked.addAll(ownCredentials(configService.getConfig()));
		}

		int missing = 0;

		for (String alias : checked)
		{
			boolean present = store.contains(alias);
			if (!present) missing++;
			System.out.println((present ? "ok       " : "MISSING  ") + "karaf:" + alias);
		}

		if (!store.isOpen()) System.out.println("The store is locked: encrypted values cannot be read on this node.");
		System.out.println(missing == 0 ? "All secrets resolve." : missing + " secret(s) missing: set them with acn:secret-set.");

        return null;
	}

	private static List<String> ownCredentials(PontisConfig config)
	{
		List<String> list = new ArrayList<>();
		if (config == null) return list;

		if ("BASIC".equalsIgnoreCase(config.get(PontisConfig.SN_AUTH_TYPE, "OAUTH2"))) list.add(alias(config, "sn.password"));
		    else list.add(alias(config, "sn.oauth.clientSecret"));

        if (config.get(PontisConfig.AUTH_SYSTEM_USER) != null) list.add(alias(config, "auth.system.password"));

		return list;
	}

	private static String alias(PontisConfig config, String key)
	{
		String value = config.get(key);

		return SecretResolver.isReference(value) ? SecretResolver.alias(value) : key;
	}
}

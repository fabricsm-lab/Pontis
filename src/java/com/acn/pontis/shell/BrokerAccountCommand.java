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

import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.config.PontisConfigService;
import com.acn.pontis.runtime.security.LocalSecretStore;
import org.apache.karaf.jaas.boot.principal.RolePrincipal;
import org.apache.karaf.jaas.boot.principal.UserPrincipal;
import org.apache.karaf.jaas.config.JaasRealm;
import org.apache.karaf.jaas.modules.BackingEngine;
import org.apache.karaf.jaas.modules.BackingEngineFactory;
import org.apache.karaf.shell.api.action.Action;
import org.apache.karaf.shell.api.action.Command;
import org.apache.karaf.shell.api.action.Option;
import org.apache.karaf.shell.api.action.lifecycle.Reference;
import org.apache.karaf.shell.api.action.lifecycle.Service;
import org.apache.karaf.shell.support.ShellUtil;

import javax.security.auth.login.AppConfigurationEntry;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;

/**
 * <code>acn:broker-account</code>: create or renew the broker account of Pontis (D-85): a user <code>jms.username</code>
 * (default <code>pontis</code>) with the role <code>pontis</code> in the Karaf JAAS realm used by the embedded Artemis,
 * with a random password stored as <code>karaf:jms.password</code> in the local store. The password is never shown;
 * the asynchronous channel reconnects with it.
 */
@Command(scope = "acn", name = "broker-account", description = "Create or renew the broker account of Pontis (random password in the local store)")
@Service
public class BrokerAccountCommand implements Action
{
	/** Role of the account in artemis.xml. */
	public static final String ROLE = "pontis";

	private static final String REALM = "karaf";
	private static final String PROXY_MODULE = "org.apache.karaf.jaas.module";
	private static final char[] ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789-_".toCharArray();

	@Option(name = "--realm", description = "JAAS realm of the broker (default karaf)")
	String realm = REALM;

	@Reference
	LocalSecretStore store;

	@Reference
	PontisConfigService configService;

	@Reference(optional = true)
	List<JaasRealm> realms;

	@Reference(optional = true)
	List<BackingEngineFactory> factories;

	@Override
	public Object execute() throws Exception
	{
		if (!store.isOpen())
		{
			System.err.println("The secrets store is locked: set the master key in the environment of the Karaf service.");
			return null;
		}

		AppConfigurationEntry entry = entry();
		BackingEngine engine = engine(entry);

		if (engine == null)
		{
			System.err.println("No editable JAAS realm " + realm + " found: create the user and role by hand (jaas:user-add, jaas:role-add).");
			return null;
		}

		PontisConfig config = configService.getConfig();
		String user = config != null ? config.get(PontisConfig.JMS_USERNAME, "pontis") : "pontis";

        boolean existed = engine.lookupUser(user) != null;
		char[] password = password();

		try
		{
			engine.addUser(user, new String(password));

            if (!hasRole(engine, user)) engine.addRole(user, ROLE);

            store.set(PontisConfig.JMS_PASSWORD, password, ShellUtil.getCurrentUserName());
		}
		finally
		{
			Arrays.fill(password, '\0');
		}

		System.out.println("Broker account " + user + (existed ? " renewed" : " created") + " in realm " + realm + ", role " + ROLE + "; password stored as karaf:" + PontisConfig.JMS_PASSWORD);
		if (!"true".equalsIgnoreCase(String.valueOf(entry.getOptions().get("encryption.enabled"))))
		{
			System.out.println("Note: the realm keeps passwords in clear text (etc/users.properties): set encryption.enabled = true "
					+ "in etc/org.apache.karaf.jaas.cfg, restart Karaf, then run this command again (D-96).");
		}
		return null;
	}

	private AppConfigurationEntry entry()
	{
		if (realms == null) return null;

		JaasRealm best = null;

        for (JaasRealm candidate : realms)
		{
			if (realm.equals(candidate.getName()) && (best == null || candidate.getRank() > best.getRank())) best = candidate;
		}

		if (best == null) return null;

        for (AppConfigurationEntry candidate : best.getEntries())
		{
			if (module(candidate).endsWith("PropertiesLoginModule")) return candidate;
		}

		return null;
	}

	private BackingEngine engine(AppConfigurationEntry entry)
	{
		if (entry == null || factories == null) return null;

        for (BackingEngineFactory factory : factories)
		{
			if (module(entry).equals(factory.getModuleClass())) return factory.build(entry.getOptions());
		}

		return null;
	}

	/**
	 * Login module of an entry: Karaf wraps each one in a proxy and keeps the real class in an option.
	 */
	private static String module(AppConfigurationEntry entry)
	{
		Object module = entry.getOptions().get(PROXY_MODULE);
		return module != null ? module.toString() : entry.getLoginModuleName();
	}

	private static boolean hasRole(BackingEngine engine, String user)
	{
		UserPrincipal principal = engine.lookupUser(user);

        if (principal == null) return false;

        for (RolePrincipal role : engine.listRoles(principal))
		{
			if (ROLE.equals(role.getName())) return true;
		}

		return false;
	}

	private static char[] password()
	{
		SecureRandom random = new SecureRandom();
		char[] password = new char[32];

        for (int i = 0; i < password.length; i++)
		{
			password[i] = ALPHABET[random.nextInt(ALPHABET.length)];
		}

		return password;
	}
}

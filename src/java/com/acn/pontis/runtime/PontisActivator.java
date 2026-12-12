package com.acn.pontis.runtime;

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

import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.control.Management;
import com.acn.pontis.channels.inbound.InboundService;
import com.acn.pontis.channels.inbound.InboundStore;
import com.acn.pontis.channels.listener.PontisListener;
import com.acn.pontis.channels.queue.ProfileTransports;
import com.acn.pontis.channels.sync.SyncService;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.config.PontisConfigService;
import com.acn.pontis.runtime.connector.ConnectorRegistry;
import com.acn.pontis.runtime.connector.http.HttpConnector;
import com.acn.pontis.runtime.connector.tmf.TmfConnector;
import com.acn.pontis.runtime.security.AuthProcess;
import com.acn.pontis.runtime.security.Clients;
import com.acn.pontis.runtime.security.InboundAuthenticator;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.TokenService;
import com.acn.pontis.runtime.transform.TransformAnalyzer;
import com.acn.pontis.runtime.transform.TransformEngine;
import com.acn.pontis.services.hub.HubStore;
import com.acn.pontis.services.pairing.PairingService;
import com.acn.pontis.services.poll.PollStore;
import org.apache.camel.karaf.core.OsgiDefaultCamelContext;
import org.osgi.framework.Bundle;
import org.osgi.framework.BundleActivator;
import org.osgi.framework.BundleContext;
import org.osgi.framework.Constants;
import org.osgi.framework.ServiceReference;
import org.osgi.framework.ServiceRegistration;
import org.osgi.service.cm.Configuration;
import org.osgi.service.cm.ConfigurationAdmin;
import org.osgi.service.cm.ManagedService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Dictionary;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Activator of the Pontis bundle. It registers, as OSGi services:
 * <ul>
 * 	<li>the {@link PontisConfigService} for the PID <code>com.acn.pontis</code>;</li>
 * 	<li>the {@link LocalSecretStore} for the PID <code>com.acn.pontis.secrets</code>, opened with the master key of the
 * 	environment variable named by <code>secrets.masterKey.env</code>;</li>
 * 	<li>the {@link PontisNode}, which connects the node to the paired instance (heartbeat, catalog, configuration);</li>
 * 	<li>the Camel context <code>pontis</code>, with the HTTPS listener (D-92) in front of the {@link Management};</li>
 * 	<li>the {@link PairingService}, which writes the pairing into <code>etc/com.acn.pontis.cfg</code> through Config
 * 	Admin and into the local store;</li>
 * </ul>
 * and starts the {@link ConnectorRegistry}. The Karaf commands (<code>acn:*</code>) find these services by type.
 * No Declarative Services, as in SMEasy.
 */
public final class PontisActivator implements BundleActivator
{
	private static final Logger log = LoggerFactory.getLogger(PontisActivator.class);

	private final List<ServiceRegistration<?>> registrations = new ArrayList<>();
	private ConnectorRegistry connectors;
	private ProfileTransports transports;
	private HttpConnector http;
	private SyncService sync;
	private InboundService inbound;
	private TokenService tokens;
	private PontisNode node;
	private ExecutorService pairingExecutor;
	private OsgiDefaultCamelContext camel;

	@Override
	public void start(BundleContext context)
	{
		log.info("Pontis {} starting", version());

		connectors = new ConnectorRegistry();
		connectors.open(context);

		LocalSecretStore store = new LocalSecretStore();
		registrations.add(context.registerService(new String[]{ManagedService.class.getName(), LocalSecretStore.class.getName()}, store, pid(LocalSecretStore.PID)));

		node = new PontisNode(store, connectors, versions(context));
		// transports of the profile queues offered by other bundles (kafka, D-127)
		transports = new ProfileTransports();
		node.setTransports(transports);
		transports.open(context);
		pairingExecutor = Executors.newSingleThreadExecutor(runnable -> new Thread(runnable, "pontis-pairing"));

		PontisConfigService configService = new PontisConfigService();
		configService.addListener(config -> openStore(store, config));
		configService.addListener(node);

		// built-in http connector (D-82, D-97); keystore passwords from the local store
		http = new HttpConnector(version(), () -> keystoreDir(configService.getConfig()), alias -> store.isOpen() && store.contains(alias) ? store.resolve(alias).toCharArray() : null, Clock.systemUTC());
        connectors.add(http);

		// built-in tmf connector (D-82): TMF conventions on the transport of the http connector
		connectors.add(new TmfConnector(http, version()));

		PairingService pairing = new PairingService(configService::getConfig, store, keys -> writeConfig(context, keys),
				PairingService.smeasyTransport(Duration.ofSeconds(10)), pairingExecutor, () -> PontisListener.serverCertificate(configService.getConfig(), store), Clock.systemUTC());

		camel = new OsgiDefaultCamelContext(context);
		camel.getCamelContextExtension().setName("pontis");
		camel.start();

		// one engine for the analysis and the runtime (D-28); transform.timeout is read at each run
		TransformEngine engine = new TransformEngine(() -> transformTimeout(configService.getConfig()));
		node.setTransformEngine(engine);

        Management api = new Management(configService::getConfig, pairing, store, node, () -> pinned(configService.getConfig()),
				new TransformAnalyzer(engine), context.getBundle().getVersion().toString());

        // clients and tokens of the node (D-102): registry in memory, emptied by a restart
		Clients clients = new Clients(configService::getConfig, node::agentConfig, store);
		tokens = new TokenService(() -> lifetime(configService.getConfig(), PontisConfig.AUTH_TOKEN_LIFETIME, "900"),
				() -> lifetime(configService.getConfig(), PontisConfig.AUTH_REFRESH_TOKEN_LIFETIME, "86400"), clients::fingerprint, Clock.systemUTC());
		api.setTokens(tokens);

        sync = new SyncService(configService::getConfig, node::agentConfig, node::executor, api);

        AuthProcess auth = new AuthProcess(clients, tokens);
		// TMF hub subscriptions (D-113, D-115): local state with the SHA-256 of the hub tokens
		HubStore hubStore = new HubStore(Path.of(System.getProperty("karaf.data", "data"), "pontis", "hub"));

        try
		{
			hubStore.open();
			node.setHubStore(hubStore);
		}
		catch (PlatformException e)
		{
			log.error("Hub store not opened, no TMF hub subscription: {}", e.getMessage());
		}

		InboundAuthenticator authenticator = new InboundAuthenticator(clients, tokens, hubStore::check);

        // dedup and ordering of the inbound messages (D-103): local, persistent, never a secret
		InboundStore inboundStore = new InboundStore(Path.of(System.getProperty("karaf.data", "data"), "pontis", "inbound"), () -> inboundRetention(configService.getConfig()), Clock.systemUTC());

		try
		{
			log.info("Inbound store: {} entries", inboundStore.open());
		}
		catch (PlatformException e)
		{
			log.error("Inbound store not opened: {}", e.getMessage());
		}
		inbound = new InboundService(configService::getConfig, node::agentConfig, node::platformClient, authenticator, clients, engine, inboundStore, Clock.systemUTC());

		// polling of the inbound messages (D-117): watermarks only, never a secret
		PollStore pollStore = new PollStore(Path.of(System.getProperty("karaf.data", "data"), "pontis", "poll"));

		try
		{
			log.info("Poll store: {} watermarks", pollStore.open());
			node.setPolling(pollStore, inbound::deliver);
		}
		catch (PlatformException e)
		{
			log.error("Poll store not opened, no polling: {}", e.getMessage());
		}

		node.setListener(new PontisListener(camel, api, List.of(
				new PontisListener.Endpoint(SyncService::prefix, SyncService.ROUTE_ID, sync::handle),
				new PontisListener.Endpoint(c -> AuthProcess.PREFIX, AuthProcess.ROUTE_ID, auth::handle),
				new PontisListener.Endpoint(c -> InboundService.PREFIX, InboundService.ROUTE_ID, inbound::handle))));
		registrations.add(context.registerService(TokenService.class, tokens, null));
		registrations.add(context.registerService(InboundAuthenticator.class, authenticator, null));
		node.setCamel(camel);

		registrations.add(context.registerService(PontisNode.class, node, null));
		// the http transport for the connector bundles built on it (D-122)
		Hashtable<String, Object> httpProperties = new Hashtable<>();
		httpProperties.put(PontisConnector.SERVICE_PROPERTY, HttpConnector.NAME);
		registrations.add(context.registerService(PontisConnector.class, http, httpProperties));
		registrations.add(context.registerService(PairingService.class, pairing, null));
		registrations.add(context.registerService(new String[]{ManagedService.class.getName(), PontisConfigService.class.getName()}, configService, pid(PontisConfig.PID)));
	}

	@Override
	public void stop(BundleContext context)
	{
		for (ServiceRegistration<?> registration : registrations)
		{
			registration.unregister();
		}

		registrations.clear();

		if (node != null) node.stop();
		if (camel != null) camel.stop();

		camel = null;
		if (pairingExecutor != null) pairingExecutor.shutdownNow();

		node = null;
		if (http != null) http.close();
		if (sync != null) sync.close();
		if (inbound != null) inbound.close();

		http = null;

		if (transports != null) transports.close();
		if (connectors != null) connectors.close();

		connectors = null;

		log.info("Pontis stopped");
	}

	private static Hashtable<String, Object> pid(String pid)
	{
		Hashtable<String, Object> properties = new Hashtable<>();
		properties.put(Constants.SERVICE_PID, pid);

		return properties;
	}

	/**
	 * Write keys of <code>etc/com.acn.pontis.cfg</code> through Config Admin (the file is written back by Karaf); a
	 * <code>null</code> value removes the key.
	 */
	private static void writeConfig(BundleContext context, Map<String, String> keys)
	{
		ServiceReference<ConfigurationAdmin> reference = context.getServiceReference(ConfigurationAdmin.class);
		if (reference == null) throw new IllegalStateException("Config Admin not available");

		try
		{
			ConfigurationAdmin admin = context.getService(reference);
			Configuration configuration = admin.getConfiguration(PontisConfig.PID, null);
			Dictionary<String, Object> properties = configuration.getProperties();
			if (properties == null) properties = new Hashtable<>();

			for (Map.Entry<String, String> key : keys.entrySet())
			{
				if (key.getValue() == null) properties.remove(key.getKey());
				else properties.put(key.getKey(), key.getValue());
			}

			configuration.update(properties);
		}
		catch (IOException e)
		{
			throw new IllegalStateException("Configuration " + PontisConfig.PID + " cannot be written: " + e.getMessage(), e);
		}
		finally
		{
			context.ungetService(reference);
		}
	}

	private static Path keystoreDir(PontisConfig config)
	{
		Path path = Path.of(config != null ? config.get(PontisConfig.KEYSTORE_DIR, "etc/keystores") : "etc/keystores");
		return path.isAbsolute() ? path : Path.of(System.getProperty("karaf.base", ".")).resolve(path).normalize();
	}

	private static Duration transformTimeout(PontisConfig config)
	{
		return Duration.ofMillis(config == null ? 5000 : config.getMillis(PontisConfig.TRANSFORM_TIMEOUT, "5", TimeUnit.SECONDS));
	}

	private static Duration inboundRetention(PontisConfig config)
	{
		return Duration.ofMillis(config == null ? TimeUnit.HOURS.toMillis(168) : config.getMillis(PontisConfig.INBOUND_RETENTION, "168", TimeUnit.HOURS));
	}

	private static Duration lifetime(PontisConfig config, String key, String seconds)
	{
		return Duration.ofMillis(config == null ? Long.parseLong(seconds) * 1000 : config.getMillis(key, seconds, TimeUnit.SECONDS));
	}

	private static X509Certificate pinned(PontisConfig config)
	{
		try
		{
			return config != null ? PontisListener.pinnedCertificate(config) : null;
		}
		catch (RuntimeException e)
		{
			log.error("Certificate of the paired instance not readable: {}", e.getMessage());
			return null;
		}
	}

	private static Map<String, String> versions(BundleContext context)
	{
		Map<String, String> versions = new LinkedHashMap<>();
		versions.put("pontis", context.getBundle().getVersion().toString());

		for (Bundle bundle : context.getBundles())
		{
			String name = bundle.getSymbolicName();
			if (name != null && name.contains("smeasy") && name.endsWith("core")) versions.put("smeasy", bundle.getVersion().toString());
		}

		versions.put("karaf", System.getProperty("karaf.version", "unknown"));
		versions.put("java", System.getProperty("java.version"));

        return versions;
	}

	private static void openStore(LocalSecretStore store, PontisConfig config)
	{
		Path file = Paths.get(config.get(PontisConfig.SECRETS_FILE, "etc/" + LocalSecretStore.PID + ".cfg"));
		if (!file.isAbsolute()) file = Paths.get(System.getProperty("karaf.base", ".")).resolve(file);

		String key = System.getenv(config.get(PontisConfig.SECRETS_MASTER_KEY_ENV, "ACN_SECRETS_KEY"));
		store.configure(file.normalize(), key != null ? key.toCharArray() : null);
	}

	/**
	 * Get the version of Pontis written by the build (<code>com/acn/pontis/version.properties</code>).
	 *
	 * @return version and build time, <code>unknown</code> when the file is missing
	 */
	public static String version()
	{
		Properties properties = new Properties();

		try (InputStream in = PontisActivator.class.getResourceAsStream("/com/acn/pontis/version.properties"))
		{
			if (in == null) return "unknown";
			properties.load(in);
		}
		catch (IOException e)
		{
			return "unknown";
		}

		return properties.getProperty("version", "unknown") + " (built " + properties.getProperty("built", "?") + ")";
	}
}

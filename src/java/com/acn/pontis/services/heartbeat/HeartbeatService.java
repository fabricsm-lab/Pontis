package com.acn.pontis.services.heartbeat;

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

import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.ConfigService;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.acn.pontis.services.platform.PlatformClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Heartbeat of the node (route <code>heartbeat</code>, D-26, D-31; <code>API.md</code> 1.3). Every
 * <code>heartbeat.interval</code>, on one thread:
 * <ol>
 * 	<li>publishes the connector catalog (1.5) when it changed since the last publication (start, connector feature
 * 	installed or removed);</li>
 * 	<li>sends the state of the node and of its profiles, never a secret value: aliases and versions of the secrets,
 * 	references that do not resolve;</li>
 * 	<li>when the configuration version of the answer differs from the loaded one, reloads the configuration for that
 * 	version and sends the heartbeat again at once, so the console sees the new state.</li>
 * </ol>
 * The start-up load is the first heartbeat: the node has no version yet, so the first answer starts the load. The
 * same sequence serves <code>/pontis/refresh-config</code> ({@link #refresh()}).
 */
public final class HeartbeatService implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(HeartbeatService.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private final PlatformClient client;
	private final ConfigService config;
	private final LocalSecretStore store;
	private final SecretResolver resolver;
	private final Supplier<List<ConnectorDescriptor>> catalog;
	private final Map<String, String> versions;
	private final String host;
	private final long intervalMillis;
	private final Instant startedAt = Instant.now();
	private final AtomicBoolean catalogPending = new AtomicBoolean(true);

	private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable ->
	{
		Thread thread = new Thread(runnable, "pontis-heartbeat");
		thread.setDaemon(true);
		return thread;
	});

	private volatile String lastFailure = "no heartbeat yet";

	/**
	 * Create the heartbeat.
	 *
	 * @param client         CIF client
	 * @param config         configuration cache
	 * @param store          local secrets store (aliases and versions only)
	 * @param catalog        connectors deployed on the node
	 * @param versions       versions of the node: <code>pontis</code>, <code>smeasy</code>, <code>karaf</code>,
	 *                       <code>java</code>
	 * @param host           host name
	 * @param intervalMillis heartbeat interval
	 */
	public HeartbeatService(PlatformClient client, ConfigService config, LocalSecretStore store, Supplier<List<ConnectorDescriptor>> catalog,
							Map<String, String> versions, String host, long intervalMillis)
	{
		this.client = client;
		this.config = config;
		this.store = store;
		this.resolver = new SecretResolver(store);
		this.catalog = catalog;
		this.versions = Map.copyOf(versions);
		this.host = host;
		this.intervalMillis = intervalMillis;
	}

	/**
	 * Start the heartbeat: the first one at once, then every interval.
	 */
	public void start()
	{
		executor.scheduleWithFixedDelay(this::safeBeat, 0, intervalMillis, TimeUnit.MILLISECONDS);
		log.info("Heartbeat started, every {} s", intervalMillis / 1000);
	}

	/**
	 * Mark the catalog as changed: it is published before the next heartbeat.
	 */
	public void catalogChanged()
	{
		catalogPending.set(true);
		executor.execute(this::safeBeat);
	}

	/**
	 * Send one heartbeat, publishing the catalog before when needed and reloading the configuration after when CIF
	 * has another version.
	 *
	 * @return answer of CIF to the last heartbeat sent
	 * @throws PlatformException when CIF refuses the call or cannot be reached
	 */
	public synchronized PlatformClient.HeartbeatAnswer beat()
	{
		if (catalogPending.getAndSet(false))
		{
			try
			{
				PlatformClient.CatalogAnswer answer = client.catalog(catalog.get());
				log.info("Connector catalog published: {} connectors, {} properties", answer.connectors(), answer.properties());
			}
			catch (PlatformException e)
			{
				catalogPending.set(true);
				throw e;
			}
		}

		PlatformClient.HeartbeatAnswer answer = client.heartbeat(body());
		String version = answer.configVersion();

		if (version != null && !version.equals(config.current().version()))
		{
			log.info("Configuration version {} in CIF, {} loaded: refresh", version, config.current().version());
			try
			{
				config.refresh(version);
			}
			catch (PlatformException e)
			{
				// kept in the configuration cache and reported by the heartbeat below
			}

			answer = client.heartbeat(body());
		}

		return answer;
	}

	/**
	 * Reload the configuration (<code>/pontis/refresh-config</code>, D-32): heartbeat to learn the current version,
	 * load for that version, heartbeat to report the new state. The whole configuration of the agent is loaded, whatever
	 * profiles were named (D-89).
	 *
	 * @return new snapshot
	 * @throws PlatformException when CIF cannot be reached or the load fails (the previous configuration stays)
	 */
	public synchronized AgentConfig refresh()
	{
		PlatformClient.HeartbeatAnswer answer = client.heartbeat(body());
		AgentConfig loaded = config.refresh(answer.configVersion());

		try
		{
			client.heartbeat(body());
		}
		catch (PlatformException e)
		{
			log.warn("Heartbeat after refresh failed: {}", e.getMessage());
		}
		return loaded;
	}

	/**
	 * Build the body of the heartbeat (without <code>agent</code> and <code>nodeId</code>, set by the client).
	 *
	 * @return body
	 */
	public ObjectNode body()
	{
		AgentConfig current = config.current();

		ObjectNode body = MAPPER.createObjectNode();
		body.put("host", host);
		ObjectNode versionNode = body.putObject("versions");
		versions.forEach(versionNode::put);
		body.putArray("contractVersions").add(Envelope.CONTRACT_VERSION);
		body.put("startedAt", startedAt.toString());
		body.putNull("lastPoll");
		body.put("lastRefresh", config.lastRefresh() != null ? config.lastRefresh().toString() : null);
		body.put("heartbeatInterval", intervalMillis / 1000);
		body.put("configVersion", current.version());

		String lastError = config.lastError();
		body.put("status", lastError != null || !current.errors().isEmpty() ? "degraded" : "up");
		body.put("lastError", lastError);
		body.putArray("expiringCertificates");

		ArrayNode profiles = body.putArray("profiles");
		for (String interfaceId : current.interfaceIds())
		{
			ObjectNode node = profiles.addObject();
			node.put("profile", interfaceId);

			AgentConfig.Profile profile = current.profile(interfaceId);
			if (profile == null)
			{
				node.put("state", "error");
				node.put("settingsError", current.errors().get(interfaceId));
				continue;
			}

			List<String> missing = resolver.missing(profile.secretReferences());
			node.put("state", profile.paused() ? "paused" : missing.isEmpty() ? "active" : "secret_missing");
			node.put("configVersion", String.valueOf(profile.version()));
			node.put("settingsVersion", profile.connector().settingsVersion());
			node.putNull("settingsError");

			ArrayNode missingNode = node.putArray("missingSecrets");
			missing.forEach(missingNode::add);

			ArrayNode secrets = node.putArray("secrets");
			for (String reference : profile.secretReferences())
			{
				LocalSecretStore.Entry entry = store.entry(SecretResolver.alias(reference));
				if (entry != null) secrets.addObject().put("alias", entry.alias()).put("version", entry.version());
			}

			// traffic state of the profile comes with the profile routes (M3)
			node.put("queueDepth", 0);
			node.put("dlqCount", 0);
			node.putNull("lastSuccess");
			node.putNull("lastFailure");
		}

		return body;
	}

	private void safeBeat()
	{
		try
		{
			beat();
			if (lastFailure != null && !lastFailure.startsWith("no heartbeat")) log.info("Heartbeat to CIF works again");
			lastFailure = null;
		}
		catch (PlatformException e)
		{
			// logged once per kind of failure, not at every interval
			String failure = e.getCode().code() + " " + e.getMessage();
			if (!failure.equals(lastFailure)) log.warn("Heartbeat to CIF failed: {}", failure);
			lastFailure = failure;
		}
		catch (RuntimeException e)
		{
			log.error("Heartbeat failed: {}", e.getClass().getName());
		}
	}

	/**
	 * Tell whether the last heartbeat reached CIF.
	 *
	 * @return <code>true</code> after a successful heartbeat, until a failed one
	 */
	public boolean isUp()
	{
		return lastFailure == null;
	}

	/**
	 * Stop the heartbeat.
	 */
	@Override
	public void close()
	{
		executor.shutdownNow();
	}
}

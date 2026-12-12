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

import com.acn.pontis.api.connector.ConnectorCall;
import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.acn.pontis.api.control.Management;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.channels.ecc.EccPoller;
import com.acn.pontis.channels.ecc.EccService;
import com.acn.pontis.channels.ecc.IdempotencyStore;
import com.acn.pontis.channels.listener.PontisListener;
import com.acn.pontis.channels.outbound.MessageExecutor;
import com.acn.pontis.channels.outbound.OutboundExecutor;
import com.acn.pontis.channels.queue.BrokerConnection;
import com.acn.pontis.channels.queue.DeadLetters;
import com.acn.pontis.channels.queue.JmsProfileGateway;
import com.acn.pontis.channels.queue.ProfileProcessor;
import com.acn.pontis.channels.queue.ProfileRoutes;
import com.acn.pontis.channels.queue.ProfileTransports;
import com.acn.pontis.runtime.config.ConfigLoader;
import com.acn.pontis.runtime.config.ConfigService;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.config.PontisConfigService;
import com.acn.pontis.runtime.connector.ConnectorRegistry;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.acn.pontis.runtime.transform.TransformEngine;
import com.acn.pontis.services.heartbeat.HeartbeatService;
import com.acn.pontis.services.hub.HubService;
import com.acn.pontis.services.hub.HubStore;
import com.acn.pontis.services.poll.PollService;
import com.acn.pontis.services.poll.PollStore;
import com.acn.pontis.services.platform.PlatformClient;
import com.acn.pontis.services.platform.ServiceNowService;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Services of the node, started for each accepted configuration once the local store is open: the HTTPS listener (also
 * on an unpaired node, which must accept the pairing) and, on a paired node whose credentials are in the local store,
 * the SMEasy connection to the instance, the CIF client, the configuration cache and the heartbeat (which publishes the
 * catalog and loads the configuration). Restarted when the configuration changes, when the local store changes while
 * they are stopped (a credential set after the start), and stopped with the bundle.
 * <p>
 * State shown by <code>acn:config-info</code>: <code>unpaired</code>, <code>locked</code> (master key missing),
 * <code>credentials missing</code>, <code>running</code>.
 */
public final class PontisNode implements PontisConfigService.Listener, Management.Node
{
	private static final Logger log = LoggerFactory.getLogger(PontisNode.class);
	/** Wait after a change of the connector catalog before the reload (several bundles start together). */
	private static final long CATALOG_RELOAD_DELAY_MS = 2000;

	private final LocalSecretStore store;
	private final ConnectorRegistry connectors;
	private final Map<String, String> versions;
	private final AtomicBoolean catalogReload = new AtomicBoolean();

	private volatile PontisConfig config;
	private volatile ServiceNowService service;
	private ConfigService configService;
	private HeartbeatService heartbeat;
	private volatile HubService hub;
	private HubStore hubStore;
	private volatile PollService inboundPoller;
	private PollStore pollStore;
	private PollService.Delivery pollDelivery;
	private PontisListener listener;
	private CamelContext camel;
	private BrokerConnection broker;
	private ProfileRoutes profileRoutes;
	private ProfileTransports transports;
	private EccPoller poller;
	private volatile DeadLetters deadLetters;
	private ProducerTemplate producer;
	private volatile String channelState = "stopped";
	private MessageExecutor executor = NOT_AVAILABLE;
	private int brokerPasswordVersion = -1;
	private TransformEngine engine;
	private volatile String state = "starting";
	private volatile String listenerState = "stopped";

	/**
	 * Create the node.
	 *
	 * @param store      local secrets store
	 * @param connectors connector registry
	 * @param versions   versions reported by the heartbeat
	 */
	public PontisNode(LocalSecretStore store, ConnectorRegistry connectors, Map<String, String> versions)
	{
		this.store = store;
		this.connectors = connectors;
		this.versions = Map.copyOf(versions);

		connectors.addListener(this::catalogChanged);
		store.addListener(this::storeChanged);
	}

	/**
	 * Set the transports of the profile queues other than the broker of the node (D-127).
	 *
	 * @param transports transports
	 */
	public synchronized void setTransports(ProfileTransports transports)
	{
		this.transports = transports;
	}

	/**
	 * Settings of the transports of the profile queues: the <code>kafka.*</code> keys of the configuration, the
	 * password of the local store and the trusted certificates of <code>kafka.trustCertificate</code>. Built at each
	 * use, never logged.
	 *
	 * @return settings
	 */
	Map<String, String> transportSettings()
	{
		Map<String, String> settings = new HashMap<>();
		PontisConfig current = config;
		if (current == null) return settings;
		for (String key : List.of(PontisConfig.KAFKA_BOOTSTRAP_SERVERS, PontisConfig.KAFKA_SECURITY, PontisConfig.KAFKA_SASL_MECHANISM,
				PontisConfig.KAFKA_USERNAME))
		{
			String value = current.get(key);
			if (value != null) settings.put(key, value);
		}
		if (store.isOpen() && store.contains(PontisConfig.KAFKA_PASSWORD)) settings.put(PontisConfig.KAFKA_PASSWORD, store.resolve(PontisConfig.KAFKA_PASSWORD));
		String trust = current.get(PontisConfig.KAFKA_TRUST_CERTIFICATE);
		if (trust != null)
		{
			Path file = Path.of(System.getProperty("karaf.etc", "etc")).resolve(trust);
			try
			{
				settings.put(PontisConfig.KAFKA_TRUST_CERTIFICATE, Files.readString(file, StandardCharsets.US_ASCII));
			}
			catch (IOException e)
			{
				log.error("{} not read: {}", PontisConfig.KAFKA_TRUST_CERTIFICATE, file);
			}
		}
		return settings;
	}

	/**
	 * Set the HTTPS listener, started with each configuration.
	 *
	 * @param listener listener
	 */
	public synchronized void setListener(PontisListener listener)
	{
		this.listener = listener;
	}

	/**
	 * Executor of the outbound messages until the transformations and the connectors run them (M3 steps 12, 13): each
	 * message gets a FAILED response, so CIF closes it.
	 */
	public static final MessageExecutor NOT_AVAILABLE = (profile, request) -> request.failed(new PlatformError(PlatformException.Code.CIF_500.code(),
			"connector", "outbound execution of profile " + profile.interfaceId() + " not available in this version", false));

	/**
	 * Set the local state of the TMF hub subscriptions; with it the node runs the hub manager (D-113).
	 *
	 * @param hubStore hub store, opened
	 */
	public synchronized void setHubStore(HubStore hubStore)
	{
		this.hubStore = hubStore;
	}

	/**
	 * Set the watermarks and the delivery of the polled inbound messages; with them the node polls (D-117).
	 *
	 * @param pollStore    watermarks, opened
	 * @param pollDelivery delivery of an item as inbound message
	 */
	public synchronized void setPolling(PollStore pollStore, PollService.Delivery pollDelivery)
	{
		this.pollStore = pollStore;
		this.pollDelivery = pollDelivery;
	}

	/**
	 * Get the polled messages and their watermark, for the console.
	 *
	 * @return state by <code>&lt;interface_id&gt;.&lt;message_id&gt;</code>, empty when the node does not poll
	 */
	public Map<String, String> pollStates()
	{
		PollService current = inboundPoller;
		return current != null ? current.state() : Map.of();
	}

	/**
	 * Get the subscriptions of the hub manager, for the console.
	 *
	 * @return subscription by profile, empty when the hub manager does not run
	 */
	public Map<String, String> hubSubscriptions()
	{
		HubService current = hub;
		return current != null ? current.subscriptions() : Map.of();
	}

	/**
	 * Set the transformation engine, whose compiled transformations are dropped at each configuration load; the
	 * outbound messages are then run by an {@link OutboundExecutor} unless another executor was set.
	 *
	 * @param engine engine
	 */
	public synchronized void setTransformEngine(TransformEngine engine)
	{
		this.engine = engine;
		if (executor == NOT_AVAILABLE) executor = new OutboundExecutor(connectors, new SecretResolver(store), engine, this::attachment);
	}

	/**
	 * Download an attachment through the connection of the node to its instance (D-67).
	 */
	private byte[] attachment(String sysId)
	{
		ServiceNowService current = service;
		if (current == null) throw new PlatformException(PlatformException.Code.CIF_503, "instance", "node not connected to its instance");
		return current.attachment(sysId);
	}

	@Override
	public AgentConfig configuration()
	{
		ConfigService current = configService;
		return current != null ? current.current() : null;
	}

	@Override
	public List<TestStep> test(AgentConfig.Profile profile, String healthPath)
	{
		MessageExecutor current;

		synchronized (this)
		{
			current = executor;
		}

		if (!(current instanceof OutboundExecutor)) throw new PlatformException(PlatformException.Code.CIF_503, "connector", "outbound execution not available");

        return ((OutboundExecutor) current).test(profile, healthPath);
	}

	private ConnectorCall instanceCall(AgentConfig.Profile profile)
	{
		return instanceCall(profile, "hub", "Hub", null);
	}

	private ConnectorCall instanceCall(AgentConfig.Profile profile, String correlationId, String messageType, String uri)
	{
		MessageExecutor current;

        synchronized (this)
		{
			current = executor;
		}

		if (!(current instanceof OutboundExecutor)) throw new PlatformException(PlatformException.Code.CIF_503, "connector", "outbound execution not available");

        return ((OutboundExecutor) current).instanceCall(profile, correlationId, messageType, uri);
	}

	@Override
	public List<ConnectorDescriptor> catalog()
	{
		return connectors.catalog();
	}

	/**
	 * Get the dead-letter queues of the profiles (management API 2.6).
	 *
	 * @return service
	 * @throws PlatformException CIF-503 while the asynchronous channel does not run
	 */
	@Override
	public DeadLetters deadLetters()
	{
		DeadLetters current = deadLetters;

        if (current == null) throw new PlatformException(PlatformException.Code.CIF_503, "channel", "asynchronous channel not running: " + channelState);

        return current;
	}

	/**
	 * Get the client of the CIF REST API of the node (inbound channel).
	 *
	 * @return client
	 * @throws PlatformException CIF-503 while the node is not connected to its instance
	 */
	public PlatformClient platformClient()
	{
		ServiceNowService connection = service;
		PontisConfig settings = config;

        if (connection == null || settings == null) throw new PlatformException(PlatformException.Code.CIF_503, "instance", "node not connected to its instance");

        return new PlatformClient(connection, settings.getAgent(), settings.getNodeId());
	}

	/**
	 * Set the executor of the outbound messages, used by the next start of the channel.
	 *
	 * @param executor executor
	 */
	public synchronized void setExecutor(MessageExecutor executor)
	{
		this.executor = executor;
	}

	/**
	 * Get the executor of the outbound messages (also used by the synchronous channel).
	 *
	 * @return executor, {@link #NOT_AVAILABLE} before the transformation engine is set
	 */
	public synchronized MessageExecutor executor()
	{
		return executor;
	}

	/**
	 * Set the Camel context of Pontis, which runs the asynchronous channel.
	 *
	 * @param camel Camel context, started
	 */
	public synchronized void setCamel(CamelContext camel)
	{
		this.camel = camel;
	}

	@Override
	public synchronized void configChanged(PontisConfig config)
	{
		this.config = config;

        restart();
	}

	private synchronized void storeChanged()
	{
		// a secret set after the start (keystore password, credential): start what is waiting for it, nothing else
		if (config == null) return;

		boolean listenerWaiting = listener != null && !listenerState.startsWith("running");
		boolean nodeWaiting = config.isPaired() && heartbeat == null;
		boolean channelWaiting = heartbeat != null && camel != null && broker == null;
		boolean brokerPasswordChanged = broker != null && brokerPasswordVersion != passwordVersion();

        if (listenerWaiting || nodeWaiting) restart();
        else if (channelWaiting || brokerPasswordChanged)
		{
			// new broker account (acn:broker-account): reconnect the channel only
			stopChannel();
			startChannel(client(config));
		}
	}

	private synchronized void catalogChanged()
	{
		if (heartbeat != null) heartbeat.catalogChanged();

		// a connector bundle started after the load (or stopped): reload the profiles that depend on it
		ConfigService current = configService;
		if (current == null || current.lastRefresh() == null || !dependsOnCatalog(current.current())) return;
		if (!catalogReload.compareAndSet(false, true)) return;

		CompletableFuture.delayedExecutor(CATALOG_RELOAD_DELAY_MS, TimeUnit.MILLISECONDS).execute(() ->
		{
			catalogReload.set(false);
			try
			{
				AgentConfig loaded = refresh();
				log.info("Connector catalog changed: configuration reloaded ({} profiles, {} in error)", loaded.profiles().size(), loaded.errors().size());
			}
			catch (IllegalStateException e)
			{
				// node stopped meanwhile: the next start loads the configuration
				log.debug("Connector catalog changed while the node is not running");
			}
			catch (RuntimeException e)
			{
				log.warn("Connector catalog changed: configuration not reloaded: {}", Masking.mask(String.valueOf(e.getMessage())));
			}
		});
	}

	/**
	 * Tell whether a snapshot depends on the connector catalog: a profile left out because its connector was not
	 * deployed, or a loaded profile whose connector is no longer deployed.
	 */
	private boolean dependsOnCatalog(AgentConfig snapshot)
	{
		for (String error : snapshot.errors().values())
		{
			if (error != null && error.contains(ConfigLoader.NOT_DEPLOYED)) return true;
		}
		for (AgentConfig.Profile profile : snapshot.profiles().values())
		{
			if (profile.connector() != null && connectors.get(profile.connector().connector()) == null) return true;
		}
		return false;
	}

	private void restart()
	{
		stop();

		if (!store.isOpen())
		{
			state = "locked";
			return;
		}

		if (listener != null)
		{
			try
			{
				listener.start(config, store);
				listenerState = "running on port " + config.getInt(PontisConfig.LISTEN_PORT, 4569);
			}
			catch (PlatformException e)
			{
				listenerState = "not started: " + e.getMessage();
				log.error("Listener not started: {}", e.getMessage());
			}
		}

		if (!config.isPaired())
		{
			state = "unpaired";
			log.info("Node not paired with an instance: generate a pairing code with acn:pairing-code --instance <url>");
			return;
		}

		try
		{
			service = ServiceNowService.connect(config, new SecretResolver(store));
		}
		catch (PlatformException e)
		{
			state = "credentials missing";
			log.error("Connection to {} not started: {} (acn:secret-check)", config.get(PontisConfig.SN_INSTANCE_URL), e.getMessage());

            return;
		}

		String agent = config.getAgent();
		PlatformClient client = client(config);
		configService = new ConfigService(new ConfigLoader(service, agent, name -> connectors.get(name) != null), agent);

        TransformEngine transforms = engine;
        if (transforms != null) configService.addListener(snapshot -> transforms.clear());

        if (hubStore != null)
		{
			hub = new HubService(() -> config, connectors::get, this::instanceCall, client::hubSubscription, hubStore, Clock.systemUTC());
			configService.addListener(hub);
		}

		if (pollStore != null && pollDelivery != null)
		{
			inboundPoller = new PollService(connectors::get, (profile, uri) -> instanceCall(profile, "poll", "GetEntryList", uri), pollDelivery, pollStore, Clock.systemUTC());
			configService.addListener(inboundPoller);
		}

		heartbeat = new HeartbeatService(client, configService, store, connectors::catalog, versions, host(config),
				config.getMillis(PontisConfig.HEARTBEAT_INTERVAL, "60", TimeUnit.SECONDS));
		heartbeat.start();

		state = "running";
		log.info("Node {} of agent {} connected to {}", config.getNodeId(), agent, config.get(PontisConfig.SN_INSTANCE_URL));

		if (camel != null) startChannel(client);
	}

	private PlatformClient client(PontisConfig config)
	{
		return new PlatformClient(service, config.getAgent(), config.getNodeId());
	}

	/**
	 * Start the asynchronous channel: broker connection, idempotency store, profile routes, <code>ecc-poll</code>.
	 * Without the password of the broker account the node runs (heartbeat, configuration) and the channel waits.
	 */
	private void startChannel(PlatformClient client)
	{
		try
		{
			broker = BrokerConnection.open(camel, config, new SecretResolver(store));
			brokerPasswordVersion = passwordVersion();
		}
		catch (PlatformException e)
		{
			channelState = "waiting: " + e.getMessage() + " (acn:broker-account)";
			log.error("Asynchronous channel not started: {} (acn:broker-account)", e.getMessage());
			return;
		}

		try
		{
			IdempotencyStore idempotency = new IdempotencyStore(Path.of(System.getProperty("karaf.data", "data"), "pontis", "idempotency"), store, Clock.systemUTC());
			idempotency.open();

			String transport = config.get(PontisConfig.TRANSPORT_DEFAULT, "activemq");
			producer = camel.createProducerTemplate();

			ConfigService current = configService;
			EccService ecc = new EccService(client, current::current, idempotency, new JmsProfileGateway(producer, transport, transports, this::transportSettings),
					new EccService.Settings(config.getInt(PontisConfig.ECC_POLL_BATCH_SIZE, 50), config.getInt(PontisConfig.ECC_POLL_MAX_IN_FLIGHT, 500),
							Duration.ofMillis(config.getMillis(PontisConfig.ECC_CLAIM_LEASE, "300", TimeUnit.SECONDS)),
							Duration.ofMillis(config.getMillis(PontisConfig.IDEMPOTENCY_RETENTION, "168", TimeUnit.HOURS))), Clock.systemUTC());

			profileRoutes = new ProfileRoutes(camel, new ProfileProcessor(idempotency, executor), ecc::complete, transport, transports,
					this::transportSettings);

            ProfileRoutes routes = profileRoutes;
			current.addListener(routes::apply);

            if (current.lastRefresh() != null) routes.apply(current.current());

			deadLetters = new DeadLetters(broker.factory(), idempotency, current::current);
			poller = new EccPoller(camel, ecc, () -> current.lastRefresh() != null);
			poller.start(config.getMillis(PontisConfig.ECC_POLL_INTERVAL, "2000", TimeUnit.MILLISECONDS));
			channelState = "running";
		}
		catch (PlatformException e)
		{
			channelState = "not started: " + e.getMessage();
			log.error("Asynchronous channel not started: {}", e.getMessage());
			stopChannel();
		}
	}

	private int passwordVersion()
	{
		LocalSecretStore.Entry entry = store.entry(PontisConfig.JMS_PASSWORD);
		return entry != null ? entry.version() : 0;
	}

	private void stopChannel()
	{
		deadLetters = null;

		if (poller != null) poller.close();

		if (camel != null && profileRoutes != null)
		{
			// calls in progress end before the routes stop (no second external call after a restart or an upgrade)
			AgentConfig loaded = configService != null ? configService.current() : null;
			long seconds = ProfileRoutes.shutdownTimeout(loaded != null ? loaded.profiles().values() : List.of());
			camel.getShutdownStrategy().setTimeout(seconds);
			log.info("Channel stopping: calls in progress have up to {} s to end", seconds);
		}

		if (profileRoutes != null) profileRoutes.close();

        if (producer != null)
		{
			try
			{
				producer.stop();
			}
			catch (Exception e)
			{
				log.warn("Producer not stopped: {}", e.getMessage());
			}
		}

		if (broker != null) broker.close();

        poller = null;
		profileRoutes = null;
		producer = null;
		broker = null;

        if (!channelState.startsWith("waiting") && !channelState.startsWith("not started")) channelState = "stopped";
	}

	/**
	 * Stop the services of the node.
	 */
	public synchronized void stop()
	{
		stopChannel();

		channelState = "stopped";

        if (heartbeat != null) heartbeat.close();

        if (hub != null) hub.close();
		hub = null;

        if (inboundPoller != null) inboundPoller.close();
		inboundPoller = null;

        if (service != null) service.close();
		if (listener != null) listener.close();

        listenerState = "stopped";
		heartbeat = null;
		service = null;
		configService = null;
		state = "stopped";
	}

	/**
	 * Get the state of the node.
	 *
	 * @return <code>unpaired</code>, <code>locked</code>, <code>credentials missing</code>, <code>running</code> or
	 * <code>stopped</code>
	 */
	public String state()
	{
		return state;
	}

	/**
	 * Get the state of the listener.
	 *
	 * @return <code>running on port n</code>, <code>stopped</code> or <code>not started: reason</code>
	 */
	public String listenerState()
	{
		return listenerState;
	}

	/**
	 * Get the state of the asynchronous channel.
	 *
	 * @return <code>running</code>, <code>stopped</code>, <code>waiting: reason</code> or <code>not started: reason</code>
	 */
	public String channelState()
	{
		return channelState;
	}

	/**
	 * Get the state of the profile routes.
	 *
	 * @return profile → state, empty when the channel is not running
	 */
	public synchronized Map<String, String> profileStates()
	{
		return profileRoutes != null ? profileRoutes.states() : Map.of();
	}

	@Override
	public synchronized boolean isUp()
	{
		return heartbeat != null && heartbeat.isUp();
	}

	/**
	 * Get the current configuration snapshot.
	 *
	 * @return snapshot, <code>null</code> when the node is not running
	 */
	public synchronized AgentConfig agentConfig()
	{
		return configService != null ? configService.current() : null;
	}

	/**
	 * Get the configuration cache.
	 *
	 * @return cache, <code>null</code> when the node is not running
	 */
	public synchronized ConfigService configService()
	{
		return configService;
	}

	/**
	 * Reload the configuration from CIF (<code>/pontis/refresh-config</code>, <code>acn:config-refresh</code>).
	 *
	 * @return new snapshot
	 * @throws IllegalStateException when the node is not running
	 * @throws PlatformException          when CIF cannot be reached or the load fails
	 */
	@Override
	public AgentConfig refresh()
	{
		HeartbeatService current;

		synchronized (this)
		{
			current = heartbeat;
		}

		if (current == null) throw new IllegalStateException("Node not running: " + state);

        return current.refresh();
	}

	private static String host(PontisConfig config)
	{
		try
		{
			return InetAddress.getLocalHost().getCanonicalHostName();
		}
		catch (UnknownHostException e)
		{
			return config.getNodeId();
		}
	}
}

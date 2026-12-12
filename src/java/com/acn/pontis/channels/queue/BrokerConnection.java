package com.acn.pontis.channels.queue;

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

import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.SecretResolver;
import jakarta.jms.ConnectionFactory;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;
import org.apache.camel.CamelContext;
import org.apache.camel.Component;
import org.apache.camel.component.jms.JmsComponent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jms.connection.CachingConnectionFactory;

/**
 * Connection of the node to its broker (D-73, D-85): the Artemis broker embedded in the node by default
 * (<code>jms.broker.url</code> = <code>tcp://127.0.0.1:61616</code>), or an external one. Registers the Camel component
 * {@value #COMPONENT} used by the profile queues <code>cif.&lt;PROFILE&gt;</code> and their dead-letter queues.
 * The account is <code>jms.username</code> (default <code>pontis</code>, role <code>pontis</code>), its password the alias
 * <code>jms.password</code> of the local store (rule 2).
 */
public final class BrokerConnection implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(BrokerConnection.class);

	/** Name of the JMS component of Pontis in the Camel context. */
	public static final String COMPONENT = "pontis-jms";

	private final CamelContext camel;
	private final ActiveMQConnectionFactory factory;
	private final CachingConnectionFactory caching;

	private BrokerConnection(CamelContext camel, ActiveMQConnectionFactory factory, CachingConnectionFactory caching)
	{
		this.camel = camel;
		this.factory = factory;
		this.caching = caching;
	}

	/**
	 * Connect to the broker and register the component.
	 *
	 * @param camel    Camel context of Pontis
	 * @param config   configuration
	 * @param resolver secret resolver
	 * @return connection
	 * @throws PlatformException CIF-424 when the password of the account is missing in the local store
	 */
	public static BrokerConnection open(CamelContext camel, PontisConfig config, SecretResolver resolver)
	{
		String url = config.get(PontisConfig.JMS_BROKER_URL, "tcp://127.0.0.1:61616");
		String user = config.get(PontisConfig.JMS_USERNAME, "pontis");
		String password = resolver.credential(PontisConfig.JMS_PASSWORD, config.get(PontisConfig.JMS_PASSWORD));

		ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(url, user, password);
		CachingConnectionFactory caching = new CachingConnectionFactory(factory);
		caching.setSessionCacheSize(10);
		// the consumers of the profile routes are never cached: a cached consumer stays open at the broker after its
		// route is stopped or removed and takes messages that nobody reads until the connection closes
		caching.setCacheConsumers(false);

		JmsComponent component = new JmsComponent();
		component.setConnectionFactory(caching);
		camel.removeComponent(COMPONENT);
		camel.addComponent(COMPONENT, component);

		log.info("Broker {} as {}", url, user);
		return new BrokerConnection(camel, factory, caching);
	}

	/**
	 * Get the connection factory of the broker, for the operations outside the routes (dead-letter queues, D-106).
	 *
	 * @return connection factory, not cached
	 */
	public ConnectionFactory factory()
	{
		return factory;
	}

	/**
	 * Get the endpoint URI of a queue.
	 *
	 * @param queue queue name
	 * @return URI of the component
	 */
	public static String queue(String queue)
	{
		return COMPONENT + ":queue:" + queue;
	}

	/**
	 * Remove the component and close the connections.
	 */
	@Override
	public void close()
	{
		try
		{
			camel.removeEndpoints(COMPONENT + ":*");
			Component component = camel.removeComponent(COMPONENT);
			if (component != null) component.stop();
		}
		catch (Exception e)
		{
			log.warn("JMS component not removed: {}", e.getMessage());
		}
		caching.destroy();
		factory.close();
	}
}

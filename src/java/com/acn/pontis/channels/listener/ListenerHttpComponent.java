package com.acn.pontis.channels.listener;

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

import org.apache.camel.component.netty.http.HttpServerBootstrapFactory;
import org.apache.camel.component.netty.http.NettyHttpComponent;
import org.apache.camel.component.netty.http.NettyHttpConsumer;

/**
 * <code>netty-http</code> component of the listener: the consumers of one port share a bootstrap whose connections use
 * the {@link WantClientAuthInitializerFactory} pipeline. <code>netty-http</code> builds its own pipeline and ignores the
 * <code>serverInitializerFactory</code> option, hence this component. One instance is created at each start of the
 * listener and removed at its stop, so the port is released and the TLS settings are read again.
 */
public class ListenerHttpComponent extends NettyHttpComponent
{
	private HttpServerBootstrapFactory bootstrap;

	@Override
	protected synchronized HttpServerBootstrapFactory getOrCreateHttpNettyServerBootstrapFactory(NettyHttpConsumer consumer)
	{
		if (bootstrap == null)
		{
			bootstrap = new HttpServerBootstrapFactory(getMultiplexChannelHandler(consumer.getConfiguration().getPort()));
			bootstrap.init(getCamelContext(), consumer.getConfiguration(), new WantClientAuthInitializerFactory(consumer));
		}
		return bootstrap;
	}
}

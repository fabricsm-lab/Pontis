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

import io.netty.channel.Channel;
import io.netty.handler.ssl.SslHandler;
import org.apache.camel.component.netty.NettyConsumer;
import org.apache.camel.component.netty.ServerInitializerFactory;
import org.apache.camel.component.netty.http.HttpServerInitializerFactory;
import org.apache.camel.component.netty.http.NettyHttpConsumer;

/**
 * Pipeline of the listener connections: the one of <code>netty-http</code>, with client certificates <i>wanted</i>.
 * <code>netty-http</code> only knows <code>needClientAuth</code> and calls <code>setNeedClientAuth(false)</code> on each
 * engine, which also clears the <i>want</i> mode of the TLS parameters; the engine is set again here, before the
 * handshake. Used by the {@link ListenerHttpComponent}. A client without certificate still connects (external systems, M4); a client with a certificate must
 * present one the trust store accepts.
 */
public class WantClientAuthInitializerFactory extends HttpServerInitializerFactory
{
	/**
	 * Create the factory of one consumer.
	 *
	 * @param consumer consumer
	 */
	public WantClientAuthInitializerFactory(NettyHttpConsumer consumer)
	{
		super(consumer);
	}

	@Override
	public ServerInitializerFactory createPipelineFactory(NettyConsumer consumer)
	{
		return new WantClientAuthInitializerFactory((NettyHttpConsumer) consumer);
	}

	@Override
	protected void initChannel(Channel channel) throws Exception
	{
		super.initChannel(channel);

		SslHandler ssl = channel.pipeline().get(SslHandler.class);
		if (ssl != null) ssl.engine().setWantClientAuth(true);
	}
}

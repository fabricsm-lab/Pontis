package com.acn.pontis.connector.ldap;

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

import com.acn.pontis.api.connector.ConnectorException;

import javax.net.SocketFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;

/**
 * Socket factory of an ldaps:// connection trusting the certificate of the connector instance (PEM). JNDI names the
 * factory by its class and calls {@link #getDefault()}: the trust of the call is passed through the thread that opens
 * the connection, which happens synchronously in the constructor of the context.
 */
public class TrustSocketFactory extends SocketFactory
{
	private static final ThreadLocal<SSLContext> CURRENT = new ThreadLocal<>();

	private final SSLSocketFactory delegate;

	private TrustSocketFactory(SSLSocketFactory delegate)
	{
		this.delegate = delegate;
	}

	/**
	 * Called by JNDI.
	 *
	 * @return factory with the trust of the current call
	 */
	public static SocketFactory getDefault()
	{
		SSLContext context = CURRENT.get();
		return new TrustSocketFactory(context != null ? context.getSocketFactory() : (SSLSocketFactory) SSLSocketFactory.getDefault());
	}

	/**
	 * Set the trust of the connections opened by the current thread.
	 *
	 * @param context TLS context, <code>null</code> to clear it
	 */
	static void use(SSLContext context)
	{
		if (context == null) CURRENT.remove();
		else CURRENT.set(context);
	}

	/**
	 * TLS context trusting the certificates of a PEM text.
	 *
	 * @param pem certificates, PEM
	 * @return context
	 */
	static SSLContext context(String pem)
	{
		try
		{
			KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
			store.load(null, null);
			int index = 0;
			for (Certificate certificate : CertificateFactory.getInstance("X.509")
					.generateCertificates(new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII))))
			{
				store.setCertificateEntry("trust-" + index++, certificate);
			}
			if (index == 0) throw new ConnectorException("CIF-400", "configuration", "trust certificate holds no certificate", false);
			TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
			trust.init(store);
			SSLContext context = SSLContext.getInstance("TLS");
			context.init(null, trust.getTrustManagers(), null);
			return context;
		}
		catch (GeneralSecurityException | IOException e)
		{
			throw new ConnectorException("CIF-400", "configuration", "trust certificate cannot be read", false);
		}
	}

	@Override
	public Socket createSocket() throws IOException
	{
		return delegate.createSocket();
	}

	@Override
	public Socket createSocket(String host, int port) throws IOException
	{
		return delegate.createSocket(host, port);
	}

	@Override
	public Socket createSocket(String host, int port, InetAddress localHost, int localPort) throws IOException
	{
		return delegate.createSocket(host, port, localHost, localPort);
	}

	@Override
	public Socket createSocket(InetAddress host, int port) throws IOException
	{
		return delegate.createSocket(host, port);
	}

	@Override
	public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) throws IOException
	{
		return delegate.createSocket(address, port, localAddress, localPort);
	}
}

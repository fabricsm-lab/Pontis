package com.acn.pontis.connector.mail;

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

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;

/**
 * TLS of a mail server trusting the certificate of the connector instance (PEM).
 */
final class TrustSockets
{
	private TrustSockets()
	{
	}

	/**
	 * Socket factory trusting the certificates of a PEM text.
	 *
	 * @param pem certificates, PEM
	 * @return factory
	 */
	static SSLSocketFactory factory(String pem)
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
			return context.getSocketFactory();
		}
		catch (GeneralSecurityException | IOException e)
		{
			throw new ConnectorException("CIF-400", "configuration", "trust certificate cannot be read", false);
		}
	}
}

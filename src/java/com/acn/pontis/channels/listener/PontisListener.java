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

import com.acn.pontis.api.control.Management;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import org.apache.camel.CamelContext;
import org.apache.camel.Component;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.ChoiceDefinition;
import org.apache.camel.support.jsse.KeyManagersParameters;
import org.apache.camel.support.jsse.KeyStoreParameters;
import org.apache.camel.support.jsse.SSLContextParameters;
import org.apache.camel.support.jsse.SSLContextServerParameters;
import org.apache.camel.support.jsse.SecureSocketProtocolsParameters;
import org.apache.camel.support.jsse.TrustManagersParameters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * HTTPS listener of the node (D-92): one Camel <code>netty-http</code> consumer on <code>listen.address:listen.port</code>
 * under <code>listen.context</code>, route <code>mgmt-listener</code>, which passes each request whose path starts with
 * the prefix of an {@link Endpoint} to the route of that endpoint (<code>sync-receive</code>, <code>inbound-token</code>,
 * ...) and every other request to the {@link Management}.
 * <p>
 * TLS: server certificate from <code>ssl.keystore</code> (PKCS12, password <code>ssl.keystore.password</code> in the
 * local store); client certificates <i>wanted</i> ({@link ListenerHttpComponent}), not required, because the same port serves the external systems:
 * trusted are the client certificate of the paired instance (<code>keystore.dir/cif-instance.pem</code>, D-88) and the
 * entries of <code>ssl.truststore</code>. Each operation checks the certificate it needs. Request headers are never
 * sent back in the answer.
 */
public final class PontisListener implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(PontisListener.class);

	/** Route id of the listener. */
	public static final String ROUTE_ID = "mgmt-listener";

	/** Name of the TLS parameters in the Camel registry. */
	public static final String TLS_BEAN = "pontisTls";

	/** Alias of the password of the server keystore in the local store. */
	public static final String KEYSTORE_PASSWORD = "ssl.keystore.password";

	/** Alias of the password of the trust store in the local store. */
	public static final String TRUSTSTORE_PASSWORD = "ssl.truststore.password";

	/** Name of the netty-http component of the listener, created at each start and removed at each stop. */
	public static final String COMPONENT = "pontis-https";

	private static final String SSL_SESSION = "CamelNettySSLSession";

	private final CamelContext camel;
	/**
	 * Endpoint served by the listener on its own route.
	 *
	 * @param prefix  path prefix under <code>listen.context</code>, from the configuration
	 * @param routeId route id
	 * @param handler handler of the requests
	 */
	public record Endpoint(Function<PontisConfig, String> prefix, String routeId, Function<Management.Request, Management.Reply> handler)
	{
	}

	private final Management api;
	private final List<Endpoint> endpoints;
	private final List<String> routes = new ArrayList<>();
	private boolean started;

	/**
	 * Create the listener.
	 *
	 * @param camel Camel context of Pontis, started
	 * @param api   management API
	 * @param endpoints endpoints with their own route, checked in this order
	 */
	public PontisListener(CamelContext camel, Management api, List<Endpoint> endpoints)
	{
		this.camel = camel;
		this.api = api;
		this.endpoints = List.copyOf(endpoints);
	}

	/**
	 * Start the listener with the TLS settings of the configuration.
	 *
	 * @param config configuration
	 * @param store  local secrets store
	 * @throws PlatformException CIF-500 when the keystore cannot be read, CIF-424 when its password is missing
	 */
	public synchronized void start(PontisConfig config, LocalSecretStore store)
	{
		close();

		SSLContextParameters tls = tls(config, store);
		camel.getRegistry().bind(TLS_BEAN, tls);

		String context = config.getContext();
		List<String> prefixes = new ArrayList<>();
		for (Endpoint endpoint : endpoints)
		{
			prefixes.add(endpoint.prefix().apply(config));
		}
		// own component: a component keeps the bootstrap of its port, which must be released to start with new TLS settings
		camel.addComponent(COMPONENT, new ListenerHttpComponent());
		String uri = COMPONENT + ":https://" + config.get(PontisConfig.LISTEN_ADDRESS, "0.0.0.0") + ":"
				+ config.getInt(PontisConfig.LISTEN_PORT, 4569) + context
				+ "?matchOnUriPrefix=true&ssl=true&sslContextParameters=#" + TLS_BEAN + "&sslClientCertHeaders=true"
				// bodies are read raw: a form body is never decoded into headers (a malformed one, e.g. JSON sent as
				// application/x-www-form-urlencoded, closed the connection without an answer); on a consumer bridgeEndpoint
				// changes nothing else
				+ "&bridgeEndpoint=true&mapHttpMessageFormUrlEncodedBody=false"
				// largest body (inbound files, D-104); the netty default is 1 MB
				+ "&chunkedMaxContentLength=" + Math.max(1, config.getInt(PontisConfig.LISTEN_MAX_BODY_MB, 64)) * 1048576;

		try
		{
			camel.addRoutes(new RouteBuilder()
			{
				@Override
				public void configure()
				{
					ChoiceDefinition choice = from(uri).routeId(ROUTE_ID).choice();
					for (int i = 0; i < endpoints.size(); i++)
					{
						String prefix = prefixes.get(i);
						choice = choice.when(exchange -> request(exchange, context).path().startsWith(prefix)).to("direct:" + endpoints.get(i).routeId());
					}
					choice.otherwise().process(exchange -> answer(exchange, api.handle(request(exchange, context)))).end();

					for (Endpoint endpoint : endpoints)
					{
						from("direct:" + endpoint.routeId()).routeId(endpoint.routeId())
								.process(exchange -> answer(exchange, endpoint.handler().apply(request(exchange, context))));
					}
				}
			});
		}
		catch (Exception e)
		{
			camel.removeComponent(COMPONENT);
			throw new PlatformException(PlatformException.Code.CIF_500, "listener", "listener cannot start: " + e.getMessage(), e);
		}

		routes.clear();
		for (Endpoint endpoint : endpoints)
		{
			routes.add(endpoint.routeId());
		}
		started = true;
		log.info("Listener started on https://{}:{}{}", config.get(PontisConfig.LISTEN_ADDRESS, "0.0.0.0"),
				config.getInt(PontisConfig.LISTEN_PORT, 4569), context);
	}

	private static Management.Request request(Exchange exchange, String context)
	{
		Message in = exchange.getMessage();

		String uri = in.getHeader(Exchange.HTTP_URI, String.class);
		String path = uri != null ? uri : "/";
		int query = path.indexOf('?');
		String queryString = in.getHeader(Exchange.HTTP_QUERY, String.class);
		if (query >= 0)
		{
			if (queryString == null) queryString = path.substring(query + 1);
			path = path.substring(0, query);
		}
		if (path.startsWith(context)) path = path.substring(context.length());
		if (path.isEmpty()) path = "/";

		Map<String, String> headers = new LinkedHashMap<>();
		for (Map.Entry<String, Object> header : in.getHeaders().entrySet())
		{
			if (!header.getKey().startsWith("Camel") && header.getValue() instanceof String)
			{
				headers.put(header.getKey(), (String) header.getValue());
			}
		}

		return new Management.Request(in.getHeader(Exchange.HTTP_METHOD, String.class), path, headers, in.getBody(byte[].class),
				clientCertificate(in.getHeader(SSL_SESSION, SSLSession.class)), queryString);
	}

	private static void answer(Exchange exchange, Management.Reply reply)
	{
		Message in = exchange.getMessage();
		// never echo the request headers (Authorization ...)
		in.getHeaders().clear();
		in.setHeader(Exchange.HTTP_RESPONSE_CODE, reply.status());
		in.setHeader(Exchange.CONTENT_TYPE, "application/json");
		reply.headers().forEach(in::setHeader);
		in.setBody(reply.body());
	}

	private static X509Certificate clientCertificate(SSLSession session)
	{
		if (session == null) return null;
		try
		{
			Certificate[] chain = session.getPeerCertificates();
			return chain.length > 0 && chain[0] instanceof X509Certificate ? (X509Certificate) chain[0] : null;
		}
		catch (SSLPeerUnverifiedException e)
		{
			return null;
		}
	}

	/**
	 * Build the TLS parameters of the listener.
	 *
	 * @param config configuration
	 * @param store  local secrets store
	 * @return parameters
	 * @throws PlatformException CIF-500 when a store cannot be read, CIF-424 when the keystore password is missing
	 */
	public static SSLContextParameters tls(PontisConfig config, LocalSecretStore store)
	{
		SecretResolver resolver = new SecretResolver(store);
		Path keystoreFile = file(config.get(PontisConfig.SSL_KEYSTORE, "etc/keystores/pontis-server.p12"));
		char[] keystorePassword = resolver.credential(KEYSTORE_PASSWORD, config.get(KEYSTORE_PASSWORD)).toCharArray();

		try
		{
			KeyStore keystore = load(keystoreFile, keystorePassword);

			KeyStore trusted = KeyStore.getInstance("PKCS12");
			trusted.load(null, null);
			X509Certificate instance = pinnedCertificate(config);
			if (instance != null) trusted.setCertificateEntry("cif-instance", instance);

			String truststore = config.get(PontisConfig.SSL_TRUSTSTORE);
			if (truststore != null && Files.exists(file(truststore)))
			{
				char[] password = store.contains(TRUSTSTORE_PASSWORD) ? store.resolve(TRUSTSTORE_PASSWORD).toCharArray() : null;
				KeyStore extra = load(file(truststore), password);
				for (String alias : Collections.list(extra.aliases()))
				{
					if (extra.isCertificateEntry(alias)) trusted.setCertificateEntry("ca-" + alias, extra.getCertificate(alias));
				}
			}

			TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
			factory.init(trusted);

			KeyStoreParameters keyStoreParameters = new KeyStoreParameters();
			keyStoreParameters.setKeyStore(keystore);
			KeyManagersParameters keyManagers = new KeyManagersParameters();
			keyManagers.setKeyStore(keyStoreParameters);
			keyManagers.setKeyPassword(new String(keystorePassword));

			TrustManagersParameters trustManagers = new TrustManagersParameters();
			trustManagers.setTrustManager(factory.getTrustManagers()[0]);

			SSLContextServerParameters server = new SSLContextServerParameters();
			server.setClientAuthentication("WANT");

			SecureSocketProtocolsParameters protocols = new SecureSocketProtocolsParameters();
			List<String> list = new ArrayList<>();
			for (String protocol : config.get(PontisConfig.LISTEN_PROTOCOLS, "TLSv1.2,TLSv1.3").split(","))
			{
				if (!protocol.trim().isEmpty()) list.add(protocol.trim());
			}
			protocols.setSecureSocketProtocol(list);

			SSLContextParameters parameters = new SSLContextParameters();
			parameters.setKeyManagers(keyManagers);
			parameters.setTrustManagers(trustManagers);
			parameters.setServerParameters(server);
			parameters.setSecureSocketProtocols(protocols);
			return parameters;
		}
		catch (IOException | GeneralSecurityException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "listener", "TLS of the listener: " + e.getClass().getSimpleName()
					+ " " + e.getMessage());
		}
		finally
		{
			Arrays.fill(keystorePassword, '\0');
		}
	}

	/**
	 * Read the client certificate of the paired instance (<code>keystore.dir/cif-instance.pem</code>).
	 *
	 * @param config configuration
	 * @return certificate, <code>null</code> when the pairing gave none
	 * @throws PlatformException CIF-500 when the file cannot be read
	 */
	public static X509Certificate pinnedCertificate(PontisConfig config)
	{
		Path pem = file(config.get(PontisConfig.KEYSTORE_DIR, "etc/keystores")).resolve("cif-instance.pem");
		if (!Files.exists(pem)) return null;

		try (InputStream in = Files.newInputStream(pem))
		{
			return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
		}
		catch (IOException | GeneralSecurityException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "certificate", "certificate of the instance not readable: " + pem);
		}
	}

	/**
	 * Get the server certificate of the listener as PEM, sent to CIF at the pairing so it can pin it (D-65).
	 *
	 * @param config configuration
	 * @param store  local secrets store
	 * @return PEM certificate, <code>null</code> when the keystore cannot be read
	 */
	public static String serverCertificate(PontisConfig config, LocalSecretStore store)
	{
		if (config == null) return null;
		try
		{
			char[] password = new SecretResolver(store).credential(KEYSTORE_PASSWORD, config.get(KEYSTORE_PASSWORD)).toCharArray();
			KeyStore keystore = load(file(config.get(PontisConfig.SSL_KEYSTORE, "etc/keystores/pontis-server.p12")), password);
			Arrays.fill(password, '\0');

			for (String alias : Collections.list(keystore.aliases()))
			{
				if (!keystore.isKeyEntry(alias)) continue;
				byte[] encoded = keystore.getCertificate(alias).getEncoded();
				return "-----BEGIN CERTIFICATE-----\n" + Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(encoded)
						+ "\n-----END CERTIFICATE-----\n";
			}
		}
		catch (IOException | GeneralSecurityException | PlatformException e)
		{
			log.error("Server certificate not available for the pairing: {}", e.getMessage());
		}
		return null;
	}

	private static KeyStore load(Path file, char[] password) throws IOException, GeneralSecurityException
	{
		if (!Files.exists(file)) throw new IOException("keystore " + file + " not found");

		KeyStore keystore = KeyStore.getInstance("PKCS12");
		try (InputStream in = Files.newInputStream(file))
		{
			keystore.load(in, password);
		}
		return keystore;
	}

	private static Path file(String name)
	{
		Path path = Path.of(name);
		return path.isAbsolute() ? path : Path.of(System.getProperty("karaf.base", ".")).resolve(path).normalize();
	}

	/**
	 * Stop the listener.
	 */
	@Override
	public synchronized void close()
	{
		if (!started) return;
		try
		{
			camel.getRouteController().stopRoute(ROUTE_ID);
			camel.removeRoute(ROUTE_ID);
			for (String route : routes)
			{
				if (camel.getRoute(route) == null) continue;
				camel.getRouteController().stopRoute(route);
				camel.removeRoute(route);
			}
			camel.removeEndpoints(COMPONENT + ":*");
			Component component = camel.removeComponent(COMPONENT);
			if (component != null) component.stop();
		}
		catch (Exception e)
		{
			log.warn("Listener route not removed: {}", e.getMessage());
		}
		started = false;
		log.info("Listener stopped");
	}
}

package com.acn.pontis.runtime.connector.http;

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
import com.acn.pontis.api.connector.ConnectorException;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * HTTP clients of the profiles (D-97): one Apache HttpClient 5 per profile, rebuilt when its connection settings
 * change (trust certificate, client key, proxy). No automatic retry (the profile route redelivers), no redirect, no
 * cookie. Trust: the PEM of the trust certificate of the connector instance, else the JVM trust store. Mutual TLS:
 * key <code>client_cert_alias</code> of <code>&lt;keystore.dir&gt;/&lt;interface_id&gt;.p12</code>, password
 * <code>karaf:&lt;interface_id&gt;.keystore.password</code> (06-secrets). Proxy: HTTP (with Basic / NTLM challenge
 * handled by the client) or SOCKS5.
 */
final class HttpClientPool
{
	private static final Logger log = LoggerFactory.getLogger(HttpClientPool.class);

	/** Names of the settings that define the client. */
	static final String[] CLIENT_SETTINGS = {HttpConnector.PROXY_TYPE, HttpConnector.PROXY_HOST, HttpConnector.PROXY_PORT,
			HttpConnector.PROXY_USERNAME, HttpConnector.PROXY_PASSWORD};

	private record Entry(String key, CloseableHttpClient client)
	{
	}

	private final Supplier<Path> keystoreDir;
	private final Function<String, char[]> secret;
	private final Map<String, Entry> clients = new ConcurrentHashMap<>();

	/**
	 * Create the pool.
	 *
	 * @param keystoreDir directory of the client keystores
	 * @param secret      value of a local secret by alias, <code>null</code> when it is not set
	 */
	HttpClientPool(Supplier<Path> keystoreDir, Function<String, char[]> secret)
	{
		this.keystoreDir = keystoreDir;
		this.secret = secret;
	}

	/**
	 * Get the client of a call, built or rebuilt when needed.
	 *
	 * @param call call
	 * @return client
	 */
	synchronized CloseableHttpClient client(ConnectorCall call)
	{
		Path keystore = call.clientCertAlias() != null ? keystoreDir.get().resolve(call.interfaceId() + ".p12") : null;
		String key = key(call, keystore);
		Entry entry = clients.get(call.interfaceId());
		if (entry != null && entry.key().equals(key)) return entry.client();

		CloseableHttpClient client = build(call, keystore);
		clients.put(call.interfaceId(), new Entry(key, client));
		if (entry != null) close(entry.client());
		log.info("{}: HTTP client {} (proxy {}, trust {}, client certificate {})", call.interfaceId(), entry != null ? "rebuilt" : "created",
				call.setting(HttpConnector.PROXY_TYPE, "none"), call.trustCertificate() != null ? "of the connector instance" : "of the JVM",
				call.clientCertAlias() != null ? call.clientCertAlias() : "none");
		return client;
	}

	private CloseableHttpClient build(ConnectorCall call, Path keystore)
	{
		SSLContext tls = tls(call, keystore);
		Timeout connect = Timeout.ofMilliseconds(Math.min(call.timeout().toMillis(), 10000));
		SocketConfig.Builder socket = SocketConfig.custom().setSoTimeout(Timeout.of(call.timeout()));
		HttpClientBuilder builder = HttpClients.custom().disableAutomaticRetries().disableRedirectHandling().disableCookieManagement();

		String type = call.setting(HttpConnector.PROXY_TYPE, "none").toLowerCase();
		if (!"none".equals(type))
		{
			String host = call.setting(HttpConnector.PROXY_HOST, null);
			int port = port(call.setting(HttpConnector.PROXY_PORT, null), "http".equals(type) ? 8080 : 1080);
			if (host == null) throw config("outbound.proxy.host is missing for the " + type + " proxy");
			String user = call.setting(HttpConnector.PROXY_USERNAME, null);
			String password = call.setting(HttpConnector.PROXY_PASSWORD, "");
			if ("http".equals(type))
			{
				builder.setProxy(new HttpHost("http", host, port));
				if (user != null)
				{
					BasicCredentialsProvider credentials = new BasicCredentialsProvider();
					credentials.setCredentials(new AuthScope(host, port), new UsernamePasswordCredentials(user, password.toCharArray()));
					builder.setDefaultCredentialsProvider(credentials);
				}
			}
			else if ("socks5".equals(type))
			{
				socket.setSocksProxyAddress(InetSocketAddress.createUnresolved(host, port));
				if (user != null) SocksAuthenticator.register(host, port, user, password.toCharArray());
			}
			else
			{
				throw config("outbound.proxy.type must be none, http or socks5");
			}
		}

		builder.setConnectionManager(PoolingHttpClientConnectionManagerBuilder.create()
				.setTlsSocketStrategy(new DefaultClientTlsStrategy(tls))
				.setDefaultSocketConfig(socket.build())
				.setDefaultConnectionConfig(ConnectionConfig.custom().setConnectTimeout(connect).setSocketTimeout(Timeout.of(call.timeout())).build())
				.setMaxConnTotal(20).setMaxConnPerRoute(10).build());
		return builder.build();
	}

	private SSLContext tls(ConnectorCall call, Path keystore)
	{
		try
		{
			TrustManager[] trust = null;
			if (call.trustCertificate() != null && !call.trustCertificate().isBlank())
			{
				KeyStore store = KeyStore.getInstance("PKCS12");
				store.load(null, null);
				Collection<? extends Certificate> certificates = CertificateFactory.getInstance("X.509")
						.generateCertificates(new ByteArrayInputStream(call.trustCertificate().getBytes(StandardCharsets.US_ASCII)));
				if (certificates.isEmpty()) throw config("the trust certificate of the connector instance holds no certificate");
				int i = 0;
				for (Certificate certificate : certificates)
				{
					store.setCertificateEntry("trust-" + i++, certificate);
				}
				TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
				factory.init(store);
				trust = factory.getTrustManagers();
			}

			KeyManager[] keys = null;
			if (keystore != null) keys = keys(call, keystore);

			SSLContext context = SSLContext.getInstance("TLS");
			context.init(keys, trust, null);
			return context;
		}
		catch (GeneralSecurityException | IOException e)
		{
			throw config("TLS settings of the connector instance cannot be used: " + e.getMessage());
		}
	}

	private KeyManager[] keys(ConnectorCall call, Path keystore) throws GeneralSecurityException, IOException
	{
		String alias = call.interfaceId() + ".keystore.password";
		if (!Files.isRegularFile(keystore))
		{
			throw new ConnectorException("CIF-424", "keystore", "client keystore " + keystore.getFileName() + " missing on this node", true);
		}
		char[] password = secret.apply(alias);
		if (password == null) throw new ConnectorException("CIF-424", "secret", "secret karaf:" + alias + " missing on this node", true);
		try
		{
			KeyStore store = KeyStore.getInstance("PKCS12");
			try (InputStream in = Files.newInputStream(keystore))
			{
				store.load(in, password);
			}
			Key key = store.getKey(call.clientCertAlias(), password);
			if (key == null) throw config("client certificate " + call.clientCertAlias() + " not found in " + keystore.getFileName());

			// only the key of client_cert_alias is offered
			KeyStore one = KeyStore.getInstance("PKCS12");
			one.load(null, null);
			one.setKeyEntry(call.clientCertAlias(), key, password, store.getCertificateChain(call.clientCertAlias()));
			KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
			factory.init(one, password);
			return factory.getKeyManagers();
		}
		finally
		{
			Arrays.fill(password, '\0');
		}
	}

	/**
	 * Key of the client: a digest of what defines it, so that no secret is kept in clear in the key.
	 */
	private static String key(ConnectorCall call, Path keystore)
	{
		StringBuilder text = new StringBuilder();
		for (String name : CLIENT_SETTINGS)
		{
			text.append(name).append('=').append(call.setting(name, "")).append('\n');
		}
		text.append(call.trustCertificate()).append('\n').append(call.clientCertAlias()).append('\n').append(call.timeout()).append('\n');
		if (keystore != null)
		{
			try
			{
				text.append(Files.getLastModifiedTime(keystore).toMillis());
			}
			catch (IOException e)
			{
				text.append("missing");
			}
		}
		try
		{
			return Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(text.toString().getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	private static int port(String value, int defaultPort)
	{
		if (value == null) return defaultPort;
		try
		{
			return Integer.parseInt(value.trim());
		}
		catch (NumberFormatException e)
		{
			throw config("port " + value + " is not a number");
		}
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "settings", message, false);
	}

	/**
	 * Close the client of a profile that is no longer loaded.
	 *
	 * @param interfaceId profile
	 */
	synchronized void remove(String interfaceId)
	{
		Entry entry = clients.remove(interfaceId);
		if (entry != null) close(entry.client());
	}

	/**
	 * Close every client.
	 */
	synchronized void close()
	{
		for (Entry entry : clients.values())
		{
			close(entry.client());
		}
		clients.clear();
		SocksAuthenticator.uninstall();
	}

	private static void close(CloseableHttpClient client)
	{
		try
		{
			client.close();
		}
		catch (IOException e)
		{
			log.debug("HTTP client not closed cleanly: {}", e.getMessage());
		}
	}

	/**
	 * Credentials of the SOCKS5 proxies of the profiles: the JDK asks them from the default {@link Authenticator};
	 * other requests go to the authenticator installed before.
	 */
	private static final class SocksAuthenticator extends Authenticator
	{
		private static final Map<String, PasswordAuthentication> CREDENTIALS = new ConcurrentHashMap<>();
		private static SocksAuthenticator installed;
		private final Authenticator previous;

		private SocksAuthenticator(Authenticator previous)
		{
			this.previous = previous;
		}

		static synchronized void register(String host, int port, String user, char[] password)
		{
			CREDENTIALS.put(host.toLowerCase() + ":" + port, new PasswordAuthentication(user, password));
			if (installed == null)
			{
				installed = new SocksAuthenticator(Authenticator.getDefault());
				Authenticator.setDefault(installed);
			}
		}

		static synchronized void uninstall()
		{
			CREDENTIALS.clear();
			if (installed != null && Authenticator.getDefault() == installed) Authenticator.setDefault(installed.previous);
			installed = null;
		}

		@Override
		protected PasswordAuthentication getPasswordAuthentication()
		{
			String protocol = getRequestingProtocol();
			if (protocol != null && protocol.toUpperCase().startsWith("SOCKS"))
			{
				String host = getRequestingHost() != null ? getRequestingHost().toLowerCase() : "";
				PasswordAuthentication credentials = CREDENTIALS.get(host + ":" + getRequestingPort());
				if (credentials != null) return credentials;
			}
			if (previous == null) return null;
			return previous.requestPasswordAuthenticationInstance(getRequestingHost(), getRequestingSite(), getRequestingPort(), protocol,
					getRequestingPrompt(), getRequestingScheme(), getRequestingURL(), getRequestorType());
		}
	}
}

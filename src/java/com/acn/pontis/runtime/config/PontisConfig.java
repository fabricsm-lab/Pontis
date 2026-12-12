package com.acn.pontis.runtime.config;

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

import com.acn.pontis.runtime.Masking;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Dictionary;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Local configuration of a Pontis node, PID <code>com.acn.pontis</code> (<code>etc/com.acn.pontis.cfg</code>).
 * An instance is an immutable snapshot of the Config Admin properties; a change of the file gives a new instance
 * ({@link PontisConfigService}). Values are read with typed getters and a default; {@link #validate()} lists the
 * problems that stop the node from using the configuration.
 * <p>
 * Durations accept a unit suffix (<code>ms</code>, <code>s</code>, <code>m</code>, <code>h</code>); without suffix
 * the unit of the key is used (milliseconds for intervals and timeouts, seconds for leases and lifetimes, as in
 * the documented defaults).
 * <p>
 * Pontis' own credentials (<code>sn.*</code>, <code>auth.system.*</code>) are never written in this file: the file
 * gives a reference <code>karaf:&lt;alias&gt;</code> to the local secrets store, or nothing when the value is
 * stored under its standard alias (rule 2).
 */
public final class PontisConfig
{
	/** Persistent identifier of the configuration. */
	public static final String PID = "com.acn.pontis";

	/** URL of the ServiceNow instance (<code>https://&lt;instance&gt;.service-now.com</code>). */
	public static final String SN_INSTANCE_URL = "sn.instanceUrl";
	/** Authentication towards the instance: <code>OAUTH2</code> or <code>BASIC</code>. */
	public static final String SN_AUTH_TYPE = "sn.auth.type";
	/** OAuth 2.0 token endpoint of the instance. */
	public static final String SN_OAUTH_TOKEN_URL = "sn.oauth.tokenUrl";
	/** OAuth 2.0 client id of the integration user. */
	public static final String SN_OAUTH_CLIENT_ID = "sn.oauth.clientId";
	/** Basic integration user. */
	public static final String SN_USERNAME = "sn.username";
	/** Password of <code>sn.username</code>: <code>karaf:&lt;alias&gt;</code>, empty for the standard alias of the local store. */
	public static final String SN_PASSWORD = "sn.password";
	/** OAuth client secret: <code>karaf:&lt;alias&gt;</code>, empty for the standard alias of the local store. */
	public static final String SN_OAUTH_CLIENT_SECRET = "sn.oauth.clientSecret";
	/** Scope of the CIF application: <code>acn_cif</code>, or <code>x_&lt;prefix&gt;_acn_cif</code> on a developer instance. */
	public static final String PLATFORM_SCOPE = "cif.scope";
	/** <code>instance_id</code> of the paired instance, checked against <code>X-CIF-Instance</code> (written by the pairing). */
	public static final String PLATFORM_INSTANCE_ID = "cif.instanceId";
	/** ECC agent name of this backend (<code>karaf.&lt;dc&gt;</code>). */
	public static final String SN_AGENT = "sn.agent";
	/** Identifier of this node, reported by the heartbeat (default: host name). */
	public static final String NODE_ID = "node.id";

	/** Wait after an empty poll (ms). */
	public static final String ECC_POLL_INTERVAL = "ecc.poll.interval";
	/** Maximum output records claimed by one poll. */
	public static final String ECC_POLL_BATCH_SIZE = "ecc.poll.batchSize";
	/** Messages in processing above which the poller stops claiming. */
	public static final String ECC_POLL_MAX_IN_FLIGHT = "ecc.poll.maxInFlight";
	/** Lease of a claimed record (s). */
	public static final String ECC_CLAIM_LEASE = "ecc.claim.lease";
	/** ECC topic of the output records. */
	public static final String ECC_TOPIC_OUT = "ecc.topic.out";
	/** ECC topic of the input records. */
	public static final String ECC_TOPIC_IN = "ecc.topic.in";
	/** Time a processed correlationId and its response are kept by the idempotency store (D-93). */
	public static final String IDEMPOTENCY_RETENTION = "idempotency.retention";
	/** Time a dedup or ordering entry of the inbound messages is kept after its last change (D-103). */
	public static final String INBOUND_RETENTION = "inbound.retention";
	/** Limit of one transformation run (D-95). */
	public static final String TRANSFORM_TIMEOUT = "transform.timeout";

	/** Default transport of the profiles: <code>activemq</code> (embedded Artemis) or <code>kafka</code>. */
	public static final String TRANSPORT_DEFAULT = "transport.default";
	/** URL of the JMS broker: <code>tcp://127.0.0.1:61616</code> (broker embedded in the node, D-73, D-85) or an external Artemis. */
	public static final String JMS_BROKER_URL = "jms.broker.url";
	/** Broker account of Pontis (JAAS user with role <code>pontis</code>, default <code>pontis</code>). */
	public static final String JMS_USERNAME = "jms.username";
	/** Alias of the password of the broker account in the local store. */
	public static final String JMS_PASSWORD = "jms.password";
	/** Kafka bootstrap servers, only for Kafka profiles. */
	public static final String KAFKA_BOOTSTRAP_SERVERS = "kafka.bootstrapServers";
	/** Security of the Kafka transport: plaintext, ssl, sasl_ssl or sasl_plaintext (D-127). */
	public static final String KAFKA_SECURITY = "kafka.security";
	/** SASL mechanism of the Kafka transport: PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512. */
	public static final String KAFKA_SASL_MECHANISM = "kafka.sasl.mechanism";
	/** SASL user of the Kafka transport. */
	public static final String KAFKA_USERNAME = "kafka.username";
	/** Alias of the SASL password of the Kafka transport in the local store. */
	public static final String KAFKA_PASSWORD = "kafka.password";
	/** PEM file (relative to etc/) of the certificates trusted for the TLS of the Kafka transport. */
	public static final String KAFKA_TRUST_CERTIFICATE = "kafka.trustCertificate";

	/** Address of the HTTPS listener. */
	public static final String LISTEN_ADDRESS = "listen.address";
	/** Port of the HTTPS listener. */
	public static final String LISTEN_PORT = "listen.port";
	/** Context path of every endpoint of the listener (D-36). */
	public static final String LISTEN_CONTEXT = "listen.context";
	/** Largest body accepted by the listener, in MB (default 64, D-104). */
	public static final String LISTEN_MAX_BODY_MB = "listen.maxBodyMb";
	/** TLS protocols of the listener. */
	public static final String LISTEN_PROTOCOLS = "listen.protocols";
	/** URL through which the external systems reach the listener of this backend (TMF hub callbacks, D-114). */
	public static final String LISTEN_PUBLIC_URL = "listen.publicUrl";
	/** Server key store of the listener. */
	public static final String SSL_KEYSTORE = "ssl.keystore";
	/** Trust store of the client certificates (mTLS). */
	public static final String SSL_TRUSTSTORE = "ssl.truststore";

	/** Base path of the synchronous endpoint, under the context. */
	public static final String SYNC_PATH = "sync.path";
	/** Upper limit of a synchronous message timeout (ms). */
	public static final String SYNC_MAX_TIMEOUT = "sync.maxTimeout";
	/** Authentication accepted from CIF on the synchronous endpoint (plus mTLS). */
	public static final String SYNC_AUTH_TYPE = "sync.auth.type";

	/** Lifetime of the access tokens issued by <code>/pontis/auth/token</code> (s). */
	public static final String AUTH_TOKEN_LIFETIME = "auth.token.lifetime";
	/** Lifetime of the refresh tokens (s). */
	public static final String AUTH_REFRESH_TOKEN_LIFETIME = "auth.refreshToken.lifetime";
	/** Account of the CIF administrative calls. */
	public static final String AUTH_SYSTEM_USER = "auth.system.user";
	/** Password of <code>auth.system.user</code>: <code>karaf:&lt;alias&gt;</code>, empty for the standard alias of the local store. */
	public static final String AUTH_SYSTEM_PASSWORD = "auth.system.password";

	/** Heartbeat interval (s). */
	public static final String HEARTBEAT_INTERVAL = "heartbeat.interval";

	/** Local secrets store. */
	public static final String SECRETS_FILE = "secrets.file";
	/** Environment variable holding the master key of the secrets store. */
	public static final String SECRETS_MASTER_KEY_ENV = "secrets.masterKey.env";
	/** Folder of the client key stores <code>&lt;interface_id&gt;.p12</code>. */
	public static final String KEYSTORE_DIR = "keystore.dir";

	/** Prefix of a reference to the local secrets store. */
	public static final String SECRET_REFERENCE = "karaf:";

	private final Map<String, String> values;

	/**
	 * Create a configuration from the Config Admin properties.
	 *
	 * @param properties properties of the PID, <code>null</code> for an empty configuration
	 */
	public PontisConfig(Dictionary<String, ?> properties)
	{
		this(toMap(properties));
	}

	/**
	 * Create a configuration from a map (tests, tools).
	 *
	 * @param properties properties of the PID
	 */
	public PontisConfig(Map<String, String> properties)
	{
		Map<String, String> map = new TreeMap<>();
        
		if (properties != null)
		{
			for (Map.Entry<String, String> entry : properties.entrySet())
			{
				if (entry.getValue() != null) map.put(entry.getKey(), entry.getValue().trim());
			}
		}

		this.values = Collections.unmodifiableMap(map);
	}

	private static Map<String, String> toMap(Dictionary<String, ?> properties)
	{
		Map<String, String> map = new TreeMap<>();
        
		if (properties != null)
		{
			Enumeration<String> keys = properties.keys();
			while (keys.hasMoreElements())
			{
				String key = keys.nextElement();
				Object value = properties.get(key);
				if (value != null) map.put(key, String.valueOf(value));
			}
		}

		return map;
	}

	/**
	 * Get a value.
	 *
	 * @param key key
	 * @return value, <code>null</code> when the key is missing or empty
	 */
	public String get(String key)
	{
		String value = values.get(key);
        
		return value == null || value.isEmpty() ? null : value;
	}

	/**
	 * Get a value with a default.
	 *
	 * @param key          key
	 * @param defaultValue value returned when the key is missing or empty
	 * @return value
	 */
	public String get(String key, String defaultValue)
	{
		String value = get(key);
        
		return value != null ? value : defaultValue;
	}

	/**
	 * Get an integer value.
	 *
	 * @param key          key
	 * @param defaultValue value returned when the key is missing or empty
	 * @return value
	 * @throws IllegalArgumentException when the value is not an integer
	 */
	public int getInt(String key, int defaultValue)
	{
		String value = get(key);
        
		if (value == null) return defaultValue;

		try
		{
			return Integer.parseInt(value);
		}
		catch (NumberFormatException e)
		{
			throw new IllegalArgumentException(key + " is not an integer: " + Masking.value(key, value));
		}
	}

	/**
	 * Get a boolean value (<code>true</code> / <code>false</code>, case ignored).
	 *
	 * @param key          key
	 * @param defaultValue value returned when the key is missing or empty
	 * @return value
	 * @throws IllegalArgumentException when the value is not a boolean
	 */
	public boolean getBoolean(String key, boolean defaultValue)
	{
		String value = get(key);
        
		if (value == null) return defaultValue;

		if ("true".equalsIgnoreCase(value)) return true;
		if ("false".equalsIgnoreCase(value)) return false;
        
		throw new IllegalArgumentException(key + " is not true or false: " + Masking.value(key, value));
	}

	/**
	 * Get a duration in milliseconds.
	 *
	 * @param key          key
	 * @param defaultValue value returned when the key is missing or empty, with or without unit
	 * @param unit         unit of a value given without suffix
	 * @return duration in milliseconds
	 * @throws IllegalArgumentException when the value is not a duration
	 */
	public long getMillis(String key, String defaultValue, TimeUnit unit)
	{
		String value = get(key, defaultValue);
        
		try
		{
			return parseMillis(value, unit);
		}
		catch (IllegalArgumentException e)
		{
			throw new IllegalArgumentException(key + " is not a duration: " + Masking.value(key, value));
		}
	}

	/**
	 * Parse a duration.
	 *
	 * @param value duration: a number with an optional suffix <code>ms</code>, <code>s</code>, <code>m</code>,
	 *              <code>h</code>
	 * @param unit  unit of a value without suffix
	 * @return duration in milliseconds
	 * @throws IllegalArgumentException when the value is not a duration
	 */
	public static long parseMillis(String value, TimeUnit unit)
	{
		if (value == null) throw new IllegalArgumentException("empty duration");

		String text = value.trim().toLowerCase(Locale.ROOT);
        
		TimeUnit actual = unit;
        
		if (text.endsWith("ms"))
		{
			actual = TimeUnit.MILLISECONDS;
			text = text.substring(0, text.length() - 2);
		}
		else if (text.endsWith("s"))
		{
			actual = TimeUnit.SECONDS;
			text = text.substring(0, text.length() - 1);
		}
		else if (text.endsWith("m"))
		{
			actual = TimeUnit.MINUTES;
			text = text.substring(0, text.length() - 1);
		}
		else if (text.endsWith("h"))
		{
			actual = TimeUnit.HOURS;
			text = text.substring(0, text.length() - 1);
		}

		try
		{
			long amount = Long.parseLong(text.trim());
			if (amount < 0) throw new IllegalArgumentException("negative duration: " + value);
			
            return actual.toMillis(amount);
		}
		catch (NumberFormatException e)
		{
			throw new IllegalArgumentException("not a duration: " + value);
		}
	}

	/**
	 * Get the ECC agent of this backend.
	 *
	 * @return agent name, e.g. <code>karaf.dc1</code>
	 */
	public String getAgent()
	{
		return get(SN_AGENT);
	}

	/**
	 * Get the identifier of this node.
	 *
	 * @return <code>node.id</code>, by default the host name
	 */
	public String getNodeId()
	{
		String id = get(NODE_ID);
		if (id != null) return id;

		try
		{
			return InetAddress.getLocalHost().getHostName();
		}
		catch (UnknownHostException e)
		{
			return "pontis";
		}
	}

	/**
	 * Tell whether the node is paired with an instance (D-65).
	 *
	 * @return <code>true</code> when <code>sn.instanceUrl</code> is set
	 */
	public boolean isPaired()
	{
		return get(SN_INSTANCE_URL) != null;
	}

	/**
	 * Get the context path of the listener, without trailing slash.
	 *
	 * @return context path, default <code>/pontis</code>
	 */
	public String getContext()
	{
		String context = get(LISTEN_CONTEXT, "/pontis");
        
		return context.endsWith("/") ? context.substring(0, context.length() - 1) : context;
	}

	/**
	 * Get the URL through which the external systems reach the listener (<code>listen.publicUrl</code>), without
	 * trailing slash; the endpoints are under it and the context path, e.g.
	 * <code>https://pontis-dc1.client.com:4569</code> + <code>/pontis/receive/{interfaceId}</code>.
	 *
	 * @return URL, <code>null</code> when not set
	 */
	public String getPublicUrl()
	{
		String url = get(LISTEN_PUBLIC_URL);
		if (url == null || url.trim().isEmpty()) return null;
		url = url.trim();
		return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
	}

	/**
	 * Get every key of the configuration.
	 *
	 * @return keys, sorted
	 */
	public List<String> keys()
	{
		return new ArrayList<>(values.keySet());
	}

	/**
	 * Validate the configuration. The node does not use a configuration with problems; it keeps the previous one.
	 *
	 * @return problems, empty when the configuration can be used
	 */
	public List<String> validate()
	{
		List<String> problems = new ArrayList<>();

		// sn.instanceUrl is written by the pairing (D-65): a node without it is not paired yet and only accepts a pairing
		String url = get(SN_INSTANCE_URL);
		if (url != null && !url.startsWith("https://")) problems.add(SN_INSTANCE_URL + " must start with https://");
		if (get(PLATFORM_SCOPE) != null && !get(PLATFORM_SCOPE).matches("[a-z][a-z0-9_]{0,39}")) problems.add(PLATFORM_SCOPE + " not valid: " + get(PLATFORM_SCOPE));

		if (getAgent() == null) problems.add(SN_AGENT + " is mandatory (ECC agent of this backend, e.g. karaf.dc1)");

		checkChoice(problems, SN_AUTH_TYPE, "OAUTH2", "OAUTH2", "BASIC");
		checkChoice(problems, SYNC_AUTH_TYPE, "OAUTH2", "OAUTH2", "BASIC");
		checkChoice(problems, TRANSPORT_DEFAULT, "activemq", "activemq", "kafka");
		
        if ("kafka".equalsIgnoreCase(get(TRANSPORT_DEFAULT)) && get(KAFKA_BOOTSTRAP_SERVERS) == null)
		{
			problems.add(KAFKA_BOOTSTRAP_SERVERS + " is mandatory when " + TRANSPORT_DEFAULT + " = kafka");
		}
		checkChoice(problems, KAFKA_SECURITY, "plaintext", "plaintext", "ssl", "sasl_ssl", "sasl_plaintext");
		checkChoice(problems, KAFKA_SASL_MECHANISM, "SCRAM-SHA-512", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512");
		if (String.valueOf(get(KAFKA_SECURITY)).toLowerCase(Locale.ROOT).startsWith("sasl") && get(KAFKA_USERNAME) == null)
		{
			problems.add(KAFKA_USERNAME + " is mandatory when " + KAFKA_SECURITY + " = " + get(KAFKA_SECURITY));
		}

		checkRange(problems, LISTEN_PORT, 4569, 1, 65535);
		checkRange(problems, ECC_POLL_BATCH_SIZE, 50, 1, 1000);
		checkRange(problems, ECC_POLL_MAX_IN_FLIGHT, 500, 1, 100000);

		checkDuration(problems, ECC_POLL_INTERVAL, "2000", TimeUnit.MILLISECONDS);
		checkDuration(problems, ECC_CLAIM_LEASE, "300", TimeUnit.SECONDS);
		checkDuration(problems, IDEMPOTENCY_RETENTION, "168h", TimeUnit.HOURS);
		checkDuration(problems, TRANSFORM_TIMEOUT, "5s", TimeUnit.SECONDS);
		checkDuration(problems, SYNC_MAX_TIMEOUT, "30000", TimeUnit.MILLISECONDS);
		checkDuration(problems, AUTH_TOKEN_LIFETIME, "900", TimeUnit.SECONDS);
		checkDuration(problems, AUTH_REFRESH_TOKEN_LIFETIME, "86400", TimeUnit.SECONDS);
		checkDuration(problems, HEARTBEAT_INTERVAL, "60", TimeUnit.SECONDS);

		if (!getContext().startsWith("/")) problems.add(LISTEN_CONTEXT + " must start with /");
		String publicUrl = getPublicUrl();
		if (publicUrl != null && !publicUrl.matches("(?i)https?://[^/?#\\s]+(/[^?#\\s]*)?"))
		{
			problems.add(LISTEN_PUBLIC_URL + " must be an http(s) URL without query, e.g. https://pontis-dc1.client.com:4569");
		}

		// rule 2: no credential in clear text in the configuration file
		for (Map.Entry<String, String> entry : values.entrySet())
		{
			String value = entry.getValue();
			if (Masking.isSecretKey(entry.getKey()) && !entry.getKey().endsWith(".env") && value != null
					&& !value.isEmpty() && !value.startsWith(SECRET_REFERENCE))
			{
				problems.add(entry.getKey() + " must not hold a secret: store it with acn:secret-set and give "
						+ SECRET_REFERENCE + "<alias>, or leave it empty for the standard alias");
			}
		}

		return problems;
	}

	private void checkChoice(List<String> problems, String key, String defaultValue, String... choices)
	{
		String value = get(key, defaultValue);
		for (String choice : choices)
		{
			if (choice.equalsIgnoreCase(value)) return;
		}
		problems.add(key + " must be one of " + String.join(", ", choices) + ": " + value);
	}

	private void checkRange(List<String> problems, String key, int defaultValue, int min, int max)
	{
		try
		{
			int value = getInt(key, defaultValue);
			if (value < min || value > max) problems.add(key + " must be between " + min + " and " + max + ": " + value);
		}
		catch (IllegalArgumentException e)
		{
			problems.add(e.getMessage());
		}
	}

	private void checkDuration(List<String> problems, String key, String defaultValue, TimeUnit unit)
	{
		try
		{
			getMillis(key, defaultValue, unit);
		}
		catch (IllegalArgumentException e)
		{
			problems.add(e.getMessage());
		}
	}

	/**
	 * Get the configuration as text, secret values masked.
	 *
	 * @return <code>key=value</code> pairs
	 */
	@Override
	public String toString()
	{
		StringBuilder text = new StringBuilder("PontisConfig{");
		boolean first = true;
        
		for (Map.Entry<String, String> entry : values.entrySet())
		{
			if (!first) text.append(", ");
			
            text.append(entry.getKey()).append('=').append(Masking.value(entry.getKey(), entry.getValue()));
			first = false;
		}

		return text.append('}').toString();
	}
}

package com.acn.pontis.services.pairing;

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

import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.services.platform.PlatformClient;
import com.acn.pontis.services.platform.ServiceNowService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.smeasy.core.api.config.AuthConfig;
import org.smeasy.core.api.config.ConnectorConfig;
import org.smeasy.core.api.exception.SMEasyException;
import org.smeasy.core.http.InvokeRequest;
import org.smeasy.core.http.InvokeResponse;
import org.smeasy.snow.ServiceNowConnector;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Pairing of the backend with one ServiceNow instance (D-65, <code>API.md</code> 1.6 and 2.1):
 * <ol>
 * 	<li>the backend administrator generates a one-time code bound to the instance URL ({@link #generateCode}, command
 * 	<code>acn:pairing-code</code>): valid {@value #CODE_MINUTES} minutes, single use, kept only in memory;</li>
 * 	<li>the CIF backend administrator enters the endpoint and the code; CIF calls <code>POST /pontis/cif/v1/pairing</code>
 * 	({@link #start}): the code and the instance URL are checked, five wrong codes block the pairing until a new code is
 * 	generated;</li>
 * 	<li>the node calls back the instance URL it was bound to, <code>POST /api/acn_cif/v1/pairing/confirm</code>, with
 * 	the proof <code>HMAC-SHA256(code, pairingId|nonce|nodeId)</code> and the credentials CIF will use towards the node;
 * 	the answer carries the identity of the instance and the integration user of the node;</li>
 * 	<li>the credentials go into the local store (D-69), the instance URL, its <code>instance_id</code> and the user
 * 	names into <code>etc/com.acn.pontis.cfg</code>, the client certificate of the instance into the keystore
 * 	directory.</li>
 * </ol>
 * A paired node accepts a new code only when forced (re-pairing), so a clone of the instance, which has another
 * <code>instance_id</code>, cannot take the node over: every call of CIF carries <code>X-CIF-Instance</code>, checked by
 * {@link #checkInstance}.
 */
public final class PairingService
{
	private static final Logger log = LoggerFactory.getLogger(PairingService.class);
	private static final Logger audit = LoggerFactory.getLogger("com.acn.pontis.audit");
	private static final ObjectMapper MAPPER = new ObjectMapper();

	/** Validity of a pairing code. */
	public static final int CODE_MINUTES = 15;

	/** Wrong codes accepted before the pairing is blocked. */
	public static final int MAX_FAILURES = 5;

	/** File of the client certificate of the paired instance, in the keystore directory. */
	public static final String INSTANCE_CERTIFICATE = "cif-instance.pem";

	private static final char[] ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ".toCharArray();
	private static final Pattern SYS_ID = Pattern.compile("[0-9a-f]{32}");
	private static final Pattern PAIRING_ID = Pattern.compile("[A-Za-z0-9-]{8,64}");

	/**
	 * Transport of the confirmation call, which is not authenticated by a user: the node has no credentials of the
	 * instance yet ({@link #smeasyTransport}).
	 */
	public interface Transport
	{
		/**
		 * POST a JSON body.
		 *
		 * @param url     absolute URL
		 * @param body    JSON body
		 * @param headers headers
		 * @return status and body of the answer
		 * @throws IOException when the instance cannot be reached
		 */
		Answer post(URI url, String body, Map<String, String> headers) throws IOException;
	}

	/**
	 * Answer of the transport.
	 *
	 * @param status HTTP status
	 * @param body   body
	 */
	public record Answer(int status, String body)
	{
	}

	/**
	 * Pairing state, for <code>acn:pairing-info</code>; never a code or a credential.
	 *
	 * @param state       <code>unpaired</code>, <code>code</code> (code generated, waiting for CIF), <code>blocked</code>,
	 *                    <code>confirming</code>, <code>paired</code> or <code>failed</code>
	 * @param instanceUrl instance URL
	 * @param instanceId  <code>instance_id</code> of the paired instance
	 * @param expires     end of validity of the code
	 * @param detail      reason of a failure
	 */
	public record State(String state, String instanceUrl, String instanceId, Instant expires, String detail)
	{
	}

	private record Pending(char[] code, String instanceUrl, Instant expires)
	{
	}

	/**
	 * Transport over SMEasy: a ServiceNow connector without authentication (<code>auth.type = none</code>), created for
	 * the call; TLS with the trust store of the JVM (public certificate of the instance), no redirect followed, a POST
	 * never retried.
	 *
	 * @param timeout connect and request timeout
	 * @return transport
	 */
	public static Transport smeasyTransport(Duration timeout)
	{
		return (url, body, headers) ->
		{
			ConnectorConfig connectorConfig = ConnectorConfig.builder()
					.name("pontis-pairing")
					.type(ServiceNowConnector.TYPE)
					.url(url.getScheme() + "://" + url.getRawAuthority())
					.auth(AuthConfig.none())
					.timeout(timeout)
					.build();

			InvokeRequest request = InvokeRequest.of("POST", url.getRawPath())
					.withBody(body.getBytes(StandardCharsets.UTF_8), InvokeRequest.JSON)
					.withHeader("Accept", InvokeRequest.JSON);
			for (Map.Entry<String, String> header : headers.entrySet())
			{
				request = request.withHeader(header.getKey(), header.getValue());
			}

			try (ServiceNowConnector connector = ServiceNowConnector.create(connectorConfig))
			{
				InvokeResponse response = connector.invoke(request);
				return new Answer(response.status(), response.bodyAsString());
			}
			catch (SMEasyException e)
			{
				throw new IOException(e.getClass().getSimpleName() + " " + e.getMessage(), e);
			}
		};
	}

	private final Supplier<PontisConfig> config;
	private final LocalSecretStore store;
	private final Consumer<Map<String, String>> configWriter;
	private final Transport transport;
	private final Executor executor;
	private final Supplier<String> serverCertificate;
	private final Clock clock;
	private final SecureRandom random = new SecureRandom();

	private Pending pending;
	private int failures;
	private State state;

	/**
	 * Create the pairing service.
	 *
	 * @param config            current configuration of the node
	 * @param store             local secrets store
	 * @param configWriter      writes keys of <code>etc/com.acn.pontis.cfg</code> (Config Admin); a <code>null</code>
	 *                          value removes the key
	 * @param transport         transport of the confirmation
	 * @param executor          runs the confirmation after the answer to CIF
	 * @param serverCertificate PEM certificate of the listener, <code>null</code> when not available
	 * @param clock             clock
	 */
	public PairingService(Supplier<PontisConfig> config, LocalSecretStore store, Consumer<Map<String, String>> configWriter,
						  Transport transport, Executor executor, Supplier<String> serverCertificate, Clock clock)
	{
		this.config = config;
		this.store = store;
		this.configWriter = configWriter;
		this.transport = transport;
		this.executor = executor;
		this.serverCertificate = serverCertificate;
		this.clock = clock;
	}

	/**
	 * Generate a one-time pairing code bound to an instance URL (<code>acn:pairing-code</code>). A new code replaces the
	 * previous one and lifts a block.
	 *
	 * @param instanceUrl URL of the instance, <code>https://&lt;instance&gt;.service-now.com</code>
	 * @param force       <code>true</code> to accept a new pairing of a node already paired
	 * @param user        user who generates the code, for the audit log
	 * @return code, <code>XXXX-XXXX-XX</code>, shown once to the administrator
	 * @throws IllegalArgumentException when the URL is not valid
	 * @throws IllegalStateException    when the node is paired and <code>force</code> is not set
	 */
	public synchronized String generateCode(String instanceUrl, boolean force, String user)
	{
		String url = normalize(instanceUrl);
		if (url == null) throw new IllegalArgumentException("Instance URL must be https://<host>, without path: " + instanceUrl);
		if (config.get().isPaired() && !force)
		{
			throw new IllegalStateException("Node already paired with " + config.get().get(PontisConfig.SN_INSTANCE_URL)
					+ ": use --force to pair it again");
		}

		char[] code = new char[10];
		for (int i = 0; i < code.length; i++)
		{
			code[i] = ALPHABET[random.nextInt(ALPHABET.length)];
		}

		clear();
		pending = new Pending(code, url, clock.instant().plus(Duration.ofMinutes(CODE_MINUTES)));
		failures = 0;
		state = new State("code", url, null, pending.expires(), null);
		audit.info("Pairing code generated for {} by {}, valid until {}", url, user, pending.expires());

		String text = new String(code);
		return text.substring(0, 4) + "-" + text.substring(4, 8) + "-" + text.substring(8);
	}

	/**
	 * Start the pairing on the call of CIF (<code>POST /pontis/cif/v1/pairing</code>, 2.1): check the code, answer
	 * <code>202</code>, then confirm towards the instance URL in the background.
	 *
	 * @param request body of the call
	 * @return answer of the node (<code>nodeId</code>, <code>nonce</code>, <code>serverCertificate</code>,
	 * <code>contractVersions</code>)
	 * @throws PlatformException CIF-403 when no code is valid, the code or the instance URL is wrong, the pairing is blocked
	 *                      or the agent is not the one of the node; CIF-400 (HTTP 426) when no contract version is common;
	 *                      CIF-400 when the request is not valid
	 */
	public synchronized ObjectNode start(JsonNode request)
	{
		String pairingId = request.path("pairingId").asText("");
		String instanceId = request.path("instanceId").asText("");
		if (!PAIRING_ID.matcher(pairingId).matches()) throw new PlatformException(PlatformException.Code.CIF_400, "pairingId", "pairingId not valid");
		if (!SYS_ID.matcher(instanceId).matches()) throw new PlatformException(PlatformException.Code.CIF_400, "instanceId", "instanceId not valid");

		boolean common = false;
		for (JsonNode version : request.path("contractVersions"))
		{
			if (Envelope.CONTRACT_VERSIONS.contains(version.asText())) common = true;
		}
		if (!common) throw new PlatformException(PlatformException.Code.CIF_400, PlatformException.REASON_CONTRACT, "no common contract version");

		Pending code = pending;
		if (code == null || state == null || !"code".equals(state.state()))
		{
			throw new PlatformException(PlatformException.Code.CIF_403, "pairing", "no pairing code active on the node");
		}
		if (clock.instant().isAfter(code.expires()))
		{
			clear();
			state = new State("unpaired", null, null, null, "code expired");
			throw new PlatformException(PlatformException.Code.CIF_403, "pairing", "pairing code expired");
		}

		String url = normalize(request.path("instanceUrl").asText(null));
		boolean codeOk = matches(code.code(), request.path("code").asText(""));
		if (!codeOk || !code.instanceUrl().equals(url))
		{
			failures++;
			audit.warn("Pairing refused: wrong {} ({} of {})", codeOk ? "instance URL" : "code", failures, MAX_FAILURES);
			if (failures >= MAX_FAILURES)
			{
				clear();
				state = new State("blocked", null, null, null, MAX_FAILURES + " wrong attempts: generate a new code");
			}
			throw new PlatformException(PlatformException.Code.CIF_403, "pairing", "pairing refused");
		}

		String agent = request.path("agent").asText("");
		if (!agent.equals(config.get().getAgent()))
		{
			throw new PlatformException(PlatformException.Code.CIF_403, "agent", "agent " + agent + " is not the agent of this node ("
					+ config.get().getAgent() + ")");
		}

		// the code is used once
		char[] secret = code.code().clone();
		clear();

		String nodeId = config.get().getNodeId();
		byte[] nonceBytes = new byte[16];
		random.nextBytes(nonceBytes);
		String nonce = HexFormat.of().formatHex(nonceBytes);
		state = new State("confirming", url, instanceId, null, null);
		audit.info("Pairing {} accepted for instance {} ({}), confirming", pairingId, url, instanceId);

		executor.execute(() -> confirm(secret, pairingId, nonce, nodeId, url, instanceId, agent));

		ObjectNode answer = MAPPER.createObjectNode();
		answer.put("nodeId", nodeId);
		answer.put("nonce", nonce);
		answer.put("serverCertificate", serverCertificate.get());
		answer.putArray("contractVersions").add(Envelope.CONTRACT_VERSION);
		return answer;
	}

	private void confirm(char[] code, String pairingId, String nonce, String nodeId, String url, String instanceId, String agent)
	{
		try
		{
			PontisConfig current = config.get();
			String platformUser = current.get(PontisConfig.AUTH_SYSTEM_USER, "cif-" + agent.substring(agent.indexOf('.') + 1));
			char[] platformPassword = password();

			ObjectNode body = MAPPER.createObjectNode();
			body.put("pairingId", pairingId);
			body.put("nodeId", nodeId);
			body.put("nonce", nonce);
			body.put("proof", proof(code, pairingId, nonce, nodeId));
			body.putArray("contractVersions").add(Envelope.CONTRACT_VERSION);
			ObjectNode endpointAuth = body.putObject("endpointAuth");
			endpointAuth.put("type", "basic");
			endpointAuth.put("username", platformUser);
			endpointAuth.put("password", new String(platformPassword));

			Map<String, String> headers = new LinkedHashMap<>();
			headers.put(PlatformClient.HEADER_CONTRACT, Envelope.CONTRACT_VERSION);
			headers.put(PlatformClient.HEADER_AGENT, agent);
			headers.put(PlatformClient.HEADER_NODE, nodeId);
			headers.put(PlatformClient.HEADER_CORRELATION, pairingId);

			String scope = current.get(PontisConfig.PLATFORM_SCOPE, ServiceNowService.DEFAULT_SCOPE);
			Answer answer = transport.post(URI.create(url + "/api/" + scope + "/v1/pairing/confirm"), MAPPER.writeValueAsString(body), headers);
			if (answer.status() != 200) throw ServiceNowService.failure(answer.status(), answer.body(), "pairing/confirm");

			JsonNode result = MAPPER.readTree(answer.body());
			if (!instanceId.equals(result.path("instanceId").asText()) || !url.equals(normalize(result.path("instanceUrl").asText(null)))
					|| !agent.equals(result.path("agent").asText()))
			{
				throw new PlatformException(PlatformException.Code.CIF_403, "instance", "pairing/confirm answered for another instance or agent");
			}

			apply(result.path("integrationUser"), platformUser, platformPassword, url, instanceId,
					result.path("instanceClientCertificate").asText(null), current);

			state = new State("paired", url, instanceId, null, null);
			audit.info("Node paired with {} ({}), agent {}", url, instanceId, agent);
		}
		catch (PlatformException e)
		{
			fail(e.getCode().code() + " " + e.getMessage());
		}
		catch (IOException | RuntimeException e)
		{
			fail(e.getClass().getSimpleName() + (e.getMessage() != null ? ": " + Masking.mask(e.getMessage()) : ""));
		}
		finally
		{
			Arrays.fill(code, '\0');
		}
	}

	private void apply(JsonNode user, String platformUser, char[] platformPassword, String url, String instanceId, String certificate,
					   PontisConfig current) throws IOException
	{
		Map<String, String> keys = new LinkedHashMap<>();
		keys.put(PontisConfig.SN_INSTANCE_URL, url);
		keys.put(PontisConfig.PLATFORM_INSTANCE_ID, instanceId);
		keys.put(PontisConfig.AUTH_SYSTEM_USER, platformUser);
		keys.put(PontisConfig.SYNC_AUTH_TYPE, "BASIC");

		String type = user.path("type").asText("");
		if ("basic".equalsIgnoreCase(type))
		{
			String username = required(user, "username");
			store.set(PontisConfig.SN_PASSWORD, required(user, "password").toCharArray(), "pairing");
			keys.put(PontisConfig.SN_AUTH_TYPE, "BASIC");
			keys.put(PontisConfig.SN_USERNAME, username);
			keys.put(PontisConfig.SN_PASSWORD, null);
		}
		else if ("oauth2".equalsIgnoreCase(type))
		{
			String clientId = required(user, "clientId");
			store.set(PontisConfig.SN_OAUTH_CLIENT_SECRET, required(user, "clientSecret").toCharArray(), "pairing");
			keys.put(PontisConfig.SN_AUTH_TYPE, "OAUTH2");
			keys.put(PontisConfig.SN_OAUTH_CLIENT_ID, clientId);
			keys.put(PontisConfig.SN_OAUTH_CLIENT_SECRET, null);
			keys.put(PontisConfig.SN_USERNAME, null);
		}
		else
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "integrationUser", "integration user type not supported: " + type);
		}
		store.set(PontisConfig.AUTH_SYSTEM_PASSWORD, platformPassword, "pairing");

		if (certificate != null && certificate.contains("BEGIN CERTIFICATE"))
		{
			Path dir = Path.of(current.get(PontisConfig.KEYSTORE_DIR, "etc/keystores"));
			if (!dir.isAbsolute()) dir = Path.of(System.getProperty("karaf.base", ".")).resolve(dir);
			Files.createDirectories(dir);
			Files.writeString(dir.resolve(INSTANCE_CERTIFICATE), certificate, StandardCharsets.US_ASCII);
		}

		// last: the new configuration restarts the services of the node, which read the credentials stored above
		configWriter.accept(keys);
	}

	private static String required(JsonNode node, String name)
	{
		String value = node.path(name).asText(null);
		if (value == null || value.isEmpty())
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "integrationUser." + name, "integrationUser." + name + " missing");
		}
		return value;
	}

	private synchronized void fail(String detail)
	{
		state = new State("failed", state != null ? state.instanceUrl() : null, null, null, detail);
		log.error("Pairing failed: {}", detail);
		audit.warn("Pairing failed: {}", detail);
	}

	/**
	 * Check the instance of a call of CIF (<code>X-CIF-Instance</code>).
	 *
	 * @param instanceId value of the header
	 * @throws PlatformException CIF-403 (<code>reason = instance</code>) when the node is not paired or the instance is not the
	 *                      paired one
	 */
	public void checkInstance(String instanceId)
	{
		String paired = config.get().get(PontisConfig.PLATFORM_INSTANCE_ID);
		if (paired == null || !paired.equals(instanceId))
		{
			throw new PlatformException(PlatformException.Code.CIF_403, "instance", "call from an instance this node is not paired with");
		}
	}

	/**
	 * Remove the pairing on the node (<code>acn:pairing-revoke</code>): instance URL and identity removed from the
	 * configuration, credentials deleted from the local store. CIF keeps its agent until the backend administrator
	 * revokes it there.
	 *
	 * @param user user who revokes, for the audit log
	 */
	public synchronized void revoke(String user)
	{
		clear();
		store.delete(PontisConfig.SN_PASSWORD, user);
		store.delete(PontisConfig.SN_OAUTH_CLIENT_SECRET, user);
		store.delete(PontisConfig.AUTH_SYSTEM_PASSWORD, user);

		Map<String, String> keys = new LinkedHashMap<>();
		keys.put(PontisConfig.SN_INSTANCE_URL, null);
		keys.put(PontisConfig.PLATFORM_INSTANCE_ID, null);
		configWriter.accept(keys);

		state = new State("unpaired", null, null, null, "revoked by " + user);
		audit.info("Pairing revoked by {}", user);
	}

	/**
	 * Get the pairing state.
	 *
	 * @return state
	 */
	public synchronized State state()
	{
		// a pairing in progress first, then the configuration, which may have been changed by hand
		PontisConfig current = config.get();
		if (state != null && ("code".equals(state.state()) || "confirming".equals(state.state()) || "blocked".equals(state.state())))
		{
			return state;
		}
		if (current.isPaired())
		{
			return new State("paired", current.get(PontisConfig.SN_INSTANCE_URL), current.get(PontisConfig.PLATFORM_INSTANCE_ID), null, null);
		}
		return state != null ? state : new State("unpaired", null, null, null, null);
	}

	/**
	 * Compute the proof of the confirmation: <code>HMAC-SHA256</code> keyed with the code (upper case, without
	 * separators) over <code>pairingId|nonce|nodeId</code>, hexadecimal.
	 *
	 * @param code      code
	 * @param pairingId pairing id
	 * @param nonce     nonce of the node
	 * @param nodeId    node id
	 * @return proof
	 */
	public static String proof(char[] code, String pairingId, String nonce, String nodeId)
	{
		byte[] key = new String(code).getBytes(StandardCharsets.UTF_8);
		try
		{
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(key, "HmacSHA256"));
			return HexFormat.of().formatHex(mac.doFinal((pairingId + "|" + nonce + "|" + nodeId).getBytes(StandardCharsets.UTF_8)));
		}
		catch (GeneralSecurityException e)
		{
			throw new IllegalStateException("HmacSHA256 not available", e);
		}
		finally
		{
			Arrays.fill(key, (byte) 0);
		}
	}

	/**
	 * Normalize an instance URL: <code>https</code>, host in lower case, default port, no path.
	 *
	 * @param url URL
	 * @return normalized URL, <code>null</code> when not valid
	 */
	public static String normalize(String url)
	{
		if (url == null) return null;
		try
		{
			URI uri = URI.create(url.trim());
			if (!"https".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
					|| uri.getQuery() != null || uri.getFragment() != null) return null;
			if (uri.getPath() != null && !uri.getPath().isEmpty() && !uri.getPath().equals("/")) return null;

			int port = uri.getPort();
			return "https://" + uri.getHost().toLowerCase(Locale.ROOT) + (port > 0 && port != 443 ? ":" + port : "");
		}
		catch (IllegalArgumentException e)
		{
			return null;
		}
	}

	private static boolean matches(char[] code, String given)
	{
		String normalized = given.replace("-", "").replace(" ", "").toUpperCase(Locale.ROOT);
		return MessageDigest.isEqual(new String(code).getBytes(StandardCharsets.UTF_8), normalized.getBytes(StandardCharsets.UTF_8));
	}

	private char[] password()
	{
		byte[] bytes = new byte[24];
		random.nextBytes(bytes);
		return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).toCharArray();
	}

	private void clear()
	{
		if (pending != null) Arrays.fill(pending.code(), '\0');
		pending = null;
	}
}

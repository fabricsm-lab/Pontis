package com.acn.pontis.api.control;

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

import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.channels.queue.DeadLetters;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.Clients;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.acn.pontis.runtime.security.SecretResolver;
import com.acn.pontis.runtime.security.TokenService;
import com.acn.pontis.runtime.transform.TransformAnalyzer;
import com.acn.pontis.services.pairing.PairingService;
import com.acn.pontis.services.platform.PlatformClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * Management API of the node (<code>API.md</code> section 2), independent of the HTTP server: the listener passes each
 * request under <code>listen.context</code> and sends back the reply. Release 1, milestone M2:
 * <ul>
 * 	<li><code>POST /cif/v1/pairing</code> (2.1): no authentication, the one-time code is the proof;</li>
 * 	<li><code>GET /cif/v1/health</code> (2.2), <code>POST /refresh-config</code> (2.3), <code>POST /cif/v1/analyze</code>
 * 	(2.4) and <code>POST /cif/v1/tokens/revoke</code> (2.9): calls of CIF, checked by {@link #authenticate}.</li>
 * </ul>
 * Every answer is JSON with <code>X-CIF-Contract</code>; an error is the body of D-50, never a stack trace or a secret.
 * Bodies are never logged (the pairing body holds the code).
 */
public final class Management
{
	private static final Logger log = LoggerFactory.getLogger(Management.class);
	private static final String DLQ = "/cif/v1/dlq/";
	private static final String TEST = "/cif/v1/test/";

	/**
	 * Request received by the listener.
	 *
	 * @param method            HTTP method
	 * @param path              path under <code>listen.context</code>, e.g. <code>/cif/v1/health</code>
	 * @param headers           headers, names in any case
	 * @param body              body, empty for none
	 * @param clientCertificate client certificate of the TLS session, <code>null</code> when none was presented
	 * @param query             raw query string, <code>null</code> for none
	 */
	public record Request(String method, String path, Map<String, String> headers, byte[] body, X509Certificate clientCertificate,
						  String query)
	{
		/**
		 * Create a request without query string.
		 *
		 * @param method            method
		 * @param path              path
		 * @param headers           headers
		 * @param body              body
		 * @param clientCertificate client certificate
		 */
		public Request(String method, String path, Map<String, String> headers, byte[] body, X509Certificate clientCertificate)
		{
			this(method, path, headers, body, clientCertificate, null);
		}

		/**
		 * Makes a case-insensitive copy of the headers.
		 *
		 * @param method            method
		 * @param path              path
		 * @param headers           headers
		 * @param body              body
		 * @param clientCertificate client certificate
		 * @param query             query string
		 */
		public Request
		{
			Map<String, String> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
			if (headers != null) copy.putAll(headers);
			headers = copy;
			body = body != null ? body : new byte[0];
		}

		/**
		 * Get a header.
		 *
		 * @param name header name
		 * @return value, <code>null</code> when missing
		 */
		public String header(String name)
		{
			return headers.get(name);
		}

		/**
		 * Get a parameter of the query string.
		 *
		 * @param name parameter name
		 * @return decoded value, <code>null</code> when missing
		 */
		public String parameter(String name)
		{
			if (query == null || query.isEmpty()) return null;
			for (String pair : query.split("&"))
			{
				int equals = pair.indexOf('=');
				String key = URLDecoder.decode(equals >= 0 ? pair.substring(0, equals) : pair, StandardCharsets.UTF_8);
				if (key.equals(name)) return equals >= 0 ? URLDecoder.decode(pair.substring(equals + 1), StandardCharsets.UTF_8) : "";
			}
			return null;
		}
	}

	/**
	 * Reply of the API.
	 *
	 * @param status  HTTP status
	 * @param body    JSON body
	 * @param headers additional headers
	 */
	public record Reply(int status, String body, Map<String, String> headers)
	{
		/**
		 * Makes a copy of the headers.
		 *
		 * @param status  status
		 * @param body    body
		 * @param headers headers
		 */
		public Reply
		{
			headers = headers != null ? Map.copyOf(headers) : Map.of();
		}
	}

	/**
	 * Operations of the node used by the API.
	 */
	public interface Node
	{
		/**
		 * Get the state of the connection to the instance.
		 *
		 * @return <code>true</code> when the node runs and its last call to CIF succeeded
		 */
		boolean isUp();

		/**
		 * Reload the configuration from CIF.
		 *
		 * @return new snapshot
		 */
		AgentConfig refresh();

		/**
		 * Get the dead-letter queues of the profiles.
		 *
		 * @return service
		 * @throws PlatformException CIF-503 while the asynchronous channel does not run
		 */
		default DeadLetters deadLetters()
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "channel", "asynchronous channel not running");
		}

		/**
		 * Get the configuration loaded from CIF.
		 *
		 * @return snapshot, <code>null</code> before the first load
		 */
		default AgentConfig configuration()
		{
			return null;
		}

		/**
		 * Test the connection of the connector instance of a profile (D-33).
		 *
		 * @param profile    profile
		 * @param healthPath optional health path
		 * @return steps
		 */
		default List<TestStep> test(AgentConfig.Profile profile, String healthPath)
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "connector", "connectivity test not available");
		}

		/**
		 * Get the connectors deployed on the node (D-66).
		 *
		 * @return descriptors
		 */
		default List<ConnectorDescriptor> catalog()
		{
			return List.of();
		}
	}

	private final Supplier<PontisConfig> config;
	private final PairingService pairing;
	private final LocalSecretStore store;
	private final Node node;
	private final Supplier<X509Certificate> pinnedCertificate;
	private final String version;
	private final Instant startedAt = Instant.now();
	private final Analyze analyze;
	private final DeadLetter deadLetter;
	private final Connector connector;
	private final Secret secret;
	private volatile TokenService tokens;

	/**
	 * Create the API.
	 *
	 * @param config            current configuration
	 * @param pairing           pairing service
	 * @param store             local secrets store (password of <code>auth.system.user</code>)
	 * @param node              node
	 * @param pinnedCertificate client certificate of the paired instance, <code>null</code> when CIF gave none
	 * @param analyzer          analyzer of the transform sources
	 * @param version           version of Pontis
	 */
	public Management(Supplier<PontisConfig> config, PairingService pairing, LocalSecretStore store, Node node,
						 Supplier<X509Certificate> pinnedCertificate, TransformAnalyzer analyzer, String version)
	{
		this.analyze = new Analyze(analyzer);
		this.deadLetter = new DeadLetter(node);
		this.connector = new Connector(config, node);
		this.secret = new Secret(store, node);
		this.config = config;
		this.pairing = pairing;
		this.store = store;
		this.node = node;
		this.pinnedCertificate = pinnedCertificate;
		this.version = version;
	}

	/**
	 * Set the token registry: with <code>sync.auth.type = OAUTH2</code> the calls of CIF carry a bearer token of
	 * <code>/pontis/auth/token</code> (D-102).
	 *
	 * @param tokens token registry
	 */
	public void setTokens(TokenService tokens)
	{
		this.tokens = tokens;
	}

	/**
	 * Handle a request.
	 *
	 * @param request request
	 * @return reply
	 */
	public Reply handle(Request request)
	{
		long start = System.nanoTime();
		Reply reply;
		try
		{
			reply = route(request);
		}
		catch (PlatformException e)
		{
			reply = Replies.error(e);
		}
		catch (IllegalStateException e)
		{
			reply = Replies.error(new PlatformException(PlatformException.Code.CIF_503, "node", Masking.mask(e.getMessage())));
		}
		catch (RuntimeException e)
		{
			log.error("Management call {} {} failed: {}", request.method(), request.path(), e.getClass().getName());
			reply = Replies.error(new PlatformException(PlatformException.Code.CIF_500, null, "internal error"));
		}

		log.info("{} {} -> {} ({} ms)", request.method(), request.path(), reply.status(), (System.nanoTime() - start) / 1000000);
		return reply;
	}

	private Reply route(Request request)
	{
		String path = request.path().endsWith("/") && request.path().length() > 1
				? request.path().substring(0, request.path().length() - 1) : request.path();
		String method = request.method();

		if (path.equals("/cif/v1/pairing"))
		{
			Replies.allow(method, "POST");
			checkContract(request, false);
			return Replies.json(202, pairing.start(Replies.read(request)));
		}
		if (path.equals("/cif/v1/health"))
		{
			Replies.allow(method, "GET");
			authenticate(request);
			return health();
		}
		if (path.equals("/cif/v1/analyze"))
		{
			Replies.allow(method, "POST");
			authenticate(request);
			return analyze.handle(Replies.read(request));
		}
		if (path.equals("/cif/v1/tokens/revoke"))
		{
			Replies.allow(method, "POST");
			authenticate(request);
			return revokeTokens(Replies.read(request));
		}
		if (path.startsWith(TEST))
		{
			Replies.allow(method, "POST");
			authenticate(request);
			return connector.test(path.substring(TEST.length()), Replies.read(request));
		}
		if (path.equals("/cif/v1/secrets"))
		{
			Replies.allow(method, "POST");
			authenticate(request);
			return secret.handle(Replies.read(request));
		}
		if (path.equals("/cif/v1/connectors"))
		{
			Replies.allow(method, "GET");
			authenticate(request);
			return connector.connectors();
		}
		if (path.startsWith(DLQ))
		{
			authenticate(request);
			return deadLetter.handle(request, method, path.substring(DLQ.length()));
		}
		if (path.equals("/refresh-config"))
		{
			Replies.allow(method, "POST");
			authenticate(request);
			return refresh(Replies.read(request));
		}

		throw new PlatformException(PlatformException.Code.CIF_404, "path", "unknown path " + path);
	}

	/**
	 * Check a call of CIF: contract version, paired instance (<code>X-CIF-Instance</code>), client certificate pinned at
	 * the pairing, then the credentials of <code>sync.auth.type</code>: <code>BASIC</code>, Basic authentication of
	 * <code>auth.system.user</code> with its password in the local store; <code>OAUTH2</code>, bearer token issued to
	 * <code>auth.system.user</code> by <code>/pontis/auth/token</code> (scope <code>cif</code>, D-102).
	 *
	 * @param request request
	 * @throws PlatformException CIF-400 (HTTP 426) for the contract, CIF-403 for the instance or the certificate, CIF-401 for
	 *                      the credentials
	 */
	public void authenticate(Request request)
	{
		checkContract(request, true);
		pairing.checkInstance(request.header(PlatformClient.HEADER_INSTANCE));

		X509Certificate pinned = pinnedCertificate.get();
		if (pinned != null)
		{
			X509Certificate presented = request.clientCertificate();
			try
			{
				if (presented == null || !MessageDigest.isEqual(pinned.getEncoded(), presented.getEncoded()))
				{
					throw new PlatformException(PlatformException.Code.CIF_403, "certificate", "client certificate is not the one of the paired instance");
				}
			}
			catch (CertificateEncodingException e)
			{
				throw new PlatformException(PlatformException.Code.CIF_403, "certificate", "client certificate not readable");
			}
		}

		String authorization = request.header("Authorization");
		if (!"BASIC".equalsIgnoreCase(config.get().get(PontisConfig.SYNC_AUTH_TYPE, "OAUTH2")))
		{
			TokenService current = tokens;
			if (current == null || authorization == null || !authorization.regionMatches(true, 0, "Bearer ", 0, 7))
			{
				throw new PlatformException(PlatformException.Code.CIF_401, "authentication", "Bearer token required");
			}
			current.validate(authorization.substring(7).trim(), Clients.PLATFORM);
			return;
		}

		String user = config.get().get(PontisConfig.AUTH_SYSTEM_USER);
		if (user == null || authorization == null || !authorization.regionMatches(true, 0, "Basic ", 0, 6))
		{
			throw new PlatformException(PlatformException.Code.CIF_401, "authentication", "Basic authentication required");
		}

		String decoded;
		try
		{
			decoded = new String(Base64.getDecoder().decode(authorization.substring(6).trim()), StandardCharsets.UTF_8);
		}
		catch (IllegalArgumentException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_401, "authentication", "authentication refused");
		}

		int colon = decoded.indexOf(':');
		String expected;
		try
		{
			expected = new SecretResolver(store).credential(PontisConfig.AUTH_SYSTEM_PASSWORD, config.get().get(PontisConfig.AUTH_SYSTEM_PASSWORD));
		}
		catch (PlatformException e)
		{
			log.error("Call of CIF refused: {}", e.getMessage());
			throw new PlatformException(PlatformException.Code.CIF_401, "authentication", "authentication refused");
		}
		boolean userOk = colon > 0 && MessageDigest.isEqual(user.getBytes(StandardCharsets.UTF_8),
				decoded.substring(0, colon).getBytes(StandardCharsets.UTF_8));
		boolean passwordOk = colon > 0 && MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
				decoded.substring(colon + 1).getBytes(StandardCharsets.UTF_8));
		if (!userOk || !passwordOk) throw new PlatformException(PlatformException.Code.CIF_401, "authentication", "authentication refused");
	}

	private static void checkContract(Request request, boolean required)
	{
		String contract = request.header(PlatformClient.HEADER_CONTRACT);
		if (contract == null && !required) return;
		if (contract == null || !Envelope.CONTRACT_VERSIONS.contains(contract.trim()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, PlatformException.REASON_CONTRACT, "contract version not supported: " + contract);
		}
	}

	private Reply health()
	{
		PontisConfig current = config.get();
		boolean up = node.isUp();

		ObjectNode body = Replies.MAPPER.createObjectNode();
		body.put("status", up ? "up" : "down");
		body.put("nodeId", current.getNodeId());
		body.put("agent", current.getAgent());
		body.put("version", version);
		body.putArray("contractVersions").add(Envelope.CONTRACT_VERSION);
		body.put("startedAt", startedAt.toString());
		return Replies.json(up ? 200 : 503, body);
	}

	/**
	 * Revocation of tokens (2.9): <code>{interfaceId, clientId, requestedBy}</code>, at least one of the first two.
	 */
	private Reply revokeTokens(JsonNode request)
	{
		String interfaceId = request.path("interfaceId").asText(null);
		String clientId = request.path("clientId").asText(null);
		if ((interfaceId == null || interfaceId.isEmpty()) && (clientId == null || clientId.isEmpty()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "body", "interfaceId or clientId required");
		}
		TokenService current = tokens;
		int revoked = current == null ? 0 : current.revoke(interfaceId == null || interfaceId.isEmpty() ? null : interfaceId,
				clientId == null || clientId.isEmpty() ? null : clientId, "requested by " + request.path("requestedBy").asText("cif"));
		ObjectNode body = Replies.MAPPER.createObjectNode();
		body.put("revoked", revoked);
		return Replies.json(200, body);
	}

	private Reply refresh(JsonNode request)
	{
		AgentConfig loaded = node.refresh();
		List<String> requested = new ArrayList<>();
		for (JsonNode profile : request.path("profiles"))
		{
			requested.add(profile.asText());
		}
		log.info("Configuration refresh requested by {} ({}): {}", request.path("requestedBy").asText("?"),
				request.path("reason").asText("-"), requested.isEmpty() ? "all profiles" : requested);

		ObjectNode body = Replies.MAPPER.createObjectNode();
		body.put("nodeId", config.get().getNodeId());
		body.put("configVersion", loaded.version());
		ArrayNode applied = body.putArray("applied");
		ArrayNode errors = body.putArray("errors");
		SecretResolver resolver = new SecretResolver(store);

		for (String interfaceId : loaded.interfaceIds())
		{
			if (!requested.isEmpty() && !requested.contains(interfaceId)) continue;

			AgentConfig.Profile profile = loaded.profile(interfaceId);
			if (profile == null)
			{
				errors.addObject().put("profile", interfaceId).put("code", PlatformException.Code.CIF_500.code())
						.put("message", loaded.errors().get(interfaceId));
				continue;
			}

			List<String> missing = resolver.missing(profile.secretReferences());
			if (!missing.isEmpty())
			{
				errors.addObject().put("profile", interfaceId).put("code", PlatformException.Code.CIF_424.code())
						.put("message", "secret missing: " + String.join(", ", missing));
			}
			applied.add(interfaceId);
		}
		for (String interfaceId : requested)
		{
			if (!loaded.interfaceIds().contains(interfaceId))
			{
				errors.addObject().put("profile", interfaceId).put("code", PlatformException.Code.CIF_404.code())
						.put("message", "profile not active or not assigned to agent " + loaded.agent());
			}
		}

		return Replies.json(200, body);
	}

}

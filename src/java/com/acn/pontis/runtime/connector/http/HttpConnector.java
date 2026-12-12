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
import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.acn.pontis.runtime.security.Clients;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.entity.mime.HttpMultipartMode;
import org.apache.hc.client5.http.entity.mime.MultipartEntityBuilder;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.io.support.ClassicRequestBuilder;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLException;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Built-in <code>http</code> connector (D-82, D-97): REST and SOAP calls to the external system of a profile with
 * Apache HttpClient 5.
 * <ul>
 * 	<li>URL: <code>outbound.scheme://outbound.host[:outbound.port]</code> + <code>outbound.path</code> + the outbound
 * 	URI of the message (relative).</li>
 * 	<li>Method: message setting <code>method</code>, else by message type (CreateEntry POST, UpdateEntry PATCH,
 * 	GetEntry / GetEntryList GET); SOAP when the message has a <code>soapAction</code> (POST, SOAP 1.1 or 1.2).</li>
 * 	<li>Authentication (rule 8, built here only): none, Basic, OAuth2 (token renewed once on a 401), API key in a
 * 	header or a query parameter; mutual TLS and proxy in {@link HttpClientPool}.</li>
 * 	<li>Answers: 2xx success; 408, 429, 502, 503, 504 and connection failures are thrown as retryable (429 / 503 with
 * 	<code>Retry-After</code>); 401 / 403 are thrown, not retryable; other answers are returned as faults for the FAULT
 * 	transformations (500 and above retryable by default).</li>
 * </ul>
 * Nothing of the body, of the query or of the headers values is logged.
 */
public final class HttpConnector implements PontisConnector
{
	private static final Logger log = LoggerFactory.getLogger(HttpConnector.class);

	/** Code of the connector. */
	public static final String NAME = "http";

	static final String SCHEME = "outbound.scheme";
	static final String HOST = "outbound.host";
	static final String PORT = "outbound.port";
	static final String PATH = "outbound.path";
	static final String AUTH_TYPE = "outbound.authType";
	static final String AUTH_PATH = "outbound.authPath";
	static final String USERNAME = "outbound.username";
	static final String PASSWORD = "outbound.password";
	static final String OAUTH_GRANT = "outbound.oauth.grant";
	static final String OAUTH_SCOPE = "outbound.oauth.scope";
	static final String OAUTH_USER = "outbound.oauth.user";
	static final String OAUTH_USER_PASSWORD = "outbound.oauth.userPassword";
	static final String OAUTH_PRIVATE_KEY = "outbound.oauth.privateKey";
	static final String OAUTH_AUDIENCE = "outbound.oauth.audience";
	static final String API_KEY_NAME = "outbound.apiKey.name";
	static final String API_KEY_IN = "outbound.apiKey.in";
	static final String PROXY_TYPE = "outbound.proxy.type";
	static final String PROXY_HOST = "outbound.proxy.host";
	static final String PROXY_PORT = "outbound.proxy.port";
	static final String PROXY_USERNAME = "outbound.proxy.username";
	static final String PROXY_PASSWORD = "outbound.proxy.password";
	/** Message setting of an inbound asynchronous message: interval of the polling, e.g. 5m; empty: no polling (D-117). */
	public static final String POLL_INTERVAL = "poll.interval";
	/** Message setting: path of the list read by the polling, relative to the base URL. */
	public static final String POLL_PATH = "poll.path";
	/** Message setting: query of the changes since the last poll, <code>{since}</code> replaced (URL encoded). */
	public static final String POLL_FILTER = "poll.filter";
	/** Message setting: field of an item with the time of its last change. */
	public static final String POLL_TIME_FIELD = "poll.timeField";
	static final String METHOD = "method";
	static final String SOAP_ACTION = "soapAction";
	static final String SOAP_VERSION = "soapVersion";
	static final String ATTACHMENTS_MODE = "attachments.mode";
	static final String ATTACHMENTS_FIELD = "attachments.field";
	static final String ATTACHMENTS_PATH = "attachments.path";
	private static final ObjectMapper JSON = new ObjectMapper();

	/** Largest answer read, in bytes. */
	public static final int MAX_ANSWER = 16 * 1024 * 1024;

	private static final Duration MAX_RETRY_AFTER = Duration.ofHours(1);

	private final ConnectorDescriptor descriptor;
	private final HttpClientPool clients;
	private final OAuthTokens tokens;
	private final Clock clock;

	/**
	 * Create the connector.
	 *
	 * @param version     version of Pontis
	 * @param keystoreDir directory of the client keystores (<code>keystore.dir</code>)
	 * @param secret      value of a local secret by alias (keystore passwords), <code>null</code> when it is not set
	 * @param clock       clock
	 */
	public HttpConnector(String version, Supplier<Path> keystoreDir, Function<String, char[]> secret, Clock clock)
	{
		this.descriptor = descriptor(version);
		this.clients = new HttpClientPool(keystoreDir, secret);
		this.tokens = new OAuthTokens(clock);
		this.clock = clock;
	}

	@Override
	public ConnectorDescriptor descriptor()
	{
		return descriptor;
	}

	@Override
	public ConnectorResult execute(ConnectorCall call)
	{
		CloseableHttpClient client = clients.client(call);
		String base = base(call);
		String url = url(call, base);
		if ("GetEntryList".equals(call.messageType()) && !"none".equalsIgnoreCase(call.messageSetting(HttpPaging.TYPE, "none")))
		{
			return new HttpPaging(call, base).run(url, page -> exchange(call, client, base, page));
		}
		return exchange(call, client, base, url);
	}

	/**
	 * Connectivity test (D-33): <code>dns</code> (name of <code>outbound.host</code>), <code>tls</code> or
	 * <code>tcp</code> (a <code>HEAD</code> on the base URL through the pool of the profile: proxy, trust store and
	 * client certificate; any HTTP status means the connection works), <code>token</code> (a new OAuth2 token, when
	 * configured) and <code>health</code> (a <code>GET</code> on the URI of the call with the authentication, when
	 * given; status below 400). The first failed step stops the test.
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		long start = System.nanoTime();
		String base;
		URI uri;
		try
		{
			base = base(call);
			uri = URI.create(base);
			if (uri.getHost() == null) throw HttpClientPool.config("outbound.host has no host name");
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed("config", start, e));
			return steps;
		}
		catch (IllegalArgumentException e)
		{
			steps.add(TestStep.failed("config", start, HttpClientPool.config("outbound.host is not a valid URL")));
			return steps;
		}

		start = System.nanoTime();
		try
		{
			InetAddress[] addresses = InetAddress.getAllByName(uri.getHost());
			steps.add(TestStep.ok("dns", start, addresses.length + " address(es)"));
		}
		catch (UnknownHostException e)
		{
			steps.add(TestStep.failed("dns", start, ioFailure(uri.getHost(), e)));
			return steps;
		}

		String connect = "https".equalsIgnoreCase(uri.getScheme()) ? "tls" : "tcp";
		start = System.nanoTime();
		CloseableHttpClient client;
		try
		{
			client = clients.client(call);
			HttpClientContext context = HttpClientContext.create();
			context.setRequestConfig(RequestConfig.custom().setResponseTimeout(Timeout.of(call.timeout()))
					.setConnectionRequestTimeout(Timeout.ofSeconds(5)).build());
			int status = client.execute(ClassicRequestBuilder.head(base).build(), context, response -> response.getCode());
			steps.add(TestStep.ok(connect, start, "HTTP " + status));
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed(connect, start, e));
			return steps;
		}
		catch (IOException e)
		{
			steps.add(TestStep.failed(connect, start, ioFailure(uri.getHost(), e)));
			return steps;
		}

		if ("oauth2".equalsIgnoreCase(call.setting(AUTH_TYPE, "none")))
		{
			start = System.nanoTime();
			try
			{
				tokens.invalidate(call);
				tokens.token(call, client, base);
				steps.add(TestStep.ok("token", start, null));
			}
			catch (ConnectorException e)
			{
				steps.add(TestStep.failed("token", start, e));
				return steps;
			}
		}

		if (call.uri() == null || call.uri().isEmpty())
		{
			steps.add(TestStep.skipped("health", "no health path"));
			return steps;
		}
		start = System.nanoTime();
		try
		{
			ConnectorCall health = new ConnectorCall(call.interfaceId(), call.correlationId(), null, "GetEntry", call.uri(), call.settings(),
					call.secretSettings(), Map.of(METHOD, "GET"), call.headers(), null, null, call.timeout(), call.trustCertificate(),
					call.clientCertAlias(), List.of());
			ConnectorResult result = exchange(health, client, base, url(health, base));
			if (result.status() >= 400)
			{
				steps.add(TestStep.failed("health", start, new ConnectorException("CIF-502", "http", "HTTP " + result.status()
						+ " on the health path", false)));
			}
			else steps.add(TestStep.ok("health", start, "HTTP " + result.status()));
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed("health", start, e));
		}
		return steps;
	}

	/**
	 * One request with its authentication: a 401 renews the OAuth2 token once; 401 and 403 are thrown.
	 */
	private ConnectorResult exchange(ConnectorCall call, CloseableHttpClient client, String base, String url)
	{
		ConnectorResult result = send(call, client, base, url);
		if (result.status() == 401 && "oauth2".equalsIgnoreCase(call.setting(AUTH_TYPE, "none")))
		{
			log.info("{} {}: HTTP 401, OAuth2 token renewed", call.interfaceId(), call.correlationId());
			tokens.invalidate(call);
			result = send(call, client, base, url);
		}
		if (result.status() == 401 || result.status() == 403)
		{
			throw new ConnectorException("CIF-" + result.status(), "http", "HTTP " + result.status() + " from " + call.setting(HOST, "?")
					+ ": access refused", false);
		}
		return result;
	}

	private ConnectorResult send(ConnectorCall call, CloseableHttpClient client, String base, String target)
	{
		boolean soap = call.messageSetting(SOAP_ACTION, null) != null;
		String method = soap ? "POST" : call.messageSetting(METHOD, method(call.messageType())).toUpperCase();
		String url = target;

		String auth = call.setting(AUTH_TYPE, "none").toLowerCase();
		if ("apikey".equals(auth) && "query".equalsIgnoreCase(call.setting(API_KEY_IN, "header")))
		{
			url = url + (url.contains("?") ? "&" : "?") + encode(apiKeyName(call)) + "=" + encode(call.setting(PASSWORD, ""));
		}

		ClassicRequestBuilder builder = ClassicRequestBuilder.create(method).setUri(url);
		for (Map.Entry<String, String> header : call.headers().entrySet())
		{
			// with files the entity sets its own content type (multipart boundary, or JSON)
			if (!call.files().isEmpty() && "Content-Type".equalsIgnoreCase(header.getKey())) continue;
			builder.addHeader(header.getKey(), header.getValue());
		}
		if (!has(call, "Accept")) builder.addHeader("Accept", soap ? "text/xml, application/soap+xml" : "application/json, application/xml;q=0.9, */*;q=0.1");

		switch (auth)
		{
			case "none":
				break;
			case "basic":
				builder.addHeader("Authorization", "Basic " + Base64.getEncoder().encodeToString((call.setting(USERNAME, "") + ":"
						+ call.setting(PASSWORD, "")).getBytes(StandardCharsets.UTF_8)));
				break;
			case "oauth2":
				builder.addHeader("Authorization", "Bearer " + tokens.token(call, client, base));
				break;
			case "apikey":
				if (!"query".equalsIgnoreCase(call.setting(API_KEY_IN, "header"))) builder.addHeader(apiKeyName(call), call.setting(PASSWORD, ""));
				break;
			default:
				throw HttpClientPool.config("outbound.authType must be none, basic, oauth2 or apikey");
		}

		boolean bodyless = "GET".equals(method) || "DELETE".equals(method) || "HEAD".equals(method);
		if (!call.files().isEmpty())
		{
			if (soap) throw HttpClientPool.config("files are not sent on SOAP calls in this release");
			if (bodyless) throw HttpClientPool.config("files need a method with a body, not " + method);
			builder.setEntity(files(call));
		}
		else if (call.body() != null && !bodyless)
		{
			ContentType type = contentType(call, soap);
			builder.setEntity(call.body(), type);
			if (soap && "1.1".equals(call.messageSetting(SOAP_VERSION, "1.1")))
			{
				builder.addHeader("SOAPAction", "\"" + call.messageSetting(SOAP_ACTION, "") + "\"");
			}
		}

		ClassicHttpRequest request = builder.build();
		HttpClientContext context = HttpClientContext.create();
		context.setRequestConfig(RequestConfig.custom().setResponseTimeout(Timeout.of(call.timeout()))
				.setConnectionRequestTimeout(Timeout.ofSeconds(5)).build());

		long start = System.nanoTime();
		try
		{
			return client.execute(request, context, response -> answer(call, method, response, start));
		}
		catch (ConnectorException e)
		{
			throw e;
		}
		catch (IOException e)
		{
			throw ioFailure(call.setting(HOST, "the external system"), e);
		}
	}

	private ConnectorResult answer(ConnectorCall call, String method, ClassicHttpResponse response, long start) throws IOException
	{
		int status = response.getCode();
		Map<String, String> headers = new LinkedHashMap<>();
		for (Header header : response.getHeaders())
		{
			String previous = headers.get(header.getName());
			// several cookies: one per line (an expiry date has a comma)
			if (previous != null && "Set-Cookie".equalsIgnoreCase(header.getName())) headers.put(header.getName(), previous + "\n" + header.getValue());
			else headers.putIfAbsent(header.getName(), header.getValue());
		}
		HttpEntity entity = response.getEntity();
		String body = read(entity);
		String contentType = entity != null ? entity.getContentType() : null;
		log.debug("{} {}: {} {} -> HTTP {} ({} ms)", call.interfaceId(), call.correlationId(), method, call.setting(HOST, "?"), status,
				(System.nanoTime() - start) / 1000000);

		String host = call.setting(HOST, "the external system");
		if (status >= 200 && status < 300) return ConnectorResult.ok(status, headers, body, contentType);
		if (status == 401 || status == 403) return ConnectorResult.fault(status, headers, body, contentType,
				new ConnectorException("CIF-" + status, "http", "HTTP " + status + " from " + host, false));
		if (status == 408 || status == 429 || status == 502 || status == 503 || status == 504)
		{
			throw new ConnectorException(transientCode(status), "http", "HTTP " + status + " from " + host, true,
					retryAfter(header(response, "Retry-After")), null);
		}
		return ConnectorResult.fault(status, headers, body, contentType,
				new ConnectorException("CIF-502", "http", "HTTP " + status + " from " + host, status >= 500));
	}

	private static String header(ClassicHttpResponse response, String name)
	{
		Header header = response.getFirstHeader(name);
		return header != null ? header.getValue() : null;
	}

	/**
	 * Delay of a <code>Retry-After</code> header (seconds or HTTP date), at most one hour.
	 */
	Duration retryAfter(String value)
	{
		if (value == null || value.isBlank()) return null;
		Duration delay;
		try
		{
			delay = Duration.ofSeconds(Long.parseLong(value.trim()));
		}
		catch (NumberFormatException e)
		{
			try
			{
				delay = Duration.between(clock.instant(), ZonedDateTime.parse(value.trim(), DateTimeFormatter.RFC_1123_DATE_TIME).toInstant());
			}
			catch (DateTimeParseException ignored)
			{
				return null;
			}
		}
		if (delay.isNegative()) return Duration.ZERO;
		return delay.compareTo(MAX_RETRY_AFTER) > 0 ? MAX_RETRY_AFTER : delay;
	}

	static String transientCode(int status)
	{
		if (status == 408 || status == 504) return "CIF-504";
		if (status == 429 || status == 503) return "CIF-503";
		return "CIF-502";
	}

	static ConnectorException ioFailure(String target, IOException e)
	{
		if (e instanceof SocketTimeoutException || e.getClass().getSimpleName().contains("Timeout"))
		{
			return new ConnectorException("CIF-504", "timeout", "no answer from " + target + " in time", true, null, null);
		}
		if (e instanceof UnknownHostException) return new ConnectorException("CIF-502", "connection", "unknown host " + target, true, null, null);
		if (e instanceof SSLException)
		{
			return new ConnectorException("CIF-502", "tls", "TLS failure with " + target + ": " + e.getMessage(), true, null, null);
		}
		return new ConnectorException("CIF-502", "connection", "connection to " + target + " failed: " + e.getClass().getSimpleName()
				+ (e.getMessage() != null ? " " + e.getMessage() : ""), true, null, null);
	}

	static String read(HttpEntity entity) throws IOException
	{
		if (entity == null) return null;
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		try (InputStream in = entity.getContent())
		{
			if (in == null) return null;
			byte[] buffer = new byte[8192];
			int n;
			while ((n = in.read(buffer)) > 0)
			{
				out.write(buffer, 0, n);
				if (out.size() > MAX_ANSWER) throw new ConnectorException("CIF-502", "http", "answer larger than " + MAX_ANSWER + " bytes", false);
			}
		}
		Charset charset = StandardCharsets.UTF_8;
		try
		{
			ContentType type = ContentType.parse(entity.getContentType());
			if (type != null && type.getCharset() != null) charset = type.getCharset();
		}
		catch (RuntimeException ignored)
		{
			// unknown charset: UTF-8
		}
		return out.toString(charset);
	}

	static String base(ConnectorCall call)
	{
		String host = call.setting(HOST, null);
		if (host == null) throw HttpClientPool.config("outbound.host is missing");
		String scheme = call.setting(SCHEME, "https").toLowerCase();
		if (!"https".equals(scheme) && !"http".equals(scheme)) throw HttpClientPool.config("outbound.scheme must be https or http");
		String port = call.setting(PORT, null);
		return join(scheme + "://" + host + (port != null ? ":" + port : ""), call.setting(PATH, ""));
	}

	private static String url(ConnectorCall call, String base)
	{
		String uri = call.uri();
		if (uri == null || uri.isEmpty()) return base;
		if (uri.matches("(?i)[a-z][a-z0-9+.-]*://.*")) throw HttpClientPool.config("the outbound URI of the message must be relative to outbound.host");
		return uri.startsWith("?") ? base + uri : join(base, uri);
	}

	/**
	 * Add or replace a query parameter of a URL.
	 *
	 * @param url   URL
	 * @param name  parameter
	 * @param value value, URL encoded here
	 * @return URL
	 */
	static String withQuery(String url, String name, String value)
	{
		String encoded = encode(name);
		String clean = url.replaceAll("([?&])" + Pattern.quote(encoded) + "=[^&]*(&|$)", "$1").replaceAll("[?&]$", "");
		return clean + (clean.contains("?") ? "&" : "?") + encoded + "=" + encode(value);
	}

	static String join(String base, String path)
	{
		if (path == null || path.isEmpty()) return base;
		boolean slashBase = base.endsWith("/");
		boolean slashPath = path.startsWith("/");
		if (slashBase && slashPath) return base + path.substring(1);
		if (!slashBase && !slashPath) return base + "/" + path;
		return base + path;
	}

	static String method(String messageType)
	{
		if ("UpdateEntry".equals(messageType)) return "PATCH";
		if ("GetEntry".equals(messageType) || "GetEntryList".equals(messageType)) return "GET";
		if ("DeleteEntry".equals(messageType)) return "DELETE";
		return "POST";
	}

	/**
	 * Body with the files of the message (D-99): multipart (part <code>payload</code> with the OUT body, one part per
	 * file named <code>attachments.field</code>) or base64 in the JSON body at <code>attachments.path</code>.
	 */
	private static HttpEntity files(ConnectorCall call)
	{
		String mode = call.messageSetting(ATTACHMENTS_MODE, "multipart");
		if ("multipart".equals(mode))
		{
			MultipartEntityBuilder multipart = MultipartEntityBuilder.create().setMode(HttpMultipartMode.EXTENDED).setCharset(StandardCharsets.UTF_8)
					.setContentType(ContentType.create("multipart/form-data", StandardCharsets.UTF_8));
			if (call.body() != null) multipart.addTextBody("payload", call.body(), contentType(call, false));
			String field = call.messageSetting(ATTACHMENTS_FIELD, "file");
			for (ConnectorFile file : call.files())
			{
				multipart.addBinaryBody(field, file.content(), ContentType.parse(file.contentType()), file.name());
			}
			return multipart.build();
		}
		if (!"base64".equals(mode)) throw HttpClientPool.config("attachments.mode must be multipart or base64");

		try
		{
			JsonNode root = call.body() == null || call.body().isBlank() ? JSON.createObjectNode() : JSON.readTree(call.body());
			if (!root.isObject()) throw HttpClientPool.config("base64 files need a JSON object body");
			String[] steps = call.messageSetting(ATTACHMENTS_PATH, "attachments").split("\\.");
			ObjectNode parent = (ObjectNode) root;
			for (int i = 0; i < steps.length - 1; i++)
			{
				JsonNode child = parent.get(steps[i]);
				if (child == null || !child.isObject()) child = parent.putObject(steps[i]);
				parent = (ObjectNode) child;
			}
			ArrayNode list = parent.putArray(steps[steps.length - 1]);
			for (ConnectorFile file : call.files())
			{
				list.addObject().put("name", file.name()).put("contentType", file.contentType()).put("size", file.content().length)
						.put("sha256", file.sha256()).put("content", Base64.getEncoder().encodeToString(file.content()));
			}
			return new StringEntity(JSON.writeValueAsString(root), ContentType.APPLICATION_JSON);
		}
		catch (JsonProcessingException e)
		{
			throw HttpClientPool.config("base64 files need a JSON body");
		}
	}

	private static ContentType contentType(ConnectorCall call, boolean soap)
	{
		if (soap)
		{
			if ("1.2".equals(call.messageSetting(SOAP_VERSION, "1.1")))
			{
				return ContentType.create("application/soap+xml", StandardCharsets.UTF_8)
						.withParameters(new BasicNameValuePair("action", call.messageSetting(SOAP_ACTION, "")));
			}
			return ContentType.create("text/xml", StandardCharsets.UTF_8);
		}
		for (Map.Entry<String, String> header : call.headers().entrySet())
		{
			if ("Content-Type".equalsIgnoreCase(header.getKey())) return ContentType.parse(header.getValue());
		}
		return ContentType.create(call.contentType() != null ? call.contentType() : "application/json", StandardCharsets.UTF_8);
	}

	private static boolean has(ConnectorCall call, String name)
	{
		for (String header : call.headers().keySet())
		{
			if (header.equalsIgnoreCase(name)) return true;
		}
		return false;
	}

	private static String apiKeyName(ConnectorCall call)
	{
		String name = call.setting(API_KEY_NAME, null);
		if (name == null) throw HttpClientPool.config("outbound.apiKey.name is missing for the API key authentication");
		return name;
	}

	private static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	/**
	 * Drop the client and tokens of a profile that is no longer loaded.
	 *
	 * @param interfaceId profile
	 */
	public void remove(String interfaceId)
	{
		clients.remove(interfaceId);
		tokens.remove(interfaceId);
	}

	/**
	 * Close the clients.
	 */
	public void close()
	{
		clients.close();
	}

	private static ConnectorDescriptor descriptor(String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		properties.add(instance(SCHEME, "Outbound scheme", PropertyDescriptor.Type.CHOICE, false, "https", List.of("https", "http"), false, order += 10,
				"https; http only for a test system"));
		properties.add(instance(HOST, "Outbound host", PropertyDescriptor.Type.STRING, true, null, null, true, order += 10, "Host of the external system"));
		properties.add(instance(PORT, "Outbound port", PropertyDescriptor.Type.INTEGER, false, null, null, true, order += 10, "Port, default of the scheme"));
		properties.add(instance(PATH, "Outbound path", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10, "Base path of the API"));
		properties.add(instance(AUTH_TYPE, "Outbound AuthType", PropertyDescriptor.Type.CHOICE, true, "none", List.of("none", "basic", "oauth2", "apikey"),
				false, order += 10, "Authentication of Pontis towards the external system"));
		properties.add(instance(AUTH_PATH, "Outbound AuthPath", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10,
				"OAuth2 token path or URL"));
		properties.add(instance(USERNAME, "Outbound username", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10,
				"Basic: user; OAuth2: client ID"));
		properties.add(instance(PASSWORD, "Outbound password", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"Basic: password; OAuth2: client secret; API key: the key"));
		properties.add(instance(OAUTH_GRANT, "OAuth2 grant", PropertyDescriptor.Type.CHOICE, false, "client_credentials",
				List.of("client_credentials", "password", "jwt_bearer"), false, order += 10, "OAuth2 grant type"));
		properties.add(instance(OAUTH_SCOPE, "OAuth2 scope", PropertyDescriptor.Type.STRING, false, null, null, false, order += 10, "OAuth2 scope"));
		properties.add(instance(OAUTH_USER, "OAuth2 user", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10,
				"Resource owner of the password grant; subject of the JWT bearer grant"));
		properties.add(instance(OAUTH_USER_PASSWORD, "OAuth2 user password", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"Password of the resource owner"));
		properties.add(instance(OAUTH_PRIVATE_KEY, "OAuth2 private key", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"JWT bearer grant: RSA private key signing the assertion (PKCS#8 PEM)"));
		properties.add(instance(OAUTH_AUDIENCE, "OAuth2 audience", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10,
				"JWT bearer grant: aud of the assertion, e.g. https://login.salesforce.com"));
		properties.add(instance(API_KEY_NAME, "API key name", PropertyDescriptor.Type.STRING, false, null, null, false, order += 10,
				"Header or query parameter of the API key"));
		properties.add(instance(API_KEY_IN, "API key in", PropertyDescriptor.Type.CHOICE, false, "header", List.of("header", "query"), false,
				order += 10, "Where the API key is sent"));
		properties.add(instance(PROXY_TYPE, "Outbound proxy type", PropertyDescriptor.Type.CHOICE, false, "none", List.of("none", "http", "socks5"),
				true, order += 10, "Proxy towards the external system"));
		properties.add(instance(PROXY_HOST, "Outbound proxy host", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10, "Proxy host"));
		properties.add(instance(PROXY_PORT, "Outbound proxy port", PropertyDescriptor.Type.INTEGER, false, null, null, true, order += 10, "Proxy port"));
		properties.add(instance(PROXY_USERNAME, "Outbound proxy username", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10,
				"Proxy user"));
		properties.add(instance(PROXY_PASSWORD, "Outbound proxy password", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"Proxy password"));
		properties.add(inbound(Clients.AUTH_TYPE, "Inbound AuthType", PropertyDescriptor.Type.CHOICE, "basic", List.of("basic", "oauth2", "hmac"),
				order += 10, "Authentication required from the external system on /pontis/receive/{interfaceId} (oauth2: token of /pontis/auth/token)"));
		properties.add(inbound(Clients.USERNAME, "Inbound username", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Basic: user; OAuth2: client ID; HMAC: client name in the logs"));
		properties.add(inbound(Clients.PASSWORD, "Inbound password", PropertyDescriptor.Type.SECRET, null, null, order += 10,
				"Basic: password; OAuth2: client secret; HMAC: signing key"));
		properties.add(inbound(Clients.HMAC_HEADER, "HMAC header", PropertyDescriptor.Type.STRING, "X-Signature", null, order += 10,
				"Header of the signature of the body"));
		properties.add(inbound(Clients.HMAC_ALGORITHM, "HMAC algorithm", PropertyDescriptor.Type.CHOICE, "HmacSHA256",
				List.of("HmacSHA256", "HmacSHA512", "HmacSHA1"), order += 10, "Algorithm of the signature"));
		properties.add(inbound(Clients.HMAC_ENCODING, "HMAC encoding", PropertyDescriptor.Type.CHOICE, "hex", List.of("hex", "base64"), order += 10,
				"Encoding of the signature"));
		properties.add(inbound(Clients.HMAC_PREFIX, "HMAC prefix", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Prefix of the signature value, e.g. sha256="));
		properties.add(message(METHOD, "HTTP method", PropertyDescriptor.Type.CHOICE, null, List.of("GET", "POST", "PUT", "PATCH", "DELETE"), order += 10,
				"Overrides the method of the message type"));
		properties.add(message(SOAP_ACTION, "SOAPAction", PropertyDescriptor.Type.STRING, null, null, order += 10, "SOAP operation: the call is SOAP"));
		properties.add(message(SOAP_VERSION, "SOAP version", PropertyDescriptor.Type.CHOICE, "1.1", List.of("1.1", "1.2"), order += 10, "SOAP version"));
		properties.add(message(ATTACHMENTS_MODE, "Files mode", PropertyDescriptor.Type.CHOICE, "multipart", List.of("multipart", "base64"),
				order += 10, "How the files of the message are sent"));
		properties.add(message(ATTACHMENTS_FIELD, "Files part name", PropertyDescriptor.Type.STRING, "file", null, order += 10,
				"Multipart: name of the part of each file (the OUT body is the part payload)"));
		properties.add(message(ATTACHMENTS_PATH, "Files JSON path", PropertyDescriptor.Type.STRING, "attachments", null, order += 10,
				"Base64: dotted path of the files array in the JSON body"));
		properties.add(message(HttpPaging.TYPE, "Paging", PropertyDescriptor.Type.CHOICE, "none", List.of("none", "offset", "cursor", "nextLink"),
				order += 10, "Paging of a GetEntryList message"));
		properties.add(message(HttpPaging.ITEMS_PATH, "Paging items path", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Dotted path of the items array in a page, empty when the page is the array"));
		properties.add(message(HttpPaging.PAGE_SIZE, "Page size", PropertyDescriptor.Type.INTEGER, "100", null, order += 10, "Items per page"));
		properties.add(message(HttpPaging.LIMIT_PARAM, "Paging limit parameter", PropertyDescriptor.Type.STRING, "limit", null, order += 10,
				"Query parameter of the page size"));
		properties.add(message(HttpPaging.OFFSET_PARAM, "Paging offset parameter", PropertyDescriptor.Type.STRING, "offset", null, order += 10,
				"Query parameter of the offset"));
		properties.add(message(HttpPaging.CURSOR_PARAM, "Paging cursor parameter", PropertyDescriptor.Type.STRING, "cursor", null, order += 10,
				"Query parameter of the cursor"));
		properties.add(message(HttpPaging.CURSOR_PATH, "Paging cursor path", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Dotted path of the next cursor in a page"));
		properties.add(message(HttpPaging.NEXT_PATH, "Paging next link path", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Dotted path of the next link in a page, else the Link header"));
		properties.add(message(HttpPaging.TOTAL_HEADER, "Paging total header", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Offset paging: header with the total number of items, e.g. X-Total-Count"));
		properties.add(message(HttpPaging.MAX_PAGES, "Paging maximum pages", PropertyDescriptor.Type.INTEGER, "50", null, order += 10,
				"Beyond: FAILED CIF-413"));
		properties.addAll(pollProperties(order));
		return new ConnectorDescriptor(NAME, "HTTP (REST / SOAP)", version, ConnectorDescriptor.Directions.BOTH, "pontis",
				"REST and SOAP calls, inbound on /pontis/receive/{interfaceId}", properties);
	}

	/**
	 * Message settings of the polling of an inbound asynchronous message (D-117), shared with the tmf connector.
	 *
	 * @param order order of the last setting before them
	 * @return settings
	 */
	public static List<PropertyDescriptor> pollProperties(int order)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		properties.add(poll(POLL_INTERVAL, "Polling interval", PropertyDescriptor.Type.STRING, null, order += 10,
				"Inbound async message: reads the changes of the external system at this interval (e.g. 5m, at least 10s); empty: no polling"));
		properties.add(poll(POLL_PATH, "Polling path", PropertyDescriptor.Type.STRING, null, order += 10,
				"Path of the list read by the polling, relative to the base URL, e.g. troubleTicket"));
		properties.add(poll(POLL_FILTER, "Polling filter", PropertyDescriptor.Type.STRING, "lastUpdate.gt={since}", order += 10,
				"Query of the changes since the last poll; {since} is the time of the last change already delivered"));
		properties.add(poll(POLL_TIME_FIELD, "Polling time field", PropertyDescriptor.Type.STRING, "lastUpdate", order += 10,
				"Field of an item with the time of its last change"));
		return properties;
	}

	private static PropertyDescriptor poll(String name, String label, PropertyDescriptor.Type type, String defaultValue, int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL,
				PropertyDescriptor.Direction.INBOUND, false, defaultValue, null, null, false, order, description);
	}

	private static PropertyDescriptor instance(String name, String label, PropertyDescriptor.Type type, boolean mandatory, String defaultValue,
			List<String> choices, boolean environmentSpecific, int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL,
				PropertyDescriptor.Direction.OUTBOUND, mandatory, defaultValue, choices, null, environmentSpecific, order, description);
	}

	private static PropertyDescriptor inbound(String name, String label, PropertyDescriptor.Type type, String defaultValue, List<String> choices,
			int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL,
				PropertyDescriptor.Direction.INBOUND, false, defaultValue, choices, null, true, order, description);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue, List<String> choices,
			int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL,
				PropertyDescriptor.Direction.OUTBOUND, false, defaultValue, choices, null, false, order, description);
	}
}

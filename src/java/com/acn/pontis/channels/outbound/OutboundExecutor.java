package com.acn.pontis.channels.outbound;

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
import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.TestStep;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.connector.ConnectorRegistry;
import com.acn.pontis.runtime.security.SecretResolver;
import com.acn.pontis.runtime.transform.JsonPaths;
import com.acn.pontis.runtime.transform.TransformEngine;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Outbound execution of a message (D-97, LLD 2.4.8): defaults and mandatory attributes of the request, OUT
 * transformations, headers of the connector instance and of the message, outbound URI, call of the connector of the
 * profile, then IN transformations on success or FAULT transformations on an error answer. The response keeps the
 * header of the request (correlation, <code>chainDepth</code>).
 * <p>
 * Errors: an unknown message or a configuration error closes the message (not retryable); a transient failure of the
 * connector, or a FAULT result with a retryable code, is thrown for the redelivery of the profile route.
 */
public final class OutboundExecutor implements MessageExecutor
{
	private static final Logger log = LoggerFactory.getLogger(OutboundExecutor.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([^{}]+)\\}");

	/** Limit of a call when the profile has no <code>send_timeout</code>. */
	public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

	/** Largest file in MB when the profile has no <code>attachment_max_size</code>. */
	public static final int DEFAULT_MAX_MB = 10;

	private final ConnectorRegistry connectors;
	private final SecretResolver resolver;
	private final TransformEngine engine;
	private final Function<String, byte[]> attachments;

	/**
	 * Create the executor.
	 *
	 * @param connectors  connectors of the node
	 * @param resolver    resolver of the secrets of the settings
	 * @param engine      transformation engine
	 * @param attachments download of an attachment by sys_id (ServiceNow Attachment API), <code>null</code> when the
	 *                    node cannot transfer files
	 */
	public OutboundExecutor(ConnectorRegistry connectors, SecretResolver resolver, TransformEngine engine, Function<String, byte[]> attachments)
	{
		this.connectors = connectors;
		this.resolver = resolver;
		this.engine = engine;
		this.attachments = attachments;
	}

	@Override
	public Envelope execute(AgentConfig.Profile profile, Envelope request)
	{
		return execute(profile, request, null);
	}

	@Override
	public Envelope execute(AgentConfig.Profile profile, Envelope request, Duration limit)
	{
		String messageId = request.header().message();
		AgentConfig.Message message = profile.message(messageId);
		if (message == null) throw closed(PlatformException.Code.CIF_404, "message", "message " + messageId + " not active in profile " + profile.interfaceId());

		boolean simulated = Simulator.active(profile);
		AgentConfig.ConnectorInstance instance = profile.connector();
		if (instance == null && simulated)
		{
			instance = new AgentConfig.ConnectorInstance(null, "simulator", "simulator", "both", null, null, null, 0, List.of(), List.of());
		}
		if (instance == null) throw closed(PlatformException.Code.CIF_503, "connector", "profile " + profile.interfaceId() + " has no connector instance");
		PontisConnector connector = simulated ? null : connectors.get(instance.connector());
		if (connector == null && !simulated)
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "connector", "connector " + instance.connector() + " not deployed on this node");
		}
		String target = simulated ? "simulator" : instance.connector();

		Map<String, Object> attributes = request(message, request.attributes());
		Set<String> secrets = new HashSet<>();
		Map<String, String> settings = settings(instance, secrets);
		Map<String, String> messageSettings = messageSettings(message);
		Map<String, String> headers = headers(profile, instance, message, request, attributes, settings, secrets);
		String uri = uri(message.outboundUri(), attributes);

		List<ConnectorFile> files = files(profile, request.attachments());
		TransformEngine.Result rendered = engine.out(message, "request", attributes);
		Duration timeout = limit != null ? limit
				: profile.sendTimeout() != null && profile.sendTimeout() > 0 ? Duration.ofMillis(profile.sendTimeout()) : DEFAULT_TIMEOUT;

		ConnectorCall call = new ConnectorCall(profile.interfaceId(), request.header().correlationId(), messageId, message.messageType(), uri,
				settings, secrets, messageSettings, headers, rendered.body(), rendered.contentType(), timeout, instance.trustCertificate(),
				instance.clientCertAlias(), files);

		long start = System.nanoTime();
		ConnectorResult result;
		try
		{
			result = simulated ? Simulator.answer(message, call) : connector.execute(call);
		}
		catch (ConnectorException e)
		{
			log.warn("{} {} {}: {} failed after {} ms: {} {}", profile.interfaceId(), call.correlationId(), messageId, target,
					elapsed(start), e.getCode(), e.getMessage());
			throw failure(e);
		}
		log.info("{} {} {}: {} answered {} in {} ms", profile.interfaceId(), call.correlationId(), messageId, target,
				result.status(), elapsed(start));

		if (result.success())
		{
			Map<String, Object> response = blank(result.body()) ? new LinkedHashMap<>() : engine.in(message, "IN", "response", result.body());
			return request.success(response);
		}

		PlatformException error = failure(result.failure());
		if (!message.transformations("FAULT").isEmpty() && !blank(result.body()))
		{
			try
			{
				error = TransformEngine.fault(engine.in(message, "FAULT", "response", result.body()), error);
			}
			catch (PlatformException e)
			{
				log.warn("{} {} {}: FAULT transformation failed ({}), default error kept", profile.interfaceId(), call.correlationId(), messageId,
						e.getMessage());
			}
		}
		if (error.isRetryable()) throw error;
		return request.failed(error.toError());
	}

	/**
	 * Test the connection of the connector instance of a profile (D-33, management API 2.5), with its settings and
	 * secrets resolved on this node; the connection headers are not sent (they may need message attributes).
	 *
	 * @param profile    profile
	 * @param healthPath path tried with a <code>GET</code>, relative to the base URL, <code>null</code> for none
	 * @return steps; a secret not set on this node gives a failed <code>secrets</code> step
	 * @throws PlatformException CIF-404 without connector instance, CIF-503 when its connector is not deployed
	 */
	public List<TestStep> test(AgentConfig.Profile profile, String healthPath)
	{
		AgentConfig.ConnectorInstance instance = profile.connector();
		if (instance == null) throw new PlatformException(PlatformException.Code.CIF_404, "connector", "profile " + profile.interfaceId() + " has no connector instance");
		PontisConnector connector = connectors.get(instance.connector());
		if (connector == null) throw new PlatformException(PlatformException.Code.CIF_503, "connector", "connector " + instance.connector() + " not deployed on this node");

		long start = System.nanoTime();
		ConnectorCall call;
		try
		{
			call = instanceCall(profile, "test", "Test", blank(healthPath) ? null : healthPath);
		}
		catch (PlatformException e)
		{
			return List.of(new TestStep("secrets", TestStep.FAILED, elapsed(start), e.getCode().code(), e.getMessage()));
		}
		List<TestStep> steps = connector.test(call);
		log.info("{}: connectivity test of {} {} in {} ms", profile.interfaceId(), instance.connector(),
				steps.stream().anyMatch(step -> TestStep.FAILED.equals(step.status())) ? "failed" : "passed", elapsed(start));
		return steps;
	}

	/**
	 * Call without message on the connector instance of a profile: its settings with the secrets resolved, its
	 * certificates and the send timeout of the profile (connectivity test, TMF hub subscriptions).
	 *
	 * @param profile       profile with a connector instance
	 * @param correlationId text of the call in the logs, e.g. <code>hub</code>
	 * @param messageType   message type of the call
	 * @param uri           URI of the call, <code>null</code> for none
	 * @return call
	 * @throws PlatformException CIF-404 without connector instance, CIF-424 when a secret is not set on this node
	 */
	public ConnectorCall instanceCall(AgentConfig.Profile profile, String correlationId, String messageType, String uri)
	{
		AgentConfig.ConnectorInstance instance = profile.connector();
		if (instance == null) throw new PlatformException(PlatformException.Code.CIF_404, "connector", "profile " + profile.interfaceId() + " has no connector instance");
		Set<String> secrets = new HashSet<>();
		Map<String, String> settings = settings(instance, secrets);
		Duration timeout = profile.sendTimeout() != null && profile.sendTimeout() > 0 ? Duration.ofMillis(profile.sendTimeout()) : DEFAULT_TIMEOUT;
		return new ConnectorCall(profile.interfaceId(), correlationId, null, messageType, uri, settings, secrets, Map.of(), Map.of(), null, null,
				timeout, instance.trustCertificate(), instance.clientCertAlias(), List.of());
	}

	/**
	 * Attributes of the request with the defaults of the message; a missing mandatory attribute closes the message.
	 */
	private static Map<String, Object> request(AgentConfig.Message message, Map<String, Object> given)
	{
		Map<String, Object> attributes = new LinkedHashMap<>(given != null ? given : Map.of());
		Set<String> present = new HashSet<>();
		for (String name : attributes.keySet())
		{
			present.add(JsonPaths.generic(name));
		}

		for (AgentConfig.Attribute attribute : message.attributes("request"))
		{
			if (attribute.name().contains("[*]") || present.contains(attribute.name())) continue;
			if (attribute.defaultValue() != null && !attribute.defaultValue().isEmpty())
			{
				attributes.put(attribute.name(), typed(attribute.defaultValue(), attribute.type()));
			}
			else if (attribute.mandatory())
			{
				throw closed(PlatformException.Code.CIF_400, "attributes", "mandatory attribute " + attribute.name() + " missing");
			}
		}
		return attributes;
	}

	/**
	 * Files of the request (D-67): allowed types and size of the profile, then download and SHA-256 check.
	 */
	private List<ConnectorFile> files(AgentConfig.Profile profile, List<Envelope.Attachment> list)
	{
		List<ConnectorFile> files = new ArrayList<>();
		if (list == null || list.isEmpty()) return files;
		if (profile.attachmentTypes().isEmpty())
		{
			throw closed(PlatformException.Code.CIF_413, "attachments", "profile " + profile.interfaceId() + " does not transfer files (no attachment type)");
		}
		if (attachments == null) throw new PlatformException(PlatformException.Code.CIF_503, "attachments", "file transfer not available on this node");

		long max = (profile.attachmentMaxSize() != null && profile.attachmentMaxSize() > 0 ? profile.attachmentMaxSize() : DEFAULT_MAX_MB) * 1024L * 1024L;
		long total = 0;
		for (Envelope.Attachment attachment : list)
		{
			String name = attachment.name() != null ? attachment.name() : "";
			int dot = name.lastIndexOf('.');
			String extension = dot >= 0 ? name.substring(dot + 1).toLowerCase(Locale.ROOT) : "";
			boolean allowed = false;
			for (String type : profile.attachmentTypes())
			{
				if (type.trim().toLowerCase(Locale.ROOT).equals(extension)) allowed = true;
			}
			if (!allowed) throw closed(PlatformException.Code.CIF_413, "attachments", "file type ." + extension + " of " + name + " not allowed");
			if (attachment.size() > max) throw closed(PlatformException.Code.CIF_413, "attachments", "file " + name + " larger than " + max / 1048576 + " MB");

			byte[] content = attachments.apply(attachment.ref());
			if (content.length > max) throw closed(PlatformException.Code.CIF_413, "attachments", "file " + name + " larger than " + max / 1048576 + " MB");
			String sha256 = sha256(content);
			if (attachment.sha256() != null && !attachment.sha256().isEmpty() && !attachment.sha256().equalsIgnoreCase(sha256))
			{
				throw closed(PlatformException.Code.CIF_400, "attachments", "file " + name + " changed since the request (SHA-256)");
			}
			total += content.length;
			files.add(new ConnectorFile(name, attachment.contentType() != null ? attachment.contentType() : "application/octet-stream", content, sha256));
		}
		log.info("{}: {} files ({} bytes) ready for the call", profile.interfaceId(), files.size(), total);
		return files;
	}

	private static String sha256(byte[] content)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	private static Object typed(String value, String type)
	{
		try
		{
			if ("integer".equals(type)) return Long.valueOf(value.trim());
			if ("decimal".equals(type)) return new BigDecimal(value.trim());
			if ("boolean".equals(type)) return Boolean.valueOf(value.trim());
		}
		catch (NumberFormatException e)
		{
			throw closed(PlatformException.Code.CIF_400, "attributes", "default value of an attribute is not " + type);
		}
		return value;
	}

	private Map<String, String> settings(AgentConfig.ConnectorInstance instance, Set<String> secrets)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		for (AgentConfig.Parameter parameter : instance.parameters())
		{
			if (parameter.isSecret())
			{
				secrets.add(parameter.property());
				// CIF-424 (retryable) when the secret is not set on this node
				settings.put(parameter.property(), resolver.resolve(parameter.value()));
			}
			else
			{
				settings.put(parameter.property(), parameter.value());
			}
		}
		return settings;
	}

	private static Map<String, String> messageSettings(AgentConfig.Message message)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		if (blank(message.connectorSettings())) return settings;
		try
		{
			JsonNode root = MAPPER.readTree(message.connectorSettings());
			if (!root.isObject()) throw closed(PlatformException.Code.CIF_400, "connector_settings", "connector settings of the message must be an object");
			Iterator<Map.Entry<String, JsonNode>> fields = root.fields();
			while (fields.hasNext())
			{
				Map.Entry<String, JsonNode> field = fields.next();
				settings.put(field.getKey(), field.getValue().isValueNode() ? field.getValue().asText() : field.getValue().toString());
			}
		}
		catch (JsonProcessingException e)
		{
			throw closed(PlatformException.Code.CIF_400, "connector_settings", "connector settings of the message are not JSON");
		}
		return settings;
	}

	/**
	 * Headers of the connector instance, then of the message (same name: the message wins, D-11); never
	 * <code>Authorization</code> (rule 8).
	 */
	private static Map<String, String> headers(AgentConfig.Profile profile, AgentConfig.ConnectorInstance instance, AgentConfig.Message message,
			Envelope request, Map<String, Object> attributes, Map<String, String> settings, Set<String> secrets)
	{
		Map<String, String> headers = new LinkedHashMap<>();
		for (List<AgentConfig.HttpHeader> level : List.of(instance.headers(), message.headers()))
		{
			for (AgentConfig.HttpHeader header : level)
			{
				if (header.name() == null || header.name().isBlank()) continue;
				if ("authorization".equalsIgnoreCase(header.name().trim()))
				{
					log.warn("{}: header Authorization of acn_cif_header ignored (built from the authentication of the profile)", profile.interfaceId());
					continue;
				}
				String value = headerValue(header, request, attributes, settings, secrets);
				if (value == null) continue;
				headers.keySet().removeIf(name -> name.equalsIgnoreCase(header.name()));
				headers.put(header.name().trim(), value);
			}
		}
		return headers;
	}

	private static String headerValue(AgentConfig.HttpHeader header, Envelope request, Map<String, Object> attributes, Map<String, String> settings,
			Set<String> secrets)
	{
		String type = header.valueType() != null ? header.valueType() : "static";
		String value = header.value();
		switch (type)
		{
			case "attribute":
				Object attribute = attributes.get(value);
				return attribute != null ? String.valueOf(attribute) : null;
			case "parameter":
				if (secrets.contains(value)) throw closed(PlatformException.Code.CIF_400, "header", "header " + header.name() + " reads the secret " + value + " as a parameter");
				return settings.get(value);
			case "secret":
				if (!secrets.contains(value)) throw closed(PlatformException.Code.CIF_400, "header", "header " + header.name() + ": " + value + " is not a secret property");
				return settings.get(value);
			case "generator":
				if ("correlationId".equals(value)) return request.header().correlationId();
				if ("timestamp".equals(value)) return Instant.now().toString();
				if ("uuid".equals(value)) return UUID.randomUUID().toString();
				throw closed(PlatformException.Code.CIF_400, "header", "unknown generator " + value + " of header " + header.name());
			default:
				return value;
		}
	}

	/**
	 * Outbound URI with its <code>{attribute}</code> placeholders replaced by the URL encoded values.
	 */
	static String uri(String template, Map<String, Object> attributes)
	{
		if (blank(template)) return null;
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder uri = new StringBuilder();
		while (matcher.find())
		{
			Object value = attributes.get(matcher.group(1).trim());
			if (value == null) throw closed(PlatformException.Code.CIF_400, "outbound_uri", "outbound URI needs the attribute " + matcher.group(1).trim());
			matcher.appendReplacement(uri, Matcher.quoteReplacement(URLEncoder.encode(String.valueOf(value), StandardCharsets.UTF_8).replace("+", "%20")));
		}
		matcher.appendTail(uri);
		return uri.toString();
	}

	private static PlatformException failure(ConnectorException e)
	{
		PlatformException.Code code = PlatformException.Code.of(e.getCode());
		if (code == null) code = PlatformException.Code.CIF_502;
		return new PlatformException(code, e.getReason(), e.getMessage(), e.isRetryable(), e.getRetryAfter(), null);
	}

	private static PlatformException closed(PlatformException.Code code, String reason, String message)
	{
		return new PlatformException(code, reason, message, false, null, null);
	}

	private static boolean blank(String text)
	{
		return text == null || text.isBlank();
	}

	private static long elapsed(long start)
	{
		return (System.nanoTime() - start) / 1000000;
	}
}

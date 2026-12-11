package com.acn.pontis.channels.inbound;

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

import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.control.Management;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.api.model.Header;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.runtime.security.Clients;
import com.acn.pontis.runtime.security.InboundAuthenticator;
import com.acn.pontis.runtime.transform.TransformEngine;
import com.acn.pontis.services.platform.PlatformClient;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import net.sf.saxon.s9api.XdmNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Inbound channel (route <code>inbound-receive</code>, D-13, D-54, D-59, D-103): <code>POST
 * {listen.context}/receive/{interfaceId}</code> called by the external system of a profile, REST (JSON) or SOAP (XML).
 * <p>
 * Steps: authentication with the inbound type of the profile ({@link InboundAuthenticator}); XML representation of the
 * body; identification of the message by the identification rules of the active inbound messages of the profile
 * (first match by <code>order</code>); then, by the execution of the message:
 * <ul>
 * <li><b>async</b>: dedup rule (event id already delivered → acknowledged and discarded), IN transformation, ordering
 * rule (event older than the last one of the same target record → acknowledged and discarded), ECC input record
 * (topic <code>ecc.topic.in</code>, D-93: name = message), acknowledgement with <code>ack_status</code> (default 202):
 * JSON <code>{correlationId, status}</code> for a JSON caller, empty body for an XML (SOAP one-way) caller;</li>
 * <li><b>sync</b>: IN transformation, <code>POST /api/acn_cif/v1/sync/{messageId}</code> (1.4) within the
 * <code>timeout</code> of the message, OUT transformation of the inbound response attributes, answer 200.</li>
 * </ul>
 * Files (D-104, {@link InboundFiles}): multipart parts or base64 items of the body, checked against the profile;
 * async: uploaded to the ECC input record, listed in its envelope; sync: announced (<code>ref = pending</code>) and
 * uploaded to the target record given by the answer of CIF (<code>header.source.sys_id</code>).
 * <p>
 * After the identification, an error is answered through the FAULT transformations of the message (attributes
 * <code>error.code</code>, <code>error.reason</code>, <code>error.message</code>) with the HTTP status of D-50, or as
 * the canonical error body when the message has none. Bodies are never logged.
 */
public final class InboundService implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(InboundService.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern INTERFACE_ID = Pattern.compile("[a-z][a-z0-9_]{1,39}");
	private static final Pattern INSTANCE_CONTEXT = Pattern.compile("^ServiceNow [^:]*:( HTTP [0-9]{3})?");

	/** Reference of a file announced to CIF in a synchronous call, uploaded after the answer (D-104). */
	public static final String PENDING = "pending";

	/** Route id of the inbound channel. */
	public static final String ROUTE_ID = "inbound-receive";

	/** Path prefix under <code>listen.context</code> (D-36, D-54). */
	public static final String PREFIX = "/receive/";

	/** Limit of a call to CIF when the message has no timeout (ms). */
	public static final long DEFAULT_TIMEOUT = 8000;

	/** Largest number of inbound calls to CIF at the same time; beyond it CIF-503. */
	public static final int MAX_CALLS = 64;

	private final Supplier<PontisConfig> config;
	private final Supplier<AgentConfig> agentConfig;
	private final Supplier<PlatformClient> platform;
	private final InboundAuthenticator authenticator;
	private final Clients clients;
	private final TransformEngine engine;
	private final InboundStore store;
	private final Clock clock;
	private final ThreadPoolExecutor pool;

	/**
	 * Create the service.
	 *
	 * @param config        configuration of the node
	 * @param agentConfig   configuration loaded from CIF, <code>null</code> while none is loaded
	 * @param platform           client of the CIF REST API, CIF-503 while the node is not connected
	 * @param authenticator authentication of the external systems
	 * @param clients       inbound settings of the profiles (challenge of a refused call)
	 * @param engine        transformation engine
	 * @param store         dedup and ordering store
	 * @param clock         clock
	 */
	public InboundService(Supplier<PontisConfig> config, Supplier<AgentConfig> agentConfig, Supplier<PlatformClient> platform,
			InboundAuthenticator authenticator, Clients clients, TransformEngine engine, InboundStore store, Clock clock)
	{
		this.config = config;
		this.agentConfig = agentConfig;
		this.platform = platform;
		this.authenticator = authenticator;
		this.clients = clients;
		this.engine = engine;
		this.store = store;
		this.clock = clock;
		AtomicInteger count = new AtomicInteger();
		this.pool = new ThreadPoolExecutor(0, MAX_CALLS, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), task ->
		{
			Thread thread = new Thread(task, "pontis-inbound-" + count.incrementAndGet());
			thread.setDaemon(true);
			return thread;
		});
	}

	/**
	 * Handle a call of an external system.
	 *
	 * @param request request of the listener, path under <code>listen.context</code>
	 * @return reply for the caller
	 */
	public Management.Reply handle(Management.Request request)
	{
		long start = System.nanoTime();
		String interfaceId = request.path().substring(Math.min(request.path().length(), PREFIX.length()));
		Call call = new Call(interfaceId);
		Management.Reply reply;
		try
		{
			if (!INTERFACE_ID.matcher(interfaceId).matches())
			{
				throw new PlatformException(PlatformException.Code.CIF_404, "profile", "interface id missing or not valid in the path");
			}
			if (!"POST".equalsIgnoreCase(request.method()))
			{
				throw new PlatformException(PlatformException.Code.CIF_400, "method", "method " + request.method() + " not allowed, use POST");
			}
			call.client = authenticator.authenticate(interfaceId, request.headers(), request.body(), request.parameter("hubToken"));
			reply = receive(call, InboundFiles.read(request.header("Content-Type"), request.body()));
		}
		catch (PlatformException e)
		{
			reply = error(call, e);
		}
		catch (RuntimeException e)
		{
			log.error("INBOUND {} {}.{} failed: {}", call.correlationId, interfaceId, call.messageId(), e.getClass().getName());
			reply = error(call, new PlatformException(PlatformException.Code.CIF_500, null, "internal error"));
		}

		log.info("INBOUND {} {}.{} {} -> {} {} ({} files, {} ms)", call.correlationId != null ? call.correlationId : "-", interfaceId,
				call.messageId(), call.client != null ? call.client : "-", reply.status(), call.outcome, call.files, (System.nanoTime() - start) / 1000000);
		return reply;
	}

	/**
	 * Deliver one item read by the poller of a profile (D-117) as an inbound asynchronous message: the message is
	 * known (no identification); deduplication, ordering, IN and the ECC input record as for a call.
	 *
	 * @param interfaceId profile
	 * @param messageId   inbound asynchronous message that polls
	 * @param item        item of the list, JSON
	 * @return outcome: <code>accepted</code>, <code>duplicate</code> or <code>outdated</code>
	 * @throws PlatformException when the profile or the message is not active, the profile is paused, or the item is
	 *                      refused or not delivered
	 */
	public String deliver(String interfaceId, String messageId, String item)
	{
		long start = System.nanoTime();
		Call call = new Call(interfaceId);
		call.client = "poll";
		try
		{
			AgentConfig loaded = agentConfig.get();
			AgentConfig.Profile profile = loaded != null ? loaded.profile(interfaceId) : null;
			if (profile == null) throw new PlatformException(PlatformException.Code.CIF_404, "profile", "profile " + interfaceId + " not active on this node");
			if (profile.paused()) throw new PlatformException(PlatformException.Code.CIF_503, "paused", "profile " + interfaceId + " is paused");
			AgentConfig.Message message = profile.message(messageId);
			if (message == null || !"inbound".equals(message.direction()) || "sync".equalsIgnoreCase(message.execution()))
			{
				throw new PlatformException(PlatformException.Code.CIF_404, "message", "no inbound asynchronous message " + messageId + " in profile " + interfaceId);
			}
			call.message = message;
			call.json = TransformEngine.isJson(item);
			async(call, profile, engine.representation(item), new InboundFiles.Received(item, List.of()));
			return call.outcome;
		}
		finally
		{
			log.info("INBOUND {} {}.{} poll -> {} ({} ms)", call.correlationId != null ? call.correlationId : "-", interfaceId, messageId,
					call.outcome.isEmpty() ? "failed" : call.outcome, (System.nanoTime() - start) / 1000000);
		}
	}

	/**
	 * State of one call, for the answer and the log.
	 */
	private static final class Call
	{
		private final String interfaceId;
		private String client;
		private AgentConfig.Message message;
		private String correlationId;
		private boolean json = true;
		private String outcome = "";
		private int files;

		private Call(String interfaceId)
		{
			this.interfaceId = interfaceId;
		}

		private String messageId()
		{
			return message != null ? message.messageId() : "?";
		}
	}

	private Management.Reply receive(Call call, InboundFiles.Received received)
	{
		AgentConfig loaded = agentConfig.get();
		AgentConfig.Profile profile = loaded != null ? loaded.profile(call.interfaceId) : null;
		if (profile == null) throw new PlatformException(PlatformException.Code.CIF_404, "profile", "profile " + call.interfaceId + " not active on this node");
		if (profile.paused())
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "paused", "profile " + call.interfaceId + " is paused, retry later");
		}

		call.json = TransformEngine.isJson(received.body());
		XdmNode document = engine.representation(received.body());
		call.message = identify(profile, document);
		if (call.message == null)
		{
			throw new PlatformException(PlatformException.Code.CIF_404, "message", "no inbound message of profile " + call.interfaceId + " matches the call");
		}

		// files (D-104): base64 files leave the body before IN; types and sizes of the profile
		Map<String, String> settings = settings(call.message);
		if ("base64".equalsIgnoreCase(settings.get(InboundFiles.MODE))) received = InboundFiles.base64(received, settings.get(InboundFiles.PATH));
		call.files = received.files().size();
		InboundFiles.check(profile, received.files());

		if ("sync".equalsIgnoreCase(call.message.execution())) return sync(call, profile, received);
		return async(call, profile, document, received);
	}

	/**
	 * Find the inbound message of a call: first identification rule that matches, by order. A rule that fails is
	 * skipped (logged without the body).
	 */
	private AgentConfig.Message identify(AgentConfig.Profile profile, XdmNode document)
	{
		List<AgentConfig.Message> messages = new ArrayList<>(profile.messages());
		messages.sort(Comparator.comparingInt(AgentConfig.Message::order));
		for (AgentConfig.Message message : messages)
		{
			if (!"inbound".equalsIgnoreCase(message.direction())) continue;
			String rule = message.identificationRule();
			if (rule == null || rule.trim().isEmpty()) continue;
			try
			{
				if (engine.matches(document, rule)) return message;
			}
			catch (PlatformException e)
			{
				log.warn("INBOUND {}.{}: identification rule skipped: {}", profile.interfaceId(), message.messageId(), e.getMessage());
			}
		}
		return null;
	}

	private Management.Reply async(Call call, AgentConfig.Profile profile, XdmNode document, InboundFiles.Received received)
	{
		AgentConfig.Message message = call.message;
		String eventId = rule(document, message.dedupRule());
		String dedupKey = eventId != null ? profile.interfaceId() + "|" + eventId : null;
		if (dedupKey != null && !store.reserve(dedupKey))
		{
			call.outcome = "duplicate";
			return ack(call, message, null, "duplicate");
		}

		try
		{
			Map<String, Object> attributes = attributes(message, received.body());
			String time = rule(document, message.orderingRule());
			String orderKey = time != null ? orderKey(profile, message, attributes) : null;
			if (orderKey != null && store.outdated(orderKey, time))
			{
				// an outdated event is not delivered, a repetition of it is a duplicate
				store.commit(dedupKey, null, null);
				call.outcome = "outdated";
				return ack(call, message, null, "outdated");
			}

			Envelope envelope = envelope(call, profile, attributes, Header.Execution.ASYNC, List.of());
			String topic = config.get().get(PontisConfig.ECC_TOPIC_IN, "CIF_IN");
			PlatformClient client = platform.get();
			// the store is written by the delivery itself: a delivery that ends after the timeout still counts
			call(() ->
			{
				try
				{
					client.inbound(topic, envelope, received.files());
				}
				catch (RuntimeException e)
				{
					if (dedupKey != null) store.release(dedupKey);
					throw e;
				}
				store.commit(dedupKey, orderKey, time);
				return null;
			}, message);
			call.outcome = "accepted";
			return ack(call, message, call.correlationId, "accepted");
		}
		catch (PlatformException e)
		{
			// after a timeout the delivery goes on and decides; otherwise the event can be sent again
			if (dedupKey != null && !"timeout".equals(e.getReason())) store.release(dedupKey);
			throw e;
		}
		catch (RuntimeException e)
		{
			if (dedupKey != null) store.release(dedupKey);
			throw e;
		}
	}

	private Management.Reply sync(Call call, AgentConfig.Profile profile, InboundFiles.Received received)
	{
		AgentConfig.Message message = call.message;
		// the files are announced (ref = pending) and uploaded to the target record given by the answer of CIF
		List<Envelope.Attachment> announced = new ArrayList<>();
		for (ConnectorFile file : received.files())
		{
			announced.add(new Envelope.Attachment(file.name(), file.contentType(), file.content().length, file.sha256(), PENDING));
		}
		Envelope envelope = envelope(call, profile, attributes(message, received.body()), Header.Execution.SYNC, announced);
		PlatformClient client = platform.get();
		Envelope response = call(() ->
		{
			Envelope answer = client.sync(envelope);
			if (answer.status() == Envelope.Status.SUCCESS && !received.files().isEmpty())
			{
				Header.Source target = answer.header().source();
				if (target == null || target.sysId() == null)
				{
					throw new PlatformException(PlatformException.Code.CIF_502, "attachments", "the answer of CIF gives no target record for the files");
				}
				String table = target.table() != null ? target.table() : message.targetTable();
				client.attach(table, target.sysId(), received.files(), envelope.header().correlationId());
			}
			return answer;
		}, message);
		if (response.status() == Envelope.Status.FAILED)
		{
			PlatformError failure = response.error();
			PlatformException.Code code = PlatformException.Code.of(failure.code());
			throw new PlatformException(code != null ? code : PlatformException.Code.CIF_502, failure.reason(), failure.message());
		}

		TransformEngine.Result result = engine.out(message, "OUT", "inbound_response", response.attributes());
		call.outcome = "answered";
		Map<String, String> headers = headers(call.correlationId);
		headers.put("Content-Type", result.contentType() + "; charset=UTF-8");
		return new Management.Reply(200, result.body(), headers);
	}

	/**
	 * Run a call to CIF within the timeout of the message.
	 *
	 * @param task    call
	 * @param message message, for its timeout
	 */
	private <T> T call(Callable<T> task, AgentConfig.Message message)
	{
		long timeout = message.timeout() != null && message.timeout() > 0 ? message.timeout() : DEFAULT_TIMEOUT;
		Future<T> future;
		try
		{
			future = pool.submit(task);
		}
		catch (RejectedExecutionException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "busy", MAX_CALLS + " inbound calls in progress");
		}

		try
		{
			return future.get(timeout, TimeUnit.MILLISECONDS);
		}
		catch (TimeoutException e)
		{
			// the call goes on: an ECC record written late still counts in the dedup store
			throw new PlatformException(PlatformException.Code.CIF_504, "timeout", "no answer of the instance within " + timeout + " ms");
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			throw new PlatformException(PlatformException.Code.CIF_503, "node", "node stopping");
		}
		catch (ExecutionException e)
		{
			if (e.getCause() instanceof PlatformException) throw (PlatformException) e.getCause();
			log.error("INBOUND {}: {}", message.messageId(), Masking.mask(String.valueOf(e.getCause())));
			throw new PlatformException(PlatformException.Code.CIF_500, null, "internal error");
		}
	}

	/**
	 * Run the IN transformation and check the mandatory inbound attributes.
	 */
	private Map<String, Object> attributes(AgentConfig.Message message, String body)
	{
		Map<String, Object> attributes = engine.in(message, "IN", "inbound", body);
		for (AgentConfig.Attribute attribute : message.attributes("inbound"))
		{
			if (!attribute.mandatory() || attribute.name().contains("[")) continue;
			Object value = attributes.get(attribute.name());
			if (value == null || String.valueOf(value).isEmpty())
			{
				throw new PlatformException(PlatformException.Code.CIF_400, "attributes", "mandatory attribute " + attribute.name() + " missing");
			}
		}
		return attributes;
	}

	/**
	 * Ordering key: profile, target table and values of the key attributes of the inbound part (the target record).
	 */
	private static String orderKey(AgentConfig.Profile profile, AgentConfig.Message message, Map<String, Object> attributes)
	{
		StringBuilder key = new StringBuilder(profile.interfaceId()).append('|').append(message.targetTable());
		for (AgentConfig.Attribute attribute : message.attributes("inbound"))
		{
			if (attribute.key()) key.append('|').append(attributes.get(attribute.name()));
		}
		return key.toString();
	}

	/**
	 * Settings of the message (<code>connector_settings</code>, JSON object of texts).
	 */
	private static Map<String, String> settings(AgentConfig.Message message)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		if (message.connectorSettings() == null || message.connectorSettings().isBlank()) return settings;
		try
		{
			JsonNode root = MAPPER.readTree(message.connectorSettings());
			if (root != null && root.isObject())
			{
				Iterator<Map.Entry<String, JsonNode>> fields = root.fields();
				while (fields.hasNext())
				{
					Map.Entry<String, JsonNode> field = fields.next();
					if (field.getValue().isValueNode()) settings.put(field.getKey(), field.getValue().asText());
				}
			}
		}
		catch (JsonProcessingException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "connector_settings", "connector settings of " + message.messageId() + " are not JSON");
		}
		return settings;
	}

	private String rule(XdmNode document, String rule)
	{
		if (rule == null || rule.trim().isEmpty()) return null;
		return engine.text(document, rule);
	}

	private Envelope envelope(Call call, AgentConfig.Profile profile, Map<String, Object> attributes, Header.Execution execution,
			List<Envelope.Attachment> attachments)
	{
		AgentConfig.Message message = call.message;
		Header.MessageType type;
		try
		{
			type = Header.MessageType.valueOf(message.messageType());
		}
		catch (IllegalArgumentException | NullPointerException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "configuration", "message type of " + message.messageId() + " not valid");
		}
		call.correlationId = CorrelationIds.generate(clock);
		Header header = new Header(Envelope.CONTRACT_VERSION, call.correlationId, profile.interfaceId(), message.messageId(), type, execution,
				Math.max(1, profile.version()), new Header.Source(message.targetTable(), null, null), call.client,
				Instant.now(clock).truncatedTo(ChronoUnit.SECONDS).toString(), 0);
		return new Envelope(header, attributes, null, null, attachments);
	}

	private Management.Reply ack(Call call, AgentConfig.Message message, String correlationId, String status)
	{
		int code = message.ackStatus() != null && message.ackStatus() >= 200 && message.ackStatus() < 300 ? message.ackStatus() : 202;
		Map<String, String> headers = headers(correlationId);
		if (!call.json)
		{
			headers.put("Content-Type", "text/plain; charset=UTF-8");
			return new Management.Reply(code, "", headers);
		}
		ObjectNode body = MAPPER.createObjectNode();
		if (correlationId != null) body.put("correlationId", correlationId);
		body.put("status", status);
		return new Management.Reply(code, body.toString(), headers);
	}

	private Management.Reply error(Call call, PlatformException e)
	{
		if ("timeout".equals(e.getReason())) call.outcome = "timeout";
		else if (call.outcome.isEmpty()) call.outcome = e.getCode().code();
		Map<String, String> headers = headers(call.correlationId);
		if (e.getHttpStatus() == 401) challenge(call.interfaceId, headers);
		if (e.getHttpStatus() == 503) headers.put("Retry-After", "30");

		PlatformError error = external(e.toError());
		if (call.message != null && !call.message.transformations("FAULT").isEmpty())
		{
			Map<String, Object> attributes = new LinkedHashMap<>();
			attributes.put("error.code", error.code());
			attributes.put("error.reason", error.reason());
			attributes.put("error.message", error.message());
			try
			{
				TransformEngine.Result result = engine.out(call.message, "FAULT", "error", attributes);
				headers.put("Content-Type", result.contentType() + "; charset=UTF-8");
				return new Management.Reply(e.getHttpStatus(), result.body(), headers);
			}
			catch (PlatformException fault)
			{
				log.warn("INBOUND {}.{}: FAULT transformation failed: {}", call.interfaceId, call.messageId(), fault.getMessage());
			}
		}
		return new Management.Reply(e.getHttpStatus(), EnvelopeCodec.errorBody(error), headers);
	}

	/**
	 * Error for the external system: without the internal context of a call to the instance (operation, HTTP status).
	 */
	private static PlatformError external(PlatformError error)
	{
		String message = error.message();
		if (message == null || !message.startsWith("ServiceNow ")) return error;
		message = INSTANCE_CONTEXT.matcher(message).replaceFirst("").trim();
		if (message.isEmpty()) message = "the instance refused the call";
		return new PlatformError(error.code(), error.reason(), message, error.retryable());
	}

	private void challenge(String interfaceId, Map<String, String> headers)
	{
		Clients.Inbound inbound = INTERFACE_ID.matcher(interfaceId).matches() ? clients.inbound(interfaceId) : null;
		if (inbound != null && "oauth2".equals(inbound.authType())) headers.put("WWW-Authenticate", "Bearer realm=\"pontis\"");
		else if (inbound != null && "basic".equals(inbound.authType())) headers.put("WWW-Authenticate", "Basic realm=\"pontis\"");
	}

	private static Map<String, String> headers(String correlationId)
	{
		Map<String, String> headers = new LinkedHashMap<>();
		if (correlationId != null) headers.put(PlatformClient.HEADER_CORRELATION, correlationId);
		return headers;
	}

	/**
	 * Stop the calls in progress.
	 */
	@Override
	public void close()
	{
		pool.shutdownNow();
	}
}

package com.acn.pontis.channels.sync;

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
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.api.model.Header;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.channels.outbound.MessageExecutor;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.config.PontisConfig;
import com.acn.pontis.services.platform.PlatformClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Synchronous channel (route <code>sync-receive</code>, D-04, D-50, D-101): <code>POST
 * {listen.context}{sync.path}/{messageId}</code> with a request envelope, answered in the same call with the response
 * envelope (200) or the canonical error (status of D-50). No queue, no retry, no idempotency store: CIF never sends a
 * synchronous message twice.
 * <p>
 * Steps: authentication of CIF (contract, paired instance, pinned client certificate, <code>sync.auth.type</code>),
 * envelope (request, <code>execution = sync</code>, message of the path), profile and message of this node
 * (<code>sync</code>, <code>outbound</code>), then the {@link MessageExecutor} of the node with the limits of the
 * timeout cascade ({@link #limits}). Bodies are never logged.
 */
public final class SyncService implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(SyncService.class);

	/** Route id of the synchronous channel. */
	public static final String ROUTE_ID = "sync-receive";

	/** Timeout of CIF when the message has none (ms, <code>acn_cif_message.timeout</code>). */
	public static final long DEFAULT_PLATFORM_TIMEOUT = 8000;

	/** Largest number of synchronous calls run at the same time; beyond it CIF-503. */
	public static final int MAX_CALLS = 64;

	/**
	 * Limits of one synchronous call: Pontis answers before <code>pontis</code>, the external call is stopped at
	 * <code>external</code>.
	 *
	 * @param cif      timeout of CIF
	 * @param pontis   limit of Pontis
	 * @param external limit of the external call
	 */
	public record Limits(Duration cif, Duration pontis, Duration external)
	{
	}

	private final Supplier<PontisConfig> config;
	private final Supplier<AgentConfig> agentConfig;
	private final Supplier<MessageExecutor> executor;
	private final Management api;
	private final ThreadPoolExecutor pool;

	/**
	 * Create the service.
	 *
	 * @param config      configuration of the node
	 * @param agentConfig configuration loaded from CIF, <code>null</code> while none is loaded
	 * @param executor    executor of the outbound messages
	 * @param api         management API, for the authentication of CIF
	 */
	public SyncService(Supplier<PontisConfig> config, Supplier<AgentConfig> agentConfig, Supplier<MessageExecutor> executor, Management api)
	{
		this.config = config;
		this.agentConfig = agentConfig;
		this.executor = executor;
		this.api = api;
		AtomicInteger count = new AtomicInteger();
		this.pool = new ThreadPoolExecutor(0, MAX_CALLS, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), task ->
		{
			Thread thread = new Thread(task, "pontis-sync-" + count.incrementAndGet());
			thread.setDaemon(true);
			return thread;
		});
	}

	/**
	 * Get the path prefix of the synchronous endpoint under <code>listen.context</code>.
	 *
	 * @param config configuration
	 * @return prefix ending with <code>/</code>, e.g. <code>/cif/v1/sync/</code>
	 */
	public static String prefix(PontisConfig config)
	{
		String path = config.get(PontisConfig.SYNC_PATH, "/cif/v1/sync");
		if (!path.startsWith("/")) path = "/" + path;
		return path.endsWith("/") ? path : path + "/";
	}

	/**
	 * Compute the timeout cascade of a message (D-04, D-101): CIF waits <code>timeout</code> of the message (default
	 * 8000 ms); Pontis answers a margin earlier, at most <code>sync.maxTimeout</code>; the external call ends a margin
	 * before Pontis, at most <code>send_timeout</code> of the profile. Margin = an eighth of the CIF timeout, between
	 * 250 ms and 1 s (8 s → 7 s → 6 s).
	 *
	 * @param platformTimeout  timeout of the message (ms), <code>null</code> for the default
	 * @param maxTimeout  <code>sync.maxTimeout</code> (ms)
	 * @param sendTimeout <code>send_timeout</code> of the profile (ms), <code>null</code> when not set
	 * @return limits
	 */
	public static Limits limits(Integer platformTimeout, long maxTimeout, Integer sendTimeout)
	{
		long cif = platformTimeout != null && platformTimeout > 0 ? platformTimeout : DEFAULT_PLATFORM_TIMEOUT;
		long margin = Math.max(250, Math.min(1000, cif / 8));
		long pontis = Math.max(margin, Math.min(cif - margin, maxTimeout));
		long external = Math.max(margin / 2, pontis - margin);
		if (sendTimeout != null && sendTimeout > 0) external = Math.min(external, sendTimeout);
		return new Limits(Duration.ofMillis(cif), Duration.ofMillis(pontis), Duration.ofMillis(external));
	}

	/**
	 * Handle a synchronous call.
	 *
	 * @param request request of the listener, path under <code>listen.context</code>
	 * @return reply: response envelope or canonical error
	 */
	public Management.Reply handle(Management.Request request)
	{
		long start = System.nanoTime();
		String messageId = request.path().substring(Math.min(request.path().length(), prefix(config.get()).length()));
		String correlationId = request.header(PlatformClient.HEADER_CORRELATION);
		String profileId = "?";
		Management.Reply reply;
		try
		{
			if (!"POST".equalsIgnoreCase(request.method()))
			{
				throw new PlatformException(PlatformException.Code.CIF_400, "method", "method " + request.method() + " not allowed, use POST");
			}
			api.authenticate(request);
			Envelope envelope = envelope(request, messageId);
			correlationId = envelope.header().correlationId();
			profileId = envelope.header().profile();
			reply = run(envelope);
		}
		catch (PlatformException e)
		{
			reply = error(e.toError(), e.getHttpStatus(), correlationId);
		}
		catch (RuntimeException e)
		{
			log.error("SYNC {} {}.{} failed: {}", correlationId, profileId, messageId, e.getClass().getName());
			reply = error(new PlatformException(PlatformException.Code.CIF_500, null, "internal error").toError(), 500, correlationId);
		}

		log.info("SYNC {} {}.{} -> {} ({} ms)", correlationId, profileId, messageId, reply.status(), (System.nanoTime() - start) / 1000000);
		return reply;
	}


	private static Envelope envelope(Management.Request request, String messageId)
	{
		if (messageId.isEmpty() || messageId.contains("/"))
		{
			throw new PlatformException(PlatformException.Code.CIF_404, "path", "message id missing in the path");
		}

		Envelope envelope = EnvelopeCodec.parse(new String(request.body(), StandardCharsets.UTF_8));
		Header header = envelope.header();
		if (envelope.isResponse())
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "envelope", "a synchronous call must hold a request, not a response");
		}
		if (header.execution() != Header.Execution.SYNC)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "execution", "the synchronous endpoint accepts only execution sync");
		}
		if (!messageId.equals(header.message()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "message", "message of the path " + messageId + " differs from the envelope "
					+ header.message());
		}
		String correlation = request.header(PlatformClient.HEADER_CORRELATION);
		if (correlation != null && !correlation.equals(header.correlationId()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "correlation", "X-Correlation-ID differs from the correlationId of the envelope");
		}
		return envelope;
	}

	private Management.Reply run(Envelope request)
	{
		Header header = request.header();
		AgentConfig loaded = agentConfig.get();
		if (loaded == null) throw new PlatformException(PlatformException.Code.CIF_503, "node", "configuration of the node not loaded");

		AgentConfig.Profile profile = loaded.profile(header.profile());
		if (profile == null)
		{
			throw new PlatformException(PlatformException.Code.CIF_404, "profile", "profile " + header.profile() + " not active on agent " + loaded.agent());
		}
		AgentConfig.Message message = profile.message(header.message());
		if (message == null)
		{
			throw new PlatformException(PlatformException.Code.CIF_404, "message", "message " + header.message() + " not active in profile " + header.profile());
		}
		if (!"sync".equalsIgnoreCase(message.execution()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "execution", "message " + header.message() + " is not synchronous");
		}
		if (message.direction() != null && !"outbound".equalsIgnoreCase(message.direction()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "direction", "message " + header.message() + " is not outbound");
		}

		Limits limits = limits(message.timeout(), config.get().getMillis(PontisConfig.SYNC_MAX_TIMEOUT, "30000", TimeUnit.MILLISECONDS),
				profile.sendTimeout());
		MessageExecutor current = executor.get();
		Future<Envelope> future;
		try
		{
			future = pool.submit(() -> current.execute(profile, request, limits.external()));
		}
		catch (RejectedExecutionException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_503, "busy", MAX_CALLS + " synchronous calls in progress");
		}

		Envelope response;
		try
		{
			response = future.get(limits.pontis().toMillis(), TimeUnit.MILLISECONDS);
		}
		catch (TimeoutException e)
		{
			future.cancel(true);
			throw new PlatformException(PlatformException.Code.CIF_504, "timeout", "no answer within " + limits.pontis().toMillis() + " ms");
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
			future.cancel(true);
			throw new PlatformException(PlatformException.Code.CIF_503, "node", "node stopping");
		}
		catch (ExecutionException e)
		{
			if (e.getCause() instanceof PlatformException) throw (PlatformException) e.getCause();
			log.error("SYNC {} {}.{}: {}", header.correlationId(), header.profile(), header.message(),
					Masking.mask(String.valueOf(e.getCause())));
			throw new PlatformException(PlatformException.Code.CIF_500, null, "internal error");
		}

		if (response.status() == Envelope.Status.FAILED)
		{
			PlatformException.Code code = PlatformException.Code.of(response.error().code());
			return error(response.error(), code != null ? code.httpStatus() : 502, header.correlationId());
		}
		return new Management.Reply(200, EnvelopeCodec.write(response), headers(header.correlationId()));
	}

	private static Management.Reply error(PlatformError error, int status, String correlationId)
	{
		Map<String, String> headers = headers(correlationId);
		if (status == 401) headers.put("WWW-Authenticate", "Basic realm=\"pontis\"");
		return new Management.Reply(status, EnvelopeCodec.errorBody(error), headers);
	}

	private static Map<String, String> headers(String correlationId)
	{
		Map<String, String> headers = new LinkedHashMap<>();
		headers.put(PlatformClient.HEADER_CONTRACT, Envelope.CONTRACT_VERSION);
		if (correlationId != null && correlationId.matches("[A-Za-z0-9._:-]{1,100}")) headers.put(PlatformClient.HEADER_CORRELATION, correlationId);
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

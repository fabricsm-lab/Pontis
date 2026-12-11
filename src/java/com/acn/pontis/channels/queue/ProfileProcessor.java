package com.acn.pontis.channels.queue;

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

import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.channels.ecc.IdempotencyStore;
import com.acn.pontis.channels.outbound.MessageExecutor;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decision of one attempt of a message of the profile queue, without Camel: answer, retry later, or dead letter.
 * <p>
 * Retries (02-async-ecc-channel): <code>retry_count</code> of the profile (default {@value #DEFAULT_RETRIES}) after the
 * first attempt, the first after <code>retry_interval</code> (default {@value #DEFAULT_INTERVAL_SECONDS} s), each next
 * one {@value #RATIO} times longer. A message whose correlationId is unknown or already DONE in the idempotency store is
 * skipped (redelivered after its completion, or reset).
 */
public final class ProfileProcessor
{
	private static final Logger log = LoggerFactory.getLogger(ProfileProcessor.class);

	/** Retries after the first attempt when the profile gives none. */
	public static final int DEFAULT_RETRIES = 5;

	/** Delay before the first retry when the profile gives none. */
	public static final int DEFAULT_INTERVAL_SECONDS = 5;

	/** Geometric ratio of the delays. */
	public static final int RATIO = 4;

	/**
	 * Kind of outcome.
	 */
	public enum Kind
	{
		/** SUCCESS or FAILED response, to complete. */
		RESPONSE,
		/** Technical failure: send again to the profile queue after a delay. */
		RETRY,
		/** Last attempt failed: move to the dead-letter queue and complete with the FAILED response. */
		DEAD,
		/** Nothing to do. */
		SKIP
	}

	/**
	 * Outcome of an attempt.
	 *
	 * @param kind     kind
	 * @param response response to complete (RESPONSE, DEAD)
	 * @param delay    delay before the next attempt in ms (RETRY)
	 * @param error    error of the failed attempt (RETRY, DEAD)
	 */
	public record Outcome(Kind kind, Envelope response, long delay, PlatformError error)
	{
	}

	private final IdempotencyStore store;
	private final MessageExecutor executor;

	/**
	 * Create the processor.
	 *
	 * @param store    idempotency store
	 * @param executor message executor
	 */
	public ProfileProcessor(IdempotencyStore store, MessageExecutor executor)
	{
		this.store = store;
		this.executor = executor;
	}

	/**
	 * Run one attempt.
	 *
	 * @param profile profile
	 * @param payload request envelope, JSON text
	 * @param attempt attempt, 1 for the first
	 * @return outcome
	 */
	public Outcome handle(AgentConfig.Profile profile, String payload, int attempt)
	{
		Envelope request = EnvelopeCodec.parse(payload);
		String correlationId = request.header().correlationId();

		IdempotencyStore.Entry entry = store.get(correlationId);
		if (entry == null || entry.state() == IdempotencyStore.State.DONE)
		{
			log.info("{} {} skipped: {}", profile.interfaceId(), correlationId, entry == null ? "unknown to the idempotency store" : "already done");
			return new Outcome(Kind.SKIP, null, 0, null);
		}

		PlatformError error;
		long retryAfter = 0;
		try
		{
			Envelope response = executor.execute(profile, request);
			return new Outcome(Kind.RESPONSE, response, 0, null);
		}
		catch (PlatformException e)
		{
			if (!e.isRetryable()) return new Outcome(Kind.RESPONSE, request.failed(e.toError()), 0, null);
			error = e.toError();
			if (e.getRetryAfter() != null) retryAfter = e.getRetryAfter().toMillis();
		}
		catch (RuntimeException e)
		{
			error = new PlatformError(PlatformException.Code.CIF_500.code(), "internal", Masking.mask(e.getClass().getSimpleName() + ": " + e.getMessage()), true);
		}

		int retries = profile.retryCount() != null ? profile.retryCount() : DEFAULT_RETRIES;
		if (attempt <= retries)
		{
			// a Retry-After of the external system wins when it is longer (D-76)
			long delay = Math.max(delay(profile, attempt), retryAfter);
			log.warn("{} {} attempt {} failed ({} {}), retry {}/{} in {} s", profile.interfaceId(), correlationId, attempt, error.code(),
					error.message(), attempt, retries, delay / 1000);
			return new Outcome(Kind.RETRY, null, delay, error);
		}

		log.error("{} {} failed after {} attempts ({} {}): dead letter", profile.interfaceId(), correlationId, attempt, error.code(), error.message());
		return new Outcome(Kind.DEAD, request.failed(error), 0, error);
	}

	/**
	 * Delay before a retry.
	 *
	 * @param profile profile
	 * @param attempt attempt that failed, 1 for the first
	 * @return delay in ms
	 */
	public static long delay(AgentConfig.Profile profile, int attempt)
	{
		long first = (profile.retryInterval() != null ? profile.retryInterval() : DEFAULT_INTERVAL_SECONDS) * 1000L;
		long delay = first;
		for (int i = 1; i < attempt && delay < Long.MAX_VALUE / RATIO; i++)
		{
			delay *= RATIO;
		}
		return delay;
	}
}

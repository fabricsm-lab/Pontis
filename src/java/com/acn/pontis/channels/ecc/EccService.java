package com.acn.pontis.channels.ecc;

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
import com.acn.pontis.api.model.Header;
import com.acn.pontis.api.model.PlatformError;
import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.services.platform.PlatformClient;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Supplier;

/**
 * Asynchronous channel over the ECC Queue (02-async-ecc-channel): <code>ecc-poll</code> claims the ready output
 * records of the agent through the CIF <code>claim</code> operation (D-47) while the node has room (D-49),
 * <code>ecc-dispatch</code> validates each envelope, checks the idempotency on its correlationId (rule 5) and gives it
 * to the profile queue, <code>ecc-complete</code> closes the output record with the response through
 * <code>complete</code>. Every claimed record is closed (rule 4): with a response, or with <code>error</code> when its
 * envelope cannot be read.
 * <p>
 * The routes of Camel call {@link #poll()} and {@link #complete(Envelope)}; this class holds the logic, testable
 * without Camel.
 */
public final class EccService
{
	private static final Logger log = LoggerFactory.getLogger(EccService.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	/**
	 * Queue of the profiles (<code>cif.&lt;PROFILE&gt;</code>).
	 */
	public interface ProfileGateway
	{
		/**
		 * Put a request on the queue of its profile, persistently.
		 *
		 * @param profile profile
		 * @param request request envelope
		 * @param payload request envelope as received, JSON text
		 * @throws RuntimeException when the queue cannot take it
		 */
		void send(AgentConfig.Profile profile, Envelope request, String payload);
	}

	/**
	 * Settings of the channel.
	 *
	 * @param batchSize    maximum records of one claim (<code>ecc.poll.batchSize</code>)
	 * @param maxInFlight  messages in processing above which nothing is claimed (<code>ecc.poll.maxInFlight</code>)
	 * @param lease        lease of a claim (<code>ecc.claim.lease</code>)
	 * @param retention    time a DONE entry is kept (<code>idempotency.retention</code>)
	 */
	public record Settings(int batchSize, int maxInFlight, Duration lease, Duration retention)
	{
	}

	private static final Duration PURGE_EVERY = Duration.ofHours(1);

	private final PlatformClient platform;
	private final Supplier<AgentConfig> config;
	private final IdempotencyStore store;
	private final ProfileGateway gateway;
	private final Settings settings;
	private final Clock clock;
	private Instant nextPurge = Instant.MIN;
	private boolean throttled;

	/**
	 * Create the channel.
	 *
	 * @param platform      CIF client
	 * @param config   current configuration of the agent
	 * @param store    idempotency store, open
	 * @param gateway  profile queues
	 * @param settings settings
	 * @param clock    clock
	 */
	public EccService(PlatformClient platform, Supplier<AgentConfig> config, IdempotencyStore store, ProfileGateway gateway, Settings settings,
			Clock clock)
	{
		this.platform = platform;
		this.config = config;
		this.store = store;
		this.gateway = gateway;
		this.settings = settings;
		this.clock = clock;
	}

	/**
	 * One poll (<code>ecc-poll</code>): deliver the responses still waiting for CIF, remove the old idempotency entries,
	 * then claim and dispatch while the node has room; a full batch is followed at once by another claim.
	 *
	 * @return number of records claimed; 0 means the poller waits <code>ecc.poll.interval</code>
	 * @throws PlatformException when CIF refuses the claim or cannot be reached
	 */
	public int poll()
	{
		for (IdempotencyStore.Entry entry : store.pending())
		{
			deliver(entry.correlationId());
		}
		purge();

		int claimed = 0;
		while (true)
		{
			int room = settings.maxInFlight() - store.inFlight();
			String full = fullProfile();
			if (room <= 0 || full != null)
			{
				if (!throttled)
				{
					log.warn("ECC poll paused: {}", full != null ? "profile " + full + " has reached its max_in_flight"
							: store.inFlight() + " messages in processing (ecc.poll.maxInFlight)");
				}
				throttled = true;
				return claimed;
			}
			if (throttled) log.info("ECC poll resumed");
			throttled = false;

			int max = Math.min(settings.batchSize(), room);
			PlatformClient.ClaimAnswer answer = platform.claim(max, settings.lease().toSeconds());
			for (PlatformClient.OutputRecord record : answer.records())
			{
				dispatch(answer.claimMarker(), record);
			}
			claimed += answer.records().size();
			if (answer.records().size() < max) return claimed;
		}
	}

	/**
	 * Dispatch one claimed record (<code>ecc-dispatch</code>). Never throws: a record that cannot be dispatched is
	 * closed at once.
	 *
	 * @param claimMarker claim marker
	 * @param record      output record
	 */
	public void dispatch(String claimMarker, PlatformClient.OutputRecord record)
	{
		Envelope request;
		try
		{
			request = EnvelopeCodec.parse(record.payload());
			check(record, request);
		}
		catch (PlatformException e)
		{
			log.error("ECC record {} refused: {}", record.sysId(), e.getMessage());
			closeWithError(record, claimMarker, e.getCode().code() + " " + e.getMessage());
			return;
		}

		Header header = request.header();
		IdempotencyStore.Admission admission = store.admit(request, record.sysId(), claimMarker);
		if (admission.duplicate())
		{
			duplicate(request, admission.entry());
			return;
		}

		Envelope failure = null;
		AgentConfig.Profile profile = config.get().profile(header.profile());
		try
		{
			if (profile == null) throw unavailable(header.profile());
			if (profile.message(header.message()) == null)
			{
				throw new PlatformException(PlatformException.Code.CIF_404, "message", "message " + header.message() + " not active in profile "
						+ header.profile());
			}
			gateway.send(profile, request, record.payload());
			log.debug("ECC {} {}.{} dispatched", header.correlationId(), header.profile(), header.message());
		}
		catch (PlatformException e)
		{
			failure = request.failed(e.toError());
		}
		catch (RuntimeException e)
		{
			log.error("ECC {} not put on the queue of {}: {}", header.correlationId(), header.profile(), Masking.mask(String.valueOf(e.getMessage())));
			failure = request.failed(new PlatformError(PlatformException.Code.CIF_503.code(), "queue", "profile queue not available", true));
		}

		if (failure != null) complete(failure);
	}

	/**
	 * Close a message with its response (<code>ecc-complete</code>), called by the profile route with the SUCCESS or
	 * FAILED response (FAILED also after the last redelivery). The response is recorded first, then delivered; a
	 * response CIF did not take is delivered again by the next poll.
	 *
	 * @param response response envelope
	 */
	public void complete(Envelope response)
	{
		String correlationId = response.header().correlationId();
		String code = response.error() != null ? response.error().code() : null;
		IdempotencyStore.Entry entry = store.done(correlationId, response.status().name(), code, EnvelopeCodec.write(response));
		if (entry == null)
		{
			log.warn("ECC {} response dropped: correlationId unknown to the idempotency store", correlationId);
			return;
		}
		deliver(correlationId);
	}

	private void duplicate(Envelope request, IdempotencyStore.Entry entry)
	{
		String correlationId = entry.correlationId();
		if (entry.state() == IdempotencyStore.State.QUEUED)
		{
			// claimed again after a lease expiry: the running message completes the latest record
			log.info("ECC {} claimed again while in processing: the latest record {} will be completed", correlationId, entry.outputSysId());
			return;
		}

		if (hasResponse(correlationId))
		{
			// the response was not delivered to the previous claim (refused or CIF down): this claim takes it
			log.info("ECC {} claimed again: response delivered to the record {}", correlationId, entry.outputSysId());
		}
		else
		{
			log.info("ECC {} duplicate: already processed ({}), answered with CIF-409", correlationId, entry.status());
			store.respond(correlationId, EnvelopeCodec.write(alreadyProcessed(request, entry)));
		}
		deliver(correlationId);
	}

	private static Envelope alreadyProcessed(Envelope request, IdempotencyStore.Entry entry)
	{
		return request.failed(new PlatformError(PlatformException.Code.CIF_409.code(), "duplicate", "correlationId already processed: "
				+ entry.status() + (entry.errorCode() != null ? " " + entry.errorCode() : "") + " at " + entry.completed(), false));
	}

	private boolean hasResponse(String correlationId)
	{
		try
		{
			return store.response(correlationId) != null;
		}
		catch (PlatformException e)
		{
			return false;
		}
	}

	private void deliver(String correlationId)
	{
		IdempotencyStore.Entry entry = store.get(correlationId);
		if (entry == null || !entry.pending()) return;

		try
		{
			String response = hasResponse(correlationId) ? store.response(correlationId) : null;
			if (response == null)
			{
				// response lost by a restart of the node: the record is closed with the previous status
				Envelope request = store.request(correlationId);
				if (request == null)
				{
					store.delivery(correlationId, entry.outputSysId(), entry.claimMarker(), false);
					log.error("ECC {} cannot be completed: request header missing in the idempotency store", correlationId);
					return;
				}
				store.respond(correlationId, EnvelopeCodec.write(alreadyProcessed(request, entry)));
				response = store.response(correlationId);
			}
			PlatformClient.Reprocess reprocess = entry.reprocess() > 0 ? new PlatformClient.Reprocess(entry.reprocess(), entry.reprocessedBy()) : null;
			PlatformClient.CompleteAnswer answer = platform.complete(entry.outputSysId(), entry.claimMarker(), correlationId, MAPPER.readTree(response), null,
					reprocess);
			store.delivery(correlationId, entry.outputSysId(), entry.claimMarker(), true);
			log.info("ECC {} {}.{} completed: {}{}", correlationId, entry.profile(), entry.message(), entry.status(),
					answer.alreadyClosed() ? " (record already closed)" : "");
		}
		catch (PlatformException e)
		{
			if (e.getCode().retryable())
			{
				log.warn("ECC {} completion not delivered, retried by the next poll: {}", correlationId, e.getMessage());
			}
			else
			{
				// 409: claimed again by another marker, the new claim brings the record to complete
				store.delivery(correlationId, entry.outputSysId(), entry.claimMarker(), false);
				log.warn("ECC {} completion of {} refused by CIF: {}", correlationId, entry.outputSysId(), e.getMessage());
			}
		}
		catch (JsonProcessingException e)
		{
			store.delivery(correlationId, entry.outputSysId(), entry.claimMarker(), false);
			log.error("ECC {} stored response not readable", correlationId);
		}
	}

	private void closeWithError(PlatformClient.OutputRecord record, String claimMarker, String error)
	{
		try
		{
			platform.complete(record.sysId(), claimMarker, record.source() != null ? record.source() : record.sysId(), null, error);
		}
		catch (PlatformException e)
		{
			// the record stays in processing: CIF claims it again after the lease, and it is refused again
			log.error("ECC record {} not closed: {}", record.sysId(), e.getMessage());
		}
	}

	private static void check(PlatformClient.OutputRecord record, Envelope request)
	{
		Header header = request.header();
		if (request.isResponse())
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "envelope", "an output record must hold a request, not a response");
		}
		if (header.execution() != Header.Execution.ASYNC)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "execution", "a message of the ECC Queue must be asynchronous");
		}
		if (record.source() != null && !record.source().equals(header.correlationId()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "correlation", "source of the record and correlationId of the envelope differ");
		}
		String name = record.name();
		if (name != null && !name.equals(header.message()))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "name", "name of the record " + name + " does not match the message "
					+ header.message());
		}
	}

	private String fullProfile()
	{
		for (AgentConfig.Profile profile : config.get().profiles().values())
		{
			Integer limit = profile.maxInFlight();
			if (limit != null && limit > 0 && store.inFlight(profile.interfaceId()) >= limit) return profile.interfaceId();
		}
		return null;
	}

	private PlatformException unavailable(String profile)
	{
		String error = config.get().errors().get(profile);
		if (error != null)
		{
			return new PlatformException(PlatformException.Code.CIF_503, "profile", "profile " + profile + " not loaded on this node: " + error);
		}
		return new PlatformException(PlatformException.Code.CIF_404, "profile", "profile " + profile + " not assigned to this backend");
	}

	private void purge()
	{
		Instant now = clock.instant();
		if (now.isBefore(nextPurge)) return;
		nextPurge = now.plus(PURGE_EVERY);
		int removed = store.purge(settings.retention());
		if (removed > 0) log.info("Idempotency store: {} entries older than {} removed", removed, settings.retention());
	}
}

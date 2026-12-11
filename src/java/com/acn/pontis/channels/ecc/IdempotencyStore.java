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

import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.api.model.Header;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.security.LocalSecretStore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/**
 * Idempotency store of the asynchronous channel (rule 5, D-93): one entry per correlationId, persistent on the local
 * disk (<code>data/pontis/idempotency</code>, one JSON file per entry, written atomically), so a restart of the node
 * keeps it.
 * <p>
 * An entry is {@link State#QUEUED} from the dispatch to the profile queue until the profile route gives the response,
 * then {@link State#DONE}. It holds the output record and claim marker to complete (the latest claim wins: after a lease
 * expiry the same message comes again with a new marker), the status of the result and the header of the request,
 * without attributes. The response itself is kept only in memory, encrypted with the master key of the local store,
 * until CIF takes it: a completion refused or not delivered is sent again while the node runs; after a restart, and
 * for a duplicate, the record is completed with FAILED CIF-409 and the previous status (D-93).
 * DONE entries are removed after <code>idempotency.retention</code>. Never a secret value, never the attributes.
 */
public final class IdempotencyStore
{
	private static final Logger log = LoggerFactory.getLogger(IdempotencyStore.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	/**
	 * State of an entry.
	 */
	public enum State
	{
		/** On the profile queue or in the profile route. */
		QUEUED,
		/** Response given by the profile route. */
		DONE
	}

	/**
	 * Entry of the store, without the response.
	 *
	 * @param correlationId correlationId of the message
	 * @param profile       interface id of the profile
	 * @param message       name of the message
	 * @param state         state
	 * @param outputSysId   output record to complete (the latest claim)
	 * @param claimMarker   marker of the latest claim
	 * @param received      time of the first dispatch
	 * @param completed     time of the response, <code>null</code> while QUEUED
	 * @param status        status of the response (<code>SUCCESS</code>, <code>FAILED</code>), <code>null</code> while QUEUED
	 * @param errorCode     CIF error code of a FAILED response
	 * @param delivered     <code>true</code> when CIF accepted the completion of <code>outputSysId</code>
	 * @param blocked       <code>true</code> when CIF refused the completion (claimed again, or refused for good):
	 *                      delivered again only with a new claim
	 * @param reprocess     number of reprocessings from the dead-letter queue (D-37, D-106), 0 for none
	 * @param reprocessedBy user that asked for the last reprocessing, <code>null</code> for none
	 */
	public record Entry(String correlationId, String profile, String message, State state, String outputSysId, String claimMarker,
			Instant received, Instant completed, String status, String errorCode, boolean delivered, boolean blocked, int reprocess,
			String reprocessedBy)
	{
		/**
		 * Tell whether the response waits to be delivered to CIF.
		 *
		 * @return <code>true</code> for a DONE entry neither delivered nor blocked
		 */
		public boolean pending()
		{
			return state == State.DONE && !delivered && !blocked;
		}
	}

	/**
	 * Result of the admission of a claimed record.
	 *
	 * @param entry      entry after the admission
	 * @param duplicate  <code>false</code> for a new correlationId, to send to the profile queue
	 */
	public record Admission(Entry entry, boolean duplicate)
	{
	}

	private final Path dir;
	private final LocalSecretStore secrets;
	private final Clock clock;
	private final Map<String, Entry> entries = new HashMap<>();
	private final Map<String, String> headers = new HashMap<>();
	private final Map<String, String> responses = new HashMap<>();

	/**
	 * Create the store.
	 *
	 * @param dir     directory of the entries, created when missing
	 * @param secrets local store, whose master key encrypts the responses
	 * @param clock   clock
	 */
	public IdempotencyStore(Path dir, LocalSecretStore secrets, Clock clock)
	{
		this.dir = dir;
		this.secrets = secrets;
		this.clock = clock;
	}

	/**
	 * Read the entries of the directory.
	 *
	 * @return number of entries
	 * @throws PlatformException CIF-500 when the directory cannot be read
	 */
	public synchronized int open()
	{
		entries.clear();
		headers.clear();
		responses.clear();
		try
		{
			Files.createDirectories(dir);
			try (DirectoryStream<Path> files = Files.newDirectoryStream(dir, "*.json"))
			{
				for (Path file : files)
				{
					try
					{
						JsonNode node = MAPPER.readTree(file.toFile());
						Entry entry = entry(node);
						entries.put(entry.correlationId(), entry);
						headers.put(entry.correlationId(), node.path("request").asText(null));
					}
					catch (IOException | RuntimeException e)
					{
						log.error("Idempotency entry {} not readable, ignored: {}", file.getFileName(), e.getMessage());
					}
				}
			}
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "idempotency", "idempotency store " + dir + " not readable");
		}
		log.info("Idempotency store {} open ({} entries, {} queued, {} results to deliver)", dir, entries.size(), inFlight(), pending().size());
		return entries.size();
	}

	/**
	 * Admit a claimed record. A new correlationId is recorded QUEUED; a known one is a duplicate, whose output record
	 * and claim marker replace the previous ones (it is completed in their place).
	 *
	 * @param request     request envelope; only its header is kept
	 * @param outputSysId output record
	 * @param claimMarker claim marker
	 * @return admission
	 */
	public synchronized Admission admit(Envelope request, String outputSysId, String claimMarker)
	{
		Header header = request.header();
		String correlationId = header.correlationId();
		Entry known = entries.get(correlationId);
		if (known == null)
		{
			Entry entry = new Entry(correlationId, header.profile(), header.message(), State.QUEUED, outputSysId, claimMarker, clock.instant(),
					null, null, null, false, false, 0, null);
			headers.put(correlationId, EnvelopeCodec.write(new Envelope(header, null, null, null, null)));
			save(entry);
			return new Admission(entry, false);
		}

		boolean sameRecord = outputSysId.equals(known.outputSysId()) && claimMarker.equals(known.claimMarker());
		Entry entry = new Entry(correlationId, known.profile(), known.message(), known.state(), outputSysId, claimMarker, known.received(),
				known.completed(), known.status(), known.errorCode(), sameRecord && known.delivered(), sameRecord && known.blocked(), known.reprocess(),
				known.reprocessedBy());
		save(entry);
		return new Admission(entry, true);
	}

	/**
	 * Record the response of a message.
	 *
	 * @param correlationId correlationId
	 * @param status        status of the response
	 * @param errorCode     CIF error code of a FAILED response
	 * @param response      response envelope, JSON text; kept encrypted in memory until delivered
	 * @return entry, <code>null</code> when the correlationId is unknown (removed by a DLQ reset, or never admitted)
	 */
	public synchronized Entry done(String correlationId, String status, String errorCode, String response)
	{
		Entry known = entries.get(correlationId);
		if (known == null) return null;

		Entry entry = new Entry(correlationId, known.profile(), known.message(), State.DONE, known.outputSysId(), known.claimMarker(),
				known.received(), clock.instant(), status, errorCode, false, false, known.reprocess(), known.reprocessedBy());
		save(entry);
		responses.put(correlationId, secrets.seal(response));
		return entry;
	}

	/**
	 * Set the response to deliver for a DONE entry without changing its result: the FAILED CIF-409 of a duplicate.
	 *
	 * @param correlationId correlationId
	 * @param response      response envelope, JSON text
	 * @return entry, <code>null</code> when unknown or not DONE
	 */
	public synchronized Entry respond(String correlationId, String response)
	{
		Entry known = entries.get(correlationId);
		if (known == null || known.state() != State.DONE) return null;

		Entry entry = new Entry(correlationId, known.profile(), known.message(), known.state(), known.outputSysId(), known.claimMarker(),
				known.received(), known.completed(), known.status(), known.errorCode(), false, false, known.reprocess(), known.reprocessedBy());
		save(entry);
		responses.put(correlationId, secrets.seal(response));
		return entry;
	}

	/**
	 * Record the answer of CIF to a completion.
	 *
	 * @param correlationId correlationId
	 * @param outputSysId   output record completed
	 * @param claimMarker   claim marker used
	 * @param delivered     <code>true</code> when CIF accepted it, <code>false</code> when it refused it for good
	 */
	public synchronized void delivery(String correlationId, String outputSysId, String claimMarker, boolean delivered)
	{
		Entry known = entries.get(correlationId);
		// a new claim arrived meanwhile: its completion is still to do
		if (known == null || !outputSysId.equals(known.outputSysId()) || !claimMarker.equals(known.claimMarker())) return;

		Entry entry = new Entry(correlationId, known.profile(), known.message(), known.state(), known.outputSysId(), known.claimMarker(),
				known.received(), known.completed(), known.status(), known.errorCode(), delivered, !delivered, known.reprocess(), known.reprocessedBy());
		save(entry);
		if (delivered) responses.remove(correlationId);
	}

	/**
	 * Get an entry.
	 *
	 * @param correlationId correlationId
	 * @return entry, <code>null</code> when unknown
	 */
	public synchronized Entry get(String correlationId)
	{
		return entries.get(correlationId);
	}

	/**
	 * Get the request of an entry, without attributes: base of the FAILED CIF-409 response of a duplicate.
	 *
	 * @param correlationId correlationId
	 * @return request envelope without attributes, <code>null</code> when unknown
	 */
	public Envelope request(String correlationId)
	{
		String header;
		synchronized (this)
		{
			header = headers.get(correlationId);
		}
		return header != null ? EnvelopeCodec.parse(header) : null;
	}

	/**
	 * Get the response of a DONE entry not yet delivered.
	 *
	 * @param correlationId correlationId
	 * @return response envelope, JSON text; <code>null</code> when there is none (delivered, or lost by a restart)
	 * @throws PlatformException CIF-500 when it cannot be decrypted with the master key of the node
	 */
	public String response(String correlationId)
	{
		String sealed;
		synchronized (this)
		{
			sealed = responses.get(correlationId);
		}
		return sealed != null ? secrets.unseal(sealed) : null;
	}

	/**
	 * Put a message of the dead-letter queue back in processing (D-37, D-106): an entry DONE with a FAILED result, or
	 * an entry left QUEUED by an internal error, becomes QUEUED again with the same output record and claim; its
	 * response is then completed with the reprocessing flag, so CIF accepts a second result for the closed record.
	 *
	 * @param correlationId correlationId
	 * @param requestedBy   user of the console
	 * @return entry after the change, <code>null</code> when the entry is unknown (expired) or DONE with success
	 */
	public synchronized Entry requeue(String correlationId, String requestedBy)
	{
		Entry known = entries.get(correlationId);
		if (known == null || known.state() == State.DONE && !"FAILED".equals(known.status())) return null;
		Entry entry = new Entry(correlationId, known.profile(), known.message(), State.QUEUED, known.outputSysId(), known.claimMarker(),
				known.received(), null, null, null, false, false, known.reprocess() + 1, requestedBy);
		save(entry);
		responses.remove(correlationId);
		return entry;
	}


	/**
	 * Count the messages in processing (back-pressure, D-49).
	 *
	 * @return number of QUEUED entries
	 */
	public synchronized int inFlight()
	{
		int count = 0;
		for (Entry entry : entries.values())
		{
			if (entry.state() == State.QUEUED) count++;
		}
		return count;
	}

	/**
	 * Count the messages of a profile in processing (back-pressure of the profile, D-49).
	 *
	 * @param profile interface id
	 * @return number of QUEUED entries of the profile
	 */
	public synchronized int inFlight(String profile)
	{
		int count = 0;
		for (Entry entry : entries.values())
		{
			if (entry.state() == State.QUEUED && profile.equals(entry.profile())) count++;
		}
		return count;
	}

	/**
	 * List the responses waiting to be delivered to CIF.
	 *
	 * @return entries, oldest response first
	 */
	public synchronized List<Entry> pending()
	{
		List<Entry> list = new ArrayList<>();
		for (Entry entry : entries.values())
		{
			if (entry.pending()) list.add(entry);
		}
		list.sort((a, b) -> a.completed().compareTo(b.completed()));
		return list;
	}

	/**
	 * Remove the DONE entries older than the retention. An entry whose response was never delivered is kept.
	 *
	 * @param retention retention
	 * @return number of entries removed
	 */
	public synchronized int purge(Duration retention)
	{
		Instant limit = clock.instant().minus(retention);
		List<String> old = new ArrayList<>();
		for (Entry entry : entries.values())
		{
			if (entry.state() == State.DONE && (entry.delivered() || entry.blocked()) && entry.completed().isBefore(limit))
			{
				old.add(entry.correlationId());
			}
		}
		for (String correlationId : old)
		{
			remove(correlationId);
		}
		return old.size();
	}

	/**
	 * Count the entries.
	 *
	 * @return number of entries
	 */
	public synchronized int size()
	{
		return entries.size();
	}

	private void remove(String correlationId)
	{
		try
		{
			Files.deleteIfExists(file(correlationId));
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "idempotency", "idempotency entry not removed: " + e.getMessage());
		}
		entries.remove(correlationId);
		headers.remove(correlationId);
		responses.remove(correlationId);
	}

	private void save(Entry entry)
	{
		ObjectNode node = MAPPER.createObjectNode();
		node.put("correlationId", entry.correlationId());
		node.put("profile", entry.profile());
		node.put("message", entry.message());
		node.put("state", entry.state().name());
		node.put("outputSysId", entry.outputSysId());
		node.put("claimMarker", entry.claimMarker());
		node.put("received", entry.received().toString());
		if (entry.completed() != null) node.put("completed", entry.completed().toString());
		if (entry.status() != null) node.put("status", entry.status());
		if (entry.errorCode() != null) node.put("errorCode", entry.errorCode());
		node.put("delivered", entry.delivered());
		node.put("blocked", entry.blocked());
		if (entry.reprocess() > 0)
		{
			node.put("reprocess", entry.reprocess());
			node.put("reprocessedBy", entry.reprocessedBy());
		}
		node.put("request", headers.get(entry.correlationId()));

		Path file = file(entry.correlationId());
		Path temp = file.resolveSibling(file.getFileName() + ".tmp");
		try
		{
			Files.write(temp, MAPPER.writeValueAsString(node).getBytes(StandardCharsets.UTF_8));
			try
			{
				Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			}
			catch (AtomicMoveNotSupportedException e)
			{
				Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING);
			}
		}
		catch (IOException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, "idempotency", "idempotency entry not written: " + e.getMessage());
		}

		entries.put(entry.correlationId(), entry);
	}

	private Path file(String correlationId)
	{
		try
		{
			byte[] hash = MessageDigest.getInstance("SHA-256").digest(correlationId.getBytes(StandardCharsets.UTF_8));
			return dir.resolve(HexFormat.of().formatHex(hash) + ".json");
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	private static Entry entry(JsonNode node)
	{
		return new Entry(node.path("correlationId").asText(), node.path("profile").asText(null), node.path("message").asText(null),
				State.valueOf(node.path("state").asText()), node.path("outputSysId").asText(null), node.path("claimMarker").asText(null),
				Instant.parse(node.path("received").asText()), node.hasNonNull("completed") ? Instant.parse(node.get("completed").asText()) : null,
				node.path("status").asText(null), node.path("errorCode").asText(null), node.path("delivered").asBoolean(),
				node.path("blocked").asBoolean(),
				node.path("reprocess").asInt(0), node.path("reprocessedBy").asText(null));
	}
}

package com.acn.pontis.services.platform;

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
import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.api.model.Envelope;
import com.acn.pontis.api.model.EnvelopeCodec;
import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Client of the CIF REST API 1.0 (<code>/api/acn_cif/v1</code>, <code>res/CIF/API.md</code> section 1), over
 * {@link ServiceNowService}. Every call carries the headers of the contract: <code>X-CIF-Contract</code>,
 * <code>X-Pontis-Agent</code>, <code>X-Pontis-Node</code> and <code>X-Correlation-ID</code> (a request id when the call
 * concerns no message).
 * <p>
 * Release 1 milestone M2: <code>heartbeat</code> (1.3) and <code>catalog</code> (1.5). <code>claim</code> and
 * <code>complete</code> come with the ECC channel (M3), <code>sync</code> and the ECC input records of the
 * inbound messages with the inbound channel (M4, step 16); <code>pairing/confirm</code> (1.6) is not authenticated and is called by the pairing itself.
 */
public final class PlatformClient
{
	/** Contract header. */
	public static final String HEADER_CONTRACT = "X-CIF-Contract";

	/** Agent header. */
	public static final String HEADER_AGENT = "X-Pontis-Agent";

	/** Node header. */
	public static final String HEADER_NODE = "X-Pontis-Node";

	/** Correlation header. */
	public static final String HEADER_CORRELATION = "X-Correlation-ID";

	/** Instance header, sent by CIF on every call to Pontis. */
	public static final String HEADER_INSTANCE = "X-CIF-Instance";

	static final ObjectMapper MAPPER = new ObjectMapper();

	/**
	 * Answer of the heartbeat.
	 *
	 * @param configVersion current configuration version of the agent in CIF; a node with another one refreshes (D-31)
	 * @param agentStatus   status of the agent in CIF
	 * @param serverTime    time of the instance
	 */
	public record HeartbeatAnswer(String configVersion, String agentStatus, String serverTime)
	{
        //nothing to be done here
	}

	/**
	 * ECC output record claimed by this node (1.1).
	 *
	 * @param sysId     sys_id of the output record
	 * @param name      name of the record: the message id, e.g. <code>CREATE_VM</code> (D-93)
	 * @param source    correlationId of the message
	 * @param createdOn creation time
	 * @param payload   request envelope, JSON text
	 */
	public record OutputRecord(String sysId, String name, String source, String createdOn, String payload)
	{
        //nothing to be done here
	}

	/**
	 * Answer of a claim (1.1).
	 *
	 * @param claimMarker marker written by CIF in the claimed records, <code>&lt;nodeId&gt;|&lt;time&gt;</code>
	 * @param records     records claimed by this call, oldest first; empty when there is no work
	 */
	public record ClaimAnswer(String claimMarker, List<OutputRecord> records)
	{
        //nothing to be done here
	}

	/**
	 * Answer of a completion (1.2).
	 *
	 * @param inputSysId    sys_id of the ECC input record
	 * @param alreadyClosed <code>true</code> when the output record was already closed
	 */
	public record CompleteAnswer(String inputSysId, boolean alreadyClosed)
	{
        //nothing to be done here
	}

	/**
	 * Reprocessing of a message of the dead-letter queue (D-106).
	 *
	 * @param attempt     number of the reprocessing (1 for the first)
	 * @param requestedBy user of the console
	 */
	public record Reprocess(int attempt, String requestedBy)
	{
        //nothing to be done here
	}

	/**
	 * Answer of the catalog publication.
	 *
	 * @param connectors connectors written
	 * @param properties properties written
	 */
	public record CatalogAnswer(int connectors, int properties)
	{
        //nothing to be done here
	}

	private final ServiceNowService service;
	private final String agent;
	private final String nodeId;

	/**
	 * Create the client.
	 *
	 * @param service ServiceNow boundary
	 * @param agent   ECC agent of the backend
	 * @param nodeId  identifier of this node
	 */
	public PlatformClient(ServiceNowService service, String agent, String nodeId)
	{
		this.service = service;
		this.agent = agent;
		this.nodeId = nodeId;
	}

	/**
	 * Get the ServiceNow boundary of the client.
	 *
	 * @return service
	 */
	public ServiceNowService service()
	{
		return service;
	}

	/**
	 * Send the heartbeat of the node (1.3). The body is built by the heartbeat; <code>agent</code> and
	 * <code>nodeId</code> are set here.
	 *
	 * @param body heartbeat body, never a secret value
	 * @return answer of CIF
	 * @throws PlatformException when CIF refuses the call or cannot be reached
	 */
	public HeartbeatAnswer heartbeat(ObjectNode body)
	{
		body.put("agent", agent);
		body.put("nodeId", nodeId);

		JsonNode answer = post("heartbeat", body, null);

		return new HeartbeatAnswer(answer.path("configVersion").asText(null), answer.path("agentStatus").asText(null),
				answer.path("serverTime").asText(null));
	}

	/**
	 * Claim the ready ECC output records of the agent (1.1).
	 *
	 * @param max          maximum records
	 * @param leaseSeconds lease of a claimed record: records left in processing longer are claimed again
	 * @return claimed records
	 * @throws PlatformException CIF-409 when the agent is not paired or not active, other codes when CIF cannot be reached
	 */
	public ClaimAnswer claim(int max, long leaseSeconds)
	{
		ObjectNode body = MAPPER.createObjectNode();

		body.put("agent", agent);
		body.put("nodeId", nodeId);
		body.put("max", max);
		body.put("leaseSeconds", leaseSeconds);

		JsonNode answer = post("claim", body, null);
		List<OutputRecord> records = new ArrayList<>();

        for (JsonNode record : answer.path("records"))
		{
			records.add(new OutputRecord(record.path("sysId").asText(null), record.path("name").asText(null),
					record.path("source").asText(null), record.path("createdOn").asText(null), record.path("payload").asText(null)));
		}
		return new ClaimAnswer(answer.path("claimMarker").asText(null), records);
	}

	/**
	 * Close an ECC output record with its response (1.2): CIF inserts the input record and sets the output record to
	 * <code>processed</code>, or to <code>error</code> when <code>errorString</code> is given and there is no response.
	 *
	 * @param outputSysId   output record
	 * @param claimMarker   marker of the claim that gave the record to this node
	 * @param correlationId correlationId of the message
	 * @param response      response envelope, <code>null</code> with an error string
	 * @param errorString   error of a record that cannot be processed, <code>null</code> with a response
	 * @return answer of CIF
	 * @throws PlatformException CIF-409 when the record was claimed again by another marker
	 */
	public CompleteAnswer complete(String outputSysId, String claimMarker, String correlationId, JsonNode response, String errorString)
	{
		return complete(outputSysId, claimMarker, correlationId, response, errorString, null);
	}

	/**
	 * Close an ECC output record (1.2), with the reprocessing of a message of the dead-letter queue (D-106): CIF then
	 * accepts a second result for a closed record (new input record, transaction updated).
	 *
	 * @param outputSysId   output record
	 * @param claimMarker   marker of the claim that gave the record to this node
	 * @param correlationId correlationId of the message
	 * @param response      response envelope, <code>null</code> with an error string
	 * @param errorString   error of a record that cannot be processed, <code>null</code> with a response
	 * @param reprocess     reprocessing, <code>null</code> for a first result
	 * @return answer of CIF
	 * @throws PlatformException CIF-409 when the record was claimed again by another marker
	 */
	public CompleteAnswer complete(String outputSysId, String claimMarker, String correlationId, JsonNode response, String errorString,
			Reprocess reprocess)
	{
		ObjectNode body = MAPPER.createObjectNode();
		body.put("outputSysId", outputSysId);
		body.put("nodeId", nodeId);
		body.put("claimMarker", claimMarker);
		body.put("state", response != null ? "processed" : "error");

        if (errorString != null) body.put("errorString", errorString);
		else body.putNull("errorString");

        if (response != null) body.set("response", response);
		else body.putNull("response");

        if (reprocess != null)
		{
			ObjectNode item = body.putObject("reprocess");
			item.put("attempt", reprocess.attempt());
			if (reprocess.requestedBy() != null) item.put("requestedBy", reprocess.requestedBy());
		}

		JsonNode answer = post("complete", body, correlationId);
		return new CompleteAnswer(answer.path("inputSysId").asText(null), answer.path("alreadyClosed").asBoolean(false));
	}

	/**
	 * Deliver an inbound asynchronous message (D-13, 1.7): ECC input record, agent of the node, topic
	 * <code>ecc.topic.in</code>, name = message, source = correlationId, payload = inbound envelope. With files
	 * (D-104) the record is inserted with <code>state = processing</code>, the files are uploaded to it and the record is
	 * set to <code>ready</code> with the envelope listing them (<code>ref</code> = attachment sys_id); a failed upload
	 * sets the record to <code>error</code>.
	 *
	 * @param topic    input topic (<code>CIF_IN</code>)
	 * @param envelope inbound envelope, without attachments
	 * @param files    files received, may be empty
	 * @return sys_id of the input record
	 * @throws PlatformException when CIF refuses the record or a file, or cannot be reached
	 */
	public String inbound(String topic, Envelope envelope, List<ConnectorFile> files)
	{
		String correlationId = envelope.header().correlationId();

		Map<String, String> fields = new LinkedHashMap<>();
		fields.put("agent", agent);
		fields.put("topic", topic);
		fields.put("queue", "input");
		fields.put("name", envelope.header().message());
		fields.put("source", correlationId);

        if (files == null || files.isEmpty())
		{
			fields.put("payload", EnvelopeCodec.write(envelope));
			return service.insert("ecc_queue", fields, headers(correlationId));
		}

		fields.put("state", "processing");
		fields.put("payload", EnvelopeCodec.write(envelope));
		String sysId = service.insert("ecc_queue", fields, headers(correlationId));
		List<Envelope.Attachment> attachments;

		try
		{
			attachments = attach("ecc_queue", sysId, files, correlationId);
		}
		catch (PlatformException e)
		{
			Map<String, String> error = new LinkedHashMap<>();
			error.put("state", "error");
			error.put("error_string", "files not delivered: " + e.getMessage());

			try
			{
				service.update("ecc_queue", sysId, error, headers(correlationId));
			}
			catch (PlatformException ignored)
			{
				// the record stays in processing; the error of the upload is the answer
			}

			throw e;
		}

		Envelope complete = new Envelope(envelope.header(), envelope.attributes(), null, null, attachments);
		Map<String, String> ready = new LinkedHashMap<>();
		ready.put("payload", EnvelopeCodec.write(complete));
		ready.put("state", "ready");

        service.update("ecc_queue", sysId, ready, headers(correlationId));

        return sysId;
	}

	/**
	 * Upload files to a record (D-104).
	 *
	 * @param table         full table name
	 * @param sysId         record
	 * @param files         files
	 * @param correlationId correlationId of the message
	 * @return attachments, <code>ref</code> = attachment sys_id
	 * @throws PlatformException when the instance refuses a file or cannot be reached
	 */
	public List<Envelope.Attachment> attach(String table, String sysId, List<ConnectorFile> files, String correlationId)
	{
		List<Envelope.Attachment> attachments = new ArrayList<>();

		for (ConnectorFile file : files)
		{
			String ref = service.upload(table, sysId, file.name(), file.contentType(), file.content(), headers(correlationId));
			attachments.add(new Envelope.Attachment(file.name(), file.contentType(), file.content().length, file.sha256(), ref));
		}

		return attachments;
	}

	/**
	 * Run an inbound synchronous message in CIF (1.4) and read its response envelope.
	 *
	 * @param envelope inbound envelope, <code>execution = sync</code>
	 * @return response envelope
	 * @throws PlatformException the error of CIF (status of D-50), CIF-502 when the answer is not a response envelope
	 */
	public Envelope sync(Envelope envelope)
	{
		String correlationId = envelope.header().correlationId();
		String answer = service.post("sync/" + envelope.header().message(), EnvelopeCodec.write(envelope).getBytes(StandardCharsets.UTF_8), headers(correlationId));

        Envelope response;

		try
		{
			response = EnvelopeCodec.parse(answer);
		}
		catch (PlatformException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_502, "instance", "CIF sync: answer is not an envelope (" + e.getReason() + ")");
		}

		if (!response.isResponse()) throw new PlatformException(PlatformException.Code.CIF_502, "instance", "CIF sync: answer is not a response envelope");

        if (!correlationId.equals(response.header().correlationId()))
		{
			throw new PlatformException(PlatformException.Code.CIF_502, "instance", "CIF sync: answer of another correlationId");
		}

		return response;
	}

	/**
	 * Write the id of the TMF hub subscription of a profile on its connector instance (Table API,
	 * <code>hub_subscription</code>).
	 *
	 * @param instanceSysId record of the connector instance
	 * @param subscription  id of the subscription, <code>null</code> to clear it
	 * @throws PlatformException when CIF refuses the update or cannot be reached
	 */
	public void hubSubscription(String instanceSysId, String subscription)
	{
		Map<String, String> fields = new LinkedHashMap<>();
		fields.put("hub_subscription", subscription != null ? subscription : "");

        service.update(service.table("connector_instance"), instanceSysId, fields, headers());
	}

	/**
	 * Publish the connector catalog of the node (1.5).
	 *
	 * @param connectors connectors deployed on the node
	 * @return answer of CIF
	 * @throws PlatformException when CIF refuses the call or cannot be reached
	 */
	public CatalogAnswer catalog(List<ConnectorDescriptor> connectors)
	{
		JsonNode answer = post("catalog", catalogBody(agent, nodeId, connectors), null);

        return new CatalogAnswer(answer.path("connectors").asInt(), answer.path("properties").asInt());
	}

	/**
	 * Build the body of the catalog publication.
	 *
	 * @param agent      ECC agent
	 * @param nodeId     node
	 * @param connectors connectors
	 * @return body
	 */
	public static ObjectNode catalogBody(String agent, String nodeId, List<ConnectorDescriptor> connectors)
	{
		ObjectNode body = MAPPER.createObjectNode();
		body.put("agent", agent);
		body.put("nodeId", nodeId);

		ArrayNode list = body.putArray("connectors");

		for (ConnectorDescriptor connector : connectors)
		{
			ObjectNode item = list.addObject();
			item.put("name", connector.name());
			item.put("label", connector.label());
			item.put("version", connector.version());
			putIfSet(item, "feature", connector.feature());
			item.put("directions", connector.directions().code());
			putIfSet(item, "description", connector.description());

			ArrayNode properties = item.putArray("properties");
			for (PropertyDescriptor property : connector.properties())
			{
				ObjectNode entry = properties.addObject();
				entry.put("name", property.name());
				entry.put("label", property.label());
				entry.put("level", property.level().code());
				entry.put("scope", property.scope().code());

				if (property.direction() != null) entry.put("direction", property.direction().code());
				entry.put("type", property.type().code());

                if (property.mandatory()) entry.put("mandatory", true);
				putIfSet(entry, "defaultValue", property.defaultValue());

                if (!property.choices().isEmpty()) entry.put("choices", String.join(",", property.choices()));
				putIfSet(entry, "validation", property.validation());

                if (property.environmentSpecific()) entry.put("environmentSpecific", true);
				entry.put("order", property.order());
				putIfSet(entry, "description", property.description());
			}
		}

		return body;
	}

	private static void putIfSet(ObjectNode node, String name, String value)
	{
		if (value != null && !value.isEmpty()) node.put(name, value);
	}

	/**
	 * Headers of the contract for a call that concerns no message.
	 *
	 * @return headers, with a new request id as correlation
	 */
	public Map<String, String> headers()
	{
		return headers(UUID.randomUUID().toString());
	}

	/**
	 * Headers of the contract.
	 *
	 * @param correlationId correlation id of the message, or a request id
	 * @return headers
	 */
	public Map<String, String> headers(String correlationId)
	{
		Map<String, String> headers = new LinkedHashMap<>();
		headers.put(HEADER_CONTRACT, Envelope.CONTRACT_VERSION);
		headers.put(HEADER_AGENT, agent);
		headers.put(HEADER_NODE, nodeId);
		headers.put(HEADER_CORRELATION, correlationId);

		return headers;
	}

	private JsonNode post(String operation, JsonNode body, String correlationId)
	{
		String answer;

		try
		{
			answer = service.post(operation, MAPPER.writeValueAsBytes(body), correlationId != null ? headers(correlationId) : headers());
		}
		catch (JsonProcessingException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_500, null, "CIF " + operation + ": body cannot be written");
		}

		try
		{
			return answer == null || answer.isEmpty() ? MAPPER.createObjectNode() : MAPPER.readTree(answer);
		}
		catch (JsonProcessingException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_502, "instance", "CIF " + operation + ": answer is not JSON");
		}
	}
}

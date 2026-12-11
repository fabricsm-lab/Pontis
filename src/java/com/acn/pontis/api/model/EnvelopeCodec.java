package com.acn.pontis.api.model;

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

import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * JSON form of the {@link Envelope}: reads and validates an envelope, writes one. The validation applies the rules of
 * <code>res/CIF/envelope.schema.json</code> (the contract shared with CIF) in code, so the node needs no JSON Schema
 * library; each rule refused gives a CIF-400 whose reason is the path of the value (<code>header.correlationId</code>),
 * and an unsupported contract version gives a CIF-400 with the reason <code>contract</code> (HTTP 426).
 * Values are never copied into the messages of the errors (they could be secrets or personal data).
 * <p>
 * The validation of the attributes against the attributes declared for the message (mandatory, types) is done with
 * the configuration of the profile, not here.
 */
public final class EnvelopeCodec
{
	private static final ObjectMapper MAPPER = new ObjectMapper()
			.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
			.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
			.configure(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES, false);

	private static final Pattern CONTRACT = Pattern.compile("[0-9]+\\.[0-9]+");
	private static final Pattern CORRELATION_ID = Pattern.compile("CIF-[0-9]{4}-[0-9]{7}|PNT-[0-9]{4}-[A-Z2-7]{12}");
	private static final Pattern PROFILE = Pattern.compile("[a-z][a-z0-9_]{1,39}");
	private static final Pattern SYS_ID = Pattern.compile("[0-9a-f]{32}");
	private static final Pattern ERROR_CODE = Pattern.compile("CIF-[0-9]{3}");
	private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

	private EnvelopeCodec()
	{
		// static helpers only
	}

	/**
	 * Read and validate an envelope.
	 *
	 * @param json envelope in JSON
	 * @return envelope
	 * @throws PlatformException CIF-400 when the text is not JSON or breaks a rule of the contract
	 */
	public static Envelope parse(String json)
	{
		if (json == null || json.isBlank()) throw invalid("envelope", "empty envelope");

		JsonNode root;
		try
		{
			root = MAPPER.readTree(json);
		}
		catch (JsonProcessingException e)
		{
			throw invalid("json", "envelope is not valid JSON (line " + e.getLocation().getLineNr() + ", column "
					+ e.getLocation().getColumnNr() + ")");
		}

		return read(root);
	}

	/**
	 * Validate an envelope given as JSON tree.
	 *
	 * @param root JSON tree
	 * @return envelope
	 * @throws PlatformException CIF-400 when the tree breaks a rule of the contract
	 */
	public static Envelope read(JsonNode root)
	{
		if (root == null || !root.isObject()) throw invalid("envelope", "envelope must be a JSON object");

		Header header = readHeader(object(root, "header", "header", true));
		Map<String, Object> attributes = readAttributes(object(root, "attributes", "attributes", false));

		Envelope.Status status = null;
		JsonNode statusNode = root.get("status");
		if (statusNode != null && !statusNode.isNull())
		{
			status = enumValue(Envelope.Status.class, text(root, "status", "status", true), "status");
		}

		PlatformError error = readError(object(root, "error", "error", false));
		List<Envelope.Attachment> attachments = readAttachments(root.get("attachments"));

		if (status == null && !root.hasNonNull("attributes")) throw invalid("attributes", "a request needs attributes");
		if (status == Envelope.Status.FAILED && error == null) throw invalid("error", "a FAILED response needs an error");

		return new Envelope(header, attributes, status, error, attachments);
	}

	private static Header readHeader(JsonNode node)
	{
		String contractVersion = text(node, "contractVersion", "header.contractVersion", true);
		if (!CONTRACT.matcher(contractVersion).matches()) throw invalid("header.contractVersion", "contract version must be <major>.<minor>");
		if (!Envelope.CONTRACT_VERSIONS.contains(contractVersion))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, PlatformException.REASON_CONTRACT, "contract version " + contractVersion
					+ " is not supported by this node (supported: " + String.join(", ", Envelope.CONTRACT_VERSIONS) + ")");
		}

		String correlationId = text(node, "correlationId", "header.correlationId", true);
		check(CORRELATION_ID, correlationId, "header.correlationId", "correlationId must be CIF-yyyy-nnnnnnn or PNT-yyyy-xxxxxxxxxxxx");

		String profile = text(node, "profile", "header.profile", true);
		check(PROFILE, profile, "header.profile", "profile must be lower case letters, digits and _ (2-40)");

		String message = text(node, "message", "header.message", true);
		if (message.isEmpty()) throw invalid("header.message", "message is empty");

		Header.MessageType messageType = enumValue(Header.MessageType.class, text(node, "messageType", "header.messageType", true),
				"header.messageType");

		Header.Execution execution = Header.Execution.of(text(node, "execution", "header.execution", true));
		if (execution == null) throw invalid("header.execution", "execution must be async or sync");

		int profileVersion = integer(node, "profileVersion", "header.profileVersion", true, 1);

		Header.Source source = null;
		JsonNode sourceNode = object(node, "source", "header.source", false);
		if (sourceNode != null)
		{
			String sysId = text(sourceNode, "sys_id", "header.source.sys_id", false);
			if (sysId != null) check(SYS_ID, sysId, "header.source.sys_id", "sys_id must be 32 hexadecimal characters");
			source = new Header.Source(text(sourceNode, "table", "header.source.table", false), sysId,
					text(sourceNode, "number", "header.source.number", false));
		}

		String requestedBy = text(node, "requestedBy", "header.requestedBy", false);

		String timestamp = text(node, "timestamp", "header.timestamp", true);
		try
		{
			OffsetDateTime.parse(timestamp);
		}
		catch (DateTimeParseException e)
		{
			throw invalid("header.timestamp", "timestamp must be an ISO 8601 date-time with offset");
		}

		int chainDepth = node.hasNonNull("chainDepth") ? integer(node, "chainDepth", "header.chainDepth", true, 0) : 0;

		return new Header(contractVersion, correlationId, profile, message, messageType, execution, profileVersion, source,
				requestedBy, timestamp, chainDepth);
	}

	private static Map<String, Object> readAttributes(JsonNode node)
	{
		Map<String, Object> attributes = new LinkedHashMap<>();
		if (node == null) return attributes;

		Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
		while (fields.hasNext())
		{
			Map.Entry<String, JsonNode> field = fields.next();
			attributes.put(field.getKey(), scalar(field.getValue(), "attributes." + field.getKey()));
		}

		return attributes;
	}

	private static Object scalar(JsonNode value, String path)
	{
		if (value.isNull()) return null;
		if (value.isTextual()) return value.textValue();
		if (value.isBoolean()) return value.booleanValue();
		if (value.isIntegralNumber())
		{
			BigInteger number = value.bigIntegerValue();
			return number.bitLength() < 64 ? (Object) number.longValue() : number;
		}
		if (value.isNumber()) return value.decimalValue();

		throw invalid(path, "an attribute value must be a string, a number, a boolean or null (use indexed names for lists)");
	}

	private static PlatformError readError(JsonNode node)
	{
		if (node == null) return null;

		String code = text(node, "code", "error.code", true);
		check(ERROR_CODE, code, "error.code", "error code must be CIF-nnn");
		String message = text(node, "message", "error.message", true);
		String reason = text(node, "reason", "error.reason", false);

		boolean retryable = false;
		JsonNode retry = node.get("retryable");
		if (retry != null && !retry.isNull())
		{
			if (!retry.isBoolean()) throw invalid("error.retryable", "retryable must be true or false");
			retryable = retry.booleanValue();
		}

		return new PlatformError(code, reason, message, retryable);
	}

	private static List<Envelope.Attachment> readAttachments(JsonNode node)
	{
		List<Envelope.Attachment> attachments = new ArrayList<>();
		if (node == null || node.isNull()) return attachments;
		if (!node.isArray()) throw invalid("attachments", "attachments must be an array");

		for (int i = 0; i < node.size(); i++)
		{
			String path = "attachments[" + i + "]";
			JsonNode item = node.get(i);
			if (!item.isObject()) throw invalid(path, "an attachment must be an object");

			String sha256 = text(item, "sha256", path + ".sha256", true);
			check(SHA256, sha256, path + ".sha256", "sha256 must be 64 hexadecimal characters");
			attachments.add(new Envelope.Attachment(text(item, "name", path + ".name", true),
					text(item, "contentType", path + ".contentType", false), integer(item, "size", path + ".size", true, 0),
					sha256, text(item, "ref", path + ".ref", true)));
		}

		return attachments;
	}

	/**
	 * Write an envelope.
	 *
	 * @param envelope envelope
	 * @return JSON text
	 */
	public static String write(Envelope envelope)
	{
		return toTree(envelope).toString();
	}

	/**
	 * Get the JSON tree of an envelope.
	 *
	 * @param envelope envelope
	 * @return JSON tree
	 */
	public static ObjectNode toTree(Envelope envelope)
	{
		ObjectNode root = MAPPER.createObjectNode();

		Header header = envelope.header();
		ObjectNode node = root.putObject("header");
		node.put("contractVersion", header.contractVersion());
		node.put("correlationId", header.correlationId());
		node.put("profile", header.profile());
		node.put("message", header.message());
		node.put("messageType", header.messageType().name());
		node.put("execution", header.execution().code());
		node.put("profileVersion", header.profileVersion());
		if (header.source() != null)
		{
			ObjectNode source = node.putObject("source");
			putIfSet(source, "table", header.source().table());
			putIfSet(source, "sys_id", header.source().sysId());
			putIfSet(source, "number", header.source().number());
		}
		putIfSet(node, "requestedBy", header.requestedBy());
		node.put("timestamp", header.timestamp());
		if (header.chainDepth() > 0) node.put("chainDepth", header.chainDepth());

		if (envelope.status() != null) root.put("status", envelope.status().name());
		if (!envelope.attributes().isEmpty() || envelope.status() == null)
		{
			ObjectNode attributes = root.putObject("attributes");
			for (Map.Entry<String, Object> entry : envelope.attributes().entrySet())
			{
				putValue(attributes, entry.getKey(), entry.getValue());
			}
		}

		if (envelope.error() != null) root.set("error", errorTree(envelope.error()));

		if (!envelope.attachments().isEmpty())
		{
			ArrayNode attachments = root.putArray("attachments");
			for (Envelope.Attachment attachment : envelope.attachments())
			{
				ObjectNode item = attachments.addObject();
				item.put("name", attachment.name());
				putIfSet(item, "contentType", attachment.contentType());
				item.put("size", attachment.size());
				item.put("sha256", attachment.sha256());
				item.put("ref", attachment.ref());
			}
		}

		return root;
	}

	/**
	 * Get the HTTP body of an error: <code>{"error": {...}}</code>.
	 *
	 * @param error error
	 * @return JSON text
	 */
	public static String errorBody(PlatformError error)
	{
		ObjectNode root = MAPPER.createObjectNode();
		root.set("error", errorTree(error));
		return root.toString();
	}

	private static ObjectNode errorTree(PlatformError error)
	{
		ObjectNode node = MAPPER.createObjectNode();
		node.put("code", error.code());
		putIfSet(node, "reason", error.reason());
		node.put("message", error.message());
		node.put("retryable", error.retryable());
		return node;
	}

	private static void putValue(ObjectNode node, String name, Object value)
	{
		if (value == null) node.putNull(name);
		else if (value instanceof String) node.put(name, (String) value);
		else if (value instanceof Boolean) node.put(name, (Boolean) value);
		else if (value instanceof Long || value instanceof Integer || value instanceof Short) node.put(name, ((Number) value).longValue());
		else if (value instanceof BigInteger) node.put(name, (BigInteger) value);
		else if (value instanceof BigDecimal) node.put(name, (BigDecimal) value);
		else if (value instanceof Number) node.put(name, new BigDecimal(value.toString()));
		else throw new IllegalArgumentException("Attribute " + name + " has a value of type " + value.getClass().getName());
	}

	private static void putIfSet(ObjectNode node, String name, String value)
	{
		if (value != null) node.put(name, value);
	}

	private static JsonNode object(JsonNode parent, String name, String path, boolean mandatory)
	{
		JsonNode node = parent.get(name);
		if (node == null || node.isNull())
		{
			if (mandatory) throw invalid(path, path + " is mandatory");
			return null;
		}
		if (!node.isObject()) throw invalid(path, path + " must be an object");

		return node;
	}

	private static String text(JsonNode parent, String name, String path, boolean mandatory)
	{
		JsonNode node = parent.get(name);
		if (node == null || node.isNull())
		{
			if (mandatory) throw invalid(path, path + " is mandatory");
			return null;
		}
		if (!node.isTextual()) throw invalid(path, path + " must be a string");

		return node.textValue();
	}

	private static int integer(JsonNode parent, String name, String path, boolean mandatory, int minimum)
	{
		JsonNode node = parent.get(name);
		if (node == null || node.isNull())
		{
			if (mandatory) throw invalid(path, path + " is mandatory");
			return minimum;
		}
		if (!node.isIntegralNumber() || !node.canConvertToInt()) throw invalid(path, path + " must be an integer");
		if (node.intValue() < minimum) throw invalid(path, path + " must be at least " + minimum);

		return node.intValue();
	}

	private static <E extends Enum<E>> E enumValue(Class<E> type, String value, String path)
	{
		for (E constant : type.getEnumConstants())
		{
			if (constant.name().equals(value)) return constant;
		}

		throw invalid(path, path + " has an unknown value");
	}

	private static void check(Pattern pattern, String value, String path, String message)
	{
		if (!pattern.matcher(value).matches()) throw invalid(path, message);
	}

	private static PlatformException invalid(String path, String message)
	{
		return new PlatformException(PlatformException.Code.CIF_400, path, message);
	}
}

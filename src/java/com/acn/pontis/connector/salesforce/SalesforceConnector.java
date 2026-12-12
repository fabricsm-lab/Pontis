package com.acn.pontis.connector.salesforce;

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
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Connector <code>salesforce</code> (feature <code>pontis-salesforce</code>, D-123), on the transport of the http
 * connector: the base URL of the instance is the My Domain URL of the org, the authentication OAuth2 (client
 * credentials or JWT bearer). Operations (<code>sf.operation</code>):
 * <ul>
 * <li><code>sobject</code> (default): CreateEntry, UpdateEntry (by Id, or upsert by external ID), GetEntry,
 * DeleteEntry on <code>sf.object</code>;</li>
 * <li><code>query</code>: SOQL <code>sf.soql</code> with <code>{attribute}</code> and <code>{since}</code>, records
 * of all pages (also the poll of an inbound message);</li>
 * <li><code>composite</code>: the request is the body of the Composite API; <code>apex</code>: Apex REST on
 * <code>sf.path</code>;</li>
 * <li><code>bulkIngest</code>, <code>bulkQuery</code>, <code>bulkJob</code>: Bulk API 2.0 jobs, waited for within
 * the timeout of the call;</li>
 * <li><code>stream</code>: inbound polled message on a Streaming API channel, Change Data Capture or Platform Events
 * (CometD, {@link Streaming}, D-128).</li>
 * </ul>
 * Values of the request in SOQL are string literals (escaped) or plain literals (checked); in a path they are one
 * encoded segment: a request never changes a query or a URL.
 */
public class SalesforceConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "salesforce";
	static final String API_VERSION = "sf.apiVersion";
	static final String OPERATION = "sf.operation";
	static final String OBJECT = "sf.object";
	static final String ID = "sf.id";
	static final String EXTERNAL_ID_FIELD = "sf.externalIdField";
	static final String EXTERNAL_ID = "sf.externalId";
	static final String FIELDS = "sf.fields";
	static final String SOQL = "sf.soql";
	static final String EXCLUDE = "sf.exclude";
	static final String PATH = "sf.path";
	static final String MAX_RECORDS = "sf.maxRecords";
	static final String BULK_OPERATION = "sf.bulkOperation";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";
	static final String POLL_TIME_FIELD = "poll.timeField";
	static final String STREAM = "stream";

	private static final Logger log = LoggerFactory.getLogger(SalesforceConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_.]*)\\}");
	private static final Pattern SOQL_LITERAL = Pattern.compile("-?[0-9]+(\\.[0-9]+)?|true|false|null|TRUE|FALSE|NULL"
			+ "|[0-9]{4}-[0-9]{2}-[0-9]{2}(T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,3})?(Z|[+-][0-9]{2}:?[0-9]{2}))?");
	private static final Pattern RECORD_ID = Pattern.compile("[A-Za-z0-9]{15}([A-Za-z0-9]{3})?");
	private static final Pattern NAME_PATTERN = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");
	private static final DateTimeFormatter WATERMARK = new DateTimeFormatterBuilder().appendPattern("yyyy-MM-dd'T'HH:mm:ss")
			.optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
			.appendPattern("[XXX][XX][X]").toFormatter(Locale.ROOT);
	private static final DateTimeFormatter SOQL_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);
	private static final long BULK_WAIT_MS = 2000;

	private final PontisConnector http;
	private final ConnectorDescriptor descriptor;
	private final Streaming streaming;

	/**
	 * Create the connector, without a replay file (stream subscriptions saved in memory only).
	 *
	 * @param http    the built-in http connector, its transport
	 * @param version version of the connector bundle
	 */
	public SalesforceConnector(PontisConnector http, String version)
	{
		this(http, version, null);
	}

	/**
	 * Create the connector.
	 *
	 * @param http       the built-in http connector, its transport
	 * @param version    version of the connector bundle
	 * @param replayFile file of the replayIds of the stream subscriptions (bundle data area), null for none
	 */
	public SalesforceConnector(PontisConnector http, String version, Path replayFile)
	{
		this.http = http;
		this.descriptor = descriptor(http.descriptor(), version);
		this.streaming = new Streaming(http, replayFile);
	}

	/**
	 * Stop the stream subscribers; the saved replayIds stay.
	 */
	public void close()
	{
		streaming.close();
	}

	@Override
	public ConnectorDescriptor descriptor()
	{
		return descriptor;
	}

	@Override
	public ConnectorResult execute(ConnectorCall call)
	{
		long deadline = System.nanoTime() + call.timeout().toNanos();
		JsonNode request = request(call.body());
		boolean poll = call.messageSetting(PontisConnector.POLL_SINCE, null) != null && call.messageSetting(POLL_PATH, null) != null;
		if (STREAM.equals(call.messageSetting(OPERATION, "sobject")))
		{
			if (!poll) throw config(OPERATION + " = stream is for an inbound message with " + POLL_INTERVAL + " and " + POLL_PATH);
			return streaming.poll(call);
		}
		String operation = poll ? "query" : call.messageSetting(OPERATION, "sobject");
		switch (operation)
		{
			case "sobject":
				return sobject(call, request);
			case "query":
				return query(call, request);
			case "composite":
				return composite(call);
			case "apex":
				return apex(call, request);
			case "bulkIngest":
				return bulkIngest(call, request, deadline);
			case "bulkQuery":
				return bulkQuery(call, request, deadline);
			case "bulkJob":
				return bulkJob(call, request);
			default:
				throw config(OPERATION + " must be sobject, query, composite, apex, bulkIngest, bulkQuery, bulkJob or stream");
		}
	}

	/**
	 * Outcome of a stream event: it leaves the buffer of its subscription and its replayId is saved.
	 */
	@Override
	public void polled(ConnectorCall call, String item, String outcome)
	{
		if (STREAM.equals(call.messageSetting(OPERATION, "sobject"))) streaming.polled(call, item, outcome);
	}

	/**
	 * Connectivity test: the steps of the http connector (dns, tcp / tls, token), then <code>api</code>: the limits of
	 * the org with the token (version and authorization).
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		for (TestStep step : http.test(httpCall(call, "GET", null, null, null)))
		{
			if (!"health".equals(step.name())) steps.add(step);
			if (TestStep.FAILED.equals(step.status())) return steps;
		}
		long start = System.nanoTime();
		try
		{
			ConnectorResult answer = send(call, "GET", data(call) + "/limits", null, null);
			if (!answer.success()) throw fault(answer).failure();
			int remaining = parse(answer.body()).path("DailyApiRequests").path("Remaining").asInt(-1);
			steps.add(TestStep.ok("api", start, "API " + apiVersion(call) + (remaining >= 0 ? ", " + remaining + " daily requests left" : "")));
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed("api", start, e));
		}
		return steps;
	}

	// ------------------------------------------------------------------ sObjects

	private ConnectorResult sobject(ConnectorCall call, JsonNode request)
	{
		String object = name(call.messageSetting(OBJECT, null), OBJECT);
		String base = data(call) + "/sobjects/" + object;
		String type = call.messageType() != null ? call.messageType() : "";
		String externalField = call.messageSetting(EXTERNAL_ID_FIELD, null);
		switch (type)
		{
			case "CreateEntry":
				if (externalField != null) return upsert(call, request, base, externalField);
				return answer(send(call, "POST", base, body(call, request), "application/json"), type, null);
			case "UpdateEntry":
				if (externalField != null) return upsert(call, request, base, externalField);
				String id = recordId(call, request);
				return answer(send(call, "PATCH", base + "/" + id, body(call, request), "application/json"), type, id);
			case "GetEntry":
				String fields = call.messageSetting(FIELDS, null);
				String query = fields != null ? "?fields=" + encode(names(fields, FIELDS)) : "";
				String target = externalField != null ? base + "/" + name(externalField, EXTERNAL_ID_FIELD) + "/" + externalId(call, request)
						: base + "/" + recordId(call, request);
				return answer(send(call, "GET", target + query, null, null), type, null);
			case "DeleteEntry":
				String deleted = externalField != null ? base + "/" + name(externalField, EXTERNAL_ID_FIELD) + "/" + externalId(call, request)
						: base + "/" + recordId(call, request);
				return answer(send(call, "DELETE", deleted, null, null), type, null);
			default:
				throw config("message type " + type + " not supported by salesforce sobject");
		}
	}

	private ConnectorResult upsert(ConnectorCall call, JsonNode request, String base, String field)
	{
		String url = base + "/" + name(field, EXTERNAL_ID_FIELD) + "/" + externalId(call, request);
		ObjectNode body = (ObjectNode) parse(body(call, request));
		body.remove(field);
		return answer(send(call, "PATCH", url, body.toString(), "application/json"), "UpsertEntry", null);
	}

	/**
	 * Answer of the REST API: 201 created, 200 read, 204 updated or deleted (no body); errors with the CIF code of
	 * their <code>errorCode</code>.
	 */
	private static ConnectorResult answer(ConnectorResult answer, String type, String id)
	{
		if (!answer.success()) return fault(answer);
		if (answer.status() == 204)
		{
			ObjectNode body = MAPPER.createObjectNode();
			if (id != null) body.put("id", id);
			body.put("DeleteEntry".equals(type) ? "deleted" : "updated", true);
			return ConnectorResult.ok(200, answer.headers(), body.toString(), "application/json");
		}
		if ("UpsertEntry".equals(type))
		{
			ObjectNode body = (ObjectNode) parse(answer.body());
			if (!body.has("created")) body.put("created", answer.status() == 201);
			return ConnectorResult.ok(200, answer.headers(), body.toString(), "application/json");
		}
		if ("GetEntry".equals(type))
		{
			JsonNode record = parse(answer.body());
			if (record.isObject()) ((ObjectNode) record).remove("attributes");
			return ConnectorResult.ok(200, answer.headers(), record.toString(), "application/json");
		}
		return answer;
	}

	// ------------------------------------------------------------------ SOQL, composite, Apex REST

	private ConnectorResult query(ConnectorCall call, JsonNode request)
	{
		String soql = soql(call, request);
		int max = number(call.messageSetting(MAX_RECORDS, null), MAX_RECORDS, 2000, 1, 50000);
		ArrayNode records = MAPPER.createArrayNode();
		String url = data(call) + "/query?q=" + encode(soql);
		while (url != null)
		{
			ConnectorResult answer = send(call, "GET", url, null, null);
			if (!answer.success()) return fault(answer);
			JsonNode page = parse(answer.body());
			for (JsonNode record : page.path("records"))
			{
				if (records.size() >= max) throw new ConnectorException("CIF-413", "records", "more than " + max + " records (" + MAX_RECORDS + ")", false);
				records.add(clean(record));
			}
			url = page.path("done").asBoolean(true) ? null : relative(page.path("nextRecordsUrl").asText(null));
		}
		if ("GetEntry".equals(call.messageType()))
		{
			if (records.isEmpty()) return fault(404, "no record matches the query");
			if (records.size() > 1) throw new ConnectorException("CIF-409", "records", "more than one record matches the query", false);
			return ConnectorResult.ok(200, Map.of(), records.get(0).toString(), "application/json");
		}
		return ConnectorResult.ok(200, Map.of(), records.toString(), "application/json");
	}

	private ConnectorResult composite(ConnectorCall call)
	{
		ConnectorResult answer = send(call, "POST", data(call) + "/composite", call.body(), "application/json");
		if (!answer.success()) return fault(answer);
		JsonNode json = parse(answer.body());
		for (JsonNode part : json.path("compositeResponse"))
		{
			int status = part.path("httpStatusCode").asInt(200);
			if (status >= 400)
			{
				ConnectorException failure = failure(status, part.path("body"));
				return ConnectorResult.fault(status, answer.headers(), answer.body(), "application/json", failure);
			}
		}
		return answer;
	}

	private ConnectorResult apex(ConnectorCall call, JsonNode request)
	{
		String template = call.messageSetting(PATH, null);
		if (template == null) throw config("message " + call.messageId() + " has no " + PATH);
		String path = pathTemplate(template, request);
		String method = call.messageSetting("method", method(call.messageType()));
		String body = "GET".equals(method) || "DELETE".equals(method) ? null : call.body();
		ConnectorResult answer = send(call, method, "services/apexrest/" + path, body, body != null ? "application/json" : null);
		return answer.success() ? answer : fault(answer);
	}

	// ------------------------------------------------------------------ Bulk API 2.0

	/**
	 * Ingest job: records of the request (<code>records</code> or a JSON array) as CSV, upload, close, wait; the answer
	 * is the job with the failed records, or the job still running when the timeout comes.
	 */
	private ConnectorResult bulkIngest(ConnectorCall call, JsonNode request, long deadline)
	{
		String object = name(call.messageSetting(OBJECT, null), OBJECT);
		String operation = call.messageSetting(BULK_OPERATION, "insert");
		if (!List.of("insert", "update", "upsert", "delete", "hardDelete").contains(operation))
		{
			throw config(BULK_OPERATION + " must be insert, update, upsert, delete or hardDelete");
		}
		JsonNode records = request.isArray() ? request : request.path("records");
		if (!records.isArray() || records.isEmpty()) throw new ConnectorException("CIF-400", "parameters", "no records for the bulk job", false);

		ObjectNode job = MAPPER.createObjectNode();
		job.put("object", object);
		job.put("operation", operation);
		job.put("contentType", "CSV");
		job.put("lineEnding", "LF");
		if ("upsert".equals(operation)) job.put("externalIdFieldName", name(call.messageSetting(EXTERNAL_ID_FIELD, null), EXTERNAL_ID_FIELD));
		String jobs = data(call) + "/jobs/ingest";
		JsonNode created = parse(require(send(call, "POST", jobs, job.toString(), "application/json")).body());
		String id = created.path("id").asText();
		require(send(call, "PUT", jobs + "/" + id + "/batches", Csv.write(records), "text/csv"));
		require(send(call, "PATCH", jobs + "/" + id, "{\"state\":\"UploadComplete\"}", "application/json"));
		log.info("{} {}: bulk {} job {} on {} with {} records", call.interfaceId(), call.correlationId(), operation, id, object, records.size());

		JsonNode state = wait(call, jobs + "/" + id, deadline);
		ObjectNode result = summary(state);
		if (state.path("numberRecordsFailed").asInt(0) > 0)
		{
			ConnectorResult failed = send(call, "GET", jobs + "/" + id + "/failedResults/", null, null);
			if (failed.success()) result.set("failedResults", Csv.read(failed.body(), 1000));
		}
		return ConnectorResult.ok(200, Map.of(), result.toString(), "application/json");
	}

	/**
	 * Query job: SOQL as for <code>query</code>, records of all result pages when the job completes in time.
	 */
	private ConnectorResult bulkQuery(ConnectorCall call, JsonNode request, long deadline)
	{
		ObjectNode job = MAPPER.createObjectNode();
		job.put("operation", "query");
		job.put("query", soql(call, request));
		String jobs = data(call) + "/jobs/query";
		String id = parse(require(send(call, "POST", jobs, job.toString(), "application/json")).body()).path("id").asText();
		JsonNode state = wait(call, jobs + "/" + id, deadline);
		if (!"JobComplete".equals(state.path("state").asText()))
		{
			return ConnectorResult.ok(200, Map.of(), summary(state).toString(), "application/json");
		}
		int max = number(call.messageSetting(MAX_RECORDS, null), MAX_RECORDS, 50000, 1, 1000000);
		ArrayNode records = MAPPER.createArrayNode();
		String locator = null;
		do
		{
			String url = jobs + "/" + id + "/results?maxRecords=" + Math.min(max + 1, 50000) + (locator != null ? "&locator=" + encode(locator) : "");
			ConnectorResult page = require(send(call, "GET", url, null, null));
			for (JsonNode record : Csv.read(page.body(), max + 1))
			{
				if (records.size() >= max) throw new ConnectorException("CIF-413", "records", "more than " + max + " records (" + MAX_RECORDS + ")", false);
				records.add(record);
			}
			locator = header(page, "Sforce-Locator");
		}
		while (locator != null && !"null".equals(locator) && !locator.isEmpty());
		return ConnectorResult.ok(200, Map.of(), records.toString(), "application/json");
	}

	/**
	 * State of a job of an earlier call: <code>{"jobId": ..., "type": "ingest" | "query"}</code>.
	 */
	private ConnectorResult bulkJob(ConnectorCall call, JsonNode request)
	{
		String id = request.path("jobId").asText("");
		if (!RECORD_ID.matcher(id).matches()) throw new ConnectorException("CIF-400", "parameters", "jobId missing or not valid", false);
		String kind = "query".equals(request.path("type").asText("ingest")) ? "query" : "ingest";
		ConnectorResult answer = send(call, "GET", data(call) + "/jobs/" + kind + "/" + id, null, null);
		if (!answer.success()) return fault(answer);
		return ConnectorResult.ok(200, answer.headers(), summary(parse(answer.body())).toString(), "application/json");
	}

	private JsonNode wait(ConnectorCall call, String url, long deadline)
	{
		while (true)
		{
			JsonNode state = parse(require(send(call, "GET", url, null, null)).body());
			String value = state.path("state").asText();
			if ("JobComplete".equals(value) || "Failed".equals(value) || "Aborted".equals(value)) return state;
			// the job keeps running at Salesforce: its id goes back, bulkJob reads it later
			if (System.nanoTime() + BULK_WAIT_MS * 1000000L >= deadline - 1000000000L) return state;
			try
			{
				Thread.sleep(BULK_WAIT_MS);
			}
			catch (InterruptedException e)
			{
				Thread.currentThread().interrupt();
				return state;
			}
		}
	}

	private static ObjectNode summary(JsonNode state)
	{
		ObjectNode summary = MAPPER.createObjectNode();
		summary.put("jobId", state.path("id").asText());
		summary.put("state", state.path("state").asText());
		for (String field : new String[] { "object", "operation", "numberRecordsProcessed", "numberRecordsFailed", "errorMessage" })
		{
			if (state.hasNonNull(field)) summary.set(field, state.get(field));
		}
		return summary;
	}

	// ------------------------------------------------------------------ helpers

	/**
	 * SOQL of the message: placeholders inside quotes are escaped string literals, outside quotes plain literals;
	 * <code>{since}</code> is the watermark of a poll as a SOQL date-time.
	 */
	static String soql(ConnectorCall call, JsonNode request)
	{
		String template = call.messageSetting(SOQL, null);
		if (template == null) throw config("message " + call.messageId() + " has no " + SOQL);
		String since = call.messageSetting(PontisConnector.POLL_SINCE, null);
		if (since != null) template = template.replace("{since}", soqlTime(since));
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder out = new StringBuilder();
		while (matcher.find())
		{
			String name = matcher.group(1);
			String value = value(request, name);
			if (quotes(template, matcher.start()) % 2 == 1) value = escapeSoql(value);
			else if (!SOQL_LITERAL.matcher(value).matches())
			{
				throw new ConnectorException("CIF-400", "parameters", "value of {" + name + "} is not a SOQL literal (quote it in the template)", false);
			}
			matcher.appendReplacement(out, Matcher.quoteReplacement(value));
		}
		matcher.appendTail(out);
		return out.toString();
	}

	/**
	 * A watermark as a SOQL date-time, in UTC, without fraction (a SOQL date-time has none).
	 */
	static String soqlTime(String watermark)
	{
		try
		{
			return SOQL_TIME.format(OffsetDateTime.parse(watermark, WATERMARK));
		}
		catch (DateTimeParseException e)
		{
			throw new ConnectorException("CIF-400", "poll", "watermark " + watermark + " is not a date-time", false);
		}
	}

	static String escapeSoql(String value)
	{
		StringBuilder out = new StringBuilder();
		for (char c : value.toCharArray())
		{
			switch (c)
			{
				case '\\':
					out.append("\\\\");
					break;
				case '\'':
					out.append("\\'");
					break;
				case '"':
					out.append("\\\"");
					break;
				case '\n':
					out.append("\\n");
					break;
				case '\r':
					out.append("\\r");
					break;
				case '\t':
					out.append("\\t");
					break;
				default:
					out.append(c);
			}
		}
		return out.toString();
	}

	private static String pathTemplate(String template, JsonNode request)
	{
		if (template.contains("..") || template.startsWith("/") || template.contains("://")) throw config(PATH + " must be a relative path");
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder out = new StringBuilder();
		while (matcher.find())
		{
			matcher.appendReplacement(out, Matcher.quoteReplacement(encode(value(request, matcher.group(1)))));
		}
		matcher.appendTail(out);
		return out.toString();
	}

	private static String recordId(ConnectorCall call, JsonNode request)
	{
		String template = call.messageSetting(ID, "{Id}");
		Matcher matcher = PLACEHOLDER.matcher(template);
		String id = matcher.matches() ? value(request, matcher.group(1)) : template;
		if (!RECORD_ID.matcher(id).matches()) throw new ConnectorException("CIF-400", "parameters", "record Id missing or not valid", false);
		return id;
	}

	private static String externalId(ConnectorCall call, JsonNode request)
	{
		String field = call.messageSetting(EXTERNAL_ID_FIELD, null);
		String template = call.messageSetting(EXTERNAL_ID, "{" + field + "}");
		Matcher matcher = PLACEHOLDER.matcher(template);
		String value = matcher.matches() ? value(request, matcher.group(1)) : template;
		return encode(value);
	}

	private static String value(JsonNode request, String name)
	{
		JsonNode node = request;
		for (String step : name.split("\\."))
		{
			node = node != null ? node.get(step) : null;
		}
		if (node == null || node.isNull() || node.isContainerNode())
		{
			throw new ConnectorException("CIF-400", "parameters", "placeholder {" + name + "} missing in the request", false);
		}
		return node.asText();
	}

	private static int quotes(String text, int end)
	{
		int count = 0;
		for (int i = 0; i < end; i++)
		{
			if (text.charAt(i) == '\'' && (i == 0 || text.charAt(i - 1) != '\\')) count++;
		}
		return count;
	}

	/**
	 * Body of a write: the request without the Id, the fields of <code>sf.exclude</code> and the attributes.
	 */
	private static String body(ConnectorCall call, JsonNode request)
	{
		if (!request.isObject()) throw new ConnectorException("CIF-400", "parameters", "the request of salesforce must be a JSON object", false);
		ObjectNode body = ((ObjectNode) request).deepCopy();
		body.remove("attributes");
		body.remove("Id");
		String exclude = call.messageSetting(EXCLUDE, null);
		if (exclude != null)
		{
			for (String name : exclude.split(","))
			{
				body.remove(name.trim());
			}
		}
		return body.toString();
	}

	private static JsonNode clean(JsonNode record)
	{
		if (record.isObject())
		{
			ObjectNode copy = ((ObjectNode) record).deepCopy();
			copy.remove("attributes");
			Iterator<Map.Entry<String, JsonNode>> fields = copy.fields();
			while (fields.hasNext())
			{
				Map.Entry<String, JsonNode> field = fields.next();
				if (field.getValue().isObject()) field.setValue(clean(field.getValue()));
			}
			return copy;
		}
		return record;
	}

	private ConnectorResult send(ConnectorCall call, String method, String uri, String body, String contentType)
	{
		return http.execute(httpCall(call, method, uri, body, contentType));
	}

	private static ConnectorCall httpCall(ConnectorCall call, String method, String uri, String body, String contentType)
	{
		Map<String, String> settings = new LinkedHashMap<>(call.messageSettings());
		if (method != null) settings.put("method", method);
		settings.put("paging.type", "none");
		Map<String, String> headers = new LinkedHashMap<>(call.headers());
		headers.putIfAbsent("Accept", "text/csv".equals(contentType) ? "application/json" : "application/json, text/csv");
		return new ConnectorCall(call.interfaceId(), call.correlationId(), call.messageId(), "GET".equals(method) ? "GetEntry" : "CreateEntry", uri,
				call.settings(), call.secretSettings(), settings, headers, body, contentType, call.timeout(), call.trustCertificate(),
				call.clientCertAlias(), List.of());
	}

	private static ConnectorResult require(ConnectorResult answer)
	{
		if (answer.success()) return answer;
		ConnectorException failure = fault(answer).failure();
		throw failure != null ? failure : new ConnectorException("CIF-502", "salesforce", "HTTP " + answer.status(), false);
	}

	/**
	 * CIF code of a Salesforce error answer (<code>[{"errorCode", "message"}]</code>).
	 */
	private static ConnectorResult fault(ConnectorResult answer)
	{
		JsonNode body;
		try
		{
			body = MAPPER.readTree(answer.body() != null && !answer.body().isEmpty() ? answer.body() : "[]");
		}
		catch (JsonProcessingException e)
		{
			return answer;
		}
		return ConnectorResult.fault(answer.status(), answer.headers(), answer.body(), answer.contentType(), failure(answer.status(), body));
	}

	static ConnectorException failure(int status, JsonNode body)
	{
		JsonNode first = body.isArray() && !body.isEmpty() ? body.get(0) : body;
		String errorCode = first.path("errorCode").asText(first.path("error").asText(""));
		String message = first.path("message").asText("HTTP " + status);
		String code;
		boolean retryable = false;
		switch (errorCode)
		{
			case "NOT_FOUND":
			case "ENTITY_IS_DELETED":
				code = "CIF-404";
				break;
			case "DUPLICATE_VALUE":
			case "DUPLICATES_DETECTED":
			case "UNABLE_TO_LOCK_ROW":
				code = "CIF-409";
				retryable = "UNABLE_TO_LOCK_ROW".equals(errorCode);
				break;
			case "INSUFFICIENT_ACCESS":
			case "INSUFFICIENT_ACCESS_OR_READONLY":
			case "INSUFFICIENT_ACCESS_ON_CROSS_REFERENCE_ENTITY":
				code = "CIF-403";
				break;
			case "REQUEST_LIMIT_EXCEEDED":
			case "SERVER_UNAVAILABLE":
				code = "CIF-503";
				retryable = true;
				break;
			default:
				code = status == 404 ? "CIF-404" : status >= 400 && status < 500 ? "CIF-400" : "CIF-502";
		}
		return new ConnectorException(code, "salesforce", (errorCode.isEmpty() ? "" : errorCode + ": ") + message, retryable);
	}

	private static ConnectorResult fault(int status, String message)
	{
		return ConnectorResult.fault(status, Map.of(), "{}", "application/json", new ConnectorException("CIF-" + status, "salesforce", message, false));
	}

	private static String relative(String url)
	{
		if (url == null) return null;
		return url.startsWith("/") ? url.substring(1) : url;
	}

	private static String data(ConnectorCall call)
	{
		return "services/data/" + apiVersion(call);
	}

	static String apiVersion(ConnectorCall call)
	{
		String version = call.setting(API_VERSION, "62.0").trim();
		if (!version.matches("v?[0-9]{2,3}\\.0")) throw config(API_VERSION + " must look like 62.0");
		return version.startsWith("v") ? version : "v" + version;
	}

	private static String name(String value, String setting)
	{
		if (value == null || !NAME_PATTERN.matcher(value.trim()).matches()) throw config(setting + " missing or not a Salesforce API name");
		return value.trim();
	}

	private static String names(String list, String setting)
	{
		Set<String> names = new LinkedHashSet<>();
		for (String name : list.split(","))
		{
			if (!name.trim().isEmpty()) names.add(name(name, setting));
		}
		return String.join(",", names);
	}

	private static String method(String messageType)
	{
		if ("UpdateEntry".equals(messageType)) return "PATCH";
		if ("GetEntry".equals(messageType) || "GetEntryList".equals(messageType)) return "GET";
		if ("DeleteEntry".equals(messageType)) return "DELETE";
		return "POST";
	}

	private static String header(ConnectorResult answer, String name)
	{
		for (Map.Entry<String, String> header : answer.headers().entrySet())
		{
			if (header.getKey().equalsIgnoreCase(name)) return header.getValue();
		}
		return null;
	}

	private static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	private static JsonNode parse(String body)
	{
		try
		{
			return MAPPER.readTree(body != null ? body : "{}");
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-502", "salesforce", "the answer of Salesforce is not JSON", false);
		}
	}

	private static JsonNode request(String body)
	{
		if (body == null || body.trim().isEmpty()) return MAPPER.createObjectNode();
		try
		{
			return MAPPER.readTree(body);
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-400", "parameters", "the request of salesforce must be JSON", false);
		}
	}

	static int number(String value, String name, int defaultValue, int min, int max)
	{
		if (value == null || value.trim().isEmpty()) return defaultValue;
		try
		{
			int number = Integer.parseInt(value.trim());
			if (number < min || number > max) throw config(name + " must be between " + min + " and " + max);
			return number;
		}
		catch (NumberFormatException e)
		{
			throw config(name + " is not a number");
		}
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	private static ConnectorDescriptor descriptor(ConnectorDescriptor http, String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		for (PropertyDescriptor property : http.properties())
		{
			if (property.level() == PropertyDescriptor.Level.INSTANCE && property.direction() != PropertyDescriptor.Direction.INBOUND)
			{
				properties.add(property);
				order = Math.max(order, property.order());
			}
		}
		properties.add(new PropertyDescriptor(API_VERSION, "API version", PropertyDescriptor.Type.STRING, PropertyDescriptor.Level.INSTANCE,
				PropertyDescriptor.Scope.CALL, null, false, "62.0", null, null, false, order += 10, "REST API version of the org, e.g. 62.0"));
		properties.add(message(OPERATION, "Operation", PropertyDescriptor.Type.CHOICE, "sobject", null, order += 10,
				"sobject, query (SOQL), composite, apex (Apex REST), bulkIngest, bulkQuery, bulkJob (Bulk API 2.0), stream (inbound: Change Data "
						+ "Capture or Platform Events)", List.of("sobject", "query", "composite", "apex", "bulkIngest", "bulkQuery", "bulkJob", STREAM)));
		properties.add(message(OBJECT, "Object", PropertyDescriptor.Type.STRING, null, null, order += 10, "sObject, e.g. Case or Account", null));
		properties.add(message(ID, "Record Id", PropertyDescriptor.Type.STRING, "{Id}", null, order += 10,
				"Attribute with the record Id, e.g. {caseId}", null));
		properties.add(message(EXTERNAL_ID_FIELD, "External ID field", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"External ID field: CreateEntry and UpdateEntry upsert by it, GetEntry and DeleteEntry use it (bulk upsert too)", null));
		properties.add(message(EXTERNAL_ID, "External ID", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Attribute with the external ID value, e.g. {incidentNumber}; default the attribute named as the field", null));
		properties.add(message(FIELDS, "Fields", PropertyDescriptor.Type.STRING, null, null, order += 10, "GetEntry: fields read, e.g. Subject,Status", null));
		properties.add(message(SOQL, "SOQL", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"query / bulkQuery / poll: SOQL with {attribute} ('{name}' for a string) and {since}, e.g. "
						+ "SELECT Id, Subject, SystemModstamp FROM Case WHERE SystemModstamp > {since} ORDER BY SystemModstamp", null));
		properties.add(message(EXCLUDE, "Excluded fields", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Attributes of the request left out of the body of a write", null));
		properties.add(message(PATH, "Apex REST path", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"apex: path under services/apexrest, with {attribute} (encoded), e.g. Tickets/{id}", null));
		properties.add(message(MAX_RECORDS, "Maximum records", PropertyDescriptor.Type.INTEGER, null, null, order += 10,
				"query: 2000, bulkQuery: 50000; beyond: CIF-413", null));
		properties.add(message(BULK_OPERATION, "Bulk operation", PropertyDescriptor.Type.CHOICE, "insert", PropertyDescriptor.Direction.OUTBOUND,
				order += 10, "bulkIngest: insert, update, upsert, delete, hardDelete", List.of("insert", "update", "upsert", "delete", "hardDelete")));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: interval of the SOQL poll (at least 10 s)", null));
		properties.add(message(POLL_PATH, "Polled object", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: name of the polled sObject (informative), sf.soql reads the changes; with stream the channel, e.g. "
						+ "/data/CaseChangeEvent, /data/ChangeEvents or /event/Order_Placed__e", null));
		properties.add(message(POLL_TIME_FIELD, "Time field", PropertyDescriptor.Type.STRING, "lastUpdate", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: field with the time of change, e.g. SystemModstamp", null));
		properties.add(message(Streaming.REPLAY, "Replay", PropertyDescriptor.Type.CHOICE, "new", PropertyDescriptor.Direction.INBOUND, order += 10,
				"stream, first subscription: new (events from now on) or retained (every event kept by Salesforce, 72 hours)",
				List.of("new", "retained")));
		properties.add(message(Streaming.MAX_EVENTS, "Events per poll", PropertyDescriptor.Type.INTEGER, "500", PropertyDescriptor.Direction.INBOUND,
				order += 10, "stream: events delivered by one poll (1 to 2000)", null));
		return new ConnectorDescriptor(NAME, "Salesforce", version, ConnectorDescriptor.Directions.BOTH, "pontis-salesforce",
				"Salesforce REST, SOQL, Composite, Apex REST and Bulk API 2.0; SOQL polling of changes; Change Data Capture and Platform Events "
						+ "(Streaming API)", properties);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description, List<String> choices)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, false, order, description);
	}
}

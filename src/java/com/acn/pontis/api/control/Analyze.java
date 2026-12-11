package com.acn.pontis.api.control;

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

import com.acn.pontis.runtime.Masking;
import com.acn.pontis.runtime.PlatformException;
import com.acn.pontis.runtime.transform.TransformAnalyzer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Analysis of a transform source (2.4, D-58).
 */
final class Analyze
{
	private static final Logger log = LoggerFactory.getLogger(Management.class);

	private final TransformAnalyzer analyzer;

	/**
	 * Create the resource.
	 *
	 * @param analyzer analyzer of the transform sources
	 */
	Analyze(TransformAnalyzer analyzer)
	{
		this.analyzer = analyzer;
	}

	/**
	 * Analysis of a transform source (2.4, D-58): request <code>{source, language, type, attributes[{name, part, type,
	 * mandatory}]}</code>, answer <code>{status, attributes[], messages[{level, message, line}]}</code>. The source is
	 * never logged.
	 */
	Management.Reply handle(JsonNode request)
	{
		List<TransformAnalyzer.Declared> declared = new ArrayList<>();
		for (JsonNode attribute : request.path("attributes"))
		{
			String name = attribute.isTextual() ? attribute.asText() : attribute.path("name").asText(null);
			if (name == null || name.isEmpty()) throw new PlatformException(PlatformException.Code.CIF_400, "attributes", "attribute without name");
			declared.add(new TransformAnalyzer.Declared(name, attribute.path("part").asText(null), attribute.path("type").asText(null),
					attribute.path("mandatory").asBoolean(false)));
		}

		TransformAnalyzer.Analysis analysis = analyzer.analyze(request.path("source").asText(null), request.path("language").asText(null),
				request.path("type").asText(null), declared);

		ObjectNode body = Replies.MAPPER.createObjectNode();
		body.put("status", analysis.status());
		ArrayNode attributes = body.putArray("attributes");
		analysis.attributes().forEach(attributes::add);
		ArrayNode messages = body.putArray("messages");
		for (TransformAnalyzer.Note note : analysis.messages())
		{
			ObjectNode item = messages.addObject();
			item.put("level", note.level());
			item.put("message", Masking.mask(note.message()));
			if (note.line() != null) item.put("line", note.line());
		}
		log.info("Analysis of a {} {} source: {}, {} attributes, {} messages", request.path("type").asText("?"),
				request.path("language").asText("?"), analysis.status(), analysis.attributes().size(), analysis.messages().size());
		return Replies.json(200, body);
	}
}

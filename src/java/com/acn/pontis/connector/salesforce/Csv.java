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

import com.acn.pontis.api.connector.ConnectorException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * CSV of the Bulk API 2.0 (RFC 4180, comma, LF line ending): JSON records to CSV for an ingest job, CSV results to
 * JSON records.
 */
final class Csv
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private Csv()
	{
	}

	/**
	 * CSV of JSON records: the columns are the fields of all records in their first order; a <code>null</code> value
	 * is <code>#N/A</code> (the field is emptied), a missing field an empty cell (left unchanged).
	 *
	 * @param records JSON objects with plain values
	 * @return CSV text
	 */
	static String write(JsonNode records)
	{
		Set<String> columns = new LinkedHashSet<>();
		for (JsonNode record : records)
		{
			if (!record.isObject()) throw new ConnectorException("CIF-400", "parameters", "a bulk record is not a JSON object", false);
			record.fieldNames().forEachRemaining(columns::add);
		}
		columns.remove("attributes");
		StringBuilder csv = new StringBuilder();
		line(csv, new ArrayList<>(columns));
		for (JsonNode record : records)
		{
			List<String> cells = new ArrayList<>();
			for (String column : columns)
			{
				JsonNode value = record.get(column);
				if (value != null && value.isContainerNode())
				{
					throw new ConnectorException("CIF-400", "parameters", "field " + column + " of a bulk record is not a plain value", false);
				}
				cells.add(value == null ? "" : value.isNull() ? "#N/A" : value.asText());
			}
			line(csv, cells);
		}
		return csv.toString();
	}

	/**
	 * JSON records of a CSV text with a header line; an empty cell is <code>null</code>.
	 *
	 * @param text CSV
	 * @param max  most records read
	 * @return records
	 */
	static ArrayNode read(String text, int max)
	{
		ArrayNode records = MAPPER.createArrayNode();
		List<List<String>> rows = parse(text != null ? text : "");
		if (rows.isEmpty()) return records;
		List<String> header = rows.get(0);
		for (int i = 1; i < rows.size() && records.size() < max; i++)
		{
			List<String> row = rows.get(i);
			if (row.size() == 1 && row.get(0).isEmpty()) continue;
			ObjectNode record = records.addObject();
			for (int c = 0; c < header.size(); c++)
			{
				String value = c < row.size() ? row.get(c) : "";
				if (value.isEmpty()) record.putNull(header.get(c));
				else record.put(header.get(c), value);
			}
		}
		return records;
	}

	private static void line(StringBuilder csv, List<String> cells)
	{
		Iterator<String> iterator = cells.iterator();
		while (iterator.hasNext())
		{
			String cell = iterator.next();
			boolean quote = cell.indexOf(',') >= 0 || cell.indexOf('"') >= 0 || cell.indexOf('\n') >= 0 || cell.indexOf('\r') >= 0;
			csv.append(quote ? "\"" + cell.replace("\"", "\"\"") + "\"" : cell);
			if (iterator.hasNext()) csv.append(',');
		}
		csv.append('\n');
	}

	private static List<List<String>> parse(String text)
	{
		List<List<String>> rows = new ArrayList<>();
		List<String> row = new ArrayList<>();
		StringBuilder cell = new StringBuilder();
		boolean quoted = false;
		for (int i = 0; i < text.length(); i++)
		{
			char c = text.charAt(i);
			if (quoted)
			{
				if (c == '"' && i + 1 < text.length() && text.charAt(i + 1) == '"')
				{
					cell.append('"');
					i++;
				}
				else if (c == '"') quoted = false;
				else cell.append(c);
			}
			else if (c == '"') quoted = true;
			else if (c == ',')
			{
				row.add(cell.toString());
				cell.setLength(0);
			}
			else if (c == '\n' || c == '\r')
			{
				if (c == '\r' && i + 1 < text.length() && text.charAt(i + 1) == '\n') i++;
				row.add(cell.toString());
				cell.setLength(0);
				rows.add(row);
				row = new ArrayList<>();
			}
			else cell.append(c);
		}
		if (cell.length() > 0 || !row.isEmpty())
		{
			row.add(cell.toString());
			rows.add(row);
		}
		return rows;
	}
}

package com.acn.pontis.runtime.connector.http;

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
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Paging of a GetEntryList message (D-76, D-99): offset, cursor or next link, JSON pages only. The pages are read one
 * after the other and merged into one answer, the first page with the whole items array, on which the IN
 * transformations run once. More than <code>paging.maxPages</code> pages is FAILED CIF-413 (not retried).
 */
final class HttpPaging
{
	private static final Logger log = LoggerFactory.getLogger(HttpPaging.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern LINK_NEXT = Pattern.compile("<([^>]+)>\\s*;[^,]*rel=\"?next\"?", Pattern.CASE_INSENSITIVE);

	static final String TYPE = "paging.type";
	static final String ITEMS_PATH = "paging.itemsPath";
	static final String PAGE_SIZE = "paging.pageSize";
	static final String LIMIT_PARAM = "paging.limitParam";
	static final String OFFSET_PARAM = "paging.offsetParam";
	static final String CURSOR_PARAM = "paging.cursorParam";
	static final String CURSOR_PATH = "paging.cursorPath";
	static final String NEXT_PATH = "paging.nextPath";
	static final String MAX_PAGES = "paging.maxPages";
	static final String TOTAL_HEADER = "paging.totalHeader";

	private final ConnectorCall call;
	private final String base;
	private final String type;
	private final String itemsPath;
	private final int pageSize;
	private final int maxPages;

	/**
	 * Prepare the paging of a call.
	 *
	 * @param call call
	 * @param base base URL of the external system (the next links must stay on its host)
	 */
	HttpPaging(ConnectorCall call, String base)
	{
		this.call = call;
		this.base = base;
		this.type = call.messageSetting(TYPE, "none");
		this.itemsPath = call.messageSetting(ITEMS_PATH, "");
		this.pageSize = number(PAGE_SIZE, 100);
		this.maxPages = number(MAX_PAGES, 50);
		if (!"offset".equals(type) && !"cursor".equals(type) && !"nextLink".equals(type))
		{
			throw HttpClientPool.config("paging.type must be none, offset, cursor or nextLink");
		}
		if ("cursor".equals(type) && call.messageSetting(CURSOR_PATH, null) == null) throw HttpClientPool.config("paging.cursorPath is missing");
	}

	/**
	 * Read every page.
	 *
	 * @param url      URL of the first page (without paging parameters)
	 * @param exchange one authenticated request
	 * @return merged answer, or the first unsuccessful answer
	 */
	ConnectorResult run(String url, Function<String, ConnectorResult> exchange)
	{
		ObjectNode first = null;
		JsonNode firstRoot = null;
		ArrayNode items = MAPPER.createArrayNode();
		Map<String, String> headers = null;
		int status = 200;
		long offset = 0;
		String next = "offset".equals(type) || "cursor".equals(type)
				? HttpConnector.withQuery(url, call.messageSetting(LIMIT_PARAM, "limit"), String.valueOf(pageSize)) : url;
		if ("offset".equals(type)) next = HttpConnector.withQuery(next, call.messageSetting(OFFSET_PARAM, "offset"), "0");
		String limited = next;

		int pages = 0;
		while (next != null)
		{
			if (++pages > maxPages)
			{
				throw new ConnectorException("CIF-413", "paging", "more than " + maxPages + " pages (" + items.size() + " items read)", false);
			}
			ConnectorResult page = exchange.apply(next);
			if (!page.success()) return page;
			if (headers == null)
			{
				headers = page.headers();
				status = page.status();
			}

			JsonNode root = parse(page.body(), pages);
			JsonNode list = at(root, itemsPath);
			if (list == null || !list.isArray())
			{
				throw new ConnectorException("CIF-502", "paging", "page " + pages + " has no items array at '" + itemsPath + "'", false);
			}
			if (firstRoot == null) firstRoot = root;
			items.addAll((ArrayNode) list);

			if ("offset".equals(type))
			{
				offset += list.size();
				long total = total(page.headers());
				next = list.size() < pageSize || list.isEmpty() || (total >= 0 && offset >= total) ? null
						: HttpConnector.withQuery(url, call.messageSetting(LIMIT_PARAM, "limit"), String.valueOf(pageSize));
				if (next != null) next = HttpConnector.withQuery(next, call.messageSetting(OFFSET_PARAM, "offset"), String.valueOf(offset));
			}
			else if ("cursor".equals(type))
			{
				JsonNode cursor = at(root, call.messageSetting(CURSOR_PATH, ""));
				String value = cursor != null && !cursor.isNull() ? cursor.asText("") : "";
				next = value.isEmpty() || list.isEmpty() ? null : HttpConnector.withQuery(limited, call.messageSetting(CURSOR_PARAM, "cursor"), value);
			}
			else
			{
				next = nextLink(root, page.headers());
			}
		}

		log.info("{} {}: {} items in {} pages", call.interfaceId(), call.correlationId(), items.size(), pages);
		return ConnectorResult.ok(status, headers, merge(firstRoot, items), "application/json");
	}

	/**
	 * Total number of items given by the header <code>paging.totalHeader</code>, -1 when not set or not a number.
	 */
	private long total(Map<String, String> headers)
	{
		String name = call.messageSetting(TOTAL_HEADER, null);
		if (name == null || headers == null) return -1;
		for (Map.Entry<String, String> header : headers.entrySet())
		{
			if (!name.equalsIgnoreCase(header.getKey())) continue;
			try
			{
				return Long.parseLong(header.getValue().trim());
			}
			catch (NumberFormatException e)
			{
				return -1;
			}
		}
		return -1;
	}

	private String nextLink(JsonNode root, Map<String, String> headers)
	{
		String link = null;
		String path = call.messageSetting(NEXT_PATH, null);
		if (path != null)
		{
			JsonNode node = at(root, path);
			if (node != null && !node.isNull() && !node.asText("").isEmpty()) link = node.asText();
		}
		else
		{
			for (Map.Entry<String, String> header : headers.entrySet())
			{
				if (!"Link".equalsIgnoreCase(header.getKey())) continue;
				Matcher matcher = LINK_NEXT.matcher(header.getValue());
				if (matcher.find()) link = matcher.group(1);
			}
		}
		if (link == null) return null;

		URI baseUri = URI.create(base);
		URI next = baseUri.resolve(link);
		if (!baseUri.getScheme().equalsIgnoreCase(next.getScheme()) || !baseUri.getHost().equalsIgnoreCase(next.getHost())
				|| baseUri.getPort() != next.getPort())
		{
			throw new ConnectorException("CIF-502", "paging", "next link to another host refused: " + next.getHost(), false);
		}
		return next.toString();
	}

	private String merge(JsonNode first, ArrayNode items)
	{
		try
		{
			if (itemsPath.isEmpty()) return MAPPER.writeValueAsString(items);
			JsonNode copy = first.deepCopy();
			String[] steps = itemsPath.split("\\.");
			JsonNode parent = copy;
			for (int i = 0; i < steps.length - 1; i++)
			{
				parent = parent.get(steps[i]);
			}
			((ObjectNode) parent).set(steps[steps.length - 1], items);
			return MAPPER.writeValueAsString(copy);
		}
		catch (JsonProcessingException e)
		{
			throw new IllegalStateException(e);
		}
	}

	private static JsonNode parse(String body, int page)
	{
		try
		{
			return MAPPER.readTree(body == null ? "" : body);
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-502", "paging", "page " + page + " is not JSON", false);
		}
	}

	/**
	 * Node at a dotted path (<code>data.items</code>); the root for an empty path.
	 */
	static JsonNode at(JsonNode root, String path)
	{
		JsonNode node = root;
		if (path == null || path.isEmpty()) return node;
		for (String step : path.split("\\."))
		{
			if (node == null) return null;
			node = node.get(step);
		}
		return node;
	}

	private int number(String name, int defaultValue)
	{
		String value = call.messageSetting(name, null);
		if (value == null) return defaultValue;
		try
		{
			int number = Integer.parseInt(value.trim());
			if (number < 1) throw HttpClientPool.config(name + " must be at least 1");
			return number;
		}
		catch (NumberFormatException e)
		{
			throw HttpClientPool.config(name + " is not a number");
		}
	}

	static String encode(String value)
	{
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}
}

package com.acn.pontis.runtime.transform;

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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Canonical attributes ↔ JSON (LLD, simple REST targets): attribute names are JSON paths (<code>vm.cpu</code>,
 * <code>disks[0].sizeGb</code>); {@link #unflatten(Map)} builds the JSON tree of a body from the attributes,
 * {@link #flatten(Object)} reads a JSON tree back into attributes by the same paths. Trees are plain Java values
 * (<code>Map</code>, <code>List</code>, scalars), as read by Jackson and JSONata.
 */
public final class JsonPaths
{
	private static final Pattern STEP = Pattern.compile("([^.\\[\\]]+)|\\[(\\d+)\\]");

	private JsonPaths()
	{
		// static helpers only
	}

	/**
	 * Generic name of an attribute: indexes replaced by <code>[*]</code> (<code>disks[0].sizeGb</code> →
	 * <code>disks[*].sizeGb</code>), as declared for the message.
	 *
	 * @param name attribute name
	 * @return generic name
	 */
	public static String generic(String name)
	{
		return name.replaceAll("\\[\\d+\\]", "[*]");
	}

	/**
	 * Build a JSON tree from flat attributes.
	 *
	 * @param attributes attributes, names are paths
	 * @return tree (<code>Map</code>)
	 * @throws PlatformException CIF-400 when two names conflict (<code>a</code> and <code>a.b</code>)
	 */
	public static Map<String, Object> unflatten(Map<String, Object> attributes)
	{
		Map<String, Object> root = new LinkedHashMap<>();

		for (Map.Entry<String, Object> attribute : attributes.entrySet())
		{
			List<Object> steps = steps(attribute.getKey());
			Object node = root;

			for (int i = 0; i < steps.size(); i++)
			{
				boolean last = i == steps.size() - 1;
				Object step = steps.get(i);
				Object next = last ? attribute.getValue() : (steps.get(i + 1) instanceof Integer ? new ArrayList<>() : new LinkedHashMap<>());
				node = put(node, step, next, last, attribute.getKey());
			}
		}

		return root;
	}

	/**
	 * Read a JSON tree into flat attributes.
	 *
	 * @param tree tree (<code>Map</code>, <code>List</code> or scalar)
	 * @return attributes, in the order of the tree; <code>null</code> values kept
	 */
	public static Map<String, Object> flatten(Object tree)
	{
		Map<String, Object> attributes = new LinkedHashMap<>();
		flatten("", tree, attributes);

		return attributes;
	}

	@SuppressWarnings("unchecked")
	private static void flatten(String path, Object node, Map<String, Object> attributes)
	{
		if (node instanceof Map)
		{
			for (Map.Entry<String, Object> entry : ((Map<String, Object>) node).entrySet())
			{
				flatten(path.isEmpty() ? entry.getKey() : path + "." + entry.getKey(), entry.getValue(), attributes);
			}
		}
		else if (node instanceof List)
		{
			List<Object> list = (List<Object>) node;
			for (int i = 0; i < list.size(); i++)
			{
				flatten(path + "[" + i + "]", list.get(i), attributes);
			}
		}
		else if (!path.isEmpty())
		{
			attributes.put(path, node);
		}
	}

	@SuppressWarnings("unchecked")
	private static Object put(Object node, Object step, Object value, boolean last, String name)
	{
		if (step instanceof String)
		{
			if (!(node instanceof Map)) throw conflict(name);

            Map<String, Object> map = (Map<String, Object>) node;
			Object existing = map.get(step);

			if (existing == null || last)
			{
				if (existing != null && last) throw conflict(name);
				map.put((String) step, value);
				return value;
			}

			if (value instanceof Map != existing instanceof Map) throw conflict(name);

			return existing;
		}

		if (!(node instanceof List)) throw conflict(name);

		List<Object> list = (List<Object>) node;
		int index = (Integer) step;

		while (list.size() <= index)
		{
			list.add(null);
		}

		Object existing = list.get(index);

		if (existing == null || last)
		{
			if (existing != null && last) throw conflict(name);
			list.set(index, value);

			return value;
		}

		return existing;
	}

	private static List<Object> steps(String name)
	{
		List<Object> steps = new ArrayList<>();
		Matcher matcher = STEP.matcher(name);

		int end = 0;

		while (matcher.find())
		{
			if (matcher.start() != end && !(matcher.start() == end + 1 && name.charAt(end) == '.')) throw invalid(name);
			steps.add(matcher.group(1) != null ? matcher.group(1) : Integer.valueOf(matcher.group(2)));
			end = matcher.end();
		}

		if (end != name.length() || steps.isEmpty() || !(steps.get(0) instanceof String)) throw invalid(name);

        return steps;
	}

	private static PlatformException conflict(String name)
	{
		return new PlatformException(PlatformException.Code.CIF_400, "attributes", "attribute " + name + " conflicts with another attribute path");
	}

	private static PlatformException invalid(String name)
	{
		return new PlatformException(PlatformException.Code.CIF_400, "attributes", "attribute name " + name + " is not a JSON path");
	}
}

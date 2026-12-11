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

import com.dashjoin.jsonata.Jsonata;
import net.sf.saxon.s9api.XmlProcessingError;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Analysis of a transform source (D-28, D-29, D-58, <code>POST /pontis/cif/v1/analyze</code>): compiles it with the
 * runtime engine and checks the attributes against the declared attributes of the message.
 * <ul>
 * 	<li>OUT: attributes read through <code>cif:attr</code> / <code>cif:group</code> (<code>$attr</code> / <code>$group</code>);
 * 	error for an unknown name (with the closest declared one), an attribute of another part, a group without declared
 * 	<code>prefix[*]</code> attributes; warning for a declared or mandatory attribute not used, a dynamic name, a direct
 * 	XPath on <code>cif:attribute</code>.</li>
 * 	<li>IN / FAULT: attributes produced (<code>cif:attribute name="…"</code>, JSONata object keys), listed as proposals;
 * 	warning for a dynamic name.</li>
 * </ul>
 * The detection is static (the source is not run): names must be literals to be checked.
 */
public final class TransformAnalyzer
{
	/**
	 * Declared attribute of the message, as sent by CIF.
	 *
	 * @param name      name, e.g. <code>disks[*].sizeGb</code> or <code>disks[0].sizeGb</code>
	 * @param part      part, <code>null</code> for the part of the transformation
	 * @param type      type
	 * @param mandatory mandatory
	 */
	public record Declared(String name, String part, String type, boolean mandatory)
	{
        //nothing to be done here
	}

	/**
	 * Message of the analysis.
	 *
	 * @param level   <code>error</code>, <code>warning</code> or <code>info</code>
	 * @param message text
	 * @param line    line in the source, <code>null</code> when unknown
	 */
	public record Note(String level, String message, Integer line)
	{
        //nothing to be done here
	}

	/**
	 * Result of the analysis.
	 *
	 * @param status     <code>ok</code>, <code>warning</code> or <code>error</code>
	 * @param attributes attributes read (OUT) or produced (IN, FAULT)
	 * @param messages   errors, warnings and information
	 */
	public record Analysis(String status, List<String> attributes, List<Note> messages)
	{
        //nothing to be done here
	}

	private final TransformEngine engine;

	/**
	 * Create the analyzer.
	 *
	 * @param engine runtime engine
	 */
	public TransformAnalyzer(TransformEngine engine)
	{
		this.engine = engine;
	}

	/**
	 * Analyse a source.
	 *
	 * @param source   source
	 * @param language <code>xslt2</code>, <code>xslt3</code> or <code>jsonata</code>
	 * @param type     <code>OUT</code>, <code>IN</code> or <code>FAULT</code>
	 * @param declared declared attributes of the message
	 * @return analysis
	 */
	public Analysis analyze(String source, String language, String type, List<Declared> declared)
	{
		List<Note> notes = new ArrayList<>();

		if (source == null || source.isBlank()) return result(List.of(), List.of(new Note("error", "empty source", null)));

        if (!"OUT".equals(type) && !"IN".equals(type) && !"FAULT".equals(type))
		{
			return result(List.of(), List.of(new Note("error", "type must be OUT, IN or FAULT", null)));
		}

		boolean xslt = TransformEngine.isXslt(language);

        if (xslt)
		{
			List<XmlProcessingError> errors = new ArrayList<>();
			engine.compile(source, errors);

            for (XmlProcessingError error : errors)
			{
				Integer line = error.getLocation() != null && error.getLocation().getLineNumber() > 0 ? error.getLocation().getLineNumber() : null;
				notes.add(new Note(error.isWarning() ? "warning" : "error", error.getMessage(), line));
			}
		}
		else if ("jsonata".equalsIgnoreCase(language))
		{
			try
			{
				Jsonata.jsonata(source);
			}
			catch (RuntimeException e)
			{
				notes.add(new Note("error", "does not compile: " + e.getMessage(), null));
			}
		}
		else
		{
			return result(List.of(), List.of(new Note("error", "language must be xslt2, xslt3 or jsonata", null)));
		}

		String prefix = xslt ? prefix(source) : null;
		List<String> attributes = "OUT".equals(type) ? reads(source, xslt, prefix, declared, notes) : produces(source, xslt, prefix, declared, notes);

        return result(attributes, notes);
	}

	private static List<String> reads(String source, boolean xslt, String prefix, List<Declared> declared, List<Note> notes)
	{
		String attr = xslt ? Pattern.quote(prefix + ":attr") : "\\$attr";
		String group = xslt ? Pattern.quote(prefix + ":group") : "\\$group";

        Set<String> names = literals(source, attr);
		Set<String> groups = literals(source, group);

        if (dynamic(source, attr) || dynamic(source, group)) notes.add(new Note("warning", "dynamic attribute name: it cannot be checked", null));

        if (xslt && Pattern.compile(Pattern.quote(prefix + ":attribute") + "(?![\\w-])").matcher(source).find())
		{
			notes.add(new Note("warning", "direct XPath on " + prefix + ":attribute: read the attributes with " + prefix + ":attr", null));
		}

		Map<String, Declared> own = new LinkedHashMap<>();
		Map<String, Declared> other = new LinkedHashMap<>();

		for (Declared attribute : declared)
		{
			String generic = JsonPaths.generic(attribute.name());
			if (attribute.part() == null || "request".equals(attribute.part()) || "inbound_response".equals(attribute.part())) own.put(generic, attribute);
			else other.put(generic, attribute);
		}

		for (String name : names)
		{
			String generic = JsonPaths.generic(name);

            if (own.containsKey(generic)) continue;

            if (other.containsKey(generic))
			{
				notes.add(new Note("error", "attribute " + name + " belongs to the " + other.get(generic).part() + " of the message", null));
			}
			else
			{
				String closest = closest(generic, own.keySet());
				notes.add(new Note("error", "unknown attribute " + name + (closest != null ? " (did you mean " + closest + "?)" : ""), null));
			}
		}
		for (String prefixName : groups)
		{
			boolean found = false;
			for (String generic : own.keySet())
			{
				if (generic.startsWith(prefixName + "[*]")) found = true;
			}

			if (!found) notes.add(new Note("error", "group " + prefixName + " has no declared attribute " + prefixName + "[*]...", null));
		}

		for (Map.Entry<String, Declared> entry : own.entrySet())
		{
			String generic = entry.getKey();

			if (used(generic, names, groups)) continue;

			notes.add(new Note("warning", (entry.getValue().mandatory() ? "mandatory" : "declared") + " attribute " + entry.getValue().name() + " not used", null));
		}

		Set<String> all = new TreeSet<>(names);

		for (String prefixName : groups)
		{
			all.add(prefixName + "[*]");
		}

		return new ArrayList<>(all);
	}

	private static List<String> produces(String source, boolean xslt, String prefix, List<Declared> declared, List<Note> notes)
	{
		Set<String> names = new LinkedHashSet<>();

		if (xslt)
		{
			Matcher matcher = Pattern.compile("<" + Pattern.quote(prefix) + ":attribute\\s[^>]*?name\\s*=\\s*(['\"])(.*?)\\1").matcher(source);

            while (matcher.find())
			{
				String name = matcher.group(2);

                if (name.contains("{")) notes.add(new Note("warning", "dynamic attribute name " + name + ": it cannot be checked", line(source, matcher.start())));
				    else names.add(name);
			}
		}
		else
		{
			Matcher matcher = Pattern.compile("([\"'])([A-Za-z_][\\w.\\[\\]*-]*)\\1\\s*:").matcher(source);

            while (matcher.find())
			{
				names.add(matcher.group(2));
			}

			notes.add(new Note("info", "attributes detected from the object keys; nested objects give dotted names", null));
		}

		if (names.isEmpty()) notes.add(new Note("warning", "no attribute produced", null));

		Set<String> known = new LinkedHashSet<>();

		for (Declared attribute : declared)
		{
			known.add(JsonPaths.generic(attribute.name()));
		}

		for (String name : names)
		{
			if (!known.contains(JsonPaths.generic(name)) && !name.startsWith("error."))
			{
				notes.add(new Note("info", "attribute " + name + " not declared: proposed", null));
			}
		}

		return new ArrayList<>(names);
	}

	private static boolean used(String generic, Set<String> names, Set<String> groups)
	{
		for (String name : names)
		{
			if (JsonPaths.generic(name).equals(generic)) return true;
		}

		for (String group : groups)
		{
			if (generic.startsWith(group + "[*]")) return true;
		}

		return false;
	}

	private static Set<String> literals(String source, String function)
	{
		Set<String> names = new LinkedHashSet<>();
		Matcher matcher = Pattern.compile(function + "\\(\\s*(['\"])(.*?)\\1\\s*\\)").matcher(source);

        while (matcher.find())
		{
			names.add(matcher.group(2));
		}

		return names;
	}

	private static boolean dynamic(String source, String function)
	{
		return Pattern.compile(function + "\\(\\s*[^'\"\\s)]").matcher(source).find();
	}

	/**
	 * Prefix bound to the Pontis namespace in the stylesheet, <code>cif</code> by default.
	 */
	private static String prefix(String source)
	{
		Matcher matcher = Pattern.compile("xmlns:([\\w-]+)\\s*=\\s*(['\"])" + Pattern.quote(TransformEngine.NS) + "\\2").matcher(source);

        return matcher.find() ? matcher.group(1) : "cif";
	}

	private static Integer line(String source, int offset)
	{
		int line = 1;

		for (int i = 0; i < offset; i++)
		{
			if (source.charAt(i) == '\n') line++;
		}

		return line;
	}

	private static String closest(String name, Set<String> candidates)
	{
		String best = null;
		int distance = Integer.MAX_VALUE;

        for (String candidate : candidates)
		{
			int d = levenshtein(name.toLowerCase(), candidate.toLowerCase());
			if (d < distance)
			{
				distance = d;
				best = candidate;
			}
		}

		return best != null && distance <= Math.max(2, name.length() / 3) ? best : null;
	}

	private static int levenshtein(String a, String b)
	{
		int[] previous = new int[b.length() + 1];
		int[] current = new int[b.length() + 1];

        for (int j = 0; j <= b.length(); j++)
		{
			previous[j] = j;
		}

		for (int i = 1; i <= a.length(); i++)
		{
			current[0] = i;

			for (int j = 1; j <= b.length(); j++)
			{
				int cost = a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1;
				current[j] = Math.min(Math.min(current[j - 1] + 1, previous[j] + 1), previous[j - 1] + cost);
			}

			int[] swap = previous;
			previous = current;
			current = swap;
		}

		return previous[b.length()];
	}

	private static Analysis result(List<String> attributes, List<Note> notes)
	{
		String status = "ok";

        for (Note note : notes)
		{
			if ("error".equals(note.level())) status = "error";
			    else if ("warning".equals(note.level()) && !"error".equals(status)) status = "warning";
		}

		return new Analysis(status, attributes, notes);
	}
}

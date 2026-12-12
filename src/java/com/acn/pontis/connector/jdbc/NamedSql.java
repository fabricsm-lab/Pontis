package com.acn.pontis.connector.jdbc;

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

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * SQL of a message with named parameters <code>:name</code> (letters, digits, <code>_</code> and <code>.</code> for
 * a dotted path in the request), turned into a JDBC statement with <code>?</code> markers. Names inside quoted texts,
 * quoted identifiers and comments are not parameters; <code>::</code> (PostgreSQL cast) is not a parameter. The values
 * are always bound, never written into the SQL.
 */
public final class NamedSql
{
	private final String sql;
	private final List<String> names;
	private final boolean call;
	private final boolean query;

	private NamedSql(String sql, List<String> names, boolean call, boolean query)
	{
		this.sql = sql;
		this.names = List.copyOf(names);
		this.call = call;
		this.query = query;
	}

	/**
	 * Parse the SQL of a message.
	 *
	 * @param text SQL with named parameters
	 * @return parsed statement
	 * @throws IllegalArgumentException when the SQL is empty or a quote or comment is not closed
	 */
	public static NamedSql parse(String text)
	{
		if (text == null || text.trim().isEmpty()) throw new IllegalArgumentException("the message has no sql");
		String source = text.trim();
		StringBuilder out = new StringBuilder(source.length());
		List<String> names = new ArrayList<>();
		int i = 0;
		int n = source.length();
		while (i < n)
		{
			char c = source.charAt(i);
			if (c == '\'' || c == '"')
			{
				int end = source.indexOf(c, i + 1);
				while (end > 0 && end + 1 < n && source.charAt(end + 1) == c) end = source.indexOf(c, end + 2);
				if (end < 0) throw new IllegalArgumentException("quote not closed in the sql");
				out.append(source, i, end + 1);
				i = end + 1;
			}
			else if (c == '-' && i + 1 < n && source.charAt(i + 1) == '-')
			{
				int end = source.indexOf('\n', i);
				end = end < 0 ? n : end;
				out.append(source, i, end);
				i = end;
			}
			else if (c == '/' && i + 1 < n && source.charAt(i + 1) == '*')
			{
				int end = source.indexOf("*/", i + 2);
				if (end < 0) throw new IllegalArgumentException("comment not closed in the sql");
				out.append(source, i, end + 2);
				i = end + 2;
			}
			else if (c == ':' && i + 1 < n && source.charAt(i + 1) == ':')
			{
				out.append("::");
				i += 2;
			}
			else if (c == ':' && i + 1 < n && (Character.isLetter(source.charAt(i + 1)) || source.charAt(i + 1) == '_'))
			{
				int end = i + 1;
				while (end < n && (Character.isLetterOrDigit(source.charAt(end)) || source.charAt(end) == '_' || source.charAt(end) == '.')) end++;
				while (end > i + 1 && source.charAt(end - 1) == '.') end--;
				names.add(source.substring(i + 1, end));
				out.append('?');
				i = end;
			}
			else
			{
				out.append(c);
				i++;
			}
		}

		String head = out.toString().replaceAll("^(\\s|/\\*.*?\\*/|--[^\\n]*\\n)+", "").toLowerCase(Locale.ROOT);
		boolean call = head.startsWith("{call") || head.startsWith("{ call") || head.startsWith("{?") || head.startsWith("call ")
				|| head.startsWith("begin") || head.startsWith("declare");
		boolean query = head.startsWith("select") || head.startsWith("with");
		return new NamedSql(out.toString(), names, call, query);
	}

	/**
	 * Get the JDBC statement.
	 *
	 * @return SQL with <code>?</code> markers
	 */
	public String sql()
	{
		return sql;
	}

	/**
	 * Get the names of the markers, in order (a name used twice appears twice).
	 *
	 * @return names
	 */
	public List<String> names()
	{
		return names;
	}

	/**
	 * Tell whether the statement calls a procedure (<code>{call ...}</code>, <code>call</code>, PL/SQL block).
	 *
	 * @return <code>true</code> for a callable statement
	 */
	public boolean isCall()
	{
		return call;
	}

	/**
	 * Tell whether the statement is a query (<code>SELECT</code>, <code>WITH</code>).
	 *
	 * @return <code>true</code> for a query
	 */
	public boolean isQuery()
	{
		return query;
	}
}

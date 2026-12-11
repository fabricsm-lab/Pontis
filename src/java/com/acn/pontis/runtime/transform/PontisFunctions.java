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
import net.sf.saxon.s9api.ExtensionFunction;
import net.sf.saxon.s9api.ItemType;
import net.sf.saxon.s9api.OccurrenceIndicator;
import net.sf.saxon.s9api.QName;
import net.sf.saxon.s9api.SaxonApiException;
import net.sf.saxon.s9api.SequenceType;
import net.sf.saxon.s9api.XdmAtomicValue;
import net.sf.saxon.s9api.XdmEmptySequence;
import net.sf.saxon.s9api.XdmItem;
import net.sf.saxon.s9api.XdmMap;
import net.sf.saxon.s9api.XdmValue;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pontis functions of the transformations: <code>cif:attr</code> / <code>cif:group</code> in XSLT and
 * <code>$attr</code> / <code>$group</code> in JSONata, with the attributes of the current run. An undeclared attribute
 * or group fails the run (CIF-400).
 */
final class PontisFunctions
{
	private static final Pattern GROUP_ITEM = Pattern.compile("\\[(\\d+)\\](?:\\.(.+))?");

	/** Run of the current thread, for the XSLT functions. */
	static final ThreadLocal<Call> CALL = new ThreadLocal<>();

	/**
	 * Attributes visible to the Pontis functions during one run.
	 *
	 * @param attributes canonical attributes
	 * @param declared   attributes declared for the part (generic names)
	 * @param part       part of the message
	 */
	record Call(Map<String, Object> attributes, Set<String> declared, String part)
	{
        //nothing to be done
	}

	private PontisFunctions()
	{
        //nothing to be done
	}

	/**
	 * Value of an attribute, <code>cif:attr</code> / <code>$attr</code>.
	 *
	 * @param call run
	 * @param name attribute name
	 * @return value, <code>null</code> when missing
	 * @throws PlatformException CIF-400 when the attribute is not declared for the part
	 */
	static Object attr(Call call, String name)
	{
		check(call, name, JsonPaths.generic(name));

		return call.attributes().get(name);
	}

	/**
	 * Items of a group, <code>cif:group</code> / <code>$group</code>.
	 *
	 * @param call   run
	 * @param prefix group prefix, e.g. <code>disks</code>
	 * @return items, in index order
	 * @throws PlatformException CIF-400 when the group has no declared attribute
	 */
	static List<Map<String, Object>> group(Call call, String prefix)
	{
		boolean declared = false;

		for (String name : call.declared())
		{
			if (name.startsWith(prefix + "[*]")) declared = true;
		}

		if (!declared)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "attributes", "group " + prefix + " has no attribute declared for the "
					+ call.part() + " of the message (" + prefix + "[*]...)");
		}

		Map<Integer, Map<String, Object>> items = new TreeMap<>();

        for (Map.Entry<String, Object> attribute : call.attributes().entrySet())
		{
			if (!attribute.getKey().startsWith(prefix + "[")) continue;

            Matcher matcher = GROUP_ITEM.matcher(attribute.getKey().substring(prefix.length()));

            if (!matcher.matches()) continue;

            String field = matcher.group(2) != null ? matcher.group(2) : "value";
			items.computeIfAbsent(Integer.valueOf(matcher.group(1)), i -> new LinkedHashMap<>()).put(field, attribute.getValue());
		}

		return new ArrayList<>(items.values());
	}

	private static void check(Call call, String name, String generic)
	{
		if (!call.declared().contains(generic))
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "attributes", "attribute " + name + " not declared for the " + call.part() + " of the message");
		}
	}

	/**
	 * XSLT function <code>cif:attr($name)</code>.
	 *
	 * @return function
	 */
	static ExtensionFunction attrFunction()
	{
		return new ExtensionFunction()
		{
			@Override
			public QName getName()
			{
				return new QName(TransformEngine.NS, "attr");
			}

			@Override
			public SequenceType getResultType()
			{
				return SequenceType.makeSequenceType(ItemType.ANY_ATOMIC_VALUE, OccurrenceIndicator.ZERO_OR_ONE);
			}

			@Override
			public SequenceType[] getArgumentTypes()
			{
				return new SequenceType[]{SequenceType.makeSequenceType(ItemType.STRING, OccurrenceIndicator.ONE)};
			}

			@Override
			public XdmValue call(XdmValue[] arguments) throws SaxonApiException
			{
				Call call = CALL.get();

                if (call == null) return XdmEmptySequence.getInstance();

                try
				{
					return atomic(attr(call, arguments[0].itemAt(0).getStringValue()));
				}
				catch (PlatformException e)
				{
					throw new SaxonApiException(e.getMessage());
				}
			}
		};
	}

	/**
	 * XSLT function <code>cif:group($prefix)</code>.
	 *
	 * @return function
	 */
	static ExtensionFunction groupFunction()
	{
		return new ExtensionFunction()
		{
			@Override
			public QName getName()
			{
				return new QName(TransformEngine.NS, "group");
			}

			@Override
			public SequenceType getResultType()
			{
				return SequenceType.makeSequenceType(ItemType.ANY_MAP, OccurrenceIndicator.ZERO_OR_MORE);
			}

			@Override
			public SequenceType[] getArgumentTypes()
			{
				return new SequenceType[]{SequenceType.makeSequenceType(ItemType.STRING, OccurrenceIndicator.ONE)};
			}

			@Override
			public XdmValue call(XdmValue[] arguments) throws SaxonApiException
			{
				Call call = CALL.get();

				if (call == null) return XdmEmptySequence.getInstance();

				try
				{
					List<XdmItem> maps = new ArrayList<>();

					for (Map<String, Object> item : group(call, arguments[0].itemAt(0).getStringValue()))
					{
						Map<String, XdmValue> map = new LinkedHashMap<>();
						item.forEach((field, value) -> map.put(field, atomic(value)));
						maps.add(XdmMap.makeMap(map));
					}

					return new XdmValue(maps);
				}
				catch (PlatformException e)
				{
					throw new SaxonApiException(e.getMessage());
				}
			}
		};
	}

	private static XdmValue atomic(Object value)
	{
		if (value == null) return XdmEmptySequence.getInstance();
		if (value instanceof Integer || value instanceof Long) return new XdmAtomicValue(((Number) value).longValue());
		if (value instanceof BigDecimal) return new XdmAtomicValue((BigDecimal) value);
		if (value instanceof Number) return new XdmAtomicValue(((Number) value).doubleValue());
		if (value instanceof Boolean) return new XdmAtomicValue((Boolean) value);

        return new XdmAtomicValue(String.valueOf(value));
	}
}

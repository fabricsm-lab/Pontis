package com.acn.pontis.api.connector;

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

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Description of a connector in the catalog (CIF table <code>acn_cif_connector</code>) with its settings
 * (<code>acn_cif_connector_property</code>).
 *
 * @param name        connector code, e.g. <code>sftp</code> (lower case letters and digits, D-81)
 * @param label       label shown in CIF
 * @param version     version of the connector (of its bundle)
 * @param directions  supported directions
 * @param feature     Karaf feature, e.g. <code>pontis-sftp</code>
 * @param description description, <code>null</code> if none
 * @param properties  settings of the connector, in the order of the form
 */
public record ConnectorDescriptor(String name, String label, String version, Directions directions, String feature,
								  String description, List<PropertyDescriptor> properties)
{
	private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9]{1,39}");

	/**
	 * Directions a connector supports.
	 */
	public enum Directions
	{
		/** Outbound calls only. */
		OUTBOUND,

		/** Outbound calls and an inbound source for the profile. */
		BOTH;

		/**
		 * Get the value written in CIF.
		 *
		 * @return choice value
		 */
		public String code()
		{
			return name().toLowerCase(Locale.ROOT);
		}
	}

	/**
	 * Validates the descriptor: code, label, directions and unique setting names.
	 *
	 * @param name        connector code
	 * @param label       label
	 * @param version     version
	 * @param directions  supported directions
	 * @param feature     Karaf feature
	 * @param description description
	 * @param properties  settings
	 */
	public ConnectorDescriptor
	{
		if (name == null || !NAME.matcher(name).matches())
		{
			throw new IllegalArgumentException("Connector code must be lower case letters and digits: " + name);
		}
		if (label == null || label.isEmpty()) throw new IllegalArgumentException("Connector " + name + " has no label");
		Objects.requireNonNull(directions, "directions");

		properties = properties != null ? List.copyOf(properties) : List.of();
		Set<String> names = new HashSet<>();
		for (PropertyDescriptor property : properties)
		{
			if (!names.add(property.name()))
			{
				throw new IllegalArgumentException("Connector " + name + " repeats the setting " + property.name());
			}
		}
	}

	/**
	 * Get a textual representation.
	 *
	 * @return description
	 */
	@Override
	public String toString()
	{
		return "ConnectorDescriptor[" + name + " " + version + ", " + properties.size() + " settings]";
	}
}

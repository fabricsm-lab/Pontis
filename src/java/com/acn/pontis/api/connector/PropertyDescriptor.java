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

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Description of one setting of a connector (CIF table <code>acn_cif_connector_property</code>); the CIF forms of
 * the connector instances and of the messages are built from it. Created with {@link #builder()}:
 * <pre>
 * PropertyDescriptor.builder().name("host").label("Host").type(Type.STRING).mandatory().environmentSpecific().build()
 * </pre>
 * A setting of type {@link Type#SECRET} is never stored in CIF: CIF keeps its state, the value lives in the local
 * store of the backend (D-69); it has no default value.
 *
 * @param name                name, unique in the connector, e.g. <code>host</code>, <code>proxy.host</code>
 * @param label               label shown in CIF
 * @param type                value type
 * @param level               where the value is given
 * @param scope               how Pontis uses the value
 * @param direction           direction the setting applies to, <code>null</code> for both
 * @param mandatory           <code>true</code> when a value is required
 * @param defaultValue        default value, <code>null</code> if none
 * @param choices             values of a {@link Type#CHOICE}, empty otherwise
 * @param validation          regular expression a value must match, <code>null</code> if none
 * @param environmentSpecific <code>true</code> when the value differs per environment (host, user ...): not
 *                            copied by an export, asked at import
 * @param order               order on the form
 * @param description         help text of the form, <code>null</code> if none
 */
public record PropertyDescriptor(String name, String label, Type type, Level level, Scope scope, Direction direction,
								 boolean mandatory, String defaultValue, List<String> choices, String validation,
								 boolean environmentSpecific, int order, String description)
{
	private static final Pattern NAME = Pattern.compile("[A-Za-z][A-Za-z0-9._-]{0,79}");

	/**
	 * Value types.
	 */
	public enum Type
	{
		/** Text. */
		STRING,

		/** Whole number. */
		INTEGER,

		/** <code>true</code> / <code>false</code>. */
		BOOLEAN,

		/** One of the choices of the setting. */
		CHOICE,

		/** Duration with unit, e.g. <code>30s</code>. */
		DURATION,

		/** Secret, kept only in the local store of the backend. */
		SECRET,

		/** Certificate (reference to <code>sys_certificate</code> or a key store alias). */
		CERTIFICATE,

		/** Name of a ServiceNow table. */
		TABLE;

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
	 * Where the value is given.
	 */
	public enum Level
	{
		/** On the connector instance of the profile. */
		INSTANCE,

		/** On the message (<code>connector_settings</code>). */
		MESSAGE;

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
	 * How Pontis uses the value.
	 */
	public enum Scope
	{
		/** Read with the configuration and used on each call. */
		CALL,

		/** Applied as a Karaf resource of the backend (connection pool, consumer, client). */
		BACKEND;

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
	 * Direction a setting applies to.
	 */
	public enum Direction
	{
		/** Outbound calls. */
		OUTBOUND,

		/** Inbound source. */
		INBOUND;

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
	 * Validates the setting.
	 *
	 * @param name                name
	 * @param label               label
	 * @param type                value type
	 * @param level               level
	 * @param scope               scope
	 * @param direction           direction
	 * @param mandatory           mandatory flag
	 * @param defaultValue        default value
	 * @param choices             choices
	 * @param validation          regular expression
	 * @param environmentSpecific environment specific flag
	 * @param order               order
	 * @param description         description
	 */
	public PropertyDescriptor
	{
		if (name == null || !NAME.matcher(name).matches()) throw new IllegalArgumentException("Setting name not valid: " + name);
		if (label == null || label.isEmpty()) throw new IllegalArgumentException("Setting " + name + " has no label");
		Objects.requireNonNull(type, "type");
		Objects.requireNonNull(level, "level");
		Objects.requireNonNull(scope, "scope");

		if (type == Type.SECRET && defaultValue != null)
		{
			throw new IllegalArgumentException("Secret " + name + " cannot have a default value");
		}
		if (validation != null)
		{
			try
			{
				Pattern.compile(validation);
			}
			catch (PatternSyntaxException e)
			{
				throw new IllegalArgumentException("Setting " + name + " has an invalid validation: " + validation);
			}
		}

		choices = choices != null ? List.copyOf(choices) : List.of();
		if (type == Type.CHOICE && choices.isEmpty()) throw new IllegalArgumentException("Choice " + name + " has no choices");
	}

	/**
	 * Create a builder; level {@link Level#INSTANCE} and scope {@link Scope#CALL} by default.
	 *
	 * @return builder
	 */
	public static Builder builder()
	{
		return new Builder();
	}

	/**
	 * Get a textual representation.
	 *
	 * @return description
	 */
	@Override
	public String toString()
	{
		return "PropertyDescriptor[" + name + ", " + type.code() + ", " + level.code() + ", " + scope.code() + "]";
	}

	/**
	 * Builder of {@link PropertyDescriptor}.
	 */
	public static final class Builder
	{
		private String name;
		private String label;
		private Type type = Type.STRING;
		private Level level = Level.INSTANCE;
		private Scope scope = Scope.CALL;
		private Direction direction;
		private boolean mandatory;
		private String defaultValue;
		private List<String> choices;
		private String validation;
		private boolean environmentSpecific;
		private int order;
		private String description;

		private Builder()
		{
		}

		/**
		 * Set the name.
		 *
		 * @param name name, unique in the connector
		 * @return this builder
		 */
		public Builder name(String name)
		{
			this.name = name;
			return this;
		}

		/**
		 * Set the label.
		 *
		 * @param label label shown in CIF
		 * @return this builder
		 */
		public Builder label(String label)
		{
			this.label = label;
			return this;
		}

		/**
		 * Set the value type (default {@link Type#STRING}).
		 *
		 * @param type value type
		 * @return this builder
		 */
		public Builder type(Type type)
		{
			this.type = type;
			return this;
		}

		/**
		 * Set where the value is given (default {@link Level#INSTANCE}).
		 *
		 * @param level level
		 * @return this builder
		 */
		public Builder level(Level level)
		{
			this.level = level;
			return this;
		}

		/**
		 * Set how Pontis uses the value (default {@link Scope#CALL}).
		 *
		 * @param scope scope
		 * @return this builder
		 */
		public Builder scope(Scope scope)
		{
			this.scope = scope;
			return this;
		}

		/**
		 * Restrict the setting to one direction.
		 *
		 * @param direction direction, <code>null</code> for both
		 * @return this builder
		 */
		public Builder direction(Direction direction)
		{
			this.direction = direction;
			return this;
		}

		/**
		 * Make the setting mandatory.
		 *
		 * @return this builder
		 */
		public Builder mandatory()
		{
			this.mandatory = true;
			return this;
		}

		/**
		 * Set the default value.
		 *
		 * @param defaultValue default value
		 * @return this builder
		 */
		public Builder defaultValue(String defaultValue)
		{
			this.defaultValue = defaultValue;
			return this;
		}

		/**
		 * Set the values of a {@link Type#CHOICE}.
		 *
		 * @param choices choice values
		 * @return this builder
		 */
		public Builder choices(String... choices)
		{
			this.choices = choices != null ? Arrays.asList(choices) : null;
			return this;
		}

		/**
		 * Set the regular expression a value must match.
		 *
		 * @param validation regular expression
		 * @return this builder
		 */
		public Builder validation(String validation)
		{
			this.validation = validation;
			return this;
		}

		/**
		 * Mark the value as specific to an environment.
		 *
		 * @return this builder
		 */
		public Builder environmentSpecific()
		{
			this.environmentSpecific = true;
			return this;
		}

		/**
		 * Set the order on the form.
		 *
		 * @param order order
		 * @return this builder
		 */
		public Builder order(int order)
		{
			this.order = order;
			return this;
		}

		/**
		 * Set the description.
		 *
		 * @param description help text of the form
		 * @return this builder
		 */
		public Builder description(String description)
		{
			this.description = description;
			return this;
		}

		/**
		 * Build the setting.
		 *
		 * @return setting
		 * @throws IllegalArgumentException when the setting is not valid
		 */
		public PropertyDescriptor build()
		{
			return new PropertyDescriptor(name, label, type, level, scope, direction, mandatory, defaultValue, choices,
					validation, environmentSpecific, order, description);
		}
	}
}

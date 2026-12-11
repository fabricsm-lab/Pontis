package com.acn.pontis.api.model;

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

import com.acn.pontis.runtime.security.SecretResolver;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Configuration of the profiles of one agent (backend), as loaded from CIF (<code>DATA-MODEL.md</code> section 1):
 * one immutable snapshot, replaced as a whole at each refresh (D-89). Only active profiles, active messages and active
 * transformations are loaded; secrets are never part of it, only their <code>karaf:&lt;alias&gt;</code> references
 * (D-69).
 *
 * @param agent    ECC agent of the backend
 * @param agentId  <code>sys_id</code> of the agent record
 * @param version  configuration version of CIF the snapshot was loaded for (heartbeat answer, D-31); <code>null</code>
 *                 when not known
 * @param loadedAt time of the load
 * @param profiles profiles by <code>interface_id</code>
 * @param errors   profiles that could not be used, by <code>interface_id</code>: reason, never a secret value
 */
public record AgentConfig(String agent, String agentId, String version, Instant loadedAt, Map<String, Profile> profiles,
						  Map<String, String> errors)
{
	/**
	 * Validates the components and makes defensive copies.
	 *
	 * @param agent    ECC agent
	 * @param agentId  agent record
	 * @param version  configuration version
	 * @param loadedAt load time
	 * @param profiles profiles
	 * @param errors   profiles in error
	 */
	public AgentConfig
	{
		profiles = profiles != null ? Map.copyOf(profiles) : Map.of();
		errors = errors != null ? Map.copyOf(errors) : Map.of();
	}

	/**
	 * Empty configuration, before the first load.
	 *
	 * @param agent ECC agent
	 * @return configuration without profiles
	 */
	public static AgentConfig empty(String agent)
	{
		return new AgentConfig(agent, null, null, null, null, null);
	}

	/**
	 * Get a profile.
	 *
	 * @param interfaceId <code>interface_id</code>
	 * @return profile, <code>null</code> when not loaded
	 */
	public Profile profile(String interfaceId)
	{
		return profiles.get(interfaceId);
	}

	/**
	 * Security level of a profile (D-69).
	 */
	public enum SecurityLevel
	{
		/** Secrets set from CIF (Set secret dialog) or on the console. */
		STANDARD,

		/** Secrets set only on the console of the backend (<code>acn:secret-set</code>). */
		HIGH;

		/**
		 * Get the code used by CIF.
		 *
		 * @return lower-case name
		 */
		public String code()
		{
			return name().toLowerCase();
		}

		/**
		 * Get the level of a CIF code.
		 *
		 * @param code CIF code, empty for the default
		 * @return level, {@link #STANDARD} by default
		 */
		public static SecurityLevel of(String code)
		{
			return "high".equalsIgnoreCase(code) ? HIGH : STANDARD;
		}
	}

	/**
	 * Interface profile (<code>acn_cif_profile</code>), with its connector instance and its active messages.
	 *
	 * @param sysId                record
	 * @param interfaceId          technical code, e.g. <code>pipeline</code>
	 * @param name                 readable name
	 * @param configurationProfile <code>production</code> ... <code>simulator</code>
	 * @param channelOverride      empty, <code>ecc</code> or <code>rest</code>
	 * @param transport            <code>activemq</code> or <code>kafka</code>
	 * @param paused               maintenance pause (D-55)
	 * @param securityLevel        security level (D-69)
	 * @param retryCount           asynchronous retries, <code>null</code> for the default
	 * @param retryInterval        first redelivery delay in seconds, <code>null</code> for the default
	 * @param sendTimeout          timeout of the external call in ms, <code>null</code> for the default
	 * @param maxInFlight          limit of messages in processing, <code>null</code> for the backend limit (D-49)
	 * @param rateLimit            calls per second, <code>null</code> for none (D-76)
	 * @param attachmentMaxSize    attachment limit in MB, <code>null</code> for the default (D-67)
	 * @param attachmentTypes      allowed extensions, empty for no file transfer
	 * @param version              version of the profile in CIF
	 * @param connector            connector instance, <code>null</code> when the profile has none (profile in error)
	 * @param messages             active messages, in order
	 */
	public record Profile(String sysId, String interfaceId, String name, String configurationProfile, String channelOverride,
						  String transport, boolean paused, SecurityLevel securityLevel, Integer retryCount, Integer retryInterval,
						  Integer sendTimeout, Integer maxInFlight, Integer rateLimit, Integer attachmentMaxSize,
						  List<String> attachmentTypes, int version, ConnectorInstance connector, List<Message> messages)
	{
		/**
		 * Makes defensive copies.
		 *
		 * @param sysId                record
		 * @param interfaceId          technical code
		 * @param name                 name
		 * @param configurationProfile configuration profile
		 * @param channelOverride      channel override
		 * @param transport            transport
		 * @param paused               paused
		 * @param securityLevel        security level
		 * @param retryCount           retries
		 * @param retryInterval        retry interval
		 * @param sendTimeout          send timeout
		 * @param maxInFlight          max in flight
		 * @param rateLimit            rate limit
		 * @param attachmentMaxSize    attachment limit
		 * @param attachmentTypes      attachment types
		 * @param version              version
		 * @param connector            connector instance
		 * @param messages             messages
		 */
		public Profile
		{
			attachmentTypes = attachmentTypes != null ? List.copyOf(attachmentTypes) : List.of();
			messages = messages != null ? List.copyOf(messages) : List.of();
		}

		/**
		 * Get an active message.
		 *
		 * @param messageId message id, e.g. <code>CREATE_VM</code>
		 * @return message, <code>null</code> when unknown or inactive
		 */
		public Message message(String messageId)
		{
			for (Message message : messages)
			{
				if (message.messageId().equals(messageId)) return message;
			}
			return null;
		}

		/**
		 * Get the secret references of the profile: values of the <code>secret</code> parameters of its connector
		 * instance.
		 *
		 * @return references <code>karaf:&lt;alias&gt;</code>, in the order of the parameters
		 */
		public List<String> secretReferences()
		{
			List<String> references = new ArrayList<>();
			if (connector == null) return references;

			for (Parameter parameter : connector.parameters())
			{
				if (parameter.isSecret() && SecretResolver.isReference(parameter.value())) references.add(parameter.value());
			}
			return references;
		}
	}

	/**
	 * Connector instance of a profile (<code>acn_cif_connector_instance</code>, D-66).
	 *
	 * @param sysId            record
	 * @param name             name, e.g. <code>Jira production</code>
	 * @param connector        connector name, e.g. <code>http</code>
	 * @param direction        <code>outbound</code>, <code>inbound</code> or <code>both</code>
	 * @param trustCertificate <code>sys_certificate</code> trusted for the external system, empty for none
	 * @param clientCertAlias  client certificate alias in the backend keystore, empty for none
	 * @param hubSubscription  TMF hub subscription id
	 * @param settingsVersion  version of the settings
	 * @param parameters       parameters (level <code>instance</code> properties), in the order read
	 * @param headers          connection headers, active only, never <code>Authorization</code>
	 */
	public record ConnectorInstance(String sysId, String name, String connector, String direction, String trustCertificate,
									String clientCertAlias, String hubSubscription, int settingsVersion,
									List<Parameter> parameters, List<HttpHeader> headers)
	{
		/**
		 * Makes defensive copies.
		 *
		 * @param sysId            record
		 * @param name             name
		 * @param connector        connector
		 * @param direction        direction
		 * @param trustCertificate trust certificate
		 * @param clientCertAlias  client certificate alias
		 * @param hubSubscription  hub subscription
		 * @param settingsVersion  settings version
		 * @param parameters       parameters
		 * @param headers          headers
		 */
		public ConnectorInstance
		{
			parameters = parameters != null ? List.copyOf(parameters) : List.of();
			headers = headers != null ? List.copyOf(headers) : List.of();
		}

		/**
		 * Get the value of a parameter.
		 *
		 * @param property property name, e.g. <code>host</code>
		 * @return value as stored in CIF (a <code>karaf:</code> reference for a secret), <code>null</code> when not set
		 */
		public String parameter(String property)
		{
			for (Parameter parameter : parameters)
			{
				if (parameter.property().equals(property)) return parameter.value();
			}
			return null;
		}
	}

	/**
	 * Parameter of a connector instance (<code>acn_cif_parameter</code>).
	 *
	 * @param property property name
	 * @param type     property type (<code>string</code> ... <code>secret</code>)
	 * @param scope    <code>call</code> or <code>backend</code>
	 * @param value    value; for a secret, its <code>karaf:&lt;alias&gt;</code> reference
	 */
	public record Parameter(String property, String type, String scope, String value)
	{
		/**
		 * Tell whether the parameter is a secret.
		 *
		 * @return <code>true</code> for type <code>secret</code>
		 */
		public boolean isSecret()
		{
			return "secret".equals(type);
		}

		/**
		 * Text of the parameter, the value of a secret masked.
		 *
		 * @return text
		 */
		@Override
		public String toString()
		{
			return property + "=" + (isSecret() && !SecretResolver.isReference(value) ? "******" : value);
		}
	}

	/**
	 * HTTP header of a connection or of a message (<code>acn_cif_header</code>), applied after OUT.
	 *
	 * @param name      header name, never <code>Authorization</code> (non-negotiable rule 8)
	 * @param valueType <code>static</code>, <code>attribute</code>, <code>parameter</code>, <code>secret</code>,
	 *                  <code>generator</code>
	 * @param value     static value, attribute, property, secret property or generator
	 */
	public record HttpHeader(String name, String valueType, String value)
	{
	}

	/**
	 * Message template (<code>acn_cif_message</code>), active only.
	 *
	 * @param sysId              record
	 * @param messageId          message id, e.g. <code>CREATE_VM</code>
	 * @param messageType        <code>CreateEntry</code> ... <code>GetEntryList</code>, <code>DeleteEntry</code>
	 * @param execution          <code>async</code> or <code>sync</code>
	 * @param direction          <code>outbound</code> or <code>inbound</code>
	 * @param targetTable        target table
	 * @param operation          inbound operation, empty for outbound
	 * @param route              dedicated route id, empty for the generic route
	 * @param identificationRule inbound XPath identifying the message
	 * @param dedupRule          inbound XPath of the event id (D-59)
	 * @param orderingRule       inbound XPath of the event time (D-59)
	 * @param ackStatus          inbound async acknowledgement status, <code>null</code> for 202
	 * @param writeChannel       inbound write channel
	 * @param order              order
	 * @param timeout            synchronous timeout in ms, <code>null</code> for 8000
	 * @param outboundUri        REST URI template or SOAP endpoint / operation
	 * @param connectorSettings  values of the level <code>message</code> properties, as JSON text (D-66)
	 * @param attachments        <code>none</code>, <code>all</code> or <code>new</code> (D-67)
	 * @param attributes         declared attributes
	 * @param transformations    active transformations, in order
	 * @param headers            message headers, active only
	 * @param simulator          sample answer of a profile in simulator mode (D-105), <code>null</code> for none
	 * @param hubEventType       inbound TMF event type subscribed through the hub of the profile, <code>null</code> for none
	 */
	public record Message(String sysId, String messageId, String messageType, String execution, String direction,
						  String targetTable, String operation, String route, String identificationRule, String dedupRule,
						  String orderingRule, Integer ackStatus, String writeChannel, int order, Integer timeout,
						  String outboundUri, String connectorSettings, String attachments, List<Attribute> attributes,
						  List<Transformation> transformations, List<HttpHeader> headers, Simulator simulator,
						  String hubEventType)
	{
		/**
		 * Create a message without sample answer.
		 *
		 * @param sysId              record
		 * @param messageId          message id
		 * @param messageType        message type
		 * @param execution          execution
		 * @param direction          direction
		 * @param targetTable        target table
		 * @param operation          operation
		 * @param route              route
		 * @param identificationRule identification rule
		 * @param dedupRule          dedup rule
		 * @param orderingRule       ordering rule
		 * @param ackStatus          acknowledgement status
		 * @param writeChannel       write channel
		 * @param order              order
		 * @param timeout            timeout
		 * @param outboundUri        outbound URI
		 * @param connectorSettings  connector settings
		 * @param attachments        attachments
		 * @param attributes         attributes
		 * @param transformations    transformations
		 * @param headers            headers
		 */
		public Message(String sysId, String messageId, String messageType, String execution, String direction, String targetTable,
				String operation, String route, String identificationRule, String dedupRule, String orderingRule, Integer ackStatus,
				String writeChannel, int order, Integer timeout, String outboundUri, String connectorSettings, String attachments,
				List<Attribute> attributes, List<Transformation> transformations, List<HttpHeader> headers)
		{
			this(sysId, messageId, messageType, execution, direction, targetTable, operation, route, identificationRule, dedupRule,
					orderingRule, ackStatus, writeChannel, order, timeout, outboundUri, connectorSettings, attachments, attributes,
					transformations, headers, null, null);
		}

		/**
		 * Create a message without hub event type.
		 *
		 * @param sysId              record
		 * @param messageId          message id
		 * @param messageType        message type
		 * @param execution          execution
		 * @param direction          direction
		 * @param targetTable        target table
		 * @param operation          operation
		 * @param route              route
		 * @param identificationRule identification rule
		 * @param dedupRule          dedup rule
		 * @param orderingRule       ordering rule
		 * @param ackStatus          acknowledgement status
		 * @param writeChannel       write channel
		 * @param order              order
		 * @param timeout            timeout
		 * @param outboundUri        outbound URI
		 * @param connectorSettings  connector settings
		 * @param attachments        attachments
		 * @param attributes         attributes
		 * @param transformations    transformations
		 * @param headers            headers
		 * @param simulator          sample answer
		 */
		public Message(String sysId, String messageId, String messageType, String execution, String direction, String targetTable,
				String operation, String route, String identificationRule, String dedupRule, String orderingRule, Integer ackStatus,
				String writeChannel, int order, Integer timeout, String outboundUri, String connectorSettings, String attachments,
				List<Attribute> attributes, List<Transformation> transformations, List<HttpHeader> headers, Simulator simulator)
		{
			this(sysId, messageId, messageType, execution, direction, targetTable, operation, route, identificationRule, dedupRule,
					orderingRule, ackStatus, writeChannel, order, timeout, outboundUri, connectorSettings, attachments, attributes,
					transformations, headers, simulator, null);
		}

		/**
		 * Makes defensive copies.
		 *
		 * @param sysId              record
		 * @param messageId          message id
		 * @param messageType        message type
		 * @param execution          execution
		 * @param direction          direction
		 * @param targetTable        target table
		 * @param operation          operation
		 * @param route              route
		 * @param identificationRule identification rule
		 * @param dedupRule          dedup rule
		 * @param orderingRule       ordering rule
		 * @param ackStatus          acknowledgement status
		 * @param writeChannel       write channel
		 * @param order              order
		 * @param timeout            timeout
		 * @param outboundUri        outbound URI
		 * @param connectorSettings  connector settings
		 * @param attachments        attachments
		 * @param attributes         attributes
		 * @param transformations    transformations
		 * @param headers            headers
		 * @param simulator          sample answer
		 * @param hubEventType       hub event type
		 */
		public Message
		{
			attributes = attributes != null ? List.copyOf(attributes) : List.of();
			transformations = transformations != null ? List.copyOf(transformations) : List.of();
			headers = headers != null ? List.copyOf(headers) : List.of();
		}

		/**
		 * Get the attributes of a part.
		 *
		 * @param part <code>request</code>, <code>response</code>, <code>inbound</code>, <code>inbound_response</code>
		 * @return attributes of the part
		 */
		public List<Attribute> attributes(String part)
		{
			List<Attribute> list = new ArrayList<>();
			for (Attribute attribute : attributes)
			{
				if (attribute.part().equals(part)) list.add(attribute);
			}
			return list;
		}

		/**
		 * Get the active transformations of a type.
		 *
		 * @param type <code>OUT</code>, <code>IN</code> or <code>FAULT</code>
		 * @return transformations, in order
		 */
		public List<Transformation> transformations(String type)
		{
			List<Transformation> list = new ArrayList<>();
			for (Transformation transformation : transformations)
			{
				if (transformation.type().equals(type)) list.add(transformation);
			}
			return list;
		}
	}

	/**
	 * Sample answer of a message for a profile in simulator mode (D-105, LLD 2.3.8): fields
	 * <code>simulator_response</code>, <code>simulator_status</code>, <code>simulator_delay</code> of the message.
	 *
	 * @param response body answered, JSON or XML, may be empty
	 * @param status   HTTP status answered (default 200)
	 * @param delay    delay before the answer, ms (default 0)
	 */
	public record Simulator(String response, int status, int delay)
	{
		/**
		 * Text without the body.
		 *
		 * @return text
		 */
		@Override
		public String toString()
		{
			return "Simulator[" + status + ", " + delay + " ms, " + (response != null ? response.length() : 0) + " chars]";
		}
	}

	/**
	 * Declared attribute of a message (<code>acn_cif_attribute</code>).
	 *
	 * @param part         part
	 * @param name         name, e.g. <code>disks[0].sizeGb</code>
	 * @param type         <code>string</code>, <code>integer</code>, <code>decimal</code>, <code>boolean</code>,
	 *                     <code>datetime</code>
	 * @param mandatory    mandatory
	 * @param key          key of an inbound part
	 * @param masked       masked in every log and export
	 * @param defaultValue default value
	 */
	public record Attribute(String part, String name, String type, boolean mandatory, boolean key, boolean masked,
							String defaultValue)
	{
	}

	/**
	 * Active transformation of a message (<code>acn_cif_transformation</code>).
	 *
	 * @param name     readable name
	 * @param type     <code>OUT</code>, <code>IN</code> or <code>FAULT</code>
	 * @param language <code>xslt2</code>, <code>xslt3</code> or <code>jsonata</code>
	 * @param order    order
	 * @param version  version
	 * @param source   source text
	 */
	public record Transformation(String name, String type, String language, int order, int version, String source)
	{
		/**
		 * Text of the transformation, without its source.
		 *
		 * @return text
		 */
		@Override
		public String toString()
		{
			return "Transformation[" + name + ", " + type + ", " + language + ", v" + version + "]";
		}
	}

	/**
	 * Get the names of the masked attributes of every loaded message, for the masking of the logs.
	 *
	 * @return attribute names
	 */
	public List<String> maskedAttributes()
	{
		List<String> names = new ArrayList<>();
		for (Profile profile : profiles.values())
		{
			for (Message message : profile.messages())
			{
				for (Attribute attribute : message.attributes())
				{
					if (attribute.masked() && !names.contains(attribute.name())) names.add(attribute.name());
				}
			}
		}
		return names;
	}

	/**
	 * Get the profiles, sorted by <code>interface_id</code>.
	 *
	 * @return profiles
	 */
	public List<Profile> sortedProfiles()
	{
		List<Profile> list = new ArrayList<>(profiles.values());
		list.sort(Comparator.comparing(Profile::interfaceId));
		return list;
	}

	/**
	 * Get every <code>interface_id</code> known by the snapshot, loaded or in error.
	 *
	 * @return interface ids
	 */
	public Collection<String> interfaceIds()
	{
		List<String> ids = new ArrayList<>(profiles.keySet());
		for (String id : errors.keySet())
		{
			if (!ids.contains(id)) ids.add(id);
		}
		ids.sort(null);
		return ids;
	}
}

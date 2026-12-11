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

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One outbound call of a connector (D-52, D-97), prepared by Pontis: the OUT transformations have run, the headers of
 * the profile and of the message are applied (never <code>Authorization</code>, which the connector builds from the
 * authentication settings), the secrets of the settings are resolved from the local store of the node.
 *
 * @param interfaceId      profile
 * @param correlationId    correlation id of the request
 * @param messageId        message, e.g. <code>CREATE_VM</code>
 * @param messageType      <code>CreateEntry</code>, <code>UpdateEntry</code>, <code>GetEntry</code>, <code>GetEntryList</code>
 * @param uri              outbound URI of the message with its <code>{attribute}</code> placeholders replaced (URL
 *                         encoded), <code>null</code> when the message has none
 * @param settings         settings of the connector instance, secrets resolved
 * @param secretSettings   names of the settings that hold a secret (never logged)
 * @param messageSettings  settings of the message (<code>connector_settings</code>)
 * @param headers          headers to send, in order
 * @param body             body rendered by the OUT transformations, <code>null</code> when none
 * @param contentType      content type of the body
 * @param timeout          limit of the call (<code>send_timeout</code> of the profile, or the timeout of the message)
 * @param trustCertificate trust certificate of the connector instance, <code>null</code> for the JVM trust store
 * @param clientCertAlias  alias of the client key (mutual TLS), <code>null</code> when none
 * @param files            files of the message (D-67), checked, in memory for the call only
 */
public record ConnectorCall(String interfaceId, String correlationId, String messageId, String messageType, String uri,
							Map<String, String> settings, Set<String> secretSettings, Map<String, String> messageSettings,
							Map<String, String> headers, String body, String contentType, Duration timeout, String trustCertificate,
							String clientCertAlias, List<ConnectorFile> files)
{
	/**
	 * Copies the maps, read-only.
	 */
	public ConnectorCall
	{
		settings = settings != null ? Collections.unmodifiableMap(new LinkedHashMap<>(settings)) : Map.of();
		secretSettings = secretSettings != null ? Set.copyOf(secretSettings) : Set.of();
		messageSettings = messageSettings != null ? Collections.unmodifiableMap(new LinkedHashMap<>(messageSettings)) : Map.of();
		headers = headers != null ? Collections.unmodifiableMap(new LinkedHashMap<>(headers)) : Map.of();
		files = files != null ? List.copyOf(files) : List.of();
	}

	/**
	 * Create a call without files.
	 *
	 * @param interfaceId      profile
	 * @param correlationId    correlation id
	 * @param messageId        message
	 * @param messageType      message type
	 * @param uri              outbound URI
	 * @param settings         settings of the connector instance
	 * @param secretSettings   names of the secret settings
	 * @param messageSettings  settings of the message
	 * @param headers          headers
	 * @param body             body
	 * @param contentType      content type
	 * @param timeout          limit of the call
	 * @param trustCertificate trust certificate
	 * @param clientCertAlias  alias of the client key
	 */
	public ConnectorCall(String interfaceId, String correlationId, String messageId, String messageType, String uri, Map<String, String> settings,
						 Set<String> secretSettings, Map<String, String> messageSettings, Map<String, String> headers, String body, String contentType,
						 Duration timeout, String trustCertificate, String clientCertAlias)
	{
		this(interfaceId, correlationId, messageId, messageType, uri, settings, secretSettings, messageSettings, headers, body, contentType, timeout, trustCertificate, clientCertAlias, null);
	}

	/**
	 * Get a setting of the connector instance.
	 *
	 * @param name         name, e.g. <code>outbound.host</code>
	 * @param defaultValue value when the setting is missing or empty
	 * @return value
	 */
	public String setting(String name, String defaultValue)
	{
		String value = settings.get(name);

		return value != null && !value.isEmpty() ? value : defaultValue;
	}

	/**
	 * Get a setting of the message.
	 *
	 * @param name         name, e.g. <code>method</code>
	 * @param defaultValue value when the setting is missing or empty
	 * @return value
	 */
	public String messageSetting(String name, String defaultValue)
	{
		String value = messageSettings.get(name);

		return value != null && !value.isEmpty() ? value : defaultValue;
	}

	/**
	 * Text of the call without the secrets, the headers values and the body.
	 *
	 * @return text
	 */
	@Override
	public String toString()
	{
		return "ConnectorCall[" + interfaceId + ", " + correlationId + ", " + messageId + ", " + messageType + ", headers "
				+ headers.keySet() + ", body " + (body != null ? body.length() + " chars" : "none") + ", " + files.size() + " files]";
	}
}

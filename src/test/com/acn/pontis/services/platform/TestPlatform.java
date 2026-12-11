package com.acn.pontis.services.platform;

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

/**
 * CIF instance simulated for the tests, from <code>DATA-MODEL.md</code> and <code>API.md</code>.
 */
public final class TestPlatform
{
	/** Path of the Table API for the tables of the application. */
	public static final String TABLE = "/api/now/table/acn_cif_";

	private TestPlatform()
	{
	}

	/**
	 * Answer the Table API like a CIF instance with agent <code>karaf.dc1</code> (sys_id <code>a1</code>) and three
	 * active profiles: <code>pipeline</code> (connector http, usable), <code>noc_tt</code> (connector sftp) and
	 * <code>orphan</code> (no connector instance).
	 *
	 * @param server       test server
	 * @param pairingState pairing state of the agent
	 */
	public static void tables(TestServer server, String pairingState)
	{
		server.on(TABLE + "agent", request -> TestServer.Reply.json(200,
				"{\"result\":[{\"sys_id\":\"a1\",\"active\":\"true\",\"pairing_state\":\"" + pairingState + "\"}]}"));
		server.on(TABLE + "profile", request -> TestServer.Reply.json(200, "{\"result\":["
				+ "{\"sys_id\":\"p1\",\"interface_id\":\"pipeline\",\"name\":\"Pipeline\",\"configuration_profile\":\"development\","
				+ "\"channel_override\":\"\",\"transport\":\"activemq\",\"paused\":\"false\",\"security_level\":\"standard\",\"retry_count\":\"3\","
				+ "\"retry_interval\":\"\",\"send_timeout\":\"6000\",\"max_in_flight\":\"\",\"rate_limit\":\"\",\"attachment_max_size\":\"\","
				+ "\"attachment_types\":\"PDF, txt\",\"version\":\"41\"},"
				+ "{\"sys_id\":\"p2\",\"interface_id\":\"noc_tt\",\"name\":\"NOC\",\"transport\":\"activemq\",\"security_level\":\"high\",\"version\":\"2\"},"
				+ "{\"sys_id\":\"p3\",\"interface_id\":\"orphan\",\"name\":\"Orphan\",\"transport\":\"activemq\",\"version\":\"1\"}]}"));
		server.on(TABLE + "connector_instance", request -> TestServer.Reply.json(200, "{\"result\":["
				+ "{\"sys_id\":\"c1\",\"profile\":\"p1\",\"name\":\"Pipeline API\",\"connector.name\":\"http\",\"direction\":\"outbound\","
				+ "\"trust_certificate.pem_certificate\":\"\",\"client_cert_alias\":\"\",\"hub_subscription\":\"\",\"settings_version\":\"3\"},"
				+ "{\"sys_id\":\"c2\",\"profile\":\"p2\",\"name\":\"NOC files\",\"connector.name\":\"sftp\",\"direction\":\"both\",\"settings_version\":\"1\"}]}"));
		server.on(TABLE + "parameter", request -> TestServer.Reply.json(200, "{\"result\":["
				+ "{\"connector_instance\":\"c1\",\"property.name\":\"host\",\"property.type\":\"string\",\"property.scope\":\"call\",\"value\":\"pipeline.client.local\"},"
				+ "{\"connector_instance\":\"c1\",\"property.name\":\"outbound.password\",\"property.type\":\"secret\",\"property.scope\":\"call\","
				+ "\"value\":\"karaf:pipeline.outbound.password\"}]}"));
		server.on(TABLE + "message", request -> TestServer.Reply.json(200, "{\"result\":["
				+ "{\"sys_id\":\"m1\",\"profile\":\"p1\",\"message_id\":\"CREATE_VM\",\"message_type\":\"CreateEntry\",\"execution_type\":\"async\","
				+ "\"direction\":\"outbound\",\"target_table\":\"sc_req_item\",\"order\":\"100\",\"timeout\":\"\",\"outbound_uri\":\"/vms\"}]}"));
		server.on(TABLE + "attribute", request -> TestServer.Reply.json(200, "{\"result\":["
				+ "{\"message\":\"m1\",\"part\":\"request\",\"name\":\"hostname\",\"type\":\"string\",\"mandatory\":\"true\",\"key\":\"false\",\"masked\":\"false\"},"
				+ "{\"message\":\"m1\",\"part\":\"request\",\"name\":\"rootPassword\",\"type\":\"\",\"mandatory\":\"false\",\"key\":\"false\",\"masked\":\"true\"},"
				+ "{\"message\":\"m1\",\"part\":\"response\",\"name\":\"vmId\",\"type\":\"string\",\"mandatory\":\"true\",\"key\":\"false\",\"masked\":\"false\"}]}"));
		server.on(TABLE + "transformation", request -> TestServer.Reply.json(200, "{\"result\":["
				+ "{\"message\":\"m1\",\"name\":\"CREATE_VM OUT\",\"type\":\"OUT\",\"language\":\"jsonata\",\"order\":\"100\",\"version\":\"4\",\"source\":\"$\"}]}"));
		server.on(TABLE + "header", request -> TestServer.Reply.json(200, request.rawQuery().contains("connector_instanceIN")
				? "{\"result\":[{\"connector_instance\":\"c1\",\"message\":\"\",\"name\":\"X-Api-Version\",\"value_type\":\"static\",\"value\":\"2\"},"
				+ "{\"connector_instance\":\"c1\",\"message\":\"\",\"name\":\"Authorization\",\"value_type\":\"static\",\"value\":\"Basic abc\"}]}"
				: "{\"result\":[{\"connector_instance\":\"\",\"message\":\"m1\",\"name\":\"X-Request-Id\",\"value_type\":\"generator\",\"value\":\"uuid\"}]}"));
	}
}

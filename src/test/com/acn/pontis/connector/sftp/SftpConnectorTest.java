package com.acn.pontis.connector.sftp;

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
import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.sshd.common.config.keys.KeyUtils;
import org.apache.sshd.common.file.virtualfs.VirtualFileSystemFactory;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.keyprovider.SimpleGeneratorHostKeyProvider;
import org.apache.sshd.sftp.server.SftpSubsystemFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.PublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class SftpConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private SshServer server;
	private SftpConnector connector;
	private Path root;
	private PublicKey hostKey;

	@BeforeEach
	void start() throws Exception
	{
		root = Files.createTempDirectory("pontis-sftp");
		Files.createDirectories(root.resolve("data/in"));
		Files.createDirectories(root.resolve("data/out"));
		SimpleGeneratorHostKeyProvider keys = new SimpleGeneratorHostKeyProvider();
		keys.setAlgorithm(KeyUtils.EC_ALGORITHM);
		server = SshServer.setUpDefaultServer();
		server.setHost("127.0.0.1");
		server.setPort(0);
		server.setKeyPairProvider(keys);
		server.setPasswordAuthenticator((user, password, session) -> "partner".equals(user) && "Sftp-Pw-1".equals(password));
		server.setSubsystemFactories(List.of(new SftpSubsystemFactory()));
		server.setFileSystemFactory(new VirtualFileSystemFactory(root));
		server.start();
		hostKey = keys.loadKeys(null).iterator().next().getPublic();
		connector = new SftpConnector("1.0.1");
	}

	@AfterEach
	void stop() throws Exception
	{
		connector.close();
		server.stop(true);
	}

	private Map<String, String> settings()
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("sftp.host", "127.0.0.1");
		settings.put("sftp.port", String.valueOf(server.getPort()));
		settings.put("sftp.username", "partner");
		settings.put("sftp.authType", "password");
		settings.put("sftp.password", "Sftp-Pw-1");
		settings.put("sftp.hostKey", HostKeyCheck.fingerprint(hostKey));
		settings.put("sftp.directory", "data");
		return settings;
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings, List<ConnectorFile> files)
	{
		return new ConnectorCall("partner_files", "CIF-2026-0140001", "ORDER_FILE", type, null, settings(), Set.of("sftp.password"), messageSettings,
				Map.of(), body, "application/json", Duration.ofSeconds(10), null, null, files);
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings)
	{
		return call(type, body, messageSettings, List.of());
	}

	private ConnectorCall poll(Map<String, String> extra)
	{
		Map<String, String> messageSettings = new LinkedHashMap<>(extra);
		messageSettings.put("poll.path", "in");
		messageSettings.put("poll.interval", "10s");
		return new ConnectorCall("partner_files", "poll", "ORDER_IN", "GetEntryList", "in?lastUpdate.gt=2026-12-11T00%3A00%3A00Z", settings(),
				Set.of("sftp.password"), messageSettings, Map.of(), null, null, Duration.ofSeconds(10), null, null, List.of());
	}

	private Path old(String name, String content) throws Exception
	{
		Path file = root.resolve("data/in").resolve(name);
		Files.writeString(file, content, StandardCharsets.UTF_8);
		Files.setLastModifiedTime(file, FileTime.from(Instant.now().minusSeconds(60)));
		return file;
	}

	@Test
	void writeReadListDelete() throws Exception
	{
		Map<String, String> write = Map.of("sftp.file", "out/order-{order.id}.xml");
		ConnectorResult created = connector.execute(call("CreateEntry", "{\"order\":{\"id\":\"4711\"},\"content\":\"<order id='4711'/>\"}", write));
		assertTrue(created.success(), String.valueOf(created));
		assertEquals("out/order-4711.xml", MAPPER.readTree(created.body()).path("path").asText());
		assertEquals("<order id='4711'/>", Files.readString(root.resolve("data/out/order-4711.xml")));
		assertFalse(Files.exists(root.resolve("data/out/order-4711.xml.part")));

		ConnectorException exists = assertThrows(ConnectorException.class,
				() -> connector.execute(call("CreateEntry", "{\"order\":{\"id\":\"4711\"},\"content\":\"again\"}", write)));
		assertEquals("CIF-409", exists.getCode());
		assertTrue(connector.execute(call("UpdateEntry", "{\"order\":{\"id\":\"4711\"},\"content\":\"v2\"}", write)).success());
		assertEquals("v2", Files.readString(root.resolve("data/out/order-4711.xml")));

		JsonNode read = MAPPER.readTree(connector.execute(call("GetEntry", "{\"order\":{\"id\":\"4711\"}}", write)).body());
		assertEquals("v2", read.path("content").asText());
		assertEquals(2, read.path("size").asInt());
		JsonNode base64 = MAPPER.readTree(connector.execute(call("GetEntry", "{\"order\":{\"id\":\"4711\"}}",
				Map.of("sftp.file", "out/order-{order.id}.xml", "sftp.encoding", "base64"))).body());
		assertEquals("v2", new String(Base64.getDecoder().decode(base64.path("contentBase64").asText()), StandardCharsets.UTF_8));

		JsonNode list = MAPPER.readTree(connector.execute(call("GetEntryList", "{}", Map.of("sftp.file", "out", "sftp.pattern", "*.xml"))).body());
		assertEquals(1, list.size());
		assertEquals("order-4711.xml", list.get(0).path("name").asText());

		assertTrue(connector.execute(call("DeleteEntry", "{\"order\":{\"id\":\"4711\"}}", write)).success());
		assertFalse(Files.exists(root.resolve("data/out/order-4711.xml")));
		assertEquals("CIF-404", connector.execute(call("DeleteEntry", "{\"order\":{\"id\":\"4711\"}}", write)).failure().getCode());
		assertEquals("CIF-404", connector.execute(call("GetEntry", "{\"order\":{\"id\":\"4711\"}}", write)).failure().getCode());
	}

	@Test
	void attachmentsAndBinaryContent() throws Exception
	{
		byte[] pdf = { 37, 80, 68, 70, 0, 1, 2 };
		ConnectorFile file = new ConnectorFile("report.pdf", "application/pdf", pdf, "x");
		ConnectorResult result = connector.execute(call("CreateEntry", "{}", Map.of("sftp.file", "out", "sftp.content", "attachments"), List.of(file)));
		assertTrue(result.success(), String.valueOf(result));
		assertArrayEquals(pdf, Files.readAllBytes(root.resolve("data/out/report.pdf")));

		String encoded = Base64.getEncoder().encodeToString(pdf);
		connector.execute(call("CreateEntry", "{\"contentBase64\":\"" + encoded + "\"}", Map.of("sftp.file", "out/{correlationId}.bin")));
		assertArrayEquals(pdf, Files.readAllBytes(root.resolve("data/out/CIF-2026-0140001.bin")));
	}

	@Test
	void pathsNeverLeaveTheDirectory()
	{
		for (String value : new String[] { "..", "../../etc/passwd", "a/b", "x\u0000y" })
		{
			String body = MAPPER.createObjectNode().put("id", value).toString();
			ConnectorException refused = assertThrows(ConnectorException.class,
					() -> connector.execute(call("CreateEntry", body, Map.of("sftp.file", "out/{id}.txt"))), value);
			assertEquals("CIF-400", refused.getCode(), value);
		}
		for (String file : new String[] { "/etc/passwd", "../outside.txt", "out/../../x" })
		{
			assertEquals("CIF-400", assertThrows(ConnectorException.class,
					() -> connector.execute(call("CreateEntry", "{}", Map.of("sftp.file", file)))).getCode(), file);
		}
		assertEquals("CIF-400", assertThrows(ConnectorException.class,
				() -> connector.execute(call("CreateEntry", "{}", Map.of("sftp.file", "out/{missing}.txt")))).getCode());
		assertFalse(Files.exists(root.resolve("outside.txt")));
	}

	@Test
	void polledDirectory() throws Exception
	{
		old("order-1.xml", "<order id='1'/>");
		old("order-2.xml", "<order id='2'/>");
		old(".hidden.xml", "x");
		old("order-3.xml.part", "partial");
		Files.writeString(root.resolve("data/in/young.xml"), "still being written");
		old("big.xml", "x".repeat(2048));

		ConnectorCall poll = poll(Map.of("sftp.pattern", "*.xml", "sftp.maxFileSize", "1024"));
		ConnectorResult result = connector.execute(poll);
		assertTrue(result.success(), String.valueOf(result));
		JsonNode items = MAPPER.readTree(result.body());
		assertEquals(2, items.size(), items.toString());
		assertEquals("<order id='1'/>", items.get(0).path("content").asText());
		assertEquals("in/order-1.xml", items.get(0).path("path").asText());
		assertTrue(items.get(0).hasNonNull("lastUpdate"));
		assertTrue(Files.exists(root.resolve("data/in/error/big.xml")), "too large: error directory");
		assertTrue(Files.exists(root.resolve("data/in/young.xml")), "young file left for a later poll");

		connector.polled(poll, items.get(0).toString(), PontisConnector.ACCEPTED);
		connector.polled(poll, items.get(1).toString(), PontisConnector.REFUSED);
		assertTrue(Files.exists(root.resolve("data/in/archive/order-1.xml")));
		assertTrue(Files.exists(root.resolve("data/in/error/order-2.xml")));
		assertFalse(Files.exists(root.resolve("data/in/order-1.xml")));

		// same name delivered again: the archived copy is kept, the new one gets a time suffix
		old("order-1.xml", "<order id='1' v='2'/>");
		JsonNode again = MAPPER.readTree(connector.execute(poll).body());
		connector.polled(poll, again.get(0).toString(), PontisConnector.DUPLICATE);
		try (Stream<Path> archived = Files.list(root.resolve("data/in/archive")))
		{
			assertEquals(2, archived.count());
		}
		assertEquals(0, MAPPER.readTree(connector.execute(poll(Map.of("sftp.pattern", "*.xml", "sftp.minAge", "3600"))).body()).size());
	}

	@Test
	void hostKeyAuthenticationAndTest()
	{
		Map<String, String> other = settings();
		other.put("sftp.hostKey", "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
		ConnectorCall mismatch = new ConnectorCall("other_files", "c", "m", "GetEntryList", null, other, Set.of(), Map.of(), Map.of(), "{}", null,
				Duration.ofSeconds(5), null, null, List.of());
		ConnectorException refused = assertThrows(ConnectorException.class, () -> connector.execute(mismatch));
		assertEquals("CIF-502", refused.getCode());
		assertEquals("hostKey", refused.getReason());

		List<TestStep> steps = connector.test(call("Test", null, Map.of()));
		assertEquals(List.of("connect", "hostKey", "auth", "directory"), steps.stream().map(TestStep::name).toList());
		assertTrue(steps.stream().allMatch(step -> TestStep.OK.equals(step.status())), steps.toString());

		Map<String, String> wrong = settings();
		wrong.put("sftp.password", "wrong");
		List<TestStep> denied = connector.test(new ConnectorCall("wrong_files", "test", null, "Test", null, wrong, Set.of(), Map.of(), Map.of(), null,
				null, Duration.ofSeconds(5), null, null, List.of()));
		assertEquals("auth", denied.get(denied.size() - 1).name());
		assertEquals("CIF-401", denied.get(denied.size() - 1).code());
	}
}

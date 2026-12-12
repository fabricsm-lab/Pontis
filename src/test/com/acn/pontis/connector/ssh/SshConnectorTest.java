package com.acn.pontis.connector.ssh;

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
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.sshd.common.config.keys.KeyUtils;
import org.apache.sshd.common.config.keys.PublicKeyEntry;
import org.apache.sshd.common.config.keys.writer.openssh.OpenSSHKeyPairResourceWriter;
import org.apache.sshd.common.keyprovider.KeyPairProvider;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.keyprovider.SimpleGeneratorHostKeyProvider;
import org.apache.sshd.server.shell.ProcessShellCommandFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.PublicKey;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class SshConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private SshServer server;
	private SshConnector connector;
	private Path scripts;
	private Path work;
	private KeyPair clientKey;
	private PublicKey hostKey;

	@BeforeEach
	void start() throws Exception
	{
		work = Files.createTempDirectory("pontis-ssh");
		scripts = Files.createDirectories(work.resolve("scripts"));
		write("grant.sh", "user=$(printf '%s' \"$PONTIS_REQUEST\" | sed -n 's/.*\"user\":\"\\([^\"]*\\)\".*/\\1/p')\n"
				+ "printf '{\"granted\":\"%s\",\"cid\":\"%s\"}\\n' \"$user\" \"$PONTIS_CORRELATION_ID\"\n");
		write("echo.sh", "printf '%s' \"$PONTIS_REQUEST\"\n");
		write("hello.sh", "echo hello\n");
		write("fail.sh", "echo 'user u99 not found' >&2\nexit 1\n");
		write("big.sh", "head -c 5000 /dev/zero | tr '\\0' a\n");
		write("slow.sh", "sleep 5\n");
		write("both.sh", "echo sh\n");
		write("both.ps1", "Write-Output ps\n");

		clientKey = KeyUtils.generateKeyPair(KeyPairProvider.ECDSA_SHA2_NISTP256, 256);
		SimpleGeneratorHostKeyProvider keys = new SimpleGeneratorHostKeyProvider();
		keys.setAlgorithm(KeyUtils.EC_ALGORITHM);
		server = SshServer.setUpDefaultServer();
		server.setHost("127.0.0.1");
		server.setPort(0);
		server.setKeyPairProvider(keys);
		server.setPasswordAuthenticator((user, password, session) -> "pontis".equals(user) && "Ssh-Pw-1".equals(password));
		server.setPublickeyAuthenticator((user, key, session) -> "pontis".equals(user) && KeyUtils.compareKeys(key, clientKey.getPublic()));
		server.setCommandFactory(ProcessShellCommandFactory.INSTANCE);
		server.start();
		hostKey = keys.loadKeys(null).iterator().next().getPublic();

		connector = new SshConnector("1.0.1", scripts);
	}

	@AfterEach
	void stop() throws Exception
	{
		connector.close();
		server.stop(true);
	}

	private void write(String name, String text) throws Exception
	{
		Files.writeString(scripts.resolve(name), text, StandardCharsets.UTF_8);
	}

	private Map<String, String> settings(boolean key)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("ssh.host", "127.0.0.1");
		settings.put("ssh.port", String.valueOf(server.getPort()));
		settings.put("ssh.username", "pontis");
		settings.put("ssh.hostKey", HostKeyCheck.fingerprint(hostKey));
		if (key)
		{
			settings.put("ssh.authType", "key");
			settings.put("ssh.privateKey", privateKey());
		}
		else
		{
			settings.put("ssh.authType", "password");
			settings.put("ssh.password", "Ssh-Pw-1");
		}
		return settings;
	}

	private String privateKey()
	{
		try
		{
			ByteArrayOutputStream out = new ByteArrayOutputStream();
			OpenSSHKeyPairResourceWriter.INSTANCE.writePrivateKey(clientKey, "pontis", null, out);
			return out.toString(StandardCharsets.UTF_8);
		}
		catch (Exception e)
		{
			throw new IllegalStateException(e);
		}
	}

	private ConnectorCall call(Map<String, String> settings, String script, String body, Map<String, String> extra, Duration timeout)
	{
		Map<String, String> messageSettings = new LinkedHashMap<>(extra);
		if (script != null) messageSettings.put("script", script);
		return new ConnectorCall("srv_ops", "CIF-2026-0130001", "GRANT_ROLE", "CreateEntry", null, settings,
				Set.of("ssh.password", "ssh.privateKey", "ssh.passphrase"), messageSettings, Map.of(), body, "application/json", timeout, null, null);
	}

	private ConnectorCall call(String script, String body)
	{
		return call(settings(true), script, body, Map.of(), Duration.ofSeconds(10));
	}

	@Test
	void runsAnApprovedScriptWithTheRequest() throws Exception
	{
		ConnectorResult result = connector.execute(call("grant", "{\"user\":\"u17\",\"role\":\"dba\"}"));
		assertTrue(result.success(), String.valueOf(result));
		JsonNode answer = MAPPER.readTree(result.body());
		assertEquals("u17", answer.path("granted").asText());
		assertEquals("CIF-2026-0130001", answer.path("cid").asText());

		ConnectorResult text = connector.execute(call(settings(false), "hello", "{}", Map.of(), Duration.ofSeconds(10)));
		assertEquals("hello", MAPPER.readTree(text.body()).path("output").asText());
	}

	@Test
	void valuesOfTheRequestAreNeverExecuted() throws Exception
	{
		Path marker = work.resolve("injected");
		String hostile = "$(touch " + marker + ") `touch " + marker + "` '; touch " + marker + "; ' \nPONTIS_REQUEST_END\ntouch " + marker;
		String body = MAPPER.createObjectNode().put("value", hostile).toString();
		ConnectorResult result = connector.execute(call("echo", body));
		assertTrue(result.success());
		assertEquals(hostile, MAPPER.readTree(result.body()).path("value").asText());
		assertFalse(Files.exists(marker), "a value of the request was executed");
	}

	@Test
	void exitCodesAndLimits()
	{
		ConnectorResult failed = connector.execute(call(settings(true), "fail", "{}", Map.of("ssh.exitCodes", "1:CIF-404"), Duration.ofSeconds(10)));
		assertFalse(failed.success());
		assertEquals("CIF-404", failed.failure().getCode());
		assertTrue(failed.failure().getMessage().contains("user u99 not found"));
		assertEquals(404, failed.status());

		ConnectorResult other = connector.execute(call("fail", "{}"));
		assertEquals("CIF-502", other.failure().getCode());
		assertFalse(other.failure().isRetryable());

		ConnectorException big = assertThrows(ConnectorException.class,
				() -> connector.execute(call(settings(true), "big", "{}", Map.of("ssh.maxOutput", "1024"), Duration.ofSeconds(10))));
		assertEquals("CIF-413", big.getCode());

		ConnectorException slow = assertThrows(ConnectorException.class,
				() -> connector.execute(call(settings(true), "slow", "{}", Map.of(), Duration.ofSeconds(2))));
		assertEquals("CIF-504", slow.getCode());
		assertFalse(slow.isRetryable(), "the script may have done its work");
	}

	@Test
	void onlyApprovedScripts()
	{
		for (String id : new String[] { null, "../grant", "unknown", "both", "a/b" })
		{
			ConnectorException refused = assertThrows(ConnectorException.class, () -> connector.execute(call(id, "{}")), String.valueOf(id));
			assertEquals("CIF-400", refused.getCode(), String.valueOf(id));
		}
		Map<String, String> powershell = settings(true);
		powershell.put("ssh.shell", "powershell");
		assertEquals("CIF-400", assertThrows(ConnectorException.class,
				() -> connector.execute(call(powershell, "grant", "{}", Map.of(), Duration.ofSeconds(5)))).getCode());
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call("grant", "not json"))).getCode());
	}

	@Test
	void hostKeyAndAuthentication()
	{
		Map<String, String> line = settings(true);
		line.put("ssh.hostKey", PublicKeyEntry.toString(hostKey));
		assertTrue(connector.execute(call(line, "hello", "{}", Map.of(), Duration.ofSeconds(10))).success());

		Map<String, String> other = settings(true);
		other.put("ssh.hostKey", "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
		ConnectorException mismatch = assertThrows(ConnectorException.class,
				() -> connector.execute(call(other, "hello", "{}", Map.of(), Duration.ofSeconds(10))));
		assertEquals("CIF-502", mismatch.getCode());
		assertEquals("hostKey", mismatch.getReason());
		assertFalse(mismatch.isRetryable());

		Map<String, String> wrong = settings(false);
		wrong.put("ssh.password", "wrong");
		ConnectorException refused = assertThrows(ConnectorException.class,
				() -> connector.execute(call(wrong, "hello", "{}", Map.of(), Duration.ofSeconds(10))));
		assertEquals("CIF-401", refused.getCode());
		assertFalse(refused.getMessage().contains("wrong"));

		Map<String, String> closed = settings(true);
		closed.put("ssh.port", "1");
		ConnectorException down = assertThrows(ConnectorException.class,
				() -> connector.execute(call(closed, "hello", "{}", Map.of(), Duration.ofSeconds(5))));
		assertEquals("CIF-503", down.getCode());
		assertTrue(down.isRetryable(), "the script did not start");
	}

	@Test
	void connectivityTest()
	{
		List<TestStep> steps = connector.test(call(settings(true), null, null, Map.of(), Duration.ofSeconds(10)));
		assertEquals(List.of("connect", "hostKey", "auth"), steps.stream().map(TestStep::name).toList());
		assertTrue(steps.stream().allMatch(step -> TestStep.OK.equals(step.status())), steps.toString());

		Map<String, String> other = settings(true);
		other.put("ssh.hostKey", "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
		List<TestStep> refused = connector.test(call(other, null, null, Map.of(), Duration.ofSeconds(10)));
		assertEquals("hostKey", refused.get(refused.size() - 1).name());
		assertEquals(TestStep.FAILED, refused.get(refused.size() - 1).status());
	}

	@Test
	void powershellInput()
	{
		String command = SshConnector.command("pwsh");
		assertTrue(command.startsWith("pwsh -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -EncodedCommand "));
		String encoded = command.substring(command.lastIndexOf(' ') + 1);
		assertEquals(SshConnector.POWERSHELL_BOOTSTRAP, new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_16LE));

		ScriptCatalog.Script script = new ScriptCatalog.Script("grant", ScriptCatalog.Family.POWERSHELL, "Write-Output $PontisRequest");
		String input = SshConnector.input(script, SshConnector.request("{\n \"user\": \"u'17\"\n}"), "CIF-2026-0130001");
		assertEquals("$PontisRequest = @'\n{\"user\":\"u'17\"}\n'@\n$PontisCorrelationId = 'CIF-2026-0130001'\nWrite-Output $PontisRequest\n", input);
		assertTrue(SshConnector.input(script, "{}", "x'; evil").contains("$PontisCorrelationId = ''"));
	}
}

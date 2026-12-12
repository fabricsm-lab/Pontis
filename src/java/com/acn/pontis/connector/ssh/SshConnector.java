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
import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.sshd.client.SshClient;
import org.apache.sshd.client.channel.ChannelExec;
import org.apache.sshd.client.channel.ClientChannelEvent;
import org.apache.sshd.client.future.AuthFuture;
import org.apache.sshd.client.future.ConnectFuture;
import org.apache.sshd.client.session.ClientSession;
import org.apache.sshd.common.AttributeRepository;
import org.apache.sshd.common.NamedResource;
import org.apache.sshd.common.config.keys.FilePasswordProvider;
import org.apache.sshd.common.util.security.SecurityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Connector <code>ssh</code> (feature <code>pontis-ssh</code>, D-120): runs an approved script of the node on the host
 * of the connector instance, over SSH (Apache MINA SSHD, the library of the Karaf console).
 * <ul>
 * <li>The message setting <code>script</code> names a script of the local catalog ({@link ScriptCatalog}); CIF never
 * sends a command.</li>
 * <li>The request (the JSON rendered by OUT) reaches the script as the variable <code>PONTIS_REQUEST</code> (POSIX) or
 * <code>$PontisRequest</code> (PowerShell), set by a quoted here-document before the script text; the whole text goes
 * through the standard input of a fixed interpreter command, so no value of the message is on a command line.</li>
 * <li>Exit code 0: the standard output is the answer (JSON as is, any other text as <code>{"output": ...}</code>).
 * Another exit code: fault CIF-502, or the code mapped by <code>ssh.exitCodes</code>.</li>
 * <li>The host key must match <code>ssh.hostKey</code>; authentication by private key or password from the local
 * store.</li>
 * <li>Retry: only when the script did not start (connection refused or lost before the command, CIF-503). A timeout or
 * a lost connection while the script runs is not retried (CIF-504): the script may have done its work.</li>
 * </ul>
 */
public class SshConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "ssh";
	static final String HOST = "ssh.host";
	static final String PORT = "ssh.port";
	static final String USERNAME = "ssh.username";
	static final String AUTH_TYPE = "ssh.authType";
	static final String PRIVATE_KEY = "ssh.privateKey";
	static final String PASSPHRASE = "ssh.passphrase";
	static final String PASSWORD = "ssh.password";
	static final String HOST_KEY = "ssh.hostKey";
	static final String SHELL = "ssh.shell";
	static final String SCRIPT = "script";
	static final String MAX_OUTPUT = "ssh.maxOutput";
	static final String EXIT_CODES = "ssh.exitCodes";

	private static final Logger log = LoggerFactory.getLogger(SshConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern CORRELATION = Pattern.compile("[A-Za-z0-9._:-]{1,64}");
	private static final int MAX_ERROR = 4096;

	/** Bootstrap of PowerShell: reads the script from the standard input as UTF-8 and runs it. */
	static final String POWERSHELL_BOOTSTRAP = "$ErrorActionPreference = 'Stop'; "
			+ "try { [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding $false } catch { }; "
			+ "$in = [Console]::OpenStandardInput(); $buffer = New-Object System.IO.MemoryStream; $in.CopyTo($buffer); "
			+ "$text = [System.Text.Encoding]::UTF8.GetString($buffer.ToArray()); "
			+ "try { & ([ScriptBlock]::Create($text)) } catch { [Console]::Error.WriteLine($_.Exception.Message); exit 1 }; exit 0";

	private final ConnectorDescriptor descriptor;
	private final ScriptCatalog catalog;
	private final SshClient client;

	/**
	 * Create the connector and start its SSH client.
	 *
	 * @param version version of the connector bundle
	 * @param scripts directory of the approved scripts
	 */
	public SshConnector(String version, Path scripts)
	{
		this.descriptor = descriptor(version);
		this.catalog = new ScriptCatalog(scripts);
		this.client = SshClient.setUpDefaultClient();
		this.client.setServerKeyVerifier(new HostKeyCheck());
		this.client.start();
	}

	@Override
	public ConnectorDescriptor descriptor()
	{
		return descriptor;
	}

	/**
	 * Get the catalog of the approved scripts.
	 *
	 * @return catalog
	 */
	public ScriptCatalog catalog()
	{
		return catalog;
	}

	@Override
	public ConnectorResult execute(ConnectorCall call)
	{
		ScriptCatalog.Script script = catalog.get(call.messageSetting(SCRIPT, null));
		String shell = shell(call, script);
		String request = request(call.body());
		int maxOutput = number(call.messageSetting(MAX_OUTPUT, null), MAX_OUTPUT, 1048576, 1024, 16 * 1048576);
		Map<Integer, String> exitCodes = exitCodes(call.messageSetting(EXIT_CODES, null));

		long start = System.nanoTime();
		long deadline = start + call.timeout().toNanos();
		try (ClientSession session = open(call, deadline))
		{
			Bounded out = new Bounded(maxOutput);
			Bounded err = new Bounded(MAX_ERROR);
			int exit;
			try (ChannelExec channel = session.createExecChannel(command(shell)))
			{
				channel.setOut(out);
				channel.setErr(err);
				if (!channel.open().verify(remaining(deadline)).isOpened())
				{
					throw unavailable("command channel not opened", null);
				}
				// from here the script may run: no retry
				try (OutputStream in = channel.getInvertedIn())
				{
					in.write(input(script, request, call.correlationId()).getBytes(StandardCharsets.UTF_8));
				}
				Set<ClientChannelEvent> events = channel.waitFor(EnumSet.of(ClientChannelEvent.CLOSED, ClientChannelEvent.EXIT_STATUS),
						Math.max(1, remaining(deadline)));
				if (events.contains(ClientChannelEvent.TIMEOUT))
				{
					throw new ConnectorException("CIF-504", "timeout", "script " + script.id() + " did not end within the timeout (not retried)", false);
				}
				if (out.overflow)
				{
					throw new ConnectorException("CIF-413", "output", "script " + script.id() + " wrote more than " + maxOutput + " bytes (" + MAX_OUTPUT + ")", false);
				}
				Integer status = channel.getExitStatus();
				if (status == null)
				{
					throw new ConnectorException("CIF-504", "connection", "connection lost while script " + script.id() + " was running (not retried)", false);
				}
				exit = status;
			}
			log.info("{} {} script {} on {}: exit {} in {} ms", call.interfaceId(), call.correlationId(), script.id(), call.setting(HOST, ""), exit,
					(System.nanoTime() - start) / 1000000);
			return result(script, exit, out.text(), err.text(), exitCodes);
		}
		catch (IOException e)
		{
			throw new ConnectorException("CIF-504", "connection", "connection failed while script " + script.id() + " was running (not retried): "
					+ e.getClass().getSimpleName(), false);
		}
	}

	/**
	 * Connectivity test: <code>connect</code> (TCP and SSH handshake), <code>hostKey</code> (key of the host against
	 * <code>ssh.hostKey</code>), <code>auth</code> (login); no command is run.
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		long deadline = System.nanoTime() + call.timeout().toNanos();
		long start = System.nanoTime();
		ClientSession session = null;
		try
		{
			session = connect(call, deadline);
			steps.add(TestStep.ok("connect", start, call.setting(HOST, "") + ":" + port(call)));
			start = System.nanoTime();
			handshake(session, deadline);
			steps.add(TestStep.ok("hostKey", start, null));
			start = System.nanoTime();
			authenticate(call, session, deadline);
			steps.add(TestStep.ok("auth", start, session.getServerVersion()));
		}
		catch (ConnectorException e)
		{
			String step = steps.isEmpty() ? "connect" : steps.size() == 1 ? "hostKey" : "auth";
			steps.add(TestStep.failed(step, start, e));
		}
		finally
		{
			close(session);
		}
		return steps;
	}

	/**
	 * Stop the SSH client (bundle stopped).
	 */
	public void close()
	{
		client.stop();
	}

	private ClientSession open(ConnectorCall call, long deadline)
	{
		ClientSession session = connect(call, deadline);
		try
		{
			handshake(session, deadline);
			authenticate(call, session, deadline);
			return session;
		}
		catch (RuntimeException e)
		{
			close(session);
			throw e;
		}
	}

	private ClientSession connect(ConnectorCall call, long deadline)
	{
		String host = call.setting(HOST, null);
		String username = call.setting(USERNAME, null);
		if (host == null || host.trim().isEmpty()) throw config(HOST + " is missing");
		if (username == null || username.trim().isEmpty()) throw config(USERNAME + " is missing");
		String hostKey = call.setting(HOST_KEY, null);
		if (hostKey == null || hostKey.trim().isEmpty()) throw config(HOST_KEY + " is missing (fingerprint SHA256:... or public key of the host)");
		try
		{
			AttributeRepository context = AttributeRepository.ofKeyValuePair(HostKeyCheck.EXPECTED, new HostKeyCheck.Expected(hostKey));
			ConnectFuture future = client.connect(username.trim(), host.trim(), port(call), context);
			if (!future.await(remaining(deadline))) throw unavailable("no connection to " + host + " within the timeout", null);
			if (!future.isConnected()) throw unavailable("connection to " + host + " refused", future.getException());
			return future.getSession();
		}
		catch (IOException e)
		{
			throw unavailable("no connection to " + host, e);
		}
	}

	/**
	 * Wait for the key exchange: the host key is checked there.
	 */
	private static void handshake(ClientSession session, long deadline)
	{
		Set<ClientSession.ClientSessionEvent> events = session.waitFor(
				EnumSet.of(ClientSession.ClientSessionEvent.WAIT_AUTH, ClientSession.ClientSessionEvent.CLOSED), remaining(deadline));
		AttributeRepository context = session.getConnectionContext();
		HostKeyCheck.Expected expected = context != null ? context.getAttribute(HostKeyCheck.EXPECTED) : null;
		String seen = expected != null ? expected.refused() : null;
		if (seen != null)
		{
			throw new ConnectorException("CIF-502", "hostKey", "host key of the server (" + seen + ") does not match " + HOST_KEY, false);
		}
		if (events.contains(ClientSession.ClientSessionEvent.TIMEOUT)) throw unavailable("SSH handshake not done within the timeout", null);
		if (events.contains(ClientSession.ClientSessionEvent.CLOSED)) throw unavailable("SSH handshake failed", null);
	}

	private static void authenticate(ConnectorCall call, ClientSession session, long deadline)
	{
		String type = call.setting(AUTH_TYPE, "key").trim().toLowerCase(Locale.ROOT);
		if ("password".equals(type))
		{
			String password = call.setting(PASSWORD, null);
			if (password == null) throw new ConnectorException("CIF-424", "secrets", PASSWORD + " is not set on this node", false);
			session.addPasswordIdentity(password);
		}
		else if ("key".equals(type))
		{
			for (KeyPair key : keys(call))
			{
				session.addPublicKeyIdentity(key);
			}
		}
		else
		{
			throw config(AUTH_TYPE + " must be key or password");
		}
		try
		{
			AuthFuture future = session.auth();
			if (!future.await(remaining(deadline))) throw unavailable("authentication not done within the timeout", null);
			if (!future.isSuccess())
			{
				throw new ConnectorException("CIF-401", "auth", "authentication of " + call.setting(USERNAME, "") + " refused by the host", false);
			}
		}
		catch (IOException e)
		{
			throw unavailable("authentication failed", e);
		}
	}

	private static Iterable<KeyPair> keys(ConnectorCall call)
	{
		String key = call.setting(PRIVATE_KEY, null);
		if (key == null) throw new ConnectorException("CIF-424", "secrets", PRIVATE_KEY + " is not set on this node", false);
		// a key set on one line (acn:secret-set) keeps its line breaks as \n
		String text = key.contains("\n") ? key : key.replace("\\n", "\n");
		String passphrase = call.setting(PASSPHRASE, null);
		try (InputStream in = new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)))
		{
			Iterable<KeyPair> keys = SecurityUtils.loadKeyPairIdentities(null, NamedResource.ofName(PRIVATE_KEY), in,
					passphrase != null ? FilePasswordProvider.of(passphrase) : FilePasswordProvider.EMPTY);
			if (keys == null || !keys.iterator().hasNext()) throw config(PRIVATE_KEY + " holds no private key");
			return keys;
		}
		catch (IOException | GeneralSecurityException | RuntimeException e)
		{
			if (e instanceof ConnectorException) throw (ConnectorException) e;
			throw config(PRIVATE_KEY + " cannot be read (OpenSSH or PEM private key, " + PASSPHRASE + " when encrypted)");
		}
	}

	/**
	 * Interpreter command: fixed text, never a value of the message.
	 */
	static String command(String shell)
	{
		switch (shell)
		{
			case "bash":
				return "bash -s";
			case "sh":
				return "sh -s";
			case "powershell":
			case "pwsh":
				return shell + " -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -EncodedCommand "
						+ Base64.getEncoder().encodeToString(POWERSHELL_BOOTSTRAP.getBytes(StandardCharsets.UTF_16LE));
			default:
				throw config(SHELL + " must be bash, sh, powershell or pwsh");
		}
	}

	/**
	 * Text sent to the interpreter: the request in a quoted here-document (JSON on one line: it can never be the end
	 * marker), the correlation ID, then the script.
	 */
	static String input(ScriptCatalog.Script script, String request, String correlationId)
	{
		String id = correlationId != null && CORRELATION.matcher(correlationId).matches() ? correlationId : "";
		StringBuilder text = new StringBuilder(script.text().length() + request.length() + 200);
		if (script.family() == ScriptCatalog.Family.POWERSHELL)
		{
			text.append("$PontisRequest = @'\n").append(request).append("\n'@\n");
			text.append("$PontisCorrelationId = '").append(id).append("'\n");
		}
		else
		{
			text.append("PONTIS_REQUEST=$(cat <<'PONTIS_REQUEST_END'\n").append(request).append("\nPONTIS_REQUEST_END\n)\n");
			text.append("PONTIS_CORRELATION_ID='").append(id).append("'\n");
			text.append("export PONTIS_REQUEST PONTIS_CORRELATION_ID\n");
		}
		return text.append(script.text()).append('\n').toString();
	}

	private static String shell(ConnectorCall call, ScriptCatalog.Script script)
	{
		String shell = call.setting(SHELL, null);
		if (shell == null || shell.trim().isEmpty()) return script.family() == ScriptCatalog.Family.POWERSHELL ? "powershell" : "bash";
		String value = shell.trim().toLowerCase(Locale.ROOT);
		boolean powershell = "powershell".equals(value) || "pwsh".equals(value);
		if (powershell != (script.family() == ScriptCatalog.Family.POWERSHELL))
		{
			throw config("script " + script.id() + " is not a " + value + " script (" + SHELL + ")");
		}
		command(value);
		return value;
	}

	/**
	 * The request as JSON on one line (rewritten by Jackson: no raw line break).
	 */
	static String request(String body)
	{
		if (body == null || body.trim().isEmpty()) return "{}";
		try
		{
			return MAPPER.readTree(body).toString();
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-400", "parameters", "the request of an ssh message must be JSON", false);
		}
	}

	static ConnectorResult result(ScriptCatalog.Script script, int exit, String out, String err, Map<Integer, String> exitCodes)
	{
		JsonNode output = output(out);
		if (exit == 0) return ConnectorResult.ok(200, Map.of(), output.toString(), "application/json");

		String code = exitCodes.getOrDefault(exit, "CIF-502");
		ObjectNode body = MAPPER.createObjectNode();
		body.put("exitCode", exit);
		body.set("output", output);
		body.put("error", err);
		String first = err.trim().isEmpty() ? "" : ": " + err.trim().split("\n")[0];
		if (first.length() > 200) first = first.substring(0, 200) + "...";
		int status = Integer.parseInt(code.substring(4));
		return ConnectorResult.fault(status, Map.of(), body.toString(), "application/json",
				new ConnectorException(code, "script", "script " + script.id() + " ended with exit code " + exit + first, false));
	}

	private static JsonNode output(String out)
	{
		String text = out.trim();
		if (text.startsWith("{") || text.startsWith("["))
		{
			try
			{
				return MAPPER.readTree(text);
			}
			catch (JsonProcessingException e)
			{
				// not JSON: kept as text
			}
		}
		ObjectNode node = MAPPER.createObjectNode();
		node.put("output", out.endsWith("\n") ? out.substring(0, out.length() - 1) : out);
		return node;
	}

	/**
	 * Parse <code>ssh.exitCodes</code>, e.g. <code>1:CIF-404, 2:CIF-409</code>.
	 */
	static Map<Integer, String> exitCodes(String value)
	{
		Map<Integer, String> codes = new LinkedHashMap<>();
		if (value == null || value.trim().isEmpty()) return codes;
		for (String item : value.trim().split("\\s*,\\s*"))
		{
			String[] parts = item.split("\\s*:\\s*");
			if (parts.length != 2 || !parts[1].matches("CIF-[45]\\d\\d")) throw config(EXIT_CODES + ": '" + item + "' is not exit:CIF-nnn");
			codes.put(number(parts[0], EXIT_CODES, 0, 1, 255), parts[1]);
		}
		return codes;
	}

	private static int port(ConnectorCall call)
	{
		return number(call.setting(PORT, null), PORT, 22, 1, 65535);
	}

	private static int number(String value, String name, int defaultValue, int min, int max)
	{
		if (value == null || value.trim().isEmpty()) return defaultValue;
		try
		{
			int number = Integer.parseInt(value.trim());
			if (number < min || number > max) throw config(name + " must be between " + min + " and " + max);
			return number;
		}
		catch (NumberFormatException e)
		{
			throw config(name + " is not a number");
		}
	}

	private static long remaining(long deadline)
	{
		return Math.max(1, (deadline - System.nanoTime()) / 1000000);
	}

	private static void close(ClientSession session)
	{
		if (session == null) return;
		try
		{
			session.close();
		}
		catch (IOException e)
		{
			// closed anyway
		}
	}

	private static ConnectorException unavailable(String message, Throwable cause)
	{
		String detail = cause != null ? " (" + cause.getClass().getSimpleName() + ")" : "";
		return new ConnectorException("CIF-503", "connection", message + detail, true, null, null);
	}

	private static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	/**
	 * Output kept up to a limit; beyond, the rest is dropped and the overflow noted.
	 */
	private static final class Bounded extends OutputStream
	{
		private final int limit;
		private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
		private volatile boolean overflow;

		private Bounded(int limit)
		{
			this.limit = limit;
		}

		@Override
		public synchronized void write(int b)
		{
			if (buffer.size() < limit) buffer.write(b);
			else overflow = true;
		}

		@Override
		public synchronized void write(byte[] bytes, int offset, int length)
		{
			int room = limit - buffer.size();
			if (length > room) overflow = true;
			buffer.write(bytes, offset, Math.max(0, Math.min(room, length)));
		}

		private synchronized String text()
		{
			return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
		}
	}

	private static ConnectorDescriptor descriptor(String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		properties.add(instance(HOST, "Host", PropertyDescriptor.Type.STRING, true, null, null, true, order += 10, "Host name or address"));
		properties.add(instance(PORT, "Port", PropertyDescriptor.Type.INTEGER, false, "22", null, true, order += 10, "SSH port"));
		properties.add(instance(USERNAME, "User", PropertyDescriptor.Type.STRING, true, null, null, true, order += 10, "SSH user"));
		properties.add(instance(AUTH_TYPE, "Authentication", PropertyDescriptor.Type.CHOICE, true, "key", List.of("key", "password"), false,
				order += 10, "Private key or password"));
		properties.add(instance(PRIVATE_KEY, "Private key", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"OpenSSH or PEM private key (key authentication)"));
		properties.add(instance(PASSPHRASE, "Key passphrase", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"Passphrase of an encrypted private key"));
		properties.add(instance(PASSWORD, "Password", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"Password (password authentication)"));
		properties.add(instance(HOST_KEY, "Host key", PropertyDescriptor.Type.STRING, true, null, null, true, order += 10,
				"Fingerprint SHA256:... or public key line of the host; a host with another key is refused"));
		properties.add(instance(SHELL, "Shell", PropertyDescriptor.Type.CHOICE, false, null, List.of("bash", "sh", "powershell", "pwsh"), false,
				order += 10, "Interpreter; default bash for .sh scripts, powershell for .ps1 scripts"));
		properties.add(message(SCRIPT, "Script", PropertyDescriptor.Type.STRING, null, order += 10,
				"Id of an approved script of the node (etc/pontis/scripts/<id>.sh or .ps1)"));
		properties.add(message(MAX_OUTPUT, "Maximum output", PropertyDescriptor.Type.INTEGER, "1048576", order += 10,
				"Bytes of standard output; beyond: FAILED CIF-413"));
		properties.add(message(EXIT_CODES, "Exit codes", PropertyDescriptor.Type.STRING, null, order += 10,
				"CIF code of an exit code, e.g. 1:CIF-404,2:CIF-409; other non-zero codes: CIF-502"));
		return new ConnectorDescriptor(NAME, "SSH (approved scripts)", version, ConnectorDescriptor.Directions.OUTBOUND, "pontis-ssh",
				"Approved Bash and PowerShell scripts of the node, run on remote hosts over SSH", properties);
	}

	private static PropertyDescriptor instance(String name, String label, PropertyDescriptor.Type type, boolean mandatory, String defaultValue,
			List<String> choices, boolean environmentSpecific, int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL,
				PropertyDescriptor.Direction.OUTBOUND, mandatory, defaultValue, choices, null, environmentSpecific, order, description);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue, int order,
			String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL,
				PropertyDescriptor.Direction.OUTBOUND, false, defaultValue, null, null, false, order, description);
	}
}

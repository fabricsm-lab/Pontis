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
import com.acn.pontis.api.connector.ConnectorDescriptor;
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.PropertyDescriptor;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.sshd.client.session.ClientSession;
import org.apache.sshd.sftp.client.SftpClient;
import org.apache.sshd.sftp.client.SftpClientFactory;
import org.apache.sshd.sftp.common.SftpConstants;
import org.apache.sshd.sftp.common.SftpException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Connector <code>sftp</code> (feature <code>pontis-sftp</code>, D-121): files on an SFTP server, outbound and
 * inbound, with Apache MINA SSHD (the library of the Karaf console).
 * <ul>
 * <li>Outbound: CreateEntry writes a file (the OUT body, or the files of the envelope with <code>sftp.content =
 * attachments</code>) under a temporary name, then renames it; UpdateEntry overwrites; GetEntry reads a file;
 * GetEntryList lists a directory; DeleteEntry deletes a file. The path is <code>sftp.file</code> of the message, with
 * <code>{name}</code> placeholders from the request, under <code>sftp.directory</code> of the instance: no value can
 * leave that directory.</li>
 * <li>Inbound: an inbound asynchronous message with <code>poll.interval</code> and <code>poll.path</code> (directory) is
 * read by the poll service; each file older than <code>sftp.minAge</code> is delivered as that message, then moved to
 * <code>sftp.archiveDir</code> (delivered or duplicate) or <code>sftp.errorDir</code> (refused); a transient failure
 * leaves it for the next poll.</li>
 * </ul>
 */
public class SftpConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "sftp";
	static final String HOST = "sftp.host";
	static final String PORT = "sftp.port";
	static final String USERNAME = "sftp.username";
	static final String AUTH_TYPE = "sftp.authType";
	static final String PRIVATE_KEY = "sftp.privateKey";
	static final String PASSPHRASE = "sftp.passphrase";
	static final String PASSWORD = "sftp.password";
	static final String HOST_KEY = "sftp.hostKey";
	static final String DIRECTORY = "sftp.directory";
	static final String FILE = "sftp.file";
	static final String CONTENT = "sftp.content";
	static final String ENCODING = "sftp.encoding";
	static final String MAX_FILE_SIZE = "sftp.maxFileSize";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";
	static final String PATTERN = "sftp.pattern";
	static final String MIN_AGE = "sftp.minAge";
	static final String MAX_FILES = "sftp.maxFiles";
	static final String ARCHIVE_DIR = "sftp.archiveDir";
	static final String ERROR_DIR = "sftp.errorDir";

	private static final Logger log = LoggerFactory.getLogger(SftpConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_.]*)\\}");
	private static final Pattern SAFE_NAME = Pattern.compile("[^/\\\\\\x00-\\x1f\\x7f]+");
	private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS").withZone(ZoneOffset.UTC);
	private static final String PART = ".part";

	private final ConnectorDescriptor descriptor;
	private final SftpSessions sessions = new SftpSessions();

	/**
	 * Create the connector.
	 *
	 * @param version version of the connector bundle
	 */
	public SftpConnector(String version)
	{
		this.descriptor = descriptor(version);
	}

	@Override
	public ConnectorDescriptor descriptor()
	{
		return descriptor;
	}

	@Override
	public ConnectorResult execute(ConnectorCall call)
	{
		long deadline = System.nanoTime() + call.timeout().toNanos();
		String type = call.messageType() != null ? call.messageType() : "";
		boolean poll = "GetEntryList".equals(type) && call.messageSetting(POLL_PATH, null) != null;
		boolean write = "CreateEntry".equals(type) || "UpdateEntry".equals(type);
		ClientSession session = sessions.get(call, deadline);
		try (SftpClient sftp = SftpClientFactory.instance().createSftpClient(session))
		{
			switch (type)
			{
				case "CreateEntry":
				case "UpdateEntry":
					return write(call, sftp, "UpdateEntry".equals(type));
				case "GetEntry":
					return read(call, sftp);
				case "GetEntryList":
					return poll ? poll(call, sftp) : list(call, sftp);
				case "DeleteEntry":
					return delete(call, sftp);
				default:
					throw config("message type " + type + " not supported by sftp");
			}
		}
		catch (SftpException e)
		{
			throw failure(call, e);
		}
		catch (IOException e)
		{
			sessions.invalidate(call.interfaceId());
			// a write goes through a temporary name: running it again is safe
			throw new ConnectorException("CIF-503", "connection", "SFTP connection failed" + (write ? " while writing" : "") + " ("
					+ e.getClass().getSimpleName() + ")", true, null, null);
		}
	}

	/**
	 * Move a polled file to its archive (delivered, duplicate, outdated) or error directory (refused).
	 */
	@Override
	public void polled(ConnectorCall call, String item, String outcome)
	{
		String path;
		try
		{
			path = MAPPER.readTree(item).path("path").asText(null);
		}
		catch (JsonProcessingException e)
		{
			return;
		}
		if (path == null) return;
		String base = base(call);
		String directory = directory(call);
		boolean refused = PontisConnector.REFUSED.equals(outcome);
		String target = target(call, directory, refused);
		long deadline = System.nanoTime() + call.timeout().toNanos();
		ClientSession session = sessions.get(call, deadline);
		try (SftpClient sftp = SftpClientFactory.instance().createSftpClient(session))
		{
			move(sftp, join(base, path), join(base, target), name(path));
			log.info("{} {}: file {} moved to {} ({})", call.interfaceId(), call.messageId(), name(path), target, outcome);
		}
		catch (IOException e)
		{
			sessions.invalidate(call.interfaceId());
			throw new ConnectorException("CIF-503", "connection", "file " + name(path) + " not moved to " + target + " (" + e.getClass().getSimpleName() + ")",
					true, null, null);
		}
	}

	/**
	 * Connectivity test: <code>connect</code>, <code>hostKey</code>, <code>auth</code>, <code>directory</code> (the
	 * directory of the instance exists and can be listed).
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		long deadline = System.nanoTime() + call.timeout().toNanos();
		long[] start = { System.nanoTime() };
		ClientSession session = null;
		try
		{
			session = sessions.open(call, deadline, step ->
			{
				String detail = "connect".equals(step) ? call.setting(HOST, "") + ":" + SftpSessions.port(call) : null;
				steps.add(TestStep.ok(step, start[0], detail));
				start[0] = System.nanoTime();
			});
			String base = base(call);
			try (SftpClient sftp = SftpClientFactory.instance().createSftpClient(session))
			{
				SftpClient.Attributes attributes = sftp.stat(base);
				if (!attributes.isDirectory()) throw config(DIRECTORY + " " + base + " is not a directory");
				int count = 0;
				for (SftpClient.DirEntry ignored : sftp.readDir(base))
				{
					count++;
				}
				steps.add(TestStep.ok("directory", start[0], base + " (" + count + " entries)"));
			}
			catch (SftpException e)
			{
				steps.add(TestStep.failed("directory", start[0], failure(call, e)));
			}
			catch (IOException e)
			{
				steps.add(TestStep.failed("directory", start[0], SftpSessions.unavailable("SFTP subsystem not available", e)));
			}
		}
		catch (ConnectorException e)
		{
			String[] names = { "connect", "hostKey", "auth", "directory" };
			steps.add(TestStep.failed(names[Math.min(steps.size(), 3)], start[0], e));
		}
		finally
		{
			SftpSessions.closeQuietly(session);
		}
		return steps;
	}

	/**
	 * Close the sessions (bundle stopped).
	 */
	public void close()
	{
		sessions.close();
	}

	private ConnectorResult write(ConnectorCall call, SftpClient sftp, boolean overwrite) throws IOException
	{
		String base = base(call);
		JsonNode request = request(call.body());
		int maxSize = maxFileSize(call);
		List<String[]> written = new ArrayList<>();
		if ("attachments".equalsIgnoreCase(call.messageSetting(CONTENT, "body")))
		{
			if (call.files().isEmpty()) throw new ConnectorException("CIF-400", "content", "the message has no files to write", false);
			String directory = path(call.messageSetting(FILE, "."), request, call);
			for (ConnectorFile file : call.files())
			{
				String name = file.name();
				if (name == null || !SAFE_NAME.matcher(name).matches() || ".".equals(name) || "..".equals(name))
				{
					throw new ConnectorException("CIF-400", "content", "file name not allowed", false);
				}
				written.add(put(sftp, join(base, join(directory, name)), file.content(), overwrite, maxSize));
			}
		}
		else
		{
			String file = call.messageSetting(FILE, null);
			if (file == null) throw config("message " + call.messageId() + " has no " + FILE);
			written.add(put(sftp, join(base, path(file, request, call)), content(call.body(), request), overwrite, maxSize));
		}
		ArrayNode files = MAPPER.createArrayNode();
		for (String[] entry : written)
		{
			files.addObject().put("path", relative(base, entry[0])).put("size", Long.parseLong(entry[1]));
		}
		log.info("{} {}: {} file(s) written", call.interfaceId(), call.correlationId(), written.size());
		return json(files.size() == 1 ? files.get(0) : MAPPER.createObjectNode().set("files", files));
	}

	/**
	 * Write a file under a temporary name, then rename it: a reader never sees a partial file.
	 */
	private static String[] put(SftpClient sftp, String target, byte[] content, boolean overwrite, int maxSize) throws IOException
	{
		if (content.length > maxSize) throw new ConnectorException("CIF-413", "content", "file larger than " + maxSize + " bytes (" + MAX_FILE_SIZE + ")", false);
		if (!overwrite && exists(sftp, target)) throw new ConnectorException("CIF-409", "file", "file " + name(target) + " already exists", false);
		String temporary = target + PART;
		try (OutputStream out = sftp.write(temporary, SftpClient.OpenMode.Write, SftpClient.OpenMode.Create, SftpClient.OpenMode.Truncate))
		{
			out.write(content);
		}
		if (overwrite && exists(sftp, target)) sftp.remove(target);
		sftp.rename(temporary, target);
		return new String[] { target, String.valueOf(content.length) };
	}

	private ConnectorResult read(ConnectorCall call, SftpClient sftp) throws IOException
	{
		String base = base(call);
		String file = call.messageSetting(FILE, null);
		if (file == null) throw config("message " + call.messageId() + " has no " + FILE);
		String path = join(base, path(file, request(call.body()), call));
		SftpClient.Attributes attributes;
		try
		{
			attributes = sftp.stat(path);
		}
		catch (SftpException e)
		{
			if (e.getStatus() == SftpConstants.SSH_FX_NO_SUCH_FILE) return notFound("file " + name(path) + " not found");
			throw e;
		}
		if (!attributes.isRegularFile()) return notFound(name(path) + " is not a file");
		return json(item(sftp, base, path, attributes, call, maxFileSize(call)));
	}

	private ConnectorResult list(ConnectorCall call, SftpClient sftp) throws IOException
	{
		String base = base(call);
		String directory = join(base, path(call.messageSetting(FILE, "."), request(call.body()), call));
		Pattern pattern = glob(call.messageSetting(PATTERN, "*"));
		ArrayNode items = MAPPER.createArrayNode();
		for (SftpClient.DirEntry entry : entries(sftp, directory, pattern))
		{
			items.add(metadata(base, join(directory, entry.getFilename()), entry.getAttributes()));
		}
		return json(items);
	}

	/**
	 * Files of the polled directory, with their content, oldest first: hidden and temporary files, directories and
	 * files younger than <code>sftp.minAge</code> (still being written) are left out; a file larger than
	 * <code>sftp.maxFileSize</code> goes to the error directory.
	 */
	private ConnectorResult poll(ConnectorCall call, SftpClient sftp) throws IOException
	{
		String base = base(call);
		String directory = directory(call);
		String absolute = join(base, directory);
		Pattern pattern = glob(call.messageSetting(PATTERN, "*"));
		long minAge = number(call.messageSetting(MIN_AGE, null), MIN_AGE, 10, 0, 86400) * 1000L;
		int maxFiles = number(call.messageSetting(MAX_FILES, null), MAX_FILES, 100, 1, 1000);
		int maxSize = maxFileSize(call);
		long now = System.currentTimeMillis();

		List<SftpClient.DirEntry> entries = entries(sftp, absolute, pattern);
		entries.removeIf(entry -> now - modified(entry.getAttributes()) < minAge);
		entries.sort(Comparator.comparingLong((SftpClient.DirEntry entry) -> modified(entry.getAttributes())).thenComparing(SftpClient.DirEntry::getFilename));
		ArrayNode items = MAPPER.createArrayNode();
		for (SftpClient.DirEntry entry : entries)
		{
			if (items.size() >= maxFiles) break;
			String path = join(absolute, entry.getFilename());
			if (entry.getAttributes().getSize() > maxSize)
			{
				String error = target(call, directory, true);
				move(sftp, path, join(base, error), entry.getFilename());
				log.warn("{} {}: file {} larger than {} bytes, moved to {}", call.interfaceId(), call.messageId(), entry.getFilename(), maxSize, error);
				continue;
			}
			items.add(item(sftp, base, path, entry.getAttributes(), call, maxSize));
		}
		return json(items);
	}

	private ConnectorResult delete(ConnectorCall call, SftpClient sftp) throws IOException
	{
		String base = base(call);
		String file = call.messageSetting(FILE, null);
		if (file == null) throw config("message " + call.messageId() + " has no " + FILE);
		String path = join(base, path(file, request(call.body()), call));
		try
		{
			sftp.remove(path);
		}
		catch (SftpException e)
		{
			if (e.getStatus() == SftpConstants.SSH_FX_NO_SUCH_FILE) return notFound("file " + name(path) + " not found");
			throw e;
		}
		return json(MAPPER.createObjectNode().put("path", relative(base, path)).put("deleted", true));
	}

	private static List<SftpClient.DirEntry> entries(SftpClient sftp, String directory, Pattern pattern) throws IOException
	{
		List<SftpClient.DirEntry> entries = new ArrayList<>();
		for (SftpClient.DirEntry entry : sftp.readDir(directory))
		{
			String name = entry.getFilename();
			if (name.startsWith(".") || name.endsWith(PART) || !entry.getAttributes().isRegularFile()) continue;
			if (pattern.matcher(name).matches()) entries.add(entry);
		}
		return entries;
	}

	private static ObjectNode item(SftpClient sftp, String base, String path, SftpClient.Attributes attributes, ConnectorCall call, int maxSize)
			throws IOException
	{
		if (attributes.getSize() > maxSize)
		{
			throw new ConnectorException("CIF-413", "content", "file " + name(path) + " larger than " + maxSize + " bytes (" + MAX_FILE_SIZE + ")", false);
		}
		ByteArrayOutputStream content = new ByteArrayOutputStream((int) Math.max(0, attributes.getSize()));
		try (InputStream in = sftp.read(path))
		{
			in.transferTo(content);
		}
		ObjectNode item = metadata(base, path, attributes);
		if ("base64".equalsIgnoreCase(call.messageSetting(ENCODING, "text")))
		{
			item.put("contentBase64", Base64.getEncoder().encodeToString(content.toByteArray()));
		}
		else
		{
			item.put("content", new String(content.toByteArray(), StandardCharsets.UTF_8));
		}
		return item;
	}

	private static ObjectNode metadata(String base, String path, SftpClient.Attributes attributes)
	{
		ObjectNode item = MAPPER.createObjectNode();
		item.put("name", name(path));
		item.put("path", relative(base, path));
		item.put("size", attributes.getSize());
		item.put("lastUpdate", Instant.ofEpochMilli(modified(attributes)).toString());
		return item;
	}

	/**
	 * Move a file into a directory (created when missing); a name already there gets a time suffix.
	 */
	private static void move(SftpClient sftp, String source, String directory, String name) throws IOException
	{
		if (!exists(sftp, directory)) sftp.mkdir(directory);
		String target = join(directory, name);
		if (exists(sftp, target)) target = target + "." + STAMP.format(Instant.now());
		sftp.rename(source, target);
	}

	private static boolean exists(SftpClient sftp, String path) throws IOException
	{
		try
		{
			sftp.stat(path);
			return true;
		}
		catch (SftpException e)
		{
			if (e.getStatus() == SftpConstants.SSH_FX_NO_SUCH_FILE) return false;
			throw e;
		}
	}

	/**
	 * Path of a message: <code>sftp.file</code> with its placeholders resolved, relative to the directory of the
	 * instance. A value of the request is one path segment only.
	 */
	static String path(String template, JsonNode request, ConnectorCall call)
	{
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder out = new StringBuilder();
		while (matcher.find())
		{
			String name = matcher.group(1);
			String value;
			if ("correlationId".equals(name)) value = call.correlationId();
			else if ("timestamp".equals(name)) value = STAMP.format(Instant.now());
			else
			{
				JsonNode node = request;
				for (String step : name.split("\\."))
				{
					node = node != null ? node.get(step) : null;
				}
				if (node == null || node.isNull() || node.isContainerNode())
				{
					throw new ConnectorException("CIF-400", "parameters", "placeholder {" + name + "} of " + FILE + " missing in the request", false);
				}
				value = node.asText();
			}
			if (value == null || !SAFE_NAME.matcher(value).matches() || ".".equals(value) || "..".equals(value))
			{
				throw new ConnectorException("CIF-400", "parameters", "value of {" + name + "} is not a valid file name", false);
			}
			matcher.appendReplacement(out, Matcher.quoteReplacement(value));
		}
		matcher.appendTail(out);
		return relativePath(out.toString(), FILE);
	}

	/**
	 * A relative path of the configuration: no absolute path, no <code>..</code>, no control character.
	 */
	static String relativePath(String value, String setting)
	{
		String path = value.trim();
		if (path.isEmpty() || ".".equals(path)) return ".";
		if (path.startsWith("/") || path.contains("\\") || !SAFE_NAME.matcher(path.replace("/", "x")).matches())
		{
			throw config(setting + " must be a relative path");
		}
		for (String segment : path.split("/"))
		{
			if ("..".equals(segment)) throw config(setting + " must not contain ..");
		}
		return path;
	}

	private static String base(ConnectorCall call)
	{
		String base = call.setting(DIRECTORY, ".").trim();
		if (base.isEmpty()) return ".";
		if (base.contains("..") || base.contains("\\")) throw config(DIRECTORY + " must not contain .. or \\");
		return base.endsWith("/") && base.length() > 1 ? base.substring(0, base.length() - 1) : base;
	}

	private static String directory(ConnectorCall call)
	{
		String uri = call.uri() != null ? call.uri() : call.messageSetting(POLL_PATH, ".");
		int query = uri.indexOf('?');
		return relativePath(query >= 0 ? uri.substring(0, query) : uri, POLL_PATH);
	}

	private static String target(ConnectorCall call, String directory, boolean refused)
	{
		String setting = refused ? ERROR_DIR : ARCHIVE_DIR;
		String value = call.messageSetting(setting, null);
		return value != null ? relativePath(value, setting) : join(directory, refused ? "error" : "archive");
	}

	static String join(String directory, String name)
	{
		if (".".equals(name)) return directory;
		if (".".equals(directory)) return name;
		return directory + "/" + name;
	}

	private static String relative(String base, String path)
	{
		return ".".equals(base) ? path : path.startsWith(base + "/") ? path.substring(base.length() + 1) : path;
	}

	private static String name(String path)
	{
		int slash = path.lastIndexOf('/');
		return slash >= 0 ? path.substring(slash + 1) : path;
	}

	private static long modified(SftpClient.Attributes attributes)
	{
		FileTime time = attributes.getModifyTime();
		return time != null ? time.toMillis() : 0;
	}

	static Pattern glob(String glob)
	{
		StringBuilder regex = new StringBuilder();
		for (char c : glob.trim().toCharArray())
		{
			if (c == '*') regex.append(".*");
			else if (c == '?') regex.append('.');
			else regex.append(Pattern.quote(String.valueOf(c)));
		}
		return Pattern.compile(regex.toString(), Pattern.CASE_INSENSITIVE);
	}

	/**
	 * Content to write: <code>contentBase64</code> or <code>content</code> of a JSON object, else the body as is.
	 */
	static byte[] content(String body, JsonNode request)
	{
		if (request.hasNonNull("contentBase64"))
		{
			try
			{
				return Base64.getDecoder().decode(request.get("contentBase64").asText());
			}
			catch (IllegalArgumentException e)
			{
				throw new ConnectorException("CIF-400", "content", "contentBase64 is not base64", false);
			}
		}
		if (request.has("content") && request.get("content").isTextual()) return request.get("content").textValue().getBytes(StandardCharsets.UTF_8);
		return (body != null ? body : "").getBytes(StandardCharsets.UTF_8);
	}

	/**
	 * The request as JSON when it is a JSON object, else an empty object (a body in another format is written as is).
	 */
	private static JsonNode request(String body)
	{
		if (body == null || body.trim().isEmpty() || !body.trim().startsWith("{")) return MAPPER.createObjectNode();
		try
		{
			return MAPPER.readTree(body);
		}
		catch (JsonProcessingException e)
		{
			return MAPPER.createObjectNode();
		}
	}

	private static int maxFileSize(ConnectorCall call)
	{
		return number(call.messageSetting(MAX_FILE_SIZE, null), MAX_FILE_SIZE, 10 * 1048576, 1, 100 * 1048576);
	}

	static int number(String value, String name, int defaultValue, int min, int max)
	{
		if (value == null || value.trim().isEmpty()) return defaultValue;
		String text = value.trim().toLowerCase(Locale.ROOT);
		if (text.endsWith("s") && MIN_AGE.equals(name)) text = text.substring(0, text.length() - 1);
		try
		{
			int number = Integer.parseInt(text);
			if (number < min || number > max) throw config(name + " must be between " + min + " and " + max);
			return number;
		}
		catch (NumberFormatException e)
		{
			throw config(name + " is not a number");
		}
	}

	private static ConnectorException failure(ConnectorCall call, SftpException e)
	{
		switch (e.getStatus())
		{
			case SftpConstants.SSH_FX_NO_SUCH_FILE:
			case SftpConstants.SSH_FX_NO_SUCH_PATH:
				return new ConnectorException("CIF-404", "file", "file or directory not found", false);
			case SftpConstants.SSH_FX_FILE_ALREADY_EXISTS:
				return new ConnectorException("CIF-409", "file", "file already exists", false);
			case SftpConstants.SSH_FX_PERMISSION_DENIED:
				return new ConnectorException("CIF-403", "file", "permission denied on the SFTP server", false);
			default:
				return new ConnectorException("CIF-502", "file", "SFTP error " + SftpConstants.getStatusName(e.getStatus()), false);
		}
	}

	private static ConnectorResult json(JsonNode node)
	{
		return ConnectorResult.ok(200, Map.of(), node.toString(), "application/json");
	}

	private static ConnectorResult notFound(String message)
	{
		return ConnectorResult.fault(404, Map.of(), "{}", "application/json", new ConnectorException("CIF-404", "file", message, false));
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	private static ConnectorDescriptor descriptor(String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		properties.add(instance(HOST, "Host", PropertyDescriptor.Type.STRING, true, null, null, true, order += 10, "Host name or address"));
		properties.add(instance(PORT, "Port", PropertyDescriptor.Type.INTEGER, false, "22", null, true, order += 10, "SSH port"));
		properties.add(instance(USERNAME, "User", PropertyDescriptor.Type.STRING, true, null, null, true, order += 10, "SFTP user"));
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
		properties.add(instance(DIRECTORY, "Directory", PropertyDescriptor.Type.STRING, false, ".", null, true, order += 10,
				"Base directory on the server; every path of the messages is under it"));
		properties.add(message(FILE, "File", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Path under the directory, with {attribute}, {correlationId}, {timestamp}, e.g. out/order-{orderId}.xml"));
		properties.add(message(CONTENT, "Content", PropertyDescriptor.Type.CHOICE, "body", PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"body: the OUT body (or its content / contentBase64); attachments: the files of the envelope into sftp.file"));
		properties.add(message(ENCODING, "Encoding", PropertyDescriptor.Type.CHOICE, "text", null, order += 10,
				"Files read: text (UTF-8, content) or base64 (contentBase64)"));
		properties.add(message(MAX_FILE_SIZE, "Maximum file size", PropertyDescriptor.Type.INTEGER, "10485760", null,
				order += 10, "Bytes; beyond: CIF-413 (inbound: moved to the error directory)"));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: interval of the poll of the directory (at least 10 s)"));
		properties.add(message(POLL_PATH, "Polled directory", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: directory read, under the directory of the instance"));
		properties.add(message(PATTERN, "File pattern", PropertyDescriptor.Type.STRING, "*", null, order += 10,
				"Names read or listed, with * and ?, e.g. *.xml"));
		properties.add(message(MIN_AGE, "Minimum age", PropertyDescriptor.Type.INTEGER, "10", PropertyDescriptor.Direction.INBOUND, order += 10,
				"Seconds since the last change before a file is read (files still being written are left)"));
		properties.add(message(MAX_FILES, "Files per poll", PropertyDescriptor.Type.INTEGER, "100", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Most files read by one poll; the rest at the next poll"));
		properties.add(message(ARCHIVE_DIR, "Archive directory", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Delivered files; default <polled directory>/archive"));
		properties.add(message(ERROR_DIR, "Error directory", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Refused or too large files; default <polled directory>/error"));
		return new ConnectorDescriptor(NAME, "SFTP (files)", version, ConnectorDescriptor.Directions.BOTH, "pontis-sftp",
				"Files on SFTP servers: write, read, list, delete; polled inbound directories", properties);
	}

	private static PropertyDescriptor instance(String name, String label, PropertyDescriptor.Type type, boolean mandatory, String defaultValue,
			List<String> choices, boolean environmentSpecific, int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL,
				null, mandatory, defaultValue, choices, null, environmentSpecific, order, description);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description)
	{
		List<String> choices = CONTENT.equals(name) ? List.of("body", "attachments") : ENCODING.equals(name) ? List.of("text", "base64") : null;
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, false, order, description);
	}
}

package com.acn.pontis.channels.inbound;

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

import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.model.AgentConfig;
import com.acn.pontis.runtime.PlatformException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Files received with an inbound message (D-67, D-104), in the convention of the outbound files of the http connector
 * (D-99):
 * <ul>
 * <li><b>multipart</b> (<code>multipart/form-data</code>): the part <code>payload</code>, or else the first part without
 * file name, is the message; every part with a file name is a file;</li>
 * <li><b>base64</b> (message setting <code>attachments.mode = base64</code>): array at <code>attachments.path</code>
 * (default <code>attachments</code>) of the JSON body, items <code>name</code>, <code>contentType</code>,
 * <code>content</code> (base64), optional <code>sha256</code>; the array is removed from the body before IN.</li>
 * </ul>
 * Each file is checked against the profile: type in <code>attachment_types</code> (none = no file transfer) and size
 * within <code>attachment_max_size</code> (default 10 MB), otherwise CIF-413.
 */
public final class InboundFiles
{
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern BOUNDARY = Pattern.compile("boundary=\"?([^\";]+)\"?", Pattern.CASE_INSENSITIVE);
	private static final Pattern NAME = Pattern.compile("(?<![a-z])name=\"([^\"]*)\"", Pattern.CASE_INSENSITIVE);
	private static final Pattern FILE_NAME = Pattern.compile("filename=\"([^\"]*)\"", Pattern.CASE_INSENSITIVE);
	private static final long DEFAULT_MAX_MB = 10;

	/** Message setting: <code>multipart</code> (default) or <code>base64</code>. */
	public static final String MODE = "attachments.mode";

	/** Message setting: dotted path of the base64 files in the JSON body. */
	public static final String PATH = "attachments.path";

	/**
	 * Message body and files of a call.
	 *
	 * @param body  message body, as text
	 * @param files files, in the order received
	 */
	public record Received(String body, List<ConnectorFile> files)
	{
		/**
		 * Makes a defensive copy.
		 *
		 * @param body  body
		 * @param files files
		 */
		public Received
		{
			files = files != null ? List.copyOf(files) : List.of();
		}
	}

	private InboundFiles()
	{
		// static only
	}

	/**
	 * Split a call into its message and its files: a multipart body is split, any other body is the message.
	 *
	 * @param contentType content type of the call, may be <code>null</code>
	 * @param raw         raw body
	 * @return message and files
	 * @throws PlatformException CIF-400 for a multipart body without boundary or without message part
	 */
	public static Received read(String contentType, byte[] raw)
	{
		if (contentType == null || !contentType.toLowerCase(Locale.ROOT).startsWith("multipart/form-data"))
		{
			return new Received(new String(raw, StandardCharsets.UTF_8), List.of());
		}
		Matcher boundary = BOUNDARY.matcher(contentType);
		if (!boundary.find()) throw new PlatformException(PlatformException.Code.CIF_400, "body", "multipart body without boundary");

		byte[] delimiter = ("--" + boundary.group(1)).getBytes(StandardCharsets.ISO_8859_1);
		String payload = null;
		String firstText = null;
		List<ConnectorFile> files = new ArrayList<>();
		int position = indexOf(raw, delimiter, 0);
		while (position >= 0)
		{
			int start = position + delimiter.length;
			if (start + 1 < raw.length && raw[start] == '-' && raw[start + 1] == '-') break;
			start = skipLine(raw, start);
			int headerEnd = indexOf(raw, "\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1), start);
			if (headerEnd < 0) break;
			String headers = new String(raw, start, headerEnd - start, StandardCharsets.UTF_8);
			int next = indexOf(raw, delimiter, headerEnd + 4);
			if (next < 0) throw new PlatformException(PlatformException.Code.CIF_400, "body", "multipart body not terminated");
			int end = next >= 2 && raw[next - 2] == '\r' && raw[next - 1] == '\n' ? next - 2 : next;
			byte[] content = Arrays.copyOfRange(raw, headerEnd + 4, Math.max(headerEnd + 4, end));

			String disposition = header(headers, "Content-Disposition");
			Matcher fileName = FILE_NAME.matcher(disposition);
			Matcher name = NAME.matcher(disposition);
			String partName = name.find() ? name.group(1) : "";
			if (fileName.find() && !fileName.group(1).isEmpty())
			{
				String type = header(headers, "Content-Type");
				files.add(file(fileName.group(1), type.isEmpty() ? "application/octet-stream" : type, content));
			}
			else if ("payload".equals(partName)) payload = new String(content, StandardCharsets.UTF_8);
			else if (firstText == null) firstText = new String(content, StandardCharsets.UTF_8);
			position = next;
		}

		String body = payload != null ? payload : firstText;
		if (body == null) throw new PlatformException(PlatformException.Code.CIF_400, "body", "multipart body without message part (payload)");
		return new Received(body, files);
	}

	/**
	 * Take the base64 files out of a JSON body (message setting <code>attachments.mode = base64</code>).
	 *
	 * @param received message read by {@link #read}
	 * @param path     dotted path of the array, <code>null</code> for <code>attachments</code>
	 * @return body without the array, and the files
	 * @throws PlatformException CIF-400 for a body that is not a JSON object or a file that cannot be decoded
	 */
	public static Received base64(Received received, String path)
	{
		JsonNode root;
		try
		{
			root = MAPPER.readTree(received.body());
		}
		catch (JsonProcessingException e)
		{
			throw new PlatformException(PlatformException.Code.CIF_400, "attachments", "base64 files need a JSON body");
		}
		if (root == null || !root.isObject()) throw new PlatformException(PlatformException.Code.CIF_400, "attachments", "base64 files need a JSON object body");

		String[] steps = (path == null || path.isBlank() ? "attachments" : path).split("\\.");
		JsonNode parent = root;
		for (int i = 0; i < steps.length - 1 && parent != null; i++)
		{
			parent = parent.get(steps[i]);
		}
		JsonNode list = parent != null && parent.isObject() ? parent.get(steps[steps.length - 1]) : null;
		if (list == null || list.isNull()) return received;
		if (!list.isArray()) throw new PlatformException(PlatformException.Code.CIF_400, "attachments", path + " must be an array of files");

		List<ConnectorFile> files = new ArrayList<>(received.files());
		for (int i = 0; i < list.size(); i++)
		{
			JsonNode item = list.get(i);
			String name = item.path("name").asText("");
			if (name.isEmpty()) throw new PlatformException(PlatformException.Code.CIF_400, "attachments", "file " + i + " has no name");
			byte[] content;
			try
			{
				content = Base64.getMimeDecoder().decode(item.path("content").asText(""));
			}
			catch (IllegalArgumentException e)
			{
				throw new PlatformException(PlatformException.Code.CIF_400, "attachments", "file " + name + " is not base64");
			}
			ConnectorFile file = file(name, item.path("contentType").asText("application/octet-stream"), content);
			String given = item.path("sha256").asText("");
			if (!given.isEmpty() && !given.equalsIgnoreCase(file.sha256()))
			{
				throw new PlatformException(PlatformException.Code.CIF_400, "attachments", "file " + name + ": SHA-256 does not match the content");
			}
			files.add(file);
		}
		((ObjectNode) parent).remove(steps[steps.length - 1]);
		return new Received(root.toString(), files);
	}

	/**
	 * Check the files against the settings of the profile.
	 *
	 * @param profile profile
	 * @param files   files
	 * @throws PlatformException CIF-413 for a profile without file transfer, a type not allowed or a file too large
	 */
	public static void check(AgentConfig.Profile profile, List<ConnectorFile> files)
	{
		if (files.isEmpty()) return;
		if (profile.attachmentTypes().isEmpty())
		{
			throw new PlatformException(PlatformException.Code.CIF_413, "attachments", "profile " + profile.interfaceId() + " does not transfer files");
		}
		long max = (profile.attachmentMaxSize() != null && profile.attachmentMaxSize() > 0 ? profile.attachmentMaxSize() : DEFAULT_MAX_MB) * 1048576L;
		for (ConnectorFile file : files)
		{
			int dot = file.name().lastIndexOf('.');
			String extension = dot >= 0 ? file.name().substring(dot + 1).toLowerCase(Locale.ROOT) : "";
			boolean allowed = false;
			for (String type : profile.attachmentTypes())
			{
				if (type.trim().toLowerCase(Locale.ROOT).equals(extension)) allowed = true;
			}
			if (!allowed) throw new PlatformException(PlatformException.Code.CIF_413, "attachments", "file type ." + extension + " not allowed");
			if (file.content().length > max) throw new PlatformException(PlatformException.Code.CIF_413, "attachments", "file larger than " + max / 1048576 + " MB");
		}
	}

	private static ConnectorFile file(String name, String contentType, byte[] content)
	{
		// only the last segment of a path given by the caller
		String plain = name.substring(Math.max(name.lastIndexOf('/'), name.lastIndexOf('\\')) + 1);
		try
		{
			String sha256 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
			return new ConnectorFile(plain, contentType, content, sha256);
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	private static String header(String headers, String name)
	{
		for (String line : headers.split("\r\n"))
		{
			int colon = line.indexOf(':');
			if (colon > 0 && line.substring(0, colon).trim().equalsIgnoreCase(name)) return line.substring(colon + 1).trim();
		}
		return "";
	}

	private static int skipLine(byte[] raw, int from)
	{
		for (int i = from; i + 1 < raw.length; i++)
		{
			if (raw[i] == '\r' && raw[i + 1] == '\n') return i + 2;
		}
		return raw.length;
	}

	private static int indexOf(byte[] data, byte[] pattern, int from)
	{
		outer:
		for (int i = Math.max(0, from); i <= data.length - pattern.length; i++)
		{
			for (int j = 0; j < pattern.length; j++)
			{
				if (data[i + j] != pattern[j]) continue outer;
			}
			return i;
		}
		return -1;
	}
}

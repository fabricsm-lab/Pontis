package com.acn.pontis.connector.mail;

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
import jakarta.activation.DataHandler;
import jakarta.mail.Address;
import jakarta.mail.AuthenticationFailedException;
import jakarta.mail.BodyPart;
import jakarta.mail.Folder;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Multipart;
import jakarta.mail.Part;
import jakarta.mail.SendFailedException;
import jakarta.mail.Session;
import jakarta.mail.Store;
import jakarta.mail.Transport;
import jakarta.mail.UIDFolder;
import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeBodyPart;
import jakarta.mail.internet.MimeMessage;
import jakarta.mail.internet.MimeMultipart;
import jakarta.mail.util.ByteArrayDataSource;
import org.eclipse.angus.mail.imap.IMAPFolder;
import org.eclipse.angus.mail.imap.IMAPStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Connector <code>mail</code> (feature <code>pontis-mail</code>, D-124), Jakarta Mail (Eclipse Angus):
 * <ul>
 * <li>Outbound, SMTP: CreateEntry sends a mail; recipients and subject are templates with <code>{attribute}</code>,
 * the body is <code>text</code> / <code>html</code> of the request or the OUT body, the files of the envelope are
 * attachments. A value with a line break is refused: no header injection.</li>
 * <li>Inbound, IMAP: an inbound asynchronous message with <code>poll.interval</code> and <code>poll.path</code> (the
 * folder) reads the mails of the folder, oldest first; each mail is one item (sender, recipients, subject, text, HTML,
 * attachments in base64). After the delivery the mail is moved to <code>mail.archiveFolder</code>, a refused one to
 * <code>mail.errorFolder</code>; a transient failure leaves it for the next poll.</li>
 * </ul>
 * Authentication by password or OAuth2 (client credentials, XOAUTH2: Microsoft 365, Google Workspace), secrets from the
 * local store.
 */
public class MailConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "mail";
	static final String SMTP_HOST = "mail.smtp.host";
	static final String SMTP_PORT = "mail.smtp.port";
	static final String SMTP_SECURITY = "mail.smtp.security";
	static final String IMAP_HOST = "mail.imap.host";
	static final String IMAP_PORT = "mail.imap.port";
	static final String IMAP_SECURITY = "mail.imap.security";
	static final String USERNAME = "mail.username";
	static final String AUTH_TYPE = "mail.authType";
	static final String PASSWORD = "mail.password";
	static final String TOKEN_URL = "mail.oauth.tokenUrl";
	static final String CLIENT_ID = "mail.oauth.clientId";
	static final String SCOPE = "mail.oauth.scope";
	static final String FROM = "mail.from";
	static final String TO = "mail.to";
	static final String CC = "mail.cc";
	static final String BCC = "mail.bcc";
	static final String REPLY_TO = "mail.replyTo";
	static final String SUBJECT = "mail.subject";
	static final String FORMAT = "mail.format";
	static final String MAX_MESSAGES = "mail.maxMessages";
	static final String MAX_SIZE = "mail.maxSize";
	static final String ARCHIVE = "mail.archiveFolder";
	static final String ERROR = "mail.errorFolder";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";

	private static final Logger log = LoggerFactory.getLogger(MailConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_.]*)\\}");

	private final ConnectorDescriptor descriptor;
	private final MailStores stores;
	private final OAuthToken tokens = new OAuthToken();

	/**
	 * Create the connector.
	 *
	 * @param version version of the connector bundle
	 */
	public MailConnector(String version)
	{
		this.descriptor = descriptor(version);
		this.stores = new MailStores(this::connectStore);
	}

	@Override
	public ConnectorDescriptor descriptor()
	{
		return descriptor;
	}

	@Override
	public ConnectorResult execute(ConnectorCall call)
	{
		String type = call.messageType() != null ? call.messageType() : "";
		boolean poll = "GetEntryList".equals(type) && call.messageSetting(POLL_PATH, null) != null;
		ClassLoader loader = Thread.currentThread().getContextClassLoader();
		try
		{
			// Jakarta Mail finds its providers through the context class loader: the one of Angus Mail
			Thread.currentThread().setContextClassLoader(IMAPStore.class.getClassLoader());
			if (poll) return poll(call);
			if ("CreateEntry".equals(type)) return send(call);
			throw config("message type " + type + " not supported by mail (CreateEntry sends, an inbound message polls)");
		}
		finally
		{
			Thread.currentThread().setContextClassLoader(loader);
		}
	}

	/**
	 * Move a polled mail to the archive folder (delivered, duplicate, outdated) or to the error folder (refused).
	 */
	@Override
	public void polled(ConnectorCall call, String item, String outcome)
	{
		long uid;
		try
		{
			uid = MAPPER.readTree(item).path("uid").asLong(-1);
		}
		catch (JsonProcessingException e)
		{
			return;
		}
		if (uid < 0) return;
		String target = PontisConnector.REFUSED.equals(outcome) ? call.messageSetting(ERROR, "Pontis/Error") : call.messageSetting(ARCHIVE, "Pontis/Archive");
		ClassLoader loader = Thread.currentThread().getContextClassLoader();
		try
		{
			Thread.currentThread().setContextClassLoader(IMAPStore.class.getClassLoader());
			Store store = stores.get(call);
			IMAPFolder folder = (IMAPFolder) store.getFolder(call.messageSetting(POLL_PATH, "INBOX"));
			folder.open(Folder.READ_WRITE);
			try
			{
				Message message = folder.getMessageByUID(uid);
				if (message == null) return;
				Folder destination = store.getFolder(target);
				if (!destination.exists()) destination.create(Folder.HOLDS_MESSAGES);
				folder.moveMessages(new Message[] { message }, destination);
				log.info("{} {}: mail {} moved to {} ({})", call.interfaceId(), call.messageId(), uid, target, outcome);
			}
			finally
			{
				folder.close(true);
			}
		}
		catch (MessagingException e)
		{
			stores.invalidate(call.interfaceId());
			throw failure(e, false);
		}
		finally
		{
			Thread.currentThread().setContextClassLoader(loader);
		}
	}

	/**
	 * Connectivity test: <code>smtp</code> (connection and login) and <code>imap</code> (connection, login, the polled
	 * folder of no message: INBOX), each skipped when its host is not set.
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		ClassLoader loader = Thread.currentThread().getContextClassLoader();
		try
		{
			Thread.currentThread().setContextClassLoader(IMAPStore.class.getClassLoader());
			long start = System.nanoTime();
			if (call.setting(SMTP_HOST, null) == null) steps.add(TestStep.skipped("smtp", "mail.smtp.host not set"));
			else
			{
				try
				{
					Session session = session(call, "smtp");
					Transport transport = session.getTransport(protocol(call, "smtp"));
					transport.connect(call.setting(SMTP_HOST, null), port(call, "smtp"), call.setting(USERNAME, null), secret(call));
					transport.close();
					steps.add(TestStep.ok("smtp", start, call.setting(SMTP_HOST, "") + ":" + port(call, "smtp")));
				}
				catch (MessagingException e)
				{
					steps.add(TestStep.failed("smtp", start, failure(e, false)));
					return steps;
				}
				catch (ConnectorException e)
				{
					steps.add(TestStep.failed("smtp", start, e));
					return steps;
				}
			}
			start = System.nanoTime();
			if (call.setting(IMAP_HOST, null) == null) steps.add(TestStep.skipped("imap", "mail.imap.host not set"));
			else
			{
				Store store = null;
				try
				{
					store = connectStore(call);
					Folder inbox = store.getFolder("INBOX");
					steps.add(TestStep.ok("imap", start, call.setting(IMAP_HOST, "") + ":" + port(call, "imap") + ", INBOX " + inbox.getMessageCount() + " mails"));
				}
				catch (MessagingException e)
				{
					steps.add(TestStep.failed("imap", start, failure(e, false)));
				}
				catch (ConnectorException e)
				{
					steps.add(TestStep.failed("imap", start, e));
				}
				finally
				{
					close(store);
				}
			}
		}
		finally
		{
			Thread.currentThread().setContextClassLoader(loader);
		}
		return steps;
	}

	/**
	 * Close the IMAP connections (bundle stopped).
	 */
	public void close()
	{
		stores.close();
	}

	// ------------------------------------------------------------------ SMTP

	private ConnectorResult send(ConnectorCall call)
	{
		if (call.setting(SMTP_HOST, null) == null) throw config(SMTP_HOST + " is missing");
		JsonNode request = request(call.body());
		Session session = session(call, "smtp");
		MimeMessage message = new MimeMessage(session);
		boolean started = false;
		try
		{
			String from = call.setting(FROM, null);
			if (from == null) throw config(FROM + " is missing");
			message.setFrom(addresses(resolve(from, request), FROM)[0]);
			InternetAddress[] to = addresses(resolve(required(call, TO), request), TO);
			message.setRecipients(Message.RecipientType.TO, to);
			int count = to.length;
			if (call.messageSetting(CC, null) != null)
			{
				InternetAddress[] cc = addresses(resolve(call.messageSetting(CC, null), request), CC);
				message.setRecipients(Message.RecipientType.CC, cc);
				count += cc.length;
			}
			if (call.messageSetting(BCC, null) != null)
			{
				InternetAddress[] bcc = addresses(resolve(call.messageSetting(BCC, null), request), BCC);
				message.setRecipients(Message.RecipientType.BCC, bcc);
				count += bcc.length;
			}
			if (call.messageSetting(REPLY_TO, null) != null) message.setReplyTo(addresses(resolve(call.messageSetting(REPLY_TO, null), request), REPLY_TO));
			String subject = line(resolve(call.messageSetting(SUBJECT, request.path("subject").asText("")), request), SUBJECT);
			message.setSubject(subject, "UTF-8");
			message.setHeader("X-Pontis-Correlation-ID", line(call.correlationId() != null ? call.correlationId() : "", "correlationId"));

			boolean html = "html".equalsIgnoreCase(call.messageSetting(FORMAT, "text"));
			String key = html ? "html" : "text";
			String body = call.body() != null ? call.body() : "";
			String text = request.hasNonNull(key) ? request.get(key).asText() : body.trim().startsWith("{") ? "" : body;
			if (call.files().isEmpty())
			{
				message.setText(text, "UTF-8", html ? "html" : "plain");
			}
			else
			{
				MimeMultipart multipart = new MimeMultipart("mixed");
				MimeBodyPart content = new MimeBodyPart();
				content.setText(text, "UTF-8", html ? "html" : "plain");
				multipart.addBodyPart(content);
				for (ConnectorFile file : call.files())
				{
					MimeBodyPart attachment = new MimeBodyPart();
					attachment.setDataHandler(new DataHandler(new ByteArrayDataSource(file.content(),
							file.contentType() != null ? file.contentType() : "application/octet-stream")));
					attachment.setFileName(line(file.name(), "file name"));
					attachment.setDisposition(Part.ATTACHMENT);
					multipart.addBodyPart(attachment);
				}
				message.setContent(multipart);
			}
			message.setSentDate(new Date());
			message.saveChanges();

			Transport transport = session.getTransport(protocol(call, "smtp"));
			transport.connect(call.setting(SMTP_HOST, null), port(call, "smtp"), call.setting(USERNAME, null), secret(call));
			try
			{
				started = true;
				transport.sendMessage(message, message.getAllRecipients());
			}
			finally
			{
				transport.close();
			}
			log.info("{} {}: mail sent to {} recipient(s)", call.interfaceId(), call.correlationId(), count);
			ObjectNode answer = MAPPER.createObjectNode();
			answer.put("messageId", message.getMessageID());
			answer.put("recipients", count);
			return ConnectorResult.ok(200, Map.of(), answer.toString(), "application/json");
		}
		catch (SendFailedException e)
		{
			throw new ConnectorException("CIF-400", "recipients", "recipients refused by the mail server (" + invalid(e) + ")", false);
		}
		catch (MessagingException e)
		{
			throw failure(e, started);
		}
	}

	private static String invalid(SendFailedException e)
	{
		Address[] invalid = e.getInvalidAddresses();
		return invalid != null ? invalid.length + " invalid" : "refused";
	}

	// ------------------------------------------------------------------ IMAP

	/**
	 * Mails of the polled folder, oldest first, at most <code>mail.maxMessages</code>; a mail larger than
	 * <code>mail.maxSize</code> goes to the error folder.
	 */
	private ConnectorResult poll(ConnectorCall call)
	{
		int max = number(call.messageSetting(MAX_MESSAGES, null), MAX_MESSAGES, 50, 1, 500);
		int maxSize = number(call.messageSetting(MAX_SIZE, null), MAX_SIZE, 10 * 1048576, 1024, 50 * 1048576);
		String name = call.messageSetting(POLL_PATH, "INBOX");
		try
		{
			Store store = stores.get(call);
			IMAPFolder folder = (IMAPFolder) store.getFolder(name);
			if (!folder.exists()) throw new ConnectorException("CIF-404", "folder", "folder " + name + " not found", false);
			folder.open(Folder.READ_WRITE);
			ArrayNode items = MAPPER.createArrayNode();
			try
			{
				Message[] messages = folder.getMessages();
				Arrays.sort(messages, Comparator.comparing(MailConnector::received).thenComparingLong(m -> uid(folder, m)));
				for (Message message : messages)
				{
					if (items.size() >= max) break;
					if (message.getSize() > maxSize)
					{
						Folder error = store.getFolder(call.messageSetting(ERROR, "Pontis/Error"));
						if (!error.exists()) error.create(Folder.HOLDS_MESSAGES);
						folder.moveMessages(new Message[] { message }, error);
						log.warn("{} {}: mail larger than {} bytes moved to {}", call.interfaceId(), call.messageId(), maxSize, error.getFullName());
						continue;
					}
					items.add(item(folder, (MimeMessage) message));
				}
			}
			finally
			{
				folder.close(false);
			}
			return ConnectorResult.ok(200, Map.of(), items.toString(), "application/json");
		}
		catch (MessagingException e)
		{
			stores.invalidate(call.interfaceId());
			throw failure(e, false);
		}
		catch (IOException e)
		{
			stores.invalidate(call.interfaceId());
			throw new ConnectorException("CIF-503", "imap", "mail not read (" + e.getClass().getSimpleName() + ")", true, null, null);
		}
	}

	private static ObjectNode item(UIDFolder folder, MimeMessage message) throws MessagingException, IOException
	{
		ObjectNode item = MAPPER.createObjectNode();
		item.put("uid", folder.getUID(message));
		item.put("messageId", message.getMessageID());
		Address[] from = message.getFrom();
		item.put("from", from != null && from.length > 0 ? address(from[0]) : null);
		item.set("to", list(message.getRecipients(Message.RecipientType.TO)));
		item.set("cc", list(message.getRecipients(Message.RecipientType.CC)));
		item.put("subject", message.getSubject());
		Date date = received(message);
		item.put("lastUpdate", date.toInstant().toString());
		ArrayNode attachments = MAPPER.createArrayNode();
		StringBuilder text = new StringBuilder();
		StringBuilder html = new StringBuilder();
		content(message, text, html, attachments);
		item.put("text", text.toString());
		if (html.length() > 0) item.put("html", html.toString());
		item.set("attachments", attachments);
		return item;
	}

	private static void content(Part part, StringBuilder text, StringBuilder html, ArrayNode attachments) throws MessagingException, IOException
	{
		String disposition = part.getDisposition();
		if (part.isMimeType("multipart/*"))
		{
			Multipart multipart = (Multipart) part.getContent();
			for (int i = 0; i < multipart.getCount(); i++)
			{
				BodyPart child = multipart.getBodyPart(i);
				content(child, text, html, attachments);
			}
		}
		else if (Part.ATTACHMENT.equalsIgnoreCase(disposition) || part.getFileName() != null)
		{
			ByteArrayOutputStream bytes = new ByteArrayOutputStream();
			try (InputStream in = part.getInputStream())
			{
				in.transferTo(bytes);
			}
			ObjectNode attachment = attachments.addObject();
			attachment.put("name", part.getFileName());
			attachment.put("contentType", part.getContentType().split(";")[0].trim().toLowerCase(Locale.ROOT));
			attachment.put("size", bytes.size());
			attachment.put("contentBase64", Base64.getEncoder().encodeToString(bytes.toByteArray()));
		}
		else if (part.isMimeType("text/plain") && text.length() == 0) text.append(String.valueOf(part.getContent()));
		else if (part.isMimeType("text/html") && html.length() == 0) html.append(String.valueOf(part.getContent()));
		else if (part.isMimeType("message/rfc822")) content((Part) part.getContent(), text, html, attachments);
	}

	private static Date received(Message message)
	{
		try
		{
			Date date = message.getReceivedDate();
			if (date == null) date = message.getSentDate();
			return date != null ? date : new Date(0);
		}
		catch (MessagingException e)
		{
			return new Date(0);
		}
	}

	private static long uid(UIDFolder folder, Message message)
	{
		try
		{
			return folder.getUID(message);
		}
		catch (MessagingException e)
		{
			return 0;
		}
	}

	private static ArrayNode list(Address[] addresses)
	{
		ArrayNode list = MAPPER.createArrayNode();
		if (addresses != null)
		{
			for (Address address : addresses)
			{
				list.add(address(address));
			}
		}
		return list;
	}

	private static String address(Address address)
	{
		return address instanceof InternetAddress ? ((InternetAddress) address).getAddress() : address.toString();
	}

	private Store connectStore(ConnectorCall call)
	{
		if (call.setting(IMAP_HOST, null) == null) throw config(IMAP_HOST + " is missing");
		try
		{
			Store store = session(call, "imap").getStore(protocol(call, "imap"));
			store.connect(call.setting(IMAP_HOST, null), port(call, "imap"), call.setting(USERNAME, null), secret(call));
			return store;
		}
		catch (MessagingException e)
		{
			throw failure(e, false);
		}
	}

	// ------------------------------------------------------------------ session, authentication

	private Session session(ConnectorCall call, String kind)
	{
		String protocol = protocol(call, kind);
		String security = security(call, kind);
		long timeout = Math.max(1000, call.timeout().toMillis());
		Properties properties = new Properties();
		String prefix = "mail." + protocol + ".";
		properties.put(prefix + "connectiontimeout", String.valueOf(timeout));
		properties.put(prefix + "timeout", String.valueOf(timeout));
		properties.put(prefix + "writetimeout", String.valueOf(timeout));
		properties.put(prefix + "ssl.checkserveridentity", "true");
		if ("starttls".equals(security))
		{
			properties.put(prefix + "starttls.enable", "true");
			properties.put(prefix + "starttls.required", "true");
		}
		if (!"none".equals(security) && call.trustCertificate() != null)
		{
			properties.put(prefix + "ssl.socketFactory", TrustSockets.factory(call.trustCertificate()));
		}
		if ("smtp".equals(kind)) properties.put(prefix + "auth", String.valueOf(call.setting(USERNAME, null) != null));
		if ("imap".equals(kind)) properties.put(prefix + "peek", "true");
		if ("oauth2".equalsIgnoreCase(call.setting(AUTH_TYPE, "password")))
		{
			properties.put(prefix + "auth.mechanisms", "XOAUTH2");
			properties.put(prefix + "auth.login.disable", "true");
			properties.put(prefix + "auth.plain.disable", "true");
		}
		return Session.getInstance(properties);
	}

	private String secret(ConnectorCall call)
	{
		if (call.setting(USERNAME, null) == null) return null;
		if ("oauth2".equalsIgnoreCase(call.setting(AUTH_TYPE, "password"))) return tokens.get(call);
		String password = call.setting(PASSWORD, null);
		if (password == null) throw new ConnectorException("CIF-424", "secrets", PASSWORD + " is not set on this node", false);
		return password;
	}

	private static String protocol(ConnectorCall call, String kind)
	{
		return "ssl".equals(security(call, kind)) ? kind + "s" : kind;
	}

	private static String security(ConnectorCall call, String kind)
	{
		String value = call.setting("smtp".equals(kind) ? SMTP_SECURITY : IMAP_SECURITY, "smtp".equals(kind) ? "starttls" : "ssl").trim().toLowerCase(Locale.ROOT);
		if (!List.of("ssl", "starttls", "none").contains(value)) throw config("mail." + kind + ".security must be ssl, starttls or none");
		return value;
	}

	private static int port(ConnectorCall call, String kind)
	{
		String security = security(call, kind);
		int defaultPort = "smtp".equals(kind) ? ("ssl".equals(security) ? 465 : 587) : ("ssl".equals(security) ? 993 : 143);
		return number(call.setting("smtp".equals(kind) ? SMTP_PORT : IMAP_PORT, null), "mail." + kind + ".port", defaultPort, 1, 65535);
	}

	// ------------------------------------------------------------------ helpers

	/**
	 * CIF code of a mail failure: refused login CIF-401; no connection CIF-503 (retried); a timeout once the mail was
	 * being sent CIF-504, not retried (it may have left).
	 */
	static ConnectorException failure(MessagingException e, boolean sending)
	{
		if (e instanceof AuthenticationFailedException) return new ConnectorException("CIF-401", "auth", "login refused by the mail server", false);
		Throwable cause = e.getNextException() != null ? e.getNextException() : e.getCause();
		if (cause instanceof SocketTimeoutException && sending)
		{
			return new ConnectorException("CIF-504", "timeout", "no answer of the mail server while sending", false);
		}
		if (cause instanceof IOException || !sending)
		{
			String detail = cause != null ? cause.getClass().getSimpleName() : e.getClass().getSimpleName();
			return new ConnectorException("CIF-503", "connection", "mail server not reachable (" + detail + ")", true, null, null);
		}
		return new ConnectorException("CIF-502", "mail", "mail server error (" + e.getClass().getSimpleName() + ")", false);
	}

	private static InternetAddress[] addresses(String value, String setting)
	{
		line(value, setting);
		try
		{
			InternetAddress[] addresses = InternetAddress.parse(value, true);
			if (addresses.length == 0) throw new ConnectorException("CIF-400", "recipients", setting + " has no address", false);
			for (InternetAddress address : addresses)
			{
				address.validate();
			}
			return addresses;
		}
		catch (AddressException e)
		{
			throw new ConnectorException("CIF-400", "recipients", setting + " holds an address not valid", false);
		}
	}

	/**
	 * A header value: one line (a CR or LF would add headers).
	 */
	static String line(String value, String setting)
	{
		if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0)
		{
			throw new ConnectorException("CIF-400", "parameters", setting + " must be one line", false);
		}
		return value;
	}

	private static String resolve(String template, JsonNode request)
	{
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder out = new StringBuilder();
		while (matcher.find())
		{
			String name = matcher.group(1);
			JsonNode node = request;
			for (String step : name.split("\\."))
			{
				node = node != null ? node.get(step) : null;
			}
			if (node == null || node.isNull())
			{
				throw new ConnectorException("CIF-400", "parameters", "placeholder {" + name + "} missing in the request", false);
			}
			String value;
			if (node.isArray())
			{
				List<String> values = new ArrayList<>();
				node.forEach(v -> values.add(v.asText()));
				value = String.join(", ", values);
			}
			else value = node.asText();
			matcher.appendReplacement(out, Matcher.quoteReplacement(value));
		}
		matcher.appendTail(out);
		return out.toString();
	}

	private static String required(ConnectorCall call, String name)
	{
		String value = call.messageSetting(name, null);
		if (value == null) throw config("message " + call.messageId() + " has no " + name);
		return value;
	}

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

	static int number(String value, String name, int defaultValue, int min, int max)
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

	static void close(Store store)
	{
		if (store == null) return;
		try
		{
			store.close();
		}
		catch (MessagingException e)
		{
			log.debug("IMAP connection closed with an error: {}", e.getClass().getSimpleName());
		}
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	private static ConnectorDescriptor descriptor(String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		properties.add(instance(SMTP_HOST, "SMTP host", PropertyDescriptor.Type.STRING, null, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Mail server of the outbound mails"));
		properties.add(instance(SMTP_PORT, "SMTP port", PropertyDescriptor.Type.INTEGER, null, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Default 587 (starttls), 465 (ssl)"));
		properties.add(instance(SMTP_SECURITY, "SMTP security", PropertyDescriptor.Type.CHOICE, "starttls", List.of("starttls", "ssl", "none"),
				PropertyDescriptor.Direction.OUTBOUND, order += 10, "starttls, ssl or none"));
		properties.add(instance(FROM, "Sender", PropertyDescriptor.Type.STRING, null, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Sender address of the outbound mails, e.g. Pontis <pontis@acme.com>"));
		properties.add(instance(IMAP_HOST, "IMAP host", PropertyDescriptor.Type.STRING, null, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Mail server of the polled folders"));
		properties.add(instance(IMAP_PORT, "IMAP port", PropertyDescriptor.Type.INTEGER, null, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Default 993 (ssl), 143"));
		properties.add(instance(IMAP_SECURITY, "IMAP security", PropertyDescriptor.Type.CHOICE, "ssl", List.of("ssl", "starttls", "none"),
				PropertyDescriptor.Direction.INBOUND, order += 10, "ssl, starttls or none"));
		properties.add(instance(USERNAME, "User", PropertyDescriptor.Type.STRING, null, null, null, order += 10, "Mailbox user (empty: no SMTP login)"));
		properties.add(instance(AUTH_TYPE, "Authentication", PropertyDescriptor.Type.CHOICE, "password", List.of("password", "oauth2"), null,
				order += 10, "password, or oauth2 (XOAUTH2 with a client credentials token: Microsoft 365, Google Workspace)"));
		properties.add(instance(PASSWORD, "Password", PropertyDescriptor.Type.SECRET, null, null, null, order += 10,
				"Password of the mailbox; oauth2: client secret"));
		properties.add(instance(TOKEN_URL, "OAuth2 token URL", PropertyDescriptor.Type.STRING, null, null, null, order += 10,
				"oauth2: token endpoint, e.g. https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token"));
		properties.add(instance(CLIENT_ID, "OAuth2 client ID", PropertyDescriptor.Type.STRING, null, null, null, order += 10, "oauth2: client ID"));
		properties.add(instance(SCOPE, "OAuth2 scope", PropertyDescriptor.Type.STRING, null, null, null, order += 10,
				"oauth2: scope, e.g. https://outlook.office365.com/.default"));
		properties.add(message(TO, "To", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Recipients, with {attribute} (a list attribute gives several), e.g. {assignee.email}"));
		properties.add(message(CC, "Cc", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10, "Copy recipients"));
		properties.add(message(BCC, "Bcc", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10, "Hidden recipients"));
		properties.add(message(REPLY_TO, "Reply to", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Reply address"));
		properties.add(message(SUBJECT, "Subject", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"Subject with {attribute}, e.g. Incident {number} resolved (else subject of the request)"));
		properties.add(message(FORMAT, "Format", PropertyDescriptor.Type.CHOICE, "text", PropertyDescriptor.Direction.OUTBOUND, order += 10,
				"text or html: body from text / html of the request, else the OUT body"));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: interval of the poll of the folder (at least 10 s)"));
		properties.add(message(POLL_PATH, "Polled folder", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: IMAP folder read, e.g. INBOX or INBOX/Tickets"));
		properties.add(message(MAX_MESSAGES, "Mails per poll", PropertyDescriptor.Type.INTEGER, "50", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Most mails read by one poll"));
		properties.add(message(MAX_SIZE, "Maximum size", PropertyDescriptor.Type.INTEGER, "10485760", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Bytes of a mail; beyond: moved to the error folder"));
		properties.add(message(ARCHIVE, "Archive folder", PropertyDescriptor.Type.STRING, "Pontis/Archive", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Folder of the delivered mails"));
		properties.add(message(ERROR, "Error folder", PropertyDescriptor.Type.STRING, "Pontis/Error", PropertyDescriptor.Direction.INBOUND,
				order += 10, "Folder of the refused or too large mails"));
		return new ConnectorDescriptor(NAME, "Mail (SMTP / IMAP)", version, ConnectorDescriptor.Directions.BOTH, "pontis-mail",
				"Outbound mails over SMTP with attachments; polled IMAP folders, mails moved to an archive folder", properties);
	}

	private static PropertyDescriptor instance(String name, String label, PropertyDescriptor.Type type, String defaultValue, List<String> choices,
			PropertyDescriptor.Direction direction, int order, String description)
	{
		boolean environment = !AUTH_TYPE.equals(name) && !SMTP_SECURITY.equals(name) && !IMAP_SECURITY.equals(name);
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, environment, order, description);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description)
	{
		List<String> choices = FORMAT.equals(name) ? List.of("text", "html") : null;
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, false, order, description);
	}
}

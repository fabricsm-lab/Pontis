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
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorFile;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.PontisConnector;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.GreenMailUtil;
import com.icegreen.greenmail.util.ServerSetup;
import jakarta.mail.Folder;
import jakarta.mail.Message;
import jakarta.mail.Session;
import jakarta.mail.Store;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeBodyPart;
import jakarta.mail.internet.MimeMessage;
import jakarta.mail.internet.MimeMultipart;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class MailConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private GreenMail mail;
	private MailConnector connector;

	@BeforeEach
	void start()
	{
		mail = new GreenMail(new ServerSetup[] { new ServerSetup(0, "127.0.0.1", "smtp"), new ServerSetup(0, "127.0.0.1", "imap") });
		mail.start();
		mail.setUser("pontis@acme.com", "pontis", "Mail-Pw-1");
		mail.setUser("ops@acme.com", "ops", "Ops-Pw-1");
		connector = new MailConnector("1.0.1");
	}

	@AfterEach
	void stop()
	{
		connector.close();
		mail.stop();
	}

	private Map<String, String> settings()
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("mail.smtp.host", "127.0.0.1");
		settings.put("mail.smtp.port", String.valueOf(mail.getSmtp().getPort()));
		settings.put("mail.smtp.security", "none");
		settings.put("mail.imap.host", "127.0.0.1");
		settings.put("mail.imap.port", String.valueOf(mail.getImap().getPort()));
		settings.put("mail.imap.security", "none");
		settings.put("mail.username", "pontis");
		settings.put("mail.password", "Mail-Pw-1");
		settings.put("mail.from", "Pontis <pontis@acme.com>");
		return settings;
	}

	private ConnectorCall call(String type, String body, Map<String, String> messageSettings, List<ConnectorFile> files)
	{
		return new ConnectorCall("mailbox", "CIF-2026-0190001", "NOTIFY", type, null, settings(), Set.of("mail.password"), messageSettings, Map.of(),
				body, "application/json", Duration.ofSeconds(10), null, null, files);
	}

	@Test
	void sendWithTemplatesAndAttachment() throws Exception
	{
		Map<String, String> notify = Map.of("mail.to", "{assignee}", "mail.cc", "{watchers}", "mail.subject", "Incident {number} resolved");
		ConnectorFile file = new ConnectorFile("report.txt", "text/plain", "all good".getBytes(StandardCharsets.UTF_8), "x");
		ConnectorResult sent = connector.execute(call("CreateEntry",
				"{\"assignee\":\"ops@acme.com\",\"watchers\":[\"a@acme.com\",\"b@acme.com\"],\"number\":\"INC0042\",\"text\":\"Resolved by Pontis\"}",
				notify, List.of(file)));
		assertTrue(sent.success(), String.valueOf(sent));
		assertEquals(3, MAPPER.readTree(sent.body()).path("recipients").asInt());
		assertTrue(mail.waitForIncomingEmail(5000, 3));
		MimeMessage received = mail.getReceivedMessagesForDomain("ops@acme.com")[0];
		assertEquals("Incident INC0042 resolved", received.getSubject());
		assertEquals("CIF-2026-0190001", received.getHeader("X-Pontis-Correlation-ID")[0]);
		String raw = GreenMailUtil.getWholeMessage(received);
		assertTrue(raw.contains("Resolved by Pontis") && raw.contains("report.txt"), raw);
	}

	@Test
	void headerInjectionAndBadAddressesAreRefused()
	{
		Map<String, String> notify = Map.of("mail.to", "{to}", "mail.subject", "{subject}");
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call("CreateEntry",
				"{\"to\":\"ops@acme.com\",\"subject\":\"Hi\\r\\nBcc: victim@evil.com\"}", notify, List.of()))).getCode());
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call("CreateEntry",
				"{\"to\":\"ops@acme.com\\nBcc: victim@evil.com\",\"subject\":\"Hi\"}", notify, List.of()))).getCode());
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(call("CreateEntry",
				"{\"to\":\"not an address\",\"subject\":\"Hi\"}", notify, List.of()))).getCode());
		assertEquals(0, mail.getReceivedMessages().length);
	}

	@Test
	void polledFolderAndArchive() throws Exception
	{
		Session session = Session.getInstance(new Properties());
		for (int i = 1; i <= 2; i++)
		{
			MimeMessage message = new MimeMessage(session);
			message.setFrom(new InternetAddress("customer@client.com"));
			message.setRecipient(Message.RecipientType.TO, new InternetAddress("pontis@acme.com"));
			message.setSubject("Ticket " + i);
			MimeMultipart multipart = new MimeMultipart();
			MimeBodyPart text = new MimeBodyPart();
			text.setText("Printer " + i + " is broken", "UTF-8");
			multipart.addBodyPart(text);
			MimeBodyPart attachment = new MimeBodyPart();
			attachment.setContent("photo", "image/png");
			attachment.setFileName("photo" + i + ".png");
			multipart.addBodyPart(attachment);
			message.setContent(multipart);
			message.saveChanges();
			mail.getUserManager().getUser("pontis").deliver(message);
		}
		assertTrue(mail.waitForIncomingEmail(5000, 2));

		Map<String, String> poll = new LinkedHashMap<>();
		poll.put("poll.interval", "30s");
		poll.put("poll.path", "INBOX");
		poll.put(PontisConnector.POLL_SINCE, "2026-12-11T00:00:00Z");
		ConnectorCall call = call("GetEntryList", null, poll, List.of());
		JsonNode items = MAPPER.readTree(connector.execute(call).body());
		assertEquals(2, items.size(), items.toString());
		JsonNode first = items.get(0);
		assertEquals("customer@client.com", first.path("from").asText());
		assertEquals("Ticket 1", first.path("subject").asText());
		assertTrue(first.path("text").asText().contains("Printer 1"));
		assertEquals("photo1.png", first.path("attachments").get(0).path("name").asText());
		assertTrue(first.hasNonNull("lastUpdate"));

		connector.polled(call, first.toString(), PontisConnector.ACCEPTED);
		connector.polled(call, items.get(1).toString(), PontisConnector.REFUSED);
		Store store = mail.getImap().createStore();
		store.connect("pontis", "Mail-Pw-1");
		try
		{
			assertEquals(0, store.getFolder("INBOX").getMessageCount());
			Folder archive = store.getFolder("Pontis/Archive");
			archive.open(Folder.READ_ONLY);
			assertEquals("Ticket 1", archive.getMessage(1).getSubject());
			assertEquals(1, store.getFolder("Pontis/Error").getMessageCount());
		}
		finally
		{
			store.close();
		}
		assertEquals(0, MAPPER.readTree(connector.execute(call).body()).size());
	}

	@Test
	void connectivityTestAndRefusedLogin()
	{
		List<TestStep> steps = connector.test(call("Test", null, Map.of(), List.of()));
		assertEquals(List.of("smtp", "imap"), steps.stream().map(TestStep::name).toList());
		assertTrue(steps.stream().allMatch(step -> TestStep.OK.equals(step.status())), steps.toString());

		Map<String, String> wrong = settings();
		wrong.put("mail.password", "wrong");
		ConnectorCall denied = new ConnectorCall("other", "c", "m", "GetEntryList", null, wrong, Set.of(), Map.of("poll.path", "INBOX"), Map.of(), null,
				null, Duration.ofSeconds(5), null, null, List.of());
		assertEquals("CIF-401", assertThrows(ConnectorException.class, () -> connector.execute(denied)).getCode());
	}
}

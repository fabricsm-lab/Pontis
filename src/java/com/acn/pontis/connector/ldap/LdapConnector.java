package com.acn.pontis.connector.ldap;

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
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.naming.AuthenticationException;
import javax.naming.CommunicationException;
import javax.naming.Context;
import javax.naming.InvalidNameException;
import javax.naming.NameAlreadyBoundException;
import javax.naming.NameNotFoundException;
import javax.naming.NamingEnumeration;
import javax.naming.NamingException;
import javax.naming.NoPermissionException;
import javax.naming.ServiceUnavailableException;
import javax.naming.SizeLimitExceededException;
import javax.naming.directory.Attribute;
import javax.naming.directory.Attributes;
import javax.naming.directory.BasicAttribute;
import javax.naming.directory.BasicAttributes;
import javax.naming.directory.DirContext;
import javax.naming.directory.InvalidAttributeValueException;
import javax.naming.directory.InvalidAttributesException;
import javax.naming.directory.ModificationItem;
import javax.naming.directory.SchemaViolationException;
import javax.naming.directory.SearchControls;
import javax.naming.directory.SearchResult;
import javax.naming.ldap.Control;
import javax.naming.ldap.InitialLdapContext;
import javax.naming.ldap.LdapContext;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.PagedResultsControl;
import javax.naming.ldap.PagedResultsResponseControl;
import javax.naming.ldap.Rdn;
import javax.naming.ldap.StartTlsRequest;
import javax.naming.ldap.StartTlsResponse;
import javax.net.ssl.SSLSocketFactory;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Connector <code>ldap</code> (feature <code>pontis-ldap</code>, D-122): LDAP directories and Active Directory, with
 * JNDI of the JDK (no library). GetEntry reads one entry, GetEntryList searches, CreateEntry adds an entry, UpdateEntry
 * modifies it (replace, add, remove values: group membership, account flags, password), DeleteEntry deletes it. Values
 * of the request reach a DN escaped as an RDN value (RFC 4514) and a filter escaped as a filter value (RFC 4515): a
 * request never changes the structure of a DN or a filter. An inbound asynchronous message with
 * <code>poll.interval</code> polls the changes (<code>modifyTimestamp</code> since the last poll).
 */
public class LdapConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "ldap";
	static final String URL = "ldap.url";
	static final String START_TLS = "ldap.startTls";
	static final String BIND_DN = "ldap.bindDn";
	static final String PASSWORD = "ldap.password";
	static final String BASE_DN = "ldap.baseDn";
	static final String BINARY = "ldap.binaryAttributes";
	static final String DN = "ldap.dn";
	static final String BASE = "ldap.base";
	static final String FILTER = "ldap.filter";
	static final String SCOPE = "ldap.scope";
	static final String ATTRIBUTES = "ldap.attributes";
	static final String OBJECT_CLASSES = "ldap.objectClasses";
	static final String MAX_RESULTS = "ldap.maxResults";
	static final String POLL_INTERVAL = "poll.interval";
	static final String POLL_PATH = "poll.path";

	private static final Logger log = LoggerFactory.getLogger(LdapConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{([A-Za-z_][A-Za-z0-9_.]*)\\}");
	private static final DateTimeFormatter GENERALIZED = DateTimeFormatter.ofPattern("yyyyMMddHHmmss'Z'").withZone(ZoneOffset.UTC);
	private static final Set<String> DEFAULT_BINARY = Set.of("objectGUID", "objectSid", "jpegPhoto", "thumbnailPhoto", "userCertificate");
	private static final int PAGE_SIZE = 500;

	private final ConnectorDescriptor descriptor;

	/**
	 * Create the connector.
	 *
	 * @param version version of the connector bundle
	 */
	public LdapConnector(String version)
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
		String type = call.messageType() != null ? call.messageType() : "";
		JsonNode request = request(call.body());
		boolean write = !"GetEntry".equals(type) && !"GetEntryList".equals(type);
		LdapContext context = connect(call);
		try
		{
			switch (type)
			{
				case "GetEntry":
					return read(call, context, request);
				case "GetEntryList":
					return search(call, context, request);
				case "CreateEntry":
					return create(call, context, request);
				case "UpdateEntry":
					return update(call, context, request);
				case "DeleteEntry":
					return delete(call, context, request);
				default:
					throw config("message type " + type + " not supported by ldap");
			}
		}
		catch (NamingException e)
		{
			throw failure(e, write);
		}
		finally
		{
			close(context);
		}
	}

	/**
	 * Connectivity test: <code>connect</code> (TCP, TLS), <code>auth</code> (bind), <code>baseDn</code> (the base entry
	 * can be read).
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		long start = System.nanoTime();
		LdapContext context = null;
		try
		{
			context = open(call);
			steps.add(TestStep.ok("connect", start, call.setting(URL, "")));
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed("connect", start, e));
			return steps;
		}
		start = System.nanoTime();
		try
		{
			bind(call, context);
			steps.add(TestStep.ok("auth", start, call.setting(BIND_DN, "anonymous")));
			start = System.nanoTime();
			String base = call.setting(BASE_DN, "");
			context.getAttributes(new LdapName(base), new String[] { "objectClass" });
			steps.add(TestStep.ok("baseDn", start, base));
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed(steps.size() == 1 ? "auth" : "baseDn", start, e));
		}
		catch (NamingException e)
		{
			steps.add(TestStep.failed(steps.size() == 1 ? "auth" : "baseDn", start, failure(e, false)));
		}
		finally
		{
			close(context);
		}
		return steps;
	}

	private ConnectorResult read(ConnectorCall call, LdapContext context, JsonNode request) throws NamingException
	{
		String[] attributes = attributeList(call);
		if (call.messageSetting(DN, null) != null)
		{
			LdapName dn = dn(call, call.messageSetting(DN, null), request);
			try
			{
				Attributes found = context.getAttributes(dn, attributes);
				return json(entry(dn.toString(), found, binary(call)));
			}
			catch (NameNotFoundException e)
			{
				return notFound("entry " + dn + " not found");
			}
		}
		List<ObjectNode> entries = find(call, context, request, 2, null);
		if (entries.isEmpty()) return notFound("no entry matches the filter");
		if (entries.size() > 1) throw new ConnectorException("CIF-409", "entry", "more than one entry matches the filter", false);
		return json(entries.get(0));
	}

	private ConnectorResult search(ConnectorCall call, LdapContext context, JsonNode request) throws NamingException
	{
		String since = call.messageSetting(PontisConnector.POLL_SINCE, null);
		int max = number(call.messageSetting(MAX_RESULTS, null), MAX_RESULTS, 1000, 1, 100000);
		ArrayNode list = MAPPER.createArrayNode();
		for (ObjectNode entry : find(call, context, request, max, since))
		{
			list.add(entry);
		}
		return json(list);
	}

	/**
	 * Search with paged results (Active Directory returns at most 1000 entries without them).
	 */
	private List<ObjectNode> find(ConnectorCall call, LdapContext context, JsonNode request, int max, String since) throws NamingException
	{
		boolean poll = since != null && call.messageSetting(POLL_PATH, null) != null;
		String filterTemplate = call.messageSetting(FILTER, poll ? "(objectClass=*)" : null);
		if (filterTemplate == null) throw config("message " + call.messageId() + " has no " + FILTER);
		String filter = filter(filterTemplate, request, call);
		if (poll)
		{
			// changes since the watermark; modifyTimestamp is in the answer for the order of the poll service
			String time = GENERALIZED.format(Instant.parse(since));
			filter = filterTemplate.contains("{since}") ? filter : "(&" + filter + "(modifyTimestamp>=" + time + "))";
		}
		String baseTemplate = poll ? call.messageSetting(POLL_PATH, "") : call.messageSetting(BASE, "");
		LdapName base = baseTemplate.isEmpty() || ".".equals(baseTemplate) ? new LdapName(call.setting(BASE_DN, ""))
				: dn(call, baseTemplate, request);

		SearchControls controls = new SearchControls();
		controls.setSearchScope(scope(call.messageSetting(SCOPE, "sub")));
		String[] attributes = attributeList(call);
		if (poll && attributes != null)
		{
			Set<String> withTime = new LinkedHashSet<>(List.of(attributes));
			withTime.add("modifyTimestamp");
			attributes = withTime.toArray(new String[0]);
		}
		else if (poll)
		{
			attributes = new String[] { "*", "modifyTimestamp" };
		}
		controls.setReturningAttributes(attributes);
		controls.setTimeLimit((int) Math.min(Integer.MAX_VALUE, call.timeout().toMillis()));

		Set<String> binary = binary(call);
		List<ObjectNode> entries = new ArrayList<>();
		byte[] cookie = null;
		try
		{
			do
			{
				context.setRequestControls(new Control[] { new PagedResultsControl(Math.min(PAGE_SIZE, max + 1), cookie, Control.NONCRITICAL) });
				NamingEnumeration<SearchResult> results = context.search(base, filter, controls);
				try
				{
					while (results.hasMore())
					{
						SearchResult result = results.next();
						if (entries.size() >= max)
						{
							throw new ConnectorException("CIF-413", "entries", "more than " + max + " entries (" + MAX_RESULTS + ")", false);
						}
						entries.add(entry(result.getNameInNamespace(), result.getAttributes(), binary));
					}
				}
				finally
				{
					results.close();
				}
				cookie = cookie(context.getResponseControls());
			}
			while (cookie != null && cookie.length > 0);
		}
		catch (IOException e)
		{
			throw new ConnectorException("CIF-502", "search", "paged search failed", false);
		}
		catch (NameNotFoundException e)
		{
			throw new ConnectorException("CIF-404", "base", "search base " + base + " not found", false);
		}
		catch (SizeLimitExceededException e)
		{
			throw new ConnectorException("CIF-413", "entries", "size limit of the server reached", false);
		}
		finally
		{
			context.setRequestControls(null);
		}
		return entries;
	}

	private ConnectorResult create(ConnectorCall call, LdapContext context, JsonNode request) throws NamingException
	{
		String template = call.messageSetting(DN, null);
		if (template == null) throw config("message " + call.messageId() + " has no " + DN);
		LdapName dn = dn(call, template, request);
		JsonNode values = request.has("attributes") ? request.get("attributes") : request;
		Attributes attributes = new BasicAttributes(true);
		String classes = call.messageSetting(OBJECT_CLASSES, null);
		if (classes != null)
		{
			Attribute objectClass = new BasicAttribute("objectClass");
			for (String name : classes.split(","))
			{
				if (!name.trim().isEmpty()) objectClass.add(name.trim());
			}
			attributes.put(objectClass);
		}
		Iterator<Map.Entry<String, JsonNode>> fields = values.fields();
		while (fields.hasNext())
		{
			Map.Entry<String, JsonNode> field = fields.next();
			if (field.getValue().isObject()) continue;
			attributes.put(attribute(field.getKey(), field.getValue()));
		}
		context.createSubcontext(dn, attributes).close();
		log.info("{} {}: entry added", call.interfaceId(), call.correlationId());
		return json(MAPPER.createObjectNode().put("dn", dn.toString()));
	}

	/**
	 * Modify an entry: <code>{"replace": {...}, "add": {...}, "remove": {...}}</code>; a request without these keys
	 * replaces its attributes. A value <code>null</code> or <code>[]</code> in <code>replace</code> removes the
	 * attribute, in <code>remove</code> removes all its values.
	 */
	private ConnectorResult update(ConnectorCall call, LdapContext context, JsonNode request) throws NamingException
	{
		String template = call.messageSetting(DN, null);
		if (template == null) throw config("message " + call.messageId() + " has no " + DN);
		LdapName dn = dn(call, template, request);
		List<ModificationItem> items = new ArrayList<>();
		boolean explicit = request.has("replace") || request.has("add") || request.has("remove");
		if (explicit)
		{
			modifications(items, request.get("replace"), DirContext.REPLACE_ATTRIBUTE);
			modifications(items, request.get("add"), DirContext.ADD_ATTRIBUTE);
			modifications(items, request.get("remove"), DirContext.REMOVE_ATTRIBUTE);
		}
		else
		{
			JsonNode values = request.has("attributes") ? request.get("attributes") : request;
			modifications(items, values, DirContext.REPLACE_ATTRIBUTE);
		}
		if (items.isEmpty()) throw new ConnectorException("CIF-400", "parameters", "nothing to modify", false);
		try
		{
			context.modifyAttributes(dn, items.toArray(new ModificationItem[0]));
		}
		catch (NameNotFoundException e)
		{
			return notFound("entry " + dn + " not found");
		}
		log.info("{} {}: entry modified ({} changes)", call.interfaceId(), call.correlationId(), items.size());
		return json(MAPPER.createObjectNode().put("dn", dn.toString()).put("modifications", items.size()));
	}

	private ConnectorResult delete(ConnectorCall call, LdapContext context, JsonNode request) throws NamingException
	{
		String template = call.messageSetting(DN, null);
		if (template == null) throw config("message " + call.messageId() + " has no " + DN);
		LdapName dn = dn(call, template, request);
		try
		{
			// JNDI deletes a missing leaf without error: read it first
			context.getAttributes(dn, new String[] { "objectClass" });
		}
		catch (NameNotFoundException e)
		{
			return notFound("entry " + dn + " not found");
		}
		context.destroySubcontext(dn);
		log.info("{} {}: entry deleted", call.interfaceId(), call.correlationId());
		return json(MAPPER.createObjectNode().put("dn", dn.toString()).put("deleted", true));
	}

	private static void modifications(List<ModificationItem> items, JsonNode values, int operation)
	{
		if (values == null || values.isNull()) return;
		if (!values.isObject()) throw new ConnectorException("CIF-400", "parameters", "modifications must be JSON objects", false);
		Iterator<Map.Entry<String, JsonNode>> fields = values.fields();
		while (fields.hasNext())
		{
			Map.Entry<String, JsonNode> field = fields.next();
			JsonNode value = field.getValue();
			boolean empty = value == null || value.isNull() || (value.isArray() && value.isEmpty());
			if (empty && operation == DirContext.ADD_ATTRIBUTE) continue;
			Attribute attribute = empty ? new BasicAttribute(field.getKey()) : attribute(field.getKey(), value);
			items.add(new ModificationItem(operation, attribute));
		}
	}

	/**
	 * An attribute from a JSON value: string, number, boolean or array of them. <code>unicodePwd</code> (Active
	 * Directory password) is encoded as the server expects it: quoted, UTF-16LE.
	 */
	static Attribute attribute(String name, JsonNode value)
	{
		if (!name.matches("[A-Za-z][A-Za-z0-9-]*(;[A-Za-z0-9-]+)*"))
		{
			throw new ConnectorException("CIF-400", "parameters", "attribute name not valid", false);
		}
		Attribute attribute = new BasicAttribute(name);
		List<JsonNode> list = new ArrayList<>();
		if (value.isArray()) value.forEach(list::add);
		else list.add(value);
		for (JsonNode item : list)
		{
			if (item.isContainerNode()) throw new ConnectorException("CIF-400", "parameters", "value of " + name + " is not a plain value", false);
			if ("unicodePwd".equalsIgnoreCase(name)) attribute.add(("\"" + item.asText() + "\"").getBytes(StandardCharsets.UTF_16LE));
			else attribute.add(item.asText());
		}
		return attribute;
	}

	private static ObjectNode entry(String dn, Attributes attributes, Set<String> binary) throws NamingException
	{
		ObjectNode entry = MAPPER.createObjectNode();
		entry.put("dn", dn);
		NamingEnumeration<? extends Attribute> all = attributes.getAll();
		try
		{
			while (all.hasMore())
			{
				Attribute attribute = all.next();
				String name = attribute.getID();
				if ("unicodePwd".equalsIgnoreCase(name) || "userPassword".equalsIgnoreCase(name)) continue;
				ArrayNode values = MAPPER.createArrayNode();
				NamingEnumeration<?> items = attribute.getAll();
				while (items.hasMore())
				{
					Object item = items.next();
					if (item instanceof byte[]) values.add(Base64.getEncoder().encodeToString((byte[]) item));
					else values.add(String.valueOf(item));
				}
				if ("modifyTimestamp".equalsIgnoreCase(name) && values.size() == 1)
				{
					entry.put("lastUpdate", isoTime(values.get(0).asText()));
				}
				if (values.size() == 1 && !binary.contains(name)) entry.set(name, values.get(0));
				else entry.set(name, values);
			}
		}
		finally
		{
			all.close();
		}
		return entry;
	}

	/**
	 * ISO-8601 time of an LDAP generalized time (<code>20261211103000Z</code>, <code>20261211103000.0Z</code>).
	 */
	static String isoTime(String generalized)
	{
		String text = generalized.replaceAll("\\.\\d+", "");
		try
		{
			return LocalDateTime.parse(text.substring(0, 14), DateTimeFormatter.ofPattern("yyyyMMddHHmmss")).toInstant(ZoneOffset.UTC).toString();
		}
		catch (DateTimeParseException | StringIndexOutOfBoundsException e)
		{
			return generalized;
		}
	}

	/**
	 * A DN from a template: each placeholder is one RDN value, escaped (RFC 4514); a relative DN is completed with
	 * the base DN of the instance.
	 */
	static LdapName dn(ConnectorCall call, String template, JsonNode request)
	{
		String text = resolve(template, request, call, true);
		String base = call.setting(BASE_DN, "");
		try
		{
			LdapName name = new LdapName(text);
			LdapName baseName = new LdapName(base);
			if (!base.isEmpty() && !name.startsWith(baseName))
			{
				name = (LdapName) new LdapName(base).addAll(name.getRdns());
			}
			return name;
		}
		catch (InvalidNameException e)
		{
			throw config("DN " + template + " not valid");
		}
	}

	/**
	 * A filter from a template: each placeholder is one assertion value, escaped (RFC 4515).
	 */
	static String filter(String template, JsonNode request, ConnectorCall call)
	{
		String since = call.messageSetting(PontisConnector.POLL_SINCE, null);
		String text = since != null ? template.replace("{since}", GENERALIZED.format(Instant.parse(since))) : template;
		String filter = resolve(text, request, call, false);
		return filter.startsWith("(") ? filter : "(" + filter + ")";
	}

	private static String resolve(String template, JsonNode request, ConnectorCall call, boolean dn)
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
			if (node == null || node.isNull() || node.isContainerNode())
			{
				throw new ConnectorException("CIF-400", "parameters", "placeholder {" + name + "} missing in the request", false);
			}
			String value = dn ? Rdn.escapeValue(node.asText()) : escapeFilter(node.asText());
			matcher.appendReplacement(out, Matcher.quoteReplacement(value));
		}
		matcher.appendTail(out);
		return out.toString();
	}

	/**
	 * Escape an assertion value of a search filter (RFC 4515).
	 *
	 * @param value value
	 * @return escaped value
	 */
	static String escapeFilter(String value)
	{
		StringBuilder out = new StringBuilder();
		for (char c : value.toCharArray())
		{
			switch (c)
			{
				case '\\':
					out.append("\\5c");
					break;
				case '*':
					out.append("\\2a");
					break;
				case '(':
					out.append("\\28");
					break;
				case ')':
					out.append("\\29");
					break;
				case '\0':
					out.append("\\00");
					break;
				default:
					out.append(c);
			}
		}
		return out.toString();
	}

	private static LdapContext connect(ConnectorCall call)
	{
		LdapContext context = open(call);
		try
		{
			bind(call, context);
			return context;
		}
		catch (RuntimeException e)
		{
			close(context);
			throw e;
		}
	}

	/**
	 * Open the connection without authentication (the bind follows, after StartTLS when asked).
	 */
	private static LdapContext open(ConnectorCall call)
	{
		String url = call.setting(URL, null);
		if (url == null || url.trim().isEmpty()) throw config(URL + " is missing");
		URI uri;
		try
		{
			uri = URI.create(url.trim());
		}
		catch (IllegalArgumentException e)
		{
			throw config(URL + " not valid");
		}
		if (!"ldap".equalsIgnoreCase(uri.getScheme()) && !"ldaps".equalsIgnoreCase(uri.getScheme()))
		{
			throw config(URL + " must start with ldap:// or ldaps://");
		}
		Hashtable<String, Object> env = new Hashtable<>();
		env.put(Context.INITIAL_CONTEXT_FACTORY, "com.sun.jndi.ldap.LdapCtxFactory");
		env.put(Context.PROVIDER_URL, url.trim());
		env.put(Context.REFERRAL, "ignore");
		env.put(Context.SECURITY_AUTHENTICATION, "none");
		long timeout = Math.max(1000, call.timeout().toMillis());
		env.put("com.sun.jndi.ldap.connect.timeout", String.valueOf(timeout));
		env.put("com.sun.jndi.ldap.read.timeout", String.valueOf(timeout));
		env.put("java.naming.ldap.attributes.binary", String.join(" ", binary(call)));
		boolean ldaps = "ldaps".equalsIgnoreCase(uri.getScheme());
		if (ldaps && call.trustCertificate() != null)
		{
			env.put("java.naming.ldap.factory.socket", TrustSocketFactory.class.getName());
		}
		ClassLoader loader = Thread.currentThread().getContextClassLoader();
		try
		{
			// JNDI loads the socket factory through the context class loader
			Thread.currentThread().setContextClassLoader(LdapConnector.class.getClassLoader());
			if (ldaps && call.trustCertificate() != null) TrustSocketFactory.use(TrustSocketFactory.context(call.trustCertificate()));
			LdapContext context = new InitialLdapContext(env, null);
			if (!ldaps && Boolean.parseBoolean(call.setting(START_TLS, "false")))
			{
				startTls(call, context);
			}
			return context;
		}
		catch (NamingException e)
		{
			throw failure(e, false);
		}
		finally
		{
			TrustSocketFactory.use(null);
			Thread.currentThread().setContextClassLoader(loader);
		}
	}

	private static void startTls(ConnectorCall call, LdapContext context) throws NamingException
	{
		StartTlsResponse tls = (StartTlsResponse) context.extendedOperation(new StartTlsRequest());
		try
		{
			SSLSocketFactory factory = call.trustCertificate() != null ? TrustSocketFactory.context(call.trustCertificate()).getSocketFactory()
					: (SSLSocketFactory) SSLSocketFactory.getDefault();
			tls.negotiate(factory);
		}
		catch (IOException e)
		{
			close(context);
			throw new ConnectorException("CIF-503", "tls", "StartTLS failed (" + e.getClass().getSimpleName() + ")", true, null, null);
		}
	}

	private static void bind(ConnectorCall call, LdapContext context)
	{
		String bindDn = call.setting(BIND_DN, null);
		if (bindDn == null || bindDn.trim().isEmpty()) return;
		String password = call.setting(PASSWORD, null);
		if (password == null) throw new ConnectorException("CIF-424", "secrets", PASSWORD + " is not set on this node", false);
		try
		{
			context.addToEnvironment(Context.SECURITY_AUTHENTICATION, "simple");
			context.addToEnvironment(Context.SECURITY_PRINCIPAL, bindDn.trim());
			context.addToEnvironment(Context.SECURITY_CREDENTIALS, password);
			context.reconnect(null);
		}
		catch (AuthenticationException e)
		{
			throw new ConnectorException("CIF-401", "auth", "bind of " + bindDn.trim() + " refused by the directory", false);
		}
		catch (NamingException e)
		{
			throw failure(e, false);
		}
	}

	private static byte[] cookie(Control[] controls)
	{
		if (controls == null) return null;
		for (Control control : controls)
		{
			if (control instanceof PagedResultsResponseControl) return ((PagedResultsResponseControl) control).getCookie();
		}
		return null;
	}

	private static String[] attributeList(ConnectorCall call)
	{
		String list = call.messageSetting(ATTRIBUTES, null);
		if (list == null || list.trim().isEmpty()) return null;
		List<String> names = new ArrayList<>();
		for (String name : list.split(","))
		{
			if (!name.trim().isEmpty()) names.add(name.trim());
		}
		return names.toArray(new String[0]);
	}

	private static Set<String> binary(ConnectorCall call)
	{
		Set<String> names = new LinkedHashSet<>(DEFAULT_BINARY);
		String extra = call.setting(BINARY, null);
		if (extra != null)
		{
			for (String name : extra.split("[,\\s]+"))
			{
				if (!name.isEmpty()) names.add(name);
			}
		}
		return names;
	}

	private static int scope(String scope)
	{
		switch (scope.trim().toLowerCase(Locale.ROOT))
		{
			case "base":
				return SearchControls.OBJECT_SCOPE;
			case "one":
				return SearchControls.ONELEVEL_SCOPE;
			case "sub":
				return SearchControls.SUBTREE_SCOPE;
			default:
				throw config(SCOPE + " must be base, one or sub");
		}
	}

	/**
	 * CIF code of a JNDI failure; only a failure before the call reached the directory is retried, or any failure of
	 * a read.
	 */
	static ConnectorException failure(NamingException e, boolean write)
	{
		String detail = e.getClass().getSimpleName();
		if (e instanceof AuthenticationException) return new ConnectorException("CIF-401", "auth", "authentication refused by the directory", false);
		if (e instanceof NoPermissionException) return new ConnectorException("CIF-403", "permission", "operation refused by the directory (" + detail + ")", false);
		if (e instanceof NameNotFoundException) return new ConnectorException("CIF-404", "entry", "entry not found", false);
		if (e instanceof NameAlreadyBoundException) return new ConnectorException("CIF-409", "entry", "entry already exists", false);
		if (e instanceof SchemaViolationException || e instanceof InvalidAttributeValueException || e instanceof InvalidAttributesException
				|| e instanceof InvalidNameException)
		{
			return new ConnectorException("CIF-400", "parameters", "refused by the directory (" + detail + ")", false);
		}
		if (e instanceof CommunicationException || e instanceof ServiceUnavailableException)
		{
			boolean timeout = String.valueOf(e.getMessage()).toLowerCase(Locale.ROOT).contains("timed out");
			if (timeout && write) return new ConnectorException("CIF-504", "timeout", "no answer of the directory within the timeout", false);
			return new ConnectorException(timeout ? "CIF-504" : "CIF-503", "connection", "directory not reachable (" + detail + ")", true, null, null);
		}
		return new ConnectorException("CIF-502", "ldap", "LDAP error (" + detail + ")", false);
	}

	private static JsonNode request(String body)
	{
		if (body == null || body.trim().isEmpty()) return MAPPER.createObjectNode();
		try
		{
			JsonNode node = MAPPER.readTree(body);
			if (!node.isObject()) throw new ConnectorException("CIF-400", "parameters", "the request of ldap must be a JSON object", false);
			return node;
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-400", "parameters", "the request of ldap must be JSON", false);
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

	private static void close(LdapContext context)
	{
		if (context == null) return;
		try
		{
			context.close();
		}
		catch (NamingException e)
		{
			log.debug("LDAP connection closed with an error: {}", e.getClass().getSimpleName());
		}
	}

	private static ConnectorResult json(JsonNode node)
	{
		return ConnectorResult.ok(200, Map.of(), node.toString(), "application/json");
	}

	private static ConnectorResult notFound(String message)
	{
		return ConnectorResult.fault(404, Map.of(), "{}", "application/json", new ConnectorException("CIF-404", "entry", message, false));
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}

	private static ConnectorDescriptor descriptor(String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		properties.add(instance(URL, "URL", PropertyDescriptor.Type.STRING, true, null, true, order += 10,
				"ldaps://host:636 or ldap://host:389 (several URLs separated by spaces: failover)"));
		properties.add(instance(START_TLS, "StartTLS", PropertyDescriptor.Type.BOOLEAN, false, "false", true, order += 10,
				"ldap:// only: switch to TLS before the bind"));
		properties.add(instance(BIND_DN, "Bind DN", PropertyDescriptor.Type.STRING, false, null, true, order += 10,
				"DN (or user@domain for Active Directory) of the service account; empty: anonymous"));
		properties.add(instance(PASSWORD, "Password", PropertyDescriptor.Type.SECRET, false, null, true, order += 10, "Password of the bind DN"));
		properties.add(instance(BASE_DN, "Base DN", PropertyDescriptor.Type.STRING, true, null, true, order += 10,
				"Base of the directory, e.g. dc=acme,dc=com; relative DNs of the messages are under it"));
		properties.add(instance(BINARY, "Binary attributes", PropertyDescriptor.Type.STRING, false, null, false, order += 10,
				"Attributes returned in base64 besides objectGUID, objectSid, jpegPhoto, thumbnailPhoto, userCertificate"));
		properties.add(message(DN, "DN", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"DN of the entry, relative to the base DN, with {attribute}, e.g. cn={userId},ou=Users"));
		properties.add(message(BASE, "Search base", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Search base relative to the base DN (empty: the base DN)"));
		properties.add(message(FILTER, "Filter", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Search filter with {attribute} (escaped), e.g. (&(objectClass=user)(sAMAccountName={userId}))"));
		properties.add(message(SCOPE, "Scope", PropertyDescriptor.Type.CHOICE, "sub", null, order += 10, "base, one or sub"));
		properties.add(message(ATTRIBUTES, "Attributes", PropertyDescriptor.Type.STRING, null, null, order += 10,
				"Attributes returned, separated by commas (empty: all user attributes)"));
		properties.add(message(OBJECT_CLASSES, "Object classes", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.OUTBOUND,
				order += 10, "CreateEntry: object classes of the new entry, e.g. top,person,organizationalPerson,user"));
		properties.add(message(MAX_RESULTS, "Maximum entries", PropertyDescriptor.Type.INTEGER, "1000", null, order += 10,
				"GetEntryList: most entries; beyond: CIF-413"));
		properties.add(message(POLL_INTERVAL, "Poll interval", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND,
				order += 10, "Inbound message: interval of the poll of the changes (at least 10 s)"));
		properties.add(message(POLL_PATH, "Polled base", PropertyDescriptor.Type.STRING, null, PropertyDescriptor.Direction.INBOUND, order += 10,
				"Inbound message: search base of the changes (relative to the base DN, . for the base DN); ldap.filter selects the entries"));
		return new ConnectorDescriptor(NAME, "LDAP / Active Directory", version, ConnectorDescriptor.Directions.BOTH, "pontis-ldap",
				"Accounts and groups in LDAP directories and Active Directory: read, search, add, modify, delete; polled changes", properties);
	}

	private static PropertyDescriptor instance(String name, String label, PropertyDescriptor.Type type, boolean mandatory, String defaultValue,
			boolean environmentSpecific, int order, String description)
	{
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.INSTANCE, PropertyDescriptor.Scope.CALL, null, mandatory,
				defaultValue, null, null, environmentSpecific, order, description);
	}

	private static PropertyDescriptor message(String name, String label, PropertyDescriptor.Type type, String defaultValue,
			PropertyDescriptor.Direction direction, int order, String description)
	{
		List<String> choices = SCOPE.equals(name) ? List.of("base", "one", "sub") : null;
		return new PropertyDescriptor(name, label, type, PropertyDescriptor.Level.MESSAGE, PropertyDescriptor.Scope.CALL, direction, false,
				defaultValue, choices, null, false, order, description);
	}
}

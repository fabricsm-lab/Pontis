package com.acn.pontis.connector.jdbc;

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
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Connector <code>jdbc</code> (feature <code>pontis-jdbc</code>, D-118): one SQL statement per message on the
 * database of the connector instance, through a HikariCP pool per profile.
 * <ul>
 * <li>The message setting <code>sql</code> holds the statement with named parameters <code>:name</code>, bound from
 * the request (the JSON object rendered by OUT; dotted paths); the values are never written into the SQL.</li>
 * <li>Query: GetEntry gives the first row (none: CIF-404), GetEntryList the rows as an array (more than
 * <code>jdbc.maxRows</code>: CIF-413). Columns as JSON fields (<code>jdbc.columnCase</code>, default lower case).</li>
 * <li>INSERT / UPDATE / DELETE: <code>{"updateCount": n}</code>, plus <code>generatedKeys</code> when
 * <code>jdbc.generatedKeys</code> names the key columns; UpdateEntry and DeleteEntry without row: CIF-404.</li>
 * <li>Procedure (<code>{call p(:a, :b)}</code>, PL/SQL block): the OUT parameters named in
 * <code>jdbc.outParameters</code> (<code>name:TYPE</code>) as fields of the answer, a result set as
 * <code>rows</code>.</li>
 * <li>One transaction per call; statement timeout = timeout of the call. Errors: constraint violation CIF-409,
 * timeout CIF-504 (retried), connection or transient failure CIF-503 (retried), other SQL errors CIF-502.</li>
 * </ul>
 */
public class JdbcConnector implements PontisConnector
{
	/** Name of the connector in the catalog. */
	public static final String NAME = "jdbc";
	static final String URL = "jdbc.url";
	static final String DRIVER = "jdbc.driver";
	static final String USERNAME = "jdbc.username";
	static final String PASSWORD = "jdbc.password";
	static final String SCHEMA = "jdbc.schema";
	static final String POOL_MAX_SIZE = "jdbc.pool.maxSize";
	static final String TEST_QUERY = "jdbc.testQuery";
	static final String COLUMN_CASE = "jdbc.columnCase";
	static final String SQL = "sql";
	static final String MAX_ROWS = "jdbc.maxRows";
	static final String GENERATED_KEYS = "jdbc.generatedKeys";
	static final String OUT_PARAMETERS = "jdbc.outParameters";

	private static final Logger log = LoggerFactory.getLogger(JdbcConnector.class);
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private final ConnectorDescriptor descriptor;
	private final JdbcPools pools = new JdbcPools();

	/**
	 * Create the connector.
	 *
	 * @param version version of the connector bundle
	 */
	public JdbcConnector(String version)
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
		NamedSql sql;
		try
		{
			sql = NamedSql.parse(call.messageSetting(SQL, null));
		}
		catch (IllegalArgumentException e)
		{
			throw JdbcPools.config("message " + call.messageId() + ": " + e.getMessage());
		}
		JsonNode request = request(call.body());
		HikariDataSource dataSource = pools.get(call);

		long start = System.nanoTime();
		try (Connection connection = dataSource.getConnection())
		{
			try
			{
				ConnectorResult result = sql.isCall() ? call(call, connection, sql, request) : statement(call, connection, sql, request);
				connection.commit();
				log.debug("{} {}: {} in {} ms", call.interfaceId(), call.correlationId(), call.messageType(), (System.nanoTime() - start) / 1000000);
				return result;
			}
			catch (SQLException | RuntimeException e)
			{
				rollback(connection);
				throw e;
			}
		}
		catch (SQLException e)
		{
			throw failure(call, e);
		}
	}

	/**
	 * Connectivity test: <code>driver</code> (pool with the driver of the URL), <code>connect</code> (a connection,
	 * checked valid; database product and version) and <code>query</code> (<code>jdbc.testQuery</code>, when set).
	 */
	@Override
	public List<TestStep> test(ConnectorCall call)
	{
		List<TestStep> steps = new ArrayList<>();
		long start = System.nanoTime();
		String url = call.setting(URL, "");
		String driver = call.setting(DRIVER, JdbcPools.driver(url));
		Connection direct;
		try
		{
			direct = pools.connect(call);
			steps.add(TestStep.ok("driver", start, driver));
		}
		catch (ConnectorException e)
		{
			steps.add(TestStep.failed("driver", start, e));
			return steps;
		}
		catch (SQLException e)
		{
			steps.add(TestStep.ok("driver", start, driver));
			steps.add(TestStep.failed("connect", start, failure(call, e)));
			return steps;
		}

		start = System.nanoTime();
		try (Connection connection = direct)
		{
			if (!connection.isValid(5)) throw new SQLRecoverableException("connection not valid");
			DatabaseMetaData meta = connection.getMetaData();
			steps.add(TestStep.ok("connect", start, meta.getDatabaseProductName() + " " + meta.getDatabaseProductVersion().split("\n")[0]));
			String query = call.setting(TEST_QUERY, null);
			if (query == null)
			{
				steps.add(TestStep.skipped("query", "no " + TEST_QUERY));
				return steps;
			}
			start = System.nanoTime();
			try (Statement statement = connection.createStatement())
			{
				statement.setQueryTimeout(seconds(call));
				statement.execute(query);
				steps.add(TestStep.ok("query", start, null));
			}
			finally
			{
				rollback(connection);
			}
		}
		catch (SQLException e)
		{
			steps.add(TestStep.failed(steps.size() == 1 ? "connect" : "query", start, failure(call, e)));
		}
		return steps;
	}

	/**
	 * Close the pools (bundle stopped).
	 */
	public void close()
	{
		pools.close();
	}

	private ConnectorResult statement(ConnectorCall call, Connection connection, NamedSql sql, JsonNode request) throws SQLException
	{
		String[] keys = keys(call);
		try (PreparedStatement statement = keys.length > 0 ? connection.prepareStatement(sql.sql(), keys) : connection.prepareStatement(sql.sql()))
		{
			statement.setQueryTimeout(seconds(call));
			bind(statement, sql.names(), request, Map.of());
			int maxRows = maxRows(call);
			if (sql.isQuery()) statement.setMaxRows(maxRows + 1);
			// rows per round trip (the Oracle driver reads 10 by default)
			statement.setFetchSize(Math.min(maxRows + 1, 500));
			boolean hasRows = statement.execute();
			if (hasRows)
			{
				ArrayNode rows;
				try (ResultSet resultSet = statement.getResultSet())
				{
					rows = rows(call, resultSet, maxRows);
				}
				if ("GetEntry".equals(call.messageType()))
				{
					if (rows.isEmpty()) return notFound("no row for the request");
					return json(rows.get(0));
				}
				return json(rows);
			}

			int count = statement.getUpdateCount();
			if (count == 0 && ("UpdateEntry".equals(call.messageType()) || "DeleteEntry".equals(call.messageType())))
			{
				return notFound("no row " + ("UpdateEntry".equals(call.messageType()) ? "updated" : "deleted"));
			}
			ObjectNode answer = MAPPER.createObjectNode();
			answer.put("updateCount", count);
			if (keys.length > 0)
			{
				try (ResultSet generated = statement.getGeneratedKeys())
				{
					answer.set("generatedKeys", rows(call, generated, maxRows));
				}
			}
			return json(answer);
		}
	}

	private ConnectorResult call(ConnectorCall call, Connection connection, NamedSql sql, JsonNode request) throws SQLException
	{
		Map<String, Integer> outs = outParameters(call);
		try (CallableStatement statement = connection.prepareCall(sql.sql()))
		{
			statement.setQueryTimeout(seconds(call));
			bind(statement, sql.names(), request, outs);
			for (int i = 0; i < sql.names().size(); i++)
			{
				Integer type = outs.get(sql.names().get(i));
				if (type != null) statement.registerOutParameter(i + 1, type);
			}
			boolean hasRows = statement.execute();
			ObjectNode answer = MAPPER.createObjectNode();
			// rows first, then the OUT parameters, the result set still open (some drivers close them together)
			ResultSet resultSet = hasRows ? statement.getResultSet() : null;
			try
			{
				if (resultSet != null) answer.set("rows", rows(call, resultSet, maxRows(call)));
				for (int i = 0; i < sql.names().size(); i++)
				{
					String name = sql.names().get(i);
					if (outs.containsKey(name)) answer.set(name, value(statement.getObject(i + 1)));
				}
			}
			finally
			{
				if (resultSet != null) resultSet.close();
			}
			return json(answer);
		}
	}

	/**
	 * Bind the values of the request; a parameter missing in the request is an error, an explicit null is bound as
	 * NULL. A pure OUT parameter (not in the request) is not bound.
	 */
	private static void bind(PreparedStatement statement, List<String> names, JsonNode request, Map<String, Integer> outs) throws SQLException
	{
		for (int i = 0; i < names.size(); i++)
		{
			String name = names.get(i);
			JsonNode value = at(request, name);
			if (value == null)
			{
				if (outs.containsKey(name)) continue;
				throw new ConnectorException("CIF-400", "parameters", "parameter " + name + " missing in the request", false);
			}
			int index = i + 1;
			if (value.isNull()) statement.setNull(index, Types.VARCHAR);
			else if (value.isBoolean()) statement.setBoolean(index, value.booleanValue());
			else if (value.isIntegralNumber() && value.canConvertToLong()) statement.setLong(index, value.longValue());
			else if (value.isNumber()) statement.setBigDecimal(index, value.decimalValue());
			else if (value.isTextual()) statement.setString(index, value.textValue());
			else statement.setString(index, value.toString());
		}
	}

	private static ArrayNode rows(ConnectorCall call, ResultSet resultSet, int maxRows) throws SQLException
	{
		ResultSetMetaData meta = resultSet.getMetaData();
		String[] columns = new String[meta.getColumnCount()];
		String columnCase = call.setting(COLUMN_CASE, "lower");
		for (int c = 0; c < columns.length; c++)
		{
			String label = meta.getColumnLabel(c + 1);
			columns[c] = "upper".equalsIgnoreCase(columnCase) ? label.toUpperCase(Locale.ROOT)
					: "asis".equalsIgnoreCase(columnCase) ? label : label.toLowerCase(Locale.ROOT);
		}
		ArrayNode rows = MAPPER.createArrayNode();
		while (resultSet.next())
		{
			if (rows.size() >= maxRows)
			{
				throw new ConnectorException("CIF-413", "rows", "more than " + maxRows + " rows (" + MAX_ROWS + ")", false);
			}
			ObjectNode row = rows.addObject();
			for (int c = 0; c < columns.length; c++)
			{
				row.set(columns[c], value(resultSet.getObject(c + 1)));
			}
		}
		return rows;
	}

	private static JsonNode value(Object value) throws SQLException
	{
		if (value == null) return MAPPER.nullNode();
		if (value instanceof Boolean) return MAPPER.getNodeFactory().booleanNode((Boolean) value);
		if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte)
		{
			return MAPPER.getNodeFactory().numberNode(((Number) value).longValue());
		}
		if (value instanceof BigDecimal) return MAPPER.getNodeFactory().numberNode(((BigDecimal) value).stripTrailingZeros());
		if (value instanceof Number) return MAPPER.getNodeFactory().numberNode(new BigDecimal(value.toString()));
		if (value instanceof Timestamp) return MAPPER.getNodeFactory().textNode(((Timestamp) value).toInstant().toString());
		if (value instanceof Date) return MAPPER.getNodeFactory().textNode(((Date) value).toLocalDate().toString());
		if (value instanceof OffsetDateTime) return MAPPER.getNodeFactory().textNode(((OffsetDateTime) value).toInstant().toString());
		if (value instanceof ZonedDateTime) return MAPPER.getNodeFactory().textNode(((ZonedDateTime) value).toInstant().toString());
		if (value instanceof TemporalAccessor) return MAPPER.getNodeFactory().textNode(value.toString());
		if (value instanceof Clob) return MAPPER.getNodeFactory().textNode(clob((Clob) value));
		if (value instanceof Blob) return MAPPER.getNodeFactory().textNode(Base64.getEncoder().encodeToString(((Blob) value).getBytes(1, (int) ((Blob) value).length())));
		if (value instanceof byte[]) return MAPPER.getNodeFactory().textNode(Base64.getEncoder().encodeToString((byte[]) value));
		return MAPPER.getNodeFactory().textNode(value.toString());
	}

	private static String clob(Clob clob) throws SQLException
	{
		StringBuilder text = new StringBuilder();
		char[] buffer = new char[4096];
		try (Reader reader = clob.getCharacterStream())
		{
			int read;
			while ((read = reader.read(buffer)) > 0) text.append(buffer, 0, read);
		}
		catch (IOException e)
		{
			throw new SQLException("CLOB not read", e);
		}
		return text.toString();
	}

	private static JsonNode request(String body)
	{
		if (body == null || body.trim().isEmpty()) return MAPPER.createObjectNode();
		try
		{
			JsonNode node = MAPPER.readTree(body);
			if (node == null || !node.isObject()) throw new ConnectorException("CIF-400", "parameters", "the request of a jdbc message must be a JSON object", false);
			return node;
		}
		catch (JsonProcessingException e)
		{
			throw new ConnectorException("CIF-400", "parameters", "the request of a jdbc message must be JSON", false);
		}
	}

	private static JsonNode at(JsonNode root, String path)
	{
		JsonNode node = root;
		for (String step : path.split("\\."))
		{
			if (node == null || !node.isObject()) return null;
			node = node.get(step);
		}
		return node;
	}

	private static String[] keys(ConnectorCall call)
	{
		String keys = call.messageSetting(GENERATED_KEYS, null);
		if (keys == null) return new String[0];
		return keys.trim().split("\\s*,\\s*");
	}

	private static Map<String, Integer> outParameters(ConnectorCall call)
	{
		Map<String, Integer> outs = new LinkedHashMap<>();
		String value = call.messageSetting(OUT_PARAMETERS, null);
		if (value == null) return outs;
		for (String item : value.trim().split("\\s*,\\s*"))
		{
			String[] parts = item.split("\\s*:\\s*");
			try
			{
				outs.put(parts[0], parts.length > 1 ? JDBCType.valueOf(parts[1].toUpperCase(Locale.ROOT)).getVendorTypeNumber() : Types.VARCHAR);
			}
			catch (IllegalArgumentException e)
			{
				throw JdbcPools.config(OUT_PARAMETERS + ": unknown SQL type in '" + item + "'");
			}
		}
		return outs;
	}

	private static int maxRows(ConnectorCall call)
	{
		try
		{
			return Math.max(1, Integer.parseInt(call.messageSetting(MAX_ROWS, "1000").trim()));
		}
		catch (NumberFormatException e)
		{
			throw JdbcPools.config(MAX_ROWS + " is not a number");
		}
	}

	private static int seconds(ConnectorCall call)
	{
		return (int) Math.max(1, (call.timeout().toMillis() + 999) / 1000);
	}

	private static ConnectorResult json(JsonNode node)
	{
		return ConnectorResult.ok(200, Map.of(), node.toString(), "application/json");
	}

	private static ConnectorResult notFound(String message)
	{
		return ConnectorResult.fault(404, Map.of(), "{}", "application/json", new ConnectorException("CIF-404", "record", message, false));
	}

	private static void rollback(Connection connection)
	{
		try
		{
			connection.rollback();
		}
		catch (SQLException e)
		{
			// the connection is evicted by the pool when broken
		}
	}

	/**
	 * CIF code of an SQL error. The text keeps the SQL state and the vendor code; the message of the database is kept
	 * only outside constraint violations (they may quote the values of the record).
	 */
	static ConnectorException failure(ConnectorCall call, SQLException e)
	{
		String state = e.getSQLState() != null ? e.getSQLState() : "";
		String code = "SQLState " + (state.isEmpty() ? "-" : state) + ", error " + e.getErrorCode();
		if (e instanceof SQLIntegrityConstraintViolationException || state.startsWith("23"))
		{
			return new ConnectorException("CIF-409", "constraint", "constraint violated (" + code + ")", false);
		}
		String text = e.getMessage() != null ? e.getMessage().split("\n")[0] : e.getClass().getSimpleName();
		if (text.length() > 200) text = text.substring(0, 200) + "...";
		if (e instanceof SQLTimeoutException || "HYT00".equals(state))
		{
			return new ConnectorException("CIF-504", "timeout", "statement timeout (" + code + ")", true, null, null);
		}
		if (e instanceof SQLTransientException || e instanceof SQLRecoverableException || e instanceof SQLNonTransientConnectionException
				|| state.startsWith("08") || state.startsWith("40") || oracleNetwork(e))
		{
			return new ConnectorException("CIF-503", "database", "database not available: " + text + " (" + code + ")", true, null, null);
		}
		return new ConnectorException("CIF-502", "database", text + " (" + code + ")", false);
	}

	/**
	 * Oracle network errors (SQLState 66000 / 61000 with a TNS code, or an I/O error code of the driver).
	 */
	private static boolean oracleNetwork(SQLException e)
	{
		int code = e.getErrorCode();
		return (code >= 12500 && code < 12700) || code == 17002 || code == 17008 || code == 17410 || code == 3113 || code == 3114;
	}

	private static ConnectorDescriptor descriptor(String version)
	{
		List<PropertyDescriptor> properties = new ArrayList<>();
		int order = 100;
		properties.add(instance(URL, "JDBC URL", PropertyDescriptor.Type.STRING, true, null, null, true, order += 10,
				"e.g. jdbc:oracle:thin:@//db-host:1521/SERVICE"));
		properties.add(instance(DRIVER, "JDBC driver", PropertyDescriptor.Type.STRING, false, null, null, false, order += 10,
				"Driver class; default from the URL (oracle, sqlserver, postgresql, mysql, mariadb, db2, h2)"));
		properties.add(instance(USERNAME, "Database user", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10, "Database user"));
		properties.add(instance(PASSWORD, "Database password", PropertyDescriptor.Type.SECRET, false, null, null, true, order += 10,
				"Password of the database user"));
		properties.add(instance(SCHEMA, "Schema", PropertyDescriptor.Type.STRING, false, null, null, true, order += 10, "Default schema of the connections"));
		properties.add(instance(POOL_MAX_SIZE, "Pool size", PropertyDescriptor.Type.INTEGER, false, "5", null, false, order += 10,
				"Most open connections of the profile"));
		properties.add(instance(TEST_QUERY, "Test query", PropertyDescriptor.Type.STRING, false, null, null, false, order += 10,
				"Query of the connectivity test, e.g. SELECT 1 FROM DUAL"));
		properties.add(instance(COLUMN_CASE, "Column names", PropertyDescriptor.Type.CHOICE, false, "lower", List.of("lower", "upper", "asis"), false,
				order += 10, "Case of the column names in the answer"));
		properties.add(message(SQL, "SQL", PropertyDescriptor.Type.STRING, null, order += 10,
				"Statement with named parameters :name bound from the request, e.g. SELECT * FROM grants WHERE user_id = :userId"));
		properties.add(message(MAX_ROWS, "Maximum rows", PropertyDescriptor.Type.INTEGER, "1000", order += 10, "Beyond: FAILED CIF-413"));
		properties.add(message(GENERATED_KEYS, "Generated keys", PropertyDescriptor.Type.STRING, null, order += 10,
				"INSERT: key columns returned in generatedKeys, e.g. ID"));
		properties.add(message(OUT_PARAMETERS, "OUT parameters", PropertyDescriptor.Type.STRING, null, order += 10,
				"Procedure: OUT parameters with their SQL type, e.g. status:VARCHAR,grantId:NUMERIC"));
		return new ConnectorDescriptor(NAME, "JDBC (SQL databases)", version, ConnectorDescriptor.Directions.OUTBOUND, "pontis-jdbc",
				"Queries, updates and procedures on SQL databases (Oracle, SQL Server, PostgreSQL, MySQL, DB2)", properties);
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

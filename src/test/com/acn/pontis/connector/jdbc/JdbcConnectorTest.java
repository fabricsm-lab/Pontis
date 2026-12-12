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
import com.acn.pontis.api.connector.ConnectorException;
import com.acn.pontis.api.connector.ConnectorResult;
import com.acn.pontis.api.connector.TestStep;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class JdbcConnectorTest
{
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private final String url = "jdbc:h2:mem:grants-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
	private JdbcConnector connector;
	private Connection keeper;

	@BeforeEach
	void start() throws SQLException
	{
		keeper = DriverManager.getConnection(url, "sa", "Db-Pw-1");
		try (Statement statement = keeper.createStatement())
		{
			statement.execute("CREATE TABLE grants (id BIGINT AUTO_INCREMENT PRIMARY KEY, user_id VARCHAR(20) NOT NULL, role VARCHAR(40) NOT NULL, "
					+ "granted_at TIMESTAMP WITH TIME ZONE, quota DECIMAL(10,2), active BOOLEAN, CONSTRAINT uk_grant UNIQUE (user_id, role))");
			statement.execute("INSERT INTO grants (user_id, role, granted_at, quota, active) VALUES ('u17', 'dba', TIMESTAMP WITH TIME ZONE "
					+ "'2026-12-11 10:00:00+00', 12.50, TRUE)");
			statement.execute("INSERT INTO grants (user_id, role, quota, active) VALUES ('u17', 'reader', NULL, FALSE)");
		}
		connector = new JdbcConnector("1.0.1");
	}

	@AfterEach
	void stop() throws SQLException
	{
		connector.close();
		keeper.close();
	}

	private ConnectorCall call(String type, String sql, String body, Map<String, String> extra)
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("jdbc.url", url);
		settings.put("jdbc.username", "sa");
		settings.put("jdbc.password", "Db-Pw-1");
		Map<String, String> messageSettings = new LinkedHashMap<>(extra);
		if (sql != null) messageSettings.put("sql", sql);
		return new ConnectorCall("db_grants", "CIF-2026-0120001", "M_" + type, type, null, settings, Set.of("jdbc.password"), messageSettings, Map.of(),
				body, "application/json", Duration.ofSeconds(5), null, null);
	}

	@Test
	void queriesGiveRowsAsJson() throws Exception
	{
		ConnectorResult one = connector.execute(call("GetEntry", "SELECT id, user_id, role, granted_at, quota, active FROM grants "
				+ "WHERE user_id = :user.id AND role = :role", "{\"user\":{\"id\":\"u17\"},\"role\":\"dba\"}", Map.of()));
		assertTrue(one.success());
		JsonNode row = MAPPER.readTree(one.body());
		assertEquals("u17", row.path("user_id").asText());
		assertEquals("2026-12-11T10:00:00Z", row.path("granted_at").asText());
		assertEquals(new BigDecimal("12.5"), row.path("quota").decimalValue());
		assertTrue(row.path("active").asBoolean());

		ConnectorResult all = connector.execute(call("GetEntryList", "SELECT role, quota FROM grants WHERE user_id = :userId ORDER BY role",
				"{\"userId\":\"u17\"}", Map.of()));
		JsonNode rows = MAPPER.readTree(all.body());
		assertEquals(2, rows.size());
		assertTrue(rows.get(1).path("quota").isNull());

		ConnectorResult none = connector.execute(call("GetEntry", "SELECT * FROM grants WHERE user_id = :userId", "{\"userId\":\"nobody\"}", Map.of()));
		assertFalse(none.success());
		assertEquals("CIF-404", none.failure().getCode());

		ConnectorException tooMany = assertThrows(ConnectorException.class, () -> connector.execute(call("GetEntryList",
				"SELECT * FROM grants", "{}", Map.of("jdbc.maxRows", "1"))));
		assertEquals("CIF-413", tooMany.getCode());
	}

	@Test
	void updatesAreCommittedAndCounted() throws Exception
	{
		ConnectorResult created = connector.execute(call("CreateEntry", "INSERT INTO grants (user_id, role, quota, active) VALUES (:userId, :role, :quota, :active)",
				"{\"userId\":\"u18\",\"role\":\"dev\",\"quota\":3.75,\"active\":true}", Map.of("jdbc.generatedKeys", "ID")));
		JsonNode answer = MAPPER.readTree(created.body());
		assertEquals(1, answer.path("updateCount").asInt());
		assertEquals(3, answer.path("generatedKeys").get(0).path("id").asInt());

		try (Statement statement = keeper.createStatement())
		{
			ResultSet resultSet = statement.executeQuery("SELECT quota FROM grants WHERE user_id = 'u18'");
			assertTrue(resultSet.next(), "committed");
			assertEquals(0, new BigDecimal("3.75").compareTo(resultSet.getBigDecimal(1)));
		}

		ConnectorResult updated = connector.execute(call("UpdateEntry", "UPDATE grants SET active = :active WHERE user_id = :userId",
				"{\"active\":false,\"userId\":\"u17\"}", Map.of()));
		assertEquals(2, MAPPER.readTree(updated.body()).path("updateCount").asInt());

		ConnectorResult missing = connector.execute(call("DeleteEntry", "DELETE FROM grants WHERE user_id = :userId", "{\"userId\":\"nobody\"}", Map.of()));
		assertEquals("CIF-404", missing.failure().getCode());
	}

	@Test
	void valuesAreBoundNeverWrittenIntoTheSql() throws Exception
	{
		ConnectorResult result = connector.execute(call("GetEntryList", "SELECT role FROM grants WHERE user_id = :userId",
				"{\"userId\":\"u17' OR '1'='1\"}", Map.of()));
		assertEquals(0, MAPPER.readTree(result.body()).size());

		ConnectorException missing = assertThrows(ConnectorException.class, () -> connector.execute(call("GetEntry",
				"SELECT * FROM grants WHERE user_id = :userId", "{}", Map.of())));
		assertEquals("CIF-400", missing.getCode());
		assertTrue(missing.getMessage().contains("userId"));
	}

	@Test
	void errorsAreMappedAndTheTransactionRolledBack() throws Exception
	{
		ConnectorException duplicate = assertThrows(ConnectorException.class, () -> connector.execute(call("CreateEntry",
				"INSERT INTO grants (user_id, role) VALUES (:userId, :role)", "{\"userId\":\"u17\",\"role\":\"dba\"}", Map.of())));
		assertEquals("CIF-409", duplicate.getCode());
		assertFalse(duplicate.isRetryable());
		assertFalse(duplicate.getMessage().contains("u17"), "values of the record never in the error");

		ConnectorException wrong = assertThrows(ConnectorException.class, () -> connector.execute(call("GetEntry",
				"SELECT nothing FROM grants", "{}", Map.of())));
		assertEquals("CIF-502", wrong.getCode());

		ConnectorException noSql = assertThrows(ConnectorException.class, () -> connector.execute(call("GetEntry", null, "{}", Map.of())));
		assertEquals("CIF-400", noSql.getCode());

		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("jdbc.url", "jdbc:unknowndb://host/db");
		ConnectorCall unknown = new ConnectorCall("other", "c", "m", "GetEntry", null, settings, Set.of(), Map.of("sql", "SELECT 1"), Map.of(), "{}",
				null, Duration.ofSeconds(2), null, null);
		assertEquals("CIF-400", assertThrows(ConnectorException.class, () -> connector.execute(unknown)).getCode());
		settings.put("jdbc.driver", "com.example.MissingDriver");
		ConnectorCall missingDriver = new ConnectorCall("other", "c", "m", "GetEntry", null, settings, Set.of(), Map.of("sql", "SELECT 1"), Map.of(),
				"{}", null, Duration.ofSeconds(2), null, null);
		assertEquals("CIF-503", assertThrows(ConnectorException.class, () -> connector.execute(missingDriver)).getCode());
	}

	@Test
	void procedureCallWithRows() throws Exception
	{
		// H2 has no real OUT parameters (jdbc.outParameters is checked on a database that has them)
		ConnectorResult result = connector.execute(call("GetEntry", "CALL UPPER(:name)", "{\"name\":\"grant\"}", Map.of()));
		JsonNode rows = MAPPER.readTree(result.body()).path("rows");
		assertEquals(1, rows.size());
		assertEquals("GRANT", rows.get(0).elements().next().asText());

		ConnectorException type = assertThrows(ConnectorException.class, () -> connector.execute(call("GetEntry", "CALL UPPER(:name)",
				"{\"name\":\"grant\"}", Map.of("jdbc.outParameters", "status:NOTATYPE"))));
		assertEquals("CIF-400", type.getCode());
	}

	@Test
	void connectivityTest()
	{
		Map<String, String> settings = new LinkedHashMap<>();
		settings.put("jdbc.url", url);
		settings.put("jdbc.username", "sa");
		settings.put("jdbc.password", "Db-Pw-1");
		settings.put("jdbc.testQuery", "SELECT 1");
		List<TestStep> steps = connector.test(new ConnectorCall("db_grants", "test", null, "Test", null, settings, Set.of("jdbc.password"), Map.of(),
				Map.of(), null, null, Duration.ofSeconds(5), null, null));
		assertEquals(List.of("driver", "connect", "query"), steps.stream().map(TestStep::name).toList());
		assertTrue(steps.stream().allMatch(step -> TestStep.OK.equals(step.status())), steps.toString());
		assertTrue(steps.get(1).message().startsWith("H2"), steps.get(1).message());

		settings.put("jdbc.password", "wrong");
		List<TestStep> refused = connector.test(new ConnectorCall("db_grants", "test", null, "Test", null, settings, Set.of("jdbc.password"), Map.of(),
				Map.of(), null, null, Duration.ofSeconds(5), null, null));
		assertEquals(TestStep.FAILED, refused.get(refused.size() - 1).status());
		assertFalse(refused.toString().contains("wrong"));
	}

	@Test
	void oracleNetworkErrorsAreRetried()
	{
		ConnectorException refused = JdbcConnector.failure(null, new SQLException("ORA-12541: Cannot connect. No listener", "66000", 12541));
		assertEquals("CIF-503", refused.getCode());
		assertTrue(refused.isRetryable());
		assertEquals("CIF-409", JdbcConnector.failure(null, new SQLException("ORA-00001: unique constraint", "23000", 1)).getCode());
		assertEquals("CIF-502", JdbcConnector.failure(null, new SQLException("ORA-00942: table or view does not exist", "42000", 942)).getCode());
	}

	@Test
	void namedParameters()
	{
		NamedSql sql = NamedSql.parse("SELECT ':skip', \"a:b\" FROM t -- :comment\nWHERE x = :first AND y::text = :second.path /* :no */ AND z = :first");
		assertEquals(List.of("first", "second.path", "first"), sql.names());
		assertEquals("SELECT ':skip', \"a:b\" FROM t -- :comment\nWHERE x = ? AND y::text = ? /* :no */ AND z = ?", sql.sql());
		assertTrue(sql.isQuery());
		assertTrue(NamedSql.parse("{call grant_role(:userId, :status)}").isCall());
		assertTrue(NamedSql.parse("BEGIN grant_role(:userId); END;").isCall());
		assertThrows(IllegalArgumentException.class, () -> NamedSql.parse("SELECT 'open FROM t"));
	}
}

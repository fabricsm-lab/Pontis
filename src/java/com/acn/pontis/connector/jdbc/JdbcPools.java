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
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One HikariCP pool per profile, created at the first call and replaced when the connection settings change (the
 * password is compared by its SHA-256 only). The pools hold no secret beyond what the driver needs to connect.
 */
final class JdbcPools implements AutoCloseable
{
	private static final Logger log = LoggerFactory.getLogger(JdbcPools.class);
	private static final Map<String, String> DRIVERS = Map.of(
			"oracle", "oracle.jdbc.OracleDriver",
			"sqlserver", "com.microsoft.sqlserver.jdbc.SQLServerDriver",
			"postgresql", "org.postgresql.Driver",
			"mysql", "com.mysql.cj.jdbc.Driver",
			"mariadb", "org.mariadb.jdbc.Driver",
			"db2", "com.ibm.db2.jcc.DB2Driver",
			"h2", "org.h2.Driver");

	private final Map<String, Pool> pools = new ConcurrentHashMap<>();

	private static final class Pool
	{
		private final String fingerprint;
		private final HikariDataSource dataSource;

		private Pool(String fingerprint, HikariDataSource dataSource)
		{
			this.fingerprint = fingerprint;
			this.dataSource = dataSource;
		}
	}

	/**
	 * Get the pool of the profile of a call.
	 *
	 * @param call call with the settings of the connector instance
	 * @return data source
	 * @throws ConnectorException CIF-400 for missing settings, CIF-503 when the driver is not installed
	 */
	HikariDataSource get(ConnectorCall call)
	{
		String url = call.setting(JdbcConnector.URL, null);
		if (url == null || !url.startsWith("jdbc:")) throw config(JdbcConnector.URL + " is missing or not a jdbc: URL");
		String driver = call.setting(JdbcConnector.DRIVER, driver(url));
		if (driver == null) throw config(JdbcConnector.DRIVER + " is missing (no default driver for " + url.split(":")[1] + ")");
		int maxSize = number(call, JdbcConnector.POOL_MAX_SIZE, 5, 1, 100);
		String fingerprint = String.join("\n", url, driver, call.setting(JdbcConnector.USERNAME, ""), sha256(call.setting(JdbcConnector.PASSWORD, "")),
				String.valueOf(maxSize), call.setting(JdbcConnector.SCHEMA, ""));

		Pool pool = pools.get(call.interfaceId());
		if (pool != null && pool.fingerprint.equals(fingerprint) && !pool.dataSource.isClosed()) return pool.dataSource;
		synchronized (this)
		{
			pool = pools.get(call.interfaceId());
			if (pool != null && pool.fingerprint.equals(fingerprint) && !pool.dataSource.isClosed()) return pool.dataSource;
			if (pool != null)
			{
				log.info("{}: connection settings changed, pool replaced", call.interfaceId());
				pool.dataSource.close();
			}
			HikariDataSource dataSource = create(call, url, driver, maxSize);
			pools.put(call.interfaceId(), new Pool(fingerprint, dataSource));
			return dataSource;
		}
	}

	/**
	 * Open one connection without the pool (connectivity test): a refused connection fails at once with its cause,
	 * instead of waiting for the pool.
	 *
	 * @param call call with the settings of the connector instance
	 * @return connection, to be closed by the caller
	 * @throws ConnectorException CIF-400 for missing settings, CIF-503 when the driver is not installed
	 * @throws SQLException when the database refuses the connection
	 */
	Connection connect(ConnectorCall call) throws SQLException
	{
		String url = call.setting(JdbcConnector.URL, null);
		if (url == null || !url.startsWith("jdbc:")) throw config(JdbcConnector.URL + " is missing or not a jdbc: URL");
		String name = call.setting(JdbcConnector.DRIVER, driver(url));
		if (name == null) throw config(JdbcConnector.DRIVER + " is missing (no default driver for " + url.split(":")[1] + ")");
		Driver driver;
		try
		{
			driver = (Driver) Class.forName(name, true, JdbcPools.class.getClassLoader()).getDeclaredConstructor().newInstance();
		}
		catch (ReflectiveOperationException | ClassCastException | LinkageError e)
		{
			throw new ConnectorException("CIF-503", "driver", "JDBC driver " + name + " not installed on this node", false);
		}
		Properties properties = new Properties();
		String username = call.setting(JdbcConnector.USERNAME, null);
		if (username != null) properties.setProperty("user", username);
		String password = call.setting(JdbcConnector.PASSWORD, null);
		if (password != null) properties.setProperty("password", password);
		String timeout = String.valueOf(Math.max(1000, Math.min(call.timeout().toMillis(), 30000)));
		// connect timeout of the common drivers, in ms
		properties.setProperty("oracle.net.CONNECT_TIMEOUT", timeout);
		properties.setProperty("connectTimeout", timeout);
		Connection connection = driver.connect(url, properties);
		if (connection == null) throw config(JdbcConnector.URL + " is not accepted by the driver " + name);
		return connection;
	}

	/**
	 * Close the pool of a profile.
	 *
	 * @param interfaceId profile
	 */
	void close(String interfaceId)
	{
		Pool pool = pools.remove(interfaceId);
		if (pool != null) pool.dataSource.close();
	}

	@Override
	public void close()
	{
		for (Pool pool : pools.values())
		{
			pool.dataSource.close();
		}
		pools.clear();
	}

	/**
	 * Default driver class of a JDBC URL.
	 *
	 * @param url JDBC URL
	 * @return driver class, <code>null</code> when not known
	 */
	static String driver(String url)
	{
		String[] parts = url.split(":");
		return parts.length > 1 ? DRIVERS.get(parts[1]) : null;
	}

	private static HikariDataSource create(ConnectorCall call, String url, String driver, int maxSize)
	{
		HikariConfig config = new HikariConfig();
		config.setPoolName("pontis-jdbc-" + call.interfaceId());
		config.setJdbcUrl(url);
		String username = call.setting(JdbcConnector.USERNAME, null);
		if (username != null) config.setUsername(username);
		String password = call.setting(JdbcConnector.PASSWORD, null);
		if (password != null) config.setPassword(password);
		String schema = call.setting(JdbcConnector.SCHEMA, null);
		if (schema != null) config.setSchema(schema);
		config.setMaximumPoolSize(maxSize);
		config.setMinimumIdle(0);
		config.setAutoCommit(false);
		config.setConnectionTimeout(Math.max(250, Math.min(call.timeout().toMillis(), 30000)));
		config.setIdleTimeout(300000);
		config.setMaxLifetime(1800000);
		// no connection at creation: an unreachable database fails the call, not the pool
		config.setInitializationFailTimeout(-1);

		// the driver class is resolved through this bundle (DynamicImport-Package) and the driver bundle
		Thread thread = Thread.currentThread();
		ClassLoader previous = thread.getContextClassLoader();
		try
		{
			thread.setContextClassLoader(JdbcPools.class.getClassLoader());
			Class.forName(driver, true, JdbcPools.class.getClassLoader());
			config.setDriverClassName(driver);
			HikariDataSource dataSource = new HikariDataSource(config);
			log.info("{}: connection pool created ({}, at most {} connections)", call.interfaceId(), url.split(":")[1], maxSize);
			return dataSource;
		}
		catch (ClassNotFoundException | RuntimeException e)
		{
			throw new ConnectorException("CIF-503", "driver", "JDBC driver " + driver + " not installed on this node", false);
		}
		finally
		{
			thread.setContextClassLoader(previous);
		}
	}

	private static int number(ConnectorCall call, String name, int defaultValue, int min, int max)
	{
		String value = call.setting(name, null);
		if (value == null) return defaultValue;
		try
		{
			return Math.max(min, Math.min(max, Integer.parseInt(value.trim())));
		}
		catch (NumberFormatException e)
		{
			throw config(name + " is not a number");
		}
	}

	private static String sha256(String text)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException e)
		{
			throw new IllegalStateException(e);
		}
	}

	static ConnectorException config(String message)
	{
		return new ConnectorException("CIF-400", "configuration", message, false);
	}
}

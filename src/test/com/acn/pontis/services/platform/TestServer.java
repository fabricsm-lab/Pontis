package com.acn.pontis.services.platform;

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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Scripted HTTP server for tests, based on the JDK HTTP server.
 */
public final class TestServer implements AutoCloseable
{
	/** Request received by the server. */
	public record Request(String method, String path, String rawQuery, Map<String, List<String>> headers, byte[] body)
	{
		/**
		 * Get the first value of a header.
		 *
		 * @param name header name
		 * @return value or null
		 */
		public String header(String name)
		{
			return headers.entrySet().stream().filter(e -> e.getKey().equalsIgnoreCase(name))
					.map(e -> e.getValue().get(0)).findFirst().orElse(null);
		}

		/**
		 * Get the body as text.
		 *
		 * @return body text
		 */
		public String bodyText()
		{
			return new String(body, StandardCharsets.UTF_8);
		}
	}

	/** Reply sent by the server. */
	public record Reply(int status, Map<String, String> headers, byte[] body, long delayMillis)
	{
		/**
		 * JSON reply.
		 *
		 * @param status status
		 * @param json   body
		 * @return reply
		 */
		public static Reply json(int status, String json)
		{
			return new Reply(status, Map.of("Content-Type", "application/json"), json.getBytes(StandardCharsets.UTF_8), 0);
		}

		/**
		 * Reply without body.
		 *
		 * @param status status
		 * @return reply
		 */
		public static Reply status(int status)
		{
			return new Reply(status, Map.of(), new byte[0], 0);
		}

		/**
		 * Copy with an additional header.
		 *
		 * @param name  header name
		 * @param value header value
		 * @return reply
		 */
		public Reply withHeader(String name, String value)
		{
			Map<String, String> copy = new LinkedHashMap<>(headers);
			copy.put(name, value);
			return new Reply(status, copy, body, delayMillis);
		}

		/**
		 * Copy with a delay before answering.
		 *
		 * @param millis delay
		 * @return reply
		 */
		public Reply delayed(long millis)
		{
			return new Reply(status, headers, body, millis);
		}
	}

	private final HttpServer server;
	private final ExecutorService executor = Executors.newCachedThreadPool();
	private final Map<String, Function<Request, Reply>> handlers = new ConcurrentHashMap<>();
	private final List<Request> requests = Collections.synchronizedList(new ArrayList<>());

	/**
	 * Start a server on a free local port.
	 *
	 * @throws IOException if the server cannot start
	 */
	public TestServer() throws IOException
	{
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", this::handle);
		server.setExecutor(executor);
		server.start();
	}

	/**
	 * Get the base URL.
	 *
	 * @return base URL
	 */
	public URI url()
	{
		return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
	}

	/**
	 * Register a handler for a path.
	 *
	 * @param path    exact path
	 * @param handler handler
	 */
	public void on(String path, Function<Request, Reply> handler)
	{
		handlers.put(path, handler);
	}

	/**
	 * Register replies returned in order for a path; the last one is repeated.
	 *
	 * @param path    exact path
	 * @param replies replies
	 */
	public void onSequence(String path, Reply... replies)
	{
		AtomicInteger next = new AtomicInteger();
		on(path, request -> replies[Math.min(next.getAndIncrement(), replies.length - 1)]);
	}

	/**
	 * Get the requests received on a path.
	 *
	 * @param path exact path
	 * @return requests
	 */
	public List<Request> requests(String path)
	{
		synchronized (requests)
		{
			return requests.stream().filter(request -> request.path().equals(path)).collect(Collectors.toList());
		}
	}

	private void handle(HttpExchange exchange) throws IOException
	{
		try (exchange)
		{
			Request request = new Request(exchange.getRequestMethod(), exchange.getRequestURI().getPath(),
					exchange.getRequestURI().getRawQuery(), Map.copyOf(exchange.getRequestHeaders()),
					exchange.getRequestBody().readAllBytes());
			requests.add(request);

			Function<Request, Reply> handler = handlers.get(request.path());
			Reply reply = handler != null ? handler.apply(request) : Reply.status(404);

			if (reply.delayMillis() > 0) Thread.sleep(reply.delayMillis());

			reply.headers().forEach((name, value) -> exchange.getResponseHeaders().add(name, value));
			exchange.sendResponseHeaders(reply.status(), reply.body().length == 0 ? -1 : reply.body().length);

			if (reply.body().length > 0)
			{
				try (OutputStream out = exchange.getResponseBody())
				{
					out.write(reply.body());
				}
			}
		}
		catch (InterruptedException e)
		{
			Thread.currentThread().interrupt();
		}
	}

	@Override
	public void close()
	{
		server.stop(0);
		executor.shutdownNow();
	}
}

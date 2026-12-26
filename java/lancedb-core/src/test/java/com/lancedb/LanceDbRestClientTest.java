/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.lancedb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class LanceDbRestClientTest {
  private final List<HttpServer> servers = new ArrayList<HttpServer>();

  @AfterEach
  public void tearDown() {
    for (HttpServer server : servers) {
      server.stop(0);
    }
  }

  @Test
  public void testRedirectIsNotFollowed() throws IOException {
    List<String> apiKeysSeenByTarget = Collections.synchronizedList(new ArrayList<String>());
    HttpServer target = startServer();
    target.createContext(
        "/",
        exchange -> {
          apiKeysSeenByTarget.add(
              String.valueOf(exchange.getRequestHeaders().getFirst("x-api-key")));
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });

    HttpServer configured = startServer();
    String targetBase = "http://127.0.0.1:" + target.getAddress().getPort();
    configured.createContext(
        "/",
        exchange -> {
          exchange.getResponseHeaders().add("Location", targetBase + exchange.getRequestURI());
          exchange.sendResponseHeaders(307, -1);
          exchange.close();
        });

    try (LanceDbRestClient client =
        LanceDbNamespaceClientBuilder.newBuilder()
            .apiKey("redirect-sentinel")
            .database("test-db")
            .endpoint("http://127.0.0.1:" + configured.getAddress().getPort())
            .buildRestClient()) {
      LanceDbRestClient.HttpException error =
          assertThrows(
              LanceDbRestClient.HttpException.class,
              () -> client.post("/v1/table/my_table/enable_rte/", null));
      assertEquals(307, error.statusCode());
    }
    assertEquals(Collections.emptyList(), apiKeysSeenByTarget);
  }

  @Test
  public void testRejectsTrailingJsonInSuccessfulResponse() throws IOException {
    List<String> invalidPayloads =
        Arrays.asList("{} {}", "{} garbage", "[] 1", "{\"ok\":true} false", "null {}");
    for (String payload : invalidPayloads) {
      HttpServer server = startResponder(200, payload);
      try (LanceDbRestClient client = buildClient(server)) {
        UncheckedIOException error =
            assertThrows(
                UncheckedIOException.class,
                () -> client.post("/v1/table/my_table/get_rte_stats/", null),
                "Expected trailing JSON payload to be rejected: " + payload);
        assertInstanceOf(
            JsonProcessingException.class,
            error.getCause(),
            "Expected JsonProcessingException cause for payload: " + payload);
      }
    }
  }

  @Test
  public void testAllowsValidJsonWithTrailingWhitespace() throws IOException {
    HttpServer objectServer = startResponder(200, "{} \n\t");
    try (LanceDbRestClient client = buildClient(objectServer)) {
      JsonNode node = client.post("/v1/table/my_table/get_rte_stats/", null);
      assertNotNull(node);
      assertTrue(node.isObject());
      assertEquals(0, node.size());
    }

    HttpServer arrayServer = startResponder(200, "  [1, 2] \r\n\t");
    try (LanceDbRestClient client = buildClient(arrayServer)) {
      JsonNode node = client.post("/v1/table/my_table/get_rte_stats/", null);
      assertNotNull(node);
      assertTrue(node.isArray());
      assertEquals(2, node.size());
      assertEquals(1, node.get(0).asInt());
      assertEquals(2, node.get(1).asInt());
    }
  }

  @Test
  public void testAllowsEmptySuccessfulResponse() throws IOException {
    HttpServer server = startResponder(200, "");
    try (LanceDbRestClient client = buildClient(server)) {
      assertNull(client.post("/v1/table/my_table/enable_rte/", null));
    }
  }

  @Test
  public void testAllowsWhitespaceOnlySuccessfulResponse() throws IOException {
    for (String whitespace : Arrays.asList(" ", "\n", " \r\n\t")) {
      HttpServer server = startResponder(200, whitespace);
      try (LanceDbRestClient client = buildClient(server)) {
        assertNull(
            client.post("/v1/table/my_table/enable_rte/", null),
            "Expected null for whitespace-only 2xx body");
      }
    }
  }

  @Test
  public void testRejectsControlCharacterBodyAsInvalidJson() throws IOException {
    HttpServer server = startResponder(200, "\u0000");
    try (LanceDbRestClient client = buildClient(server)) {
      UncheckedIOException error =
          assertThrows(
              UncheckedIOException.class,
              () -> client.post("/v1/table/my_table/enable_rte/", null));
      assertInstanceOf(JsonProcessingException.class, error.getCause());
    }
  }

  @Test
  public void testNon2xxResponseStillThrowsHttpException() throws IOException {
    HttpServer server = startResponder(500, "{} garbage");
    try (LanceDbRestClient client = buildClient(server)) {
      LanceDbRestClient.HttpException error =
          assertThrows(
              LanceDbRestClient.HttpException.class,
              () -> client.post("/v1/table/my_table/get_rte_stats/", null));
      assertEquals(500, error.statusCode());
      assertTrue(error.getMessage().contains("{} garbage"));
    }
  }

  @Test
  public void testRejectsInvalidAndAuthorityRewritingPaths() throws IOException {
    List<String> receivedRequests = Collections.synchronizedList(new ArrayList<String>());
    HttpServer configured = startServer();
    configured.createContext(
        "/",
        exchange -> {
          receivedRequests.add("configured:" + exchange.getRequestURI());
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });

    HttpServer other = startServer();
    other.createContext(
        "/",
        exchange -> {
          receivedRequests.add("other:" + exchange.getRequestURI());
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });

    List<String> invalidPaths =
        Arrays.asList(
            null,
            "",
            "v1/table/t/flush_rte/",
            "@127.0.0.1:" + other.getAddress().getPort() + "/steal",
            "//127.0.0.1/steal",
            ".evil/steal",
            "/v1/table/t/flush_rte/#frag",
            "/v1/table/my table/flush_rte/");

    try (LanceDbRestClient client = buildClient(configured)) {
      for (String invalidPath : invalidPaths) {
        assertThrows(
            IllegalArgumentException.class,
            () -> client.post(invalidPath, null),
            "Expected IllegalArgumentException for path: " + invalidPath);
      }
    }
    assertEquals(Collections.emptyList(), receivedRequests);
  }

  @Test
  public void testNormalizesMultipleTrailingSlashesInEndpoint() throws IOException {
    List<String> requestPaths = Collections.synchronizedList(new ArrayList<String>());
    HttpServer server = startServer();
    server.createContext(
        "/",
        exchange -> {
          requestPaths.add(exchange.getRequestURI().getRawPath());
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });

    try (LanceDbRestClient client =
        LanceDbNamespaceClientBuilder.newBuilder()
            .apiKey("test-key")
            .database("test-db")
            .endpoint("http://127.0.0.1:" + server.getAddress().getPort() + "///")
            .buildRestClient()) {
      assertNull(client.post("/v1/table/my_table/enable_rte/", null));
    }

    try (LanceDbRestClient client =
        LanceDbNamespaceClientBuilder.newBuilder()
            .apiKey("test-key")
            .database("test-db")
            .endpoint("http://127.0.0.1:" + server.getAddress().getPort() + "/prefix///")
            .buildRestClient()) {
      assertNull(client.post("/v1/table/my_table/enable_rte/", null));
    }

    assertEquals(
        Arrays.asList("/v1/table/my_table/enable_rte/", "/prefix/v1/table/my_table/enable_rte/"),
        requestPaths);
  }

  @Test
  public void testSendsConfiguredHeaders() throws IOException {
    List<Headers> requests = Collections.synchronizedList(new ArrayList<Headers>());
    HttpServer server = startServer();
    server.createContext(
        "/",
        exchange -> {
          requests.add(exchange.getRequestHeaders());
          // On Java 11, an unread body breaks the next request on this connection.
          byte[] buffer = new byte[1024];
          while (exchange.getRequestBody().read(buffer) != -1) {
            // Discard request body.
          }
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });

    try (LanceDbRestClient client =
        LanceDbNamespaceClientBuilder.newBuilder()
            .apiKey("test-key")
            .database("test-db")
            .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
            .config("header.x-tenant", "tenant-1")
            .config("headers.x-region", "west")
            .config("header.X-Api-Key", "other-key")
            .config("headers.x-api-key", "other-key-plural")
            .config("header.X-LanceDb-Database", "other-db")
            .config("headers.x-lancedb-database", "other-db-plural")
            .config("header.content-type", "text/plain")
            .config("header.content-length", "0")
            .config("header.transfer-encoding", "chunked")
            .config("header.", "no name")
            .config("header. x-space", "bad name")
            .config("header.x-api-key:x", "bad name")
            .config("header.x-line", "bad\nvalue")
            .config("delimiter", "not a header")
            .buildRestClient()) {
      client.post("/v1/table/my_table/enable_rte/", Collections.singletonMap("a", 1));
      client.post("/v1/table/my_table/get_rte_stats/", null);
    }

    assertEquals(2, requests.size());
    for (Headers headers : requests) {
      assertEquals(Collections.singletonList("tenant-1"), headers.get("x-tenant"));
      assertEquals(Collections.singletonList("west"), headers.get("x-region"));
      assertEquals(Collections.singletonList("test-key"), headers.get("x-api-key"));
      assertEquals(Collections.singletonList("test-db"), headers.get("x-lancedb-database"));
      assertFalse(headers.containsKey("x-line"));
      assertFalse(headers.containsKey("delimiter"));
    }
    assertTrue(requests.get(0).getFirst("content-type").startsWith("application/json"));
  }

  @Test
  public void testRejectsBaseUriWithMissingHostQueryOrFragment() {
    List<String> invalidBaseUris =
        Arrays.asList(
            "http://:8080",
            "https:///",
            "http://127.0.0.1:8080?foo=1",
            "http://127.0.0.1:8080?",
            "http://127.0.0.1:8080#frag",
            "http://127.0.0.1:8080#");
    for (String invalidBaseUri : invalidBaseUris) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              new LanceDbRestClient(invalidBaseUri, "test-key", "test-db", Collections.emptyMap()),
          "Expected IllegalArgumentException for baseUri: " + invalidBaseUri);
    }
  }

  private HttpServer startResponder(int status, String body) throws IOException {
    HttpServer server = startServer();
    server.createContext(
        "/",
        exchange -> {
          byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
          if (bytes.length > 0) {
            exchange.getResponseBody().write(bytes);
          }
          exchange.close();
        });
    return server;
  }

  private LanceDbRestClient buildClient(HttpServer server) {
    return LanceDbNamespaceClientBuilder.newBuilder()
        .apiKey("test-key")
        .database("test-db")
        .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
        .buildRestClient();
  }

  private HttpServer startServer() throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.start();
    servers.add(server);
    return server;
  }
}

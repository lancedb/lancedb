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

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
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

  private HttpServer startServer() throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.start();
    servers.add(server);
    return server;
  }
}

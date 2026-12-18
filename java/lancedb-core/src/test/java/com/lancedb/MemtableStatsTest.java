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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link MemtableStats} unsigned field validation. */
public class MemtableStatsTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String CONTEXT = "memtable stats";

  @ParameterizedTest
  @ValueSource(longs = {0L, Long.MAX_VALUE})
  public void testFromJsonAcceptsUnsignedBoundaries(long value) throws Exception {
    ObjectNode node = validMemtable(value);

    MemtableStats decoded = MemtableStats.fromJson(node);

    assertEquals(value, decoded.generation());
    assertEquals(value, decoded.rows());
    assertEquals(value, decoded.bytes());
    assertEquals(value, decoded.batches());
    assertEquals(Collections.singletonList("id_idx"), decoded.indexes());
  }

  @ParameterizedTest
  @ValueSource(strings = {"generation", "rows", "bytes", "batches"})
  public void testFromJsonRejectsNegativeUnsignedFields(String field) throws Exception {
    for (long invalid : new long[] {-1L, Long.MIN_VALUE}) {
      ObjectNode node = validMemtable(1L);
      node.put(field, invalid);

      IllegalStateException error =
          assertThrows(IllegalStateException.class, () -> MemtableStats.fromJson(node));
      assertTrue(error.getMessage().contains(CONTEXT), error.getMessage());
      assertTrue(error.getMessage().contains(field), error.getMessage());
    }
  }

  @Test
  public void testGetRTEStatsFailsClosedOnNegativeMemtableField() throws Exception {
    String payload =
        "{\"rte_stats\":{\"table_shards\":[{\"shard_id\":\"shard-0\",\"status\":\"Active\","
            + "\"writer_epoch\":1,\"manifest_version\":2,\"current_generation\":9,"
            + "\"replay_after_wal_entry_position\":0,\"wal_entry_position_last_seen\":0,"
            + "\"sstables\":[],\"compacting\":false,\"memtables\":[{\"generation\":8,"
            + "\"rows\":-1,\"bytes\":64,\"batches\":2,\"indexes\":[\"id_idx\"]}]}]}}";

    HttpServer server = startStatsServer(payload);
    try (LanceDbRestClient client = newClient(server)) {
      LanceDbTableRTE rte = new LanceDbTableRTE(client, "my_table");
      IllegalStateException error =
          assertThrows(IllegalStateException.class, () -> rte.getRTEStats(true));
      assertTrue(error.getMessage().contains(CONTEXT), error.getMessage());
      assertTrue(error.getMessage().contains("rows"), error.getMessage());
    } finally {
      server.stop(0);
    }
  }

  private static ObjectNode validMemtable(long value) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("generation", value);
    node.put("rows", value);
    node.put("bytes", value);
    node.put("batches", value);
    node.putArray("indexes").add("id_idx");
    return node;
  }

  private static HttpServer startStatsServer(String body) throws IOException {
    byte[] out = body.getBytes(StandardCharsets.UTF_8);
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          drain(exchange.getRequestBody());
          exchange.sendResponseHeaders(200, out.length);
          exchange.getResponseBody().write(out);
          exchange.close();
        });
    server.start();
    return server;
  }

  private static LanceDbRestClient newClient(HttpServer server) {
    return LanceDbNamespaceClientBuilder.newBuilder()
        .apiKey("test-key")
        .database("test-db")
        .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
        .buildRestClient();
  }

  private static void drain(InputStream in) throws IOException {
    byte[] buffer = new byte[4096];
    while (in.read(buffer) != -1) {
      // Discard request body.
    }
  }
}

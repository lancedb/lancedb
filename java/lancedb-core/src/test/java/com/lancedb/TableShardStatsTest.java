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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link TableShardStats} unsigned field validation. */
public class TableShardStatsTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String CONTEXT = "tableShard stats";

  @ParameterizedTest
  @ValueSource(longs = {0L, Long.MAX_VALUE})
  public void testFromJsonAcceptsUnsignedBoundaries(long value) throws Exception {
    ObjectNode node = validShard(value);

    TableShardStats decoded = TableShardStats.fromJson(node);

    assertEquals("shard-0", decoded.shardId());
    assertEquals("Active", decoded.status());
    assertEquals(value, decoded.writerEpoch());
    assertEquals(value, decoded.manifestVersion());
    assertEquals(value, decoded.currentGeneration());
    assertEquals(value, decoded.replayAfterWalEntryPosition());
    assertEquals(value, decoded.walEntryPositionLastSeen());
    assertFalse(decoded.compacting());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "writer_epoch",
        "manifest_version",
        "current_generation",
        "replay_after_wal_entry_position",
        "wal_entry_position_last_seen"
      })
  public void testFromJsonRejectsNegativeUnsignedFields(String field) throws Exception {
    for (long invalid : new long[] {-1L, Long.MIN_VALUE}) {
      ObjectNode node = validShard(1L);
      node.put(field, invalid);

      IllegalStateException error =
          assertThrows(IllegalStateException.class, () -> TableShardStats.fromJson(node));
      assertTrue(error.getMessage().contains(CONTEXT), error.getMessage());
      assertTrue(error.getMessage().contains(field), error.getMessage());
    }
  }

  @Test
  public void testGetRTEStatsFailsClosedOnNegativeShardField() throws Exception {
    String payload =
        "{\"rte_stats\":{\"table_shards\":[{\"shard_id\":\"shard-0\",\"status\":\"Active\","
            + "\"writer_epoch\":1,\"manifest_version\":2,\"current_generation\":9,"
            + "\"replay_after_wal_entry_position\":0,\"wal_entry_position_last_seen\":-1,"
            + "\"sstables\":[],\"compacting\":false}]}}";

    HttpServer server = startStatsServer(payload);
    try (LanceDbRestClient client = newClient(server)) {
      LanceDbTableRTE rte = new LanceDbTableRTE(client, "my_table");
      IllegalStateException error =
          assertThrows(IllegalStateException.class, () -> rte.getRTEStats());
      assertTrue(error.getMessage().contains(CONTEXT), error.getMessage());
      assertTrue(error.getMessage().contains("wal_entry_position_last_seen"), error.getMessage());
    } finally {
      server.stop(0);
    }
  }

  private static ObjectNode validShard(long value) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("shard_id", "shard-0");
    node.put("status", "Active");
    node.put("writer_epoch", value);
    node.put("manifest_version", value);
    node.put("current_generation", value);
    node.put("replay_after_wal_entry_position", value);
    node.put("wal_entry_position_last_seen", value);
    node.putArray("sstables");
    node.put("compacting", false);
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

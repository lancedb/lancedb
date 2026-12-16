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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link SsTableStats} non-negative field validation through the public {@link
 * LanceDbTableRTE} Enterprise entrypoint.
 */
public class SsTableStatsTest {
  private HttpServer server;
  private LanceDbRestClient client;
  private LanceDbTableRTE rte;

  private final List<String> requestPaths = Collections.synchronizedList(new ArrayList<String>());
  private final Map<String, Deque<Reply>> replies = new ConcurrentHashMap<String, Deque<Reply>>();

  @BeforeEach
  public void setUp() throws IOException {
    start();
  }

  @AfterEach
  public void tearDown() throws IOException {
    client.close();
    server.stop(0);
  }

  private void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          String path = exchange.getRequestURI().getPath();
          requestPaths.add(path);
          drain(exchange.getRequestBody());

          Reply reply = nextReply(path);
          byte[] out = reply.body.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(reply.status, out.length == 0 ? -1 : out.length);
          if (out.length > 0) {
            exchange.getResponseBody().write(out);
          }
          exchange.close();
        });
    server.start();

    client =
        LanceDbNamespaceClientBuilder.newBuilder()
            .apiKey("test-key")
            .database("test-db")
            .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
            .buildRestClient();
    rte = new LanceDbTableRTE(client, "my_table");
  }

  private void resetExchangeQueues() {
    requestPaths.clear();
    replies.clear();
  }

  @Test
  public void testGetRTEStatsRejectsNegativeGeneration() {
    enqueue("get_rte_stats", 200, statsPayload("{\"generation\":-1,\"bytes\":1024,\"rows\":42}"));

    IllegalStateException error =
        assertThrows(IllegalStateException.class, () -> rte.getRTEStats(true));
    assertTrue(error.getMessage().contains("generation"), error.getMessage());
    assertTrue(error.getMessage().contains("non-negative"), error.getMessage());
  }

  @Test
  public void testGetRTEStatsRejectsNegativeBytes() {
    enqueue("get_rte_stats", 200, statsPayload("{\"generation\":7,\"bytes\":-1,\"rows\":42}"));

    IllegalStateException error =
        assertThrows(IllegalStateException.class, () -> rte.getRTEStats(true));
    assertTrue(error.getMessage().contains("bytes"), error.getMessage());
    assertTrue(error.getMessage().contains("non-negative"), error.getMessage());
  }

  @Test
  public void testGetRTEStatsRejectsNegativeRows() {
    enqueue("get_rte_stats", 200, statsPayload("{\"generation\":7,\"bytes\":1024,\"rows\":-1}"));

    IllegalStateException error =
        assertThrows(IllegalStateException.class, () -> rte.getRTEStats(true));
    assertTrue(error.getMessage().contains("rows"), error.getMessage());
    assertTrue(error.getMessage().contains("non-negative"), error.getMessage());
  }

  @Test
  public void testCheckpointRTERejectsNegativeFields() {
    List<String> invalidEntries =
        Arrays.asList(
            "{\"generation\":-1,\"bytes\":1024}",
            "{\"generation\":7,\"bytes\":-1}",
            "{\"generation\":7,\"bytes\":1024,\"rows\":-1}");
    List<String> expectedFields = Arrays.asList("generation", "bytes", "rows");

    for (int i = 0; i < invalidEntries.size(); i++) {
      resetExchangeQueues();
      enqueue("flush_rte", 200, "");
      enqueue("get_rte_stats", 200, statsPayload(invalidEntries.get(i)));

      IllegalStateException error =
          assertThrows(IllegalStateException.class, () -> rte.checkpointRTE());
      assertTrue(error.getMessage().contains(expectedFields.get(i)), error.getMessage());
      assertTrue(error.getMessage().contains("non-negative"), error.getMessage());
      assertEquals(0, countCalls("compact_rte"));
    }
  }

  @Test
  public void testGetRTEStatsAcceptsZeroPositiveAndOmittedOrNullRows() {
    enqueue(
        "get_rte_stats",
        200,
        statsPayload(
            "{\"generation\":0,\"bytes\":0,\"rows\":0}",
            "{\"generation\":7,\"bytes\":1024,\"rows\":42}",
            "{\"generation\":8,\"bytes\":512}",
            "{\"generation\":9,\"bytes\":2048,\"rows\":null}"));

    Optional<RTEStats> got = rte.getRTEStats(true);
    assertTrue(got.isPresent());
    List<SsTableStats> sstables = got.get().tableShards().get(0).sstables();
    assertEquals(4, sstables.size());

    assertEquals(0L, sstables.get(0).generation());
    assertEquals(0L, sstables.get(0).bytes());
    assertEquals(OptionalLong.of(0L), sstables.get(0).rows());

    assertEquals(7L, sstables.get(1).generation());
    assertEquals(1024L, sstables.get(1).bytes());
    assertEquals(OptionalLong.of(42L), sstables.get(1).rows());

    assertEquals(8L, sstables.get(2).generation());
    assertEquals(512L, sstables.get(2).bytes());
    assertFalse(sstables.get(2).rows().isPresent());

    assertEquals(9L, sstables.get(3).generation());
    assertEquals(2048L, sstables.get(3).bytes());
    assertFalse(sstables.get(3).rows().isPresent());
  }

  @Test
  public void testCheckpointRTEAcceptsZeroPositiveAndOmittedOrNullRows() {
    enqueue("flush_rte", 200, "");
    enqueue(
        "get_rte_stats",
        200,
        statsPayload(
            "{\"generation\":0,\"bytes\":0,\"rows\":0}",
            "{\"generation\":1,\"bytes\":512}",
            "{\"generation\":2,\"bytes\":1024,\"rows\":null}"));
    enqueue("get_rte_stats", 200, statsPayload("{\"generation\":3,\"bytes\":2048,\"rows\":10}"));

    rte.checkpointRTE();

    assertEquals(1, countCalls("flush_rte"));
    assertEquals(2, countCalls("get_rte_stats"));
    assertEquals(0, countCalls("compact_rte"));
  }

  private static String statsPayload(String... sstableEntries) {
    return "{\"rte_stats\":{\"table_shards\":[{\"shard_id\":\"shard-0\",\"status\":\"Active\","
        + "\"writer_epoch\":1,\"manifest_version\":2,\"current_generation\":9,"
        + "\"replay_after_wal_entry_position\":0,\"wal_entry_position_last_seen\":0,"
        + "\"sstables\":["
        + String.join(",", sstableEntries)
        + "],\"compacting\":false}]}}";
  }

  private void enqueue(String operation, int status, String body) {
    replies.computeIfAbsent(operation, key -> new ArrayDeque<Reply>()).add(new Reply(status, body));
  }

  private Reply nextReply(String path) {
    String operation = operationOf(path);
    Deque<Reply> queued = replies.get(operation);
    if (queued == null || queued.isEmpty()) {
      return new Reply(200, "");
    }
    return queued.size() > 1 ? queued.poll() : queued.peek();
  }

  private long countCalls(String operation) {
    return requestPaths.stream().filter(path -> operationOf(path).equals(operation)).count();
  }

  private static String operationOf(String path) {
    String[] segments = path.split("/");
    return segments.length == 0 ? "" : segments[segments.length - 1];
  }

  private static void drain(InputStream in) throws IOException {
    byte[] buffer = new byte[4096];
    while (in.read(buffer) != -1) {
      // Discard request body.
    }
  }

  private static final class Reply {
    private final int status;
    private final String body;

    private Reply(int status, String body) {
      this.status = status;
      this.body = body;
    }
  }
}

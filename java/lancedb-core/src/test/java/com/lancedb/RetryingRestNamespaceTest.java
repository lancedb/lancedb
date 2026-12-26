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
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.WriteParams;
import org.lance.namespace.DynamicContextProvider;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.RestNamespace;
import org.lance.namespace.errors.InternalException;
import org.lance.namespace.errors.InvalidInputException;
import org.lance.namespace.errors.ServiceUnavailableException;
import org.lance.namespace.errors.ThrottlingException;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.InsertIntoTableRequest;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.InetSocketAddress;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Mock HTTP coverage for namespace throttle retries.
 *
 * <p>The server speaks the namespace error body Lance's REST client classifies: code 21 is
 * throttling (HTTP 429) and code 17 is service unavailable (HTTP 503). A 429 with a plain-text body
 * is not a namespace error. The transport reports it as an internal error that still names status
 * 429, so reads can retry it. A bare 503 surfaces on the first attempt.
 */
public class RetryingRestNamespaceTest {
  private HttpServer server;
  private final AtomicInteger calls = new AtomicInteger();
  private final Deque<Reply> replies = new ArrayDeque<Reply>();
  private final List<String> requestPaths = Collections.synchronizedList(new ArrayList<String>());
  private final List<String> dynamicTokens = Collections.synchronizedList(new ArrayList<String>());
  private final List<Headers> requestHeaders =
      Collections.synchronizedList(new ArrayList<Headers>());
  private ThrottleRetry.Sleeper originalSleeper;

  @BeforeEach
  public void setUp() throws IOException {
    originalSleeper = ThrottleRetry.sleeper;
    ThrottleRetry.sleeper = millis -> {};
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          calls.incrementAndGet();
          requestPaths.add(exchange.getRequestURI().getPath());
          dynamicTokens.add(exchange.getRequestHeaders().getFirst("x-dynamic-token"));
          requestHeaders.add(exchange.getRequestHeaders());
          drain(exchange.getRequestBody());
          Reply reply = replies.removeFirst();
          byte[] body = reply.body.getBytes(StandardCharsets.UTF_8);
          if (reply.retryAfter != null) {
            exchange.getResponseHeaders().set("Retry-After", reply.retryAfter);
          }
          exchange.sendResponseHeaders(reply.status, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.start();
  }

  @AfterEach
  public void tearDown() {
    ThrottleRetry.sleeper = originalSleeper;
    if (server != null) {
      server.stop(0);
    }
  }

  @Test
  public void retries429Then200() throws Exception {
    enqueue(429, 21, "Too many requests");
    enqueue(200, "{\"tables\":[\"events\"]}");

    ListTablesResponse response = namespace().listTables(listTables());

    assertTrue(response.getTables().contains("events"));
    assertEquals(2, calls.get());
  }

  @Test
  public void doesNotRetry400() {
    enqueue(400, 13, "bad request");

    LanceNamespace namespace = namespace();
    assertThrows(InvalidInputException.class, () -> namespace.listTables(listTables()));
    assertEquals(1, calls.get());
  }

  @Test
  public void retriesAreBounded() {
    for (int i = 0; i < 8; i++) {
      enqueue(429, 21, "Too many requests");
    }

    LanceNamespace namespace = namespace();
    assertThrows(ThrottlingException.class, () -> namespace.listTables(listTables()));
    assertEquals(ThrottleRetry.MAX_RETRIES + 1, calls.get());
  }

  @Test
  public void retries503OnARead() throws Exception {
    enqueue(503, 17, "unavailable");
    enqueue(200, "{\"tables\":[\"events\"]}");

    namespace().listTables(listTables());

    assertEquals(2, calls.get());
  }

  @Test
  public void doesNotRetry503OnAWrite() {
    enqueue(503, 17, "unavailable");
    enqueue(200, "{}");

    LanceNamespace namespace = namespace();
    assertThrows(
        ServiceUnavailableException.class,
        () ->
            namespace.createNamespace(
                new CreateNamespaceRequest().id(Collections.singletonList("child"))));
    assertEquals(1, calls.get());
  }

  @Test
  public void retriesPlainText429Then200() throws Exception {
    enqueue(429, "too many requests");
    enqueue(200, "{\"tables\":[\"events\"]}");

    ListTablesResponse response = namespace().listTables(listTables());

    assertTrue(response.getTables().contains("events"));
    assertEquals(2, calls.get());
  }

  @Test
  public void doesNotRetryPlainText429OnAppend() {
    enqueue(429, "too many requests");
    enqueue(200, "{}");

    LanceNamespace namespace = namespace();
    InternalException error =
        assertThrows(
            InternalException.class,
            () ->
                namespace.insertIntoTable(
                    new InsertIntoTableRequest().id(Collections.singletonList("events")),
                    new byte[] {1}));
    assertTrue(error.getMessage().contains("status=429"));
    assertEquals(1, calls.get());
  }

  @Test
  public void plainText429ExhaustsAndSurfacesTheError() {
    for (int i = 0; i < 8; i++) {
      enqueue(429, "too many requests");
    }

    LanceNamespace namespace = namespace();
    InternalException error =
        assertThrows(InternalException.class, () -> namespace.listTables(listTables()));
    assertTrue(error.getMessage().contains("too many requests"));
    assertEquals(ThrottleRetry.MAX_RETRIES + 1, calls.get());
  }

  @Test
  public void doesNotRetryPlainText503OnAppend() {
    enqueue(503, "unavailable");
    enqueue(200, "{}");

    LanceNamespace namespace = namespace();
    assertThrows(
        InternalException.class,
        () ->
            namespace.insertIntoTable(
                new InsertIntoTableRequest().id(Collections.singletonList("events")),
                new byte[] {1}));
    assertEquals(1, calls.get());
  }

  @Test
  public void retriesThrottledWrite() throws Exception {
    enqueue(429, 21, "Too many requests");
    enqueue(200, "{}");

    namespace()
        .createNamespace(new CreateNamespaceRequest().id(Collections.singletonList("child")));

    assertEquals(2, calls.get());
  }

  @Test
  public void returnedClientStaysARestNamespace() {
    enqueue(200, "{\"tables\":[]}");
    LanceNamespace namespace = namespace();
    assertTrue(namespace instanceof RestNamespace);
    namespace.listTables(listTables());
    assertEquals(1, calls.get());
  }

  @Test
  public void datasetOpenSucceedsThroughNamespaceClient(@TempDir Path tempDir) throws Exception {
    Schema schema =
        new Schema(Collections.singletonList(Field.nullable("id", new ArrowType.Int(32, true))));
    String tableUri = tempDir.resolve("events").toUri().toString();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        Dataset created =
            Dataset.write()
                .allocator(allocator)
                .uri(tableUri)
                .schema(schema)
                .mode(WriteParams.WriteMode.CREATE)
                .execute()) {
      assertEquals(0L, created.countRows());
    }

    enqueueTableLocation(tableUri);
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        RestNamespace namespace = (RestNamespace) namespace();
        Dataset dataset =
            Dataset.open()
                .allocator(allocator)
                .namespaceClient(namespace)
                .tableId(Collections.singletonList("events"))
                .build()) {
      assertEquals(0L, dataset.countRows());
      assertTrue(calls.get() >= 1, "Expected describe_table request to reach mock server");
      assertTrue(
          requestPaths.get(0).contains("describe"),
          "Expected describe_table request, got: " + requestPaths);
    }
  }

  @Test
  public void datasetWriteSucceedsThroughNamespaceClient(@TempDir Path tempDir) throws Exception {
    Schema schema =
        new Schema(Collections.singletonList(Field.nullable("id", new ArrowType.Int(32, true))));
    String tableUri = tempDir.resolve("written").toUri().toString();
    enqueueTableLocation(tableUri);
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        RestNamespace namespace = (RestNamespace) namespace()) {
      byte[] ipc = oneRowIpc(allocator, schema, 42);
      try (ArrowStreamReader reader =
              new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator);
          Dataset dataset =
              Dataset.write()
                  .allocator(allocator)
                  .namespaceClient(namespace)
                  .tableId(Collections.singletonList("written"))
                  .reader(reader)
                  .mode(WriteParams.WriteMode.CREATE)
                  .execute()) {
        assertEquals(1L, dataset.countRows());
        assertTrue(calls.get() >= 1, "Expected declare_table request to reach mock server");
      }
    }
  }

  private static byte[] oneRowIpc(RootAllocator allocator, Schema schema, int value)
      throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
        ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(out))) {
      root.allocateNew();
      ((IntVector) root.getVector("id")).setSafe(0, value);
      root.setRowCount(1);
      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return out.toByteArray();
  }

  @Test
  public void datasetOpenAfterCloseThrowsIllegalStateException() {
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      RestNamespace namespace = (RestNamespace) namespace();
      namespace.close();
      IllegalStateException error =
          assertThrows(
              IllegalStateException.class,
              () -> {
                try (Dataset dataset =
                    Dataset.open()
                        .allocator(allocator)
                        .namespaceClient(namespace)
                        .tableId(Collections.singletonList("events"))
                        .build()) {
                  fail("Expected IllegalStateException, got dataset: " + dataset);
                }
              });
      assertTrue(
          String.valueOf(error.getMessage()).contains("not initialized"),
          "Unexpected message: " + error.getMessage());
      assertEquals(0, calls.get());
    }
  }

  private void enqueueTableLocation(String tableUri) throws Exception {
    Map<String, Object> body = new LinkedHashMap<String, Object>();
    body.put("location", tableUri);
    body.put("managed_versioning", Boolean.FALSE);
    body.put("storage_options", Collections.emptyMap());
    enqueue(200, new ObjectMapper().writeValueAsString(body));
  }

  @Test
  public void endpointTrailingSlashesAreIgnored() {
    String origin = "http://127.0.0.1:" + server.getAddress().getPort();
    for (String suffix : new String[] {"", "/", "//", "/prefix", "/prefix/"}) {
      enqueue(200, "{\"tables\":[\"events\"]}");
      try (RestNamespace namespace =
          (RestNamespace)
              LanceDbNamespaceClientBuilder.newBuilder()
                  .apiKey("test-key")
                  .database("test-db")
                  .endpoint(origin + suffix)
                  .build()) {
        namespace.listTables(listTables());
      }
    }

    assertEquals(
        Arrays.asList(
            "/v1/namespace/test/table/list",
            "/v1/namespace/test/table/list",
            "/v1/namespace/test/table/list",
            "/prefix/v1/namespace/test/table/list",
            "/prefix/v1/namespace/test/table/list"),
        requestPaths);
  }

  @Test
  public void dynamicContextProviderHeaderIsSent() {
    enqueue(200, "{\"tables\":[\"events\"]}");
    try (RestNamespace namespace =
        (RestNamespace)
            LanceDbNamespaceClientBuilder.newBuilder()
                .apiKey("test-key")
                .database("test-db")
                .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
                .config("dynamic_context_provider.impl", HeaderContextProvider.class.getName())
                .config("dynamic_context_provider.token", "dynamic-secret")
                .build()) {
      ListTablesResponse response = namespace.listTables(listTables());
      assertTrue(response.getTables().contains("events"));
      assertEquals(Collections.singletonList("dynamic-secret"), dynamicTokens);
    }
  }

  @Test
  public void protectedHeadersAreNotOverriddenByCaseOrPluralConfigKeys() {
    String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
    for (int i = 0; i < 10; i++) {
      enqueue(200, "{\"tables\":[\"events\"]}");
      try (RestNamespace namespace =
          (RestNamespace)
              LanceDbNamespaceClientBuilder.newBuilder()
                  .apiKey("real-key")
                  .database("real-db")
                  .endpoint(endpoint)
                  .config("header.X-Api-Key", "wrong-key-1")
                  .config("headers.x-api-key", "wrong-key-2")
                  .config("headers.X-API-KEY", "wrong-key-3")
                  .config("header.X-LanceDb-Database", "wrong-db-1")
                  .config("headers.x-lancedb-database", "wrong-db-2")
                  .config("headers.X-LANCEDB-DATABASE", "wrong-db-3")
                  .config("header.x-tenant", "tenant-1")
                  .config("headers.x-region", "west")
                  .build()) {
        ListTablesResponse response = namespace.listTables(listTables());
        assertTrue(response.getTables().contains("events"));
      }
    }

    assertEquals(10, requestHeaders.size());
    for (Headers headers : requestHeaders) {
      assertEquals(Collections.singletonList("real-key"), headers.get("x-api-key"));
      assertEquals(Collections.singletonList("real-db"), headers.get("x-lancedb-database"));
      assertEquals(Collections.singletonList("tenant-1"), headers.get("x-tenant"));
      assertEquals(Collections.singletonList("west"), headers.get("x-region"));
    }
  }

  @Test
  public void invalidDynamicContextProviderWrapsInitExceptionAsIllegalArgumentException() {
    LanceDbNamespaceClientBuilder builder =
        LanceDbNamespaceClientBuilder.newBuilder()
            .apiKey("test-key")
            .database("test-db")
            .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
            .config("dynamic_context_provider.impl", "com.lancedb.NoSuchContextProvider");
    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);
    assertTrue(
        exception
            .getMessage()
            .startsWith("Failed to construct namespace impl org.lance.namespace.RestNamespace: "));
    assertNotNull(exception.getCause());
  }

  @Test
  public void getNativeHandleReturnsInitializedHandle() {
    Map<String, String> config = new HashMap<String, String>();
    config.put("uri", "http://127.0.0.1:" + server.getAddress().getPort());
    config.put("header.x-api-key", "test-key");
    config.put("header.x-lancedb-database", "test-db");
    RetryingRestNamespace namespace = new RetryingRestNamespace();
    namespace.initialize(config, null);
    try {
      assertNotEquals(0L, namespace.getNativeHandle());
    } finally {
      namespace.close();
    }
    assertThrows(IllegalStateException.class, namespace::getNativeHandle);
  }

  /**
   * Every {@link RestNamespace} method must be overridden so future RPC methods added in Lance
   * cannot silently bypass retry coverage. Interface defaults that {@code RestNamespace} itself
   * leaves unimplemented are excluded.
   */
  @Test
  public void overridesEveryImplementedRestNamespaceMethod() {
    // Object methods never perform namespace RPCs. Do not add a RestNamespace method here.
    List<String> allowlist = Collections.emptyList();
    List<String> missing = new ArrayList<String>();
    for (Method method : nativeClientMethods()) {
      String signature = signature(method);
      if (allowlist.contains(signature)) {
        continue;
      }
      if (!declares(RetryingRestNamespace.class, method)) {
        missing.add(signature);
      }
    }
    assertTrue(
        missing.isEmpty(),
        "RetryingRestNamespace must override these to preserve retry coverage: " + missing);
    assertFalse(nativeClientMethods().isEmpty());
  }

  /**
   * Public instance methods whose body lives on {@link RestNamespace}. That is every method it
   * declares, including the {@link LanceNamespace} operations it implements. Inherited interface
   * defaults stay on {@link LanceNamespace} and are excluded.
   */
  private static List<Method> nativeClientMethods() {
    Map<String, Method> methods = new LinkedHashMap<String, Method>();
    collectImplemented(methods, RestNamespace.class.getDeclaredMethods());
    for (Method iface : LanceNamespace.class.getMethods()) {
      if (iface.getDeclaringClass() == Object.class || iface.isSynthetic()) {
        continue;
      }
      if (!Modifier.isPublic(iface.getModifiers()) || Modifier.isStatic(iface.getModifiers())) {
        continue;
      }
      try {
        Method implemented =
            RestNamespace.class.getMethod(iface.getName(), iface.getParameterTypes());
        if (implemented.getDeclaringClass() == RestNamespace.class) {
          methods.put(signature(implemented), implemented);
        }
      } catch (NoSuchMethodException e) {
        // Not part of this RestNamespace build.
      }
    }
    return new ArrayList<Method>(methods.values());
  }

  private static void collectImplemented(Map<String, Method> methods, Method[] declared) {
    for (Method method : declared) {
      if (method.isSynthetic() || method.getDeclaringClass() == Object.class) {
        continue;
      }
      int modifiers = method.getModifiers();
      if (!Modifier.isPublic(modifiers) || Modifier.isStatic(modifiers)) {
        continue;
      }
      methods.put(signature(method), method);
    }
  }

  private static boolean declares(Class<?> type, Method method) {
    try {
      Method found = type.getDeclaredMethod(method.getName(), method.getParameterTypes());
      return found.getDeclaringClass() == type;
    } catch (NoSuchMethodException e) {
      return false;
    }
  }

  private static String signature(Method method) {
    StringBuilder signature = new StringBuilder(method.getName()).append('(');
    Class<?>[] parameters = method.getParameterTypes();
    for (int i = 0; i < parameters.length; i++) {
      if (i > 0) {
        signature.append(',');
      }
      signature.append(parameters[i].getSimpleName());
    }
    return signature.append(')').toString();
  }

  private LanceNamespace namespace() {
    return LanceDbNamespaceClientBuilder.newBuilder()
        .apiKey("test-key")
        .database("test-db")
        .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
        .build();
  }

  private static ListTablesRequest listTables() {
    return new ListTablesRequest().id(Collections.singletonList("test"));
  }

  private void enqueue(int status, int code, String message) {
    replies.add(new Reply(status, "{\"code\":" + code + ",\"error\":\"" + message + "\"}", null));
  }

  private void enqueue(int status, String body) {
    replies.add(new Reply(status, body, null));
  }

  private static void drain(InputStream in) throws IOException {
    byte[] buf = new byte[4096];
    while (in.read(buf) != -1) {
      // Consume the request body so the client can finish the exchange.
    }
  }

  public static final class HeaderContextProvider implements DynamicContextProvider {
    private final String token;

    public HeaderContextProvider(Map<String, String> properties) {
      this.token = properties.get("token");
    }

    @Override
    public Map<String, String> provideContext(String operation, String objectId) {
      return Collections.singletonMap("headers.x-dynamic-token", token);
    }
  }

  private static final class Reply {
    private final int status;
    private final String body;
    private final String retryAfter;

    private Reply(int status, String body, String retryAfter) {
      this.status = status;
      this.body = body;
      this.retryAfter = retryAfter;
    }
  }
}

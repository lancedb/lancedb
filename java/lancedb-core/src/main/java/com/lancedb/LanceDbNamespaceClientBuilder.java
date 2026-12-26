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

import org.lance.namespace.LanceNamespace;
import org.lance.namespace.RestNamespace;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Util class to help construct a {@link LanceNamespace} for LanceDB.
 *
 * <p>For LanceDB Cloud (legacy hosted service), use the simplified builder API:
 *
 * <pre>{@code
 * import org.lance.namespace.LanceNamespace;
 *
 * // If your DB url is db://example-db, then your database here is example-db
 * LanceNamespace namespaceClient = LanceDbNamespaceClientBuilder.newBuilder()
 *     .apiKey("your_lancedb_cloud_api_key")
 *     .database("your_database_name")
 *     .build();
 * }</pre>
 *
 * <p>For LanceDB Enterprise deployments, use your custom endpoint:
 *
 * <pre>{@code
 * LanceNamespace namespaceClient = LanceDbNamespaceClientBuilder.newBuilder()
 *     .apiKey("your_lancedb_enterprise_api_key")
 *     .database("your_database_name")
 *     .endpoint("<your_enterprise_endpoint>")
 *     .build();
 * }</pre>
 */
public class LanceDbNamespaceClientBuilder {
  private static final String DEFAULT_REGION = "us-east-1";
  private static final String CLOUD_URL_PATTERN = "https://%s.%s.api.lancedb.com";
  // The names and values that build() sends. It ignores other entries too.
  private static final Pattern HEADER_KEY =
      Pattern.compile("headers?\\.([-!#$%&'*+.^_`|~0-9A-Za-z]+)");
  private static final Pattern HEADER_VALUE = Pattern.compile("[\\t -~]*");
  // LanceDbRestClient sets these for each request.
  private static final Set<String> REQUEST_HEADERS =
      new HashSet<>(Arrays.asList("content-length", "content-type", "transfer-encoding"));
  // Protected authentication and routing headers set via apiKey() and database().
  private static final Set<String> PROTECTED_HEADERS =
      new HashSet<>(Arrays.asList("x-api-key", "x-lancedb-database"));

  private String apiKey;
  private String database;
  private Optional<String> endpoint = Optional.empty();
  private Optional<String> region = Optional.empty();
  private Map<String, String> additionalConfig = new HashMap<>();

  private LanceDbNamespaceClientBuilder() {}

  /**
   * Create a new builder instance.
   *
   * @return A new LanceDbNamespaceClientBuilder
   */
  public static LanceDbNamespaceClientBuilder newBuilder() {
    return new LanceDbNamespaceClientBuilder();
  }

  /**
   * Set the API key (required).
   *
   * @param apiKey The LanceDB API key
   * @return This builder
   */
  public LanceDbNamespaceClientBuilder apiKey(String apiKey) {
    if (apiKey == null || apiKey.trim().isEmpty()) {
      throw new IllegalArgumentException("API key cannot be null or empty");
    }
    this.apiKey = apiKey;
    return this;
  }

  /**
   * Set the database name (required).
   *
   * @param database The database name
   * @return This builder
   */
  public LanceDbNamespaceClientBuilder database(String database) {
    if (database == null || database.trim().isEmpty()) {
      throw new IllegalArgumentException("Database cannot be null or empty");
    }
    this.database = database;
    return this;
  }

  /**
   * Set a custom endpoint URL (optional). When set, this overrides the default LanceDB Cloud URL
   * construction. Use this for LanceDB Enterprise deployments. Passing {@code null} clears any
   * previously set endpoint.
   *
   * @param endpoint The complete base URL for your LanceDB Enterprise deployment, or {@code null}
   *     to clear
   * @return This builder
   * @throws IllegalArgumentException if {@code endpoint} is non-null and empty or whitespace-only
   */
  public LanceDbNamespaceClientBuilder endpoint(String endpoint) {
    if (endpoint != null && endpoint.trim().isEmpty()) {
      throw new IllegalArgumentException("Endpoint cannot be empty");
    }
    this.endpoint = Optional.ofNullable(endpoint);
    return this;
  }

  /**
   * Set the region for LanceDB Cloud (optional). Defaults to "us-east-1" if not specified. This is
   * ignored when endpoint is set. Passing {@code null} clears any previously set region.
   *
   * @param region The AWS region (e.g., "us-east-1", "eu-west-1"), or {@code null} to clear
   * @return This builder
   * @throws IllegalArgumentException if {@code region} is non-null and empty or whitespace-only
   */
  public LanceDbNamespaceClientBuilder region(String region) {
    if (region != null && region.trim().isEmpty()) {
      throw new IllegalArgumentException("Region cannot be empty");
    }
    this.region = Optional.ofNullable(region);
    return this;
  }

  /**
   * Add additional configuration parameters.
   *
   * <p>A key {@code header.<name>} or {@code headers.<name>} adds an HTTP header to every request,
   * both for {@link #build()} and {@link #buildRestClient()}. Invalid header names and values are
   * ignored. Use {@link #apiKey(String)} and {@link #database(String)} for {@code x-api-key} and
   * {@code x-lancedb-database}; configured header entries for those names (regardless of prefix or
   * case) are ignored by both {@link #build()} and {@link #buildRestClient()}. The client from
   * {@link #buildRestClient()} also sets the content type and length itself, and it ignores all
   * other keys.
   *
   * @param key The configuration key
   * @param value The configuration value
   * @return This builder
   * @throws IllegalArgumentException if {@code key} is null, empty, or whitespace-only, or if
   *     {@code value} is null
   */
  public LanceDbNamespaceClientBuilder config(String key, String value) {
    if (key == null || key.trim().isEmpty()) {
      throw new IllegalArgumentException("Config key cannot be null or empty");
    }
    if (value == null) {
      throw new IllegalArgumentException("Config value cannot be null");
    }
    this.additionalConfig.put(key, value);
    return this;
  }

  /**
   * Build the LanceNamespace instance.
   *
   * <p>The returned client retries typed namespace throttling (error code 21) on reads and writes.
   * Reads also retry typed service unavailable (error code 17, including HTTP 503, connection
   * failures, and timeouts) and internal errors whose messages report an unparsed HTTP 429. All
   * other errors return after the first attempt. This includes an unparsed HTTP 429 on a write,
   * since the exception message alone cannot establish whether a write was applied.
   *
   * <p>A call can make up to four attempts, with base waits of 250 ms, 500 ms, and 1000 ms plus up
   * to 250 ms of jitter per wait. JNI passes the exception message without {@code Retry-After}, so
   * namespace calls use these delays. Credential refresh and namespace commits through the native
   * {@code Dataset.open} handle bypass this policy. The RTE client has its own 429/503 retry
   * budget.
   *
   * @return A configured LanceNamespace
   * @throws IllegalStateException if required parameters are missing
   */
  public LanceNamespace build() {
    validate();

    // Build configuration map
    Map<String, String> config = new HashMap<>(additionalConfig);
    config.keySet().removeIf(LanceDbNamespaceClientBuilder::isProtectedHeaderKey);
    config.put("header.x-lancedb-database", database);
    config.put("header.x-api-key", apiKey);
    config.put("uri", resolveUri());

    RetryingRestNamespace namespace = new RetryingRestNamespace();
    try {
      namespace.initialize(config, null);
    } catch (Exception e) {
      throw new IllegalArgumentException(
          "Failed to construct namespace impl "
              + RestNamespace.class.getName()
              + ": "
              + e.getMessage(),
          e);
    }
    return namespace;
  }

  /**
   * Build a {@link LanceDbRestClient} for the same endpoint.
   *
   * <p>Needed only for LanceDB routes that the Lance Namespace specification does not cover — the
   * RTE write path, reached through {@link LanceDbTableRTE}. Every other table operation belongs on
   * the {@link LanceNamespace} from {@link #build()}.
   *
   * <p>The returned client owns an HTTP connection pool; close it when you are done with it.
   *
   * @return A configured LanceDbRestClient
   * @throws IllegalStateException if required parameters are missing
   */
  public LanceDbRestClient buildRestClient() {
    validate();
    Map<String, String> headers = new HashMap<>();
    additionalConfig.forEach(
        (key, value) -> {
          Matcher header = HEADER_KEY.matcher(key);
          if (header.matches()
              && HEADER_VALUE.matcher(value).matches()
              && !REQUEST_HEADERS.contains(header.group(1).toLowerCase(Locale.ROOT))
              && !PROTECTED_HEADERS.contains(header.group(1).toLowerCase(Locale.ROOT))) {
            headers.put(header.group(1), value);
          }
        });
    return new LanceDbRestClient(resolveUri(), apiKey, database, headers);
  }

  private static boolean isProtectedHeaderKey(String key) {
    final String name;
    if (key.startsWith("headers.")) {
      name = key.substring("headers.".length());
    } else if (key.startsWith("header.")) {
      name = key.substring("header.".length());
    } else {
      return false;
    }
    return PROTECTED_HEADERS.contains(name.trim().toLowerCase(Locale.ROOT));
  }

  private void validate() {
    if (apiKey == null) {
      throw new IllegalStateException("API key is required");
    }
    if (database == null) {
      throw new IllegalStateException("Database is required");
    }
  }

  /** The custom endpoint when set, else the LanceDB Cloud URL for this database and region. */
  String resolveUri() {
    if (endpoint.isPresent()) {
      return LanceDbRestClient.stripTrailingSlashes(endpoint.get());
    }
    return String.format(CLOUD_URL_PATTERN, database, region.orElse(DEFAULT_REGION));
  }
}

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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Map;
import java.util.Objects;

/**
 * Minimal HTTP client for LanceDB Enterprise routes that the Lance Namespace specification does not
 * cover.
 *
 * <p>Most table operations reach LanceDB through {@link org.lance.namespace.LanceNamespace}, which
 * is generated from the namespace spec. A handful of routes — the RTE write path in particular —
 * are served by the same endpoint but are not part of that spec, so they are issued directly here.
 * See {@link LanceDbTableRTE}.
 *
 * <p>Obtain one from {@link LanceDbNamespaceClientBuilder#buildRestClient()}.
 */
public class LanceDbRestClient implements Closeable {
  private static final ObjectMapper MAPPER =
      new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  private final String baseUri;
  private final URI parsedBaseUri;
  private final String apiKey;
  private final String database;
  private final Map<String, String> headers;
  private final CloseableHttpClient http;

  LanceDbRestClient(String baseUri, String apiKey, String database, Map<String, String> headers) {
    if (baseUri == null) {
      throw new IllegalArgumentException("Base URI cannot be null");
    }
    String normalized = stripTrailingSlashes(baseUri);
    URI parsed = URI.create(normalized);
    if (parsed.getScheme() == null || parsed.getHost() == null || parsed.getHost().isEmpty()) {
      throw new IllegalArgumentException("Base URI must include scheme and host: " + baseUri);
    }
    if (parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
      throw new IllegalArgumentException(
          "Base URI must not include a query or fragment: " + baseUri);
    }
    this.baseUri = normalized;
    this.parsedBaseUri = parsed;
    this.apiKey = apiKey;
    this.database = database;
    this.headers = headers;
    // Automatic retries off, deliberately. The default strategy retries 429 and 503 —
    // exactly the two statuses LanceDbTableRTE.checkpointRTE() acts on — which would
    // silently double its explicit retry budget and would also retry compact_rte in
    // place, where the loop is designed to fall through to a fresh stats poll instead.
    // The checkpoint loop owns the 421/429/503 transitions; the transport must not.
    // Namespace throttling is retried by RetryingRestNamespace instead.
    //
    // Redirects off too: HttpClient copies custom headers such as x-api-key onto the
    // redirected request, even when it goes to a different host.
    this.http = HttpClients.custom().disableAutomaticRetries().disableRedirectHandling().build();
  }

  /**
   * POST {@code path}, sending {@code body} as JSON when it is non-null.
   *
   * @param path Absolute request path (optionally followed by a query string), beginning with
   *     {@code /}.
   * @param body Object to serialize as the request body, or null to send no body.
   * @return The parsed response body, or null when the response body is empty or whitespace-only.
   * @throws IllegalArgumentException if {@code path} is null, empty, does not start with {@code /},
   *     starts with {@code //}, contains a fragment, or alters the target URI.
   * @throws HttpException if the server returned a non-2xx status.
   */
  public JsonNode post(String path, Object body) {
    HttpPost request = new HttpPost(resolveRequestUri(path));
    headers.forEach(request::setHeader);
    request.setHeader("x-api-key", apiKey);
    request.setHeader("x-lancedb-database", database);
    try {
      if (body != null) {
        request.setEntity(
            new StringEntity(MAPPER.writeValueAsString(body), ContentType.APPLICATION_JSON));
      }
      return http.execute(
          request,
          response -> {
            String text =
                response.getEntity() == null ? "" : EntityUtils.toString(response.getEntity());
            int status = response.getCode();
            if (status < 200 || status >= 300) {
              throw new HttpException(status, "LanceDB request to " + path + " failed: " + text);
            }
            if (text.isEmpty()) {
              return null;
            }
            JsonNode parsed = MAPPER.readTree(text);
            return parsed == null || parsed.isMissingNode() ? null : parsed;
          });
    } catch (IOException e) {
      throw new UncheckedIOException("LanceDB request to " + path + " failed", e);
    }
  }

  @Override
  public void close() throws IOException {
    http.close();
  }

  private URI resolveRequestUri(String path) {
    if (path == null || path.isEmpty() || !path.startsWith("/") || path.startsWith("//")) {
      throw new IllegalArgumentException(
          "Request path must be non-empty, start with '/', and not start with '//': " + path);
    }
    final URI resolved;
    try {
      resolved = URI.create(baseUri + path);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Malformed request path: " + path, e);
    }
    if (resolved.getRawFragment() != null) {
      throw new IllegalArgumentException("Request path must not include a fragment: " + path);
    }
    if (!Objects.equals(resolved.getScheme(), parsedBaseUri.getScheme())
        || !Objects.equals(resolved.getAuthority(), parsedBaseUri.getAuthority())
        || !Objects.equals(resolved.getRawAuthority(), parsedBaseUri.getRawAuthority())
        || !Objects.equals(resolved.getUserInfo(), parsedBaseUri.getUserInfo())
        || !Objects.equals(resolved.getRawUserInfo(), parsedBaseUri.getRawUserInfo())
        || !Objects.equals(resolved.getHost(), parsedBaseUri.getHost())
        || resolved.getPort() != parsedBaseUri.getPort()) {
      throw new IllegalArgumentException("Request path must not alter target authority: " + path);
    }
    return resolved;
  }

  static String stripTrailingSlashes(String uri) {
    int end = uri.length();
    while (end > 0 && uri.charAt(end - 1) == '/') {
      end--;
    }
    return uri.substring(0, end);
  }

  /**
   * A non-2xx response.
   *
   * <p>The status is exposed because callers act on it: {@link LanceDbTableRTE#checkpointRTE()}
   * treats 429 and 503 as retryable and 421 as a lost node claim.
   */
  public static class HttpException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final int statusCode;

    public HttpException(int statusCode, String message) {
      super(message);
      this.statusCode = statusCode;
    }

    /** The HTTP status the failed response carried. */
    public int statusCode() {
      return statusCode;
    }
  }
}

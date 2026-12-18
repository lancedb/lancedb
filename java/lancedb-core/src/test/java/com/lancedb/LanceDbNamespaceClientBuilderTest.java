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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** Unit tests for LanceDbNamespaceClientBuilder. */
public class LanceDbNamespaceClientBuilderTest {

  @Test
  public void testBuilderRequiresApiKey() {
    LanceDbNamespaceClientBuilder builder =
        LanceDbNamespaceClientBuilder.newBuilder().database("test-db");

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
    assertEquals("API key is required", exception.getMessage());
  }

  @Test
  public void testBuilderRequiresDatabase() {
    LanceDbNamespaceClientBuilder builder =
        LanceDbNamespaceClientBuilder.newBuilder().apiKey("test-api-key");

    IllegalStateException exception = assertThrows(IllegalStateException.class, builder::build);
    assertEquals("Database is required", exception.getMessage());
  }

  @Test
  public void testApiKeyCannotBeNull() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().apiKey(null));
    assertEquals("API key cannot be null or empty", exception.getMessage());
  }

  @Test
  public void testApiKeyCannotBeEmpty() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().apiKey("  "));
    assertEquals("API key cannot be null or empty", exception.getMessage());
  }

  @Test
  public void testDatabaseCannotBeNull() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().database(null));
    assertEquals("Database cannot be null or empty", exception.getMessage());
  }

  @Test
  public void testDatabaseCannotBeEmpty() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().database("  "));
    assertEquals("Database cannot be null or empty", exception.getMessage());
  }

  @Test
  public void testEndpointCannotBeEmpty() {
    IllegalArgumentException emptyException =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().endpoint(""));
    assertEquals("Endpoint cannot be empty", emptyException.getMessage());

    IllegalArgumentException blankException =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().endpoint("   "));
    assertEquals("Endpoint cannot be empty", blankException.getMessage());
  }

  @Test
  public void testEndpointNullClearsPreviousEndpoint() {
    LanceDbNamespaceClientBuilder builder =
        LanceDbNamespaceClientBuilder.newBuilder()
            .database("test-db")
            .region("eu-west-1")
            .endpoint("https://enterprise.example.com");

    assertEquals("https://enterprise.example.com", builder.resolveUri());
    assertSame(builder, builder.endpoint(null));
    assertEquals("https://test-db.eu-west-1.api.lancedb.com", builder.resolveUri());
  }

  @Test
  public void testRegionCannotBeEmpty() {
    IllegalArgumentException emptyException =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().region(""));
    assertEquals("Region cannot be empty", emptyException.getMessage());

    IllegalArgumentException blankException =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().region("   "));
    assertEquals("Region cannot be empty", blankException.getMessage());
  }

  @Test
  public void testRegionNullClearsPreviousRegion() {
    LanceDbNamespaceClientBuilder builder =
        LanceDbNamespaceClientBuilder.newBuilder().database("test-db").region("eu-west-1");

    assertEquals("https://test-db.eu-west-1.api.lancedb.com", builder.resolveUri());
    assertSame(builder, builder.region(null));
    assertEquals("https://test-db.us-east-1.api.lancedb.com", builder.resolveUri());
  }

  @Test
  public void testConfigKeyCannotBeNullOrEmpty() {
    IllegalArgumentException nullKeyException =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().config(null, "v"));
    assertEquals("Config key cannot be null or empty", nullKeyException.getMessage());

    IllegalArgumentException emptyKeyException =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().config("", "v"));
    assertEquals("Config key cannot be null or empty", emptyKeyException.getMessage());

    IllegalArgumentException blankKeyException =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().config("   ", "v"));
    assertEquals("Config key cannot be null or empty", blankKeyException.getMessage());
  }

  @Test
  public void testConfigValueCannotBeNull() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> LanceDbNamespaceClientBuilder.newBuilder().config("k", null));
    assertEquals("Config value cannot be null", exception.getMessage());
  }

  @Test
  public void testBuilderFluentApi() {
    // Verify the builder returns itself for chaining
    LanceDbNamespaceClientBuilder builder = LanceDbNamespaceClientBuilder.newBuilder();

    assertSame(builder, builder.apiKey("test-key"));
    assertSame(builder, builder.database("test-db"));
    assertSame(builder, builder.endpoint("http://localhost:8080"));
    assertSame(builder, builder.region("eu-west-1"));
    assertSame(builder, builder.config("custom-key", "custom-value"));
  }

  @Test
  public void testNewBuilderCreatesNewInstance() {
    LanceDbNamespaceClientBuilder builder1 = LanceDbNamespaceClientBuilder.newBuilder();
    LanceDbNamespaceClientBuilder builder2 = LanceDbNamespaceClientBuilder.newBuilder();

    assertNotSame(builder1, builder2);
  }
}

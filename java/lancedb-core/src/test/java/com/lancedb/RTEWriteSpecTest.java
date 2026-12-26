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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link RTEWriteSpec}. */
public class RTEWriteSpecTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @ParameterizedTest
  @ValueSource(ints = {1, 1024})
  public void testBucketAcceptsDocumentedBounds(int numBuckets) {
    RTEWriteSpec spec = RTEWriteSpec.bucket("id", numBuckets);

    assertEquals(RTEWriteSpec.Sharding.BUCKET, spec.sharding());
    assertEquals("id", spec.column());
    assertEquals(Integer.valueOf(numBuckets), spec.numBuckets());
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 1025})
  public void testBucketRejectsOutOfRangeValues(int numBuckets) {
    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, () -> RTEWriteSpec.bucket("id", numBuckets));

    assertTrue(exception.getMessage().contains("1"));
    assertTrue(exception.getMessage().contains("1024"));
  }

  @Test
  public void testIdentityAndUnshardedOmitBucketCount() {
    RTEWriteSpec identity = RTEWriteSpec.identity("tenant");
    assertEquals(RTEWriteSpec.Sharding.IDENTITY, identity.sharding());
    assertEquals("tenant", identity.column());
    assertNull(identity.numBuckets());

    RTEWriteSpec unsharded = RTEWriteSpec.unsharded();
    assertEquals(RTEWriteSpec.Sharding.UNSHARDED, unsharded.sharding());
    assertNull(unsharded.column());
    assertNull(unsharded.numBuckets());
  }

  @Test
  public void testFromJsonAllowsAbsentEmptyAndStringWriterConfigDefaults() throws Exception {
    RTEWriteSpec absent =
        RTEWriteSpec.fromJson(MAPPER.readTree("{\"sharding\":{\"mode\":\"unsharded\"}}"));
    assertEquals(Collections.emptyMap(), absent.writerConfigDefaults());

    RTEWriteSpec empty =
        RTEWriteSpec.fromJson(
            MAPPER.readTree(
                "{\"sharding\":{\"mode\":\"unsharded\"},\"writer_config_defaults\":{}}"));
    assertEquals(Collections.emptyMap(), empty.writerConfigDefaults());

    RTEWriteSpec populated =
        RTEWriteSpec.fromJson(
            MAPPER.readTree(
                "{\"sharding\":{\"mode\":\"unsharded\"},"
                    + "\"writer_config_defaults\":{\"durable_write\":\"true\","
                    + "\"max_memtable_rows\":\"50000\"}}"));
    Map<String, String> expected = new HashMap<String, String>();
    expected.put("durable_write", "true");
    expected.put("max_memtable_rows", "50000");
    assertEquals(expected, populated.writerConfigDefaults());
  }

  @ParameterizedTest
  @ValueSource(strings = {"null", "[]", "\"bad\"", "42", "true"})
  public void testFromJsonRejectsNonObjectWriterConfigDefaults(String defaultsJson)
      throws Exception {
    String payload =
        "{\"sharding\":{\"mode\":\"unsharded\"},\"writer_config_defaults\":" + defaultsJson + "}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("writer_config_defaults"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"123", "true", "null", "[]", "{}"})
  public void testFromJsonRejectsNonStringWriterConfigDefaultValue(String valueJson)
      throws Exception {
    String payload =
        "{\"sharding\":{\"mode\":\"unsharded\"},"
            + "\"writer_config_defaults\":{\"durable_write\":"
            + valueJson
            + "}}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("writer_config_defaults"));
    assertTrue(exception.getMessage().contains("durable_write"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"{}", "{\"sharding\":null}"})
  public void testFromJsonRejectsMissingOrNullSharding(String payload) throws Exception {
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("sharding"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"sharding\":[]}",
        "{\"sharding\":\"hash\"}",
        "{\"sharding\":1}",
        "{\"sharding\":true}"
      })
  public void testFromJsonRejectsNonObjectSharding(String payload) throws Exception {
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("sharding"));
    assertTrue(exception.getMessage().contains("not a JSON object"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"{}", "{\"mode\":null}"})
  public void testFromJsonRejectsMissingOrNullShardingMode(String shardingJson) throws Exception {
    String payload = "{\"sharding\":" + shardingJson + "}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response has no sharding mode"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"{\"mode\":123}", "{\"mode\":true}", "{\"mode\":[]}", "{\"mode\":{}}"})
  public void testFromJsonRejectsNonStringShardingMode(String shardingJson) throws Exception {
    String payload = "{\"sharding\":" + shardingJson + "}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("mode"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"123", "true", "[]", "{}"})
  public void testFromJsonRejectsNonStringShardingColumn(String columnJson) throws Exception {
    String payload = "{\"sharding\":{\"mode\":\"identity\",\"column\":" + columnJson + "}}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("column"));
  }

  @Test
  public void testFromJsonAllowsAbsentNullAndStringShardingColumn() throws Exception {
    RTEWriteSpec absent =
        RTEWriteSpec.fromJson(MAPPER.readTree("{\"sharding\":{\"mode\":\"unsharded\"}}"));
    assertNull(absent.column());

    RTEWriteSpec explicitNull =
        RTEWriteSpec.fromJson(
            MAPPER.readTree("{\"sharding\":{\"mode\":\"unsharded\",\"column\":null}}"));
    assertNull(explicitNull.column());

    RTEWriteSpec present =
        RTEWriteSpec.fromJson(
            MAPPER.readTree("{\"sharding\":{\"mode\":\"identity\",\"column\":\"tenant\"}}"));
    assertEquals("tenant", present.column());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "\"abc\"",
        "\"8\"",
        "true",
        "1.5",
        "1.0",
        "4294967297",
        "2147483648",
        "-2147483649",
        "[]",
        "{}"
      })
  public void testFromJsonRejectsInvalidShardingNumBuckets(String numBucketsJson) throws Exception {
    String payload =
        "{\"sharding\":{\"mode\":\"bucket\",\"column\":\"id\",\"num_buckets\":"
            + numBucketsJson
            + "}}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("num_buckets"));
  }

  @Test
  public void testFromJsonAllowsAbsentNullAndValidIntShardingNumBuckets() throws Exception {
    RTEWriteSpec absent =
        RTEWriteSpec.fromJson(MAPPER.readTree("{\"sharding\":{\"mode\":\"unsharded\"}}"));
    assertNull(absent.numBuckets());

    RTEWriteSpec explicitNull =
        RTEWriteSpec.fromJson(
            MAPPER.readTree("{\"sharding\":{\"mode\":\"unsharded\",\"num_buckets\":null}}"));
    assertNull(explicitNull.numBuckets());

    RTEWriteSpec minBuckets =
        RTEWriteSpec.fromJson(
            MAPPER.readTree(
                "{\"sharding\":{\"mode\":\"bucket\",\"column\":\"id\",\"num_buckets\":1}}"));
    assertEquals(Integer.valueOf(1), minBuckets.numBuckets());

    RTEWriteSpec maxBuckets =
        RTEWriteSpec.fromJson(
            MAPPER.readTree(
                "{\"sharding\":{\"mode\":\"bucket\",\"column\":\"id\",\"num_buckets\":1024}}"));
    assertEquals(Integer.valueOf(1024), maxBuckets.numBuckets());
  }

  @ParameterizedTest
  @ValueSource(strings = {"range", "", "BUCKET"})
  public void testFromJsonRejectsUnknownShardingModeWithIllegalStateException(String mode)
      throws Exception {
    String payload = "{\"sharding\":{\"mode\":\"" + mode + "\"}}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
    assertTrue(exception.getMessage().contains("Unknown sharding mode"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"mode\":\"unsharded\",\"column\":\"id\"}",
        "{\"mode\":\"unsharded\",\"column\":\"\"}",
        "{\"mode\":\"unsharded\",\"column\":\"id\",\"num_buckets\":-5}",
        "{\"mode\":\"unsharded\",\"num_buckets\":-1}",
        "{\"mode\":\"unsharded\",\"num_buckets\":0}",
        "{\"mode\":\"unsharded\",\"num_buckets\":16}",
        "{\"mode\":\"identity\",\"column\":\"tenant\",\"num_buckets\":-1}",
        "{\"mode\":\"identity\",\"column\":\"tenant\",\"num_buckets\":0}",
        "{\"mode\":\"identity\",\"column\":\"tenant\",\"num_buckets\":16}"
      })
  public void testFromJsonRejectsExtraneousShardingFieldsForMode(String shardingJson)
      throws Exception {
    String payload = "{\"sharding\":" + shardingJson + "}";
    IllegalStateException exception =
        assertThrows(
            IllegalStateException.class, () -> RTEWriteSpec.fromJson(MAPPER.readTree(payload)));
    assertTrue(exception.getMessage().contains("get_rte_spec response"));
  }

  @Test
  public void testWithMaintainedIndexesRejectsNullElements() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> RTEWriteSpec.unsharded().withMaintainedIndexes(Arrays.asList("id_idx", null)));
    assertTrue(exception.getMessage().contains("maintainedIndexes"));
  }

  @Test
  public void testWithWriterConfigDefaultsRejectsNullKeysAndValues() {
    Map<String, String> nullKey = new HashMap<String, String>();
    nullKey.put(null, "true");
    IllegalArgumentException keyException =
        assertThrows(
            IllegalArgumentException.class,
            () -> RTEWriteSpec.unsharded().withWriterConfigDefaults(nullKey));
    assertTrue(keyException.getMessage().contains("writerConfigDefaults"));

    Map<String, String> nullValue = new HashMap<String, String>();
    nullValue.put("durable_write", null);
    IllegalArgumentException valueException =
        assertThrows(
            IllegalArgumentException.class,
            () -> RTEWriteSpec.unsharded().withWriterConfigDefaults(nullValue));
    assertTrue(valueException.getMessage().contains("durable_write"));
  }
}

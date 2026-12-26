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

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Specification enabling the realtime engine (RTE), which routes {@code mergeInsert} through
 * Lance's MemWAL LSM-style write path.
 *
 * <p>Construct via {@link #bucket}, {@link #identity}, or {@link #unsharded}, then optionally chain
 * {@link #withMaintainedIndexes} and {@link #withWriterConfigDefaults}. Install it with {@link
 * LanceDbTableRTE#enableRTE} and remove it with {@link LanceDbTableRTE#disableRTE}.
 *
 * <p>This is deliberately not {@code org.lance.memwal.InitializeMemWalParams}. That type is Lance's
 * own, and its maintained-index default is the opposite of this one: it defaults to maintaining
 * <em>nothing</em>, while a fresh spec here maintains <em>every</em> index. It also cannot express
 * the null that asks the server to resolve the set.
 */
public class RTEWriteSpec {

  private static final String CONTEXT = "get_rte_spec response";
  private static final int MIN_BUCKETS = 1;
  private static final int MAX_BUCKETS = 1024;

  /** How writes are routed to RTE shards. */
  public enum Sharding {
    /** Hash-bucket writes by a scalar column. */
    BUCKET("bucket"),
    /** Shard by the raw value of a scalar column. */
    IDENTITY("identity"),
    /** Route every write to a single shard. */
    UNSHARDED("unsharded");

    private final String wireName;

    Sharding(String wireName) {
      this.wireName = wireName;
    }

    String wireName() {
      return wireName;
    }

    static Sharding fromWireName(String name) {
      for (Sharding s : values()) {
        if (s.wireName.equals(name)) {
          return s;
        }
      }
      throw new IllegalArgumentException("Unknown sharding mode: " + name);
    }
  }

  private final Sharding sharding;
  private final String column;
  private final Integer numBuckets;
  private final List<String> maintainedIndexes;
  private final Map<String, String> writerConfigDefaults;

  private RTEWriteSpec(
      Sharding sharding,
      String column,
      Integer numBuckets,
      List<String> maintainedIndexes,
      Map<String, String> writerConfigDefaults) {
    if (sharding == Sharding.UNSHARDED && column != null) {
      throw new IllegalArgumentException("Column must be null for unsharded spec, got " + column);
    }
    if (sharding != Sharding.UNSHARDED && (column == null || column.trim().isEmpty())) {
      throw new IllegalArgumentException("Column cannot be null or empty");
    }
    if (sharding != Sharding.BUCKET && numBuckets != null) {
      throw new IllegalArgumentException(
          "numBuckets must be null for " + sharding.wireName() + " spec, got " + numBuckets);
    }
    if (sharding == Sharding.BUCKET
        && (numBuckets == null || numBuckets < MIN_BUCKETS || numBuckets > MAX_BUCKETS)) {
      throw new IllegalArgumentException(
          "numBuckets must be between "
              + MIN_BUCKETS
              + " and "
              + MAX_BUCKETS
              + ", got "
              + numBuckets);
    }
    this.sharding = sharding;
    this.column = column;
    this.numBuckets = numBuckets;
    this.maintainedIndexes = maintainedIndexes;
    this.writerConfigDefaults = writerConfigDefaults;
  }

  /**
   * Hash-bucket sharding by a scalar column, maintaining every index on the table.
   *
   * <p>Iceberg-compatible Murmur3-x86-32 (seed 0) is used, so each row's {@code bucket(column,
   * numBuckets)} value is stable across processes.
   *
   * @param column A non-nested column with a supported scalar type.
   * @param numBuckets The number of buckets, in {@code [1, 1024]}.
   * @throws IllegalArgumentException if {@code column} is null or empty, or {@code numBuckets} is
   *     outside {@code [1, 1024]}.
   */
  public static RTEWriteSpec bucket(String column, int numBuckets) {
    return new RTEWriteSpec(
        Sharding.BUCKET, column, numBuckets, null, new HashMap<String, String>());
  }

  /**
   * Identity sharding — shard by the raw value of {@code column} — maintaining every index on the
   * table.
   *
   * <p>{@code column} must be a deterministic function of the unenforced primary key: every row
   * with a given primary key must always produce the same {@code column} value, or upserts of that
   * key can land in different shards and a stale version can win.
   */
  public static RTEWriteSpec identity(String column) {
    return new RTEWriteSpec(Sharding.IDENTITY, column, null, null, new HashMap<String, String>());
  }

  /** No sharding — every write goes to a single RTE shard — maintaining every index. */
  public static RTEWriteSpec unsharded() {
    return new RTEWriteSpec(Sharding.UNSHARDED, null, null, null, new HashMap<String, String>());
  }

  /**
   * Set the indexes the RTE keeps up to date as rows are appended.
   *
   * <p>Pass {@code null} (the default for a fresh spec) to maintain every index the table has,
   * including ones created later. Pass an empty list to maintain none.
   *
   * <p>Note that {@code null} and the empty list mean opposite things here.
   *
   * @param maintainedIndexes Index names to maintain, an empty list for none, or {@code null} for
   *     automatic selection. Non-null lists must not contain {@code null} elements.
   * @return A new {@link RTEWriteSpec} with the given maintained index selection.
   * @throws IllegalArgumentException if {@code maintainedIndexes} is non-null and contains a {@code
   *     null} element.
   */
  public RTEWriteSpec withMaintainedIndexes(List<String> maintainedIndexes) {
    List<String> copy = null;
    if (maintainedIndexes != null) {
      copy = new ArrayList<String>(maintainedIndexes.size());
      for (String index : maintainedIndexes) {
        if (index == null) {
          throw new IllegalArgumentException("maintainedIndexes cannot contain null elements");
        }
        copy.add(index);
      }
    }
    return new RTEWriteSpec(sharding, column, numBuckets, copy, writerConfigDefaults);
  }

  /**
   * Set default {@code ShardWriter} configuration recorded in the MemWAL index.
   *
   * <p>A sparse override map: only the keys you set are recorded. Recognized keys include {@code
   * durable_write}, {@code max_wal_buffer_size}, {@code max_memtable_size}, {@code
   * max_memtable_rows}, {@code max_memtable_batches}, {@code manifest_scan_batch_size}, {@code
   * max_unflushed_memtable_bytes}, and {@code enable_memtable}. Duration knobs carry an {@code _ms}
   * suffix. If the writer rejects {@code max_wal_flush_interval_ms}, omit the key for the 100 ms
   * default or set it to an integer string from {@code "1"} to {@code "60000"}. The timer is
   * required even when {@code durable_write} is false.
   *
   * @param writerConfigDefaults Non-null map of configuration keys and values; neither keys nor
   *     values may be {@code null}.
   * @return A new {@link RTEWriteSpec} with the given writer configuration defaults.
   * @throws IllegalArgumentException if {@code writerConfigDefaults} is {@code null} or contains a
   *     {@code null} key or {@code null} value.
   */
  public RTEWriteSpec withWriterConfigDefaults(Map<String, String> writerConfigDefaults) {
    if (writerConfigDefaults == null) {
      throw new IllegalArgumentException("writerConfigDefaults cannot be null");
    }
    Map<String, String> copy = new HashMap<String, String>(writerConfigDefaults.size());
    for (Map.Entry<String, String> entry : writerConfigDefaults.entrySet()) {
      if (entry.getKey() == null) {
        throw new IllegalArgumentException("writerConfigDefaults cannot contain null keys");
      }
      if (entry.getValue() == null) {
        throw new IllegalArgumentException(
            "writerConfigDefaults value for key '" + entry.getKey() + "' cannot be null");
      }
      copy.put(entry.getKey(), entry.getValue());
    }
    return new RTEWriteSpec(sharding, column, numBuckets, maintainedIndexes, copy);
  }

  /** How writes are routed to shards. */
  public Sharding sharding() {
    return sharding;
  }

  /** The sharding column for {@link Sharding#BUCKET} and {@link Sharding#IDENTITY}, else null. */
  public String column() {
    return column;
  }

  /** The bucket count for {@link Sharding#BUCKET}, else null. */
  public Integer numBuckets() {
    return numBuckets;
  }

  /**
   * Which indexes the RTE maintains.
   *
   * <p>Null selects automatically: every supported index the table has now or gains later. An empty
   * list maintains none. A non-empty list maintains exactly those.
   */
  public List<String> maintainedIndexes() {
    return maintainedIndexes == null ? null : Collections.unmodifiableList(maintainedIndexes);
  }

  /** Default {@code ShardWriter} configuration recorded in the MemWAL index. */
  public Map<String, String> writerConfigDefaults() {
    return Collections.unmodifiableMap(writerConfigDefaults);
  }

  /** Render this spec as the {@code enable_rte} request body. */
  Map<String, Object> toRequestBody() {
    Map<String, Object> shardingBody = new LinkedHashMap<String, Object>();
    shardingBody.put("mode", sharding.wireName());
    if (column != null) {
      shardingBody.put("column", column);
    }
    if (numBuckets != null) {
      shardingBody.put("num_buckets", numBuckets);
    }

    Map<String, Object> body = new LinkedHashMap<String, Object>();
    body.put("sharding", shardingBody);
    // Null is meaningful: it asks the server to resolve every maintainable index.
    body.put("maintained_indexes", maintainedIndexes);
    body.put("writer_config_defaults", writerConfigDefaults);
    return body;
  }

  /**
   * Rebuild a spec from a {@code get_rte_spec} response body.
   *
   * <p>A null {@code maintained_indexes} selects every index the table has; an empty list selects
   * none.
   */
  static RTEWriteSpec fromJson(JsonNode node) {
    JsonFields.requiredObject(node, CONTEXT);
    JsonNode shardingNode = node.get("sharding");
    if (shardingNode == null || shardingNode.isNull()) {
      throw new IllegalStateException(CONTEXT + " is missing required field 'sharding'");
    }
    if (!shardingNode.isObject()) {
      throw new IllegalStateException(
          CONTEXT + " field 'sharding' is not a JSON object: " + shardingNode);
    }

    JsonNode modeNode = shardingNode.get("mode");
    if (modeNode == null || modeNode.isNull()) {
      throw new IllegalStateException(CONTEXT + " has no sharding mode");
    }
    if (!modeNode.isTextual()) {
      throw new IllegalStateException(
          CONTEXT + " field 'sharding.mode' is not a string: " + modeNode);
    }
    final Sharding sharding;
    try {
      sharding = Sharding.fromWireName(modeNode.asText());
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(CONTEXT + " has invalid sharding: " + e.getMessage(), e);
    }
    final String column = optionalShardingText(shardingNode, "column");
    final Integer numBuckets = optionalShardingInt(shardingNode, "num_buckets");

    // Absent or null is the automatic selection; anything else has to be an
    // array of names. Reading a string or an object as automatic would turn a
    // malformed response into "maintain every index", which is a policy, not a
    // parse failure.
    JsonNode indexesNode = JsonFields.optionalArray(node, "maintained_indexes", CONTEXT);
    List<String> maintainedIndexes = null;
    if (indexesNode != null) {
      maintainedIndexes = new ArrayList<String>();
      for (JsonNode index : indexesNode) {
        if (!index.isTextual()) {
          throw new IllegalStateException(
              CONTEXT + ": maintained_indexes must hold index names, got " + index);
        }
        maintainedIndexes.add(index.asText());
      }
    }

    Map<String, String> defaults = new HashMap<String, String>();
    JsonNode defaultsNode = node.get("writer_config_defaults");
    if (defaultsNode != null) {
      if (!defaultsNode.isObject()) {
        throw new IllegalStateException(
            CONTEXT + " field 'writer_config_defaults' is not a JSON object: " + defaultsNode);
      }
      defaultsNode
          .fieldNames()
          .forEachRemaining(
              name -> {
                JsonNode value = defaultsNode.get(name);
                if (value == null || !value.isTextual()) {
                  throw new IllegalStateException(
                      CONTEXT
                          + " field 'writer_config_defaults' entry '"
                          + name
                          + "' is not a string: "
                          + value);
                }
                defaults.put(name, value.asText());
              });
    }

    try {
      return new RTEWriteSpec(sharding, column, numBuckets, maintainedIndexes, defaults);
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(CONTEXT + " has invalid sharding: " + e.getMessage(), e);
    }
  }

  private static String optionalShardingText(JsonNode shardingNode, String field) {
    JsonNode value = shardingNode.get(field);
    if (value == null || value.isNull()) {
      return null;
    }
    if (!value.isTextual()) {
      throw new IllegalStateException(
          CONTEXT + " field 'sharding." + field + "' is not a string: " + value);
    }
    return value.asText();
  }

  private static Integer optionalShardingInt(JsonNode shardingNode, String field) {
    JsonNode value = shardingNode.get(field);
    if (value == null || value.isNull()) {
      return null;
    }
    if (!value.isIntegralNumber() || !value.canConvertToInt()) {
      throw new IllegalStateException(
          CONTEXT + " field 'sharding." + field + "' is not a 32-bit integer: " + value);
    }
    return value.intValue();
  }

  @Override
  public String toString() {
    return "RTEWriteSpec{sharding="
        + sharding
        + ", column="
        + column
        + ", numBuckets="
        + numBuckets
        + ", maintainedIndexes="
        + maintainedIndexes
        + ", writerConfigDefaults="
        + writerConfigDefaults
        + "}";
  }
}

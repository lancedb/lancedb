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

import java.util.OptionalLong;

/** One SSTable. */
public class SsTableStats {
  private static final String CONTEXT = "generation stats";

  private final long generation;
  private final long bytes;
  private final Long rows;

  SsTableStats(long generation, long bytes, Long rows) {
    this.generation = generation;
    this.bytes = bytes;
    this.rows = rows;
  }

  /** The generation number. Increases as memtables are frozen into SSTables. */
  public long generation() {
    return generation;
  }

  /** On-disk size of the generation. */
  public long bytes() {
    return bytes;
  }

  /**
   * Rows in this generation, present only when {@code includeSstableRows} was requested. Off by
   * default because each count opens an uncached Lance dataset.
   */
  public OptionalLong rows() {
    return rows == null ? OptionalLong.empty() : OptionalLong.of(rows);
  }

  static SsTableStats fromJson(JsonNode node) {
    JsonFields.requiredObject(node, CONTEXT);
    long generation = JsonFields.requiredNonNegativeLong(node, "generation", CONTEXT);
    long bytes = JsonFields.requiredNonNegativeLong(node, "bytes", CONTEXT);
    Long rows = JsonFields.optionalNonNegativeLong(node, "rows", CONTEXT);
    return new SsTableStats(generation, bytes, rows);
  }

  @Override
  public String toString() {
    return "SsTableStats{generation=" + generation + ", bytes=" + bytes + ", rows=" + rows + "}";
  }
}

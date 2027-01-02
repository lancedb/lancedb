// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { type RecordBatch, type Schema, tableFromIPC } from "./arrow";
import { bindErrorTranslator, materializeLanceError } from "./errors";
import {
  type NativePermutationOptions,
  type NativePermutationReader,
  Table as NativeTable,
  openPermutationReader,
} from "./native.js";
import type { Table } from "./table";

/**
 * Options for opening a {@link PermutationReader}.
 *
 * For fixed-length window plans, `offset`, `limit`, and `batchSize` count
 * whole windows.
 */
export interface PermutationReaderOptions {
  /**
   * Zero-based split index or exact stored split name.
   *
   * Defaults to `0`. Names are resolved against the plan's `split_names`
   * metadata using the first matching entry. Missing, malformed, or unknown
   * names fail with `InvalidInputError`.
   */
  split?: number | string;
  /**
   * Distinct, non-empty column names to project in the given order.
   *
   * When omitted, all ordinary columns are returned and internal ordering
   * columns are excluded. Pass `"_rowid"` explicitly to include row IDs.
   */
  columns?: readonly string[];
  /**
   * Zero-based offset into the selected split. Must be a non-negative safe
   * integer. Defaults to `0`.
   */
  offset?: number;
  /**
   * Maximum number of rows to expose after applying `offset`. Must be a
   * non-negative safe integer. Defaults to the remainder of the split.
   */
  limit?: number;
  /**
   * Maximum number of rows per streamed Arrow batch. Must be an integer in
   * `1..=4294967295`. Short batches may occur anywhere in the stream.
   * Defaults to `1024`.
   */
  batchSize?: number;
}

function extractNativeTable(table: Table, role: string): NativeTable {
  if (typeof table !== "object" || table === null) {
    throw new TypeError(`${role} must be a LanceDB Table`);
  }
  const inner = (table as unknown as { inner?: unknown }).inner;
  if (!(inner instanceof NativeTable)) {
    throw new TypeError(`${role} must be a LanceDB Table`);
  }
  return inner;
}

function copyStringArray(values: unknown, name: string): string[] {
  if (!Array.isArray(values)) {
    throw new TypeError(`${name} must be an array of strings`);
  }
  const length = values.length;
  const copy: string[] = [];
  for (let i = 0; i < length; i++) {
    if (!Object.hasOwn(values, i)) {
      throw new TypeError(`${name} must not contain holes`);
    }
    const item: unknown = values[i];
    if (typeof item !== "string") {
      throw new TypeError(`${name}[${i}] must be a string`);
    }
    copy.push(item);
  }
  return copy;
}

function copyNumberArray(values: unknown, name: string): number[] {
  if (!Array.isArray(values)) {
    throw new TypeError(`${name} must be an array of numbers`);
  }
  const length = values.length;
  const copy: number[] = [];
  for (let i = 0; i < length; i++) {
    if (!Object.hasOwn(values, i)) {
      throw new TypeError(`${name} must not contain holes`);
    }
    const item: unknown = values[i];
    if (typeof item !== "number") {
      throw new TypeError(`${name}[${i}] must be a number`);
    }
    copy.push(item);
  }
  return copy;
}

function normalizeColumns(values: unknown): string[] | undefined {
  if (values === undefined) {
    return undefined;
  }
  const copy = copyStringArray(values, "columns");
  if (copy.length === 0) {
    throw new RangeError("columns must not be empty");
  }
  const seen = new Set<string>();
  for (const name of copy) {
    if (name.length === 0) {
      throw new RangeError("columns entries must not be empty strings");
    }
    if (seen.has(name)) {
      throw new RangeError(`columns must not contain duplicate names: ${name}`);
    }
    seen.add(name);
  }
  return copy;
}

function checkOptionalNumber(value: unknown, name: string): number | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "number") {
    throw new TypeError(`${name} must be a number`);
  }
  return value;
}

function normalizeOptions(
  options: PermutationReaderOptions | undefined,
): NativePermutationOptions {
  if (options === undefined) {
    return { split: 0 };
  }
  if (
    typeof options !== "object" ||
    options === null ||
    Array.isArray(options)
  ) {
    throw new TypeError("options must be an object");
  }
  const rawSplit = options.split;
  let split: string | number;
  if (rawSplit === undefined) {
    split = 0;
  } else if (typeof rawSplit === "string" || typeof rawSplit === "number") {
    split = rawSplit;
  } else {
    throw new TypeError("split must be a string or number");
  }

  const columns = normalizeColumns(options.columns);
  const offset = checkOptionalNumber(options.offset, "offset");
  const limit = checkOptionalNumber(options.limit, "limit");
  const batchSize = checkOptionalNumber(options.batchSize, "batchSize");

  return { split, columns, offset, limit, batchSize };
}

function decodeBatch(ipc: Buffer): RecordBatch {
  const { batches } = tableFromIPC(ipc);
  if (batches.length !== 1) {
    throw new Error(`Expected exactly one batch, got ${batches.length}`);
  }
  return batches[0];
}

/**
 * Reads rows or fixed-length windows from a pinned permutation plan in
 * training order as Apache Arrow record batches.
 *
 * For a fixed-length plan, each output row is one window. Each projected
 * column is an Arrow fixed-size list containing the base rows' values in
 * order. Ordinary string and binary columns become lists of `LargeUtf8`
 * and `LargeBinary` values. Use Python or Rust to read plans with per-column
 * window offsets.
 *
 * The plan table must be Embedded. The base table can be Embedded or
 * Enterprise. Opening a reader pins the plan's current visible snapshot
 * without calling checkout on the caller's base handle. When the plan records
 * `base_version` (and optional `base_branch`), reads resolve against that
 * snapshot; legacy plans without `base_version` read from the supplied base
 * handle as-is.
 *
 * Callers must pass the matching base table; plan metadata does not prove
 * base identity. Retained versions must remain available on the base table.
 * For single-row plans, the first non-empty {@link takeOffsets} call caches
 * the row IDs (roughly 8 bytes per position before allocation overhead).
 * For fixed-length plans, `read()` and `takeOffsets()` share a cache of
 * window starts for the configured split, offset, and limit.
 *
 * @example
 * ```ts
 * import { PermutationReader, permutationBuilder } from "@lancedb/lancedb";
 *
 * await permutationBuilder(base)
 *   .splitSequential({ counts: [6, 2], splitNames: ["train", "validation"] })
 *   .persist(db, "training_order")
 *   .execute();
 *
 * const plan = await db.openTable("training_order");
 * const reader = await PermutationReader.fromTables(base, plan, {
 *   split: "train",
 *   columns: ["id", "label"],
 *   offset: 1,
 *   limit: 5,
 *   batchSize: 2,
 * });
 * console.log(reader.countRows(), reader.schema().fields);
 * for await (const batch of reader.read()) {
 *   console.log(batch.numRows);
 * }
 * const sample = await reader.takeOffsets([2, 0, 2]);
 * console.log(sample.getChild("id")?.toArray());
 * ```
 */
export class PermutationReader {
  private readonly inner: NativePermutationReader;

  /**
   * @hidden
   */
  private constructor(inner: NativePermutationReader) {
    this.inner = bindErrorTranslator(inner);
  }

  /**
   * Open a pinned reader over a base table and an Embedded permutation plan.
   *
   * @param base - The source Embedded or Enterprise table matching the plan.
   * @param plan - The Embedded permutation plan table.
   * @param options - Split, projection, window, and batch size configuration.
   * @returns A reader bound to the pinned plan snapshot and resolved projection.
   */
  static async fromTables(
    base: Table,
    plan: Table,
    options?: PermutationReaderOptions,
  ): Promise<PermutationReader> {
    const nativeBase = extractNativeTable(base, "base");
    const nativePlan = extractNativeTable(plan, "plan");
    const normalized = normalizeOptions(options);
    let nativeReader: NativePermutationReader;
    try {
      nativeReader = await openPermutationReader(
        nativeBase,
        nativePlan,
        normalized,
      );
    } catch (error) {
      throw materializeLanceError(error);
    }
    return new PermutationReader(nativeReader);
  }

  /**
   * Exact number of output rows after applying the split, offset, and limit.
   */
  countRows(): bigint {
    return this.inner.countRows();
  }

  /**
   * Projected Arrow output schema resolved when the reader was opened.
   */
  schema(): Schema {
    return tableFromIPC(this.inner.schema()).schema;
  }

  /**
   * Stream the selected output rows as Apache Arrow record batches.
   *
   * Each call starts reading on first pull. Breaking early or throwing in
   * the consumer releases the underlying native stream and leaves this reader
   * reusable. A reader with zero output rows yields no batches.
   */
  async *read(): AsyncGenerator<RecordBatch, void, unknown> {
    const stream = bindErrorTranslator(await this.inner.read());
    try {
      for (;;) {
        const ipc = await stream.nextBatch();
        if (ipc == null) {
          return;
        }
        yield decodeBatch(ipc);
      }
    } finally {
      await stream.close();
    }
  }

  /**
   * Gather output rows at the given zero-based positions, preserving input
   * order and duplicates. For a fixed-length plan, each position selects a
   * whole window.
   *
   * Passing `[]` returns a zero-row batch with the projected schema. Any offset
   * outside `[0, countRows())` rejects the entire request with
   * `InvalidInputError`.
   *
   * @param offsets - Non-negative safe integer positions after applying the reader's offset and limit.
   * @returns A single Arrow record batch containing the requested rows.
   */
  async takeOffsets(offsets: readonly number[]): Promise<RecordBatch> {
    const copied = copyNumberArray(offsets, "offsets");
    return decodeBatch(await this.inner.takeOffsets(copied));
  }
}

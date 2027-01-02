// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { types as utilTypes } from "node:util";
import {
  type Data as ArrowData,
  type Vector as ArrowVector,
  tableToIPC,
} from "apache-arrow";
import {
  Table as ArrowTable,
  DataType,
  Field,
  type IntoVector,
  LargeBinary,
  RecordBatch,
  Schema,
  Struct,
  createEmptyTable,
  extractVectorBuffer,
  fromBufferToRecordBatch,
  fromRecordBatchToBuffer,
  readStructRow,
  tableFromIPC,
  vectorFromArray,
} from "./arrow";
import { isArrowVector } from "./arrow_type";
import { isBlobDescriptorField, isBlobField } from "./blob";
import { parseEmbeddingMetadata } from "./embedding/registry";
import {
  InvalidInputError,
  TimeoutError as LanceTimeoutError,
  NotSupportedError,
  PaginationError,
  UnsupportedMetadataError,
  bindErrorTranslator,
  materializeLanceError,
} from "./errors";
import { Expr } from "./expr";
import { withHandle } from "./handle";
import type { DocumentGranularity, IvfPqOptions } from "./indices";
import { validateU32Integer } from "./materialized_view";
import {
  JsFullTextQuery,
  RecordBatchIterator as NativeBatchIterator,
  Query as NativeQuery,
  Table as NativeTable,
  TakeQuery as NativeTakeQuery,
  VectorQuery as NativeVectorQuery,
  inspectPageTokenCursorKind,
} from "./native";
import {
  QueryPage,
  QueryResult,
  normalizeTrackTotalHits,
} from "./query_result";
import {
  LinearCombinationReranker,
  MRRReranker,
  RRFReranker,
  type Reranker,
} from "./rerankers";

/**
 * Release a native stream and the files it holds open.
 *
 * It never throws, so that it cannot hide the error that ended the read.
 *
 * @hidden
 */
export async function closeNativeBatches(
  native: Promise<NativeBatchIterator>,
): Promise<void> {
  try {
    await (await native).close();
  } catch {
    // The stream never opened, or is already closed.
  }
}

async function* iterateRecordBatches(
  promisedInner: Promise<NativeBatchIterator>,
) {
  const inner = bindErrorTranslator(await promisedInner);

  if (inner === undefined) {
    throw new Error("Invalid iterator state");
  }

  let ended = false;
  try {
    for (let buffer = await inner.next(); buffer; buffer = await inner.next()) {
      const { batches } = tableFromIPC(buffer);

      if (batches.length !== 1) {
        throw new Error("Expected only one batch");
      }

      yield batches[0];
    }
    ended = true;
  } finally {
    // The caller can stop early. Without this, the stream keeps its files open
    // until garbage collection.
    if (!ended) {
      await closeNativeBatches(promisedInner);
    }
  }
}

export function RecordBatchIterator(
  promisedInner: Promise<NativeBatchIterator>,
) {
  // Attach a rejection handler eagerly because the async generator body does
  // not run until the caller begins iterating.
  void promisedInner.catch(() => undefined);
  const batches = iterateRecordBatches(promisedInner);

  // Stopping a generator before its first `next()` skips its `finally`, but the
  // native stream is already open.
  const next = batches.next.bind(batches);
  const stop = batches.return.bind(batches);
  const fail = batches.throw.bind(batches);
  let started = false;
  let closed: Promise<void> | undefined;
  const closeUnstarted = () => {
    if (!started) {
      started = true;
      closed = closeNativeBatches(promisedInner);
    }
  };
  batches.next = () => {
    started = true;
    return next();
  };
  batches.return = (value) => {
    closeUnstarted();
    return stop(value).finally(() => closed);
  };
  batches.throw = (error) => {
    closeUnstarted();
    return fail(error).finally(() => closed);
  };
  return batches;
}

/**
 * How a query returns blob v2 columns. See {@link QueryExecutionOptions.blobMode}.
 */
export type BlobMode = "descriptions" | "bytes";

/**
 * The table a query reads, and the parts of the query that decide which blob
 * columns `blobMode: "bytes"` fills in.
 *
 * @hidden
 */
export interface QueryBlobContext {
  table: NativeTable;
  withRowId: boolean;
  projection?: [string, string][];
}

interface BlobSource {
  // Output names are literal: an alias containing dots is still one field.
  output: string;
  path: string[];
  source: string;
}

// Normalize direct SQL column references for Blob lookup only. Backtick
// quoting is applied per identifier, and string literals are not column names.
const SQL_COLUMN_COMPONENT =
  /`(?:[^`]|``)*`|[\p{ID_Start}_][\p{ID_Continue}$]*/gu;
const SQL_COLUMN_PATH = new RegExp(
  `^(?:${SQL_COLUMN_COMPONENT.source})(?:\\s*\\.\\s*(?:${SQL_COLUMN_COMPONENT.source}))*$`,
  "u",
);

function blobProjectionSource(sql: string): string {
  const column = sql.trim();
  if (!SQL_COLUMN_PATH.test(column)) {
    return sql;
  }

  const parts = Array.from(column.matchAll(SQL_COLUMN_COMPONENT), ([part]) =>
    part.startsWith("`") ? part.slice(1, -1).replaceAll("``", "`") : part,
  );
  // The Blob lookup uses dots as separators and cannot distinguish literal dots.
  return parts.some((part) => part.includes(".")) ? sql : parts.join(".");
}

function selectsRowId(projection: [string, string][] | undefined): boolean {
  return (
    projection?.some(
      ([output, source]) => output === "_rowid" && source.trim() === "_rowid",
    ) ?? false
  );
}

function blobSources(
  blobColumns: string[],
  projection: [string, string][] | undefined,
): BlobSource[] {
  if (projection === undefined) {
    return blobColumns.map((source) => {
      const [output, ...path] = source.split(".");
      return { output, path, source };
    });
  }
  const sources: BlobSource[] = [];
  for (const [output, source] of projection) {
    for (const column of blobColumns) {
      if (column === source || column.startsWith(`${source}.`)) {
        sources.push({
          output,
          path:
            column === source ? [] : column.slice(source.length + 1).split("."),
          source: column,
        });
      }
    }
  }
  return sources;
}

async function readBlobBytes(
  table: ArrowTable,
  sources: BlobSource[],
  snapshot: NativeTable,
  dropRowId: boolean,
  bound: <T>(run: () => Promise<T>) => Promise<T>,
): Promise<ArrowTable> {
  const rowIdColumn = table.getChild("_rowid");
  if (table.numRows > 0 && rowIdColumn === null) {
    throw new Error('blobMode "bytes" needs _rowid in the query result');
  }
  const rowIds =
    rowIdColumn === null
      ? []
      : Array.from(rowIdColumn.toArray() as BigUint64Array);
  const outputFields = new Map(
    table.schema.fields.map((field) => [field.name, field]),
  );
  const replacements = new Map<Field, (Buffer | null)[]>();
  for (const { output, path, source } of sources) {
    let field = outputFields.get(output);
    for (const name of path) {
      field =
        field !== undefined && DataType.isStruct(field.type)
          ? field.type.children.find((child) => child.name === name)
          : undefined;
    }
    if (field === undefined) {
      continue;
    }
    const values =
      rowIds.length === 0
        ? []
        : await bound(() => snapshot.fetchBlobs(source, rowIds));
    replacements.set(
      field,
      values.map((value) => value ?? null),
    );
  }
  const result = withBinaryColumns(table, replacements);
  if (!dropRowId) {
    return result;
  }
  return result.select(
    result.schema.fields
      .map((field) => field.name)
      .filter((name) => name !== "_rowid"),
  );
}

// Discover descriptors from the executed query, not the live table's cached
// schema. Projection names are literal aliases; only source paths use dots.
function projectedBlobSources(
  schema: Schema,
  projection: [string, string][] | undefined,
): BlobSource[] {
  let projectionSources: Map<string, string> | undefined;
  if (projection !== undefined) {
    projectionSources = new Map();
    for (const [output, source] of projection) {
      if (!projectionSources.has(output)) {
        projectionSources.set(output, source);
      }
    }
  }
  const sources: BlobSource[] = [];
  for (const field of schema.fields) {
    const source = projectionSources?.get(field.name) ?? field.name;
    const visit = (child: Field, path: string[]) => {
      if (isBlobField(child) || isBlobDescriptorField(child)) {
        sources.push({
          output: field.name,
          path,
          source: [source, ...path].join("."),
        });
      } else if (DataType.isStruct(child.type)) {
        for (const nested of child.type.children) {
          visit(nested, [...path, nested.name]);
        }
      }
    };
    visit(field, []);
  }
  return sources;
}

function withBinaryColumns(
  table: ArrowTable,
  replacements: Map<Field, (Buffer | null)[]>,
): ArrowTable {
  if (replacements.size === 0) {
    return table;
  }
  const replaceField = (field: Field): Field => {
    if (replacements.has(field)) {
      // The descriptor's extension and encoding metadata must not follow bytes.
      return new Field(field.name, new LargeBinary(), true);
    }
    if (DataType.isStruct(field.type)) {
      const children = field.type.children.map(replaceField);
      if (children.some((child, i) => child !== field.type.children[i])) {
        return field.clone({ type: new Struct(children) });
      }
    }
    return field;
  };
  const fields = table.schema.fields.map(replaceField);
  const schema = new Schema(fields, table.schema.metadata);
  let offset = 0;
  const batches = table.batches.map((batch) => {
    const replaceData = (
      data: ArrowData,
      field: Field,
      updated: Field,
    ): ArrowData => {
      if (field === updated) {
        return data;
      }
      const values = replacements.get(field);
      if (values !== undefined) {
        return vectorFromArray(
          values.slice(offset, offset + batch.numRows),
          new LargeBinary(),
        ).data[0];
      }
      const children = data.children.map((child, index) =>
        replaceData(
          child,
          field.type.children[index],
          updated.type.children[index],
        ),
      );
      // Keep the struct's validity bitmap and offset, including null parents.
      return data.clone(
        updated.type,
        undefined,
        undefined,
        undefined,
        undefined,
        children,
      );
    };
    const children = batch.data.children.map((child, index) =>
      replaceData(child, table.schema.fields[index], fields[index]),
    );
    offset += batch.numRows;
    return new RecordBatch(
      schema,
      batch.data.clone(
        new Struct(fields),
        undefined,
        undefined,
        undefined,
        undefined,
        children,
      ),
    );
  });
  return new ArrowTable(schema, batches);
}

/**
 * Options that control the behavior of a particular query execution
 */
export interface QueryExecutionOptions {
  /**
   * The maximum number of rows to return in a single batch
   *
   * Batches may have fewer rows if the underlying data is stored
   * in smaller chunks.
   */
  maxBatchLength?: number;

  /**
   * Timeout for query execution in milliseconds
   *
   * The timeout also covers reading the results, so consuming them slowly can
   * exceed it.
   */
  timeoutMs?: number;

  /**
   * How to return blob v2 columns. Applies to `toArrow()` and `toArray()`.
   *
   * - `"descriptions"` (default): each blob is a descriptor. Read the bytes
   *   with {@link Table.fetchBlobs} or {@link Table.fetchBlobFiles}.
   * - `"bytes"`: each blob column, including blobs nested in structs, holds
   *   the bytes as `LargeBinary`. The query also reads `_rowid` to fetch them, and
   *   leaves it out of the result unless {@link QueryBase.withRowId} was
   *   called. All the bytes are held in memory.
   *
   * Selecting a parent struct or directly aliasing a blob or struct also returns
   * bytes, including through an `Expr` that only references a column, such as
   * `col("image")`. Blobs inside lists keep their descriptors. Arbitrary
   * projection expressions are not materialized as bytes.
   *
   * The rows and bytes come from the same snapshot. Remote queries require
   * authoritative query version and snapshot identity headers, verified again
   * by the blob response. Older servers can still return `"descriptions"`.
   * Embedded queries pin one snapshot for the whole read. Switching the table
   * handle to another snapshot does not change a query already in progress.
   *
   * @example
   * ```ts
   * const rows = await table
   *   .query()
   *   .select(["id", "image"])
   *   .toArray({ blobMode: "bytes" });
   * const image: Uint8Array | null = rows[0].image;
   * ```
   */
  blobMode?: BlobMode;

  /**
   * Parse JSON extension columns into native JavaScript objects when calling
   * {@link QueryBase.toArray}. Defaults to false.
   *
   * @example
   * const defaultRows = await table.query().toArray();
   * // defaultRows[0].metadata is '{"source":"api"}'
   *
   * const parsedRows = await table.query().toArray({ parseJson: true });
   * // parsedRows[0].metadata is { source: "api" }
   */
  parseJson?: boolean;
}

function isJsonField(field: Field): boolean {
  const extensionName = field.metadata?.get("ARROW:extension:name");
  return extensionName === "arrow.json" || extensionName === "lance.json";
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isIterable(value: object): value is Iterable<unknown> {
  return typeof (value as Iterable<unknown>)[Symbol.iterator] === "function";
}

function isMapRow(value: unknown): value is Iterable<[unknown, unknown]> {
  return (
    isObject(value) && typeof value.toArray === "function" && isIterable(value)
  );
}

function isMapEntry(value: unknown): value is [unknown, unknown] {
  return Array.isArray(value) && value.length === 2;
}

function containsJsonField(field: Field): boolean {
  return (
    isJsonField(field) ||
    (field.type.children?.some(containsJsonField) ?? false)
  );
}

function parseJsonValue(value: unknown, field: Field): unknown {
  if (value === null || value === undefined) {
    return value;
  }

  if (!containsJsonField(field)) {
    return value;
  }

  if (isJsonField(field)) {
    if (typeof value !== "string") {
      return value;
    }
    try {
      return JSON.parse(value);
    } catch (error) {
      if (error instanceof SyntaxError) {
        return value;
      }
      throw error;
    }
  }

  const type = field.type;
  if (DataType.isMap(type)) {
    const entriesField = type.children?.[0];
    const entryFields = entriesField?.type.children;
    if (entryFields?.length !== 2) {
      return value;
    }
    const [keyField, valueField] = entryFields;
    const parseEntry = (key: unknown, item: unknown): [unknown, unknown] => [
      parseJsonValue(key, keyField),
      parseJsonValue(item, valueField),
    ];

    let entries: unknown[] | undefined;
    if (value instanceof Map) {
      entries = Array.from(value.entries());
    } else if (isMapRow(value)) {
      entries = Array.from(value);
    } else if (Array.isArray(value)) {
      entries = value;
    }

    if (entries !== undefined) {
      const parsedEntries: Array<[unknown, unknown]> = [];
      for (const entry of entries) {
        if (isMapEntry(entry)) {
          parsedEntries.push(parseEntry(entry[0], entry[1]));
        } else if (isObject(entry) && "key" in entry && "value" in entry) {
          parsedEntries.push(parseEntry(entry.key, entry.value));
        } else {
          return value;
        }
      }
      return new Map(parsedEntries);
    }

    return value;
  }

  const isList =
    DataType.isList(type) ||
    DataType.isFixedSizeList(type) ||
    // Arrow 15–20 do not expose the LargeList predicate.
    ("isLargeList" in DataType &&
      typeof DataType.isLargeList === "function" &&
      DataType.isLargeList(type));
  if (isList && type.children?.length === 1) {
    const childField = type.children[0];
    if (isArrowVector(value)) {
      return Array.from(value, (item) => parseJsonValue(item, childField));
    }
    if (Array.isArray(value)) {
      return value.map((item) => parseJsonValue(item, childField));
    }
  }

  if (DataType.isStruct(type) && isObject(value)) {
    const children = new Map(
      (type.children ?? []).map((child) => [child.name, child]),
    );
    return Object.fromEntries(
      Object.entries(readStructRow(value)).map(([name, childValue]) => [
        name,
        children.has(name)
          ? parseJsonValue(childValue, children.get(name)!)
          : childValue,
      ]),
    );
  }

  return value;
}

function parseJsonColumns(table: ArrowTable): Array<Record<string, unknown>> {
  // Index the fields once per result. A first match wins for repeated names.
  const fields = new Map<string, Field>();
  for (const field of table.schema.fields) {
    if (!fields.has(field.name)) {
      fields.set(field.name, field);
    }
  }
  return (table.toArray() as Array<Record<string, unknown>>).map((row) =>
    Object.fromEntries(
      Object.entries(readStructRow(row)).map(([name, value]) => {
        const field = fields.get(name);
        return [name, field ? parseJsonValue(value, field) : value];
      }),
    ),
  );
}

export type AnalyzePlanDistributedMetrics = "aggregate" | "per_worker" | "full";

export interface ColumnOrdering {
  columnName: string;
  ascending?: boolean;
  nullsFirst?: boolean;
}

/**
 * Options that control the behavior of a full text search
 */
export interface FullTextSearchOptions {
  /**
   * The columns to search
   *
   * If not specified, all indexed columns will be searched.
   * For now, only one column can be searched.
   *
   * When the query is a {@link FullTextQuery}, the query already names its
   * column(s), so these columns must match them (in the same order for a
   * {@link MultiMatchQuery}); otherwise a "Conflicting columns" error is
   * thrown. Omit this option to search the query's own columns.
   */
  columns?: string | string[];
}

function hasNullArrowVectorComponents(vector: unknown): boolean {
  if (!isArrowVector(vector)) {
    return false;
  }
  const { nullCount, type } = vector as ArrowVector;
  // Nested Arrow vectors are handled by multivector unpacking.
  return nullCount > 0 && !type.children?.length;
}

function toFloat32QueryVector(vector: Awaited<IntoVector>): Float32Array {
  if (!Array.isArray(vector) && !hasNullArrowVectorComponents(vector)) {
    return Float32Array.from(vector);
  }
  return Float32Array.from(vector, (component, index) => {
    if (typeof component !== "number") {
      throw new TypeError(
        `Query vector component at index ${index} must be a number`,
      );
    }
    return component;
  });
}

function nearestToNative(
  inner: NativeQuery,
  vector: Awaited<IntoVector>,
): NativeVectorQuery {
  const raw = Array.isArray(vector) ? null : extractVectorBuffer(vector);
  if (raw) {
    return inner.nearestToRaw(raw.data, raw.dtype);
  }
  return inner.nearestTo(toFloat32QueryVector(vector));
}

type QueryEmbedding = {
  column: string;
  vector: Awaited<IntoVector>;
};

function nearestToEmbedding(inner: NativeQuery, embedding: QueryEmbedding) {
  const query = nearestToNative(inner, embedding.vector);
  const { column } = embedding;
  // Embedding metadata stores a literal name, while column() accepts field paths.
  query.column(
    /[.`]/.test(column) ? `\`${column.replaceAll("`", "``")}\`` : column,
  );
  return query;
}

function addQueryVectorToNative(
  inner: NativeVectorQuery,
  vector: Awaited<IntoVector>,
) {
  const raw = Array.isArray(vector) ? null : extractVectorBuffer(vector);
  if (raw) {
    inner.addQueryVectorRaw(raw.data, raw.dtype);
  } else {
    inner.addQueryVector(toFloat32QueryVector(vector));
  }
}

// `Buffer.slice` shares memory, so use the slice of plain typed arrays.
const typedArraySlice = Object.getPrototypeOf(Uint8Array.prototype).slice;

/** Copy a query vector, so that the caller can reuse its array before the query runs. */
function copyQueryVector(vector: Awaited<IntoVector>): Awaited<IntoVector> {
  try {
    if (Array.isArray(vector)) {
      return Array.from(vector);
    }
    if (ArrayBuffer.isView(vector)) {
      return typedArraySlice.call(vector);
    }
    if (typeof vector === "object" && vector !== null) {
      // Preserve null components so validation can report them at query time.
      return hasNullArrowVectorComponents(vector)
        ? Array.from(vector)
        : Float32Array.from(vector);
    }
  } catch {
    // An invalid vector raises its error when the query uses it.
  }
  return vector;
}

function parseQueryDeadline(timeoutMs?: number): number | undefined {
  if (timeoutMs === undefined) {
    return undefined;
  }
  validateU32Integer(timeoutMs, "timeoutMs");
  if (timeoutMs === 0) {
    throw new LanceTimeoutError("Query timeout after 0 ms");
  }
  return Date.now() + timeoutMs;
}

function remainingQueryTimeoutMs(
  deadlineMs: number | undefined,
  timeoutMs: number | undefined,
): number | undefined {
  if (deadlineMs === undefined) {
    return undefined;
  }
  const remainingMs = Math.max(0, Math.ceil(deadlineMs - Date.now()));
  if (remainingMs === 0) {
    throw new LanceTimeoutError(`Query timeout after ${timeoutMs} ms`);
  }
  return remainingMs;
}

const MAX_NODE_TIMEOUT_MS = 0x7fffffff;

async function awaitWithDeadline<T>(
  promise: Promise<T>,
  deadlineMs: number,
  timeoutMs: number,
): Promise<T> {
  const remainingMs = deadlineMs - Date.now();
  if (remainingMs <= 0) {
    void promise.catch(() => undefined);
    throw new LanceTimeoutError(`Query timeout after ${timeoutMs} ms`);
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  let settled = false;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        const schedule = () => {
          if (settled) {
            return;
          }
          const left = deadlineMs - Date.now();
          if (left <= 0) {
            void promise.catch(() => undefined);
            reject(
              new LanceTimeoutError(`Query timeout after ${timeoutMs} ms`),
            );
            return;
          }
          timer = setTimeout(schedule, Math.min(left, MAX_NODE_TIMEOUT_MS));
        };
        schedule();
      }),
    ]);
  } finally {
    settled = true;
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

type PreparePaginationContext = {
  isPaginated: boolean;
  pageToken?: string;
};

type PrepareQuery<T> = (
  trackTotalHits: boolean,
  pagination?: PreparePaginationContext,
  deadlineMs?: number,
  targetVectorColumn?: string,
  snapshot?: NativeTable,
) => Promise<T>;

const U64_MAX = 0xffff_ffff_ffff_ffffn;

/**
 * Check a scan memory bound before it reaches the native query. `null` and
 * `undefined` reset the bound to the default.
 */
function scanMemoryBound(value: unknown, name: string): bigint | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  const message = `${name} must be a positive safe integer or a positive u64 bigint, or null to use the default`;
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value <= 0) {
      throw new RangeError(message);
    }
    return BigInt(value);
  }
  if (typeof value === "bigint") {
    if (value <= 0n || value > U64_MAX) {
      throw new RangeError(message);
    }
    return value;
  }
  throw new TypeError(message);
}

/** Common methods supported by all query types
 *
 * @see {@link Query}
 * @see {@link VectorQuery}
 *
 * @hideconstructor
 */
export class QueryBase<
  NativeQueryType extends NativeQuery | NativeVectorQuery | NativeTakeQuery,
> implements AsyncIterable<RecordBatch>
{
  protected inner!: NativeQueryType | Promise<NativeQueryType>;
  /** @hidden */
  protected readonly deferred?: {
    prepare: PrepareQuery<NativeQueryType>;
    calls: Array<(inner: NativeQueryType) => void>;
  };

  /**
   * @hidden
   */
  protected blobContext?: QueryBlobContext;

  /**
   * Scan memory bounds this builder set (`true`) or reset (`false`).
   * @hidden
   */
  protected scanMemoryBounds = new Map<string, boolean>();

  /**
   * The bounds of the builder this one prepares from, read at execution.
   * @hidden
   */
  protected sourceScanMemoryBounds?: () => Set<string>;

  /**
   * @hidden
   */
  protected constructor(
    inner?: NativeQueryType | Promise<NativeQueryType>,
    blobContext?: QueryBlobContext,
    prepare?: PrepareQuery<NativeQueryType>,
  ) {
    if (prepare) {
      this.deferred = { prepare, calls: [] };
    } else if (inner !== undefined) {
      this.setInner(
        inner instanceof Promise ? inner : bindErrorTranslator(inner),
      );
    }
    this.blobContext = blobContext;
  }

  private setInner(inner: NativeQueryType | Promise<NativeQueryType>): void {
    this.inner = inner;
    if (inner instanceof Promise) {
      // Preparation can fail before a terminal call. Keep the original
      // rejection available to that call without leaving it unhandled.
      void inner.catch(() => undefined);
    }
  }

  // call a function on the inner (either a promise or the actual object)
  /**
   * @hidden
   */
  protected doCall(fn: (inner: NativeQueryType) => void) {
    if (this.deferred) {
      this.deferred.calls.push(fn);
    } else if (this.inner instanceof Promise) {
      this.setInner(
        this.inner.then((inner) => {
          const bound = bindErrorTranslator(inner);
          fn(bound);
          return bound;
        }),
      );
    } else {
      fn(this.inner);
    }
  }

  /**
   * @hidden
   */
  protected getPaginationContext(): PreparePaginationContext {
    return { isPaginated: false };
  }

  /**
   * @hidden
   */
  protected getTargetVectorColumn(): string | undefined {
    return undefined;
  }

  /**
   * Return the native query used by the next terminal operation.
   *
   * @hidden
   */
  protected async getInner(
    trackTotalHits = false,
    deadlineMs?: number,
    checkEnterpriseOptions = true,
    targetVectorColumn?: string,
    snapshot?: NativeTable,
  ): Promise<NativeQueryType> {
    if (this.deferred) {
      // Rust rejects scan memory bounds on Enterprise tables, but preparing a
      // deferred query reads the table schema first. Reject before that request.
      if (
        checkEnterpriseOptions &&
        this.activeScanMemoryBounds().size > 0 &&
        this.blobContext?.table.isNative() === false
      ) {
        throw new NotSupportedError(
          "scan memory options (ioBufferSize, batchReadahead, fragmentReadahead, batchSizeBytes) are not supported on Enterprise tables; they apply only to Embedded scans",
        );
      }
      const deferred = this.deferred;
      const calls = [...deferred.calls];
      const inner = bindErrorTranslator(
        await withHandle(this.blobContext?.table, () =>
          deferred.prepare(
            trackTotalHits,
            this.getPaginationContext(),
            deadlineMs,
            targetVectorColumn ?? this.getTargetVectorColumn(),
            snapshot,
          ),
        ),
      );
      for (const call of calls) call(inner);
      return inner;
    }
    return bindErrorTranslator(await this.inner);
  }

  /**
   * Return only the specified columns.
   *
   * By default a query will return all columns from the table.  However, this can have
   * a very significant impact on latency.  LanceDb stores data in a columnar fashion.  This
   * means we can finely tune our I/O to select exactly the columns we need.
   *
   * As a best practice you should always limit queries to the columns that you need.  If you
   * pass in an array of column names then only those columns will be returned.
   *
   * You can also use this method to create new "dynamic" columns based on your existing columns.
   * For example, you may not care about "a" or "b" but instead simply want "a + b".  This is often
   * seen in the SELECT clause of an SQL query (e.g. `SELECT a+b FROM my_table`).
   *
   * To create dynamic columns you can pass in a Map<string, string | Expr>.  A column will be
   * returned for each entry in the map.  The key provides the name of the column.  The value is
   * an SQL string or an `Expr` that specifies how the column is calculated.  An `Expr` built
   * with `col` keeps the exact, case-sensitive column name.
   *
   * For example, an SQL query might state `SELECT a + b AS combined, c`.  The equivalent
   * input to this method would be `new Map([["combined", "a + b"], ["c", "c"]])`.
   *
   * Columns will always be returned in the order given, even if that order is different than
   * the order used when adding the data.
   *
   * Note that you can pass in a `Record<string, string | Expr>` (e.g. an object literal). This
   * method uses `Object.entries` which should preserve the insertion order of the object.
   * However, object insertion order is easy to get wrong and `Map` is more foolproof.
   *
   * @example
   * ```ts
   * table.query().select(new Map([["combined", "a + b"], ["c", "c"]]));
   * table.query().select({ id: "id", doubled: col("unitPrice").mul(2) });
   * ```
   */
  select(
    columns:
      | string[]
      | Map<string, string | Expr>
      | Record<string, string | Expr>
      | string,
  ): this {
    const selectColumns = (columnArray: string[]) => {
      this.doCall((inner: NativeQueryType) => {
        inner.selectColumns(columnArray);
      });
    };
    const selectMapping = (entries: [string, string | Expr][]) => {
      const columnTuples: [string, string][] = [];
      const sources: [string, string][] = [];
      for (const [name, value] of entries) {
        if (value instanceof Expr) {
          const sql = value.toSql();
          columnTuples.push([name, sql]);
          // toSql() quotes camelCase names and SQL keywords, so blobMode
          // matches a bare column reference by its plain name instead.
          sources.push([name, value.inner.columnName() ?? sql]);
        } else if (typeof value === "string") {
          columnTuples.push([name, value]);
          sources.push([name, blobProjectionSource(value)]);
        } else {
          throw new TypeError(
            `select() values must be SQL strings or Expr objects, got ${typeof value} for "${name}"`,
          );
        }
      }
      this.doCall((inner: NativeQueryType) => {
        inner.select(columnTuples);
      });
      return sources;
    };

    let projection: [string, string][];
    if (typeof columns === "string") {
      selectColumns([columns]);
      projection = [[columns, columns]];
    } else if (Array.isArray(columns)) {
      // A deferred query may execute after the caller reuses this array.
      const selected = [...columns];
      selectColumns(selected);
      projection = selected.map((column) => [column, column]);
    } else if (utilTypes.isMap(columns)) {
      projection = selectMapping(Array.from(columns.entries()));
    } else {
      projection = selectMapping(Object.entries(columns));
    }
    if (this.blobContext !== undefined) {
      this.blobContext = { ...this.blobContext, projection };
    }

    return this;
  }

  /**
   * Whether to return the row id in the results.
   *
   * This column can be used to match results between different queries. For
   * example, to match results from a full text search and a vector search in
   * order to perform hybrid search.
   */
  withRowId(): this {
    this.doCall((inner: NativeQueryType) => inner.withRowId());
    if (this.blobContext !== undefined) {
      this.blobContext = { ...this.blobContext, withRowId: true };
    }
    return this;
  }

  /**
   * Set the most bytes an Embedded scan buffers from storage before it waits
   * for the reader to catch up.
   *
   * This bounds the storage I/O buffer only, not the memory of the whole
   * process. The setting applies to `toArrow`, `toArray`, batch iteration,
   * `toResult`, `toPage`, `explainPlan`, `analyzePlan` and `outputSchema`.
   *
   * Only Embedded base-table scans support it. On an Enterprise table the
   * query fails with `NotSupportedError` before any request is sent. On
   * a table with an RTE write spec the query fails the same way unless it
   * calls `useRTE(false)` to scan the base table.
   *
   * @param size - A positive number of bytes, as a safe integer or a
   *   `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the default.
   * @example
   * ```ts
   * const rows = await table.query().ioBufferSize(32 * 1024 * 1024).toArray();
   * ```
   */
  ioBufferSize(size: number | bigint | null | undefined): this {
    const value = scanMemoryBound(size, "ioBufferSize");
    this.noteScanMemoryBound("ioBufferSize", value);
    this.doCall((inner: NativeQueryType) => inner.ioBufferSize(value));
    return this;
  }

  /**
   * Set how many batches an Embedded scan decodes ahead of the reader.
   *
   * Applies to the same calls and has the same limits as
   * {@link QueryBase#ioBufferSize}.
   *
   * @param readahead - A positive number of batches, as a safe integer or a
   *   `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the default.
   */
  batchReadahead(readahead: number | bigint | null | undefined): this {
    const value = scanMemoryBound(readahead, "batchReadahead");
    this.noteScanMemoryBound("batchReadahead", value);
    this.doCall((inner: NativeQueryType) => inner.batchReadahead(value));
    return this;
  }

  /**
   * Set how many fragments an Embedded scan reads from storage at the same
   * time.
   *
   * This also applies when the scan keeps storage order. Set it to `1` to
   * read one fragment at a time. Applies to the same calls and has the same
   * limits as {@link QueryBase#ioBufferSize}.
   *
   * @param readahead - A positive number of fragments, as a safe integer or
   *   a `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the
   *   default.
   */
  fragmentReadahead(readahead: number | bigint | null | undefined): this {
    const value = scanMemoryBound(readahead, "fragmentReadahead");
    this.noteScanMemoryBound("fragmentReadahead", value);
    this.doCall((inner: NativeQueryType) => inner.fragmentReadahead(value));
    return this;
  }

  /**
   * Set a target size in bytes for each batch an Embedded scan reads.
   *
   * This is a soft target, not a hard cap. A scan still returns rows larger
   * than the target, and tables written with Lance file format 2.0 ignore
   * the setting and log a warning. The row limit from
   * `maxBatchLength` still applies, and a batch ends at whichever limit it
   * reaches first. Applies to the same calls and has the same limits as
   * {@link QueryBase#ioBufferSize}.
   *
   * @param size - A positive number of bytes, as a safe integer or a
   *   `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the default.
   */
  batchSizeBytes(size: number | bigint | null | undefined): this {
    const value = scanMemoryBound(size, "batchSizeBytes");
    this.noteScanMemoryBound("batchSizeBytes", value);
    this.doCall((inner: NativeQueryType) => inner.batchSizeBytes(value));
    return this;
  }

  private noteScanMemoryBound(name: string, value: bigint | undefined): void {
    this.scanMemoryBounds.set(name, value !== undefined);
  }

  /**
   * The bounds the native query will have: the source's current bounds, then
   * this builder's own calls, in the order the native query replays them.
   * @hidden
   */
  protected activeScanMemoryBounds(): Set<string> {
    const active = new Set(this.sourceScanMemoryBounds?.());
    for (const [name, set] of this.scanMemoryBounds) {
      if (set) {
        active.add(name);
      } else {
        active.delete(name);
      }
    }
    return active;
  }

  /**
   * @hidden
   */
  protected async prepareForExecution(
    trackTotalHits: boolean,
    timeoutMs?: number,
    snapshot?: NativeTable,
    deadlineMs = parseQueryDeadline(timeoutMs),
  ): Promise<{ inner: NativeQueryType; remainingMs?: number }> {
    const preparing = this.getInner(
      trackTotalHits,
      deadlineMs,
      true,
      undefined,
      snapshot,
    );
    const inner =
      deadlineMs !== undefined
        ? await awaitWithDeadline(preparing, deadlineMs, timeoutMs!)
        : await preparing;
    const remainingMs = remainingQueryTimeoutMs(deadlineMs, timeoutMs);
    return { inner, remainingMs };
  }

  /**
   * @hidden
   */
  protected async nativeExecute(
    options?: Partial<QueryExecutionOptions>,
    withRowId = false,
    snapshot?: NativeTable,
    deadlineMs?: number,
  ): Promise<NativeBatchIterator> {
    validateU32Integer(options?.maxBatchLength, "maxBatchLength");
    const { inner, remainingMs } = await this.prepareForExecution(
      false,
      options?.timeoutMs,
      snapshot,
      deadlineMs,
    );
    // Rebind a copy so this builder can still be reused on the live table.
    const query =
      snapshot === undefined
        ? inner
        : bindErrorTranslator(inner.onQuerySnapshot(snapshot));
    return query.execute(options?.maxBatchLength, remainingMs, withRowId);
  }

  /**
   * Stream one execution and read its metadata after successful exhaustion.
   * Tracking is off by default. Set `trackTotalHits` to `true` for an exact count
   * before offset and limit, or to a positive integer for a capped count.
   * At the cap, `totalHits.relation` is `"gte"`.
   *
   * Embedded supports counts for unfiltered scans, scans with deterministic scalar
   * filters, and row-level full-text searches for a single term or a positive OR
   * of terms with supported prefilters. Requesting a count on an Enterprise table
   * or an unsupported query, such as vector or hybrid search, throws
   * `UnsupportedMetadataError`.
   *
   * Counting can continue after the last data batch. Consume the iterator to EOF
   * or await `result.finish()` before calling `result.metadata()`.
   *
   * @example
   * const result = await table.query().limit(1).toResult({ trackTotalHits: 100n });
   * const hits = (await result.finish()).totalHits;
   */
  async toResult(options?: {
    trackTotalHits?: boolean | number | bigint;
    timeoutMs?: number;
  }): Promise<QueryResult> {
    for (const field of Object.keys(options ?? {})) {
      if (field !== "trackTotalHits" && field !== "timeoutMs") {
        throw new UnsupportedMetadataError(
          `Unknown query metadata option: ${field}`,
        );
      }
    }
    const [track, cap] = normalizeTrackTotalHits(options?.trackTotalHits);
    const { inner, remainingMs } = await this.prepareForExecution(
      track,
      options?.timeoutMs,
    );
    return new QueryResult(
      await inner.executeWithMetadata(track, cap, remainingMs),
    );
  }

  /**
   * Execute the query and return the results as an @see {@link AsyncIterator}
   * of @see {@link RecordBatch}.
   *
   * By default, LanceDb will use many threads to calculate results and, when
   * the result set is large, multiple batches will be processed at one time.
   * This readahead is limited however and backpressure will be applied if this
   * stream is consumed slowly (this constrains the maximum memory used by a
   * single query)
   *
   */
  protected execute(options?: Partial<QueryExecutionOptions>) {
    return RecordBatchIterator(this.nativeExecute(options));
  }

  /**
   * @hidden
   */
  // biome-ignore lint/suspicious/noExplicitAny: skip
  [Symbol.asyncIterator](): AsyncIterator<RecordBatch<any>> {
    return RecordBatchIterator(this.nativeExecute());
  }

  /**
   * Collect the results as an Arrow @see {@link ArrowTable}.
   *
   * Empty results retain the query's output schema.
   */
  async toArrow(options?: Partial<QueryExecutionOptions>): Promise<ArrowTable> {
    const context = this.blobBytesContext(options?.blobMode);
    if (context === undefined) {
      return this.collect(options, false);
    }
    return await withHandle(context.table, () =>
      this.collectWithBlobs(context, options),
    );
  }

  private async collectWithBlobs(
    context: QueryBlobContext,
    options?: Partial<QueryExecutionOptions>,
  ): Promise<ArrowTable> {
    const keepRowId = context.withRowId || selectsRowId(context.projection);
    const timeoutMs = options?.timeoutMs;
    const deadlineMs = parseQueryDeadline(timeoutMs);
    const bounded = <T>(run: () => Promise<T>): Promise<T> => {
      if (deadlineMs === undefined) {
        return run();
      }
      remainingQueryTimeoutMs(deadlineMs, timeoutMs);
      return awaitWithDeadline(run(), deadlineMs, timeoutMs!);
    };
    if (!context.table.isNative()) {
      // Request row IDs in the same query so newly added Blob columns can be
      // fetched without rerunning the query against a different snapshot.
      const addRowId = !keepRowId;
      const table = await bounded(() =>
        this.collect(options, addRowId, undefined, deadlineMs),
      );
      const sources = projectedBlobSources(table.schema, context.projection);
      if (sources.length === 0) {
        return addRowId
          ? table.select(
              table.schema.fields
                .map((field) => field.name)
                .filter((name) => name !== "_rowid"),
            )
          : table;
      }
      const version = table.schema.metadata.get("lancedb:query_version");
      const identity = table.schema.metadata.get("lancedb:query_snapshot");
      if (version === undefined || identity === undefined) {
        throw new Error(
          'blobMode "bytes" requires a trustworthy query snapshot: missing, invalid, or inconsistent x-lancedb-query-version or x-lancedb-query-snapshot. Upgrade every serving node, or use blobMode "descriptions".',
        );
      }
      const snapshot = await bounded(() =>
        context.table.querySnapshotWithIdentity(version, identity),
      );
      return readBlobBytes(table, sources, snapshot, addRowId, bounded);
    }
    // A numeric version is not unique across branches, and the live handle
    // can change even between version checks. Run on the snapshot we fetch
    // bytes from instead of trying to infer what the query read afterwards.
    const snapshot = await bounded(() => context.table.querySnapshot());
    const sources = blobSources(
      await bounded(() => snapshot.blobColumns()),
      context.projection,
    );
    const addRowId = sources.length > 0 && !keepRowId;
    const table = await bounded(() =>
      this.collect(options, addRowId, snapshot, deadlineMs),
    );
    return sources.length === 0
      ? table
      : readBlobBytes(table, sources, snapshot, addRowId, bounded);
  }

  private async collect(
    options: Partial<QueryExecutionOptions> | undefined,
    withRowId: boolean,
    snapshot?: NativeTable,
    deadlineMs?: number,
  ): Promise<ArrowTable> {
    const batches = [];
    const iterator = this.nativeExecute(
      options,
      withRowId,
      snapshot,
      deadlineMs,
    );
    for await (const batch of RecordBatchIterator(iterator)) {
      batches.push(batch);
    }
    // Read metadata from the executed stream, including empty results and
    // query types whose individual batches do not carry the stream metadata.
    const schema = tableFromIPC((await iterator).schema()).schema;
    return new ArrowTable(schema, batches);
  }

  private blobBytesContext(
    mode: BlobMode | undefined,
  ): QueryBlobContext | undefined {
    if (mode === undefined || mode === "descriptions") {
      return undefined;
    }
    if (mode !== "bytes") {
      throw new Error(
        `blobMode must be "descriptions" or "bytes", got "${String(mode)}"`,
      );
    }
    if (this.blobContext === undefined) {
      throw new Error('blobMode "bytes" is not supported for this query');
    }
    return this.blobContext;
  }

  /** Collect the results as an array of objects. */
  // biome-ignore lint/suspicious/noExplicitAny: arrow.toArrow() returns any[]
  async toArray(options?: Partial<QueryExecutionOptions>): Promise<any[]> {
    const tbl = await this.toArrow(options);
    return options?.parseJson ? parseJsonColumns(tbl) : tbl.toArray();
  }

  /**
   * Generates an explanation of the query execution plan.
   *
   * For a hybrid query it returns the plan of the vector search and the plan of the
   * full-text search. Combining and reranking their results is not part of either plan.
   *
   * @example
   * import * as lancedb from "@lancedb/lancedb"
   * const db = await lancedb.connect("./.lancedb");
   * const table = await db.createTable("my_table", [
   *   { vector: [1.1, 0.9], id: "1" },
   * ]);
   * const plan = await table.query().nearestTo([0.5, 0.2]).explainPlan();
   *
   * @param verbose - If true, provides a more detailed explanation. Defaults to false.
   * @returns A Promise that resolves to a string containing the query execution plan explanation.
   */
  async explainPlan(verbose = false): Promise<string> {
    const inner = await this.getInner();
    return inner.explainPlan(verbose);
  }

  /**
   * Executes the query and returns the physical query plan annotated with runtime metrics.
   *
   * This is useful for debugging and performance analysis, as it shows how the query was executed
   * and includes metrics such as elapsed time, rows processed, and I/O statistics.
   *
   * For a hybrid query it runs the vector search and the full-text search and returns the
   * plan of each. It does not run the reranker.
   *
   * @example
   * import * as lancedb from "@lancedb/lancedb"
   *
   * const db = await lancedb.connect("./.lancedb");
   * const table = await db.createTable("my_table", [
   *   { vector: [1.1, 0.9], id: "1" },
   * ]);
   *
   * const plan = await table.query().nearestTo([0.5, 0.2]).analyzePlan();
   *
   * Example output (with runtime metrics inlined):
   * AnalyzeExec verbose=true, metrics=[]
   *  ProjectionExec: expr=[id@3 as id, vector@0 as vector, _distance@2 as _distance], metrics=[output_rows=1, elapsed_compute=3.292µs]
   *   Take: columns="vector, _rowid, _distance, (id)", metrics=[output_rows=1, elapsed_compute=66.001µs, batches_processed=1, bytes_read=8, iops=1, requests=1]
   *    CoalesceBatchesExec: target_batch_size=1024, metrics=[output_rows=1, elapsed_compute=3.333µs]
   *     GlobalLimitExec: skip=0, fetch=10, metrics=[output_rows=1, elapsed_compute=167ns]
   *      FilterExec: _distance@2 IS NOT NULL, metrics=[output_rows=1, elapsed_compute=8.542µs]
   *       SortExec: TopK(fetch=10), expr=[_distance@2 ASC NULLS LAST], metrics=[output_rows=1, elapsed_compute=63.25µs, row_replacements=1]
   *        KNNVectorDistance: metric=l2, metrics=[output_rows=1, elapsed_compute=114.333µs, output_batches=1]
   *         LanceScan: uri=/path/to/data, projection=[vector], row_id=true, row_addr=false, ordered=false, metrics=[output_rows=1, elapsed_compute=103.626µs, bytes_read=549, iops=2, requests=2]
   *
   * @param distributedMetrics - How distributed worker metrics are displayed for remote query plans.
   * Defaults to `"aggregate"`.
   * @returns A query execution plan with runtime metrics for each step.
   */
  async analyzePlan(
    distributedMetrics?: AnalyzePlanDistributedMetrics,
  ): Promise<string> {
    const distributedMetricsMode = distributedMetrics ?? "aggregate";
    const inner = await this.getInner();
    return inner.analyzePlan(distributedMetricsMode);
  }

  /**
   * Returns the schema of the output that will be returned by this query.
   *
   * This can be used to inspect the types and names of the columns that will be
   * returned by the query before executing it.
   *
   * @returns An Arrow Schema describing the output columns.
   */
  async outputSchema(): Promise<import("./arrow").Schema> {
    const inner = await this.getInner();
    const schemaBuffer = await inner.outputSchema();
    const schema = tableFromIPC(schemaBuffer).schema;
    return schema;
  }
}

function validateRequiredU32Integer(
  value: number,
  name: string,
  min = 0,
): void {
  if (value === undefined) {
    throw new Error(`${name} must be an integer between ${min} and 4294967295`);
  }
  validateU32Integer(value, name);
}

function validatePageSize(pageSize: number): void {
  validateRequiredU32Integer(pageSize, "pageSize", 1);
  if (pageSize <= 0) {
    throw new InvalidInputError("pageSize must be greater than 0");
  }
}

function validatePageToken(token: string): void {
  if (typeof token !== "string") {
    throw new TypeError("pageToken must be a string");
  }
}

function validateMaxResults(maxResults: number): void {
  validateRequiredU32Integer(maxResults, "maxResults");
}

export class StandardQueryBase<
    NativeQueryType extends NativeQuery | NativeVectorQuery,
  >
  extends QueryBase<NativeQueryType>
  implements ExecutableQuery
{
  constructor(
    inner?: NativeQueryType | Promise<NativeQueryType>,
    blobContext?: QueryBlobContext,
    prepare?: PrepareQuery<NativeQueryType>,
  ) {
    super(inner, blobContext, prepare);
  }

  /**
   * A filter statement to be applied to this query.
   *
   * Full-text-only queries apply the filter before retrieving matches. Vector
   * and hybrid queries also prefilter by default. Call
   * {@link VectorQuery.postfilter} to filter their candidates after retrieval.
   *
   * The filter may be an SQL query string or an expression built with `col`,
   * which preserves case-sensitive column names. For example:
   * @example
   * x > 10
   * y > 0 AND y < 100
   * x > 5 OR y = 'test'
   * @example
   * ```ts
   * table.query().where(col("firstName").eq("Alice"));
   * ```
   *
   * Filtering performance can often be improved by creating a scalar index
   * on the filter column(s).
   *
   * Calling this multiple times combines the filters with a logical AND rather
   * than replacing the previous filter.
   *
   * @example Filter a full-text search
   * ```ts
   * const results = await table
   *   .search("puppy", "fts")
   *   .where("category = 'pet'")
   *   .limit(1)
   *   .toArray();
   * ```
   */
  where(predicate: string | Expr): this {
    this.doCall((inner: NativeQueryType) => {
      if (predicate instanceof Expr) {
        inner.onlyIf(predicate.toSql());
      } else {
        inner.onlyIf(predicate);
      }
    });
    return this;
  }
  /**
   * A filter statement to be applied to this query.
   * @see where
   * @deprecated Use `where` instead
   */
  filter(predicate: string): this {
    return this.where(predicate);
  }

  fullTextSearch(
    query: string | FullTextQuery,
    options?: Partial<FullTextSearchOptions>,
  ): this {
    let columns: string[] | null = null;
    if (options) {
      if (typeof options.columns === "string") {
        columns = [options.columns];
      } else if (Array.isArray(options.columns)) {
        columns = [...options.columns];
      }
    }

    this.doCall((inner: NativeQueryType) => {
      inner.fullTextSearch({
        query: typeof query === "string" ? query : query.inner,
        columns: columns,
      });
    });
    return this;
  }

  /** @hidden */
  protected currentPageToken?: string;
  /** @hidden */
  protected paginationConfigured = false;

  /** @hidden */
  protected copyPaginationStateTo<
    Target extends NativeQuery | NativeVectorQuery,
  >(target: StandardQueryBase<Target>): void {
    target.paginationConfigured = this.paginationConfigured;
    target.currentPageToken = this.currentPageToken;
  }

  /**
   * @hidden
   */
  protected override getPaginationContext(): PreparePaginationContext {
    return {
      isPaginated:
        this.paginationConfigured || this.currentPageToken !== undefined,
      pageToken: this.currentPageToken,
    };
  }

  /**
   * Execute one page of a cursor-paginated query.
   *
   * Requires {@link StandardQueryBase#paginate} to be configured on the query.
   */
  async toPage(options?: {
    trackTotalHits?: boolean | number | bigint;
    timeoutMs?: number;
  }): Promise<QueryPage> {
    for (const field of Object.keys(options ?? {})) {
      if (field !== "trackTotalHits" && field !== "timeoutMs") {
        throw new UnsupportedMetadataError(
          `Unknown query metadata option: ${field}`,
        );
      }
    }
    const [track, cap] = normalizeTrackTotalHits(options?.trackTotalHits);
    const { inner, remainingMs } = await this.prepareForExecution(
      track,
      options?.timeoutMs,
    );
    const result = new QueryResult(
      await inner.executePageWithMetadata(track, cap, remainingMs),
    );
    const batches: RecordBatch[] = [];
    try {
      for await (const batch of result) {
        batches.push(batch);
      }
      return new QueryPage(batches, result.schema(), result.metadata());
    } finally {
      await result.close();
    }
  }

  /**
   * Enable snapshot-bound cursor pagination returning at most `pageSize` rows per page.
   *
   * Execute paginated queries with {@link toPage} or {@link toResult}.
   * Cannot be combined with explicit {@link limit} or {@link offset};
   * use `options.maxResults` or {@link maxResults} for a total cap across pages.
   */
  paginate(
    pageSize: number,
    options?: { pageToken?: string; maxResults?: number },
  ): this {
    validatePageSize(pageSize);
    const pageToken = options?.pageToken;
    const maxResults = options?.maxResults;
    if (pageToken !== undefined) {
      validatePageToken(pageToken);
    }
    if (maxResults !== undefined) {
      validateMaxResults(maxResults);
    }
    this.doCall((inner: NativeQueryType) => inner.paginate(pageSize));
    this.paginationConfigured = true;
    if (pageToken !== undefined) {
      this.doCall((inner: NativeQueryType) => inner.pageToken(pageToken));
      this.currentPageToken = pageToken.length > 0 ? pageToken : undefined;
    }
    if (maxResults !== undefined) {
      this.doCall((inner: NativeQueryType) => inner.maxResults(maxResults));
    }
    return this;
  }

  /**
   * Resume a cursor-paginated query from the previous page's opaque token.
   */
  pageToken(token: string): this {
    validatePageToken(token);
    this.doCall((inner: NativeQueryType) => inner.pageToken(token));
    this.currentPageToken = token.length > 0 ? token : undefined;
    return this;
  }

  /**
   * Cap the total number of rows emitted across all pages.
   */
  maxResults(maxResults: number): this {
    validateMaxResults(maxResults);
    this.doCall((inner: NativeQueryType) => inner.maxResults(maxResults));
    this.paginationConfigured = true;
    return this;
  }

  /**
   * Set the maximum number of results to return.
   *
   * By default, a plain search has no limit.  If this method is not
   * called then every valid row from the table will be returned.
   */
  limit(limit: number): this {
    // The native side takes a u32; anything fractional or out of range would
    // be silently truncated or wrapped by the N-API conversion.
    validateU32Integer(limit, "limit");
    this.doCall((inner: NativeQueryType) => inner.limit(limit));
    return this;
  }

  /**
   * Set the number of rows to skip before returning results.
   *
   * This is useful for pagination.
   *
   * @throws Error if `offset` is not an integer between 0 and 4294967295.
   */
  offset(offset: number): this {
    // The native side takes a u32; anything fractional or out of range would
    // be silently truncated or wrapped by the N-API conversion.
    validateU32Integer(offset, "offset");
    this.doCall((inner: NativeQueryType) => inner.offset(offset));
    return this;
  }

  /**
   * Require vector or full-text hits in rank order (the default).
   * Set false when you only need the selected rows and scores. The engine
   * may then return the hits in any order. Explicit sort keys take precedence.
   */
  orderedResults(ordered: boolean): this {
    this.doCall((inner) => inner.orderedResults(ordered));
    return this;
  }

  /**
   * Sort the results by the specified column(s).
   * @returns This query builder.
   */
  orderBy(ordering: ColumnOrdering | ColumnOrdering[]): this {
    const orderings = Array.isArray(ordering) ? ordering : [ordering];
    const normalized = orderings.map((o) => ({
      columnName: o.columnName,
      ascending: o.ascending ?? true,
      nullsFirst: o.nullsFirst ?? false,
    }));
    this.doCall((inner) => inner.orderBy(normalized));
    return this;
  }

  /**
   * Control whether this query skips unindexed data. Skipping it can make
   * search faster at the cost of missing rows that have not been indexed yet.
   *
   * Without a call to this method, Enterprise uses the deployment default
   * and Embedded allows searching unindexed data. Use {@link Table#optimize}
   * to index unindexed data.
   *
   * @param enabled - Pass `false` to allow searching unindexed data.
   * Defaults to `true` when called without an argument.
   * @example
   * ```ts
   * const results = await table.vectorSearch(vector).fastSearch(false).toArray();
   * ```
   */
  fastSearch(enabled?: boolean): this {
    this.doCall((inner) => inner.fastSearch(enabled));
    return this;
  }

  /**
   * Control RTE read routing for this query.
   *
   * By default (unset), when the table carries an RTE write spec (see
   * {@link Table#enableRTE}), reads are routed through the LSM scanner so
   * they also return data written via the `mergeInsert` LSM path that has not yet
   * been compacted into the base table (the active/frozen in-memory memtables and
   * the SSTables), deduplicated by primary key; a table without a spec
   * reads the base table.
   *
   * @param enable - `true` forces the LSM scanner and errors if the table has no
   * RTE write spec. `false` bypasses the RTE and reads the base table only,
   * even when a spec is present.
   *
   * Note: the LSM scanner does not support every query shape (e.g. reranking,
   * hybrid search, `orderBy`). On an RTE table those shapes error unless
   * `useRTE(false)` is set, because a base-only read would silently exclude
   * un-compacted RTE data.
   */
  useRTE(enable: boolean): this {
    this.doCall((inner: NativeQueryType) => inner.useRTE(enable));
    return this;
  }

  /**
   * Control whether the filter may be evaluated with scalar indexes.
   *
   * By default, an Embedded query uses a scalar index on a filtered column
   * when one is available. `useScalarIndex(false)` evaluates the filter by
   * scanning the column data instead, which can be faster for reads that
   * select a large share of the table, such as training-data loaders. The
   * query returns the same rows either way, with one exception: with
   * `fastSearch()` on a table that is only partly indexed, the scalar index
   * also limits results to indexed rows, so turning it off makes matching
   * unindexed rows visible as well. Turn off `fastSearch()` when comparing
   * the index with a scan. Vector and full-text search
   * indexes are not affected.
   *
   * Enterprise tables send `useScalarIndex(false)` with the request. A
   * LanceDB Enterprise server that does not support the option ignores it and
   * uses every eligible scalar index, with the same results. On Enterprise,
   * vector, full-text and MinHash search prefilters accept the option but keep
   * the indexes the server plans. Queries routed through the RTE scanner (see
   * {@link StandardQueryBase#useRTE}) ignore it. To skip only some indexes,
   * use {@link StandardQueryBase#ignoredScalarIndices}.
   *
   * @param enabled - `false` evaluates the filter without scalar indexes.
   * `true` (the default) keeps the default behavior.
   * @example
   * ```ts
   * const rows = await table
   *   .query()
   *   .where("label = 'cat'")
   *   .useScalarIndex(false)
   *   .toArray();
   * ```
   */
  useScalarIndex(enabled: boolean = true): this {
    this.doCall((inner: NativeQueryType) => inner.useScalarIndex(enabled));
    return this;
  }

  /**
   * Evaluate the filter without the named scalar indexes.
   *
   * The conditions those indexes would answer stay in the filter and are
   * checked on the rows the rest of the plan selects, while other scalar
   * indexes are still used. This helps a filter that combines a selective
   * condition with a broad one: keep the index on the selective column and
   * skip the index on the broad one. The query returns the same rows either
   * way, with the same `fastSearch()` exception as
   * {@link StandardQueryBase#useScalarIndex}.
   *
   * Each call replaces the names given before, and an empty list uses every
   * index again. A name that is not an index of the table is an error. This
   * option has no effect when `useScalarIndex(false)` is set.
   *
   * Enterprise tables send the names with the request. A LanceDB Enterprise
   * server that does not support the option ignores it, uses every eligible
   * scalar index and does not check the names. On Enterprise, vector,
   * full-text and MinHash search prefilters accept the option but keep the
   * indexes the server plans. Queries routed through the RTE scanner (see
   * {@link StandardQueryBase#useRTE}) ignore it.
   *
   * @param names - Names of the scalar indexes to skip, as listed by
   * `listIndices()`.
   * @example
   * ```ts
   * const rows = await table
   *   .query()
   *   .where("task = 't42' AND ts < 1700000000")
   *   .ignoredScalarIndices(["ts_idx"])
   *   .toArray();
   * ```
   */
  ignoredScalarIndices(names: string[]): this {
    // A deferred query may execute after the caller reuses this array.
    const ignored = [...names];
    this.doCall((inner: NativeQueryType) =>
      inner.ignoredScalarIndices(ignored),
    );
    return this;
  }
}

/**
 * An interface for a query that can be executed
 *
 * Supported by all query types
 */
export interface ExecutableQuery {}

/**
 * A builder used to construct a vector search
 *
 * This builder can be reused to execute the query many times.
 *
 * When this query also carries a full-text search (a hybrid query) on
 * a namespace connection with QueryTable pushdown, both legs read
 * one pinned snapshot: the version the table handle currently
 * resolves to (its cached branch version, after any read-consistency
 * refresh), or the checked-out version on a pinned handle. Both
 * namespace requests carry that version, so a commit landing between
 * the two leg reads cannot mix generations in one result, and
 * commits after the pin do not affect the query. To read a fresher
 * snapshot, refresh the handle before querying: `checkoutLatest()`
 * moves it to the branch's latest version, `checkout(version)` pins
 * an explicit version, and reopening the table resolves the latest
 * version again.
 *
 * @see {@link Query#nearestTo}
 *
 * @hideconstructor
 */
export class VectorQuery extends StandardQueryBase<NativeVectorQuery> {
  private targetVectorColumn?: string;
  private hasMultipleQueryVectors = false;
  // Undefined until this builder calls queryParallelism.
  private queryParallelismSet?: boolean;
  // Reads the builder this one prepares from, at execution.
  private sourceQueryParallelismSet?: () => boolean;

  /**
   * @hidden
   */
  constructor(
    inner:
      | NativeVectorQuery
      | Promise<NativeVectorQuery>
      | PrepareQuery<NativeVectorQuery>,
    blobContext?: QueryBlobContext,
  ) {
    super(
      typeof inner === "function" ? undefined : inner,
      blobContext,
      typeof inner === "function" ? inner : undefined,
    );
  }

  /** @hidden */
  protected override getTargetVectorColumn(): string | undefined {
    return this.targetVectorColumn;
  }

  /** @hidden */
  protected override async getInner(
    trackTotalHits = false,
    deadlineMs?: number,
    checkEnterpriseOptions = true,
    targetVectorColumn?: string,
    snapshot?: NativeTable,
  ): Promise<NativeVectorQuery> {
    if (trackTotalHits) throw unsupportedVectorMetadata();
    if (this.hasMultipleQueryVectors && this.paginationConfigured) {
      throw new PaginationError(
        "vector search cursor pagination does not support multi-vector / batch queries",
        { code: "unsupported" },
      );
    }
    // Rust rejects this on Enterprise tables, but only after a deferred query
    // reads the table schema and computes embeddings. Reject before that work.
    // Paginated queries fail with their own error before preparing.
    if (
      this.deferred &&
      checkEnterpriseOptions &&
      this.isQueryParallelismSet() &&
      !this.getPaginationContext().isPaginated &&
      this.blobContext?.table.isNative() === false
    ) {
      throw new NotSupportedError(
        "Enterprise vector search does not support query_parallelism",
      );
    }
    return super.getInner(
      false,
      deadlineMs,
      checkEnterpriseOptions,
      targetVectorColumn,
      snapshot,
    );
  }

  // This builder's own calls are replayed last, so they win over the source's.
  private isQueryParallelismSet(): boolean {
    return (
      this.queryParallelismSet ?? this.sourceQueryParallelismSet?.() ?? false
    );
  }

  /**
   * @hidden
   */
  protected doVectorCall(fn: (inner: NativeVectorQuery) => void) {
    super.doCall(fn);
  }

  /**
   * Set the number of partitions to search (probe)
   *
   * The number of probes must be greater than 0.
   *
   * This argument is only used when the vector column has an IVF PQ index.
   * If there is no index then this value is ignored.
   *
   * The IVF stage of IVF PQ divides the input into partitions (clusters) of
   * related values.
   *
   * The partition whose centroids are closest to the query vector will be
   * exhaustiely searched to find matches.  This parameter controls how many
   * partitions should be searched.
   *
   * Increasing this value will increase the recall of your query but will
   * also increase the latency of your query. If this method is not called,
   * Lance's adaptive probe defaults are used.
   *
   * For best results we recommend tuning this parameter with a benchmark against
   * your actual data to find the smallest possible value that will still give
   * you the desired recall.
   *
   * The value is retained as `nprobes` through client and server request
   * construction. Lance sets both probe bounds to this value. Explicit minimum
   * or maximum settings can override their respective bounds.
   */
  nprobes(nprobes: number): VectorQuery {
    validateU32Integer(nprobes, "nprobes");
    this.doVectorCall((inner) => inner.nprobes(nprobes));

    return this;
  }

  /**
   * Set the initial IVF search effort to a finite value in [0, 1].
   *
   * Efforts 0.1 and 0.25 target empirical mean partition-routing recall of
   * 80% and 90% for L2, cosine and dot through k=100000. The probe budget
   * adapts to the metric and k. Hamming and larger k remain uncalibrated;
   * 100000 is not an API limit. Remote queries also require server support.
   *
   * The default, null, uses Auto (internally 0.5). Zero starts at the caller
   * minimum; one searches all partitions within the caller maximum. Later
   * probing may continue when too few candidates are found.
   * Any explicit effort, including 0.5, overrides nprobes in either call order.
   * Explicit minimum and maximum bounds still apply. This is not a recall
   * guarantee and does not change refinement or HNSW ef. The RTE LSM
   * scanner does not yet support this option.
   *
   * @example
   * ```ts
   * table.vectorSearch([0.1, 0.2]).searchEffort(0.75).limit(10);
   * ```
   */
  searchEffort(searchEffort: number | null): VectorQuery {
    this.doVectorCall((inner) => inner.searchEffort(searchEffort));
    return this;
  }

  /**
   * Set partition-search concurrency within each Embedded IVF index segment.
   *
   * The default, null, preserves Lance's default. 0 selects its automatic
   * policy, which may choose sequential execution depending on the index. -1
   * uses the CPU pool size, 1 searches partitions sequentially, and values
   * greater than 1 enable partition-parallel search, capped by the execution
   * CPU budget. Values below -1 are rejected.
   *
   * This controls how the selected IVF partitions are searched, not how many
   * are probed. It does not set the thread count for a brute-force scan
   * without an index. More concurrency may reduce latency but increase
   * resource use. Separate index segments can run concurrently.
   *
   * LanceDB Enterprise, the shared batch IVF plan (used when searching several
   * query vectors at once) and RTE vector search reject any explicit value,
   * including 0, with a {@link NotSupportedError}. Leave the option unset, or
   * pass null, to use their default scheduling.
   *
   * @example
   * ```ts
   * table.vectorSearch([0.1, 0.2]).queryParallelism(4).limit(10);
   * ```
   */
  queryParallelism(parallelism: number | null): VectorQuery {
    // Checked here because the native binding takes an i32 and would silently
    // truncate a fraction or wrap a larger value.
    if (
      parallelism !== null &&
      !(
        Number.isInteger(parallelism) &&
        parallelism >= -1 &&
        parallelism <= 2147483647
      )
    ) {
      throw new Error(
        "queryParallelism must be null or an integer between -1 and 2147483647",
      );
    }
    this.queryParallelismSet = parallelism !== null;
    this.doVectorCall((inner) => inner.queryParallelism(parallelism));
    return this;
  }

  /**
   * Set the minimum number of probes used.
   *
   * This controls the minimum number of partitions that will be searched.  This
   * parameter will impact every query against a vector index, regardless of the
   * filter.  See `nprobes` for more details.  Higher values will increase recall
   * but will also increase latency.
   */
  minimumNprobes(minimumNprobes: number): VectorQuery {
    validateU32Integer(minimumNprobes, "minimumNprobes");
    this.doVectorCall((inner) => inner.minimumNprobes(minimumNprobes));
    return this;
  }

  /**
   * Set the maximum number of probes used.
   *
   * This controls the maximum number of partitions that will be searched.  If this
   * number is greater than minimumNprobes then the excess partitions will _only_ be
   * searched if we have not found enough results.  This can be useful when there is
   * a narrow filter to allow these queries to spend more time searching and avoid
   * potential false negatives.
   */
  maximumNprobes(maximumNprobes: number): VectorQuery {
    validateU32Integer(maximumNprobes, "maximumNprobes");
    this.doVectorCall((inner) => inner.maximumNprobes(maximumNprobes));
    return this;
  }

  /*
   * Set the distance range to use
   *
   * Only rows with distances within range [lower_bound, upper_bound)
   * will be returned.
   *
   * `undefined` means no lower or upper bound.
   */
  distanceRange(lowerBound?: number, upperBound?: number): VectorQuery {
    this.doVectorCall((inner) => inner.distanceRange(lowerBound, upperBound));
    return this;
  }

  /**
   * Set the number of candidates to consider during the search
   *
   * This argument is only used when the vector column has an HNSW index.
   * If there is no index then this value is ignored.
   *
   * Increasing this value will increase the recall of your query but will
   * also increase the latency of your query. The default value is 1.5*limit.
   */
  ef(ef: number): VectorQuery {
    validateU32Integer(ef, "ef");
    this.doVectorCall((inner) => inner.ef(ef));
    return this;
  }

  /**
   * Set the speed / accuracy tradeoff to use for approximate search
   *
   * This currently affects RQ-quantized indexes, such as IVF_RQ, and
   * prefiltered search on HNSW indexes, where "fast" enables the ACORN
   * traversal. Other index types ignore this setting.
   *
   * "fast" favors lower latency and may reduce recall, "normal" (the default)
   * uses the index's default balance, and "accurate" favors higher recall and
   * may increase latency.
   *
   * @example
   * ```ts
   * table.vectorSearch([0.1, 0.2]).approxMode("fast").limit(10);
   * ```
   */
  approxMode(approxMode: "fast" | "normal" | "accurate"): VectorQuery {
    super.doCall((inner) => inner.approxMode(approxMode));
    return this;
  }

  /**
   * Set the vector column to query
   *
   * This controls which column is compared to the query vector supplied in
   * the call to @see {@link Query#nearestTo}
   *
   * This parameter must be specified if the table has more than one column
   * whose data type is a fixed-size-list of floats.
   */
  column(column: string): VectorQuery {
    this.targetVectorColumn = column;
    this.doVectorCall((inner) => inner.column(column));
    return this;
  }

  /**
   * Set the distance metric to use
   *
   * When performing a vector search we try and find the "nearest" vectors according
   * to some kind of distance metric.  This parameter controls which distance metric to
   * use.  See @see {@link IvfPqOptions.distanceType} for more details on the different
   * distance metrics available.
   *
   * On an Embedded base-table search, Lance selects the first index configured
   * for the requested metric. Ordinary queries can fall back to an exact
   * scan. With `fastSearch` and index use enabled, the query fails if some
   * vector index covers current fragments on the column but the selected index
   * is missing or has no coverage. If no vector index covers current
   * fragments, fast search returns no rows.
   *
   * Omit the metric to select the first index candidate. Set `fastSearch(false)`
   * to allow an exact scan with a metric the column supports.
   */
  distanceType(
    distanceType: Required<IvfPqOptions>["distanceType"],
  ): VectorQuery {
    this.doVectorCall((inner) => inner.distanceType(distanceType));
    return this;
  }

  /**
   * A multiplier to control how many additional rows are taken during the refine step
   *
   * This argument is only used when the vector column has an IVF PQ index.
   * If there is no index then this value is ignored.
   *
   * An IVF PQ index stores compressed (quantized) values.  They query vector is compared
   * against these values and, since they are compressed, the comparison is inaccurate.
   *
   * This parameter can be used to refine the results.  It can improve both improve recall
   * and correct the ordering of the nearest results.
   *
   * To refine results LanceDb will first perform an ANN search to find the nearest
   * `limit` * `refine_factor` results.  In other words, if `refine_factor` is 3 and
   * `limit` is the default (10) then the first 30 results will be selected.  LanceDb
   * then fetches the full, uncompressed, values for these 30 results.  The results are
   * then reordered by the true distance and only the nearest 10 are kept.
   *
   * Note: there is a difference between calling this method with a value of 1 and never
   * calling this method at all.  Calling this method with any value will have an impact
   * on your search latency.  When you call this method with a `refine_factor` of 1 then
   * LanceDb still needs to fetch the full, uncompressed, values so that it can potentially
   * reorder the results.
   *
   * Note: if this method is NOT called then the distances returned in the _distance column
   * will be approximate distances based on the comparison of the quantized query vector
   * and the quantized result vectors.  This can be considerably different than the true
   * distance between the query vector and the actual uncompressed vector.
   */
  refineFactor(refineFactor: number): VectorQuery {
    validateU32Integer(refineFactor, "refineFactor");
    this.doVectorCall((inner) => inner.refineFactor(refineFactor));
    return this;
  }

  /**
   * Apply the filter after retrieving search candidates. For a hybrid query,
   * this filters both the vector and full-text candidates before reranking.
   *
   * Vector and hybrid queries prefilter by default. A scalar index on the
   * filter columns can reduce prefiltering latency. Postfiltering can help when
   * the predicate is too complex for a scalar index or the column cannot be indexed.
   *
   * Postfiltering can return fewer than `limit` results, including zero, when
   * the top candidates fail the filter. For vector search, this filtering
   * happens during the refine stage, so increasing {@link VectorQuery.refineFactor}
   * can help recover matches.
   */
  postfilter(): VectorQuery {
    this.doVectorCall((inner) => inner.postfilter());
    return this;
  }

  /**
   * Skip the vector index.
   *
   * On an Embedded base-table search, disable `fastSearch` to scan eligible
   * vectors exhaustively. With fast search enabled, bypassing the index
   * returns no rows. An exact scan can provide ground truth for measuring
   * index recall.
   */
  bypassVectorIndex(): VectorQuery {
    this.doVectorCall((inner) => inner.bypassVectorIndex());
    return this;
  }

  /*
   * Add a query vector to the search
   *
   * This method can be called multiple times to add multiple query vectors
   * to the search. A column called `query_index` will be added to indicate the index
   * of the query vector that produced the result. Flat searches share one table scan
   * across the query vectors, avoiding the scan and memory amplification of running
   * multiple queries concurrently. Indexed searches may still perform per-vector
   * index work.
   */
  addQueryVector(vector: IntoVector): VectorQuery {
    if (utilTypes.isPromise(vector)) {
      // Observe the promise as soon as it is accepted. The existing native
      // query may still be pending, and delaying observation until it resolves
      // can otherwise surface a fast rejection as unhandled.
      const settledVector = Promise.resolve(vector).then(
        (value) => ({
          status: "fulfilled" as const,
          value: copyQueryVector(value),
        }),
        (reason) => ({ status: "rejected" as const, reason }),
      );
      const prepare: PrepareQuery<NativeVectorQuery> = async (
        _trackTotalHits,
        _hasPageToken,
        deadlineMs,
        targetVectorColumn,
        snapshot,
      ) => {
        if (this.paginationConfigured) {
          throw new PaginationError(
            "vector search cursor pagination does not support multi-vector / batch queries",
            { code: "unsupported" },
          );
        }
        // The new query already checked the Enterprise options, including ones
        // set on this builder after this call, before it calls prepare.
        const inner = await this.getInner(
          false,
          deadlineMs,
          false,
          targetVectorColumn,
          snapshot,
        );
        const outcome = await settledVector;
        if (outcome.status === "rejected") {
          throw outcome.reason;
        }
        addQueryVectorToNative(inner, outcome.value);
        return inner;
      };
      // A string vector search may still need to call an embedding provider.
      // Keep that work behind the terminal operation even for batch queries.
      const next = new VectorQuery(
        this.deferred ? prepare : prepare(false),
        this.blobContext,
      );
      if (this.deferred) {
        next.sourceScanMemoryBounds = () => this.activeScanMemoryBounds();
        next.sourceQueryParallelismSet = () => this.isQueryParallelismSet();
      }
      next.hasMultipleQueryVectors = true;
      next.paginationConfigured = this.paginationConfigured;
      next.currentPageToken = this.currentPageToken;
      return next;
    } else {
      this.hasMultipleQueryVectors = true;
      const copy = copyQueryVector(vector);
      this.doVectorCall((inner) => addQueryVectorToNative(inner, copy));
      return this;
    }
  }

  /** Apply a reranker to this vector or hybrid query. */
  rerank(reranker: Reranker): VectorQuery {
    this.doVectorCall((inner) =>
      inner.rerank(...nativeRerankerCallbacks(reranker)),
    );
    return this;
  }
}

function nativeRerankerCallbacks(
  reranker: Reranker,
): Parameters<NativeVectorQuery["rerank"]> {
  const rerankVector = reranker.rerankVector?.bind(reranker);
  const rerankFts = reranker.rerankFts?.bind(reranker);
  const outputSchema = reranker.outputSchema?.bind(reranker);
  return [
    async (args) => {
      const vecResults = await fromBufferToRecordBatch(args.vecResults);
      const ftsResults = await fromBufferToRecordBatch(args.ftsResults);
      const result = await reranker.rerankHybrid(
        args.query,
        vecResults as RecordBatch,
        ftsResults as RecordBatch,
      );
      return fromRecordBatchToBuffer(result);
    },
    rerankVector
      ? async (args) => {
          const results = await fromBufferToRecordBatch(args.vecResults);
          if (results === null) {
            throw new Error("Expected an Arrow record batch of vector results");
          }
          return fromRecordBatchToBuffer(
            await rerankVector(args.query, results),
          );
        }
      : undefined,
    outputSchema
      ? async (buffer) => {
          const inputSchema = tableFromIPC(buffer).schema;
          const result = await outputSchema(inputSchema);
          return Buffer.from(tableToIPC(createEmptyTable(result), "file"));
        }
      : undefined,
    rerankFts
      ? async (args) => {
          const results = await fromBufferToRecordBatch(args.ftsResults);
          if (results === null) {
            throw new Error(
              "Expected an Arrow record batch of full-text results",
            );
          }
          return fromRecordBatchToBuffer(await rerankFts(args.query, results));
        }
      : undefined,
    // Built-in fusion rerankers pass `_distance` and `_score` through when
    // kept, so the hybrid query reports their original values. Other rerankers
    // keep their output.
    reranker instanceof RRFReranker ||
      reranker instanceof LinearCombinationReranker ||
      reranker instanceof MRRReranker,
    // Only the built-in RRF reranker itself, not a subclass, gets the default
    // hybrid candidate window. Other rerankers score every candidate they are
    // given, so they keep `limit + offset` per side.
    reranker.constructor === RRFReranker,
  ];
}

/**
 * Create a string query whose vector/FTS routing is resolved against the active
 * table schema when the query executes.
 *
 * @hidden
 */
type CachedEmbeddingEntry = {
  metadata?: string;
  targetColumn?: string;
  embedding: Promise<QueryEmbedding>;
  /**
   * Latest deadline among callers sharing this in-flight preparation.
   * `undefined` means at least one caller has no timeout.
   */
  deadlineMs: number | undefined;
  /**
   * True once initialization passed `checkDeadline` and entered
   * `computeQueryEmbeddings()`, so retries must share the in-flight provider
   * request instead of spawning a duplicate provider call.
   */
  startedCompute: boolean;
  fulfilled: boolean;
};

function createEmbeddingCache() {
  let cached: CachedEmbeddingEntry | undefined;

  return async (
    metadata: string | undefined,
    targetColumn: string | undefined,
    deadlineMs: number | undefined,
    start: (checkDeadline: () => void) => Promise<QueryEmbedding>,
  ): Promise<QueryEmbedding> => {
    if (
      cached !== undefined &&
      cached.metadata === metadata &&
      cached.targetColumn === targetColumn
    ) {
      if (cached.fulfilled || cached.startedCompute) {
        return cached.embedding;
      }
      if (cached.deadlineMs === undefined || Date.now() < cached.deadlineMs) {
        if (deadlineMs === undefined) {
          cached.deadlineMs = undefined;
        } else if (cached.deadlineMs !== undefined) {
          cached.deadlineMs = Math.max(cached.deadlineMs, deadlineMs);
        }
        return cached.embedding;
      }
      // The previous preparation already passed its deadline before starting
      // provider compute and may reject asynchronously; start a fresh
      // preparation bound to this caller's deadline instead of inheriting the
      // expired one.
    }

    const entry: CachedEmbeddingEntry = {
      metadata,
      targetColumn,
      deadlineMs,
      startedCompute: false,
      fulfilled: false,
      embedding: undefined as unknown as Promise<QueryEmbedding>,
    };
    const checkEntryDeadline = () => {
      if (entry.deadlineMs !== undefined && Date.now() >= entry.deadlineMs) {
        throw new LanceTimeoutError(
          "Query timeout exceeded during preparation",
        );
      }
      entry.startedCompute = true;
    };
    entry.embedding = Promise.resolve()
      .then(() => start(checkEntryDeadline))
      .then(
        (result) => {
          entry.fulfilled = true;
          return result;
        },
        (error) => {
          if (cached === entry) {
            cached = undefined;
          }
          throw error;
        },
      );
    void entry.embedding.catch(() => undefined);
    cached = entry;
    return entry.embedding;
  };
}

function createPreparationDeadlineCheck(deadlineMs?: number): () => void {
  return () => {
    if (deadlineMs !== undefined && Date.now() >= deadlineMs) {
      throw new LanceTimeoutError("Query timeout exceeded during preparation");
    }
  };
}

/** The schema's embedding functions as stored, or undefined if it has none. */
function embeddingMetadataOf(schema: Schema): string | undefined {
  const metadata = schema.metadata.get("embedding_functions");
  // `LanceSchema` stores an empty list when no column has an embedding function.
  return metadata !== undefined && parseEmbeddingMetadata(metadata).length === 0
    ? undefined
    : metadata;
}

async function snapshotEmbeddingRoute(
  table: NativeTable,
  checkDeadline: () => void,
  snapshot?: NativeTable,
): Promise<{ table: NativeTable; embeddingMetadata: string | undefined }> {
  const pinned = snapshot ?? (await table.querySnapshot());
  checkDeadline();
  const schema = tableFromIPC(await pinned.schema()).schema;
  checkDeadline();
  return {
    table: pinned,
    embeddingMetadata: embeddingMetadataOf(schema),
  };
}

async function resolvePinnedEmbeddingMetadata(
  table: NativeTable,
  pageToken: string,
  checkDeadline: () => void,
): Promise<string | undefined> {
  if (!table.isNative()) {
    throw new PaginationError(
      "client-side embedding cursor pagination is not supported on Enterprise tables; pass an explicit query vector",
      { code: "unsupported" },
    );
  }
  const schemaBuf =
    await bindErrorTranslator(table).schemaForPageToken(pageToken);
  checkDeadline();
  const schema = tableFromIPC(schemaBuf).schema;
  checkDeadline();
  return embeddingMetadataOf(schema);
}

export function createAutoQuery(
  table: NativeTable,
  query: string,
  columns: string[] | null,
  getEmbedding: (
    metadata: string,
    checkDeadline?: () => void,
  ) => Promise<QueryEmbedding>,
): AutoQuery {
  const getCachedEmbedding = createEmbeddingCache();

  const createInner: PrepareQuery<NativeQuery | NativeVectorQuery> = async (
    trackTotalHits,
    pagination,
    deadlineMs,
    _targetVectorColumn,
    snapshot,
  ) => {
    const checkDeadline = createPreparationDeadlineCheck(deadlineMs);
    if (trackTotalHits && !table.isNative()) {
      throw new UnsupportedMetadataError(
        "total_hits is unavailable on Enterprise tables",
      );
    }
    checkDeadline();
    const pageToken = pagination?.pageToken;
    if (pageToken !== undefined) {
      const { kind, errorMessage } = inspectPageTokenCursorKind(pageToken);
      if (kind === "fts_search_after") {
        // Continuations must not resolve a fresh latest snapshot or re-route to
        // vector search based on newer schema metadata; keep the table handle's
        // version semantics so the token pins the original snapshot.
        const inner = table.query();
        inner.fullTextSearch({ query, columns });
        return inner;
      }
      if (kind === "vector_frontier") {
        if (trackTotalHits) throw unsupportedVectorMetadata();
        const metadata = await resolvePinnedEmbeddingMetadata(
          table,
          pageToken,
          checkDeadline,
        );
        if (metadata === undefined) {
          throw new PaginationError(
            "page_token vector cursor does not match pinned snapshot schema (no embedding functions defined)",
            { code: "query_mismatch" },
          );
        }
        const embedding = await getCachedEmbedding(
          metadata,
          undefined,
          deadlineMs,
          (checkEntryDeadline) => getEmbedding(metadata, checkEntryDeadline),
        );
        checkDeadline();
        return nearestToEmbedding(table.query(), embedding);
      }
      if (kind === "incompatible") {
        throw new PaginationError(
          "page_token cursor kind does not match search query",
          { code: "query_mismatch" },
        );
      }
      throw new PaginationError(errorMessage ?? "Invalid page token", {
        code: "invalid_token",
      });
    }
    const route = await snapshotEmbeddingRoute(table, checkDeadline, snapshot);
    if (route.embeddingMetadata === undefined) {
      const inner = route.table.query();
      inner.fullTextSearch({ query, columns });
      return inner;
    }

    if (pagination?.isPaginated && !table.isNative()) {
      throw new PaginationError(
        "client-side embedding cursor pagination is not supported on Enterprise tables; pass an explicit query vector",
        { code: "unsupported" },
      );
    }
    if (trackTotalHits) throw unsupportedVectorMetadata();
    const metadata = route.embeddingMetadata;
    const embedding = await getCachedEmbedding(
      metadata,
      undefined,
      deadlineMs,
      (checkEntryDeadline) => getEmbedding(metadata, checkEntryDeadline),
    );
    checkDeadline();

    return nearestToEmbedding(route.table.query(), embedding);
  };

  return new AutoQuery(createInner, { table, withRowId: false });
}

function unsupportedVectorMetadata(): UnsupportedMetadataError {
  return new UnsupportedMetadataError(
    "total_hits is unavailable for vector search",
  );
}

/** @hidden */
export function createEmbeddingQuery(
  table: NativeTable,
  getEmbedding: (
    metadata: string,
    checkDeadline?: () => void,
    targetColumn?: string,
  ) => Promise<QueryEmbedding>,
  fullTextQuery?: { query: string; columns: string[] | null },
): VectorQuery {
  const getCachedEmbedding = createEmbeddingCache();
  return new VectorQuery(
    async (_trackTotalHits, pagination, deadlineMs, targetColumn, snapshot) => {
      const checkDeadline = createPreparationDeadlineCheck(deadlineMs);
      checkDeadline();
      if (pagination?.isPaginated && !table.isNative()) {
        throw new PaginationError(
          "client-side embedding cursor pagination is not supported on Enterprise tables; pass an explicit query vector",
          { code: "unsupported" },
        );
      }
      const pageToken = pagination?.pageToken;
      if (pageToken !== undefined) {
        if (fullTextQuery) {
          throw new PaginationError(
            "hybrid search cursor pagination is not supported",
            { code: "unsupported" },
          );
        }
        const { kind, errorMessage } = inspectPageTokenCursorKind(pageToken);
        if (kind === "invalid") {
          throw new PaginationError(errorMessage ?? "Invalid page token", {
            code: "invalid_token",
          });
        }
        if (kind !== "vector_frontier") {
          throw new PaginationError(
            "page_token cursor kind does not match vector search query",
            { code: "query_mismatch" },
          );
        }
        const metadata = await resolvePinnedEmbeddingMetadata(
          table,
          pageToken,
          checkDeadline,
        );
        if (metadata === undefined) {
          throw new PaginationError(
            "page_token vector cursor does not match pinned snapshot schema (no embedding functions defined)",
            { code: "query_mismatch" },
          );
        }
        const resolved = await getCachedEmbedding(
          metadata,
          targetColumn,
          deadlineMs,
          (checkEntryDeadline) =>
            getEmbedding(metadata, checkEntryDeadline, targetColumn),
        );
        checkDeadline();
        return nearestToEmbedding(table.query(), resolved);
      }
      const route = await snapshotEmbeddingRoute(
        table,
        checkDeadline,
        snapshot,
      );
      if (route.embeddingMetadata === undefined) {
        throw new Error("No embedding functions are defined in the table");
      }
      const metadata = route.embeddingMetadata;
      const resolved = await getCachedEmbedding(
        metadata,
        targetColumn,
        deadlineMs,
        (checkEntryDeadline) =>
          getEmbedding(metadata, checkEntryDeadline, targetColumn),
      );
      checkDeadline();
      const inner = nearestToEmbedding(route.table.query(), resolved);
      if (fullTextQuery) {
        inner.fullTextSearch(fullTextQuery);
      }
      return inner;
    },
    { table, withRowId: false },
  );
}

/**
 * A query that returns a subset of the rows in the table.
 *
 * @hideconstructor
 */
export class TakeQuery extends QueryBase<NativeTakeQuery> {
  constructor(inner: NativeTakeQuery, blobContext?: QueryBlobContext) {
    super(inner, blobContext);
  }

  /**
   * Control RTE read routing for this take query.
   *
   * `false` bypasses the RTE and reads the base table only — the escape hatch,
   * since take-by-row-id/offset is not supported on the LSM scanner and, on a
   * RTE table, auto-routes to it and errors otherwise.
   *
   * @param enable - `false` reads the base table only.
   */
  useRTE(enable: boolean): this {
    this.doCall((inner: NativeTakeQuery) => inner.useRTE(enable));
    return this;
  }
}

/**
 * A builder for automatic string searches.
 *
 * Automatic search determines whether to use full-text or vector search from
 * the table revision selected for each execution. This builder exposes the
 * common operations supported by both query families.
 *
 * @hideconstructor
 */
export class AutoQuery extends StandardQueryBase<
  NativeQuery | NativeVectorQuery
> {
  /** @hidden */
  constructor(
    createInner: PrepareQuery<NativeQuery | NativeVectorQuery>,
    blobContext?: QueryBlobContext,
  ) {
    super(undefined, blobContext, createInner);
  }
}

/** A builder for LanceDB queries.
 *
 * @see {@link Table#query}, {@link Table#search}
 *
 * @hideconstructor
 */
export class Query extends StandardQueryBase<NativeQuery> {
  /**
   * @hidden
   */
  constructor(tbl: NativeTable) {
    super(tbl.query(), { table: tbl, withRowId: false });
  }

  /**
   * Control whether a plain scan must preserve storage order.
   *
   * Storage order is manifest order: fragments in manifest order, then rows in
   * fragment order. This does not sort the results; see
   * {@link Query#orderBy} for that.
   *
   * Without a call to this method the backend default applies. An unfiltered
   * scan of an Embedded table, pinned to one version, returns manifest order.
   * RTE tables, Enterprise tables and namespace pushdown do not guarantee it,
   * and neither does a filtered scan that uses a scalar index.
   *
   * `true` requires manifest order. It also evaluates filters without scalar
   * indexes, which can read more data. It returns the same rows with one
   * exception: with `fastSearch()` on a table that is only partly indexed,
   * turning off scalar indexes also includes matching unindexed rows (see
   * `useScalarIndex(false)`). It cannot be combined with a nonempty `orderBy`
   * or with vector, full-text, hybrid or reranked queries. Enterprise tables
   * do not support it yet, and RTE tables need `useRTE(false)`. These cases
   * raise an error when the query runs.
   *
   * `false` allows the backend to scan without preserving order. It cannot be
   * combined with `paginate`.
   *
   * Compaction, updates or opening a newer version can change manifest order,
   * so check out a version when row positions must stay the same across runs.
   *
   * @param ordered - Defaults to `true` when called without an argument.
   * @example
   * ```ts
   * const rows = await table.query().where("id > 10").scanInOrder().toArray();
   * ```
   */
  scanInOrder(ordered: boolean = true): this {
    this.doCall((inner) => inner.scanInOrder(ordered));
    return this;
  }

  /**
   * Apply a reranker to the candidates from a full-text search.
   * Call `fullTextSearch` or `nearestToText` first. The reranker must implement
   * {@link Reranker.rerankFts}.
   *
   * @example
   * ```typescript
   * const reranker = await rerankers.RRFReranker.create();
   * const rows = await table.query().fullTextSearch("dog").rerank(reranker).toArray();
   * ```
   */
  rerank(reranker: Reranker): this {
    if (!reranker.rerankFts) {
      throw new InvalidInputError(
        "The reranker must implement rerankFts for full-text search",
      );
    }
    this.doCall((inner) => inner.rerank(...nativeRerankerCallbacks(reranker)));
    return this;
  }

  /**
   * Find the nearest vectors to the given query vector.
   *
   * This converts the query from a plain query to a vector query.
   * The returned builder starts with the options set on this query, even if
   * the vector is provided as a promise.
   *
   * This method will attempt to convert the input to the query vector
   * expected by the embedding model.  If the input cannot be converted
   * then an error will be thrown.
   *
   * By default, there is no embedding model, and the input should be
   * an array-like object of numbers (something that can be used as input
   * to Float32Array.from)
   *
   * If there is only one vector column (a column whose data type is a
   * fixed size list of floats) then the column does not need to be specified.
   * If there is more than one vector column you must use
   * @see {@link VectorQuery#column}  to specify which column you would like
   * to compare with.
   *
   * If no index has been created on the vector column then a vector query
   * will perform a distance comparison between the query vector and every
   * vector in the database and then sort the results.  This is sometimes
   * called a "flat search"
   *
   * For small databases, with a few hundred thousand vectors or less, this can
   * be reasonably fast.  In larger databases you should create a vector index
   * on the column.  If there is a vector index then an "approximate" nearest
   * neighbor search (frequently called an ANN search) will be performed.  This
   * search is much faster, but the results will be approximate.
   *
   * The query can be further parameterized using the returned builder.  There
   * are various ANN search parameters that will let you fine tune your recall
   * accuracy vs search latency.
   *
   * Vector searches always have a `limit`.  If `limit` has not been called then
   * a default `limit` of 10 will be used.  @see {@link Query#limit}
   */
  nearestTo(vector: IntoVector): VectorQuery {
    const inner = this.inner;
    let next: VectorQuery;
    if (inner instanceof Promise || utilTypes.isPromise(vector)) {
      // Capture the parent before waiting for the vector. Subsequent changes to
      // the parent should not affect this branch, just as with an immediate vector.
      const snapshot =
        inner instanceof Promise
          ? inner.then((query) => query.cloneQuery())
          : inner.cloneQuery();
      next = new VectorQuery(
        Promise.all([
          snapshot,
          utilTypes.isPromise(vector)
            ? vector.then(copyQueryVector)
            : copyQueryVector(vector),
        ]).then(([query, resolvedVector]) =>
          nearestToNative(query, resolvedVector),
        ),
        this.blobContext,
      );
    } else {
      next = new VectorQuery(nearestToNative(inner, vector), this.blobContext);
    }
    this.copyPaginationStateTo(next);
    return next;
  }

  /**
   * Add a full text search to this query.
   *
   * @param query - the text to search for, or a structured {@link FullTextQuery}
   * @param columns - the columns to search. For a {@link FullTextQuery} these
   *   must match the query's own column(s), in the same order for a
   *   {@link MultiMatchQuery}, or a "Conflicting columns" error is thrown.
   *   Omit them to search the query's own columns.
   */
  nearestToText(query: string | FullTextQuery, columns?: string[]): Query {
    this.doCall((inner) => {
      inner.fullTextSearch({
        query: typeof query === "string" ? query : query.inner,
        columns: columns,
      });
    });
    return this;
  }
}

/**
 * Enum representing the types of full-text queries supported.
 *
 * - `Match`: Performs a full-text search for terms in the query string.
 * - `MatchPhrase`: Searches for an exact phrase match in the text.
 * - `Boost`: Boosts the relevance score of specific terms in the query.
 * - `MultiMatch`: Searches across multiple fields for the query terms.
 */
export enum FullTextQueryType {
  Match = "match",
  MatchPhrase = "match_phrase",
  Boost = "boost",
  MultiMatch = "multi_match",
  Boolean = "boolean",
}

/**
 * Enum representing the logical operators used in full-text queries.
 *
 * - `And`: All terms must match.
 * - `Or`: At least one term must match.
 */
export enum Operator {
  And = "AND",
  Or = "OR",
}

/**
 * Enum representing the occurrence of terms in full-text queries.
 *
 * - `Must`: The term must be present in the document.
 * - `Should`: The term should contribute to the document score, but is not required.
 * - `MustNot`: The term must not be present in the document.
 */
export enum Occur {
  Should = "SHOULD",
  Must = "MUST",
  MustNot = "MUST_NOT",
}

/**
 * Represents a full-text query interface.
 * This interface defines the structure and behavior for full-text queries,
 * including methods to retrieve the query type and convert the query to a dictionary format.
 */
export interface FullTextQuery {
  /**
   * Returns the inner query object.
   * This is the underlying query object used by the database engine.
   * @ignore
   */
  inner: JsFullTextQuery;

  /**
   * The type of the full-text query.
   */
  queryType(): FullTextQueryType;
}

// biome-ignore lint/suspicious/noExplicitAny: we want any here
export function instanceOfFullTextQuery(obj: any): obj is FullTextQuery {
  return obj != null && obj.inner instanceof JsFullTextQuery;
}

export class MatchQuery implements FullTextQuery {
  /** @ignore */
  public readonly inner: JsFullTextQuery;

  /**
   * Creates an instance of MatchQuery.
   *
   * @param query - The text query to search for.
   * @param column - The name of the column to search within.
   * @param options - Optional parameters for the match query.
   *   - `boost`: The boost factor for the query (default is 1.0).
   *   - `fuzziness`: The fuzziness level for the query (default is 0).
   *   - `maxExpansions`: The maximum number of terms to consider for fuzzy matching (default is 50).
   *   - `operator`: The logical operator to use for combining terms in the query (default is "OR").
   *   - `prefixLength`: The number of beginning characters being unchanged for fuzzy matching.
   *   - `documentGranularity`: Select a row or list-element index; omit to let the engine select the index.
   */
  constructor(
    query: string,
    column: string,
    options?: {
      boost?: number;
      fuzziness?: number;
      maxExpansions?: number;
      operator?: Operator;
      prefixLength?: number;
      documentGranularity?: DocumentGranularity;
    },
  ) {
    let fuzziness = options?.fuzziness;
    if (fuzziness === undefined) {
      fuzziness = 0;
    } else if (fuzziness !== null) {
      validateU32Integer(fuzziness, "fuzziness");
    }
    validateU32Integer(options?.maxExpansions, "maxExpansions");
    validateU32Integer(options?.prefixLength, "prefixLength");
    this.inner = createNativeFullTextQuery(() =>
      JsFullTextQuery.matchQuery(
        query,
        column,
        options?.boost ?? 1.0,
        fuzziness,
        options?.maxExpansions ?? 50,
        options?.operator ?? Operator.Or,
        options?.prefixLength ?? 0,
        options?.documentGranularity,
      ),
    );
  }

  queryType(): FullTextQueryType {
    return FullTextQueryType.Match;
  }
}

export class PhraseQuery implements FullTextQuery {
  /** @ignore */
  public readonly inner: JsFullTextQuery;
  /**
   * Creates an instance of `PhraseQuery`.
   *
   * @param query - The phrase to search for in the specified column.
   * @param column - The name of the column to search within.
   * @param options - Optional parameters for the phrase query.
   *   - `slop`: The maximum number of intervening unmatched positions allowed between words in the phrase (default is 0).
   *   - `documentGranularity`: Select a row or list-element index; omit to let the engine select the index.
   */
  constructor(
    query: string,
    column: string,
    options?: { slop?: number; documentGranularity?: DocumentGranularity },
  ) {
    validateU32Integer(options?.slop, "slop");
    this.inner = createNativeFullTextQuery(() =>
      JsFullTextQuery.phraseQuery(
        query,
        column,
        options?.slop ?? 0,
        options?.documentGranularity,
      ),
    );
  }

  queryType(): FullTextQueryType {
    return FullTextQueryType.MatchPhrase;
  }
}

export class BoostQuery implements FullTextQuery {
  /** @ignore */
  public readonly inner: JsFullTextQuery;
  /**
   * Creates an instance of BoostQuery.
   * The boost returns documents that match the positive query,
   * but penalizes those that match the negative query.
   * the penalty is controlled by the `negativeBoost` parameter.
   *
   * @param positive - The positive query that boosts the relevance score.
   * @param negative - The negative query that reduces the relevance score.
   * @param options - Optional parameters for the boost query.
   *  - `negativeBoost`: The boost factor for the negative query (default is 0.0).
   */
  constructor(
    positive: FullTextQuery,
    negative: FullTextQuery,
    options?: {
      negativeBoost?: number;
    },
  ) {
    this.inner = createNativeFullTextQuery(() =>
      JsFullTextQuery.boostQuery(
        positive.inner,
        negative.inner,
        options?.negativeBoost,
      ),
    );
  }

  queryType(): FullTextQueryType {
    return FullTextQueryType.Boost;
  }
}

export class MultiMatchQuery implements FullTextQuery {
  /** @ignore */
  public readonly inner: JsFullTextQuery;
  /**
   * Creates an instance of MultiMatchQuery.
   *
   * @param query - The text query to search for across multiple columns.
   * @param columns - An array of column names to search within.
   * @param options - Optional parameters for the multi-match query.
   *  - `boosts`: An array of boost factors for each column (default is 1.0 for all).
   *  - `operator`: The logical operator to use for combining terms in the query (default is "OR").
   */
  constructor(
    query: string,
    columns: string[],
    options?: {
      boosts?: number[];
      operator?: Operator;
    },
  ) {
    this.inner = createNativeFullTextQuery(() =>
      JsFullTextQuery.multiMatchQuery(
        query,
        columns,
        options?.boosts,
        options?.operator ?? Operator.Or,
      ),
    );
  }

  queryType(): FullTextQueryType {
    return FullTextQueryType.MultiMatch;
  }
}

export class BooleanQuery implements FullTextQuery {
  /** @ignore */
  public readonly inner: JsFullTextQuery;
  /**
   * Creates an instance of BooleanQuery.
   *
   * @param queries - An array of (Occur, FullTextQuery objects) to combine.
   * Occur specifies whether the query must match, or should match.
   */
  constructor(queries: [Occur, FullTextQuery][]) {
    this.inner = createNativeFullTextQuery(() =>
      JsFullTextQuery.booleanQuery(
        queries.map(([occur, query]) => [occur, query.inner]),
      ),
    );
  }

  queryType(): FullTextQueryType {
    return FullTextQueryType.Boolean;
  }
}

function createNativeFullTextQuery(
  build: () => JsFullTextQuery,
): JsFullTextQuery {
  try {
    return build();
  } catch (error) {
    throw materializeLanceError(error);
  }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { isDate, isMap } from "node:util/types";
import {
  CleanupOptions,
  CleanupPlan,
  CleanupResult,
  decodeCleanupPlan,
  decodeCleanupResult,
  validateCleanupOptions,
} from "./cleanup";
import { CompactionResult, decodeCompactionResult } from "./compaction";
import { closeHandle, withHandle } from "./handle";
import {
  PrewarmDataPlan,
  PrewarmDataResult,
  decodePrewarmDataPlan,
  decodePrewarmDataResult,
} from "./prewarm";

import {
  Table as ArrowTable,
  Data,
  DataType,
  type FieldLike,
  IntoVector,
  MultiVector,
  RecordBatch,
  Schema,
  type SchemaLike,
  type TableLike,
  type Vector,
  dataTypeToJson,
  fromDataToBuffer,
  fromTableToBuffer,
  isArrowTable,
  isMultiVector,
  makeEmptyTable,
  tableFromIPC,
  unpackQueryVectors,
} from "./arrow";

import {
  BlobDescriptor,
  BlobFile,
  BlobRangeRequest,
  BlobReadOptions,
  runWithSignal,
  toNativeBlobDescriptor,
} from "./blob";
import { TableEmbeddingFunctionCache } from "./embedding/cache";
import {
  type EmbeddingMetadataEntry,
  parseEmbeddingMetadata,
} from "./embedding/registry";
import {
  NotSupportedError,
  bindErrorTranslator,
  installLanceErrorTranslation,
  originalNative,
} from "./errors";
import {
  type FunctionErrorRowsOptions,
  type FunctionFailedRow,
  type RefreshColumnJobResult,
  type RetryFailedOptions,
  type UpgradeColumnOptions,
  decodeRefreshColumnJobResult,
  readFailedRows,
} from "./function_recovery";
import { IndexBuildProgressEvent, IndexOptions } from "./indices";
import { Job } from "./job";
import {
  validateNonNegativeInteger,
  validateU32Integer,
} from "./materialized_view";
import { MergeInsertBuilder, createMergeInsertBuilder } from "./merge";
import {
  AddColumnsResult,
  AddColumnsSql,
  AddResult,
  AlterColumnsResult,
  type BasePath,
  DeleteResult,
  DropColumnsResult,
  FunctionErrors,
  FunctionErrorsOptions,
  FunctionProvenance,
  FunctionProvenanceOptions,
  FunctionQuarantineOptions,
  IndexBuildProgressInfo,
  IndexConfig,
  IndexStatistics,
  JobFailureInfo,
  RecordBatchIterator as NativeBatchIterator,
  BranchContents as NativeBranchContents,
  Branches as NativeBranches,
  DeltaRef as NativeDeltaRef,
  StagedWrite as NativeStagedWrite,
  TableDelta as NativeTableDelta,
  TableDeltaTransaction as NativeTableDeltaTransaction,
  OptimizeStats,
  RTEStats,
  RefreshColumnOptions,
  RefreshColumnResult,
  RefreshMaterializedViewResult,
  TableStatistics,
  TagContents,
  Tags,
  UpdateFieldMetadataResult,
  UpdateResult,
  Table as _NativeTable,
} from "./native";

/**
 * Copies accessor properties from a napi-rs class prototype onto an instance
 * as own enumerable properties, reusing the same getters and setters. napi-rs
 * exposes class fields as prototype accessors, which are invisible to
 * `Object.keys`, object spread and `JSON.stringify`; promoting them to own
 * properties keeps the class (and `instanceof`) intact while making returned
 * values serializable.
 */
function exposeOwnAccessors<T extends object>(instance: T, keys: string[]): T {
  const proto = Object.getPrototypeOf(instance);
  for (const key of keys) {
    if (Object.prototype.hasOwnProperty.call(instance, key)) continue;
    const desc = Object.getOwnPropertyDescriptor(proto, key);
    if (
      desc !== undefined &&
      (desc.get !== undefined || desc.set !== undefined)
    ) {
      Object.defineProperty(instance, key, {
        get: desc.get,
        set: desc.set,
        enumerable: true,
        configurable: true,
      });
    }
  }
  return instance;
}

// `Tags` is a native napi-rs class returned directly from `Table.tags()`.
// Patch its prototype once per process (guarding against repeated SDK loads
// such as dual ESM/CJS or `jest.isolateModules`) and re-install error
// translation so each load wraps the single patched function instead of
// stacking wrappers across loads.
const TAGS_PATCHED = Symbol.for("lancedb.tagsPatched");

function patchTagsMethod<F extends (...args: never[]) => unknown>(
  current: F,
  wrap: (nativeFn: F) => F,
): F | undefined {
  const raw = originalNative(current);
  if ((raw as unknown as Record<symbol, boolean>)[TAGS_PATCHED]) {
    return undefined;
  }
  const patched = wrap(raw);
  Object.defineProperty(patched, "name", { value: raw.name });
  Object.defineProperty(patched, TAGS_PATCHED, { value: true });
  return patched;
}

let patchedTags = false;

// Post-process `list()` results so each `TagContents` instance carries
// `version` and `manifestSize` as own enumerable properties.
const patchedTagsList = patchTagsMethod(
  Tags.prototype.list,
  (nativeTagsList) =>
    async function (this: Tags): Promise<Record<string, TagContents>> {
      const tags = await nativeTagsList.call(this);
      for (const contents of Object.values(tags)) {
        exposeOwnAccessors(contents, ["version", "manifestSize"]);
      }
      return tags;
    },
);
if (patchedTagsList !== undefined) {
  Tags.prototype.list = patchedTagsList;
  patchedTags = true;
}

// Validate tag versions before N-API can silently truncate or wrap them.
const patchedTagsCreate = patchTagsMethod(
  Tags.prototype.create,
  (nativeTagsCreate) =>
    async function (
      this: Tags,
      tag: string,
      version?: number | null,
    ): Promise<void> {
      // An omitted or null version tags the version this handle currently
      // shows; only a provided version needs validation.
      if (version !== undefined && version !== null) {
        validateNonNegativeInteger(version, "version");
      }
      return nativeTagsCreate.call(this, tag, version);
    },
);
if (patchedTagsCreate !== undefined) {
  Tags.prototype.create = patchedTagsCreate;
  patchedTags = true;
}

const patchedTagsUpdate = patchTagsMethod(
  Tags.prototype.update,
  (nativeTagsUpdate) =>
    async function (this: Tags, tag: string, version: number): Promise<void> {
      validateNonNegativeInteger(version, "version");
      return nativeTagsUpdate.call(this, tag, version);
    },
);
if (patchedTagsUpdate !== undefined) {
  Tags.prototype.update = patchedTagsUpdate;
  patchedTags = true;
}

if (patchedTags) {
  installLanceErrorTranslation({ Tags });
}

/**
 * Validates `numBuckets` for a bucket RTE write spec before it crosses
 * N-API: the native side requires an integer in [1, 1024].
 */
function validateNumBuckets(numBuckets: number | undefined): void {
  if (
    numBuckets !== undefined &&
    !(Number.isSafeInteger(numBuckets) && numBuckets >= 1 && numBuckets <= 1024)
  ) {
    throw new Error("numBuckets must be an integer between 1 and 1024");
  }
}
import {
  AutoQuery,
  FullTextQuery,
  Query,
  RecordBatchIterator,
  TakeQuery,
  VectorQuery,
  closeNativeBatches,
  createAutoQuery,
  createEmbeddingQuery,
  instanceOfFullTextQuery,
} from "./query";
import { sanitizeSchema, sanitizeType } from "./sanitize";
import { SnippetGenerator, type SnippetGeneratorOptions } from "./snippet";
import { QueryParameters, toParameterBuffer } from "./sql";
import { IntoSql, containsExtendedDate, toSQL } from "./util";
export type { BasePath } from "./native";
export { IndexConfig } from "./native";
export {
  TableShardStats,
  SsTableStats,
  RTEStats,
  MemtableStats,
} from "./native";

/**
 * Progress snapshot for a write operation, delivered to the `progress`
 * callback passed to {@link Table.add}.
 */
export interface WriteProgress {
  /** Number of rows written so far. */
  outputRows: number;
  /** Number of bytes written so far. */
  outputBytes: number;
  /**
   * Total rows expected, when the input source reports it.
   *
   * Always set on the final callback (the one with `done: true`), falling
   * back to the actual number of rows written when the source could not
   * report a row count up front.
   */
  totalRows?: number;
  /** Wall-clock seconds since the write started. */
  elapsedSeconds: number;
  /** Number of parallel write tasks currently in flight. */
  activeTasks: number;
  /** Total number of parallel write tasks (the write parallelism). */
  totalTasks: number;
  /** `true` for the final callback; `false` otherwise. */
  done: boolean;
}

/**
 * Options for adding data to a table.
 */
export interface AddDataOptions {
  /**
   * If "append" (the default) then the new data will be added to the table
   *
   * If "overwrite" then the new data will replace the existing data in the table.
   * Data without rows empties the table: `[]` keeps the table's schema, and an
   * Arrow table brings its own.
   */
  mode: "append" | "overwrite";

  /**
   * Optional callback invoked periodically with write progress.
   *
   * The callback is fired once per batch written and once more with
   * `done: true` when the write completes. Calls are dispatched
   * asynchronously to the JS event loop and never block the write — a slow
   * callback will queue events rather than back-pressure the writer.
   *
   * If a callback throws or returns a rejected promise, the error is logged
   * with `console.warn`. The write neither awaits the callback nor fails
   * because of it.
   *
   * @example
   * ```ts
   * await table.add(data, {
   *   progress: (p) => {
   *     console.log(`${p.outputRows}/${p.totalRows ?? "?"} rows`);
   *   },
   * });
   * ```
   */
  progress: (progress: WriteProgress) => void;

  /**
   * Whether blob URIs outside registered external bases may be written.
   *
   * Defaults to `false`. This option is supported only in LanceDB Embedded;
   * LanceDB Enterprise returns an error when it is enabled. An enabled write
   * stores the absolute URI reference without registering a base or copying
   * the external object into the database. The object must remain accessible
   * when the blob is read later.
   */
  allowExternalBlobOutsideBases?: boolean;

  /**
   * Override the remote retry budget for this call (0 to 255). Zero disables
   * retries, including multipart parts. Ambiguous commits are never replayed.
   * Ignored by LanceDB Embedded.
   */
  retries?: number;
}

export interface UpdateOptions {
  /**
   * A filter that limits the scope of the update.
   *
   * This should be an SQL filter expression.
   *
   * Only rows that satisfy the expression will be updated.
   *
   * For example, this could be 'my_col == 0' to replace all instances
   * of 0 in a column with some other default value.
   */
  where: string;
}

/** Settings for data-cache prewarm submissions and metadata previews. */
export interface PrewarmDataOptions {
  /** Lance field paths to warm; omitted or empty means every column. */
  columns?: string[];
  /** A single SQL predicate for conservative metadata pruning. */
  filter?: string;
  /** Typed positional or named filter values, sent separately from SQL. */
  parameters?: QueryParameters;
  /** Positive per-executor concurrency, at most 4294967295. */
  concurrency?: number;
}

/**
 * Per-invocation compaction settings. Values must be safe integers.
 * The TypeScript SDK does not expose Lance's `defer_index_remap` option.
 */
export interface CompactionOptions {
  /** Positive target rows per output fragment; also affects candidate selection. */
  targetRowsPerFragment?: number;
  /** Positive live-source-row budget across whole tasks; an oversized first task can produce no work. */
  maxSourceRows?: number;
  /** Scanner I/O read-ahead budget in bytes; zero disables byte-based I/O backpressure. */
  ioBufferSize?: number;
  /** Positive scanner batch size in rows. */
  batchSize?: number;
}

export interface OptimizeOptions {
  /**
   * Compaction settings for this invocation. Omitted remote values inherit table
   * tuning, then deployment/built-in defaults.
   * Remote tables require a server supporting these SQL options; settings do
   * not change table policy. This is not a runtime or total-memory limit.
   * @example
   * await tbl.optimize({ compactionOptions: {
   *   targetRowsPerFragment: 1000, maxSourceRows: 5000,
   *   ioBufferSize: 64 * 1024 * 1024, batchSize: 128,
   * } });
   */
  compactionOptions?: CompactionOptions;
  /**
   * Settings for the index step on LanceDB Embedded. Omit to update all
   * indexes with Lance's default merge policy. Compaction and cleanup still
   * apply to the whole table.
   * @example
   * await tbl.optimize({
   *   indexOptions: { indexNames: ["vector_idx"], numIndicesToMerge: 0 },
   * });
   */
  indexOptions?: OptimizeIndicesOptions;
  /**
   * If set then all versions older than the given date
   * be removed.  The current version will never be removed.
   * The default is 7 days
   * @example
   * // Delete all versions older than 1 day
   * const olderThan = new Date();
   * olderThan.setDate(olderThan.getDate() - 1));
   * tbl.optimize({cleanupOlderThan: olderThan});
   *
   * // Delete versions committed before this point. Versions created by the
   * // optimize call itself are newer than the cutoff and will be retained.
   * tbl.optimize({cleanupOlderThan: new Date()});
   */
  cleanupOlderThan: Date;
  /**
   * Because they may be part of an in-progress transaction, files newer than
   * 7 days old are not deleted by default. If you are sure that there are no
   * in-progress transactions, then you can set this to true to delete all
   * files older than `cleanupOlderThan`.
   *
   * **WARNING**: This should only be set to true if you can guarantee that
   * no other process is currently working on this dataset. Otherwise the
   * dataset could be put into a corrupted state.
   */
  deleteUnverified: boolean;
}

/**
 * How {@link Table#countRows} evaluates its filter.
 *
 * The options plan the filter the same way `Query.useScalarIndex` and
 * `Query.ignoredScalarIndices` plan a query's filter. The count is the same
 * either way.
 */
export interface CountRowsOptions {
  /** `false` evaluates the filter without scalar indexes. */
  useScalarIndex?: boolean;
  /**
   * Evaluate the filter without these scalar indexes. A name that is not an
   * index of the table is an error.
   */
  ignoredScalarIndices?: string[];
}

/** Settings for index maintenance on LanceDB Embedded. */
export interface OptimizeIndicesOptions {
  /** Positive safe integer limiting parallel workers for index builds. This is not a process-wide thread limit. */
  numThreads?: number;
  /** Number of recent segments to merge, from 0 to 4294967295. Zero requests a new delta segment. Omit to let Lance select how to merge segments. */
  numIndicesToMerge?: number;
  /** Allow IVF partition rebalancing with an explicit merge count. Defaults to false. */
  enablePartitionRebalancing?: boolean;
  /** Names of the indices to update. Omit to update all indices. */
  indexNames?: string[];
  /** Retrain vector indices on the current data. Defaults to false. */
  retrain?: boolean;
  /** Positive safe-integer row limit for packing fragments into build tasks. Unbounded by default. */
  maxRowsPerTask?: number;
  /** Positive safe-integer row limit for packing output segments. Unbounded by default. */
  maxRowsPerSegment?: number;
  /** Positive safe-integer physical row budget for merging at least two complete vector index segments, starting with the newest. Unset by default. */
  maxRowsToConsolidate?: number;
}

export interface Version {
  version: number;
  timestamp: Date;
  metadata: Record<string, string>;
}

/**
 * One endpoint of a table delta: a positive version number/bigint or a tag on
 * the table handle's current branch.
 *
 * Use a `bigint` when the version may exceed `Number.MAX_SAFE_INTEGER`.
 * Strings are always tags.
 */
export type DeltaVersion = number | bigint | string;

/** A committed transaction in a table delta range. */
export interface TableDeltaTransaction {
  /** The version the transaction was based on. Exact u64 value. */
  readVersion: bigint;
  uuid: string;
  operation: string;
  tag?: string;
  transactionProperties?: Record<string, string>;
}

/** The transaction behind one table version. */
export interface VersionTransaction {
  version: number;
  /** When the version was committed, as `listVersions()` reports it. */
  timestamp: Date;
  /** `undefined` when the version recorded no transaction. */
  transaction?: TableDeltaTransaction;
}

/**
 * A streaming table-delta reader.
 *
 * `schema()` is available before consuming the stream, including when the
 * range is empty. The stream yields Arrow record batches without
 * materializing the full result.
 *
 * A reader owns one native cursor. It is single-use:
 * `[Symbol.asyncIterator]()` returns the same iterator, concurrent pulls are
 * serialized, and `return()` releases the native stream on early drop.
 */
export interface TableDeltaReader
  extends AsyncIterable<RecordBatch>,
    AsyncIterator<RecordBatch> {
  schema(): Promise<Schema>;
}

/** Token produced by the tokenizer configured on a full-text search index. */
export interface FtsToken {
  /** Token text after tokenizer filters have been applied. */
  text: string;
  /** Token position used by full-text query matching. */
  position: number;
}

export type TokenizeTableOptions =
  | {
      /** FTS-indexed column whose tokenizer should be used. */
      column: string;
      indexName?: never;
    }
  | {
      /** Name of the FTS index whose tokenizer should be used. */
      indexName: string;
      column?: never;
    };

/**
 * Specification enabling the realtime engine (RTE), which routes
 * `mergeInsert` through Lance's MemWAL LSM-style write path.
 *
 * `specType` is `"bucket"`, `"identity"`, or `"unsharded"`. For `"bucket"`,
 * `column` and `numBuckets` are required; for `"identity"`, `column` is
 * required and must be a deterministic function of the unenforced primary
 * key (every row with a given primary key must always produce the same
 * `column` value, or upserts of that key can land in different shards and a
 * stale version can win).
 */
export interface RTEWriteSpec {
  /** One of `"bucket"`, `"identity"`, or `"unsharded"`. */
  specType: "bucket" | "identity" | "unsharded";
  /** Bucket and identity variants: the sharding column. */
  column?: string;
  /** Bucket variant: the number of buckets, in `[1, 1024]`. */
  numBuckets?: number;
  /**
   * Indexes the RTE keeps up to date. Omit for every index the table has,
   * including ones created later. Pass `[]` for none.
   */
  maintainedIndexes?: string[];
  /**
   * Default `ShardWriter` configuration recorded in the MemWAL index.
   * If the writer rejects `max_wal_flush_interval_ms`, omit the key for the
   * 100 ms default or set it to an integer string from `"1"` to `"60000"`.
   * The timer is required even when `durable_write` is false.
   */
  writerConfigDefaults?: Record<string, string>;
}

/** Exact immutable Function revision attached to a table output. */
export interface FunctionColumnVersionStatus {
  name: string;
  namespacePath: string[];
  objectId: string;
  location: string;
  version: string;
  manifestDigest: string;
}

/** Latest matching refresh Job projected for a Function output. */
export interface FunctionColumnLastRefreshJob {
  jobId: string;
  state: string;
  automatic?: boolean;
  completedAtMillis?: bigint;
  /** Structured failure details for a failed Job. */
  failure?: JobFailureInfo;
}

/** Automatic-refresh projection for a Function output. */
export interface FunctionColumnAutoRefreshStatus {
  enabled: boolean;
  intervalSeconds?: bigint;
  activeJobId?: string;
  state:
    | "disabled"
    | "running"
    | "queued"
    | "ready"
    | "up_to_date"
    | "waiting_interval"
    | "waiting_backoff"
    | "blocked"
    | "unobservable";
  failureStreak: number;
  effectiveCooldownMillis?: bigint;
  blockedReason?:
    | "table_has_mem_wal"
    | "inputs_not_settled"
    | "dependency_in_flight"
    | "table_capacity"
    | "cancelled"
    | "preparation_backoff"
    | "failure_threshold_reached"
    | "binding_revision_missing";
  nextRunAtMillis: bigint | null;
  nextRunAtReason?: string;
}

/** Exact four-way status of one Function output at one table version. */
export interface FunctionColumnStatus {
  column: string;
  bindingId: string;
  function: FunctionColumnVersionStatus;
  tableVersion: bigint;
  rows: bigint;
  fresh: bigint;
  stale: bigint;
  neverComputed: bigint;
  failed: bigint;
  lastRefreshJob?: FunctionColumnLastRefreshJob;
  /**
   * Newest failed refresh Job. This remains present when `lastRefreshJob`
   * is a later cancellation.
   */
  lastFailureJob?: FunctionColumnLastRefreshJob;
  autoRefresh: FunctionColumnAutoRefreshStatus;
}

/**
 * A Table is a collection of Records in a LanceDB Database.
 *
 * A Table object is expected to be long lived and reused for multiple operations.
 * Table objects will cache a certain amount of index data in memory.  This cache
 * will be freed when the Table is garbage collected.  To eagerly free the cache you
 * can call the `close` method.  Once the Table is closed, it cannot be used for any
 * further operations.
 *
 * Tables are created using the methods {@link Connection#createTable}
 * and {@link Connection#createEmptyTable}. Existing tables are opened
 * using {@link Connection#openTable}.
 *
 * Closing a table is optional.  It not closed, it will be closed when it is garbage
 * collected.
 *
 * @hideconstructor
 */
export abstract class Table {
  [Symbol.for("nodejs.util.inspect.custom")](): string {
    return this.display();
  }
  /** Returns the name of the table */
  abstract get name(): string;

  /** Return true if the table has not been closed */
  abstract isOpen(): boolean;
  /**
   * Close the table, releasing any underlying resources.
   *
   * It is safe to call this method multiple times.
   *
   * Calls that are still running finish normally, and the resources are released
   * after the last of them. Any attempt to use the table after it is closed will
   * result in an error.
   */
  abstract close(): void;
  /** Return a brief description of the table */
  abstract display(): string;
  /** Get the schema of the table. */
  abstract schema(): Promise<Schema>;
  /**
   * Insert records into this Table.
   * @param {Data} data Records to be inserted into the Table
   * @returns {Promise<AddResult>} A promise that resolves to an object
   * containing the new version number of the table
   */
  abstract add(
    data: Data,
    options?: Partial<AddDataOptions>,
  ): Promise<AddResult>;

  /**
   * Start a staged append or overwrite on this writable table and branch.
   * Share the write ID with workers and commit once after their adds finish.
   * Enterprise requires a server with multipart write support.
   * @example
   * ```ts
   * const write = await table.beginWrite("append");
   * const worker = await workerTable.openWrite(write.id);
   * await worker.add([{ id: 42 }], { idempotencyKey: "task-1" });
   * const { version } = await write.commit();
   * ```
   */
  async beginWrite(
    _mode: AddDataOptions["mode"] = "append",
  ): Promise<StagedWrite> {
    throw new Error("Staged writes are unavailable for this table type");
  }

  /** Reopen a staged write on its original writable table and branch. */
  async openWrite(_writeId: string): Promise<StagedWrite> {
    throw new Error("Staged writes are unavailable for this table type");
  }

  /**
   * Update existing records in the table.
   *
   * Direct column values also accept 64-bit `bigint`, `Float32Array` with
   * finite elements, and the Arrow vectors that queries return for vector
   * and list columns. A vector of dates, times, timestamps, decimals, structs or
   * maps is rejected.
   *
   * @param opts.values The values to update. The keys are the column names and the values
   * are the values to set.
   * @returns {Promise<UpdateResult>} A promise that resolves to an object containing
   * the number of rows updated and the new version number
   * @example
   * ```ts
   * table.update({where:"x = 2", values:{"vector": [10, 10]}})
   * ```
   */
  abstract update(
    opts: {
      values:
        | Map<string, IntoSql | bigint | Float32Array | Vector>
        | Record<string, IntoSql | bigint | Float32Array | Vector>;
    } & Partial<UpdateOptions>,
  ): Promise<UpdateResult>;
  /**
   * Update existing records in the Table
   * @param opts.valuesSql The values to update. The keys are the column names and the values
   * are the values to set. The values are SQL expressions.
   * @returns {Promise<UpdateResult>} A promise that resolves to an object containing
   * the number of rows updated and the new version number
   * @example
   * ```ts
   * table.update({where:"x = 2", valuesSql:{"x": "x + 1"}})
   * ```
   */
  abstract update(
    opts: {
      valuesSql: Map<string, string> | Record<string, string>;
    } & Partial<UpdateOptions>,
  ): Promise<UpdateResult>;
  /**
   * Update existing records in the Table
   *
   * An update operation can be used to adjust existing values.  Use the
   * returned builder to specify which columns to update.  The new value
   * can be a literal value (e.g. replacing nulls with some default value)
   * or an expression applied to the old value (e.g. incrementing a value)
   *
   * An optional condition can be specified (e.g. "only update if the old
   * value is 0")
   *
   * Note: if your condition is something like "some_id_column == 7" and
   * you are updating many rows (with different ids) then you will get
   * better performance with a single [`merge_insert`] call instead of
   * repeatedly calling this method.
   * @param {Map<string, string> | Record<string, string>} updates - the
   * columns to update
   * @returns {Promise<UpdateResult>} A promise that resolves to an object
   * containing the number of rows updated and the new version number
   *
   * Keys in the map should specify the name of the column to update.
   * Values in the map provide the new value of the column.  These can
   * be SQL literal strings (e.g. "7" or "'foo'") or they can be expressions
   * based on the row being updated (e.g. "my_col + 1")
   * @param {Partial<UpdateOptions>} options - additional options to control
   * the update behavior
   */
  abstract update(
    updates: Map<string, string> | Record<string, string>,
    options?: Partial<UpdateOptions>,
  ): Promise<UpdateResult>;

  /**
   * Count the total number of rows in the dataset.
   *
   * On a namespace connection with QueryTable pushdown, the count runs
   * on the namespace server: it uses the scalar `count_table_rows`
   * operation on the selected snapshot, falling back to a bounded
   * QueryTable count projecting only the narrowest fixed-width scalar
   * column (at most 32 bytes) when the server does not implement the
   * scalar operation, so the fallback response does not scale with
   * payload width. When the schema has no eligible bounded column
   * (for example only a binary payload or an embedding vector), the
   * fallback projects the `_rowid` system column instead, whose
   * fixed 8-byte width is independent of user column types, so the
   * count still succeeds without transferring payloads.
   * Authorization failures never fall back: they propagate.
   *
   * `options` control whether the filter uses scalar indexes, as
   * `Query.useScalarIndex` and `Query.ignoredScalarIndices` do for a query. A count
   * with `useScalarIndex: false` or a non-empty `ignoredScalarIndices` runs
   * locally rather than on a namespace server. Enterprise
   * tables send them with the request; a LanceDB Enterprise server that does
   * not support them ignores them and uses every eligible scalar index.
   * @example
   * ```ts
   * const count = await table.countRows("ts < 1700000000", {
   *   useScalarIndex: false,
   * });
   * ```
   */
  abstract countRows(
    filter?: string,
    options?: CountRowsOptions,
  ): Promise<number>;
  /**
   * Delete the rows that satisfy the predicate.
   * @returns {Promise<DeleteResult>} A promise that resolves to an object
   * containing the new version number of the table
   */
  abstract delete(predicate: string): Promise<DeleteResult>;
  /**
   * Create an index to speed up queries.
   *
   * Indices can be created on vector columns or scalar columns.
   * Indices on vector columns will speed up vector searches.
   * Indices on scalar columns will speed up filtering (in both
   * vector and non-vector searches)
   *
   * The index name defaults to `${column}_idx`. Set {@link IndexOptions.name}
   * to use a custom name.
   * See {@link IndexOptions.name} for legacy-name cleanup guidance.
   *
   * Set {@link IndexOptions.existOk} to keep an existing index with the same
   * name instead of replacing it. A skipped creation does not rebuild the index
   * or add a table version.
   *
   * On LanceDB Embedded tables the index is built before the returned promise
   * resolves. On LanceDB Enterprise tables it resolves once the build is
   * scheduled. Until the build finishes, a vector index may be missing from
   * {@link Table.listIndices}, a scalar or FTS index may be listed with 0
   * indexed rows, and queries won't use the index. To wait until the index is
   * ready, set {@link IndexOptions.waitTimeoutSeconds}, call
   * {@link Table.waitForIndex}, or use {@link Table.createIndexAsync} and wait
   * on its job when the server returned a job ID.
   *
   * `waitTimeoutSeconds` waits for the submitted build when the server returns
   * a job ID. On older servers that don't return one, it falls back to polling
   * the index by name. {@link Table.waitForIndex} always waits by name. When
   * replacing an existing index, those name-based waits may return before the
   * new build finishes because the old index can still match.
   * `createIndexAsync` can track a specific build only when the server returned
   * a job ID; otherwise it returns an already-complete job and callers must
   * use {@link Table.waitForIndex} for that build.
   *
   * @example
   * // If the column has a vector (fixed size list) data type then
   * // an IvfPq vector index will be created. A multivector column gets one
   * // with cosine distance, and a binary (uint8) vector column gets an
   * // IvfFlat index with hamming distance.
   * const table = await conn.openTable("my_table");
   * await table.createIndex("vector");
   * @example
   * // For advanced control over vector index creation you can specify
   * // the index type and options.
   * const table = await conn.openTable("my_table");
   * await table.createIndex("vector", {
   *   config: lancedb.Index.ivfPq({
   *     numPartitions: 128,
   *     numSubVectors: 16,
   *   }),
   * });
   * @example
   * // Or size the partitions by row count instead of choosing how many.
   * await table.createIndex("vector", {
   *   config: lancedb.Index.ivfPq({ targetPartitionSize: 4096 }),
   * });
   * @example
   * // Or create a Scalar index
   * await table.createIndex("my_float_col");
   */
  abstract createIndex(
    column: string,
    options?: Partial<IndexOptions>,
  ): Promise<void>;

  /**
   * Create an index, returning a handle to the indexing job.
   *
   * The job may already be complete when returned; callers must not assume
   * the index exists until {@link Job.wait} resolves.
   *
   * In LanceDB Enterprise, the returned job tracks this submission only if the
   * server returns a job ID. If it does not, the job is already complete and
   * does not wait for the background build; use {@link Table.waitForIndex} and
   * account for the replacement caveat described in {@link Table.createIndex}.
   * The same applies when {@link IndexOptions.existOk} skips the creation: the
   * returned job is complete and does not wait for an existing build.
   */
  abstract createIndexAsync(
    column: string,
    options?: Partial<IndexOptions>,
  ): Promise<Job>;

  /**
   * Drop an index from the table.
   *
   * @param name The name of the index.
   *
   * This does not delete the index from disk, it just removes it from the table.
   * To delete the index, run {@link Table#optimize} after dropping the index.
   *
   * Use {@link Table.listIndices} to find the names of the indices.
   */
  abstract dropIndex(name: string): Promise<void>;

  /**
   * Prewarm an index in the table.
   *
   * @param name The name of the index.
   *
   * This will load the index into memory.  This may reduce the cold-start time for
   * future queries.  If the index does not fit in the cache then this call may be
   * wasteful.
   */
  abstract prewarmIndex(name: string): Promise<void>;

  /**
   * Prewarm one or more columns of data in the table.
   *
   * This will load the column data into the page cache so that future queries that
   * read those columns avoid the initial cold-start latency.  This call initiates
   * prewarming and returns once the request is accepted; the warming itself may
   * continue in the background. Submission uses SQL PREWARM and needs Flight
   * SQL connectivity. Use {@link prewarmDataAsync} to retain the job handle.
   *
   * Prewarming is generally useful for columns used in filters or projections.
   * Large columns (e.g. high-dimensional vectors or binary data) may not be
   * practical to prewarm.
   *
   * This feature is currently only supported in LanceDB Enterprise.
   *
   * @param options Columns, a metadata-pruning filter, and per-executor concurrency.
   * Omitted or empty columns warm every column.
   *
   * @example
   * await table.prewarmData({
   *   columns: ["payload"], filter: "quality > 0.7", concurrency: 4,
   * });
   */
  abstract prewarmData(options?: PrewarmDataOptions): Promise<void>;

  /**
   * Submit data prewarm using the columns-array form and return after acceptance.
   * @param columns Columns to warm; omitted or empty means every column.
   */
  abstract prewarmData(columns?: string[]): Promise<void>;

  /**
   * Submit data prewarm through SQL and return its durable warming-job handle.
   *
   * The table handle supplies the branch and namespace. Requires a compatible
   * SQL PREWARM server and Flight SQL connectivity. Standard authorization
   * requires table Select and database/namespace Usage. Status/wait use generic
   * HTTP job APIs; events and cancellation retain their own privileges.
   * No REST fallback or option-dropping retry is performed. Historical-version
   * handles are unsupported; call `checkoutLatest()` first.
   *
   * Submission returns after acceptance. Use `job.wait()` for completion, or
   * save `job.id` and reopen it with `db.openJob(id)`. A timeout does not cancel
   * the job. After `job.refresh()`, `job.spec.table_version` is the pinned version.
   *
   * @example
   * const job = await table.prewarmDataAsync({
   *   columns: ["video"], filter: "quality > $minimum",
   *   parameters: { minimum: 0.7 }, concurrency: 4,
   * });
   * await job.wait();
   */
  abstract prewarmDataAsync(
    options?: PrewarmDataOptions,
  ): Promise<Job<PrewarmDataResult>>;

  /**
   * Preview prewarm with the same options as {@link prewarmDataAsync}, without
   * submitting a warming job. Requires LanceDB Enterprise with structured SQL
   * previews, table Select and database/namespace Usage. Reads metadata and
   * returns the source version, readable plan, and conservative pruning summary.
   * A later submission plans its own snapshot. Historical and Embedded handles
   * are unsupported. Unknown measurements remain null.
   * Custom table implementations can override this method; its default rejects
   * with an unsupported-operation error.
   *
   * @example
   * const plan = await table.explainPrewarmData({
   *   columns: ["video"], filter: "quality > $minimum", parameters: {minimum: 0.7},
   * });
   * console.log(plan.pruning.selectedFragments);
   */
  async explainPrewarmData(
    _options?: PrewarmDataOptions,
  ): Promise<PrewarmDataPlan> {
    throw new Error(
      "data prewarm previews are not supported by this table implementation",
    );
  }

  /**
   * Waits for asynchronous indexing to complete on the table.
   *
   * @param indexNames The name of the indices to wait for
   * @param timeoutSeconds The number of seconds to wait before timing out
   *
   * This will raise an error if the indices are not created and fully indexed within the timeout.
   */
  abstract waitForIndex(
    indexNames: string[],
    timeoutSeconds: number,
  ): Promise<void>;

  /**
   * Create a {@link Query} Builder.
   *
   * Queries allow you to search your existing data.  By default the query will
   * return all the data in the table.  The builder
   * returned by this method can be used to control the query using filtering,
   * vector similarity, sorting, and more. Use {@link Query#scanInOrder} to
   * require manifest order.
   *
   * Note: By default, all columns are returned.  For best performance, you should
   * only fetch the columns you need.
   *
   * When appropriate, various indices and statistics based pruning will be used to
   * accelerate the query.
   * @example
   * // SQL-style filtering
   * //
   * // This query will return up to 1000 rows whose value in the `id` column
   * // is greater than 5. LanceDb supports a broad set of filtering functions.
   * for await (const batch of table
   *   .query()
   *   .where("id > 1")
   *   .select(["id"])
   *   .limit(20)) {
   *   console.log(batch);
   * }
   * @example
   * // Vector Similarity Search
   * //
   * // This example will find the 10 rows whose value in the "vector" column are
   * // closest to the query vector [1.0, 2.0, 3.0].  If an index has been created
   * // on the "vector" column then this will perform an ANN search.
   * //
   * // The `refineFactor` and `nprobes` methods are used to control the recall /
   * // latency tradeoff of the search.
   * for await (const batch of table
   *   .query()
   *   .where("id > 1")
   *   .select(["id"])
   *   .limit(20)) {
   *   console.log(batch);
   * }
   * @example
   * // Scan the full dataset
   * //
   * // This query will return everything in the table.
   * for await (const batch of table.query()) {
   *   console.log(batch);
   * }
   * @returns {Query} A builder that can be used to parameterize the query
   */
  abstract query(): Query;

  /**
   * Create a query that returns a subset of the rows in the table.
   *
   * By default, result order is unspecified. Set `preserveOrder: true` to
   * return found rows in input order, including repeated offsets. Missing
   * offsets are omitted. Ordered takes buffer the distinct matching rows
   * before returning results.
   *
   * @param offsets The offsets of the rows to return.
   * @param options Set `preserveOrder` to return rows in input order.
   * @returns A builder that can be used to parameterize the query.
   * @throws If an offset is not a non-negative safe integer.
   */
  abstract takeOffsets(
    offsets: number[],
    options?: { preserveOrder?: boolean },
  ): TakeQuery;

  /**
   * Create a query that returns a subset of the rows in the table.
   * @param rowIds The row ids of the rows to return.
   *
   * Row ids returned by `withRowId()` are `bigint`, so `bigint[]` is supported.
   * For convenience / backwards compatibility, `number[]` is also accepted (for
   * small row ids that fit in a safe integer).
   * @returns A builder that can be used to parameterize the query.
   */
  abstract takeRowIds(rowIds: readonly (bigint | number)[]): TakeQuery;

  /**
   * Blob v2 columns addressable by row ID, including struct-nested dotted paths.
   * Blobs inside lists are omitted because a row ID does not identify an element.
   */
  abstract blobColumns(): Promise<string[]>;

  /**
   * Register additional storage bases on the latest version of an Embedded table.
   * A URI string registers a non-root base with no name.
   *
   * @example
   * ```typescript
   * await table.addBases("s3://bucket/media/");
   * ```
   */
  async addBases(
    _bases: string | BasePath | (string | BasePath)[],
  ): Promise<void> {
    throw new Error(
      "Registering table bases is not supported on this table type",
    );
  }

  /**
   * List registered bases with their IDs in the current Embedded checkout.
   * Ordering is unspecified.
   *
   * @example
   * ```typescript
   * for (const base of await table.listBases()) {
   *   console.log(base.id, base.path);
   * }
   * ```
   */
  async listBases(): Promise<BasePath[]> {
    throw new Error("Listing table bases is not supported on this table type");
  }

  /**
   * Bytes for `column` at row IDs from {@link Query.withRowId}.
   *
   * Reads the table's current checkout. IDs from another version can fail after
   * compaction unless stable row ids are enabled. Results keep input order and
   * duplicates. Null blobs are `null`. Empty blobs are empty buffers.
   * One missing or deleted row ID rejects the entire batch, including on remote
   * tables; no partial results are returned.
   * Blobs inside lists cannot be fetched by row ID.
   *
   * Remote servers limit each request to 1024 row IDs and 64 MiB of blob bytes.
   * The client splits requests automatically and reads an individual larger
   * blob through the Range route. This method still materializes all bytes in
   * memory; use {@link Table.fetchBlobFiles} for large values.
   */
  abstract fetchBlobs(
    column: string,
    rowIds: readonly (bigint | number)[],
    options?: BlobReadOptions,
  ): Promise<(Buffer | null)[]>;

  /**
   * Materializes row-specific byte ranges at the table's current checkout.
   * Preserves request order, duplicates, and nulls. Zero length returns an empty
   * buffer for a non-null blob. Invalid ranges or missing rows reject the entire
   * call. See {@link Table.fetchBlobs} for row-ID validity across versions.
   *
   * Remote tables use the batched endpoint when the server advertises support,
   * splitting at 1024 ranges and 64 MiB, including individual larger ranges.
   * Older servers use descriptor queries and BlobFile range reads. Both protocols
   * use one exact branch and version. Errors from an advertised endpoint propagate
   * without switching protocols. All output bytes occupy memory.
   *
   * @example
   * ```ts
   * const bytes = await table.fetchBlobRanges("image", [
   *   { rowId: 10n, offset: 0n, length: 1024n },
   * ]);
   * ```
   */
  abstract fetchBlobRanges(
    column: string,
    requests: readonly BlobRangeRequest[],
    options?: BlobReadOptions,
  ): Promise<(Buffer | null)[]>;

  /**
   * Opens lazy blob handles for `column` at the given row IDs using the
   * table's current checkout.
   *
   * Preserves input order, duplicates, and nulls. Use this for large payloads.
   * See {@link Table.fetchBlobs} for row-ID validity across versions.
   * One missing or deleted row ID rejects the entire batch, including on remote
   * tables; no partial handles are returned.
   *
   * For Enterprise snapshot verification, upgrade every serving node and
   * ensure gateways forward the version and snapshot identity headers.
   * During a rolling upgrade, missing or inconsistent echoes can cause an
   * open or a later read to fail instead of returning data from another snapshot.
   * Batch row IDs to amortize descriptor lookups on older servers.
   */
  abstract fetchBlobFiles(
    column: string,
    rowIds: readonly (bigint | number)[],
    options?: BlobReadOptions,
  ): Promise<(BlobFile | null)[]>;

  /**
   * Opens lazy blob handles for `column` by zero-based row position among the
   * rows visible in the table's current checkout.
   *
   * Handles follow the order of `offsets`, and a repeated offset gets its own
   * handle with its own cursor. A null blob returns `null`. An empty blob
   * returns a handle whose `size()` is `0n`. One invalid or out-of-range offset
   * rejects the whole call. An empty array returns `[]`.
   *
   * Offsets count live rows, so their meaning can change after deletions or
   * compaction. Returned handles stay bound to the version selected when they
   * were opened, which must remain available until reads finish.
   *
   * LanceDB Embedded supports Blob v1 and v2. LanceDB Enterprise requires
   * Blob v2 on a native table and a gateway that verifies query snapshots.
   * Realtime/MemWAL tables are not supported. When Enterprise direct Blob reads
   * are enabled, eligible ranges at or above the client's threshold can use
   * them. The client threshold defaults to 32 MiB.
   *
   * @throws If an offset is not a non-negative safe integer, or is out of range.
   * @example
   * ```ts
   * for (const video of await table.takeBlobFiles("video", [5, 1, 5])) {
   *   if (video) {
   *     const header = await video.read(4096n);
   *     await video.close();
   *   }
   * }
   * ```
   */
  async takeBlobFiles(
    _column: string,
    _offsets: readonly number[],
    _options?: BlobReadOptions,
  ): Promise<(BlobFile | null)[]> {
    throw new Error("takeBlobFiles is not supported on this table type");
  }

  /**
   * Opens a lazy handle from a source-bearing SQL `blob_descriptor` result.
   *
   * The descriptor's source pins the table version, branch, column and row
   * identity, so opening does not change this table's checkout. Null
   * descriptors return `null`. Payload bytes load only when the returned
   * handle is read. Pass {@link BlobReadOptions.signal} to cancel the open.
   *
   * @example
   * ```ts
   * const rows = await table
   *   .query()
   *   .select({ video: "blob_descriptor(video)" })
   *   .toArray();
   * const handle = await table.openBlobFile(rows[0].video);
   * if (handle) {
   *   const header = await handle.readRange(0n, 16n);
   *   await handle.close();
   * }
   * ```
   */
  async openBlobFile(
    _descriptor: BlobDescriptor | null,
    _options?: BlobReadOptions,
  ): Promise<BlobFile | null> {
    throw new Error("openBlobFile is not supported on this table type");
  }

  /**
   * Opens source-bearing descriptors in iteration order, preserving nulls.
   * Handles open lazily as the iterable advances. Close each non-null handle
   * after use.
   */
  async *openBlobFiles(
    descriptors: Iterable<BlobDescriptor | null>,
    options?: BlobReadOptions,
  ): AsyncGenerator<BlobFile | null> {
    for (const descriptor of descriptors) {
      yield await this.openBlobFile(descriptor, options);
    }
  }

  /**
   * Create a search query to find the nearest neighbors
   * of the given query
   * @param {string | IntoVector} query - the query, a vector or string
   * @param {string} queryType - the type of the query, "vector", "fts", "hybrid", or "auto"
   * @param {string | string[]} ftsColumns - the columns to search in for full text search
   *    for now, only one column can be searched at a time.
   *    When `query` is a {@link FullTextQuery}, these must match the query's own
   *    column(s), in the same order for a {@link MultiMatchQuery}, or a
   *    "Conflicting columns" error is thrown. Omit them to search the query's
   *    own columns.
   *
   * when "auto" is used, if the query is a string and an embedding function is defined, it will be treated as a vector query
   * if the query is a string and no embedding function is defined, it will be treated as a full text search query
   * when "hybrid" is used, `query` must be a string; an embedding function is used to embed `query` for vector search alongside full text search on `ftsColumns`
   */
  abstract search(
    query: string | IntoVector | MultiVector | FullTextQuery,
    queryType?: string,
    ftsColumns?: string | string[],
  ): VectorQuery | Query | AutoQuery;
  /**
   * Search the table with a given query vector.
   *
   * This is a convenience method for preparing a vector query. For a single
   * vector, it is the same thing as calling `nearestTo` on the builder
   * returned by `query`.
   *
   * The vector can come from a row that a query returned, such as
   * `row.vector`. A multivector row and an array of row vectors work too.
   * A multivector row that mixes vectors and nulls is refused.
   *
   * @see {@link Query#nearestTo} for more details.
   */
  abstract vectorSearch(vector: IntoVector | MultiVector): VectorQuery;
  /**
   * Add new columns with defined values.
   *
   * LanceDB Embedded computed-column declaration and refresh require a source
   * build with the `experimental-functions` Cargo feature. Published packages
   * disable it; LanceDB Enterprise operations remain available.
   *
   * The `{ computed }` form stores the expression rather than evaluating it
   * now: the column is committed with no values, and rows get them from
   * {@link Table#refreshColumn}. Declaring one therefore costs the same on a
   * large table as on an empty one.
   *
   * A refresh also recomputes the rows whose inputs changed since they were
   * computed, so a mutated input is reflected by the next refresh. While a
   * declaration reads a column, that column cannot be renamed, retyped or
   * dropped.
   *
   * In LanceDB Enterprise the expression is planned by the
   * server, and the refresh runs as a server job -- see
   * {@link Table#refreshColumnAsync}.
   * @param newColumnTransforms Either:
   *   - An array of objects with column names and SQL expressions to calculate values
   *   - A single Arrow Field defining one column with its data type (column will be initialized with null values)
   *   - An array of Arrow Fields defining columns with their data types (columns will be initialized with null values)
   *   - An Arrow Schema defining columns with their data types (columns will be initialized with null values)
   *   - An Arrow Table containing only new columns, with one value per live row
   *     in storage scan order (LanceDB Embedded only). Keep the table unchanged
   *     between computing the values and adding them.
   *   - `{ computed }`, declaring columns defined by a SQL expression whose type and inputs are derived from it;
   *     with `outputGroup: true` they form one output group, such as the fields of one
   *     struct-returning call, and refreshing any of them fills all of them in one commit
   *     (LanceDB Embedded with `experimental-functions` only; Enterprise does not support it yet)
   * @returns {Promise<AddColumnsResult>} A promise that resolves to an object
   * containing the new version number of the table after adding the columns.
   * @example
   * ```ts
   * // Given two live rows, attach their precomputed scores:
   * await table.addColumns(arrow.tableFromArrays({ score: new Float32Array([0.7, 0.9]) }));
   * await table.addColumns({ computed: [{ name: "doubled", valueSql: "x * 2" }] });
   * const { rowsFilled } = await table.refreshColumn("doubled");
   * ```
   */
  abstract addColumns(
    newColumnTransforms:
      | AddColumnsSql[]
      | FieldLike
      | FieldLike[]
      | SchemaLike
      | TableLike
      | { computed: AddColumnsSql[]; outputGroup?: boolean },
  ): Promise<AddColumnsResult>;

  /**
   * Fill the rows of a computed column that hold no value yet.
   * Local refresh requires a source build with `experimental-functions`.
   *
   * Rows appended since the last refresh are filled by the next one, and
   * rows whose inputs changed since they were computed are recomputed;
   * everything else is left as it is. LanceDB Embedded only: in LanceDB
   * Enterprise a refresh runs as a server job, through {@link Table#refreshColumnAsync}.
   * @param {string} column The name of the computed column to fill.
   * @param {RefreshColumnOptions} options Refresh options, all LanceDB
   * Enterprise only; see {@link Table#refreshColumnAsync}.
   * @returns {Promise<RefreshColumnResult>} A promise that resolves to the
   * number of rows filled and the new version number of the table.
   */
  abstract refreshColumn(
    column: string,
    options?: RefreshColumnOptions,
  ): Promise<RefreshColumnResult>;

  /**
   * Like {@link Table#refreshColumn}, but returns a handle to the refresh
   * job instead of blocking until it completes.
   * LanceDB Embedded refresh requires a source build with
   * `experimental-functions`. LanceDB Enterprise jobs do not require this
   * feature.
   *
   * The job may already be complete when returned; callers must not assume
   * the column is filled until {@link Job.wait} resolves. Invalid input --
   * an unknown column, or one that is not computed -- rejects here rather
   * than failing the job. In LanceDB Embedded the job runs in-process; in
   * LanceDB Enterprise it is the server's backfill job.
   * @param {string} column The name of the computed column to fill.
   * @param {RefreshColumnOptions} options Refresh options, mirroring the SQL
   * `REFRESH COLUMN ... WHERE ... WITH (...)` form: `where` narrows the rows,
   * `errorPolicy`, `maxFailedFraction`, `maxFailedRows`, `rowTimeoutSeconds`
   * and `initTimeoutSeconds` govern failing rows. `batchSize`, `gpuClass`,
   * `maxConcurrency`, `totalCpuMillis`, `totalMemoryBytes`, `supervisorResources`,
   * `planningWorkers` and `maxExecutorProcessesPerWorker` size registered
   * Function refreshes. `retryPolicy` overrides user-code retries only when
   * repeating partial work is safe; set `maxAttempts: 1` to disable retries.
   * `errorClassification` replaces the version's retry eligibility rules for
   * this refresh. Use it with platform-managed retries. It is mutually
   * exclusive with `retryPolicy`.
   * `maxConcurrency` overrides the registered default for this logical
   * execution only and is a positive integer; it is not an account-wide
   * quota. `totalCpuMillis`, `totalMemoryBytes`, and `totalGpuCount` override
   * their corresponding execution-wide resource limits independently. Unset
   * values inherit column defaults, then Function defaults, then deployment
   * defaults. A zero GPU limit is valid for CPU-only Functions.
   * `supervisorResources` and `planningWorkers.resources` are per-pod sizes.
   * `numWorkers` applies only to expression columns.
   * `publicationIntervalRows` opts into publishing completed Function split
   * ranges once their accumulated unpublished rows reach the threshold.
   * It must be a positive safe integer and requires non-Blob Function outputs.
   * Omit it for whole-fragment publication. Publications can exceed the
   * threshold, and remaining rows publish at completion.
   * @example
   * ```ts
   * const job = await table.refreshColumnAsync("embedding", {
   *   where: "published_at > '2026-01-01'",
   *   totalCpuMillis: 8000,
   *   totalMemoryBytes: 16 * 1024 ** 3,
   *   maxConcurrency: 4,
   *   publicationIntervalRows: 10000,
   *   errorPolicy: "skip",
   *   maxFailedFraction: 0.01,
   *   rowTimeoutSeconds: 30,
   * });
   * await job.wait();
   * console.log(await job.status()); // "finished"
   * ```
   */
  abstract refreshColumnAsync(
    column: string,
    options?: RefreshColumnOptions,
  ): Promise<Job>;

  /**
   * Resume a failed Function refresh on this table's current branch.
   * Requires a LanceDB Enterprise server that supports job recovery.
   * The server can reject the request if replay would be unsafe.
   *
   * @returns The successor job. Call its `wait()` method for the refresh result.
   * @example
   * ```ts
   * const job = await table.resumeRefresh(failedJobId);
   * const result = await job.wait();
   * ```
   */
  async resumeRefresh(_jobId: string): Promise<Job<RefreshColumnJobResult>> {
    throw new Error("resuming a Function refresh requires LanceDB Enterprise");
  }

  /**
   * List the per-row errors recorded by Function refreshes on this table.
   *
   * On LanceDB Enterprise with workflow version 1 or later, the default
   * lists current failures. Set `history: true` to include retained attempts
   * for repaired rows. Older deployments keep their existing default listing.
   * Reading errors requires table read access because messages can include the
   * input that failed. `errorGroups` describes the returned records.
   *
   * @example
   * ```ts
   * const errors = await table.functionErrors({ column: "embedding" });
   * console.log(errors.records, errors.errorGroups);
   * ```
   */
  abstract functionErrors(
    options?: FunctionErrorsOptions,
  ): Promise<FunctionErrors>;

  /**
   * Read current failing inputs, one result per error record.
   * Requires a complete LanceDB Enterprise workflow version 1 listing with
   * row identities. Throws if a failed row is no longer addressable in the
   * table's read snapshot. For materialized views, see the source identities
   * on each error record returned by {@link Table#functionErrors}.
   */
  async functionErrorRows(
    options?: FunctionErrorRowsOptions,
  ): Promise<FunctionFailedRow[]> {
    const { columns, column, jobId, limit } = options ?? {};
    const errors = await this.functionErrors({ column, jobId, limit });
    return readFailedRows(this, errors, columns);
  }

  /**
   * Start a job to retry exactly the current failures of one Function column.
   * Filters apply on the server. Quarantined rows are excluded by default.
   * Requires LanceDB Enterprise Function failure workflow version 1 or later.
   */
  async retryFailed(
    _column: string,
    _options?: RetryFailedOptions,
  ): Promise<Job<RefreshColumnJobResult>> {
    throw new Error("retryFailed is not supported on this table type");
  }

  /**
   * Start an upgrade to an existing immutable Function version and choose
   * which rows to recompute. New and changed inputs use the new version.
   * Requires LanceDB Enterprise Function failure workflow version 1 or later.
   */
  async upgradeColumn(
    _column: string,
    _options: UpgradeColumnOptions,
  ): Promise<Job<RefreshColumnJobResult>> {
    throw new Error("upgradeColumn is not supported on this table type");
  }

  /**
   * Quarantine current failures and return the number of affected rows.
   * Set `quarantined: false` to release them for future refreshes.
   * Requires LanceDB Enterprise Function failure workflow version 1 or later.
   */
  async quarantineFailed(
    _column: string,
    _options?: FunctionQuarantineOptions,
  ): Promise<number> {
    throw new Error("quarantineFailed is not supported on this table type");
  }

  /**
   * Look up stored Function values in LanceDB Enterprise by stable row ID.
   * For example, use `table.functionProvenance("embedding", { rowIds: [7n] })`.
   * Omitting IDs selects all live rows. Requests over 100,000 rows fail.
   */
  async functionProvenance(
    _column: string,
    _options?: FunctionProvenanceOptions,
  ): Promise<FunctionProvenance> {
    throw new Error("functionProvenance is not supported on this table type");
  }

  /**
   * Return exact freshness status for Function-backed output columns.
   *
   * All results describe one server table version. Omit `column` for every
   * Function output. Rows already failed remain visible and do not prevent
   * `waitFresh` from completing. A handle pinned to an exact version requests
   * that version; a latest handle retains normal read-freshness behavior.
   */
  abstract functionColumnStatuses(
    column?: string,
  ): Promise<FunctionColumnStatus[]>;

  /** Return exact freshness status for one Function-backed output column. */
  abstract functionColumnStatus(column: string): Promise<FunctionColumnStatus>;

  /**
   * Poll until no stale or never-computed rows remain.
   *
   * Only HTTP 503 with the exact finalization-pending error code is retried;
   * every other error propagates. Failed rows do not block completion.
   */
  abstract waitFresh(
    column: string,
    timeoutSeconds?: number,
  ): Promise<FunctionColumnStatus>;

  /**
   * Recompute this table's contents from its materialized-view definition.
   *
   * Plumbing for {@link MaterializedView.refresh}, which is the way to call
   * it: rejects tables that carry no view definition.
   * @ignore
   */
  abstract refreshMaterializedView(
    sourceVersion?: number,
    full?: boolean,
    totalCpuMillis?: number,
    totalMemoryBytes?: number,
    totalGpuCount?: number,
    gpuClass?: string,
    gpuCount?: number,
  ): Promise<RefreshMaterializedViewResult>;

  /** @ignore */
  abstract materializedViewDefinition(): Promise<string>;

  /**
   * Alter the name or nullability of columns.
   *
   * Local tables reject renaming source or vector columns referenced by
   * `embedding_functions` schema metadata, preserving the embedding binding.
   * @param {ColumnAlteration[]} columnAlterations One or more alterations to
   * apply to columns.
   * @returns {Promise<AlterColumnsResult>} A promise that resolves to an object
   * containing the new version number of the table after altering the columns.
   */
  abstract alterColumns(
    columnAlterations: ColumnAlteration[],
  ): Promise<AlterColumnsResult>;

  /**
   * Update per-field (column) metadata.
   *
   * The following keys are treated specially, by convention, and should be
   * used when appropriate:
   *
   * - `lancedb:description`: for a human-readable description of a field.
   * - `lancedb:tag:<name>`: for a user-defined key-value tag, where the suffix
   *   names the tag category; e.g. `lancedb:tag:model: "clip"`.
   * - `lancedb:status`: for status options (`production`, `candidate`,
   *   `deprecated`, `archived`) to designate the current life cycle state of
   *   this column.
   * @param {FieldMetadataUpdate[]} updates One or more per-field updates. Each
   * update's metadata is merged into the field's existing metadata by default;
   * a value of `null` deletes that key, and `replace: true` swaps the whole map.
   * @returns {Promise<UpdateFieldMetadataResult>} resolves to the new table version.
   */
  abstract updateFieldMetadata(
    updates: FieldMetadataUpdate[],
  ): Promise<UpdateFieldMetadataResult>;

  /**
   * Drop one or more columns from the dataset
   *
   * This is a metadata-only operation and does not remove the data from the
   * underlying storage. In order to remove the data, you must subsequently
   * call ``compact_files`` to rewrite the data without the removed columns and
   * then call ``cleanup_files`` to remove the old files.
   *
   * Local tables reject dropping source or vector columns referenced by
   * `embedding_functions` schema metadata, preserving the embedding binding.
   * @param {string[]} columnNames The names of the columns to drop. These can
   * be nested column references (e.g. "a.b.c") or top-level column names
   * (e.g. "a").
   * @returns {Promise<DropColumnsResult>} A promise that resolves to an object
   * containing the new version number of the table after dropping the columns.
   */
  abstract dropColumns(columnNames: string[]): Promise<DropColumnsResult>;
  /**
   * Set the unenforced primary key for this table to a single column.
   *
   * "Unenforced" means LanceDB does not check uniqueness on writes; the
   * column is recorded in the schema as the primary key for use by features
   * such as `merge_insert`. Only single-column primary keys are supported,
   * and the key cannot be changed once set.
   * @param {string | string[]} columns The primary key column. A one-element
   * array is also accepted; passing more than one column is rejected.
   * @returns {Promise<void>}
   */
  abstract setUnenforcedPrimaryKey(columns: string | string[]): Promise<void>;
  /**
   * Install an {@link RTEWriteSpec} on this table, selecting Lance's MemWAL
   * LSM-style write path for future `mergeInsert` calls.
   *
   * `RTEWriteSpec` chooses one of three sharding strategies via `specType`:
   *
   * - `"bucket"` — hash-bucket writes by the single-column unenforced primary
   *   key (`column` and `numBuckets` required).
   * - `"identity"` — shard by the raw value of a scalar `column`.
   * - `"unsharded"` — route every write to a single shard.
   *
   * All variants require the table to have an unenforced primary key
   * ({@link Table#setUnenforcedPrimaryKey}); bucket sharding additionally
   * requires it to be the single column being bucketed.
   *
   * Omitting `maintainedIndexes` maintains every index the table has,
   * including ones created later, and skips a kind the RTE cannot maintain.
   * Naming them pins an exact set, and a still-building index is rejected
   * rather than quietly omitted.
   * @param {RTEWriteSpec} spec The sharding spec to install.
   * @returns {Promise<void>}
   * @example
   * ```ts
   * await table.setUnenforcedPrimaryKey("id");
   * await table.enableRTE({
   *   specType: "bucket",
   *   column: "id",
   *   numBuckets: 16,
   *   maintainedIndexes: ["id_idx"],
   * });
   * ```
   */
  abstract enableRTE(spec: RTEWriteSpec): Promise<void>;
  /**
   * Remove the {@link RTEWriteSpec} from this table, reverting to the standard
   * `mergeInsert` write path.
   *
   * Errors if no spec is currently set.
   * @returns {Promise<void>}
   */
  abstract disableRTE(): Promise<void>;
  /**
   * Read the {@link RTEWriteSpec} currently installed on this table.
   *
   * Resolves to `undefined` when the RTE write path is not enabled (no
   * spec has been set, or it was removed with {@link Table#disableRTE}).
   * The spec is the one installed, including its maintained-index selection:
   * an absent `maintainedIndexes` for every index the table has, an empty
   * array for none.
   * @returns {Promise<RTEWriteSpec | undefined>}
   */
  abstract getRTESpec(): Promise<RTEWriteSpec | undefined>;
  /**
   * Read the stored overrides for a remote Enterprise table.
   *
   * Overrides configure background behavior such as automatic compaction,
   * cleanup, and reindex execution. Keys use the server's snake_case names.
   * Returns an empty object when no overrides are set. Local tables are unsupported.
   * Custom table implementations inherit a default rejection unless they override
   * this method.
   */
  async getTableOverrides(): Promise<Record<string, unknown>> {
    throw new Error("getTableOverrides is not supported on this table type");
  }

  /**
   * Recursively merge overrides into a remote Enterprise table's stored overrides.
   *
   * Fetches the current overrides, merges nested objects locally, then sends the
   * complete replacement using REST PUT. Other values replace existing values;
   * unrelated fields from the read snapshot are preserved. This read-modify-write
   * is not atomic: concurrent edits can be overwritten, even to unrelated fields.
   * Coordinate writers when concurrent edits must be preserved. An empty update
   * only reads and returns the current overrides.
   *
   * Unlike this SDK method, CLI `set` and REST PUT replace the overrides object
   * without merging. Use {@link Table.resetTableOverrides} to clear all overrides.
   * Local tables and custom table implementations without override support reject
   * this operation.
   *
   * @example
   * ```ts
   * await table.updateTableOverrides({
   *   job_types: { compaction: { enabled: false } },
   * });
   * ```
   */
  async updateTableOverrides(
    // biome-ignore lint/correctness/noUnusedVariables: retain the public parameter name in generated docs
    overrides: Record<string, unknown>,
  ): Promise<Record<string, unknown>> {
    throw new Error("updateTableOverrides is not supported on this table type");
  }

  /**
   * Clear a remote Enterprise table's overrides and return an empty object.
   * Local tables and custom table implementations without override support reject
   * this operation.
   */
  async resetTableOverrides(): Promise<Record<string, unknown>> {
    throw new Error("resetTableOverrides is not supported on this table type");
  }
  /**
   * Drain and close any cached RTE shard writers held for this table.
   *
   * When an {@link RTEWriteSpec} is installed, `mergeInsert` opens RTE
   * shard writers and caches them for reuse across calls. This closes them,
   * flushing pending data; writers reopen lazily on the next `mergeInsert`.
   * It is a no-op when no writers are cached.
   * @returns {Promise<void>}
   */
  abstract closeRTEWriters(): Promise<void>;
  /**
   * Freeze every table shard's active memtable into a new SSTable.
   *
   * This operation is available on LanceDB Enterprise tables only.
   *
   * Returns once the freeze is committed. Freezing an empty memtable is a no-op,
   * so this is safe to call repeatedly.
   * @returns {Promise<void>}
   */
  abstract flushRTE(): Promise<void>;
  /**
   * Trigger a background SSTable compaction pass per table shard.
   *
   * This operation is available on LanceDB Enterprise tables only.
   *
   * Returns once the passes are *dispatched*, not once they finish — watch
   * {@link Table#getRTEStats} for progress, or use
   * {@link Table#checkpointRTE} to wait for convergence.
   * @returns {Promise<void>}
   */
  abstract compactRTE(): Promise<void>;
  /**
   * Converge this table's RTE write path into its base table.
   *
   * This operation is available on LanceDB Enterprise tables only.
   *
   * Freezes once, then triggers compaction and polls until the SSTables that existed
   * at the start is gone. The target set is fixed at the start, so
   * SSTables created *during* the checkpoint are ignored — that is what
   * lets it terminate under write load, and what makes it best-effort: it
   * converges the fresh tier as of some instant. Idempotent, abandonable at
   * any point, and safe to run on a cadence.
   *
   * There is no liveness bound — the compactor pool is shared across tables,
   * so a checkpoint queued behind unrelated work looks exactly like one that
   * is merging. The caller owns the deadline.
   * @returns {Promise<void>}
   * @example
   * ```ts
   * const before = await table.getRTEStats();
   * await table.checkpointRTE();
   * const after = await table.getRTEStats();
   * ```
   */
  abstract checkpointRTE(): Promise<void>;
  /**
   * Read live per-table-shard RTE state.
   *
   * This operation is available on LanceDB Enterprise tables only.
   *
   * Answers "how far behind is my fresh tier", "which table shard is hot", and
   * "why is my fresh-tier vector search brute-force". Mutates no table state.
   *
   * Resolves to `undefined` only when the RTE write path is not enabled.
   * @param {boolean} includeSstableRows Also count rows per SSTable.
   *   Off by default because each count opens an uncached Lance dataset.
   * @returns {Promise<RTEStats | undefined>}
   */
  abstract getRTEStats(
    includeSstableRows?: boolean,
  ): Promise<RTEStats | undefined>;
  /** Retrieve the version of the table */

  abstract version(): Promise<number>;
  /**
   * Checks out a specific version of the table _This is an in-place operation._
   *
   * This allows viewing previous versions of the table. If you wish to
   * keep writing to the dataset starting from an old version, then use
   * the `restore` function.
   *
   * Calling this method will set the table into time-travel mode. If you
   * wish to return to standard mode, call `checkoutLatest`.
   *
   * Any operation that modifies the table fails while the handle is checked
   * out, including when a concurrent `checkout()` lands before a mutation
   * captures its snapshot. Call `checkoutLatest()` before retrying on the same
   * handle, or open a separate table handle with `db.openTable(...)` for time
   * travel alongside writes.
   *
   * In LanceDB Embedded, a tag can select a read-only snapshot on another branch.
   * `checkoutLatest()` returns to this handle's original branch. Restoring a
   * snapshot from another branch is rejected before writing. Use
   * {@link Branches.checkout} to open that branch before restoring its tag.
   *
   * A `Date` selects the highest retained version on this handle's current
   * branch whose reported commit time is at or before the cutoff. A `Date` has
   * millisecond precision and commit times can be finer, so the cutoff includes
   * the whole millisecond. This means a timestamp from `listVersions()` selects
   * its own version. It also means a commit later in the same millisecond
   * qualifies, and the highest such version wins. To read the same snapshot
   * again, record `currentBranch()` and `version()` after checkout and pass them
   * to {@link Connection#openTable} as
   * `{ branch: branch ?? undefined, version }`.
   *
   * @param {number | string | Date} version The version to check out: a version
   * number, a tag, or a timestamp
   * @throws If `version` is an invalid `Date`, or no retained version exists at
   * or before it
   * @example
   * ```typescript
   * import * as lancedb from "@lancedb/lancedb"
   * const db = await lancedb.connect("./.lancedb");
   * const table = await db.createTable("my_table", [
   *   { vector: [1.1, 0.9], type: "vector" },
   * ]);
   *
   * console.log(await table.version()); // 1
   * console.log(table.display());
   * await table.add([{ vector: [0.5, 0.2], type: "vector" }]);
   * await table.checkout(1);
   * console.log(await table.version()); // 1
   *
   * // Pin the table to the version that is current at this moment
   * await table.checkoutLatest();
   * const cutoff = new Date();
   * await table.checkout(cutoff);
   * ```
   */
  abstract checkout(version: number | string | Date): Promise<void>;

  /**
   * Checkout the latest version of the table. _This is an in-place operation._
   *
   * The table will be set back into standard mode, and will track the latest
   * version of the table.
   *
   * In LanceDB Embedded, if the table was dropped and created again at the same
   * path, the handle can move to the new table, whose version can be lower. It
   * can also miss the new table, because this compares commit times. Open the
   * table again before writing to it.
   */
  abstract checkoutLatest(): Promise<void>;

  /**
   * List all the versions of the table
   */
  abstract listVersions(): Promise<Version[]>;

  /**
   * Read the transaction that produced one version on the current branch.
   *
   * Only that version is read. Unlike {@link Table.delta}, no earlier version
   * has to exist, so this works for version 1 and after cleanup has removed
   * the versions before `version`. The lookup does not depend on, or change,
   * the checked-out version.
   *
   * LanceDB Enterprise tables reject this operation.
   *
   * @param {number | bigint} version The version to read, starting at 1. A
   * `bigint` is also accepted, to interoperate with {@link TableDelta} and
   * {@link TableDeltaTransaction.readVersion}. The result reports `version` as
   * a `number`, like {@link Table.version}, so it is not exact above
   * `Number.MAX_SAFE_INTEGER`.
   * @throws If `version` is not a valid integer input (a fraction, a negative
   * value, an unsafe `number`, or a `bigint` too large for a u64), if it is 0 or
   * does not exist on the current branch (including versions removed by
   * cleanup), or if this is a LanceDB Enterprise table.
   * @example
   * ```ts
   * const record = await table.versionTransaction(await table.version());
   * console.log(record.timestamp, record.transaction?.operation);
   * ```
   */
  async versionTransaction(
    // biome-ignore lint/correctness/noUnusedVariables: retain the public parameter name in generated docs
    version: number | bigint,
  ): Promise<VersionTransaction> {
    throw new Error("versionTransaction is not supported on this table type");
  }

  /**
   * Get a tags manager for this table.
   *
   * Tags allow you to label specific versions of a table with a human-readable name.
   * The returned tags manager can be used to list, create, update, or delete tags.
   *
   * @returns {Tags} A tags manager for this table
   * @example
   * ```typescript
   * const tagsManager = await table.tags();
   * await tagsManager.create("v1", 1);
   * const tags = await tagsManager.list();
   * console.log(tags); // { "v1": { version: 1, manifestSize: ... } }
   * ```
   */
  abstract tags(): Promise<Tags>;

  /**
   * Get the branch manager for this table.
   *
   * Branches are isolated, writable lines of history forked from another
   * branch (or version). Writes on a branch do not affect `main`.
   */
  abstract branches(): Promise<Branches>;

  /**
   * The branch of the visible snapshot, or `null` for the main branch.
   *
   * During Embedded tag time travel, this can differ from the handle's original
   * branch, which `checkoutLatest()` returns to.
   */
  abstract currentBranch(): string | null;

  /**
   * Restore the table to the currently checked out version
   *
   * LanceDB Embedded rejects a snapshot on another branch before writing.
   * Open that branch with {@link Branches.checkout} before restoring its tag.
   *
   * This operation will fail if checkout has not been called previously
   *
   * This operation will overwrite the latest version of the table with a
   * previous version.  Any changes made since the checked out version will
   * no longer be visible.
   *
   * Once the operation concludes the table will no longer be in a checked
   * out state and the read_consistency_interval, if any, will apply.
   */
  abstract restore(): Promise<void>;

  /**
   * Compare two persisted versions or same-branch tags on an Embedded table.
   *
   * `fromVersion` is exclusive and `toVersion` is inclusive. Omitting
   * `toVersion` uses the version currently visible through this handle,
   * including a checked-out version. The endpoints are fixed when the delta is
   * created.
   *
   * Row readers require stable row IDs at both endpoints. Create the table with
   * `storageOptions: { new_table_enable_stable_row_ids: "true" }` to enable
   * them. `listTransactions()` works without stable row IDs.
   *
   * Row readers reject ranges containing a Restore, or ranges whose transaction
   * history cannot prove they are restore-free. Recompute the checkpoint with a
   * full rescan and reinitialize it at the range end version.
   *
   * LanceDB Enterprise tables reject this operation.
   *
   * @example
   * const delta = await table.delta("baseline");
   * const reader = delta.insertedRows();
   * console.log((await reader.schema()).fields.map((field) => field.name));
   * for await (const batch of reader) {
   *   console.log(batch.getChild("id")?.toJSON());
   * }
   * console.log(await delta.listTransactions());
   */
  async delta(
    // biome-ignore lint/correctness/noUnusedVariables: retain the public parameter name in generated docs
    fromVersion: DeltaVersion,
    // biome-ignore lint/correctness/noUnusedVariables: retain the public parameter name in generated docs
    toVersion?: DeltaVersion,
  ): Promise<TableDelta> {
    throw new Error("table.delta is only supported on LanceDB Embedded tables");
  }

  /**
   * Submit durable remote cleanup through SQL VACUUM and return after acceptance.
   * Requires table Ownership and parent Usage. Retention inherits from the table
   * then deployment when omitted. Local/historical handles are unsupported.
   * Before submission, disable/drain automatic cleanup and prevent other cleanup,
   * tag/branch publication and restore until completion, including direct clients.
   * Coordination is not enforced by the server. Cancellation cannot undo deletion
   * or prove storage I/O stopped. Preview is available without deletion.
   * Wait timeout leaves work running; save the ID and reopen with db.openJob().
   * @example
   * const job = await table.cleanupAsync({ minAgeSeconds: 604800 });
   * const result = await job.wait({ timeoutMs: 600000 });
   */
  async cleanupAsync(_options?: CleanupOptions): Promise<Job<CleanupResult>> {
    throw new Error("durable cleanup jobs are only supported on remote tables");
  }

  /** Preview version deletion without creating a job. Execution re-evaluates current state. */
  async explainCleanup(_options?: CleanupOptions): Promise<CleanupPlan> {
    throw new Error("cleanup previews require LanceDB Enterprise");
  }

  /**
   * Submit remote compaction and return its durable job after acceptance.
   *
   * Uses SQL OPTIMIZE, inheriting branch and namespace from this table. Requires
   * a compatible remote server and table Ownership plus parent Usage. Local and
   * historical-version handles are unsupported. Existing optimize() behavior is unchanged.
   * Waiting tracks the rewrite itself and returns actual row/file statistics.
   * Missing result payloads are errors; older workers can omit file counts.
   * Status, progress, events and cancellation reuse the generic HTTP job APIs.
   * Reopen with db.openJob<CompactionResult>(job.id!). A wait timeout does not cancel work.
   *
   * @example
   * const job = await table.compactAsync({ targetRowsPerFragment: 1000 });
   * const result = await job.wait();
   * console.log(result.rowsSucceeded, result.fragmentsRemoved);
   */
  async compactAsync(
    _options?: CompactionOptions,
  ): Promise<Job<CompactionResult>> {
    throw new Error("compaction jobs are only supported on remote tables");
  }

  /**
   * Optimize the on-disk data and indices for better performance.
   *
   * Modeled after ``VACUUM`` in PostgreSQL.
   *
   *  Optimization covers three operations:
   *
   *  - Compaction: Merges small files into larger ones
   *  - Prune: Removes old versions of the dataset
   *  - Index: Optimizes the indices, adding new data to existing indices
   *
   *
   *  The frequency an application should call optimize is based on the frequency of
   *  data modifications.  If data is frequently added, deleted, or updated then
   *  optimize should be run frequently.  A good rule of thumb is to run optimize if
   *  you have added or modified 100,000 or more records or run more than 20 data
   *  modification operations.
   *
   * TypeScript callers cannot enable deferred index remapping. On tables
   * with stable row IDs, deferring remapping in Lance requires every index
   * to store row addresses and support fragment reuse. Vector indexes store
   * stable row IDs by default, and older indexes may also be incompatible.
   *
   * LanceDB Enterprise supports only compaction. Supplying `indexOptions`,
   * `cleanupOlderThan` or `deleteUnverified: true` rejects the call before
   * submission. Otherwise the call resolves with zeroed pruning statistics
   * when the compaction job is submitted.
   * `compactionOptions` can tune the four per-job settings documented in
   * {@link CompactionOptions}. Older-server errors are propagated without
   * retrying with the settings removed.
   */
  abstract optimize(options?: Partial<OptimizeOptions>): Promise<OptimizeStats>;
  /**
   * List all indices that have been created with {@link Table.createIndex}
   *
   * On older Enterprise servers, this method omits indices named `.`, `..` or
   * the empty string because their statistics cannot be requested safely.
   *
   * On LanceDB Enterprise tables, an index whose build hasn't finished may be
   * missing (vector indices) or listed with 0 indexed rows (scalar and FTS
   * indices), and `numUnindexedRows` may be undefined. Use
   * {@link Table.waitForIndex} to wait until an index is ready.
   */
  abstract listIndices(): Promise<IndexConfig[]>;

  /**
   * Run index maintenance on a LanceDB Embedded table.
   *
   * The returned promise rejects if the backend does not support explicit index maintenance.
   *
   * @example
   * await table.optimizeIndices({ indexNames: ["id_idx"] });
   */
  async optimizeIndices(_options?: OptimizeIndicesOptions): Promise<void> {
    throw new Error("optimizeIndices is not supported on this table type");
  }

  /**
   * Tokenize a full-text search query using the tokenizer configured on an FTS index.
   *
   * Specify exactly one of `column` or `indexName`.
   *
   * Tokenization runs on the client. Supported Jieba and Lindera dictionaries
   * are downloaded on first use and reused offline. For an Enterprise index,
   * the client dictionary must match the server's dictionary. To use a
   * preinstalled dictionary, set `LANCE_LANGUAGE_MODEL_HOME`.
   */
  abstract tokenize(
    query: string,
    options: TokenizeTableOptions,
  ): Promise<FtsToken[]>;

  /**
   * Create a reusable {@link SnippetGenerator} from an FTS index snapshot.
   *
   * Supported on both LanceDB Embedded and LanceDB Enterprise tables. The
   * returned generator snapshots the index configuration when created and runs
   * on the client. Recreate it after changing the index.
   *
   * Supports simple, whitespace, raw and ICU text tokenizers.
   * Matches exact normalized terms by default (`phrase: false`) or an ordered
   * phrase preserving token position gaps (`phrase: true`), within a source
   * budget of `maxChars` Unicode scalar values (default `200`) measured before
   * HTML escaping and `<mark>` tags are added.
   *
   * Rows found by a prefix or fuzzy match, or by a phrase query with `slop`,
   * can have no excerpt. Older unpartitioned indexes can also split words
   * differently around combining marks. When `snippet` returns `null`, show the
   * original text and escape it first.
   *
   * @param indexName - Name of the FTS index whose tokenizer settings to snapshot.
   * @param query - Plain text with up to 128 analyzed terms. Query syntax is not interpreted.
   * @param options - Optional phrase-matching and character-budget settings.
   * @returns A reusable {@link SnippetGenerator}.
   * @example
   * ```ts
   * const generator = await table.snippetGenerator("doc_idx", "running cafes", {
   *   maxChars: 120,
   * });
   * const excerpt = await generator.snippet("Running in cafés is fun.");
   * ```
   */
  async snippetGenerator(
    // biome-ignore lint/correctness/noUnusedVariables: retain the public parameter name in generated docs
    indexName: string,
    // biome-ignore lint/correctness/noUnusedVariables: retain the public parameter name in generated docs
    query: string,
    // biome-ignore lint/correctness/noUnusedVariables: retain the public parameter name in generated docs
    options?: SnippetGeneratorOptions,
  ): Promise<SnippetGenerator> {
    throw new Error("snippetGenerator is not supported on this table type");
  }
  /** Return the table as an arrow table */
  abstract toArrow(): Promise<ArrowTable>;

  /**
   * Create a {@link MergeInsertBuilder}, which combines new data with the
   * existing table in a single transaction — inserting, updating and deleting
   * rows depending on how they match.
   *
   * @param on - The column, or columns, to match source rows against target
   * rows on. Typically a key or id column. Several columns match on the
   * composite key: a source row updates a target row only when it agrees on
   * every one of them.
   */
  abstract mergeInsert(on: string | string[]): MergeInsertBuilder;

  /** List all the stats of a specified index
   *
   * @param {string} name The name of the index.
   * @returns {IndexStatistics | undefined} The stats of the index. If the index does not exist, it will return undefined
   *
   * Use {@link Table.listIndices} to find the names of the indices.
   */
  abstract indexStats(name: string): Promise<IndexStatistics | undefined>;

  /** Returns table and fragment statistics.
   *
   * In LanceDB Enterprise, statistics for a checked-out version require
   * server support for versioned table statistics. Older servers return
   * statistics for the latest version of the selected branch.
   *
   * @returns {TableStatistics} The table and fragment statistics
   *
   */
  abstract stats(): Promise<TableStatistics>;

  /**
   * Get the initial storage options that were passed in when opening this table.
   *
   * For dynamically refreshed options (e.g., credential vending), use
   * {@link Table.latestStorageOptions}.
   *
   * Warning: This is an internal API and the return value is subject to change.
   *
   * @returns The storage options, or undefined if no storage options were configured.
   */
  abstract initialStorageOptions(): Promise<
    Record<string, string> | null | undefined
  >;

  /**
   * Get the latest storage options, refreshing from provider if configured.
   *
   * This method is useful for credential vending scenarios where storage options
   * may be refreshed dynamically. If no dynamic provider is configured, this
   * returns the initial static options.
   *
   * Warning: This is an internal API and the return value is subject to change.
   *
   * @returns The storage options, or undefined if no storage options were configured.
   */
  abstract latestStorageOptions(): Promise<
    Record<string, string> | null | undefined
  >;
}

// The callback runs from a napi threadsafe function, where an uncaught
// exception would crash the process, so errors are reported and dropped.
function wrapIndexProgress(
  progress: IndexOptions["progress"],
  method: "createIndex" | "createIndexAsync",
): ((event: IndexBuildProgressInfo) => void) | undefined {
  if (progress === undefined || progress === null) {
    return undefined;
  }
  if (typeof progress !== "function") {
    throw new TypeError("progress must be a function");
  }
  const reportError = (error: unknown) => {
    try {
      console.warn(`Table.${method} progress callback threw:`, error);
    } catch {
      // A failing logger must not stop the build or crash the process.
    }
  };
  return (event) => {
    try {
      // The native event names its stage event with a plain string.
      const result: unknown = progress(event as IndexBuildProgressEvent);
      if (result !== undefined) {
        void Promise.resolve(result).catch(reportError);
      }
    } catch (e) {
      reportError(e);
    }
  };
}

export class LocalTable extends Table {
  private inner: _NativeTable;
  private readonly embeddingCache = new TableEmbeddingFunctionCache();

  constructor(inner: _NativeTable) {
    super();
    this.inner = bindErrorTranslator(inner);
  }
  get name(): string {
    return this.inner.name;
  }
  isOpen(): boolean {
    return this.inner.isOpen();
  }

  close(): void {
    this.embeddingCache.clear();
    this.inner = bindErrorTranslator(closeHandle(this.inner));
  }

  display(): string {
    return this.inner.display();
  }

  /** Get the schema of the table. */
  async schema(): Promise<Schema> {
    const schemaBuf = await this.inner.schema();
    const tbl = tableFromIPC(schemaBuf);
    return tbl.schema;
  }

  async add(data: Data, options?: Partial<AddDataOptions>): Promise<AddResult> {
    return await withHandle(this.inner, (inner) =>
      this.addTo(inner, data, options),
    );
  }

  private async addTo(
    inner: _NativeTable,
    data: Data,
    options?: Partial<AddDataOptions>,
  ): Promise<AddResult> {
    if (
      options?.retries !== undefined &&
      (!Number.isInteger(options.retries) ||
        options.retries < 0 ||
        options.retries > 255)
    ) {
      throw new Error("retries must be an integer between 0 and 255");
    }
    const mode = options?.mode ?? "append";
    const buffer = await addDataToBuffer(
      data,
      mode,
      () => inner.schema(),
      this.embeddingCache,
    );
    // Wrap the user callback so a thrown error doesn't surface as an
    // unhandled exception (the callback fires from a napi threadsafe
    // function — exceptions there crash the process).
    const userProgress = options?.progress;
    const reportProgressError = (error: unknown) => {
      console.warn("Table.add progress callback threw:", error);
    };
    const progress = userProgress
      ? (p: WriteProgress) => {
          try {
            const result = userProgress(p);
            if (result !== undefined) {
              void Promise.resolve(result).catch(reportProgressError);
            }
          } catch (e) {
            reportProgressError(e);
          }
        }
      : undefined;
    return await inner.add(
      buffer,
      mode,
      progress,
      options?.allowExternalBlobOutsideBases,
      options?.retries,
    );
  }

  async beginWrite(
    mode: AddDataOptions["mode"] = "append",
  ): Promise<StagedWrite> {
    return new StagedWrite(
      await this.inner.beginWrite(mode),
      this.embeddingCache,
    );
  }

  async openWrite(writeId: string): Promise<StagedWrite> {
    return new StagedWrite(
      await this.inner.openWrite(writeId),
      this.embeddingCache,
    );
  }

  async update(
    optsOrUpdates:
      | (Map<string, string> | Record<string, string>)
      | ({
          values:
            | Map<string, IntoSql | bigint | Float32Array | Vector>
            | Record<string, IntoSql | bigint | Float32Array | Vector>;
        } & Partial<UpdateOptions>)
      | ({
          valuesSql: Map<string, string> | Record<string, string>;
        } & Partial<UpdateOptions>),
    options?: Partial<UpdateOptions>,
  ): Promise<UpdateResult> {
    return await withHandle(this.inner, (inner) =>
      this.updateIn(inner, optsOrUpdates, options),
    );
  }

  private async updateIn(
    inner: _NativeTable,
    optsOrUpdates: Parameters<LocalTable["update"]>[0],
    options?: Partial<UpdateOptions>,
  ): Promise<UpdateResult> {
    const isMapObject = (obj: unknown): obj is Map<string, string> => {
      return isMap(obj);
    };
    const isValues =
      !isMapObject(optsOrUpdates) &&
      "values" in optsOrUpdates &&
      optsOrUpdates.values != null &&
      typeof optsOrUpdates.values !== "string";
    const isValuesSql =
      !isMapObject(optsOrUpdates) &&
      "valuesSql" in optsOrUpdates &&
      optsOrUpdates.valuesSql != null &&
      typeof optsOrUpdates.valuesSql !== "string";

    if (isValues && isValuesSql) {
      throw new Error("Only one of 'values' or 'valuesSql' can be provided");
    }
    if (
      !isMapObject(optsOrUpdates) &&
      !isValues &&
      !isValuesSql &&
      (("values" in optsOrUpdates && optsOrUpdates.values == null) ||
        ("valuesSql" in optsOrUpdates && optsOrUpdates.valuesSql == null))
    ) {
      throw new Error("Either 'values' or 'valuesSql' must be provided");
    }

    let predicate;
    let columns: [string, string][];
    switch (true) {
      case isMapObject(optsOrUpdates):
        columns = Array.from(optsOrUpdates.entries());
        predicate = options?.where;
        break;
      case isValues: {
        const entries = isMapObject(optsOrUpdates.values)
          ? Array.from(optsOrUpdates.values.entries())
          : Object.entries(optsOrUpdates.values);
        const schema = entries.some(([, value]) => containsExtendedDate(value))
          ? await this.schema()
          : undefined;
        columns = entries.map(([name, value]) => {
          const type =
            schema !== undefined && containsExtendedDate(value)
              ? schema.fields.find((field) => field.name === name)?.type
              : undefined;
          return [name, toSQL(value, type)];
        });
        predicate = optsOrUpdates.where;
        break;
      }

      case isValuesSql && isMapObject(optsOrUpdates.valuesSql):
        columns = Array.from(optsOrUpdates.valuesSql.entries());
        predicate = optsOrUpdates.where;
        break;
      case isValuesSql && !isMapObject(optsOrUpdates.valuesSql):
        columns = Object.entries(optsOrUpdates.valuesSql).map(([k, v]) => [
          k,
          v,
        ]);
        predicate = optsOrUpdates.where;
        break;
      default:
        columns = Object.entries(optsOrUpdates as Record<string, string>);
        predicate = options?.where;
    }
    return await inner.update(predicate, columns);
  }

  async countRows(
    filter?: string,
    options?: CountRowsOptions,
  ): Promise<number> {
    return await this.inner.countRows(filter, options);
  }

  async delete(predicate: string): Promise<DeleteResult> {
    return await this.inner.delete(predicate);
  }

  async createIndex(column: string, options?: Partial<IndexOptions>) {
    if (options?.waitTimeoutSeconds !== undefined) {
      validateNonNegativeInteger(
        options.waitTimeoutSeconds,
        "waitTimeoutSeconds",
      );
    }
    // Bit of a hack to get around the fact that TS has no package-scope.
    // biome-ignore lint/suspicious/noExplicitAny: skip
    const nativeIndex = (options?.config as any)?.inner;
    await this.inner.createIndex(
      nativeIndex,
      column,
      options?.replace,
      options?.waitTimeoutSeconds,
      options?.name,
      options?.train,
      options?.existOk,
      wrapIndexProgress(options?.progress, "createIndex"),
    );
  }

  async createIndexAsync(
    column: string,
    options?: Partial<IndexOptions>,
  ): Promise<Job> {
    if (options?.waitTimeoutSeconds !== undefined) {
      validateNonNegativeInteger(
        options.waitTimeoutSeconds,
        "waitTimeoutSeconds",
      );
    }
    // biome-ignore lint/suspicious/noExplicitAny: skip
    const nativeIndex = (options?.config as any)?.inner;
    return new Job(
      await this.inner.createIndexAsync(
        nativeIndex,
        column,
        options?.replace,
        options?.waitTimeoutSeconds,
        options?.name,
        options?.train,
        options?.existOk,
        wrapIndexProgress(options?.progress, "createIndexAsync"),
      ),
    );
  }

  async dropIndex(name: string): Promise<void> {
    await this.inner.dropIndex(name);
  }

  async prewarmIndex(name: string): Promise<void> {
    await this.inner.prewarmIndex(name);
  }

  async prewarmData(options?: PrewarmDataOptions): Promise<void>;
  async prewarmData(columns?: string[]): Promise<void>;
  async prewarmData(
    columnsOrOptions?: string[] | PrewarmDataOptions,
  ): Promise<void> {
    await this.prewarmDataAsync(
      Array.isArray(columnsOrOptions)
        ? { columns: columnsOrOptions }
        : columnsOrOptions,
    );
  }

  async prewarmDataAsync(
    options?: PrewarmDataOptions,
  ): Promise<Job<PrewarmDataResult>> {
    return new Job(
      await withHandle(this.inner, async (inner) =>
        inner.prewarmDataAsync(await toNativePrewarmDataOptions(options)),
      ),
      decodePrewarmDataResult,
    );
  }

  async explainPrewarmData(
    options?: PrewarmDataOptions,
  ): Promise<PrewarmDataPlan> {
    return decodePrewarmDataPlan(
      await withHandle(this.inner, async (inner) =>
        inner.explainPrewarmData(await toNativePrewarmDataOptions(options)),
      ),
    );
  }

  async waitForIndex(
    indexNames: string[],
    timeoutSeconds: number,
  ): Promise<void> {
    validateNonNegativeInteger(timeoutSeconds, "timeoutSeconds");
    await this.inner.waitForIndex(indexNames, timeoutSeconds);
  }

  takeOffsets(
    offsets: number[],
    options?: { preserveOrder?: boolean },
  ): TakeQuery {
    validateOffsets(offsets);
    return new TakeQuery(
      this.inner.takeOffsets(offsets, options?.preserveOrder),
      { table: this.inner, withRowId: false },
    );
  }

  takeRowIds(rowIds: readonly (bigint | number)[]): TakeQuery {
    return new TakeQuery(this.inner.takeRowIds(rowIdsToBigInts(rowIds)), {
      table: this.inner,
      withRowId: false,
    });
  }

  blobColumns(): Promise<string[]> {
    return this.inner.blobColumns();
  }

  async addBases(
    bases: string | BasePath | (string | BasePath)[],
  ): Promise<void> {
    const entries = Array.isArray(bases) ? bases : [bases];
    return this.inner.addBases(
      entries.map((base) => (typeof base === "string" ? { path: base } : base)),
    );
  }

  listBases(): Promise<BasePath[]> {
    return this.inner.listBases();
  }

  async fetchBlobs(
    column: string,
    rowIds: readonly (bigint | number)[],
    options?: BlobReadOptions,
  ): Promise<(Buffer | null)[]> {
    const values = await runWithSignal(options?.signal, (signal) =>
      this.inner.fetchBlobs(column, rowIdsToBigInts(rowIds), signal),
    );
    // N-API Option maps missing values to undefined. Collapse those to null.
    return values.map((value) => value ?? null);
  }

  async fetchBlobRanges(
    column: string,
    requests: readonly BlobRangeRequest[],
    options?: BlobReadOptions,
  ): Promise<(Buffer | null)[]> {
    const ranges = requests.map((request) => ({
      rowId: rowIdToBigInt(request.rowId),
      offset: request.offset,
      length: request.length,
    }));
    const values = await runWithSignal(options?.signal, (signal) =>
      this.inner.fetchBlobRanges(column, ranges, signal),
    );
    return values.map((value) => value ?? null);
  }

  async fetchBlobFiles(
    column: string,
    rowIds: readonly (bigint | number)[],
    options?: BlobReadOptions,
  ): Promise<(BlobFile | null)[]> {
    const files = await runWithSignal(options?.signal, (signal) =>
      this.inner.fetchBlobFiles(column, rowIdsToBigInts(rowIds), signal),
    );
    return toBlobFiles(files);
  }

  async takeBlobFiles(
    column: string,
    offsets: readonly number[],
    options?: BlobReadOptions,
  ): Promise<(BlobFile | null)[]> {
    validateOffsets(offsets);
    const files = await runWithSignal(options?.signal, (signal) =>
      this.inner.takeBlobFiles(column, [...offsets], signal),
    );
    return toBlobFiles(files);
  }

  async openBlobFile(
    descriptor: BlobDescriptor | null,
    options?: BlobReadOptions,
  ): Promise<BlobFile | null> {
    if (descriptor == null) {
      return null;
    }
    const file = await runWithSignal(options?.signal, (signal) =>
      this.inner.openBlobFile(toNativeBlobDescriptor(descriptor), signal),
    );
    return BlobFile.fromNative(file);
  }

  query(): Query {
    return new Query(this.inner);
  }

  search(
    query: string | IntoVector | MultiVector | FullTextQuery,
    queryType: string = "auto",
    ftsColumns?: string | string[],
  ): VectorQuery | Query | AutoQuery {
    if (!["auto", "vector", "fts", "hybrid"].includes(queryType)) {
      throw new Error(`Invalid queryType "${queryType}"`);
    }
    if (typeof query !== "string" && !instanceOfFullTextQuery(query)) {
      if (queryType === "fts") {
        throw new Error("Cannot perform full text search on a vector query");
      }
      if (queryType === "hybrid") {
        throw new Error("Hybrid search requires a text query");
      }
      return this.vectorSearch(query);
    }
    if (queryType === "fts" || instanceOfFullTextQuery(query)) {
      if (queryType === "vector") {
        throw new Error("Cannot perform vector search on a FullTextQuery");
      }
      if (queryType === "hybrid") {
        throw new Error("Hybrid search requires a text query");
      }
      return this.query().fullTextSearch(query, { columns: ftsColumns });
    }
    // Auto and hybrid search keep these columns until query preparation.
    const columns =
      typeof ftsColumns === "string"
        ? [ftsColumns]
        : (ftsColumns?.slice() ?? null);

    const resolveEmbedding = async (
      metadata: string,
      emptyError: string,
      checkDeadline?: () => void,
      targetColumn?: string,
    ) => {
      const entries = parseEmbeddingMetadata(metadata);
      this.embeddingCache.retain(entries.map((entry) => entry.vectorColumn));
      const entry = selectEmbeddingEntry(entries, targetColumn);
      if (!entry) {
        throw new Error(emptyError);
      }
      const resolved = await this.embeddingCache.resolveDeferred(
        entry,
        emptyError,
      );
      try {
        checkDeadline?.();
        resolved.commit();
      } catch (error) {
        resolved.discard();
        throw error;
      }
      return {
        column: entry.vectorColumn,
        vector: await resolved.function.computeQueryEmbeddings(query),
      };
    };

    if (queryType === "auto") {
      return createAutoQuery(
        this.inner,
        query,
        columns,
        (metadata, checkDeadline) =>
          resolveEmbedding(
            metadata,
            "Invalid embedding function metadata",
            checkDeadline,
          ),
      );
    }

    return createEmbeddingQuery(
      this.inner,
      (metadata, checkDeadline, targetColumn) =>
        resolveEmbedding(
          metadata,
          "No embedding functions are defined in the table",
          checkDeadline,
          targetColumn,
        ),
      queryType === "hybrid" ? { query, columns } : undefined,
    );
  }

  vectorSearch(vector: IntoVector | MultiVector): VectorQuery {
    const unpacked = unpackQueryVectors(vector);
    if (isMultiVector(unpacked)) {
      let query = this.query().nearestTo(unpacked[0]);
      for (const v of unpacked.slice(1)) {
        query = query.addQueryVector(v);
      }
      return query;
    }

    return this.query().nearestTo(unpacked);
  }

  // TODO: Support BatchUDF

  async addColumns(
    newColumnTransforms:
      | AddColumnsSql[]
      | FieldLike
      | FieldLike[]
      | SchemaLike
      | TableLike
      | { computed: AddColumnsSql[]; outputGroup?: boolean },
  ): Promise<AddColumnsResult> {
    // Columns defined by an expression are declared, not materialized here.
    if (
      typeof newColumnTransforms === "object" &&
      newColumnTransforms !== null &&
      !Array.isArray(newColumnTransforms) &&
      "computed" in newColumnTransforms
    ) {
      return await this.inner.addComputedColumns(
        newColumnTransforms.computed,
        newColumnTransforms.outputGroup,
      );
    }

    if (
      typeof newColumnTransforms === "object" &&
      newColumnTransforms !== null &&
      isArrowTable(newColumnTransforms)
    ) {
      if (!this.inner.isNative()) {
        throw new NotSupportedError(
          "Adding columns from an Arrow Table requires LanceDB Embedded",
        );
      }
      return await withHandle(this.inner, async (inner) =>
        inner.addColumnsFromData(await fromDataToBuffer(newColumnTransforms)),
      );
    }

    let schema: Schema | undefined;
    if (isFieldLike(newColumnTransforms)) {
      schema = sanitizeSchema({
        fields: [newColumnTransforms],
        metadata: new Map(),
        names: [],
      });
    } else if (
      Array.isArray(newColumnTransforms) &&
      newColumnTransforms.length > 0 &&
      isFieldLike(newColumnTransforms[0])
    ) {
      schema = sanitizeSchema({
        fields: newColumnTransforms as FieldLike[],
        metadata: new Map(),
        names: [],
      });
    } else if (isSchemaLike(newColumnTransforms)) {
      schema = sanitizeSchema(newColumnTransforms);
    }

    if (schema !== undefined) {
      // Convert schema to buffer using Arrow IPC format
      const emptyTable = makeEmptyTable(schema);
      return await withHandle(this.inner, async (inner) =>
        inner.addColumnsWithSchema(await fromTableToBuffer(emptyTable)),
      );
    }

    // Handle SQL expressions (existing functionality)
    if (Array.isArray(newColumnTransforms)) {
      return await this.inner.addColumns(
        newColumnTransforms as AddColumnsSql[],
      );
    }

    throw new Error("Invalid input type for addColumns");
  }

  async refreshColumn(
    column: string,
    options?: RefreshColumnOptions,
  ): Promise<RefreshColumnResult> {
    return await this.inner.refreshColumn(column, options);
  }

  async refreshColumnAsync(
    column: string,
    options?: RefreshColumnOptions,
  ): Promise<Job> {
    return new Job(await this.inner.refreshColumnAsync(column, options));
  }

  override async resumeRefresh(
    jobId: string,
  ): Promise<Job<RefreshColumnJobResult>> {
    return new Job(
      await this.inner.resumeRefresh(jobId),
      decodeRefreshColumnJobResult,
    );
  }

  async functionErrors(
    options?: FunctionErrorsOptions,
  ): Promise<FunctionErrors> {
    validateNonNegativeInteger(options?.limit, "limit");
    return this.inner.functionErrors(options);
  }

  override async retryFailed(
    column: string,
    options?: RetryFailedOptions,
  ): Promise<Job<RefreshColumnJobResult>> {
    const {
      errorType,
      jobId,
      includeQuarantined,
      functionVersion,
      ...refresh
    } = options ?? {};
    const job = await this.inner.refreshColumnAsync(column, refresh, {
      retryErrors: true,
      retryErrorType: errorType,
      retryJobId: jobId,
      includeQuarantined,
      functionVersion,
      recompute: functionVersion === undefined ? undefined : "failed",
    });
    return new Job(job, decodeRefreshColumnJobResult);
  }

  override async upgradeColumn(
    column: string,
    options: UpgradeColumnOptions,
  ): Promise<Job<RefreshColumnJobResult>> {
    const { version, recompute = "all", ...refresh } = options;
    const job = await this.inner.refreshColumnAsync(column, refresh, {
      functionVersion: version,
      recompute,
    });
    return new Job(job, decodeRefreshColumnJobResult);
  }

  override async quarantineFailed(
    column: string,
    options?: FunctionQuarantineOptions,
  ): Promise<number> {
    return this.inner.quarantineFunctionErrors(column, options);
  }

  override async functionProvenance(
    column: string,
    options?: FunctionProvenanceOptions,
  ): Promise<FunctionProvenance> {
    if (options && "limit" in options) {
      throw new Error(
        "functionProvenance no longer accepts limit. Use rowIds instead.",
      );
    }
    return this.inner.functionProvenance(column, options);
  }

  async functionColumnStatuses(
    column?: string,
  ): Promise<FunctionColumnStatus[]> {
    return (await this.inner.functionColumnStatuses(
      column,
    )) as FunctionColumnStatus[];
  }

  async functionColumnStatus(column: string): Promise<FunctionColumnStatus> {
    return (await this.inner.functionColumnStatus(
      column,
    )) as FunctionColumnStatus;
  }

  async waitFresh(
    column: string,
    timeoutSeconds?: number,
  ): Promise<FunctionColumnStatus> {
    validateNonNegativeInteger(timeoutSeconds, "timeoutSeconds");
    return (await this.inner.waitForFunctionColumn(
      column,
      timeoutSeconds,
    )) as FunctionColumnStatus;
  }

  async refreshMaterializedView(
    sourceVersion?: number,
    full?: boolean,
    totalCpuMillis?: number,
    totalMemoryBytes?: number,
    totalGpuCount?: number,
    gpuClass?: string,
    gpuCount?: number,
  ): Promise<RefreshMaterializedViewResult> {
    return await this.inner.refreshMaterializedView(
      sourceVersion,
      full,
      totalCpuMillis,
      totalMemoryBytes,
      totalGpuCount,
      gpuClass,
      gpuCount,
    );
  }

  async materializedViewDefinition(): Promise<string> {
    return await this.inner.materializedViewDefinition();
  }

  async alterColumns(
    columnAlterations: ColumnAlteration[],
  ): Promise<AlterColumnsResult> {
    const processedAlterations = columnAlterations.map((alteration) => {
      if (typeof alteration.dataType === "string") {
        return {
          ...alteration,
          dataType: JSON.stringify({ type: alteration.dataType }),
        };
      } else if (alteration.dataType === undefined) {
        return {
          ...alteration,
          dataType: undefined,
        };
      } else {
        const dataType = sanitizeType(alteration.dataType);
        return {
          ...alteration,
          dataType: JSON.stringify(dataTypeToJson(dataType)),
        };
      }
    });

    return await this.inner.alterColumns(processedAlterations);
  }

  async updateFieldMetadata(
    updates: FieldMetadataUpdate[],
  ): Promise<UpdateFieldMetadataResult> {
    return await this.inner.updateFieldMetadata(updates);
  }

  async dropColumns(columnNames: string[]): Promise<DropColumnsResult> {
    return await this.inner.dropColumns(columnNames);
  }

  async setUnenforcedPrimaryKey(columns: string | string[]): Promise<void> {
    const cols = typeof columns === "string" ? [columns] : columns;
    return await this.inner.setUnenforcedPrimaryKey(cols);
  }

  async enableRTE(spec: RTEWriteSpec): Promise<void> {
    // Only the bucket write spec uses numBuckets; identity and unsharded
    // specs ignore it.
    if (spec.specType === "bucket") {
      validateNumBuckets(spec.numBuckets);
    }
    return await this.inner.enableRTE(spec);
  }

  async disableRTE(): Promise<void> {
    return await this.inner.disableRTE();
  }

  async getRTESpec(): Promise<RTEWriteSpec | undefined> {
    // The native binding types `specType` as a plain `string`; narrow it back
    // to the public union. The Rust `From` impl only ever emits one of the
    // three valid values, so the cast is safe.
    return ((await this.inner.getRTESpec()) ?? undefined) as
      | RTEWriteSpec
      | undefined;
  }

  async getTableOverrides(): Promise<Record<string, unknown>> {
    return await this.inner.getTableOverrides();
  }

  async updateTableOverrides(
    overrides: Record<string, unknown>,
  ): Promise<Record<string, unknown>> {
    return await this.inner.updateTableOverrides(overrides);
  }

  async resetTableOverrides(): Promise<Record<string, unknown>> {
    return await this.inner.resetTableOverrides();
  }

  async closeRTEWriters(): Promise<void> {
    return await this.inner.closeRTEWriters();
  }

  async flushRTE(): Promise<void> {
    return await this.inner.flushRTE();
  }

  async compactRTE(): Promise<void> {
    return await this.inner.compactRTE();
  }

  async checkpointRTE(): Promise<void> {
    return await this.inner.checkpointRTE();
  }

  async getRTEStats(
    includeSstableRows: boolean = false,
  ): Promise<RTEStats | undefined> {
    return (await this.inner.getRTEStats(includeSstableRows)) ?? undefined;
  }

  async version(): Promise<number> {
    return await this.inner.version();
  }

  async checkout(version: number | string | Date): Promise<void> {
    if (typeof version === "string") {
      return this.inner.checkoutTag(version);
    }
    if (isDate(version)) {
      const timestampMs = version.getTime();
      if (Number.isNaN(timestampMs)) {
        throw new Error("checkout timestamp is an invalid Date");
      }
      return this.inner.checkoutAsOf(timestampMs);
    }
    validateNonNegativeInteger(version, "version");
    return this.inner.checkout(version);
  }

  async checkoutLatest(): Promise<void> {
    await this.inner.checkoutLatest();
  }

  async delta(
    fromVersion: DeltaVersion,
    toVersion?: DeltaVersion,
  ): Promise<TableDelta> {
    return new TableDelta(
      await this.inner.delta(
        toNativeDeltaRef(fromVersion),
        toVersion === undefined ? undefined : toNativeDeltaRef(toVersion),
      ),
    );
  }

  async listVersions(): Promise<Version[]> {
    return (await this.inner.listVersions()).map((version) => ({
      version: version.version,
      timestamp: new Date(version.timestamp / 1000),
      metadata: version.metadata,
    }));
  }

  async versionTransaction(
    version: number | bigint,
  ): Promise<VersionTransaction> {
    if (typeof version === "number" && !Number.isSafeInteger(version)) {
      throw new Error(
        "version must be a safe integer; use bigint for larger versions",
      );
    }
    const record = await this.inner.versionTransaction(BigInt(version));
    return {
      version: record.version,
      timestamp: new Date(record.timestamp / 1000),
      transaction:
        record.transaction == null
          ? undefined
          : toTableDeltaTransaction(record.transaction),
    };
  }

  async restore(): Promise<void> {
    await this.inner.restore();
  }

  async tags(): Promise<Tags> {
    return bindErrorTranslator(await this.inner.tags());
  }

  async branches(): Promise<Branches> {
    return new Branches(await this.inner.branches());
  }

  currentBranch(): string | null {
    return this.inner.currentBranch() ?? null;
  }

  async compactAsync(
    options?: CompactionOptions,
  ): Promise<Job<CompactionResult>> {
    validateCompactionOptions(options);
    return new Job(
      await this.inner.compactAsync(options),
      decodeCompactionResult,
    );
  }

  async cleanupAsync(options?: CleanupOptions): Promise<Job<CleanupResult>> {
    validateCleanupOptions(options);
    return new Job(
      await this.inner.cleanupAsync(options?.minAgeSeconds),
      decodeCleanupResult,
    );
  }

  async explainCleanup(options?: CleanupOptions): Promise<CleanupPlan> {
    validateCleanupOptions(options);
    return decodeCleanupPlan(
      await this.inner.explainCleanup(options?.minAgeSeconds),
    );
  }

  async optimize(options?: Partial<OptimizeOptions>): Promise<OptimizeStats> {
    validateCompactionOptions(options?.compactionOptions);
    validateIndexOptions(options?.indexOptions);
    const cleanupOlderThan = options?.cleanupOlderThan;
    let cleanupOlderThanMs: number | undefined;
    if (cleanupOlderThan !== undefined) {
      cleanupOlderThanMs = cleanupOlderThan.getTime();
      if (!Number.isFinite(cleanupOlderThanMs)) {
        throw new Error("cleanupOlderThan is an invalid Date");
      }
    }
    return await this.inner.optimize(
      cleanupOlderThanMs,
      options?.deleteUnverified,
      options?.compactionOptions,
      options?.indexOptions,
    );
  }

  async optimizeIndices(options?: OptimizeIndicesOptions): Promise<void> {
    await this.inner.optimizeIndices(options);
  }

  async listIndices(): Promise<IndexConfig[]> {
    return await this.inner.listIndices();
  }

  async tokenize(
    query: string,
    options: TokenizeTableOptions,
  ): Promise<FtsToken[]> {
    return await this.inner.tokenize(
      query,
      options?.column,
      options?.indexName,
    );
  }

  async snippetGenerator(
    indexName: string,
    query: string,
    options?: SnippetGeneratorOptions,
  ): Promise<SnippetGenerator> {
    if (options?.phrase !== undefined && typeof options.phrase !== "boolean") {
      throw new TypeError("phrase must be a boolean");
    }
    validateU32Integer(options?.maxChars, "maxChars");
    const native = await this.inner.snippetGenerator(
      indexName,
      query,
      options?.phrase,
      options?.maxChars,
    );
    return SnippetGenerator.fromNative(native);
  }

  async toArrow(): Promise<ArrowTable> {
    return await this.query().toArrow();
  }

  async indexStats(name: string): Promise<IndexStatistics | undefined> {
    const stats = await this.inner.indexStats(name);
    if (stats === null) {
      return undefined;
    }
    return stats;
  }

  async stats(): Promise<TableStatistics> {
    return await this.inner.stats();
  }

  async initialStorageOptions(): Promise<
    Record<string, string> | null | undefined
  > {
    return await this.inner.initialStorageOptions();
  }

  async latestStorageOptions(): Promise<
    Record<string, string> | null | undefined
  > {
    return await this.inner.latestStorageOptions();
  }

  mergeInsert(on: string | string[]): MergeInsertBuilder {
    on = Array.isArray(on) ? on : [on];
    return createMergeInsertBuilder(
      this.inner.mergeInsert(on),
      undefined,
      undefined,
      this.embeddingCache,
    );
  }

  /**
   * Check if the table uses the new manifest path scheme.
   *
   * This function will return true if the table uses the V2 manifest
   * path scheme.
   */
  async usesV2ManifestPaths(): Promise<boolean> {
    return await this.inner.usesV2ManifestPaths();
  }

  /**
   * Migrate the table to use the new manifest path scheme.
   *
   * This function will rename all V1 manifests to V2 manifest paths.
   * These paths provide more efficient opening of datasets with many versions
   * on object stores.
   *
   * This function is idempotent, and can be run multiple times without
   * changing the state of the object store.
   *
   * However, it should not be run while other concurrent operations are happening.
   * And it should also run until completion before resuming other operations.
   */
  async migrateManifestPathsV2(): Promise<void> {
    await this.inner.migrateManifestPathsV2();
  }
}

/**
 *  A definition of a column alteration. The alteration changes the column at
 * `path` to have the new name `name`, to be nullable if `nullable` is true,
 * and to have the data type `data_type`. At least one of `rename` or `nullable`
 * must be provided.
 */
export interface ColumnAlteration {
  /**
   * The path to the column to alter. This is a dot-separated path to the column.
   * If it is a top-level column then it is just the name of the column. If it is
   * a nested column then it is the path to the column, e.g. "a.b.c" for a column
   * `c` nested inside a column `b` nested inside a column `a`.
   */
  path: string;
  /**
   * The new name of the column. If not provided then the name will not be changed.
   * This must be distinct from the names of all other columns in the table.
   */
  rename?: string;
  /**
   * A new data type for the column. If not provided then the data type will not be changed.
   * Changing data types is limited to casting to the same general type. For example, these
   * changes are valid:
   * * `int32` -> `int64` (integers)
   * * `double` -> `float` (floats)
   * * `string` -> `large_string` (strings)
   * But these changes are not:
   * * `int32` -> `double` (mix integers and floats)
   * * `string` -> `int32` (mix strings and integers)
   */
  dataType?: string | DataType;
  /** Set the new nullability. Note that a nullable column cannot be made non-nullable. */
  nullable?: boolean;
}

/** A per-field metadata update, addressed by dot-path. */
export interface FieldMetadataUpdate {
  /**
   * Dot-separated path to the field. For a top-level column this is just its
   * name; for a nested field it's the path, e.g. "a.b.c".
   */
  path: string;
  /**
   * Metadata key/value pairs. Merged into the field's existing metadata by
   * default; a value of `null` deletes that key. See
   * {@link Table.updateFieldMetadata} for the conventional `lancedb:*` keys.
   */
  metadata: Record<string, string | null>;
  /** If true, replace the field's entire metadata map instead of merging. */
  replace?: boolean;
}

/** Summary of a column in a branch diff. */
export interface BranchColumnSummary {
  name: string;
  dataType: string;
  nullable: boolean;
}

/** A column whose definition differs between main and the branch. */
export interface BranchColumnChange {
  name: string;
  main: BranchColumnSummary;
  branch: BranchColumnSummary;
}

/** Summary of an index in a branch diff. */
export interface BranchIndexSummary {
  indexName: string;
  columns: string[];
  indexType?: string;
  status: string;
}

/** Row-level comparison between main and the branch. */
export interface BranchRowCountSummary {
  unchanged: number;
  newOnBase: number;
  newOnBranch: number;
  staleRecompute: number;
  inputsChanged: number;
  deltaAvailable: boolean;
}

/** A reason why a cherry-pick cannot currently land. */
export interface CherryPickError {
  code: string;
  message: string;
}

/** Read-only comparison of a branch against main. */
export interface BranchDiff {
  fromBranch: string;
  parentVersion: number;
  mainVersion: number;
  branchVersion: number;
  baseMoved: boolean;
  rowCountMain: number;
  rowCountBranch: number;
  rowSummary: BranchRowCountSummary;
  addedColumns: BranchColumnSummary[];
  removedColumns: BranchColumnSummary[];
  changedColumns: BranchColumnChange[];
  addedIndexes: BranchIndexSummary[];
  removedIndexes: BranchIndexSummary[];
  errors: CherryPickError[];
}

/** Changes that would be, or were, promoted by a cherry-pick. */
export interface CherryPickPreview {
  promotedColumns: string[];
}

/** Result of previewing or attempting a cherry-pick. */
export interface CherryPickResult {
  status: "ready" | "failed" | "notImplemented" | "cherryPicked" | "unknown";
  diff: BranchDiff;
  preview: CherryPickPreview;
  mainVersionAfter?: number;
}

/**
 * Options for creating a branch from a named source.
 */
export interface CreateBranchOptions {
  /**
   * Tag to fork from. The tag keeps the branch and version it points to.
   * Cannot be combined with `fromRef` or `fromVersion`.
   */
  fromTag: string;
}

function isFieldLike(value: unknown): value is FieldLike {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    "name" in value &&
    "type" in value &&
    "nullable" in value
  );
}

function isSchemaLike(value: unknown): value is SchemaLike {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    "fields" in value &&
    Array.isArray((value as { fields: unknown }).fields)
  );
}

function unquoteColumnIdentifier(column: string): string | undefined {
  if (column.length < 2 || !column.startsWith("`") || !column.endsWith("`")) {
    return undefined;
  }
  const inner = column.slice(1, -1);
  let result = "";
  for (let i = 0; i < inner.length; i += 1) {
    const ch = inner[i];
    if (ch === "`") {
      if (inner[i + 1] !== "`") {
        return undefined;
      }
      result += "`";
      i += 1;
    } else {
      result += ch;
    }
  }
  return result;
}

function selectEmbeddingEntry(
  entries: EmbeddingMetadataEntry[],
  targetColumn?: string,
): EmbeddingMetadataEntry | undefined {
  if (targetColumn !== undefined) {
    // Match Lance field-path parsing: decode a single-segment backtick-quoted
    // identifier first, without falling back to the raw literal string.
    const unquoted = unquoteColumnIdentifier(targetColumn);
    if (unquoted !== undefined) {
      const quoted = entries.find((entry) => entry.vectorColumn === unquoted);
      if (quoted !== undefined) {
        return quoted;
      }
    } else if (!/[.`]/.test(targetColumn)) {
      const literal = entries.find(
        (entry) => entry.vectorColumn === targetColumn,
      );
      if (literal !== undefined) {
        return literal;
      }
    }
  }
  return entries[0];
}

function retainEmbeddingColumns(
  embeddingCache: TableEmbeddingFunctionCache | undefined,
  schema: Schema,
): void {
  if (embeddingCache === undefined) {
    return;
  }
  const raw = schema.metadata.get("embedding_functions");
  embeddingCache.retain(
    raw === undefined
      ? []
      : parseEmbeddingMetadata(raw).map((entry) => entry.vectorColumn),
  );
}

async function addDataToBuffer(
  data: Data,
  mode: AddDataOptions["mode"],
  inputSchemaBytes: () => Promise<Buffer>,
  embeddingCache?: TableEmbeddingFunctionCache,
): Promise<Buffer> {
  if (mode === "overwrite" && isArrowTable(data)) {
    const schema = sanitizeSchema(data.schema);
    retainEmbeddingColumns(embeddingCache, schema);
    return fromDataToBuffer(
      data,
      undefined,
      schema,
      embeddingCache !== undefined ? { embeddingCache } : undefined,
    );
  }
  const schema = tableFromIPC(await inputSchemaBytes()).schema;
  retainEmbeddingColumns(embeddingCache, schema);
  return fromDataToBuffer(data, undefined, schema, {
    schemaTrusted: true,
    embeddingCache,
  });
}

/**
 * A resumable append or overwrite created by {@link Table.beginWrite}.
 * Share the ID with workers that can reopen the same table and branch.
 * Dropping a handle leaves the write available to other processes.
 */
export class StagedWrite {
  readonly #inner: NativeStagedWrite;
  readonly #embeddingCache?: TableEmbeddingFunctionCache;

  /** @hidden */
  constructor(
    inner: NativeStagedWrite,
    embeddingCache?: TableEmbeddingFunctionCache,
  ) {
    this.#inner = bindErrorTranslator(inner);
    this.#embeddingCache = embeddingCache;
  }

  /** The opaque identifier to pass to {@link Table.openWrite}. */
  get id(): string {
    return this.#inner.id;
  }

  /**
   * Stage rows without publishing a version. Empty input is a no-op.
   * Use a nonempty idempotency key for each task and reuse it for the same
   * data, order, and batching on retry. Enterprise uses byte-based chunking
   * with the configured byte limit. If changed input produces fewer parts,
   * the original trailing parts remain staged.
   *
   * On LanceDB Enterprise, this method rejects non-empty overwrite input
   * with top-level schema metadata before uploading any parts. Field and
   * nested field metadata are supported.
   */
  async add(data: Data, options?: { idempotencyKey?: string }): Promise<void> {
    const buffer = await addDataToBuffer(
      data,
      this.#inner.mode,
      () => this.#inner.inputSchema(),
      this.#embeddingCache,
    );
    await this.#inner.add(buffer, options?.idempotencyKey);
  }

  /**
   * Publish one version and return its number in an AddResult.
   * A write with no staged rows fails. Inspect the table if a completion
   * error reports an unknown outcome. On Embedded, a retry of a confirmed
   * commit returns the published version and resumes cleanup.
   */
  async commit(): Promise<AddResult> {
    return this.#inner.commit();
  }

  /**
   * Discard the staged write. Repeating an abort is safe. Current Enterprise
   * servers leave the unreferenced data files of aborted overwrites for storage
   * cleanup.
   */
  async abort(): Promise<void> {
    await this.#inner.abort();
  }
}

/**
 * A handle for reading changes between two pinned table versions.
 *
 * Created by {@link Table.delta}. Endpoints are fixed at creation; later writes
 * or tag moves do not change this delta.
 */
export class TableDelta {
  readonly #inner: NativeTableDelta;

  /**
   * Construct a table-delta handle. Internal use only.
   * @hidden
   */
  constructor(inner: NativeTableDelta) {
    this.#inner = bindErrorTranslator(inner);
  }

  /** The exclusive start version, as an exact u64 bigint. */
  get beginVersion(): bigint {
    return this.#inner.beginVersion();
  }

  /** The inclusive end version, as an exact u64 bigint. */
  get endVersion(): bigint {
    return this.#inner.endVersion();
  }

  /** Stream rows inserted in `(beginVersion, endVersion]`. */
  insertedRows(): TableDeltaReader {
    return tableDeltaReader(() => this.#inner.insertedRows());
  }

  /** Stream rows updated in `(beginVersion, endVersion]`. */
  updatedRows(): TableDeltaReader {
    return tableDeltaReader(() => this.#inner.updatedRows());
  }

  /** Stream inserted and updated rows in `(beginVersion, endVersion]`. */
  upsertedRows(): TableDeltaReader {
    return tableDeltaReader(() => this.#inner.upsertedRows());
  }

  /**
   * Stream checkpoint values of rows present at begin and absent at end.
   * Values and column names come from the begin snapshot, not the last
   * version before deletion. Omit columns for all user columns, or use
   * an empty list for IDs alone. The reader appends `_rowid`.
   */
  deletedRows(options?: { columns?: readonly string[] }): TableDeltaReader {
    const requested = options?.columns;
    if (requested !== undefined && !Array.isArray(requested)) {
      throw new TypeError("columns must be an array of column names");
    }
    const columns = requested === undefined ? undefined : [...requested];
    return tableDeltaReader(() => this.#inner.deletedRows(columns));
  }

  /** Stream deleted row IDs. Each batch has one `_rowid: uint64` column. */
  deletedRowIds(): TableDeltaReader {
    return tableDeltaReader(() => this.#inner.deletedRowIds());
  }

  /** List readable transactions committed in `(beginVersion, endVersion]`. */
  async listTransactions(): Promise<TableDeltaTransaction[]> {
    const transactions = await this.#inner.listTransactions();
    return transactions.map(toTableDeltaTransaction);
  }
}

function toTableDeltaTransaction(
  transaction: NativeTableDeltaTransaction,
): TableDeltaTransaction {
  return {
    readVersion: transaction.readVersion,
    uuid: transaction.uuid,
    operation: transaction.operation,
    tag: transaction.tag ?? undefined,
    transactionProperties: transaction.transactionProperties ?? undefined,
  };
}

function toNativeDeltaRef(value: DeltaVersion): NativeDeltaRef {
  if (typeof value === "string") {
    if (value.length === 0) {
      throw new Error("delta tag must be a non-empty string");
    }
    return { tag: value };
  }
  if (typeof value === "bigint") {
    if (value <= 0n) {
      throw new Error("delta version must be a positive u64 bigint");
    }
    return { version: value };
  }
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(
      "delta version must be a positive safe integer; use bigint for larger versions",
    );
  }
  return { version: BigInt(value) };
}

function tableDeltaReader(
  open: () => Promise<NativeBatchIterator>,
): TableDeltaReader {
  return new TableDeltaReaderImpl(open);
}

class TableDeltaReaderImpl implements TableDeltaReader {
  readonly #open: () => Promise<NativeBatchIterator>;
  #setup?: Promise<NativeBatchIterator>;
  #schema?: Schema;
  #schemaSetup?: Promise<Schema>;
  #iterator?: AsyncIterator<RecordBatch>;
  #error?: unknown;
  #done = false;
  #pullQueue: Promise<void> = Promise.resolve();

  constructor(open: () => Promise<NativeBatchIterator>) {
    this.#open = open;
  }

  [Symbol.asyncIterator](): AsyncIterator<RecordBatch> {
    return this;
  }

  async schema(): Promise<Schema> {
    if (this.#schema !== undefined) {
      return this.#schema;
    }
    if (this.#error !== undefined) {
      throw this.#error;
    }
    if (this.#schemaSetup === undefined) {
      this.#schemaSetup = this.#loadSchema();
    }
    return this.#schemaSetup;
  }

  async #loadSchema(): Promise<Schema> {
    try {
      const native = await this.#getNative();
      const schema = tableFromIPC(await native.schema()).schema;
      this.#schema = schema;
      return schema;
    } catch (error) {
      return this.#fail(error);
    }
  }

  next(): Promise<IteratorResult<RecordBatch>> {
    return this.#serialize(() => this.#pull());
  }

  async return(): Promise<IteratorResult<RecordBatch>> {
    await this.#serialize(async () => {
      this.#done = true;
      await this.#release();
    });
    return { done: true, value: undefined };
  }

  async throw(error?: unknown): Promise<IteratorResult<RecordBatch>> {
    await this.#serialize(async () => {
      this.#done = true;
      await this.#release();
    });
    throw error;
  }

  async #pull(): Promise<IteratorResult<RecordBatch>> {
    if (this.#error !== undefined) {
      throw this.#error;
    }
    if (this.#done) {
      return { done: true, value: undefined };
    }

    // Capture the schema before polling the reader's shared native iterator.
    await this.schema();
    try {
      const result = await this.#getIterator().next();
      if (result.done) {
        this.#done = true;
        await this.#release();
      }
      return result;
    } catch (error) {
      return this.#fail(error);
    }
  }

  #getIterator(): AsyncIterator<RecordBatch> {
    if (this.#iterator === undefined) {
      this.#iterator = RecordBatchIterator(this.#getNative())[
        Symbol.asyncIterator
      ]();
    }
    return this.#iterator;
  }

  async #getNative(): Promise<NativeBatchIterator> {
    if (this.#error !== undefined) {
      throw this.#error;
    }
    if (this.#done) {
      throw new Error("table delta reader is already consumed");
    }
    if (this.#setup === undefined) {
      try {
        this.#setup = this.#open();
      } catch (error) {
        return this.#fail(error);
      }
    }
    try {
      return bindErrorTranslator(await this.#setup);
    } catch (error) {
      return this.#fail(error);
    }
  }

  async #fail(error: unknown): Promise<never> {
    if (this.#error === undefined) {
      this.#done = true;
      this.#error = error;
      await this.#release();
    }
    throw this.#error;
  }

  async #release(): Promise<void> {
    const iterator = this.#iterator;
    const setup = this.#setup;
    this.#iterator = undefined;
    this.#setup = undefined;
    if (iterator === undefined && setup !== undefined) {
      // `schema()` opened the stream, but no batch was read.
      await closeNativeBatches(setup);
    }
    if (iterator?.return !== undefined) {
      try {
        await iterator.return();
      } catch {
        // The native stream already failed or completed; releasing the
        // reference is enough.
      }
    }
  }

  #serialize<T>(operation: () => Promise<T>): Promise<T> {
    const next = this.#pullQueue.then(operation, operation);
    this.#pullQueue = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }
}

/**
 * Contents of a table branch.
 *
 * This is the shape released in 0.41.0. Newer fields exposed by
 * {@link Branches.list} are declared on {@link ListedBranchContents} so that
 * values and interfaces written against the released shape remain assignable.
 */
export interface BranchContents {
  /** Branch this branch was forked from. Absent for direct forks of `main`. */
  parentBranch?: string;
  /** Version on the parent branch this branch was forked from. */
  parentVersion: number;
  /** Size in bytes of the branch's manifest file. */
  manifestSize: number;
}

/**
 * Branch contents as returned by {@link Branches.list}, with the newer
 * `createAt` and `metadata` fields guaranteed to be present.
 */
export interface ListedBranchContents extends BranchContents {
  /** Branch creation time in Unix seconds. */
  createAt: number;
  /** Application-defined string metadata. */
  metadata: Record<string, string>;
}

/**
 * Runtime class of the branch contents returned by {@link Branches.list}.
 * Returned instances pass `instanceof BranchContents` checks.
 */
export const BranchContents: (new () => BranchContents) & {
  prototype: BranchContents;
} = NativeBranchContents;

/**
 * Branch manager for a {@link Table}.
 *
 * Unlike tags, `create` and `checkout` return a new {@link Table} handle scoped
 * to the branch; writes on it do not affect `main`.
 */
export class Branches {
  #inner: NativeBranches;

  /**
   * Construct a Branches manager. Internal use only.
   * @hidden
   */
  constructor(inner: NativeBranches) {
    this.#inner = bindErrorTranslator(inner);
  }

  /**
   * List all branches, mapping name to branch metadata.
   *
   * Every entry always carries `createAt` (the branch creation time in Unix
   * seconds) and `metadata` (a string map), in addition to the fork source.
   */
  async list(): Promise<Record<string, ListedBranchContents>> {
    const branches = await this.#inner.list();
    for (const contents of Object.values(branches)) {
      exposeOwnAccessors(contents, [
        "parentBranch",
        "parentVersion",
        "createAt",
        "manifestSize",
        "metadata",
      ]);
    }
    return branches;
  }

  /**
   * Create a branch from a tag and return a handle scoped to it.
   *
   * @param name Name of the new branch.
   * @param options Named source. `fromTag` keeps the tag's branch and version.
   * @example
   * ```typescript
   * const branches = await table.branches();
   * const branch = await branches.create("exp", { fromTag: "baseline" });
   * ```
   */
  async create(name: string, options: CreateBranchOptions): Promise<Table>;
  /**
   * Create a branch and return a handle scoped to it.
   *
   * @param name Name of the new branch.
   * @param fromRef Source branch to fork from. Defaults to `main`.
   * @param fromVersion A specific version on `fromRef`. Defaults to latest.
   */
  async create(
    name: string,
    fromRef?: string,
    fromVersion?: number,
  ): Promise<Table>;
  async create(
    name: string,
    fromRefOrOptions?: string | CreateBranchOptions,
    fromVersion?: number,
  ): Promise<Table> {
    if (typeof fromRefOrOptions === "object" && fromRefOrOptions !== null) {
      // The public options shape only adds `fromTag`. Forward any runtime
      // `fromRef`/`fromVersion` fields so the native check remains the single
      // authority for rejecting mixed sources before `main` normalization.
      const options = fromRefOrOptions as CreateBranchOptions & {
        fromRef?: string;
        fromVersion?: number;
      };
      if (typeof options.fromTag !== "string") {
        throw new Error("branch source options must include fromTag");
      }
      return new LocalTable(
        await this.#inner.create(
          name,
          options.fromRef,
          fromVersion ?? options.fromVersion,
          options.fromTag,
        ),
      );
    }
    validateNonNegativeInteger(fromVersion ?? undefined, "fromVersion");
    return new LocalTable(
      await this.#inner.create(name, fromRefOrOptions, fromVersion),
    );
  }

  /**
   * Check out an existing branch and return a handle scoped to it.
   *
   * With `version` set, the returned handle is pinned to that version of the
   * branch (a read-only, detached view); otherwise it tracks the branch's
   * latest and stays writable.
   */
  async checkout(name: string, version?: number): Promise<Table> {
    validateNonNegativeInteger(version ?? undefined, "version");
    return new LocalTable(await this.#inner.checkout(name, version));
  }

  /** Delete a branch. */
  async delete(name: string): Promise<void> {
    return await this.#inner.delete(name);
  }

  /** Compare a branch against main without modifying either branch. */
  async diff(fromBranch: string): Promise<BranchDiff> {
    return (await this.#inner.diff(fromBranch)) as unknown as BranchDiff;
  }

  /**
   * Cherry-pick a branch onto main.
   *
   * Set `dryRun` to `true` to preview. A failed cherry-pick resolves
   * with `status: "failed"` instead of throwing.
   *
   * @param fromBranch Branch to cherry-pick from.
   * @param dryRun When true, only preview. Defaults to false.
   */
  async cherryPick(
    fromBranch: string,
    dryRun: boolean = false,
  ): Promise<CherryPickResult> {
    return (await this.#inner.cherryPick(
      fromBranch,
      dryRun,
    )) as unknown as CherryPickResult;
  }
}

function validateOffsets(offsets: readonly number[]): void {
  offsets.forEach((offset, index) => {
    if (!(Number.isSafeInteger(offset) && offset >= 0)) {
      throw new Error(
        `Offset at index ${index} must be a non-negative safe integer, got ${String(offset)}`,
      );
    }
  });
}

/** N-API Option maps missing values to undefined. Collapse those to null. */
function toBlobFiles(
  files: readonly (
    | Parameters<typeof BlobFile.fromNative>[0]
    | null
    | undefined
  )[],
): (BlobFile | null)[] {
  return files.map((file) => (file == null ? null : BlobFile.fromNative(file)));
}

function rowIdsToBigInts(rowIds: readonly (bigint | number)[]): bigint[] {
  return rowIds.map(rowIdToBigInt);
}

function rowIdToBigInt(id: bigint | number): bigint {
  if (typeof id === "bigint") {
    return id;
  }
  if (!Number.isInteger(id)) {
    throw new Error("Row id must be an integer (or bigint)");
  }
  if (id < 0) {
    throw new Error("Row id cannot be negative");
  }
  if (!Number.isSafeInteger(id)) {
    throw new Error("Row id is too large for number; use bigint instead");
  }
  return BigInt(id);
}

function validateIndexOptions(options?: OptimizeIndicesOptions): void {
  const supported = new Set([
    "numThreads",
    "numIndicesToMerge",
    "enablePartitionRebalancing",
    "indexNames",
    "retrain",
    "maxRowsPerTask",
    "maxRowsPerSegment",
    "maxRowsToConsolidate",
  ]);
  for (const key of Object.keys(options ?? {})) {
    if (!supported.has(key)) {
      throw new Error(`Unsupported index option: ${key}`);
    }
  }
}

function validateCompactionOptions(options?: CompactionOptions): void {
  // JavaScript callers can supply extra keys that TypeScript would reject.
  // Refuse them before the native binding can silently discard a work limit.
  const supported = new Set([
    "targetRowsPerFragment",
    "maxSourceRows",
    "ioBufferSize",
    "batchSize",
  ]);
  for (const key of Object.keys(options ?? {})) {
    if (!supported.has(key)) {
      throw new Error(`Unsupported compaction option: ${key}`);
    }
  }
}

async function toNativePrewarmDataOptions(options?: PrewarmDataOptions) {
  validatePrewarmDataOptions(options);
  return options === undefined
    ? undefined
    : {
        ...options,
        parameters:
          options.parameters === undefined
            ? undefined
            : await toParameterBuffer(options.parameters),
      };
}

function validatePrewarmDataOptions(options?: PrewarmDataOptions): void {
  for (const key of Object.keys(options ?? {})) {
    if (!["columns", "filter", "concurrency", "parameters"].includes(key)) {
      throw new Error(`Unsupported data prewarm option: ${key}`);
    }
  }
}

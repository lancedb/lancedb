// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
import {
  Data,
  Schema,
  fromDataToBuffer,
  isArrowTable,
  tableFromIPC,
} from "./arrow";
import { type TableEmbeddingFunctionCache } from "./embedding/cache";
import { parseEmbeddingMetadata } from "./embedding/registry";
import { bindErrorTranslator } from "./errors";
import { Expr, filterToSql } from "./expr";
import { MergeResult, NativeMergeInsertBuilder } from "./native";

const mergeInsertEmbeddingCaches = new WeakMap<
  MergeInsertBuilder,
  TableEmbeddingFunctionCache
>();

/** @ignore */
export function createMergeInsertBuilder(
  native: NativeMergeInsertBuilder,
  schema: Schema | Promise<Schema> | undefined,
  schemaBytes?: Promise<Buffer>,
  embeddingCache?: TableEmbeddingFunctionCache,
): MergeInsertBuilder {
  const builder = new MergeInsertBuilder(native, schema, schemaBytes);
  if (embeddingCache !== undefined) {
    mergeInsertEmbeddingCaches.set(builder, embeddingCache);
  }
  return builder;
}

/** A builder used to create and run a merge insert operation */
export class MergeInsertBuilder {
  #native: NativeMergeInsertBuilder;
  #schema: Schema | Promise<Schema> | undefined;
  #schemaBytes?: Promise<Buffer>;

  /** Construct a MergeInsertBuilder. __Internal use only.__ */
  constructor(
    native: NativeMergeInsertBuilder,
    schema: Schema | Promise<Schema> | undefined,
    schemaBytes?: Promise<Buffer>,
  ) {
    this.#native = bindErrorTranslator(native);
    this.#schema = schema;
    this.#schemaBytes = schemaBytes;
    if (schema instanceof Promise) {
      schema.catch(() => undefined);
    }
    if (schemaBytes !== undefined) {
      schemaBytes.catch(() => undefined);
    }
  }

  /**
   * Rows that exist in both the source table (new data) and
   * the target table (old data) will be updated, replacing
   * the old row with the corresponding matching row.
   *
   * If there are multiple matches then the behavior is undefined.
   * Currently this causes multiple copies of the row to be created
   * but that behavior is subject to change.
   *
   * An optional condition may be specified.  If it is, then only
   * matched rows that satisfy the condition will be updated.  Any
   * rows that do not satisfy the condition will be left as they
   * are.  Failing to satisfy the condition does not cause a
   * "matched row" to become a "not matched" row.
   *
   * The condition should be an SQL string.  Use the prefix
   * target. to refer to rows in the target table (old data)
   * and the prefix source. to refer to rows in the source
   * table (new data).
   *
   * For example, "target.last_update < source.last_update"
   */
  whenMatchedUpdateAll(options?: { where: string }): MergeInsertBuilder {
    return createMergeInsertBuilder(
      this.#native.whenMatchedUpdateAll(options?.where),
      this.#schema,
      this.#schemaBytes,
      mergeInsertEmbeddingCaches.get(this),
    );
  }
  /**
   * Rows that exist only in the source table (new data) should
   * be inserted into the target table.
   */
  whenNotMatchedInsertAll(): MergeInsertBuilder {
    return createMergeInsertBuilder(
      this.#native.whenNotMatchedInsertAll(),
      this.#schema,
      this.#schemaBytes,
      mergeInsertEmbeddingCaches.get(this),
    );
  }
  /**
   * Rows that exist only in the target table (old data) will be
   * deleted.  An optional condition can be provided to limit what
   * data is deleted.
   *
   * @param options.where - An optional condition to limit what data is deleted,
   * as an SQL string or an expression built with {@link col}
   */
  whenNotMatchedBySourceDelete(options?: {
    where: string | Expr;
  }): MergeInsertBuilder {
    return createMergeInsertBuilder(
      this.#native.whenNotMatchedBySourceDelete(filterToSql(options?.where)),
      this.#schema,
      this.#schemaBytes,
      mergeInsertEmbeddingCaches.get(this),
    );
  }

  /**
   * Controls the join and write strategy for the merge operation.
   *
   * When `true` (the default), the operation can use scalar indexes on the join
   * keys when the operation supports the indexed path and all join keys have
   * usable indexes. When a partial-column update actually takes this path, it
   * patches the supplied non-key columns, rewriting those columns for every row
   * in each fragment containing a match.
   *
   * An indexed partial update preserves index coverage on the join keys, but indexes
   * on the rewritten non-key columns, including vector indexes, lose coverage in the
   * patched fragments. Newly written rows, including inserted rows and full-row
   * replacements, are not covered by existing indexes until the indexes are
   * optimized.
   *
   * When `false`, the operation performs a full-scan join and rewrites matched rows
   * by deleting and appending them. This can also happen with `true`, for example
   * when a join key lacks a usable index or a partial-column update includes a
   * blob column. Any full-scan plan can materialize the entire target table on the
   * hash-join build side and exhaust the server on large tables. The default flag
   * alone is not a memory safeguard. Do not treat `false` as a general-purpose
   * row-rewrite switch.
   *
   * See [Lance merge insert write modes](https://docs.rs/lance/latest/lance/dataset/write/merge_insert/enum.MergeInsertWriteMode.html)
   * for the tradeoffs between rewriting rows and rewriting columns.
   *
   * @param useIndex - Whether to allow index use for the merge. Defaults to `true`.
   */
  useIndex(useIndex: boolean): MergeInsertBuilder {
    return createMergeInsertBuilder(
      this.#native.useIndex(useIndex),
      this.#schema,
      this.#schemaBytes,
      mergeInsertEmbeddingCaches.get(this),
    );
  }
  /**
   * Control RTE routing for this merge.
   *
   * By default (unset), a `mergeInsert` on a table with an RTE write spec is
   * routed through Lance's MemWAL shard writer, and a table without one uses the
   * standard path.
   *
   * @param enable - `true` forces RTE routing and errors if the table has no
   * RTE write spec. `false` forces the standard write path even when a spec is set.
   */
  useRTE(enable: boolean): MergeInsertBuilder {
    return createMergeInsertBuilder(
      this.#native.useRTE(enable),
      this.#schema,
      this.#schemaBytes,
      mergeInsertEmbeddingCaches.get(this),
    );
  }
  /**
   * Controls how an LSM merge checks that its input targets a single shard.
   *
   * When a table has an RTE write spec, every row in a `mergeInsert` call must
   * route to the same shard. When `true` (the default), every row is inspected
   * to verify this. When `false`, only the first row is inspected and the
   * shard it routes to is used for the whole input — a faster path for callers
   * that have already pre-sharded their input. Has no effect on tables without
   * an RTE write spec.
   *
   * @param validateSingleShard - Whether to check every row routes to one shard. Defaults to `true`.
   */
  validateSingleShard(validateSingleShard: boolean): MergeInsertBuilder {
    return createMergeInsertBuilder(
      this.#native.validateSingleShard(validateSingleShard),
      this.#schema,
      this.#schemaBytes,
      mergeInsertEmbeddingCaches.get(this),
    );
  }
  /**
   * Executes the merge insert operation
   *
   * @returns {Promise<MergeResult>} the merge result
   */
  async execute(
    data: Data,
    execOptions?: Partial<WriteExecutionOptions>,
  ): Promise<MergeResult> {
    const retries = execOptions?.retries;
    const timeoutMs = execOptions?.timeoutMs;
    const allowExternalBlobOutsideBases =
      execOptions?.allowExternalBlobOutsideBases;

    if (
      retries !== undefined &&
      (!Number.isInteger(retries) || retries < 0 || retries > 255)
    ) {
      throw new Error("retries must be an integer between 0 and 255");
    }
    if (
      timeoutMs !== undefined &&
      (!Number.isInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0xffffffff)
    ) {
      throw new Error("timeoutMs must be an integer between 0 and 4294967295");
    }
    let schema: Schema;
    let schemaTrusted = false;
    if (this.#schemaBytes !== undefined) {
      schema = tableFromIPC(await this.#schemaBytes).schema;
      schemaTrusted = true;
    } else if (this.#schema instanceof Promise) {
      schema = await this.#schema;
      this.#schema = schema; // In case of future calls
    } else if (this.#schema !== undefined) {
      schema = this.#schema;
    } else {
      schema = tableFromIPC(await this.#native.schema()).schema;
      schemaTrusted = true;
    }

    const embeddingCache = mergeInsertEmbeddingCaches.get(this);
    if (embeddingCache !== undefined) {
      const fullEmbeddings = schema.metadata.get("embedding_functions");
      embeddingCache.retain(
        fullEmbeddings === undefined
          ? []
          : parseEmbeddingMetadata(fullEmbeddings).map(
              (entry) => entry.vectorColumn,
            ),
      );
    }

    const buffer = await fromDataToBuffer(
      data,
      undefined,
      mergeSourceSchema(data, schema),
      schemaTrusted || embeddingCache !== undefined
        ? {
            ...(schemaTrusted ? { schemaTrusted: true } : {}),
            ...(embeddingCache !== undefined ? { embeddingCache } : {}),
          }
        : undefined,
    );
    return await this.#native.execute(
      buffer,
      retries,
      timeoutMs,
      allowExternalBlobOutsideBases,
    );
  }
}

/**
 * The schema of the columns a merge writes: those supplied in `data` and the
 * vector columns embedded from them. Validate record input against this schema
 * so columns that a partial update leaves out keep their existing values.
 */
function mergeSourceSchema(data: Data, schema: Schema): Schema {
  const embeddings = schema.metadata.get("embedding_functions");
  const arrow = isArrowTable(data);
  if (arrow && embeddings === undefined) {
    return schema;
  }
  const columns = new Set(
    arrow
      ? data.schema.fields.map((field) => field.name)
      : data.flatMap((row) =>
          Object.entries(row)
            .filter(([, value]) => value !== undefined)
            .map(([name]) => name),
        ),
  );
  if (columns.size === 0) {
    return schema;
  }
  const active =
    embeddings === undefined
      ? []
      : parseEmbeddingMetadata(embeddings).filter((embedding) =>
          columns.has(embedding.sourceColumn),
        );
  const metadata = new Map(schema.metadata);
  if (active.length > 0) {
    metadata.set("embedding_functions", JSON.stringify(active));
  } else {
    metadata.delete("embedding_functions");
  }
  const activeVectorColumns = new Set(
    active.map((embedding) => embedding.vectorColumn),
  );
  const fields = schema.fields.filter(
    ({ name }) => columns.has(name) || activeVectorColumns.has(name),
  );
  return new Schema(fields, metadata);
}

export interface WriteExecutionOptions {
  /**
   * Maximum time to run the operation before cancelling it, in milliseconds.
   *
   * When set, `timeoutMs` must be an integer from `0` to `4294967295`.
   * Non-integer, negative, or out-of-range values are rejected with an error
   * instead of truncating or wrapping.
   *
   * By default, there is a 30-second timeout that is only enforced after the
   * first attempt. This is to prevent spending too long retrying to resolve
   * conflicts. For example, if a write attempt takes 20 seconds and fails,
   * the second attempt will be cancelled after 10 seconds, hitting the
   * 30-second timeout. However, a write that takes one hour and succeeds on the
   * first attempt will not be cancelled.
   *
   * When this is set, the timeout is enforced on all attempts, including the first.
   * For remote tables this is sent as a server execution timeout. It does not
   * extend HTTP read or proxy idle timeouts, or prove that a failed request did
   * not commit.
   */
  timeoutMs?: number;

  /**
   * Override the remote retry budget for this execution only (an integer from
   * 0 to 255). Use `execute(data, { retries: 0 })` to disable even retries after
   * precommit conflicts (409) or rate limits (429). This does not change
   * connection-wide/read budgets or local transaction conflict retries.
   *
   * By default, remote calls use the connection's `clientConfig.retryConfig`
   * ({@link RetryConfig}). Its `statuses` (also set through
   * `LANCE_CLIENT_RETRY_STATUSES`) selects candidates within the retry budget;
   * it never permits replay of ambiguous merge outcomes. In particular, 502,
   * ordinary 503, and 504 are never replayed, even if configured. Reconcile table
   * contents before manually repeating a merge whose commit outcome is unknown.
   */
  retries?: number;

  /**
   * Whether blob URIs outside registered external bases may be written.
   *
   * Defaults to `false` and applies to this execution only. This option is
   * supported only in LanceDB Embedded; LanceDB Enterprise returns an error
   * when it is enabled. An enabled write stores the absolute URI reference
   * without registering a base or copying the external object into the
   * database. The object must remain accessible when the blob is read later.
   *
   * Has no effect on writes routed through an RTE write spec, which already
   * store these URIs without it.
   */
  allowExternalBlobOutsideBases?: boolean;
}

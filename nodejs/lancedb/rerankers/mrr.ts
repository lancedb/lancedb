// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { RecordBatch, Table } from "apache-arrow";
import {
  fromBufferToRecordBatch,
  fromRecordBatchToBuffer,
  fromTableToBuffer,
} from "../arrow";
import { bindErrorTranslator, materializeLanceError } from "../errors";
import { MrrReranker as NativeMRRReranker } from "../native";
import { sanitizeTable } from "../sanitize";

/** Score columns returned by {@link MRRReranker}. */
export type MrrReturnScore = "relevance" | "all";

/** Configuration options for {@link MRRReranker}. */
export interface MRRRerankerOptions {
  /** Weight given to vector search results (between `0.0` and `1.0`, default `0.5`). */
  weightVector?: number;
  /**
   * Weight given to full-text search results (between `0.0` and `1.0`, default `0.5`).
   * `weightVector + weightFts` must equal `1.0` within `1e-6`.
   */
  weightFts?: number;
  /**
   * Which score columns to return: `"relevance"` (default) keeps only
   * `_relevance_score`, while `"all"` keeps `_distance`, `_score`, and
   * `_relevance_score`.
   */
  returnScore?: MrrReturnScore;
}

/**
 * Reranks hybrid and multi-vector search results using Mean Reciprocal Rank (MRR).
 *
 * Works with both Embedded and Enterprise tables because fusion runs
 * client-side after retrieval. Existing `_relevance_score`
 * columns are replaced.
 *
 * @hideconstructor
 */
export class MRRReranker {
  private inner: NativeMRRReranker;

  /** @ignore */
  constructor(inner: NativeMRRReranker) {
    this.inner = bindErrorTranslator(inner);
  }

  /**
   * Create an MRR reranker with an options object.
   *
   * @example
   * ```ts
   * import { rerankers } from "@lancedb/lancedb";
   *
   * const reranker = await rerankers.MRRReranker.create({
   *   weightVector: 0.7,
   *   weightFts: 0.3,
   *   returnScore: "all",
   * });
   * ```
   */
  public static create(options?: MRRRerankerOptions): Promise<MRRReranker>;
  /**
   * Create an MRR reranker with positional parameters.
   *
   * @param weightVector Weight given to vector search results (between `0.0` and `1.0`, default `0.5`).
   * @param weightFts Weight given to full-text search results (between `0.0` and `1.0`, default `0.5`).
   * @param returnScore `"relevance"` (default) or `"all"`.
   */
  public static create(
    weightVector?: number,
    weightFts?: number,
    returnScore?: MrrReturnScore,
  ): Promise<MRRReranker>;
  public static async create(
    weightVectorOrOptions?: number | MRRRerankerOptions,
    weightFts?: number,
    returnScore?: MrrReturnScore,
  ): Promise<MRRReranker> {
    const options =
      typeof weightVectorOrOptions === "number" ||
      weightVectorOrOptions === undefined
        ? { weightVector: weightVectorOrOptions, weightFts, returnScore }
        : weightVectorOrOptions;

    try {
      return new MRRReranker(
        await NativeMRRReranker.tryNew(
          options.weightVector,
          options.weightFts,
          options.returnScore,
        ),
      );
    } catch (error) {
      throw materializeLanceError(error);
    }
  }

  /**
   * Combine vector and full-text search results using weighted Mean Reciprocal Rank.
   * Each row contributes `weight / rank` at its first one-based position in each leg.
   * Ties break deterministically by ascending `_rowid`.
   */
  async rerankHybrid(
    query: string,
    vecResults: RecordBatch,
    ftsResults: RecordBatch,
  ): Promise<RecordBatch> {
    const buffer = await this.inner.rerankHybrid(
      query,
      await fromRecordBatchToBuffer(vecResults),
      await fromRecordBatchToBuffer(ftsResults),
    );
    const recordBatch = await fromBufferToRecordBatch(buffer);
    if (recordBatch === null) {
      throw new Error("Expected an Arrow record batch from the MRR reranker");
    }
    return recordBatch;
  }

  /**
   * Fuse ranked results from separate vector searches on the same table snapshot
   * using Mean Reciprocal Rank. Pass one Arrow table or record batch per search.
   * Fields must match, including nullability. Use `.withRowId()` to include a
   * non-null UInt64 `_rowid` column.
   *
   * Each row contributes `1 / rank` once per list at its first one-based rank.
   * Scores are divided by `results.length` (ignoring `weightVector` and
   * `weightFts`) and sorted by descending `_relevance_score`, then ascending
   * `_rowid`. By default the first occurrence supplies each row's data. Pass
   * `{ deduplicate: false }` to keep every occurrence with its fused score.
   * When `returnScore` is `"relevance"`, `_distance` and `_score` are dropped.
   *
   * @example
   * ```ts
   * import { rerankers } from "@lancedb/lancedb";
   *
   * const lists = await Promise.all(
   *   vectors.map(v => table.vectorSearch(v).withRowId().limit(10).toArrow()),
   * );
   * const reranker = await rerankers.MRRReranker.create();
   * const fused = await reranker.rerankMultivector(lists);
   * ```
   */
  async rerankMultivector(
    results: readonly (Table | RecordBatch)[],
    options: { deduplicate?: boolean } = {},
  ): Promise<RecordBatch> {
    const buffers = await Promise.all(
      results.map((result) => {
        // Materialize Arrow view columns the same way for both input shapes.
        const table =
          "batches" in result
            ? result
            : { schema: result.schema, batches: [result] };
        return fromTableToBuffer(sanitizeTable(table));
      }),
    );
    const buffer = await this.inner.rerankMultivector(
      buffers,
      options.deduplicate ?? true,
    );
    const recordBatch = await fromBufferToRecordBatch(buffer);
    if (recordBatch === null) {
      throw new Error("Expected an Arrow record batch from the MRR reranker");
    }
    return recordBatch;
  }
}

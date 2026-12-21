// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { RecordBatch, Table } from "apache-arrow";
import {
  fromBufferToRecordBatch,
  fromRecordBatchToBuffer,
  fromTableToBuffer,
} from "../arrow";
import { bindErrorTranslator, materializeLanceError } from "../errors";
import { RrfReranker as NativeRRFReranker } from "../native";
import { sanitizeTable } from "../sanitize";

/**
 * Reranks the results using the Reciprocal Rank Fusion (RRF) algorithm.
 *
 * @hideconstructor
 */
export class RRFReranker {
  private inner: NativeRRFReranker;

  /** @ignore */
  constructor(inner: NativeRRFReranker) {
    this.inner = bindErrorTranslator(inner);
  }

  /**
   * Creates an RRF reranker.
   *
   * @param k The constant used in the RRF formula. Must be greater than 0 and
   * finite as a 32-bit float (it is passed to the native reranker as an `f32`).
   * `0`, and positive values that round to `0` as a 32-bit float (such as
   * `1e-50`), are rejected; pass a positive `k` such as the default `60`.
   * @throws If `k` is not greater than 0 or is not finite as a 32-bit float.
   */
  public static async create(k: number = 60) {
    try {
      return new RRFReranker(
        await NativeRRFReranker.tryNew(new Float32Array([k])),
      );
    } catch (error) {
      throw materializeLanceError(error);
    }
  }

  /** Score vector search results by their one-based rank. */
  async rerankVector(
    query: string,
    results: RecordBatch,
  ): Promise<RecordBatch> {
    const buffer = await this.inner.rerankVector(
      query,
      await fromRecordBatchToBuffer(results),
    );
    const recordBatch = await fromBufferToRecordBatch(buffer);
    if (recordBatch === null) {
      throw new Error("Expected an Arrow record batch from the RRF reranker");
    }
    return recordBatch;
  }

  /**
   * Fuse ranked results from separate vector searches on the same table snapshot.
   * Pass one Arrow table or record batch per search. Fields must match,
   * including nullability. Use `.withRowId()` to include a UInt64 `_rowid`
   * column with no missing values.
   *
   * Each row contributes once per list at its first one-based rank. Results
   * sort by descending `_relevance_score`, then ascending `_rowid`.
   * By default the first occurrence supplies each row's data. Pass
   * `{ deduplicate: false }` to keep every occurrence with its fused score.
   *
   * @example
   * ```ts
   * import { rerankers } from "@lancedb/lancedb";
   *
   * const lists = await Promise.all(
   *   vectors.map(v => table.vectorSearch(v).withRowId().limit(10).toArrow()),
   * );
   * const reranker = await rerankers.RRFReranker.create();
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
      throw new Error("Expected an Arrow record batch from the RRF reranker");
    }
    return recordBatch;
  }

  /** Score full-text search results by their one-based rank. */
  async rerankFts(query: string, results: RecordBatch): Promise<RecordBatch> {
    const buffer = await this.inner.rerankFts(
      query,
      await fromRecordBatchToBuffer(results),
    );
    const recordBatch = await fromBufferToRecordBatch(buffer);
    if (recordBatch === null) {
      throw new Error("Expected an Arrow record batch from the RRF reranker");
    }
    return recordBatch;
  }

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

    return recordBatch as RecordBatch;
  }
}

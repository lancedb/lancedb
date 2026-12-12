// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { RecordBatch } from "apache-arrow";
import { fromBufferToRecordBatch, fromRecordBatchToBuffer } from "../arrow";
import { RrfReranker as NativeRRFReranker } from "../native";

/**
 * Reranks the results using the Reciprocal Rank Fusion (RRF) algorithm.
 *
 * @hideconstructor
 */
export class RRFReranker {
  private inner: NativeRRFReranker;

  /** @ignore */
  constructor(inner: NativeRRFReranker) {
    this.inner = inner;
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
    return new RRFReranker(
      await NativeRRFReranker.tryNew(new Float32Array([k])),
    );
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

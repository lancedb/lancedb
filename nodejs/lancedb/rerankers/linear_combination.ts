// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { RecordBatch } from "apache-arrow";
import { fromBufferToRecordBatch, fromRecordBatchToBuffer } from "../arrow";
import { bindErrorTranslator, materializeLanceError } from "../errors";
import { LinearCombinationReranker as NativeLinearCombinationReranker } from "../native";

/** Score columns returned by {@link LinearCombinationReranker}. */
export type LinearCombinationReturnScore = "relevance" | "all";

/** Configuration options for {@link LinearCombinationReranker}. */
export interface LinearCombinationRerankerOptions {
  /** Weight given to the vector score (between 0 and 1, default `0.7`). */
  weight?: number;
  /** Penalty distance assigned when a result is missing from one leg (default `1.0`). */
  fill?: number;
  /**
   * Which score columns to return: `"relevance"` (default) keeps only
   * `_relevance_score`, while `"all"` keeps `_distance`, `_score`, and
   * `_relevance_score`.
   */
  returnScore?: LinearCombinationReturnScore;
}

/**
 * Reranks hybrid search results using a weighted linear combination of
 * inverted vector distances and full-text search scores.
 *
 * @hideconstructor
 */
export class LinearCombinationReranker {
  private inner: NativeLinearCombinationReranker;

  /** @ignore */
  constructor(inner: NativeLinearCombinationReranker) {
    this.inner = bindErrorTranslator(inner);
  }

  /**
   * Create a linear combination reranker with an options object.
   *
   * @example
   * ```ts
   * import { rerankers } from "@lancedb/lancedb";
   *
   * const reranker = await rerankers.LinearCombinationReranker.create({
   *   weight: 0.7,
   *   fill: 1.0,
   *   returnScore: "all",
   * });
   * ```
   */
  public static create(
    options?: LinearCombinationRerankerOptions,
  ): Promise<LinearCombinationReranker>;
  /**
   * Create a linear combination reranker with positional parameters.
   *
   * @param weight Weight given to the vector score (between 0 and 1, default `0.7`).
   * @param fill Penalty distance assigned when a result is missing from one leg (default `1.0`).
   * @param returnScore `"relevance"` (default) or `"all"`.
   */
  public static create(
    weight?: number,
    fill?: number,
    returnScore?: LinearCombinationReturnScore,
  ): Promise<LinearCombinationReranker>;
  public static async create(
    weightOrOptions: number | LinearCombinationRerankerOptions = {},
    fill?: number,
    returnScore?: LinearCombinationReturnScore,
  ): Promise<LinearCombinationReranker> {
    let weight: number | undefined;
    let resolvedFill: number | undefined;
    let resolvedReturnScore: LinearCombinationReturnScore | undefined;

    if (typeof weightOrOptions === "number") {
      weight = weightOrOptions;
      resolvedFill = fill;
      resolvedReturnScore = returnScore;
    } else if (weightOrOptions !== undefined) {
      weight = weightOrOptions.weight;
      resolvedFill = weightOrOptions.fill;
      resolvedReturnScore = weightOrOptions.returnScore;
    }

    try {
      return new LinearCombinationReranker(
        await NativeLinearCombinationReranker.tryNew(
          weight,
          resolvedFill,
          resolvedReturnScore,
        ),
      );
    } catch (error) {
      throw materializeLanceError(error);
    }
  }

  /** Combine vector and full-text search results using weighted linear combination. */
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
      throw new Error(
        "Expected an Arrow record batch from the linear combination reranker",
      );
    }
    return recordBatch;
  }
}

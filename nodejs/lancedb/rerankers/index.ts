// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { RecordBatch, Schema } from "apache-arrow";

export * from "./linear_combination";
export * from "./mrr";
export * from "./rrf";

/** Reranks vector, full-text, or hybrid search results. */
export interface Reranker {
  /**
   * Combine the vector and full-text results of a hybrid search.
   *
   * `_distance` and `_score` arrive normalized to the range 0 to 1, where a
   * `_distance` of 0 and a `_score` of 1 are best. Equal full-text scores all
   * become 1. Scores that differ by 0.0001 or more cover the whole range, so the
   * lowest one becomes 0. For a smaller spread, the best score becomes 1 and the
   * differences are divided by the largest absolute score or the spread,
   * whichever is greater, so typical scores all stay close to 1. Distances
   * follow the same rules, with the best one at 0.
   *
   * A low `_score` marks the worst text match in the list, not a missing one, so
   * a fixed cutoff can treat similar queries differently.
   */
  rerankHybrid(
    query: string,
    vecResults: RecordBatch,
    ftsResults: RecordBatch,
  ): Promise<RecordBatch>;

  /** Rerank one vector result list. The query string is empty for vector queries. */
  rerankVector?(query: string, results: RecordBatch): Promise<RecordBatch>;

  /** Rerank one full-text result list using the original search query. */
  rerankFts?(query: string, results: RecordBatch): Promise<RecordBatch>;

  /**
   * Declare the output fields for vector or full-text reranking. The default
   * keeps the input fields and appends a non-nullable Float32
   * `_relevance_score` field.
   */
  outputSchema?(input: Schema): Schema | Promise<Schema>;
}

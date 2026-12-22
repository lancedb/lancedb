// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { RecordBatch, Schema } from "apache-arrow";

export * from "./linear_combination";
export * from "./mrr";
export * from "./rrf";

/** Reranks vector, full-text, or hybrid search results. */
export interface Reranker {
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

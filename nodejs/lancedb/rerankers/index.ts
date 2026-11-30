// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { RecordBatch, Schema } from "apache-arrow";

export * from "./rrf";

/** Reranks vector or hybrid search results. */
export interface Reranker {
  rerankHybrid(
    query: string,
    vecResults: RecordBatch,
    ftsResults: RecordBatch,
  ): Promise<RecordBatch>;

  /** Rerank one vector result list. The query string is empty for vector queries. */
  rerankVector?(query: string, results: RecordBatch): Promise<RecordBatch>;

  /**
   * Declare the output fields for vector reranking. The default keeps the
   * input fields and appends a non-nullable Float32 `_relevance_score` field.
   */
  outputSchema?(input: Schema): Schema | Promise<Schema>;
}

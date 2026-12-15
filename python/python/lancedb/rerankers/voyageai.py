# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import os
from functools import cached_property
from typing import Optional

import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import Reranker
from .util import validate_document_indices


class VoyageAIReranker(Reranker):
    """
    Reranks the results using the VoyageAI Rerank API.
    https://docs.voyageai.com/docs/reranker

    Rows with null values in ``column`` are omitted from the reranked results.

    Parameters
    ----------
    model_name : str
        The name of the cross encoder model to use. Current models are rerank-3
        and rerank-3-lite. Older models rerank-2.5, rerank-2.5-lite, rerank-2
        and rerank-2-lite are still accepted. See
        https://docs.voyageai.com/docs/reranker.
    column : str, default "text"
        The name of the column to use as input to the cross encoder model.
    top_n : int, default None
        The number of results to return. If None, will return all results.
    return_score : str, default "relevance"
        options are "relevance" or "all".
    api_key : str, default None
        The API key to use. If None, will use the VOYAGE_API_KEY environment variable.
    truncation : Optional[bool], default True
        Whether to truncate inputs that exceed the model's context length; passed
        to VoyageAI's rerank call.
    """

    def __init__(
        self,
        model_name: str,
        column: str = "text",
        top_n: Optional[int] = None,
        return_score="relevance",
        api_key: Optional[str] = None,
        truncation: Optional[bool] = True,
    ):
        super().__init__(return_score)
        self.model_name = model_name
        self.column = column
        self.top_n = top_n
        self.api_key = api_key
        self.truncation = truncation

    def __str__(self):
        return f"VoyageAIReranker(model_name={self.model_name})"

    @cached_property
    def _client(self):
        voyageai = attempt_import_or_raise("voyageai")
        if os.environ.get("VOYAGE_API_KEY") is None and self.api_key is None:
            raise ValueError(
                "VOYAGE_API_KEY not set. Either set it in your environment or "
                "pass it as `api_key` argument to the VoyageAIReranker."
            )
        return voyageai.Client(
            api_key=self.api_key or os.environ.get("VOYAGE_API_KEY"),
        )

    def _rerank(self, result_set: pa.Table, query: str):
        if len(result_set) > 0 and result_set[self.column].null_count:
            # Voyage result indices refer to the documents actually sent.
            result_set = result_set.filter(result_set[self.column].is_valid())
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set
        docs = result_set[self.column].to_pylist()
        response = self._client.rerank(
            query=query,
            documents=docs,
            top_k=self.top_n,
            model=self.model_name,
            truncation=self.truncation,
        )
        results = (
            response.results
        )  # returns list (text, idx, relevance) attributes sorted descending by score
        if not results:
            return self._handle_empty_results(result_set.slice(0, 0))
        indices, scores = list(
            zip(*[(result.index, result.relevance_score) for result in results])
        )  # tuples
        validate_document_indices(indices, len(result_set))
        result_set = result_set.take(list(indices))
        # add the scores
        result_set = result_set.append_column(
            "_relevance_score", pa.array(scores, type=pa.float32())
        )
        result_set = self._sort_by_relevance_score(result_set)

        return result_set

    def rerank_hybrid(
        self,
        query: str,
        vector_results: pa.Table,
        fts_results: pa.Table,
    ):
        if self.score == "all":
            combined_results = self._merge_and_keep_scores(vector_results, fts_results)
        else:
            combined_results = self.merge_results(vector_results, fts_results)
        combined_results = self._rerank(combined_results, query)
        if self.score == "relevance":
            combined_results = self._keep_relevance_score(combined_results)

        return combined_results

    def rerank_vector(self, query: str, vector_results: pa.Table):
        vector_results = self._rerank(vector_results, query)
        if self.score == "relevance":
            vector_results = vector_results.drop_columns(["_distance"])
        return vector_results

    def rerank_fts(self, query: str, fts_results: pa.Table):
        fts_results = self._rerank(fts_results, query)
        if self.score == "relevance":
            fts_results = fts_results.drop_columns(["_score"])
        return fts_results

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import os
from functools import cached_property
from typing import Union

import pyarrow as pa

from .base import Reranker
from .util import validate_document_indices

API_URL = "https://api.assetfeed.com/api/v1/models/rerank"
MAX_DOCUMENTS = 100


class AssetFeedReranker(Reranker):
    """
    Reranks the results using the AssetFeed rerank API.
    https://assetfeed.com/models/reranker

    Rows with null values in ``column`` are omitted from the reranked results.

    Parameters
    ----------
    model_name : str, default "assetfeed/assetfeed-rerank-v1"
        The name of the reranker model to use.
    column : str, default "text"
        The name of the column to use as input to the reranker.
    top_n : int, default None
        The number of results to return. If None, will return all results.
    return_score : str, default "relevance"
        "relevance" or "all".
    api_key : str, default None
        The AssetFeed API key. If None, the ASSETFEED_API_KEY environment
        variable is used.
    """

    def __init__(
        self,
        model_name: str = "assetfeed/assetfeed-rerank-v1",
        column: str = "text",
        top_n: Union[int, None] = None,
        return_score="relevance",
        api_key: Union[str, None] = None,
    ):
        super().__init__(return_score)
        self.model_name = model_name
        self.column = column
        self.top_n = top_n
        self.api_key = api_key

    def __str__(self):
        return f"AssetFeedReranker(model_name={self.model_name})"

    @cached_property
    def _client(self):
        import requests

        api_key = self.api_key or os.environ.get("ASSETFEED_API_KEY")
        if not api_key:
            raise ValueError(
                "ASSETFEED_API_KEY not set. Either set it in your environment or "
                "pass it as `api_key` argument to the AssetFeedReranker."
            )
        session = requests.Session()
        session.headers.update(
            {"Authorization": f"Bearer {api_key}", "Accept-Encoding": "identity"}
        )
        return session

    def _rerank(self, result_set: pa.Table, query: str):
        if len(result_set) > 0 and result_set[self.column].null_count:
            # AssetFeed result indices refer to the documents actually sent.
            result_set = result_set.filter(result_set[self.column].is_valid())
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set
        docs = result_set[self.column].to_pylist()
        if len(docs) > MAX_DOCUMENTS:
            raise ValueError(
                f"AssetFeed reranks up to {MAX_DOCUMENTS} documents per request, "
                f"got {len(docs)}. Lower the search limit."
            )
        payload = {"model": self.model_name, "query": query, "documents": docs}
        if self.top_n is not None:
            payload["top_n"] = self.top_n
        response = self._client.post(API_URL, json=payload)  # type: ignore
        response.raise_for_status()
        results = response.json()["results"]
        if not results:
            return result_set.slice(0, 0).append_column(
                "_relevance_score", pa.array([], type=pa.float32())
            )
        indices, scores = zip(
            *[(item["index"], item["relevance_score"]) for item in results]
        )
        validate_document_indices(indices, len(result_set))
        result_set = result_set.take(list(indices))
        result_set = result_set.append_column(
            "_relevance_score", pa.array(scores, type=pa.float32())
        )
        return self._sort_by_relevance_score(result_set)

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

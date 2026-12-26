# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import os
from functools import cached_property
from typing import Union

import pyarrow as pa

from .base import Reranker
from .util import is_valid_relevance_score, validate_document_indices

API_URL = "https://api.jina.ai/v1/rerank"
REQUEST_TIMEOUT = 30


class JinaReranker(Reranker):
    """
    Reranks the results using the Jina Rerank API.
    https://jina.ai/reranker/

    Parameters
    ----------
    model_name : str, default "jina-reranker-v2-base-multilingual"
        The name of the cross reanker model to use
    column : str, default "text"
        The name of the column to use as input to the cross encoder model.
    top_n : int, default None
        The number of results to return. Must be a positive, non-boolean
        integer or None. If None, will return all results.
    api_key : str, default None
        The api key to access Jina API. Surrounding whitespace is stripped. If
        you pass None or a blank string, the JINA_API_KEY environment variable
        is used.

    Raises
    ------
    ValueError
        If top_n is invalid, api_key is neither a string nor None, or the API
        key is missing or blank.
    requests.HTTPError
        If the Jina API returns an unsuccessful HTTP response.
    requests.Timeout
        If the Jina API does not respond within 30 seconds.
    RuntimeError
        If the Jina API returns a successful response without valid rerank results.
    """

    def __init__(
        self,
        model_name: str = "jina-reranker-v2-base-multilingual",
        column: str = "text",
        top_n: Union[int, None] = None,
        return_score="relevance",
        api_key: Union[str, None] = None,
    ):
        super().__init__(return_score)
        if top_n is not None and (
            isinstance(top_n, bool) or not isinstance(top_n, int) or top_n <= 0
        ):
            raise ValueError("top_n must be a positive integer or None")
        self.model_name = model_name
        self.column = column
        self.top_n = top_n
        self.api_key = api_key

    def __str__(self):
        return f"JinaReranker(model_name={self.model_name})"

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name == "api_key":
            vars(self).pop("_client", None)

    @cached_property
    def _client(self):
        import requests

        if self.api_key is not None and not isinstance(self.api_key, str):
            raise ValueError("api_key must be a string or None")

        candidates = (self.api_key, os.environ.get("JINA_API_KEY"))
        api_key = next(
            (key.strip() for key in candidates if isinstance(key, str) and key.strip()),
            None,
        )
        if api_key is None:
            raise ValueError(
                "JINA_API_KEY not set. Either set it in your environment or "
                "pass it as `api_key` argument to the JinaReranker."
            )
        session = requests.Session()
        session.headers.update(
            {"Authorization": f"Bearer {api_key}", "Accept-Encoding": "identity"}
        )
        return session

    def _rerank(self, result_set: pa.Table, query: str):
        result_set = self._filter_null_documents(result_set, self.column)
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set
        docs = result_set[self.column].to_pylist()
        http_response = self._client.post(  # type: ignore
            API_URL,
            json={
                "query": query,
                "documents": docs,
                "model": self.model_name,
                "top_n": self.top_n,
            },
            timeout=REQUEST_TIMEOUT,
        )
        http_response.raise_for_status()
        try:
            response = http_response.json()
        except ValueError as exc:
            raise RuntimeError("Jina API returned a malformed rerank response") from exc
        body = response if isinstance(response, dict) else {}
        results = body.get("results")
        if not isinstance(results, list) or not all(
            isinstance(result, dict)
            and "index" in result
            and is_valid_relevance_score(result.get("relevance_score"))
            for result in results
        ):
            detail = body.get("detail")
            message = (
                detail
                if isinstance(detail, str) and detail.strip()
                else "Jina API returned a malformed rerank response"
            )
            raise RuntimeError(message)

        if not results:
            return self._handle_empty_results(result_set.slice(0, 0))

        indices, scores = list(
            zip(
                *[
                    (result["index"], float(result["relevance_score"]))
                    for result in results
                ]
            )
        )  # tuples
        validate_document_indices(indices, len(result_set))
        result_set = self._take_rows(result_set, list(indices))
        # add the scores
        result_set = self._set_relevance_scores(
            result_set, pa.array(scores, type=pa.float32())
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
        return self._drop_search_score(self._rerank(vector_results, query), "_distance")

    def rerank_fts(self, query: str, fts_results: pa.Table):
        return self._drop_search_score(self._rerank(fts_results, query), "_score")

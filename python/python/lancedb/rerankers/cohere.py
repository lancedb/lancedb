# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import os
from packaging.version import Version
from functools import cached_property
from typing import Union

import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import Reranker
from .util import is_valid_relevance_score, validate_document_indices


class CohereReranker(Reranker):
    """
    Reranks the results using the Cohere Rerank API.
    https://docs.cohere.com/docs/rerank-overview

    Rows with null values in ``column`` are omitted from the reranked results.

    Parameters
    ----------
    model_name : str, default "rerank-english-v3.0"
        The name of the Cohere Rerank model to use, for example
        rerank-english-v3.0 or rerank-multilingual-v3.0. See
        https://docs.cohere.com/docs/rerank for the current list.
    column : str, default "text"
        The name of the column to use as input to the cross encoder model.
    top_n : int, default None
        The number of results to return. If None, will return all results.
    return_score : str, default "relevance"
        Options are "relevance" or "all".
    api_key : str, default None
        The API key to use. Surrounding whitespace is stripped; if None or
        blank, uses the COHERE_API_KEY environment variable.
    """

    def __init__(
        self,
        model_name: str = "rerank-english-v3.0",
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
        return f"CohereReranker(model_name={self.model_name})"

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name == "api_key":
            vars(self).pop("_client", None)

    @cached_property
    def _client(self):
        cohere = attempt_import_or_raise("cohere")
        # ensure version is at least 0.5.0
        if hasattr(cohere, "__version__") and Version(cohere.__version__) < Version(
            "0.5.0"
        ):
            raise ValueError(
                f"cohere version must be at least 0.5.0, found {cohere.__version__}"
            )
        api_key = next(
            (
                k.strip()
                for k in (self.api_key, os.environ.get("COHERE_API_KEY"))
                if isinstance(k, str) and k.strip()
            ),
            None,
        )
        if api_key is None:
            raise ValueError(
                "COHERE_API_KEY not set. Either set it in your environment or "
                "pass it as `api_key` argument to the CohereReranker."
            )
        return cohere.Client(api_key)

    def _rerank(self, result_set: pa.Table, query: str):
        result_set = self._filter_null_documents(result_set, self.column)
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set
        docs = result_set[self.column].to_pylist()
        response = self._client.rerank(
            query=query,
            documents=docs,
            top_n=self.top_n,
            model=self.model_name,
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
        if any(not is_valid_relevance_score(score) for score in scores):
            raise ValueError("Cohere relevance_score must be a finite float32")
        result_set = self._take_rows(result_set, list(indices))
        # add the scores
        result_set = self._set_relevance_scores(
            result_set, pa.array([float(score) for score in scores], type=pa.float32())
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

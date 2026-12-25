# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
from functools import cached_property
from typing import Optional, Sequence

import pyarrow as pa

from .base import Reranker
from .util import is_valid_relevance_score, validate_document_indices


NVIDIA_HOSTED_BASE_URL = "https://ai.api.nvidia.com/v1/retrieval"
DEFAULT_MODEL = "nvidia/nemotron-3.5-rerank-8b"
MAX_PASSAGES = 512
REQUEST_TIMEOUT = 30


class NvidiaReranker(Reranker):
    """Rerank search results with NVIDIA's hosted API or a self-hosted NIM.

    Rows with null values in ``column`` are omitted from the reranked results.
    Requests are split into batches of at most 512 passages.

    Parameters
    ----------
    model_name : str, default "nvidia/nemotron-3.5-rerank-8b"
        NVIDIA model ID sent in the request body.
    column : str, default "text"
        Column containing the passages to rerank.
    top_n : int, default None
        Number of results to return. If None, all results are returned.
    return_score : str, default "relevance"
        Options are "relevance" or "all".
    api_key : str, default None
        Explicit API key. For NVIDIA's hosted API, ``NVIDIA_API_KEY`` is used
        when this is not set. Environment credentials are never sent to a
        custom ``base_url``.
    base_url : str, default None
        Self-hosted NIM base URL. It may end in ``/v1`` or a trailing slash.
        When omitted, the model-specific NVIDIA hosted endpoint is used.
    truncate : str, default "END"
        ``END`` truncates overlong passages; ``NONE`` asks the API to reject
        them.
    """

    def __init__(
        self,
        model_name: str = DEFAULT_MODEL,
        column: str = "text",
        top_n: Optional[int] = None,
        return_score: str = "relevance",
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        truncate: str = "END",
    ):
        super().__init__(return_score)
        if top_n is not None and (
            isinstance(top_n, bool) or not isinstance(top_n, int) or top_n <= 0
        ):
            raise ValueError("top_n must be a positive integer or None")
        if truncate not in {"NONE", "END"}:
            raise ValueError("truncate must be either 'NONE' or 'END'")
        if not isinstance(model_name, str) or not model_name.strip():
            raise ValueError("model_name must be a non-empty string")
        if base_url is not None and (
            not isinstance(base_url, str) or not base_url.strip()
        ):
            raise ValueError("base_url must be a non-empty string or None")
        self.model_name = model_name
        self.column = column
        self.top_n = top_n
        self.api_key = api_key
        self.base_url = base_url
        self.truncate = truncate

    def __str__(self):
        return f"NvidiaReranker(model_name={self.model_name})"

    @property
    def _url(self) -> str:
        if self.base_url is not None:
            base = self.base_url.rstrip("/")
            if base.endswith("/v1"):
                return f"{base}/ranking"
            return f"{base}/v1/ranking"
        # Hosted routes are /<publisher>/<model>; a bare model name is NVIDIA's.
        model_path = self.model_name.strip("/")
        if "/" not in model_path:
            model_path = f"nvidia/{model_path}"
        return f"{NVIDIA_HOSTED_BASE_URL}/{model_path}/reranking"

    @cached_property
    def _client(self):
        import requests

        return requests.Session()

    def _headers(self) -> dict[str, str]:
        # Resolved on every request, so changing base_url or api_key after a
        # call can never send NVIDIA_API_KEY to a custom endpoint.
        hosted = self.base_url is None
        api_key = self.api_key
        if not (isinstance(api_key, str) and api_key.strip()):
            api_key = os.environ.get("NVIDIA_API_KEY") if hosted else None
        if not (isinstance(api_key, str) and api_key.strip()):
            if hosted:
                raise ValueError(
                    "NVIDIA_API_KEY not set. Either set it in your environment or "
                    "pass it as `api_key` argument to the NvidiaReranker."
                )
            return {}
        return {"Authorization": f"Bearer {api_key.strip()}"}

    def _request_batch(
        self, query: str, passages: Sequence[Optional[str]]
    ) -> list[dict]:
        headers = self._headers()
        response = self._client.post(
            self._url,
            headers=headers,
            json={
                "model": self.model_name,
                "query": {"text": query},
                "passages": [{"text": text} for text in passages],
                "truncate": self.truncate,
            },
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        try:
            body = response.json()
        except ValueError as exc:
            raise RuntimeError(
                "NVIDIA API returned a malformed rerank response"
            ) from exc
        rankings = body.get("rankings") if isinstance(body, dict) else None
        if not isinstance(rankings, list):
            raise RuntimeError("NVIDIA API returned a malformed rerank response")
        if not all(
            isinstance(result, dict)
            and "index" in result
            and "logit" in result
            and is_valid_relevance_score(result["logit"])
            for result in rankings
        ):
            raise ValueError(
                "NVIDIA rankings must contain an index and a finite float32 logit"
            )
        indices = [result["index"] for result in rankings]
        validate_document_indices(indices, len(passages))
        if len(rankings) != len(passages):
            raise ValueError("NVIDIA must return one score for every passage")
        return rankings

    def _rerank(self, result_set: pa.Table, query: str) -> pa.Table:
        result_set = self._filter_null_documents(result_set, self.column)
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set

        documents = result_set[self.column].to_pylist()
        scores = [0.0] * len(documents)
        for start in range(0, len(documents), MAX_PASSAGES):
            batch = documents[start : start + MAX_PASSAGES]
            rankings = self._request_batch(query, batch)
            for ranking in rankings:
                scores[start + ranking["index"]] = float(ranking["logit"])

        result_set = self._set_relevance_scores(
            result_set, pa.array(scores, type=pa.float32())
        )
        result_set = self._sort_by_relevance_score(result_set)
        if self.top_n is not None:
            result_set = result_set.slice(0, self.top_n)
        return result_set

    def rerank_hybrid(
        self,
        query: str,
        vector_results: pa.Table,
        fts_results: pa.Table,
    ) -> pa.Table:
        if self.score == "all":
            combined_results = self._merge_and_keep_scores(vector_results, fts_results)
        else:
            combined_results = self.merge_results(vector_results, fts_results)
        combined_results = self._rerank(combined_results, query)
        if self.score == "relevance":
            combined_results = self._keep_relevance_score(combined_results)
        return combined_results

    def rerank_vector(self, query: str, vector_results: pa.Table) -> pa.Table:
        reranked = self._rerank(vector_results, query)
        if self.score == "relevance":
            reranked = self._keep_relevance_score(reranked)
        return reranked

    def rerank_fts(self, query: str, fts_results: pa.Table) -> pa.Table:
        reranked = self._rerank(fts_results, query)
        if self.score == "relevance":
            reranked = self._keep_relevance_score(reranked)
        return reranked

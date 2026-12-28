# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from collections.abc import Mapping
from functools import cached_property
import math
import os
import struct
from typing import Dict, Optional

import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import Reranker
from .util import validate_document_indices

DEFAULT_WATSONX_URL = "https://us-south.ml.cloud.ibm.com"


def _validate_positive_int(value: Optional[int], name: str) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _require_non_blank_str(value: object, name: str, hint: Optional[str] = None) -> str:
    if not isinstance(value, str) or not value.strip():
        message = f"`{name}` must be a non-empty string."
        if hint:
            message = f"{message} {hint}"
        raise ValueError(message)
    return value.strip()


def _non_blank_env(name: str) -> Optional[str]:
    value = os.environ.get(name)
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _parse_finite_score(value: object) -> float:
    if not isinstance(value, bool) and isinstance(value, (int, float)):
        try:
            score = float(value)
            if math.isfinite(struct.unpack("!f", struct.pack("!f", score))[0]):
                return score
        except OverflowError:
            pass
    raise ValueError("Each watsonx.ai rerank result must have a finite numeric 'score'")


class WatsonxReranker(Reranker):
    """
    Reranks the results using the IBM watsonx.ai Rerank API.

    Uses the ``ibm_watsonx_ai`` SDK (``Rerank.generate``) under the hood.

    Rows with null values in ``column`` are omitted from the reranked results.

    API Docs:
        https://cloud.ibm.com/docs/apis/watsonx-ai#text-rerank

    Supported rerank models:
        GET https://us-south.ml.cloud.ibm.com/ml/v1/foundation_model_specs?version=2026-12-20&filters=function_rerank
        Use the region from your service URL.

    ``_relevance_score`` calibration depends on the model.  Re-tune fixed score
    cutoffs when changing models, or pin ``model_name`` explicitly.

    Parameters
    ----------
    model_name : str, default "intfloat/multilingual-e5-large"
        The ID of the rerank model to use.  Query the model list API above for
        the models available in your service region.
    column : str, default "text"
        The name of the column to use as input to the reranker.
    top_n : int, optional
        Return only the top-n results. If ``None``, all results are returned.
    return_score : str, default "relevance"
        Options are ``"relevance"`` or ``"all"``.
    api_key : str, optional
        IBM Cloud API key.  Falls back to the ``WATSONX_API_KEY`` environment
        variable when not provided.
    project_id : str, optional
        watsonx.ai project ID.  Explicit value takes precedence over the
        ``WATSONX_PROJECT_ID`` environment variable.  Mutually exclusive with
        ``space_id`` — exactly one must be supplied.
    space_id : str, optional
        watsonx.ai deployment space ID.  Explicit value takes precedence over
        the ``WATSONX_SPACE_ID`` environment variable.  Mutually exclusive with
        ``project_id`` — exactly one must be supplied.
    url : str, optional
        watsonx.ai service URL.  Defaults to
        ``"https://us-south.ml.cloud.ibm.com"``.
    truncate_input_tokens : int, optional
        Truncate each input to this many tokens before scoring.  Passed
        directly to the ``parameters`` dict of ``Rerank.generate``.
    """

    def __init__(
        self,
        model_name: str = "intfloat/multilingual-e5-large",
        column: str = "text",
        top_n: Optional[int] = None,
        return_score: str = "relevance",
        api_key: Optional[str] = None,
        project_id: Optional[str] = None,
        space_id: Optional[str] = None,
        url: Optional[str] = None,
        truncate_input_tokens: Optional[int] = None,
    ):
        super().__init__(return_score)
        self.model_name = model_name
        self.column = column
        self.top_n = _validate_positive_int(top_n, "top_n")
        self.api_key = api_key
        self.project_id = project_id
        self.space_id = space_id
        self.url = url
        self.truncate_input_tokens = _validate_positive_int(
            truncate_input_tokens, "truncate_input_tokens"
        )

    def __str__(self) -> str:
        return f"WatsonxReranker(model_name={self.model_name})"

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name in {"model_name", "api_key", "project_id", "space_id", "url"}:
            vars(self).pop("_client", None)

    @cached_property
    def _client(self):
        ibm_watsonx_ai = attempt_import_or_raise("ibm_watsonx_ai")
        ibm_watsonx_ai_foundation_models = attempt_import_or_raise(
            "ibm_watsonx_ai.foundation_models"
        )

        # --- credentials ---
        if self.api_key is not None:
            api_key = _require_non_blank_str(
                self.api_key,
                "api_key",
                "Pass a valid `api_key` or omit it to use WATSONX_API_KEY.",
            )
        else:
            api_key = _non_blank_env("WATSONX_API_KEY")
            if not api_key:
                raise ValueError(
                    "WATSONX_API_KEY not set. Either set it in your environment or "
                    "pass it as `api_key` argument to WatsonxReranker."
                )

        url = (
            _require_non_blank_str(self.url, "url")
            if self.url is not None
            else DEFAULT_WATSONX_URL
        )

        # --- project_id / space_id (exactly one required) ---
        # Explicit field always wins; env vars are consulted only when neither
        # was passed explicitly, so a stray WATSONX_SPACE_ID never overrides an
        # explicit project_id and vice-versa.
        if self.project_id is None and self.space_id is None:
            # Neither was passed explicitly; fall back to env vars.
            project_id = _non_blank_env("WATSONX_PROJECT_ID")
            space_id = _non_blank_env("WATSONX_SPACE_ID")
        else:
            project_id = (
                _require_non_blank_str(
                    self.project_id,
                    "project_id",
                    "Pass a valid `project_id` or omit it to use "
                    "WATSONX_PROJECT_ID or WATSONX_SPACE_ID.",
                )
                if self.project_id is not None
                else None
            )
            space_id = (
                _require_non_blank_str(
                    self.space_id,
                    "space_id",
                    "Pass a valid `space_id` or omit it to use "
                    "WATSONX_PROJECT_ID or WATSONX_SPACE_ID.",
                )
                if self.space_id is not None
                else None
            )

        if project_id and space_id:
            raise ValueError("Provide either `project_id` or `space_id`, not both.")
        if not project_id and not space_id:
            raise ValueError(
                "Either WATSONX_PROJECT_ID or WATSONX_SPACE_ID must be set. "
                "Pass one as an argument to WatsonxReranker or set the corresponding "
                "environment variable."
            )

        credentials = ibm_watsonx_ai.Credentials(
            api_key=api_key,
            url=url,
        )

        kwargs: Dict = dict(model_id=self.model_name, credentials=credentials)
        if project_id:
            kwargs["project_id"] = project_id
        else:
            kwargs["space_id"] = space_id

        return ibm_watsonx_ai_foundation_models.Rerank(**kwargs)

    def _build_params(self) -> Dict:
        """Build the ``parameters`` dict forwarded to ``Rerank.generate``."""
        return_options: Dict = {"inputs": True}
        if self.top_n is not None:
            return_options["top_n"] = self.top_n
        params: Dict = {"return_options": return_options}
        if self.truncate_input_tokens is not None:
            params["truncate_input_tokens"] = self.truncate_input_tokens
        return params

    def _rerank(self, result_set: pa.Table, query: str) -> pa.Table:
        result_set = self._filter_null_documents(result_set, self.column)
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set

        docs = result_set[self.column].to_pylist()
        response = self._client.generate(
            query=query,
            inputs=docs,
            params=self._build_params(),
        )
        if not isinstance(response, Mapping):
            raise ValueError(
                "watsonx.ai rerank response must be a mapping with a 'results' list"
            )
        results = response.get("results")
        if not isinstance(results, list):
            raise ValueError("watsonx.ai rerank response must contain a 'results' list")
        if not results:
            return self._handle_empty_results(result_set.slice(0, 0))

        indices = []
        scores = []
        for item in results:
            if not isinstance(item, Mapping):
                raise ValueError("Each watsonx.ai rerank result must be a mapping")
            index = item.get("index")
            if isinstance(index, bool) or not isinstance(index, int):
                raise ValueError("Reranker returned an invalid document index")
            scores.append(_parse_finite_score(item.get("score")))
            indices.append(index)

        validate_document_indices(indices, len(result_set))
        result_set = self._take_rows(result_set, indices)
        result_set = self._set_relevance_scores(
            result_set, pa.array(scores, type=pa.float32())
        )
        return self._sort_by_relevance_score(result_set)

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
        return self._keep_relevance_score(combined_results)

    def rerank_vector(self, query: str, vector_results: pa.Table) -> pa.Table:
        return self._drop_search_score(self._rerank(vector_results, query), "_distance")

    def rerank_fts(self, query: str, fts_results: pa.Table) -> pa.Table:
        return self._drop_search_score(self._rerank(fts_results, query), "_score")

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from functools import cached_property
from typing import Optional

import pyarrow as pa
import pyarrow.compute as pc

from ..util import attempt_import_or_raise
from .base import Reranker
from .util import validate_document_indices


class BedrockReranker(Reranker):
    """Rerank search results with AWS Bedrock through LiteLLM.

    Install the optional dependency with ``pip install litellm``. AWS credentials
    are resolved by LiteLLM; configure credentials and ``AWS_REGION_NAME`` before
    searching. No credentials are stored on this reranker.

    Rows with null values in ``column`` are omitted from the reranked results.
    Empty results do not import LiteLLM or make a request.

    Parameters
    ----------
    model_name : str
        Bedrock foundation model ARN prefixed with ``bedrock/``, for example
        ``bedrock/arn:aws:bedrock:us-west-2::foundation-model/amazon.rerank-v1:0``
        or ``bedrock/arn:aws:bedrock:us-west-2::foundation-model/cohere.rerank-v3-5:0``.
    column : str, default "text"
        Column containing the documents to rerank.
    top_n : int, optional
        Maximum number of results to return. If None, return all candidates.
    return_score : str, default "relevance"
        Return only the relevance score, or "all" to retain search scores too.
    region_name : str, optional
        AWS region passed to LiteLLM as ``aws_region_name``. If None, let
        LiteLLM resolve the region from the environment.

    Examples
    --------
    >>> from lancedb.rerankers import BedrockReranker
    >>> reranker = BedrockReranker(
    ...     model_name=(
    ...         "bedrock/arn:aws:bedrock:us-west-2::foundation-model/"
    ...         "amazon.rerank-v1:0"
    ...     ),
    ...     region_name="us-west-2",
    ... )
    >>> # table.search("query").rerank(reranker=reranker).to_arrow()
    """

    def __init__(
        self,
        model_name: str,
        column: str = "text",
        top_n: Optional[int] = None,
        return_score: str = "relevance",
        region_name: Optional[str] = None,
    ):
        super().__init__(return_score)
        if (
            not isinstance(model_name, str)
            or not model_name.startswith("bedrock/arn:")
            or not model_name.removeprefix("bedrock/arn:").strip()
        ):
            raise ValueError(
                "model_name must be a Bedrock model ARN prefixed with bedrock/"
            )
        if top_n is not None and (type(top_n) is not int or top_n <= 0):
            raise ValueError("top_n must be a positive integer or None")
        if region_name is not None and (
            not isinstance(region_name, str) or not region_name.strip()
        ):
            raise ValueError("region_name must be a non-empty string or None")
        self.model_name = model_name
        self.column = column
        self.top_n = top_n
        self.region_name = region_name

    def __str__(self):
        return f"BedrockReranker(model_name={self.model_name})"

    @cached_property
    def _client(self):
        return attempt_import_or_raise("litellm")

    def _rerank(self, result_set: pa.Table, query: str) -> pa.Table:
        if len(result_set) > 0 and result_set[self.column].null_count:
            result_set = result_set.filter(result_set[self.column].is_valid())
        if len(result_set) == 0:
            return self._handle_empty_results(result_set)

        options = {}
        if self.region_name is not None:
            options["aws_region_name"] = self.region_name
        response = self._client.rerank(
            model=self.model_name,
            query=query,
            documents=result_set[self.column].to_pylist(),
            top_n=min(self.top_n or len(result_set), len(result_set)),
            **options,
        )
        results = getattr(response, "results", None)
        if not isinstance(results, list):
            raise ValueError("Bedrock returned an invalid results list")
        if not results:
            return self._handle_empty_results(result_set.slice(0, 0))
        try:
            indices = [item["index"] for item in results]
            scores = [item["relevance_score"] for item in results]
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError("Bedrock returned a malformed rerank result") from exc
        validate_document_indices(indices, len(result_set))
        if any(type(score) not in (int, float) for score in scores):
            raise ValueError("Bedrock returned a non-numeric relevance score")
        try:
            relevance = pa.array([float(score) for score in scores], type=pa.float32())
        except OverflowError as exc:
            raise ValueError("Bedrock returned a non-finite relevance score") from exc
        if not pc.all(pc.is_finite(relevance)).as_py():
            raise ValueError("Bedrock returned a non-finite relevance score")
        result_set = result_set.take(indices).append_column(
            "_relevance_score", relevance
        )
        return self._sort_by_relevance_score(result_set)

    def rerank_hybrid(
        self, query: str, vector_results: pa.Table, fts_results: pa.Table
    ) -> pa.Table:
        if self.score == "all":
            combined = self._merge_and_keep_scores(vector_results, fts_results)
        else:
            combined = self.merge_results(vector_results, fts_results)
        return self._keep_relevance_score(self._rerank(combined, query))

    def rerank_vector(self, query: str, vector_results: pa.Table) -> pa.Table:
        return self._keep_relevance_score(self._rerank(vector_results, query))

    def rerank_fts(self, query: str, fts_results: pa.Table) -> pa.Table:
        return self._keep_relevance_score(self._rerank(fts_results, query))

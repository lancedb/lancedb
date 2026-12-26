# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import json
import os
from collections.abc import Sequence
from functools import cached_property
from typing import Optional

import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import Reranker


class OpenaiReranker(Reranker):
    """
    Reranks the results using the OpenAI API.
    WARNING: This is a prompt based reranker that uses chat model that is
    not a dedicated reranker API. This should be treated as experimental.

    Parameters
    ----------
    model_name : str, default "gpt-5.6-sol"
        The name of the cross encoder model to use.
    column : str, default "text"
        The name of the column to use as input to the cross encoder model.
    return_score : str, default "relevance"
        options are "relevance" or "all".
    api_key : str, default None
        The API key to use. Surrounding whitespace is stripped; if omitted or
        blank, uses the OPENAI_API_KEY environment variable.
    """

    def __init__(
        self,
        model_name: str = "gpt-5.6-sol",
        column: str = "text",
        return_score="relevance",
        api_key: Optional[str] = None,
    ):
        super().__init__(return_score)
        self.model_name = model_name
        self.column = column
        self.api_key = api_key

    def __str__(self):
        return f"OpenaiReranker(model_name={self.model_name})"

    def _rerank(self, result_set: pa.Table, query: str):
        result_set = self._filter_null_documents(result_set, self.column)
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set
        docs = [
            {"index": index, "content": content}
            for index, content in enumerate(result_set[self.column].to_pylist())
        ]
        response = self._client.chat.completions.create(
            model=self.model_name,
            response_format={"type": "json_object"},
            messages=[
                {
                    "role": "system",
                    "content": (
                        "Rank each document's relevance to the query. Return a JSON "
                        "object with a documents array containing one entry per input. "
                        "Each entry must contain the original integer index and a "
                        "relevance_score from 0.0 to 1.0."
                    ),
                },
                {
                    "role": "user",
                    "content": json.dumps({"query": str(query), "documents": docs}),
                },
            ],
        )
        choices = getattr(response, "choices", None)
        if (
            not isinstance(choices, Sequence)
            or isinstance(choices, (str, bytes, bytearray))
            or not choices
        ):
            raise ValueError(
                "The model response must contain a non-empty sequence of choices"
            )
        message = getattr(choices[0], "message", None)
        content = getattr(message, "content", None)
        if not isinstance(content, str):
            raise ValueError("The model response must contain text content")
        try:
            payload = json.loads(content)
        except ValueError as exc:
            raise ValueError("The model response contains invalid JSON") from exc
        if not isinstance(payload, dict):
            raise ValueError("The model response must be a JSON object")
        results = payload.get("documents")
        if not isinstance(results, list) or any(
            not isinstance(result, dict) for result in results
        ):
            raise ValueError(
                "The model response must contain a 'documents' array of objects"
            )
        scores_by_index = {}
        for result in results:
            index = result.get("index")
            if type(index) is not int or not 0 <= index < len(docs):
                raise ValueError("The model returned an invalid document index")
            if index in scores_by_index:
                raise ValueError("The model returned a duplicate document index")
            score = result.get("relevance_score")
            if type(score) not in (int, float) or not 0 <= score <= 1:
                raise ValueError(
                    f"Model returned an invalid relevance_score for document {index}. "
                    "Expected a number between 0 and 1."
                )
            scores_by_index[index] = score
        missing = len(docs) - len(scores_by_index)
        if missing:
            raise ValueError(
                f"The model returned no relevance_score for {missing} of "
                f"{len(docs)} documents"
            )
        scores = [scores_by_index[index] for index in range(len(docs))]
        result_set = self._set_relevance_scores(
            result_set, pa.array(scores, type=pa.float32())
        )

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

        combined_results = self._sort_by_relevance_score(combined_results)

        return combined_results

    def rerank_vector(self, query: str, vector_results: pa.Table):
        vector_results = self._drop_search_score(
            self._rerank(vector_results, query), "_distance"
        )
        return self._sort_by_relevance_score(vector_results)

    def rerank_fts(self, query: str, fts_results: pa.Table):
        fts_results = self._drop_search_score(
            self._rerank(fts_results, query), "_score"
        )
        return self._sort_by_relevance_score(fts_results)

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name == "api_key":
            vars(self).pop("_client", None)

    @cached_property
    def _client(self):
        openai = attempt_import_or_raise(
            "openai"
        )  # TODO: force version or handle versions < 1.0
        api_key = next(
            (
                key.strip()
                for key in (self.api_key, os.environ.get("OPENAI_API_KEY"))
                if isinstance(key, str) and key.strip()
            ),
            None,
        )
        if api_key is None:
            raise ValueError(
                "OPENAI_API_KEY not set. Either set it in your environment or "
                "pass it as `api_key` argument to the OpenaiReranker."
            )
        return openai.OpenAI(api_key=api_key)

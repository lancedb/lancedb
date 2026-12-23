# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from functools import cached_property
from typing import Union

import numpy as np
import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import Reranker


class CrossEncoderReranker(Reranker):
    """
    Reranks the results using a cross encoder model. The cross encoder model is
    used to score the query and each result. The results are then sorted by the score.

    Rows with null values in ``column`` are omitted from the reranked results.

    Parameters
    ----------
    model_name : str, default "cross-encoder/ms-marco-TinyBERT-L-6"
        The name of the cross encoder model to use. See the sentence transformers
        documentation for a list of available models.
    column : str, default "text"
        The name of the column to use as input to the cross encoder model.
    device : str, default None
        The device to use for the cross encoder model. If None, will use "cuda"
        if available, otherwise "cpu".
    return_score : str, default "relevance"
        options are "relevance" or "all".
    trust_remote_code : bool, default True
        If True, will trust the remote code to be safe. If False, will not trust
        the remote code and will not run it
    batch_size : int, default 32
        The positive number of query-passage pairs scored per forward pass.
    **kwargs
        Additional keyword arguments passed to
        ``sentence_transformers.CrossEncoder``, for example ``max_length`` or
        ``model_kwargs={"torch_dtype": "bfloat16"}``.
    """

    def __init__(
        self,
        model_name: str = "cross-encoder/ms-marco-TinyBERT-L-6",
        column: str = "text",
        device: Union[str, None] = None,
        return_score="relevance",
        trust_remote_code: bool = True,
        batch_size: int = 32,
        **kwargs,
    ):
        super().__init__(return_score)
        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or batch_size < 1
        ):
            raise ValueError("batch_size must be a positive integer")
        torch = attempt_import_or_raise("torch")
        self.model_name = model_name
        self.column = column
        self.device = device
        self.trust_remote_code = trust_remote_code
        self.batch_size = batch_size
        self.kwargs = kwargs
        if self.device is None:
            self.device = "cuda" if torch.cuda.is_available() else "cpu"

    def __str__(self):
        return f"CrossEncoderReranker(model_name={self.model_name})"

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name in {"model_name", "device", "trust_remote_code", "kwargs"}:
            self.__dict__.pop("model", None)

    @cached_property
    def model(self):
        sbert = attempt_import_or_raise("sentence_transformers")
        # Allows overriding the automatically selected device
        cross_encoder = sbert.CrossEncoder(
            self.model_name,
            device=self.device,
            trust_remote_code=self.trust_remote_code,
            **self.kwargs,
        )

        return cross_encoder

    def _rerank(self, result_set: pa.Table, query: str):
        result_set = self._filter_null_documents(result_set, self.column)
        result_set = self._handle_empty_results(result_set)
        if len(result_set) == 0:
            return result_set
        passages = result_set[self.column].to_pylist()
        cross_inp = [[query, passage] for passage in passages]
        predictions = self.model.predict(cross_inp, batch_size=self.batch_size)
        if np.ma.is_masked(predictions):
            raise ValueError("Cross-encoder returned a masked score")
        # Mixed Python sequences promote booleans to numeric scores.
        if isinstance(predictions, (list, tuple)) and any(
            isinstance(value, (bool, np.bool_))
            for value in np.asarray(predictions, dtype=object).flat
        ):
            raise ValueError("Cross-encoder scores cannot be boolean")
        scores = np.asarray(predictions)
        if scores.shape == (len(passages), 1):
            scores = scores[:, 0]
        if scores.shape != (len(passages),):
            raise ValueError("Cross-encoder must return one score per document")
        if scores.dtype.kind not in "fiu" or not np.all(
            np.isfinite(scores) & (np.abs(scores) <= np.finfo(np.float32).max)
        ):
            raise ValueError("Cross-encoder scores must be finite float32 values")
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
        # sort the results by _score
        if self.score == "relevance":
            combined_results = self._keep_relevance_score(combined_results)

        combined_results = self._sort_by_relevance_score(combined_results)

        return combined_results

    def rerank_vector(self, query: str, vector_results: pa.Table):
        vector_results = self._rerank(vector_results, query)
        if self.score == "relevance" and "_distance" in vector_results.column_names:
            vector_results = vector_results.drop_columns(["_distance"])

        vector_results = self._sort_by_relevance_score(vector_results)
        return vector_results

    def rerank_fts(self, query: str, fts_results: pa.Table):
        fts_results = self._rerank(fts_results, query)
        if self.score == "relevance" and "_score" in fts_results.column_names:
            fts_results = fts_results.drop_columns(["_score"])

        fts_results = self._sort_by_relevance_score(fts_results)
        return fts_results

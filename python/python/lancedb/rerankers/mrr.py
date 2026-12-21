# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from typing import Union, List, TYPE_CHECKING
import pyarrow as pa
import numpy as np

from collections import defaultdict
from .base import Reranker
from .util import vector_results_to_tables

if TYPE_CHECKING:
    from ..table import LanceVectorQueryBuilder


class MRRReranker(Reranker):
    """
    Reranks the results using Mean Reciprocal Rank (MRR) algorithm based
    on the scores of vector and FTS search.
    Algorithm reference - https://en.wikipedia.org/wiki/Mean_reciprocal_rank

    MRR calculates the average of reciprocal ranks across different search results.
    For each document, it computes the reciprocal of its rank in each system,
    then takes the mean of these reciprocal ranks as the final score.
    A repeated row ID contributes only its first rank within each list.

    Parameters
    ----------
    weight_vector : float, default 0.5
        Weight for vector search results (0.0 to 1.0). Booleans are rejected.
    weight_fts : float, default 0.5
        Weight for FTS search results (0.0 to 1.0). Booleans are rejected.
        Note: `weight_vector + weight_fts` must equal 1.0 (within 1e-6).
    return_score : str, default "relevance"
        Options are "relevance" or "all"
        The type of score to return. If "relevance", will return only the relevance
        score. If "all", will return all scores from the vector and FTS search along
        with the relevance score.

    Raises
    ------
    ValueError
        If either weight is a boolean, outside `[0.0, 1.0]`, or if
        `weight_vector + weight_fts` does not equal `1.0` (within `1e-6`).
        The same checks run on attribute assignment, so each assignment must
        preserve the combined sum; to change both weights, construct a new
        `MRRReranker(weight_vector=..., weight_fts=...)`.
    """

    def __init__(
        self,
        weight_vector: float = 0.5,
        weight_fts: float = 0.5,
        return_score="relevance",
    ):
        self._validate_weight("weight_vector", weight_vector)
        self._validate_weight("weight_fts", weight_fts)
        if abs(weight_vector + weight_fts - 1.0) > 1e-6:
            raise ValueError("weight_vector + weight_fts must equal 1.0")

        super().__init__(return_score)
        self._weight_vector = weight_vector
        self._weight_fts = weight_fts

    @staticmethod
    def _validate_weight(name: str, value: float) -> None:
        if isinstance(value, (bool, np.bool_)) or not (0.0 <= value <= 1.0):
            raise ValueError(f"{name} must be between 0.0 and 1.0")

    @property
    def weight_vector(self) -> float:
        return self._weight_vector

    @weight_vector.setter
    def weight_vector(self, value: float) -> None:
        self._validate_weight("weight_vector", value)
        if abs(value + self._weight_fts - 1.0) > 1e-6:
            raise ValueError("weight_vector + weight_fts must equal 1.0")
        self._weight_vector = value

    @property
    def weight_fts(self) -> float:
        return self._weight_fts

    @weight_fts.setter
    def weight_fts(self, value: float) -> None:
        self._validate_weight("weight_fts", value)
        if abs(self._weight_vector + value - 1.0) > 1e-6:
            raise ValueError("weight_vector + weight_fts must equal 1.0")
        self._weight_fts = value

    def __str__(self):
        return (
            f"MRRReranker(weight_vector={self.weight_vector}, "
            f"weight_fts={self.weight_fts})"
        )

    def rerank_hybrid(
        self,
        query: str,  # noqa: F821
        vector_results: pa.Table,
        fts_results: pa.Table,
    ):
        final_mrr_scores = defaultdict(float)
        for results, weight in (
            (vector_results, self.weight_vector),
            (fts_results, self.weight_fts),
        ):
            for rank, result_id in self._rank_fusion_ranks(results):
                final_mrr_scores[result_id] += weight / rank

        return self._fuse_hybrid(vector_results, fts_results, final_mrr_scores)

    def rerank_multivector(
        self,
        vector_results: Union[List[pa.Table], List["LanceVectorQueryBuilder"]],
        query: str = None,
        deduplicate: bool = True,
    ):
        """
        Reranks the results from multiple vector searches using MRR algorithm.
        Each vector search result is treated as a separate ranking system,
        and MRR calculates the mean of reciprocal ranks across all systems.
        This cannot reuse rerank_hybrid because MRR semantics require treating
        each vector result as a separate ranking system.

        Set `deduplicate=False` to keep all result rows with their fused scores.
        Rank fusion requires a non-null `_rowid` for every row in either mode.
        """
        vector_results = vector_results_to_tables(vector_results)

        if not all("_rowid" in result.column_names for result in vector_results):
            raise ValueError(
                "'_rowid' is required for deduplication. "
                "add _rowid to search results like this: "
                "`search().with_row_id(True)`"
            )

        mrr_score_map = defaultdict(list)

        for result_table in vector_results:
            for rank, result_id in self._rank_fusion_ranks(result_table):
                reciprocal_rank = 1.0 / rank
                mrr_score_map[result_id].append(reciprocal_rank)

        # MRR averages the reciprocal rank across *all* ranking systems, treating
        # a system in which a document does not appear as a reciprocal rank of 0.
        # We therefore divide by the total number of systems, not by the number of
        # systems the document happens to appear in -- otherwise a document found
        # by a single ranking would outrank one ranked highly by every system,
        # defeating the purpose of fusing the rankings.
        num_systems = len(vector_results)
        final_mrr_scores = {}
        for result_id, reciprocal_ranks in mrr_score_map.items():
            mean_rr = float(np.sum(reciprocal_ranks)) / num_systems
            final_mrr_scores[result_id] = mean_rr

        combined = pa.concat_tables(
            [self._drop_relevance_scores(result) for result in vector_results],
            **self._concat_tables_args,
        )
        if deduplicate:
            combined = self._deduplicate(combined)

        combined_row_ids = combined["_rowid"].to_pylist()

        relevance_scores = [final_mrr_scores[row_id] for row_id in combined_row_ids]
        combined = self._set_relevance_scores(
            combined, pa.array(relevance_scores, type=pa.float32())
        )
        combined = self._sort_by_relevance_score(combined)

        if self.score == "relevance":
            combined = self._keep_relevance_score(combined)

        return combined

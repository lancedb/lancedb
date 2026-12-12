# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from typing import Union, List, TYPE_CHECKING
import pyarrow as pa

from collections import defaultdict
from .base import Reranker

if TYPE_CHECKING:
    from ..table import LanceVectorQueryBuilder


class RRFReranker(Reranker):
    """
    Rerank vector, full-text, or hybrid search results using Reciprocal Rank
    Fusion (RRF). Each list contributes `1 / (K + rank)` per row, with ranks
    starting at 1. A single list keeps its input order.

    For vector reranking, run independent searches one query vector at a time.
    Multiple query vectors against a multivector column form one ranked list.

    Parameters
    ----------
    K : int, default 60
        The constant used in RRF formula. Research suggests K=60 is
        near-optimal, but the choice is not critical.
    return_score : str, default "relevance"
        Whether to return only "_relevance_score" or "all" scores
        including "_distance" and "_score".

    Raises
    ------
    ValueError
        If `K` is not greater than 0.

    Examples
    --------
    For a vector query, pass the query text to the builder when supplying a
    precomputed vector. Full-text and hybrid queries already have query text.

    ```python
    reranker = RRFReranker(K=60)
    vector = table.search(query_vector).rerank(reranker, query_string=query).to_arrow()
    fts = table.search(query, query_type="fts").rerank(reranker).to_arrow()
    ```

    References
    ----------
    Cormack et al. (2009). "Reciprocal rank fusion outperforms condorcet
    and individual rank learning methods." SIGIR '09.
    https://plg.uwaterloo.ca/~gvcormac/cormacksigir09-rrf.pdf
    """

    def __init__(self, K: int = 60, return_score="relevance"):
        if not K > 0:
            raise ValueError("K must be greater than 0")
        super().__init__(return_score)
        self.K = K

    def __str__(self):
        return f"RRFReranker(K={self.K})"

    def _rerank_list(self, results: pa.Table) -> pa.Table:
        scores = pa.array(
            [1 / (rank + self.K) for rank in range(1, len(results) + 1)],
            type=pa.float32(),
        )
        return self._keep_relevance_score(
            results.append_column("_relevance_score", scores)
        )

    def rerank_vector(self, query: str, vector_results: pa.Table) -> pa.Table:
        """Score vector search results in rank order."""
        return self._rerank_list(vector_results)

    def rerank_fts(self, query: str, fts_results: pa.Table) -> pa.Table:
        """Score full-text search results in rank order."""
        return self._rerank_list(fts_results)

    def rerank_hybrid(
        self,
        query: str,  # noqa: F821
        vector_results: pa.Table,
        fts_results: pa.Table,
    ):
        vector_ids = vector_results["_rowid"].to_pylist() if vector_results else []
        fts_ids = fts_results["_rowid"].to_pylist() if fts_results else []
        rrf_score_map = defaultdict(float)

        # Calculate RRF score of each result
        for ids in [vector_ids, fts_ids]:
            for i, result_id in enumerate(ids, 1):
                rrf_score_map[result_id] += 1 / (i + self.K)

        # Sort the results based on RRF score. With return_score="all", a row found
        # by both searches must keep its `_distance` and its `_score`.
        if self.score == "all":
            combined_results = self._merge_and_keep_scores(vector_results, fts_results)
        else:
            combined_results = self.merge_results(vector_results, fts_results)
        combined_row_ids = combined_results["_rowid"].to_pylist()
        relevance_scores = [rrf_score_map[row_id] for row_id in combined_row_ids]
        combined_results = combined_results.append_column(
            "_relevance_score", pa.array(relevance_scores, type=pa.float32())
        )
        combined_results = self._sort_by_relevance_score(combined_results)

        if self.score == "relevance":
            combined_results = self._keep_relevance_score(combined_results)

        return combined_results

    def rerank_multivector(
        self,
        vector_results: Union[List[pa.Table], List["LanceVectorQueryBuilder"]],
        query: str = None,
        deduplicate: bool = True,
    ):
        """
        Combine the ranked lists from multiple vector searches using RRF.

        Set `deduplicate=False` to keep all result rows with their fused scores.
        Rank fusion requires a non-null `_rowid` for every row in either mode.
        """
        if not vector_results:
            raise ValueError("vector_results must not be empty")

        # Make sure all elements are of the same type
        if not all(isinstance(v, type(vector_results[0])) for v in vector_results):
            raise ValueError(
                "All elements in vector_results should be of the same type"
            )

        # avoid circular import
        if type(vector_results[0]).__name__ == "LanceVectorQueryBuilder":
            vector_results = [result.to_arrow() for result in vector_results]
        elif not isinstance(vector_results[0], pa.Table):
            raise ValueError(
                "vector_results should be a list of pa.Table or LanceVectorQueryBuilder"
            )

        # _rowid is required for RRF reranking
        if not all("_rowid" in result.column_names for result in vector_results):
            raise ValueError(
                "'_rowid' is required for deduplication. \
                    add _rowid to search results like this: \
                    `search().with_row_id(True)`"
            )
        if any(result["_rowid"].null_count for result in vector_results):
            raise ValueError("'_rowid' must not contain nulls for rank fusion")

        # RRF ranks each result list on its own, so a document's rank is its
        # position within the list it came from, not within the concatenation.
        rrf_score_map = defaultdict(float)
        for result in vector_results:
            for i, result_id in enumerate(result["_rowid"].to_pylist(), 1):
                rrf_score_map[result_id] += 1 / (i + self.K)

        combined = pa.concat_tables(vector_results, **self._concat_tables_args)
        if deduplicate:
            combined = self._deduplicate(combined)
        relevance_scores = [
            rrf_score_map[row_id] for row_id in combined["_rowid"].to_pylist()
        ]
        combined = combined.append_column(
            "_relevance_score", pa.array(relevance_scores, type=pa.float32())
        )
        combined = self._sort_by_relevance_score(combined)

        if self.score == "relevance":
            combined = self._keep_relevance_score(combined)

        return combined

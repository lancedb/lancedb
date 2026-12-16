# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import math

import pyarrow as pa

from .base import Reranker


class LinearCombinationReranker(Reranker):
    """
    Reranks the results using a linear combination of the scores from the
    vector and FTS search. For missing scores, fill with `fill` value.
    Parameters
    ----------
    weight : float, default 0.7
        The weight to give to the vector score. Must be between 0 and 1.
    fill : float, default 1.0
        The score to give to results that are only in one of the two result sets.
        This is treated as penalty, so a higher value means a lower score.
        The same weighting and penalty apply when one result set is empty.
        TODO: We should just hardcode this--
        its pretty confusing as we invert scores to calculate final score
    return_score : str, default "relevance"
        opntions are "relevance" or "all"
        The type of score to return. If "relevance", will return only the relevance
        score. If "all", will return all scores from the vector and FTS search along
        with the relevance score.

    Raises
    ------
    ValueError
        If `weight` is not between 0 and 1, inclusive, or if `fill` is not finite.
    """

    def __init__(
        self, weight: float = 0.7, fill: float = 1.0, return_score="relevance"
    ):
        if not 0 <= weight <= 1:
            raise ValueError("weight must be between 0 and 1.")
        if not math.isfinite(fill):
            raise ValueError("fill must be finite")
        super().__init__(return_score)
        self.weight = weight
        self.fill = fill

    def __str__(self):
        return f"LinearCombinationReranker(weight={self.weight}, fill={self.fill})"

    def rerank_hybrid(
        self,
        query: str,  # noqa: F821
        vector_results: pa.Table,
        fts_results: pa.Table,
    ):
        combined_results = self.merge_results(vector_results, fts_results, self.fill)

        return combined_results

    def merge_results(
        self, vector_results: pa.Table, fts_results: pa.Table, fill: float
    ):
        # Apply the same missing-score penalty whether one row or an entire
        # result set is missing its vector distance or FTS score.
        missing_fts_score = 1 - fill
        if len(vector_results) == 0:
            missing_vector_score = self._invert_score(fill)
            results = fts_results.append_column(
                "_relevance_score",
                pa.array(
                    [
                        None
                        if score is None
                        else self._combine_score(missing_vector_score, score)
                        for score in fts_results["_score"].to_pylist()
                    ],
                    type=pa.float32(),
                ),
            )
            results = self._sort_by_relevance_score(results)
            if self.score == "relevance":
                results = self._keep_relevance_score(results)
            elif self.score == "all":
                results = results.append_column(
                    "_distance",
                    pa.nulls(len(fts_results), type=pa.float32()),
                )
            return results

        if len(fts_results) == 0:
            # invert the distance to relevance score
            results = vector_results.append_column(
                "_relevance_score",
                pa.array(
                    [
                        None
                        if distance is None
                        else self._combine_score(
                            self._invert_score(distance), missing_fts_score
                        )
                        for distance in vector_results["_distance"].to_pylist()
                    ],
                    type=pa.float32(),
                ),
            )
            results = self._sort_by_relevance_score(results)
            if self.score == "relevance":
                results = self._keep_relevance_score(results)
            elif self.score == "all":
                results = results.append_column(
                    "_score",
                    pa.nulls(len(vector_results), type=pa.float32()),
                )
            return results

        # A null ID would merge unrelated hits under the same None key.
        if vector_results["_rowid"].null_count or fts_results["_rowid"].null_count:
            raise ValueError("'_rowid' must not contain nulls for linear combination")

        # Convert only the values used for scoring to Python. The payload stays
        # in Arrow so types such as time64[ns] keep their full precision.
        score_columns = ("_rowid", "_distance", "_score")
        vector_scores = vector_results.select(
            [name for name in score_columns if name in vector_results.column_names]
        )
        fts_scores = fts_results.select(
            [name for name in score_columns if name in fts_results.column_names]
        )
        results = {}
        for index, vector_result in enumerate(vector_scores.to_pylist()):
            results[vector_result["_rowid"]] = (index, vector_result)
        for index, fts_result in enumerate(fts_scores.to_pylist(), len(vector_results)):
            row_id = fts_result["_rowid"]
            if row_id in results:
                results[row_id][1]["_score"] = fts_result["_score"]
            else:
                results[row_id] = (index, fts_result)

        relevance_scores = []
        for _, result in results.values():
            # Convert vector distance to a relevance score in [0, 1] where
            # higher is better.  Missing vector entries are penalised with
            # `_invert_score(fill)` = 1 - fill (= 0.0 for the default fill=1).
            distance = result.get("_distance", fill)
            # FTS scores (BM25) are already in a "higher = more relevant" space.
            # Missing FTS entries are penalised symmetrically: we use
            # `1 - fill` so that the same `fill` value drives both missing-vector
            # and missing-FTS penalties in the same direction.
            fts_score = result.get("_score", missing_fts_score)
            if distance is None or fts_score is None:
                relevance_scores.append(None)
                continue
            relevance_scores.append(
                self._combine_score(self._invert_score(distance), fts_score)
            )

        tbl = pa.concat_tables(
            [vector_results, fts_results], **self._concat_tables_args
        ).take([index for index, _ in results.values()])
        if self.score == "all" and "_score" in tbl.column_names:
            score_index = tbl.schema.get_field_index("_score")
            score_field = tbl.schema.field(score_index)
            tbl = tbl.set_column(
                score_index,
                score_field,
                pa.array(
                    [result.get("_score") for _, result in results.values()],
                    type=score_field.type,
                ),
            )
        relevance = pa.array(relevance_scores, type=pa.float32())
        relevance_index = tbl.schema.get_field_index("_relevance_score")
        if relevance_index >= 0:
            tbl = tbl.set_column(
                relevance_index,
                tbl.schema.field(relevance_index).with_type(relevance.type),
                relevance,
            )
        else:
            tbl = tbl.append_column("_relevance_score", relevance)
        tbl = self._sort_by_relevance_score(tbl)
        if self.score == "relevance":
            tbl = self._keep_relevance_score(tbl)
        return tbl

    def _combine_score(self, vector_score, fts_score):
        # Both vector_score (inverted distance) and fts_score are in a
        # "higher = more relevant" space.  A straight weighted average gives
        # higher _relevance_score to better matches, as expected.
        # Previously this returned `1 - (...)` which inverted the final
        # ranking so that the *least* relevant document ranked first.
        return self.weight * vector_score + (1 - self.weight) * fts_score

    def _invert_score(self, dist: float):
        # Invert the score between relevance and distance
        return 1 - dist

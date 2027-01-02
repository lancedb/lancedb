# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import math

import pyarrow as pa

from .base import Reranker
from .util import is_valid_relevance_score


def _validate_fill(fill: float) -> None:
    try:
        if math.isfinite(fill) and is_valid_relevance_score(float(fill)):
            return
    except OverflowError:
        pass
    raise ValueError("fill must be finite and representable as float32")


class LinearCombinationReranker(Reranker):
    """
    Reranks the results using a linear combination of the scores from the
    vector and FTS search. For missing scores, fill with `fill` value.

    When an input table contains duplicate `_rowid` values, the first
    occurrence is kept (or the first occurrence per `(query_index, _rowid)`
    for single-sided batched vector results when `query_index` is a non-null
    integer column absent from FTS results). Sort or
    deduplicate each input table before reranking if another duplicate should
    take precedence. Each side uses only its own score column (`_distance` for
    vector results and `_score` for FTS results) and ignores opposite-side
    score columns, filling missing opposite-side entries with the configured
    `fill` penalty or nulls when `return_score="all"`.

    Parameters
    ----------
    weight : float, default 0.7
        The weight to give to the vector score. Must be between 0 and 1.
    fill : float, default 1.0
        The score to give to results that are only in one of the two result sets.
        This is treated as penalty, so a higher value means a lower score.
        Must be representable as a finite float32.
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
        If `weight` is outside [0, 1], `fill` cannot be represented as a finite
        float32, or `_rowid` contains nulls (including single-sided result sets when
        `_rowid` is present; filter out null `_rowid` rows before reranking).
    """

    def __init__(
        self, weight: float = 0.7, fill: float = 1.0, return_score="relevance"
    ):
        self.weight = weight
        self.fill = fill
        super().__init__(return_score)

    @property
    def weight(self):
        return self._weight

    @weight.setter
    def weight(self, weight):
        if not 0 <= weight <= 1:
            raise ValueError("weight must be between 0 and 1.")
        self._weight = weight

    @property
    def fill(self):
        return self._fill

    @fill.setter
    def fill(self, fill):
        _validate_fill(fill)
        self._fill = fill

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

    @staticmethod
    def _has_batch_query_index(vector_results: pa.Table, fts_results: pa.Table) -> bool:
        if (
            "query_index" not in vector_results.column_names
            or "query_index" in fts_results.column_names
        ):
            return False
        field = vector_results.schema.field("query_index")
        return (
            pa.types.is_integer(field.type)
            and vector_results["query_index"].null_count == 0
        )

    @staticmethod
    def _dedup_single_side(
        table: pa.Table, *, by_query_index: bool = False
    ) -> pa.Table:
        if len(table) == 0 or "_rowid" not in table.column_names:
            return table
        if table["_rowid"].null_count:
            raise ValueError("'_rowid' must not contain nulls for linear combination")
        keys = (
            zip(table["query_index"].to_pylist(), table["_rowid"].to_pylist())
            if by_query_index
            else table["_rowid"].to_pylist()
        )
        seen = set()
        keep_indices = []
        for index, key in enumerate(keys):
            if key not in seen:
                seen.add(key)
                keep_indices.append(index)
        if len(keep_indices) == len(table):
            return table
        return Reranker._take_rows(table, keep_indices)

    @staticmethod
    def _add_missing_columns(results: pa.Table, empty: pa.Table) -> pa.Table:
        """Give the hits of one search the columns they have when both searches match.

        The callers handle the score columns and `_rowid`.
        """
        handled = {"_rowid", "_distance", "_score", "_relevance_score"}
        index = results.schema.get_field_index("_doc_index")
        if index >= 0:
            # Hits that only the vector search finds have no matching element.
            field = results.schema.field(index).with_nullable(True)
            results = results.set_column(index, field, results.column(index))
        for field in empty.schema:
            if field.name not in handled and field.name not in results.column_names:
                results = results.append_column(
                    field.with_nullable(True),
                    pa.nulls(len(results), type=field.type),
                )
        return results

    @staticmethod
    def _set_missing_score_column(table: pa.Table, col_name: str) -> pa.Table:
        col_index = table.schema.get_field_index(col_name)
        nulls = pa.nulls(len(table), type=pa.float32())
        if col_index >= 0:
            return table.set_column(col_index, col_name, nulls)
        return table.append_column(col_name, nulls)

    @staticmethod
    def _in_merged_order(
        table: pa.Table, vector_results: pa.Table, fts_results: pa.Table
    ) -> pa.Table:
        # Order the columns as a merge of both sides does (vector columns, then
        # FTS-only columns), so the schema does not depend on which side has
        # hits. Select by index: chained rerankers can repeat a column name.
        names = dict.fromkeys(vector_results.column_names + fts_results.column_names)
        position = {name: index for index, name in enumerate(names)}
        columns = table.column_names
        return table.select(
            sorted(
                range(len(columns)),
                key=lambda index: position.get(columns[index], len(position)),
            )
        )

    def merge_results(
        self, vector_results: pa.Table, fts_results: pa.Table, fill: float
    ):
        _validate_fill(fill)
        # Apply the same missing-score penalty whether one row or an entire
        # result set is missing its vector distance or FTS score.
        missing_fts_score = 1 - fill
        if len(vector_results) == 0:
            fts_results = self._dedup_single_side(fts_results)
            missing_vector_score = self._invert_score(fill)
            fts_scores = (
                fts_results["_score"].to_pylist()
                if "_score" in fts_results.column_names
                else [missing_fts_score] * len(fts_results)
            )
            results = self._add_missing_columns(fts_results, vector_results)
            if self.score == "all":
                results = self._set_missing_score_column(results, "_distance")
            results = self._in_merged_order(results, vector_results, fts_results)
            results = self._set_relevance_scores(
                results,
                pa.array(
                    [
                        None
                        if score is None
                        else self._combine_score(missing_vector_score, score)
                        for score in fts_scores
                    ],
                    type=pa.float32(),
                ),
            )
            results = self._sort_by_relevance_score(results)
            if self.score == "relevance":
                results = self._keep_relevance_score(results)
            return results

        if len(fts_results) == 0:
            vector_results = self._dedup_single_side(
                vector_results,
                by_query_index=self._has_batch_query_index(vector_results, fts_results),
            )
            vector_distances = (
                vector_results["_distance"].to_pylist()
                if "_distance" in vector_results.column_names
                else [fill] * len(vector_results)
            )
            results = self._add_missing_columns(vector_results, fts_results)
            if self.score == "all":
                results = self._set_missing_score_column(results, "_score")
            results = self._in_merged_order(results, vector_results, fts_results)
            # invert the distance to relevance score
            results = self._set_relevance_scores(
                results,
                pa.array(
                    [
                        None
                        if distance is None
                        else self._combine_score(
                            self._invert_score(distance), missing_fts_score
                        )
                        for distance in vector_distances
                    ],
                    type=pa.float32(),
                ),
            )
            results = self._sort_by_relevance_score(results)
            if self.score == "relevance":
                results = self._keep_relevance_score(results)
            return results

        # A null ID would merge unrelated hits under the same None key.
        if vector_results["_rowid"].null_count or fts_results["_rowid"].null_count:
            raise ValueError("'_rowid' must not contain nulls for linear combination")

        # Convert only the values used for scoring to Python. The payload stays
        # in Arrow so types such as time64[ns] keep their full precision.
        has_vector_distance = bool(
            vector_results.schema.get_all_field_indices("_distance")
        )
        has_fts_score = bool(fts_results.schema.get_all_field_indices("_score"))
        vector_scores = vector_results.select(
            ["_rowid", "_distance"] if has_vector_distance else ["_rowid"]
        )
        fts_scores = fts_results.select(
            ["_rowid", "_score"] if has_fts_score else ["_rowid"]
        )

        # Track vector and FTS membership separately so duplicate _rowids keep
        # their first occurrence and pre-existing opposite-side columns cannot
        # turn a missing side into None.
        results = {}
        for index, vector_result in enumerate(vector_scores.to_pylist()):
            row_id = vector_result["_rowid"]
            if row_id not in results:
                results[row_id] = [index, vector_result, None]

        seen_fts_ids = set()
        for index, fts_result in enumerate(fts_scores.to_pylist(), len(vector_results)):
            row_id = fts_result["_rowid"]
            if row_id in seen_fts_ids:
                continue
            seen_fts_ids.add(row_id)
            if row_id in results:
                results[row_id][2] = fts_result
            else:
                results[row_id] = [index, None, fts_result]

        relevance_scores = []
        for _, vector_result, fts_result in results.values():
            # Convert vector distance to a relevance score in [0, 1] where
            # higher is better.  Missing vector entries are penalised with
            # `_invert_score(fill)` = 1 - fill (= 0.0 for the default fill=1).
            distance = (
                vector_result["_distance"]
                if vector_result is not None and has_vector_distance
                else fill
            )
            # FTS scores (BM25) are already in a "higher = more relevant" space.
            # Missing FTS entries are penalised symmetrically: we use
            # `1 - fill` so that the same `fill` value drives both missing-vector
            # and missing-FTS penalties in the same direction.
            fts_score = (
                fts_result["_score"]
                if fts_result is not None and has_fts_score
                else missing_fts_score
            )
            if distance is None or fts_score is None:
                relevance_scores.append(None)
                continue
            relevance_scores.append(
                self._combine_score(self._invert_score(distance), fts_score)
            )

        combined = self._concat_hybrid_results(vector_results, fts_results)
        tbl = self._take_rows(combined, [index for index, _, _ in results.values()])
        if self.score == "all":
            for col_name, entry_idx in (("_distance", 1), ("_score", 2)):
                if col_name in tbl.column_names:
                    col_index = tbl.schema.get_field_index(col_name)
                    col_field = tbl.schema.field(col_index).with_nullable(True)
                    tbl = tbl.set_column(
                        col_index,
                        col_field,
                        pa.array(
                            [
                                entry[entry_idx].get(col_name)
                                if entry[entry_idx] is not None
                                else None
                                for entry in results.values()
                            ],
                            type=col_field.type,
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

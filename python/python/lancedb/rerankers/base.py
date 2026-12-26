# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from abc import ABC, abstractmethod
from bisect import bisect_right
from functools import cached_property
from itertools import accumulate, groupby
from packaging.version import Version
from typing import TYPE_CHECKING, Iterator, List, Mapping, Optional, Union

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

if TYPE_CHECKING:
    from ..table import LanceVectorQueryBuilder

from .util import vector_results_to_tables

ARROW_VERSION = Version(pa.__version__)


class Reranker(ABC):
    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        names: list[str] = []
        seen: set[str] = set()
        for base in cls.__mro__:
            for attr, descriptor in base.__dict__.items():
                if attr in seen:
                    continue
                seen.add(attr)
                if isinstance(descriptor, cached_property):
                    names.append(descriptor.attrname or attr)
        return tuple(names)

    def __getstate__(self):
        state = super().__getstate__()
        cached_names = set(self._cached_property_names())
        if not cached_names:
            return state
        if isinstance(state, dict):
            return {k: v for k, v in state.items() if k not in cached_names}
        if isinstance(state, tuple) and len(state) == 2 and isinstance(state[0], dict):
            return (
                {k: v for k, v in state[0].items() if k not in cached_names},
                state[1],
            )
        return state

    def __init__(self, return_score: str = "relevance"):
        """
        Interface for a reranker. A reranker is used to rerank the results from a
        vector and FTS search. This is useful for combining the results from both
        search methods.

        Parameters
        ----------
        return_score : str, default "relevance"
            Options are "relevance" or "all".
            The type of score to return. If "relevance", will return only the relevance
            score. If "all", will return all scores from the vector and FTS search along
            with the relevance score. For a vector-only search, "relevance" removes
            ``_distance`` and keeps a table column named ``_score``. For a text-only
            search it is the other way around. In hybrid reranking, duplicate
            ``_rowid`` values keep the first occurrence on each side (matching
            ``"relevance"`` mode), opposite-side ``_score`` and ``_distance`` columns
            are cleared to nulls even when the other side omits them, and duplicate
            ``_score`` or ``_distance`` columns are collapsed to the last occurrence.

        """
        if return_score not in ["relevance", "all"]:
            raise ValueError("score must be either 'relevance' or 'all'")
        self.score = return_score
        # Set the merge args based on the arrow version here to avoid checking it at
        # each query
        self._concat_tables_args = {"promote_options": "default"}
        if ARROW_VERSION.major <= 13:
            self._concat_tables_args = {"promote": True}

    def __str__(self):
        return self.__class__.__name__

    def rerank_vector(
        self,
        query: str,
        vector_results: pa.Table,
    ):
        """
        Rerank function receives the result from the vector search.
        This isn't mandatory to implement

        Parameters
        ----------
        query : str
            The input query
        vector_results : pa.Table
            The results from the vector search

        Returns
        -------
        pa.Table
            The reranked results
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement rerank_vector"
        )

    @staticmethod
    def _filter_null_documents(results: pa.Table, column: str) -> pa.Table:
        if not len(results):
            return results
        docs = results[column]
        if pa.types.is_dictionary(docs.type) and any(
            chunk.dictionary.null_count for chunk in docs.chunks
        ):
            # Arrow only counts null indices. Move null dictionary values to
            # the indices too, so take() can unify dictionaries during sorting.
            chunks = []
            for chunk in docs.chunks:
                dictionary = chunk.dictionary
                if not dictionary.null_count:
                    chunks.append(chunk)
                    continue
                positions = iter(range(len(dictionary)))
                remap = pa.array(
                    [
                        next(positions) if valid else None
                        for valid in dictionary.is_valid().to_pylist()
                    ],
                    type=pa.int64(),
                )
                chunks.append(
                    pa.DictionaryArray.from_arrays(
                        remap.take(chunk.indices).cast(docs.type.index_type),
                        dictionary.drop_null(),
                        ordered=docs.type.ordered,
                    )
                )
            docs = pa.chunked_array(chunks)
            results = results.set_column(
                results.schema.get_field_index(column),
                results.schema.field(column),
                docs,
            )
        return results.filter(docs.is_valid()) if docs.null_count else results

    @staticmethod
    def _take_rows(table: pa.Table, indices) -> pa.Table:
        # Arrow 26 and 27 can silently convert float16 bit patterns to
        # numeric values when take() unifies different dictionaries.
        if any(
            pa.types.is_dictionary(field.type)
            and pa.types.is_float16(field.type.value_type)
            and table.column(i).num_chunks > 1
            for i, field in enumerate(table.schema)
        ):
            return Reranker._take_rows_by_batch(table, indices)

        try:
            return table.take(indices)
        except pa.ArrowNotImplementedError as error:
            # Arrow cannot unify dictionaries with nested value types.
            if not str(error).endswith("dictionaries is not implemented"):
                raise
        except pa.ArrowInvalid as error:
            if not any(
                reason in str(error)
                for reason in (
                    "unified dictionary requires a larger index type",
                    "Cannot yet unify dictionaries with nulls",
                )
            ):
                raise

        return Reranker._take_rows_by_batch(table, indices)

    @staticmethod
    def _take_rows_by_batch(table: pa.Table, indices) -> pa.Table:
        # Each source batch already fits its own dictionary index type. Take
        # consecutive rows from the same batch together to preserve rank order.
        batches = table.to_batches()
        boundaries = [0, *accumulate(batch.num_rows for batch in batches)]

        def batch_index(row: int) -> int:
            return bisect_right(boundaries, row) - 1

        ranked = []
        for batch, rows in groupby(pa.array(indices).to_pylist(), key=batch_index):
            offset = boundaries[batch]
            ranked.append(batches[batch].take([row - offset for row in rows]))
        return pa.Table.from_batches(ranked, schema=table.schema)

    def _handle_empty_results(self, results: pa.Table):
        """
        Helper method to handle empty FTS results consistently
        """
        if len(results) > 0:
            return results
        return self._set_relevance_scores(results, pa.array([], type=pa.float32()))

    def rerank_fts(
        self,
        query: str,
        fts_results: pa.Table,
    ):
        """
        Rerank function receives the result from the FTS search.
        This isn't mandatory to implement

        Parameters
        ----------
        query : str
            The input query
        fts_results : pa.Table
            The results from the FTS search

        Returns
        -------
        pa.Table
            The reranked results
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not implement rerank_fts"
        )

    @abstractmethod
    def rerank_hybrid(
        self,
        query: str,
        vector_results: pa.Table,
        fts_results: pa.Table,
    ) -> pa.Table:
        """
        Rerank function receives the individual results from the vector and FTS search
        results. You can choose to use any of the results to generate the final results,
        allowing maximum flexibility. This is mandatory to implement

        Parameters
        ----------
        query : str
            The input query
        vector_results : pa.Table
            The results from the vector search
        fts_results : pa.Table
            The results from the FTS search

        Returns
        -------
        pa.Table
            The reranked results
        """
        pass

    def merge_results(self, vector_results: pa.Table, fts_results: pa.Table):
        """
        Merge the results from the vector and FTS search. This is a vanilla merging
        function that just concatenates the results and removes the duplicates.

        NOTE: This doesn't take score into account. It'll keep the instance that was
        encountered first. This is designed for rerankers that don't use the score.
        In case you want to use the score, or support `return_scores="all"` you'll
        have to implement your own merging function.

        Parameters
        ----------
        vector_results : pa.Table
            The results from the vector search
        fts_results : pa.Table
            The results from the FTS search
        """
        combined = self._concat_hybrid_results(vector_results, fts_results)

        # deduplicate
        combined = self._deduplicate(combined)

        return combined

    @staticmethod
    def _collapse_score_column(table: pa.Table, name: str) -> pa.Table:
        """Keep only the last occurrence of a duplicate score column."""
        indices = table.schema.get_all_field_indices(name)
        if len(indices) <= 1:
            return table
        drop = set(indices[:-1])
        return table.select([i for i in range(table.num_columns) if i not in drop])

    @staticmethod
    def _clear_opposite_scores(
        vector_results: pa.Table, fts_results: pa.Table
    ) -> tuple[pa.Table, pa.Table]:
        """Null the score columns that belong to the other search.

        A table can have its own `_score` or `_distance` column of any type. The
        vector results then carry it as `_score`, and the FTS results as `_distance`.
        Duplicate `_score` or `_distance` columns are collapsed to the last
        occurrence so Arrow schema unification and column lookups stay unambiguous.
        """
        vector_results = Reranker._collapse_score_column(vector_results, "_distance")
        vector_results = Reranker._collapse_score_column(vector_results, "_score")
        fts_results = Reranker._collapse_score_column(fts_results, "_score")
        fts_results = Reranker._collapse_score_column(fts_results, "_distance")

        def clear(table: pa.Table, other: pa.Table, name: str) -> pa.Table:
            idx = table.schema.get_field_index(name)
            if idx < 0:
                return table
            other_idx = other.schema.get_field_index(name)
            target_type = (
                other.schema.field(other_idx).type if other_idx >= 0 else pa.float32()
            )
            return table.set_column(idx, name, pa.nulls(len(table), type=target_type))

        return (
            clear(vector_results, fts_results, "_score"),
            clear(fts_results, vector_results, "_distance"),
        )

    def _concat_hybrid_results(
        self, vector_results: pa.Table, fts_results: pa.Table
    ) -> pa.Table:
        """Stack the vector results on the FTS results."""
        combined = pa.concat_tables(
            [
                self._drop_relevance_scores(table)
                for table in self._clear_opposite_scores(vector_results, fts_results)
            ],
            **self._concat_tables_args,
        )
        if (
            "_doc_index" in vector_results.column_names
            or "_rowid" not in vector_results.column_names
            or not {"_rowid", "_doc_index"}.issubset(fts_results.column_names)
        ):
            return combined
        doc_index = fts_results["_doc_index"]
        vector_ids, fts_ids = vector_results["_rowid"], fts_results["_rowid"]
        # Leave columns that a custom reranker replaced as they are.
        if (
            not pa.types.is_list(doc_index.type)
            or doc_index.type.value_type != pa.uint32()
            or not pa.types.is_integer(fts_ids.type)
            or vector_ids.type != fts_ids.type
        ):
            return combined
        # A hit of both searches keeps its vector row. Give that row the position
        # of its best matching list element, which comes first in the FTS results.
        matches = pc.index_in(vector_ids, fts_ids, skip_nulls=True)
        column = combined.schema.get_field_index("_doc_index")
        return combined.set_column(
            column,
            combined.schema.field(column).with_nullable(True),
            pa.chunked_array(
                [*doc_index.take(matches).chunks, *doc_index.chunks],
                type=doc_index.type,
            ),
        )

    def rerank_multivector(
        self,
        vector_results: Union[List[pa.Table], List["LanceVectorQueryBuilder"]],
        query: Union[str, None],  # Some rerankers might not need the query
        deduplicate: bool = False,
    ):
        """
        This is a rerank function that receives the results from multiple
        vector searches. For example, this can be used to combine the
        results of two vector searches with different embeddings.

        Parameters
        ----------
        vector_results : List[pa.Table] or List[LanceVectorQueryBuilder]
            The results from the vector search. Either accepts the query builder
            if the results haven't been executed yet or the results in arrow format.
        query : str or None,
            The input query. Some rerankers might not need the query to rerank.
            In that case, it can be set to None explicitly. This is intended to
            be handled by the reranker implementations.
        deduplicate : bool, optional
            Whether to deduplicate the results based on the `_rowid` column,
            by default False. Requires `_rowid` to be present in the results.

        Returns
        -------
        pa.Table
            The reranked results
        """
        vector_results = (
            [vector_results] if not isinstance(vector_results, list) else vector_results
        )
        vector_results = vector_results_to_tables(vector_results)

        if deduplicate:
            if not all("_rowid" in result.column_names for result in vector_results):
                raise ValueError(
                    "'_rowid' is required for deduplication. "
                    "Add _rowid to search results with `search().with_row_id(True)`"
                )
            if any(result["_rowid"].null_count for result in vector_results):
                raise ValueError("'_rowid' must not contain nulls for deduplication")

        combined = pa.concat_tables(
            [self._drop_relevance_scores(result) for result in vector_results],
            **self._concat_tables_args,
        )

        reranked = self.rerank_vector(query, combined)

        # TODO: Allow custom deduplicators here.
        # currently, this'll just keep the first instance.
        if deduplicate:
            reranked = self._deduplicate(reranked)

        return reranked

    @staticmethod
    def _rank_fusion_ranks(results: pa.Table) -> Iterator[tuple[int, int]]:
        """Yield each row's first rank in this list, preserving other positions."""
        if not results:
            return
        row_ids = results["_rowid"]
        if row_ids.null_count:
            raise ValueError("'_rowid' must not contain nulls for rank fusion")
        seen = set()
        for rank, row_id in enumerate(row_ids.to_pylist(), 1):
            if row_id not in seen:
                seen.add(row_id)
                yield rank, row_id

    def _deduplicate(self, table: pa.Table):
        """
        Deduplicate the table based on the `_rowid` column.
        """
        row_id = table.column("_rowid")
        if row_id.null_count:
            raise ValueError("'_rowid' must not contain nulls for deduplication")

        # deduplicate
        mask = np.full((table.shape[0]), False)
        _, mask_indices = np.unique(np.array(row_id), return_index=True)
        if len(mask_indices) == table.num_rows and all(
            len(chunk) for column in table.columns for chunk in column.chunks
        ):
            # Filtering would copy every column to drop nothing. An empty chunk
            # still goes through it, so its dictionary is not carried along.
            return table
        mask[mask_indices] = True
        deduped_table = table.filter(mask=mask)

        return deduped_table

    def _fuse_hybrid(
        self,
        vector_results: pa.Table,
        fts_results: pa.Table,
        relevance_scores: Mapping[int, float],
    ) -> pa.Table:
        """Merge both searches and order them by their fused relevance scores."""
        keep_all = self.score == "all"
        merge_steps = (
            ("_merge_and_keep_scores",)
            if keep_all
            else ("merge_results", "_deduplicate")
        )
        # Ordering the rows before taking them copies each row once, not once to
        # merge and again to sort. A subclass that replaces a step keeps both.
        single_take = len(relevance_scores) > 1 and all(
            self._is_default(name)
            for name in (
                *merge_steps,
                "_set_relevance_scores",
                "_sort_by_relevance_score",
            )
        )
        # Filtering first is cheaper when most rows are repeats to drop.
        if not keep_all and len(vector_results) + len(fts_results) > 2 * len(
            relevance_scores
        ):
            single_take = False
        if keep_all:
            if single_take:
                return self._merge_and_keep_scores(
                    vector_results, fts_results, relevance_scores
                )
            combined = self._merge_and_keep_scores(vector_results, fts_results)
        elif single_take:
            combined = self._concat_hybrid_results(vector_results, fts_results)
            # Like `_deduplicate`, keep the first occurrence of each row ID.
            first_rows = {}
            for row, row_id in enumerate(combined["_rowid"].to_pylist()):
                first_rows.setdefault(row_id, row)
            keys = self._rank_rows(combined, first_rows, relevance_scores)
            # Arrow's take joins every chunk it is given, so leave out a search
            # that no kept row comes from.
            if pc.max(keys["row"]).as_py() < len(vector_results):
                combined = combined.slice(0, len(vector_results))
            elif not len(vector_results):
                combined = combined.slice(0)  # drops the empty vector chunk
            ranked = self._take_rows(combined, keys["row"])
            ranked = self._set_relevance_scores(ranked, keys["_relevance_score"])
            return self._keep_relevance_score(ranked)
        else:
            combined = self.merge_results(vector_results, fts_results)
        scores = [relevance_scores[row_id] for row_id in combined["_rowid"].to_pylist()]
        combined = self._set_relevance_scores(
            combined, pa.array(scores, type=pa.float32())
        )
        combined = self._sort_by_relevance_score(combined)
        if self.score == "relevance":
            combined = self._keep_relevance_score(combined)
        return combined

    def _rank_rows(
        self,
        combined: pa.Table,
        rows_by_id: Mapping[int, int],
        relevance_scores: Mapping[int, float],
        **columns,
    ) -> pa.Table:
        """Sort the rows to keep by fused score, reading only their row IDs."""
        rows = list(rows_by_id.values())
        keys = pa.table(
            {
                "_rowid": combined["_rowid"].take(rows),
                "_relevance_score": pa.array(
                    [relevance_scores[row_id] for row_id in rows_by_id],
                    type=pa.float32(),
                ),
                "row": rows,
                **columns,
            }
        )
        return self._sort_by_relevance_score(keys)

    def _is_default(self, name: str) -> bool:
        method = getattr(self, name)
        return getattr(method, "__func__", method) is getattr(Reranker, name)

    def _merge_and_keep_scores(
        self,
        vector_results: pa.Table,
        fts_results: pa.Table,
        relevance_scores: Optional[Mapping[int, float]] = None,
    ):
        """
        Merge the results from the vector and FTS search and keep the scores.
        This op is slower than just keeping relevance score but can be useful
        for debugging.

        With `relevance_scores`, a score per row ID, the result is sorted by it
        and carries it as `_relevance_score`, replacing any earlier one.
        """
        combined = self._concat_hybrid_results(vector_results, fts_results)
        if combined.num_rows == 0:
            return combined

        if combined["_rowid"].null_count:
            raise ValueError("'_rowid' must not contain nulls for deduplication")
        row_ids = combined["_rowid"].to_pylist()
        vector_indices = {}
        for i in range(len(vector_results)):
            vector_indices.setdefault(row_ids[i], i)
        # Keep the first-seen ID order. A row with several matching vectors or
        # list elements can appear more than once on either side: keep the first
        # (best) match on each side. For shared IDs the payload and `_distance`
        # come from vector search and `_score` comes from FTS.
        score_indices = dict(vector_indices)
        fts_indices = {}
        for i in range(len(vector_results), len(row_ids)):
            fts_indices.setdefault(row_ids[i], i)
        score_indices.update(fts_indices)
        rows_by_id = {
            row_id: vector_indices.get(row_id, i) for row_id, i in score_indices.items()
        }
        score_rows = list(score_indices.values())
        if relevance_scores is None:
            result = self._take_rows(combined, list(rows_by_id.values()))
        else:
            keys = self._rank_rows(
                combined, rows_by_id, relevance_scores, score_row=score_rows
            )
            result = self._take_rows(combined, keys["row"])
            score_rows = keys["score_row"]
        for score_idx in combined.schema.get_all_field_indices("_score"):
            scores = combined.column(score_idx).take(score_rows)
            result = result.set_column(
                score_idx, combined.schema.field(score_idx), scores
            )
        if relevance_scores is not None:
            result = self._set_relevance_scores(result, keys["_relevance_score"])
        return result

    def _keep_relevance_score(self, combined_results: pa.Table):
        if self.score == "relevance" and any(
            name in ("_score", "_distance") for name in combined_results.column_names
        ):
            combined_results = combined_results.select(
                [
                    i
                    for i, name in enumerate(combined_results.column_names)
                    if name not in ("_score", "_distance")
                ]
            )
        return combined_results

    def _drop_search_score(self, results: pa.Table, column: str) -> pa.Table:
        """Drop one search mode's score column when returning relevance only."""
        if self.score != "relevance" or column not in results.column_names:
            return results
        return results.select(
            [i for i, name in enumerate(results.column_names) if name != column]
        )

    @staticmethod
    def _drop_relevance_scores(table: pa.Table) -> pa.Table:
        """Drop all previous `_relevance_score` columns before merging tables."""
        if "_relevance_score" not in table.column_names:
            return table
        return table.select(
            [
                i
                for i, name in enumerate(table.column_names)
                if name != "_relevance_score"
            ]
        )

    @staticmethod
    def _set_relevance_scores(table: pa.Table, scores: pa.Array) -> pa.Table:
        """Attach the current stage's score under an unambiguous column name."""
        if "_relevance_score" in table.column_names:
            table = table.select(
                [
                    i
                    for i, name in enumerate(table.column_names)
                    if name != "_relevance_score"
                ]
            )
        return table.append_column("_relevance_score", scores)

    @staticmethod
    def _sort_by_relevance_score(table: pa.Table) -> pa.Table:
        """Sort results by newest `_relevance_score` desc, then `_rowid` asc."""
        if table.num_rows <= 1:
            return table
        names = table.column_names
        # Select the last `_relevance_score` column by index so chained rerankers
        # (which append a new `_relevance_score` onto a table that already carries
        # one) sort by this stage's score without duplicate-column lookup errors.
        score_idx = len(names) - 1 - names[::-1].index("_relevance_score")
        key_cols = [table.column(score_idx)]
        key_names = ["_sort_score"]
        sort_keys = [("_sort_score", "descending")]
        if "_rowid" in names:
            row_id_idx = len(names) - 1 - names[::-1].index("_rowid")
            key_cols.append(table.column(row_id_idx))
            key_names.append("_sort_rowid")
            sort_keys.append(("_sort_rowid", "ascending"))
        sort_table = pa.Table.from_arrays(key_cols, names=key_names)
        indices = pc.sort_indices(sort_table, sort_keys=sort_keys)
        return Reranker._take_rows(table, indices)

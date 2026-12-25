# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from __future__ import annotations

from copy import copy
from operator import index
from typing import TYPE_CHECKING

import deprecation
import pyarrow as pa

from . import __version__
from .exceptions import MissingColumnError, MissingValueError
from .dependencies import numpy as np, pandas as pd

if TYPE_CHECKING:
    from .query import LanceQueryBuilder

_UNSET = object()
_MAX_CONTEXT_HITS = 128
_MAX_CONTEXT_ROWS = 4096
_MAX_DIVERSE_CANDIDATES = 4096


def search_with_document_cap(
    query: LanceQueryBuilder,
    *,
    document_column: str,
    max_per_document: int,
    candidate_limit: int,
) -> pa.Table:
    """Return ranked chunks with at most a fixed number from each document.

    Run a single ranked search with the explicit ``candidate_limit`` and
    retain hits in their returned order, up to the original query limit and
    ``max_per_document`` hits per document. Rows, scores and projections are
    unchanged. Candidate rows are requested in rank order even when the
    original query allows unordered results. The query's configuration is not
    modified.

    The query must have an explicit positive limit; ``candidate_limit`` must
    be at least that limit and at most 4096. Results may contain fewer rows
    than requested when the candidate pool has insufficient distinct
    documents. This does not search additional candidates, recompute scores,
    or guarantee a globally optimal diverse ranking.

    The projection must contain the unmodified document column. Document
    identifiers must be non-null strings or integers. Supports synchronous
    single-query vector, full-text and hybrid searches on Embedded tables.
    Offsets and pagination are not supported.

    Examples
    --------
    Retrieve up to five hits, at most two from each document, from the first
    fifty ranked candidates::

        from lancedb.context import search_with_document_cap

        query = table.search([0.1, 0.2]).limit(5)
        results = search_with_document_cap(
            query, document_column="doc_id", max_per_document=2,
            candidate_limit=50,
        )
    """
    from .query import (
        LanceFtsQueryBuilder,
        LanceHybridQueryBuilder,
        LanceVectorQueryBuilder,
        _multivector_batch_dim,
        _query_vector_to_arrow,
    )
    from .table import LanceTable

    if not isinstance(
        query, (LanceVectorQueryBuilder, LanceFtsQueryBuilder, LanceHybridQueryBuilder)
    ):
        raise TypeError("search_with_document_cap requires a ranked search query")
    if type(query._table) is not LanceTable:
        raise NotImplementedError("document cap search requires an Embedded table")
    for name, value in (
        ("max_per_document", max_per_document),
        ("candidate_limit", candidate_limit),
    ):
        if isinstance(value, (bool, np.bool_)):
            raise ValueError(f"{name} must be a positive integer")
        try:
            normalized = index(value)
        except TypeError as err:
            raise ValueError(f"{name} must be a positive integer") from err
        if normalized <= 0:
            raise ValueError(f"{name} must be a positive integer")
    max_per_document = index(max_per_document)
    candidate_limit = index(candidate_limit)
    limit = query._limit
    if not query._explicit_limit or limit is None or limit <= 0:
        raise ValueError("an explicit positive query limit is required")
    if not limit <= candidate_limit <= _MAX_DIVERSE_CANDIDATES:
        raise ValueError("candidate_limit must be between the query limit and 4096")
    query._reject_paginated_terminal()
    if query._offset:
        raise NotImplementedError("document cap search does not support offsets")
    if isinstance(query._columns, dict) or (
        query._columns is not None and document_column not in query._columns
    ):
        raise ValueError(
            "include the unmodified document column in the query projection"
        )
    if isinstance(query, LanceVectorQueryBuilder):
        vector = _query_vector_to_arrow(query._query, reject_empty=True)
        if _multivector_batch_dim(vector) is not None:
            raise NotImplementedError("document cap search requires one query vector")
    elif isinstance(query, LanceHybridQueryBuilder):
        vector, _ = query._validate_query(query._query, query._vector, query._text)
        if _multivector_batch_dim(vector) is not None:
            raise NotImplementedError("document cap search requires one query vector")

    candidate_query = copy(query).limit(candidate_limit)
    if isinstance(candidate_query, (LanceVectorQueryBuilder, LanceFtsQueryBuilder)):
        candidate_query.ordered_results(True)
    hits = candidate_query.to_arrow()
    if hits.num_rows > candidate_limit:
        raise ValueError("document cap search requires one bounded ranked result")
    if document_column not in hits.column_names:
        raise ValueError("document column is missing from query results")
    documents = hits[document_column]
    doc_type = documents.type
    if pa.types.is_dictionary(doc_type):
        doc_type = doc_type.value_type
    if not (
        pa.types.is_string(doc_type)
        or pa.types.is_large_string(doc_type)
        or pa.types.is_integer(doc_type)
    ):
        raise ValueError("document column must contain strings or integers")
    document_ids = documents.to_pylist()
    if any(doc is None for doc in document_ids):
        raise ValueError("document identifiers must be non-null")

    counts = {}
    selected = []
    for row, doc in enumerate(document_ids):
        count = counts.get(doc, 0)
        if count < max_per_document:
            selected.append(row)
            counts[doc] = count + 1
            if len(selected) == limit:
                break
    return hits.take(pa.array(selected, type=pa.uint32()))


def search_with_context(
    query: LanceQueryBuilder,
    *,
    document_column: str,
    position_column: str,
    text_column: str,
    radius: int = 1,
) -> pa.Table:
    """Run a bounded ranked search and fetch neighboring text chunks.

    The query and one batched lookup run against the same pinned Embedded base
    table snapshot. The original result rows, projections, scores and ranking
    are preserved; ``context_chunks`` is a list of structs containing the
    position and text of existing chunks in the same document within the
    inclusive position range ``hit_position +/- radius``, in ascending order.
    Missing positions are skipped. Overlapping windows are fetched only once
    but each hit gets its own context. Neighbors obey the query's row filter,
    which must refer to table columns rather than search-generated scores.

    The query must have an explicit positive limit of at most 128 hits and
    include the unmodified document and position columns in its projection.
    The maximum planned context size is 4096 positions across all hits.
    Document identifiers must be strings or signed integers; positions must
    be nonnegative signed integers, unique within each document. Text must
    be a string column. Create a scalar index on the document column to
    accelerate the batched lookup on larger tables.

    Supports synchronous single-query vector, full-text and hybrid searches
    on Embedded base tables. Namespace pushdown, live RTE, paginated and
    fragment-restricted queries and subquery filters are not supported. The query and
    table handle are not modified.

    Examples
    --------
    Given a table with ``doc_id``, ``chunk_index``, ``text`` and a vector column::

        from lancedb.context import search_with_context

        query = table.search([0.1, 0.2]).select(["doc_id", "chunk_index"]).limit(5)
        results = search_with_context(
            query, document_column="doc_id", position_column="chunk_index",
            text_column="text", radius=2,
        )
    """
    from .expr import col
    from .query import (
        LanceFtsQueryBuilder,
        LanceHybridQueryBuilder,
        LanceVectorQueryBuilder,
        _filter_to_sql,
        _multivector_batch_dim,
        _query_vector_to_arrow,
        _uses_sql_subquery_filter,
    )
    from .table import LanceTable

    if not isinstance(
        query, (LanceVectorQueryBuilder, LanceFtsQueryBuilder, LanceHybridQueryBuilder)
    ):
        raise TypeError("search_with_context requires a ranked search query")
    if isinstance(radius, (bool, np.bool_)):
        raise ValueError("radius must be a nonnegative integer")
    try:
        radius = index(radius)
    except TypeError as err:
        raise ValueError("radius must be a nonnegative integer") from err
    if radius < 0:
        raise ValueError("radius must be a nonnegative integer")
    limit = query._limit
    if limit is None or not 0 < limit <= _MAX_CONTEXT_HITS:
        raise ValueError("an explicit positive query limit of at most 128 is required")
    if limit * (2 * radius + 1) > _MAX_CONTEXT_ROWS:
        raise ValueError("planned context exceeds 4096 positions")
    query._reject_paginated_terminal()
    if query._fragments is not None or query._fragment_ids is not None:
        raise NotImplementedError("fragment-restricted context search is not supported")
    table = query._table
    if (
        type(table) is not LanceTable
        or table._namespace_client is not None
        or ("QueryTable" in table._pushdown_operations)
        or not table._table._inner._is_native()
    ):
        raise NotImplementedError("context search requires an Embedded table")
    if query._use_rte is True:
        raise NotImplementedError("context search requires a base table snapshot")
    if isinstance(query._columns, dict):
        raise ValueError(
            "context search requires unmodified document and position columns"
        )
    if query._columns is not None and not {document_column, position_column}.issubset(
        query._columns
    ):
        raise ValueError(
            "include document and position columns in the query projection"
        )
    predicate = _filter_to_sql(query._where)
    if predicate is not None and _uses_sql_subquery_filter(predicate):
        raise NotImplementedError("context search does not support subquery filters")
    if isinstance(query, LanceVectorQueryBuilder):
        vector = _query_vector_to_arrow(query._query, reject_empty=True)
        if _multivector_batch_dim(vector) is not None:
            raise NotImplementedError("context search requires one query vector")
    elif isinstance(query, LanceHybridQueryBuilder):
        vector, _ = query._validate_query(query._query, query._vector, query._text)
        if _multivector_batch_dim(vector) is not None:
            raise NotImplementedError("context search requires one query vector")

    pinned = table._pin_current_snapshot()
    if query._use_rte is None and pinned._table._inner._has_rte_spec_sync():
        raise NotImplementedError("context search requires a base table snapshot")
    schema = pinned.schema
    columns = [document_column, position_column, text_column]
    if len(set(columns)) != 3 or any(name not in schema.names for name in columns):
        raise ValueError("specify three distinct existing top-level columns")
    doc_type, pos_type, text_type = (schema.field(name).type for name in columns)

    def is_text(ty):
        return pa.types.is_string(ty) or pa.types.is_large_string(ty)

    if not (is_text(doc_type) or pa.types.is_signed_integer(doc_type)):
        raise ValueError("document column must contain strings or signed integers")
    if not pa.types.is_signed_integer(pos_type):
        raise ValueError("position column must contain signed integers")
    if not is_text(text_type):
        raise ValueError("text column must contain strings")

    if isinstance(query, LanceHybridQueryBuilder):
        vector_input = query._query if query._vector is None else query._vector
        if isinstance(vector_input, str):
            functions = table._get_embedding_functions(schema)
            metadata = (schema.metadata or {}).get(b"embedding_functions")
            pinned._embedding_functions_cache = (metadata, functions)

    builder = copy(query)
    builder._table = pinned
    builder.use_rte(False)
    hits = builder.to_arrow()
    if hits.num_rows > limit:
        raise ValueError("context search requires one bounded ranked result")
    if "context_chunks" in hits.column_names:
        raise ValueError("query result already has a context_chunks column")
    keys = list(
        zip(hits[document_column].to_pylist(), hits[position_column].to_pylist())
    )
    positions_by_document = {}
    max_position = (1 << (pos_type.bit_width - 1)) - 1
    for doc, position in keys:
        if doc is None or position is None or position < 0:
            raise ValueError(
                "document and nonnegative position values must be non-null"
            )
        positions_by_document.setdefault(doc, set()).update(
            range(max(0, position - radius), min(max_position, position + radius) + 1)
        )

    chunks = {}
    if keys:
        # A single filter matches the exact requested keys; the top-level IN
        # makes the document scalar index available even for multiple windows.
        terms = [
            (col(document_column) == doc) & col(position_column).isin(sorted(positions))
            for doc, positions in positions_by_document.items()
        ]
        while len(terms) > 1:
            terms = [
                terms[i] | terms[i + 1] if i + 1 < len(terms) else terms[i]
                for i in range(0, len(terms), 2)
            ]
        neighbor_filter = col(document_column).isin(positions_by_document) & terms[0]
        count = sum(len(positions) for positions in positions_by_document.values())
        lookup = pinned.search().use_rte(False).where(neighbor_filter)
        if query._where is not None:
            lookup.where(query._where)
        # Use a bounded result even when the data violates the expected unique
        # document/position key. Duplicates are an error, not arbitrary context.
        neighbors = (
            lookup.select({name: col(name) for name in columns})
            .limit(count + 1)
            .to_arrow()
        )
        for doc, position, text in zip(
            *(neighbors[name].to_pylist() for name in columns)
        ):
            if (doc, position) in chunks:
                raise ValueError("duplicate document and position in context lookup")
            chunks[doc, position] = text
        if any(key not in chunks for key in keys):
            raise ValueError("ranked hit is missing from the context lookup")

    contexts = [
        [
            {position_column: pos, text_column: chunks[doc, pos]}
            for pos in range(
                max(0, position - radius), min(max_position, position + radius) + 1
            )
            if (doc, pos) in chunks
        ]
        for doc, position in keys
    ]
    context_type = pa.list_(
        pa.struct(
            [pa.field(position_column, pos_type), pa.field(text_column, text_type)]
        )
    )
    return hits.append_column("context_chunks", pa.array(contexts, type=context_type))


def contextualize(raw_df: "pd.DataFrame") -> Contextualizer:
    """Create a Contextualizer object for the given DataFrame.

    Used to create context windows. Context windows are rolling subsets of text
    data.

    The input text column should already be separated into rows that will be the
    unit of the window. So to create a context window over tokens, start with
    a DataFrame with one token per row. To create a context window over sentences,
    start with a DataFrame with one sentence per row.

    Examples
    --------
    >>> from lancedb.context import contextualize
    >>> import pandas as pd
    >>> data = pd.DataFrame({
    ...    'token': ['The', 'quick', 'brown', 'fox', 'jumped', 'over',
    ...              'the', 'lazy', 'dog', 'I', 'love', 'sandwiches'],
    ...    'document_id': [1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2]
    ... })

    ``window`` determines how many rows to include in each window. In our case
    this how many tokens, but depending on the input data, it could be sentences,
    paragraphs, messages, etc.

    >>> contextualize(data).window(3).stride(1).text_col('token').to_pandas()
                    token  document_id
    0     The quick brown            1
    1     quick brown fox            1
    2    brown fox jumped            1
    3     fox jumped over            1
    4     jumped over the            1
    5       over the lazy            1
    6        the lazy dog            1
    7          lazy dog I            1
    8          dog I love            1
    9   I love sandwiches            2
    10    love sandwiches            2
    >>> (contextualize(data).window(7).stride(1).min_window_size(7)
    ...   .text_col('token').to_pandas())
                                      token  document_id
    0   The quick brown fox jumped over the            1
    1  quick brown fox jumped over the lazy            1
    2    brown fox jumped over the lazy dog            1
    3        fox jumped over the lazy dog I            1
    4       jumped over the lazy dog I love            1
    5   over the lazy dog I love sandwiches            1

    ``stride`` determines how many rows to skip between each window start. This can
    be used to reduce the total number of windows generated.

    >>> contextualize(data).window(4).stride(2).text_col('token').to_pandas()
                        token  document_id
    0     The quick brown fox            1
    2   brown fox jumped over            1
    4    jumped over the lazy            1
    6          the lazy dog I            1
    8   dog I love sandwiches            1
    10        love sandwiches            2

    ``groupby`` determines how to group the rows. For example, we would like to have
    context windows that don't cross document boundaries. In this case, we can
    pass ``document_id`` as the group by.

    >>> (contextualize(data)
    ...     .window(4).stride(2).text_col('token').groupby('document_id')
    ...     .to_pandas())
                       token  document_id
    0    The quick brown fox            1
    2  brown fox jumped over            1
    4   jumped over the lazy            1
    6           the lazy dog            1
    9      I love sandwiches            2

    ``min_window_size`` determines the minimum size of the context windows
    that are generated.This can be used to trim the last few context windows
    which have size less than ``min_window_size``.
    By default context windows of size 1 are skipped.

    >>> (contextualize(data)
    ...     .window(6).stride(3).text_col('token').groupby('document_id')
    ...     .to_pandas())
                                 token  document_id
    0  The quick brown fox jumped over            1
    3     fox jumped over the lazy dog            1
    6                     the lazy dog            1
    9                I love sandwiches            2

    >>> (contextualize(data)
    ...     .window(6).stride(3).min_window_size(4).text_col('token')
    ...     .groupby('document_id')
    ...     .to_pandas())
                                 token  document_id
    0  The quick brown fox jumped over            1
    3     fox jumped over the lazy dog            1

    """
    return Contextualizer(raw_df)


class Contextualizer:
    """Create context windows from a DataFrame.
    See [lancedb.context.contextualize][].
    """

    def __init__(self, raw_df):
        self._text_col = None
        self._groupby = None
        self._stride = None
        self._window = None
        self._min_window_size = _UNSET
        self._raw_df = raw_df

    def window(self, window: int) -> Contextualizer:
        """Set the window size. i.e., how many rows to include in each window.

        Parameters
        ----------
        window: int
            The window size.
        """
        self._window = window
        return self

    def stride(self, stride: int) -> Contextualizer:
        """Set the stride. i.e., how many rows to skip between each window.

        Parameters
        ----------
        stride: int
            The stride.
        """
        self._stride = stride
        return self

    def groupby(self, groupby: str) -> Contextualizer:
        """Set the groupby column. i.e., how to group the rows.
        Windows don't cross groups

        Parameters
        ----------
        groupby: str
            The groupby column.
        """
        self._groupby = groupby
        return self

    def text_col(self, text_col: str) -> Contextualizer:
        """Set the text column used to make the context window.

        Parameters
        ----------
        text_col: str
            The text column.
        """
        self._text_col = text_col
        return self

    def min_window_size(self, min_window_size: int) -> Contextualizer:
        """Set the (optional) min_window_size size for the context window.

        Parameters
        ----------
        min_window_size: int
            The min_window_size.
        """
        self._min_window_size = min_window_size
        return self

    @deprecation.deprecated(
        deprecated_in="0.3.1",
        removed_in="0.4.0",
        current_version=__version__,
        details="Use to_pandas() instead",
    )
    def to_df(self) -> "pd.DataFrame":
        return self.to_pandas()

    def to_pandas(self) -> "pd.DataFrame":
        """Create the context windows and return a DataFrame."""
        if pd is None:
            raise ImportError(
                "pandas is required to create context windows using lancedb"
            )

        if self._text_col not in self._raw_df.columns.tolist():
            raise MissingColumnError(self._text_col)

        def positive_int(name: str, value: object) -> int:
            if isinstance(value, np.integer) and not isinstance(value, np.timedelta64):
                value = int(value)
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise MissingValueError(f"{name} must be a positive integer")
            return value

        window = positive_int("window", self._window)
        stride = positive_int("stride", self._stride)
        if self._min_window_size is _UNSET:
            min_window_size = min(2, window)
        else:
            min_window_size = positive_int("min_window_size", self._min_window_size)
            if min_window_size > window:
                raise ValueError("min_window_size must be less than or equal to window")

        def process_group(grp):
            # For each group, create the text rolling window
            # with values of size >= min_window_size
            text = grp[self._text_col]
            # Null rows count towards the window but add no text.
            is_null = text.isna().values
            text = text.values
            contexts = grp.iloc[::stride, :].copy()
            windows = [
                " ".join(
                    text[i]
                    for i in range(start_i, min(start_i + window, len(grp)))
                    if not is_null[i]
                )
                for start_i in range(0, len(grp), stride)
                if min(start_i + window, len(grp)) - start_i >= min_window_size
            ]
            # if last few rows dropped
            if len(windows) < len(contexts):
                contexts = contexts.iloc[: len(windows)]
            contexts[self._text_col] = windows
            return contexts

        groupby = self._groupby
        if groupby is None:
            return process_group(self._raw_df)

        def has_label(label) -> bool:
            return label in self._raw_df.columns or label in self._raw_df.index.names

        def is_label_like(val) -> bool:
            return isinstance(val, (str, tuple)) or (
                val is not None and bool(pd.api.types.is_scalar(val))
            )

        def validate_grouper(grouper: pd.Grouper) -> None:
            if grouper.key is not None and grouper.key not in self._raw_df.columns:
                raise MissingColumnError(grouper.key)

        if isinstance(groupby, pd.Grouper):
            validate_grouper(groupby)
        else:
            keys = groupby if isinstance(groupby, list) else [groupby]
            match_axis_length = isinstance(groupby, list) and len(keys) == len(
                self._raw_df.index
            )
            any_callable = any(callable(g) or isinstance(g, dict) for g in keys)
            any_groupers = any(isinstance(g, pd.Grouper) for g in keys)
            arraylike_types = (
                (list, tuple, pd.Series, pd.Index, np.ndarray)
                if np is not None
                else (list, tuple, pd.Series, pd.Index)
            )
            any_arraylike = any(isinstance(g, arraylike_types) for g in keys)
            if not (
                not any_callable
                and not any_arraylike
                and not any_groupers
                and match_axis_length
                and not all(has_label(g) for g in keys)
            ):
                for g in keys:
                    if isinstance(g, pd.Grouper):
                        validate_grouper(g)
                    elif is_label_like(g):
                        try:
                            hash(g)
                        except TypeError:
                            continue
                        if not has_label(g):
                            raise MissingColumnError(g)

        # pandas distinguishes lists of column labels from row-aligned group labels.
        grouped = self._raw_df.groupby(groupby, sort=False)
        groups = [process_group(grp) for _, grp in grouped]
        if not groups:
            # No rows left to group (pandas drops null keys): window zero rows
            return process_group(self._raw_df.iloc[0:0])
        # concat result from all groups
        return pd.concat(groups)

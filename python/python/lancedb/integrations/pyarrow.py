# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import contextlib
import logging
import operator
import warnings
from typing import Any, List, Optional, Tuple, Union, Literal

import pyarrow as pa
import pyarrow.dataset

from ..arrow import _empty_table_for_schema
from ..table import Table
from ..util import polars_enums_to_widen, polars_schema, to_polars_arrow

Filter = Union[str, pa.compute.Expression]
Keys = Union[str, List[str]]
JoinType = Literal[
    "left semi",
    "right semi",
    "left anti",
    "right anti",
    "inner",
    "left outer",
    "right outer",
    "full outer",
]


def _close_on_error(reader: Any, primary_error: BaseException) -> None:
    """Close a reader after an error without masking the primary exception."""
    try:
        reader.close()
    except Exception as close_err:
        logging.debug(
            "Failed to close PyArrow reader during error cleanup: %s",
            close_err,
        )
        primary_error.add_note(f"Cleanup close() also failed: {close_err!r}")


@contextlib.contextmanager
def _closing_preserving_error(reader: Any):
    """Close a reader on exit without masking an active primary exception."""
    try:
        yield reader
    except BaseException as exc:
        _close_on_error(reader, exc)
        raise
    else:
        reader.close()


class PyarrowScannerAdapter(pa.dataset.Scanner):
    def __init__(
        self,
        table: Table,
        columns: Optional[List[str]] = None,
        filter: Optional[Filter] = None,
        batch_size: Optional[int] = None,
        batch_readahead: Optional[int] = None,
        fragment_readahead: Optional[int] = None,
        fragment_scan_options: Optional[Any] = None,
        use_threads: bool = True,
        memory_pool: Optional[Any] = None,
    ):
        self.table = table
        self.columns = columns
        self.filter = filter
        if batch_size is not None:
            try:
                batch_size = operator.index(batch_size)
            except TypeError:
                raise TypeError("batch_size must be an integer or None") from None
            if batch_size <= 0:
                raise ValueError("batch_size must be positive")
        self.batch_size = batch_size
        # Match PyArrow Scanner semantics: accept int (including bool) >= 0 and
        # reject negative values. When forwarding to LanceDB's local scanner,
        # bool is normalized via int() and 0 is clamped to 1 because Lance's
        # scanner rejects batch_readahead=0 and V1 hangs on fragment_readahead=0.
        if batch_readahead is not None:
            if not isinstance(batch_readahead, int):
                raise TypeError("batch_readahead must be an integer or None")
            if batch_readahead < 0:
                raise ValueError("batch_readahead must be non-negative")
        if fragment_readahead is not None:
            if not isinstance(fragment_readahead, int):
                raise TypeError("fragment_readahead must be an integer or None")
            if fragment_readahead < 0:
                raise ValueError("fragment_readahead must be non-negative")
        self.batch_readahead = batch_readahead
        self.fragment_readahead = fragment_readahead
        if fragment_scan_options is not None:
            raise NotImplementedError("fragment_scan_options not supported")
        if use_threads is False:
            raise NotImplementedError("use_threads=False not supported")
        if memory_pool is not None:
            raise NotImplementedError("memory_pool not supported")

    def _is_local_native_table(self) -> bool:
        async_table = getattr(self.table, "_table", None)
        inner = getattr(async_table, "_inner", None)
        if inner is None or not hasattr(inner, "_is_native"):
            return False
        return bool(inner._is_native())

    def _can_forward_readahead_hints(self) -> bool:
        """Forward PyArrow readahead hints only on local base-table scans.

        Remote tables, active RTE/MemWAL tables, and tables with Namespace
        ``QueryTable`` pushdown keep the legacy debug-log ignore behavior so
        existing PyArrow/DuckDB integrations are never broken or silently
        defeated by readahead hints.
        """
        if not self._is_local_native_table():
            return False
        pushdown_ops = getattr(self.table, "_pushdown_operations", ())
        if (
            getattr(self.table, "_namespace_client", None) is not None
            and "QueryTable" in pushdown_ops
        ):
            return False
        inner = self.table._table._inner
        if hasattr(inner, "_has_rte_spec_sync") and inner._has_rte_spec_sync():
            return False
        return True

    def _apply_readahead_hints(self, query: Any) -> tuple[Any, bool]:
        if self.batch_readahead is None and self.fragment_readahead is None:
            return query, False
        if not self._can_forward_readahead_hints():
            if self.batch_readahead is not None:
                logging.debug(
                    "ignoring batch_readahead on remote, RTE, or "
                    "QueryTable pushdown table"
                )
            if self.fragment_readahead is not None:
                logging.debug(
                    "ignoring fragment_readahead on remote, RTE, or "
                    "QueryTable pushdown table"
                )
            return query, False
        if self.batch_readahead is not None:
            query = query.batch_readahead(max(1, int(self.batch_readahead)))
        if self.fragment_readahead is not None:
            query = query.fragment_readahead(max(1, int(self.fragment_readahead)))
        return query, True

    def _to_batches_with_readahead_fallback(self, query: Any) -> pa.RecordBatchReader:
        query, applied_hints = self._apply_readahead_hints(query)
        try:
            return query.to_batches(batch_size=self.batch_size)
        except NotImplementedError as err:
            # If another writer concurrently enabled RTE between our pre-check
            # and query planning, drop optional PyArrow readahead hints and
            # retry on the RTE scanner instead of failing an otherwise valid read.
            if applied_hints and "MemWAL LSM / RTE" in str(err):
                logging.debug(
                    "ignoring readahead hints after concurrent RTE enable: %s", err
                )
                query = query.batch_readahead(None).fragment_readahead(None)
                return query.to_batches(batch_size=self.batch_size)
            raise

    def count_rows(self):
        """Count matching rows.

        SQL string filters delegate to ``table.count_rows(filter)`` (metadata /
        count pushdown, unaffected by readahead hints). PyArrow compute
        expression filters stream through :meth:`to_reader` so memory remains
        bounded by the configured batch size and readahead hints.
        """
        if isinstance(self.filter, pa.compute.Expression):
            # stream the batches so memory does not grow with the matching rows
            with _closing_preserving_error(self.to_reader()) as reader:
                return sum(batch.num_rows for batch in reader)
        return self.table.count_rows(self.filter)

    def from_batches(self, **kwargs):
        raise NotImplementedError

    def from_dataset(self, **kwargs):
        raise NotImplementedError

    def from_fragment(self, **kwargs):
        raise NotImplementedError

    def _source_schema(self) -> pa.Schema:
        query = self.table.search()
        output_schema = getattr(query, "output_schema", None)
        if output_schema is None:
            # Test doubles and older custom Table implementations may not expose
            # schema planning. Their logical schema is the best data-free fallback.
            return self.table.schema

        # Blob scans automatically expose _rowid to the source reader even when
        # it was not explicitly requested. Mirror that preparation so expression
        # filters bind against exactly the schema to_batches() will return.
        query_for_scan = getattr(query, "_query_for_scan", None)
        if query_for_scan is not None and query_for_scan().with_row_id:
            query = query.with_row_id(True)
        query = query.limit(1)
        return query.output_schema()

    def head(self, num_rows: int):
        if num_rows == 0:
            if isinstance(self.filter, pa.compute.Expression):
                with _closing_preserving_error(
                    pa.RecordBatchReader.from_batches(self._source_schema(), iter(()))
                ) as source_reader:
                    scanner = pa.dataset.Scanner.from_batches(
                        source_reader,
                        columns=self.columns,
                        filter=self.filter,
                    )
                    return _empty_table_for_schema(scanner.projected_schema)
            with _closing_preserving_error(self.to_reader(limit=1)) as reader:
                return _empty_table_for_schema(reader.schema)
        with _closing_preserving_error(self.to_reader(limit=num_rows)) as reader:
            return reader.read_all()

    @property
    def dataset_schema(self):
        return self._source_schema()

    @property
    def projected_schema(self):
        return self.head(0).schema

    # Without this method, `pyarrow.dataset.write_dataset` reads the C++ scanner
    # that this adapter doesn't have, and crashes the process.
    def __arrow_c_stream__(self, requested_schema: Optional[object] = None):
        return self.to_reader().__arrow_c_stream__(requested_schema)

    def scan_batches(self):
        return self.to_reader()

    def take(self, indices: List[int]):
        raise NotImplementedError

    def to_batches(self):
        return self.to_reader()

    def to_table(self):
        with _closing_preserving_error(self.to_reader()) as reader:
            return reader.read_all()

    def to_reader(self, *, limit: Optional[int] = None):
        if isinstance(self.filter, pa.compute.Expression):
            return self._to_reader_with_expression(limit=limit)
        query = self.table.search()
        # Disable the builtin limit. Local native tables accept limit(None)
        # directly, avoiding an extra unbounded count_rows() pre-scan.
        if limit is None:
            if self._is_local_native_table():
                query.limit(None)
            else:
                num_rows = self.count_rows()
                query.limit(num_rows)
        elif limit <= 0:
            raise ValueError("limit must be positive")
        else:
            query.limit(limit)
        if self.columns is not None:
            query = query.select(self.columns)
        if self.filter is not None:
            query = query.where(self.filter, prefilter=True)
        return self._select_columns(self._to_batches_with_readahead_fallback(query))

    def _select_columns(self, reader: pa.RecordBatchReader) -> pa.RecordBatchReader:
        # Blob scans put the row ids last, whether or not they were requested.
        names = reader.schema.names if self.columns is None else list(self.columns)
        if reader.schema.names == names:
            return reader
        schema = pa.schema(
            [reader.schema.field(name) for name in names],
            metadata=reader.schema.metadata,
        )

        def batches():
            with _closing_preserving_error(reader):
                for batch in reader:
                    yield batch.select(names)

        return pa.RecordBatchReader.from_batches(schema, batches())

    def _scanner_with_expression(self):
        # LanceDB filters are SQL strings, but engines such as DuckDB push down
        # pyarrow compute expressions.  Scan the table and apply the filter and
        # projection with pyarrow, since the filter may reference columns that
        # are not part of the projection.
        query = self.table.search()
        if self._is_local_native_table():
            query = query.limit(None)
        else:
            query = query.limit(self.table.count_rows())
        from_batches_kwargs: dict[str, Any] = {
            "columns": self.columns,
            "filter": self.filter,
        }
        # PyArrow Scanner.from_batches raises TypeError if None is passed
        # explicitly for readahead kwargs, so only include non-None values.
        if self.batch_readahead is not None:
            from_batches_kwargs["batch_readahead"] = self.batch_readahead
        if self.fragment_readahead is not None:
            from_batches_kwargs["fragment_readahead"] = self.fragment_readahead
        source_reader = self._to_batches_with_readahead_fallback(query)
        try:
            scanner = pa.dataset.Scanner.from_batches(
                source_reader,
                **from_batches_kwargs,
            )
        except BaseException as exc:
            _close_on_error(source_reader, exc)
            raise
        return scanner, source_reader

    def _to_reader_with_expression(self, *, limit: Optional[int] = None):
        if limit is not None and limit <= 0:
            raise ValueError("limit must be positive")
        scanner, source_reader = self._scanner_with_expression()
        if limit is not None:
            with _closing_preserving_error(source_reader):
                table = scanner.head(limit)
            return table.to_reader()
        try:
            return scanner.to_reader()
        except BaseException as exc:
            _close_on_error(source_reader, exc)
            raise


class PyarrowDatasetAdapter(pa.dataset.Dataset):
    def __init__(self, table: Table):
        self.table = table

    def __arrow_c_stream__(self, requested_schema: Optional[object] = None):
        return self.scanner().__arrow_c_stream__(requested_schema)

    def count_rows(self, filter: Optional[Filter] = None):
        return self.scanner(filter=filter).count_rows()

    def get_fragments(self, filter: Optional[Filter] = None):
        raise NotImplementedError

    def head(
        self,
        num_rows: int,
        columns: Optional[List[str]] = None,
        filter: Optional[Filter] = None,
        batch_size: Optional[int] = None,
        batch_readahead: Optional[int] = None,
        fragment_readahead: Optional[int] = None,
        fragment_scan_options: Optional[Any] = None,
        use_threads: bool = True,
        memory_pool: Optional[Any] = None,
    ):
        return self.scanner(
            columns,
            filter,
            batch_size,
            batch_readahead,
            fragment_readahead,
            fragment_scan_options,
            use_threads,
            memory_pool,
        ).head(num_rows)

    def join(
        self,
        right_dataset: Any,
        keys: Keys,
        right_keys: Optional[Keys] = None,
        join_type: Optional[JoinType] = None,
        left_suffix: Optional[str] = None,
        right_suffix: Optional[str] = None,
        coalesce_keys: bool = True,
        use_threads: bool = True,
    ):
        raise NotImplementedError

    def join_asof(
        self,
        right_dataset: Any,
        on: str,
        by: Keys,
        tolerance: int,
        right_on: Optional[str] = None,
        right_by: Optional[Keys] = None,
    ):
        raise NotImplementedError

    @property
    def partition_expression(self):
        raise NotImplementedError

    def replace_schema(self, schema: pa.Schema):
        raise NotImplementedError

    def scanner(
        self,
        columns: Optional[List[str]] = None,
        filter: Optional[Filter] = None,
        batch_size: Optional[int] = None,
        batch_readahead: Optional[int] = None,
        fragment_readahead: Optional[int] = None,
        fragment_scan_options: Optional[Any] = None,
        use_threads: bool = True,
        memory_pool: Optional[Any] = None,
    ):
        return PyarrowScannerAdapter(
            self.table,
            columns,
            filter,
            batch_size,
            batch_readahead,
            fragment_readahead,
            fragment_scan_options,
            use_threads,
            memory_pool,
        )

    @property
    def schema(self):
        # Scans return blob descriptors and row ids instead of the stored blobs.
        return self.scanner()._source_schema()

    def sort_by(self, sorting: Union[str, List[Tuple[str, bool]]]):
        raise NotImplementedError

    def take(
        self,
        indices: List[int],
        columns: Optional[List[str]] = None,
        filter: Optional[Filter] = None,
        batch_size: Optional[int] = None,
        batch_readahead: Optional[int] = None,
        fragment_readahead: Optional[int] = None,
        fragment_scan_options: Optional[Any] = None,
        use_threads: bool = True,
        memory_pool: Optional[Any] = None,
    ):
        raise NotImplementedError

    def to_batches(
        self,
        columns: Optional[List[str]] = None,
        filter: Optional[Filter] = None,
        batch_size: Optional[int] = None,
        batch_readahead: Optional[int] = None,
        fragment_readahead: Optional[int] = None,
        fragment_scan_options: Optional[Any] = None,
        use_threads: bool = True,
        memory_pool: Optional[Any] = None,
    ):
        return self.scanner(
            columns,
            filter,
            batch_size,
            batch_readahead,
            fragment_readahead,
            fragment_scan_options,
            use_threads,
            memory_pool,
        ).to_batches()

    def to_table(
        self,
        columns: Optional[List[str]] = None,
        filter: Optional[Filter] = None,
        batch_size: Optional[int] = None,
        batch_readahead: Optional[int] = None,
        fragment_readahead: Optional[int] = None,
        fragment_scan_options: Optional[Any] = None,
        use_threads: bool = True,
        memory_pool: Optional[Any] = None,
    ):
        return self.scanner(
            columns,
            filter,
            batch_size,
            batch_readahead,
            fragment_readahead,
            fragment_scan_options,
            use_threads,
            memory_pool,
        ).to_table()


def _to_polars_scan(data: Any) -> Any:
    """Convert scanned data, and warn about values that a Polars Enum loses.

    A lazy scan has its schema before it reads data, so the type cannot change here.
    """
    data = to_polars_arrow(data)
    lossy = [series.name for series in polars_enums_to_widen(data)]
    if lossy:
        warnings.warn(
            f"Columns {lossy} have values outside the categories of their Polars Enum. "
            "A lazy scan reads those values as null. Use table.search().to_polars() to "
            "read them as Categorical.",
            stacklevel=2,
        )
    return data


class _PolarsDatasetAdapter(PyarrowDatasetAdapter):
    """A dataset for Polars, which has no extension types and reads their storage."""

    @property
    def schema(self):
        return polars_schema(super().schema)

    def head(self, *args, **kwargs):
        return _to_polars_scan(super().head(*args, **kwargs))

    def to_table(self, *args, **kwargs):
        return _to_polars_scan(super().to_table(*args, **kwargs))

    def to_batches(self, *args, **kwargs):
        # Polars 1.40 and later scan the batches instead of calling to_table().
        return map(_to_polars_scan, super().to_batches(*args, **kwargs))

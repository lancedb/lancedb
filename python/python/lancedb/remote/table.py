# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
import deprecation
import logging
from functools import cached_property, wraps
import os
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Union,
    Literal,
    overload,
)
import warnings

from lancedb import __version__
from lancedb.sql import QueryParameters
from lancedb._blob import BlobFile

from lancedb._lancedb import (
    AddColumnsResult,
    AddResult,
    AlterColumnsResult,
    UpdateFieldMetadataResult,
    DeleteResult,
    DropColumnsResult,
    FtsToken,
    FunctionColumnStatus,
    IndexConfig,
    RTEWriteSpec,
    MergeResult,
    UpdateResult,
)
from lancedb.embeddings.base import EmbeddingFunctionConfig
from lancedb.expr import Expr
from lancedb.index import (
    FTS,
    BTree,
    Bitmap,
    LabelList,
)
from lancedb.prewarm import PrewarmDataPlan, PrewarmDataResult
from lancedb.cleanup import CleanupPlan, CleanupResult
from lancedb.job import Job
from lancedb.functions import (
    FunctionProvenance,
    FunctionApplication,
    FunctionRetryPolicy,
    RefreshColumnResult,
)
from lancedb.remote.db import LOOP
from lancedb.table import (
    IndexConfigType,
    _legacy_create_index_params,
    _maybe_add_fts_error_note,
)
import pyarrow as pa

from lancedb.common import DATA, VEC, VECTOR_COLUMN_NAME
from lancedb._blob import validate_blob_mode
from lancedb.merge import LanceMergeInsertBuilder
from lancedb.embeddings import EmbeddingFunctionRegistry
from lancedb.table import _normalize_progress

from ..query import (
    FullTextOperator,
    AnalyzePlanDistributedMetrics,
    DocumentGranularity,
    FullTextQuery,
    LanceQueryBuilder,
    LanceTakeQueryBuilder,
)
from ..table import (
    AsyncTable,
    BlobMode,
    Branches,
    CompactionOptions,
    CompactionResult,
    IndexStatistics,
    Query,
    StagedWrite,
    Table,
    TableDelta,
    Tags,
)
from ..types import AddMode, BaseTokenizerType, ScalarIndexType
from ..util import infer_vector_column_name

if TYPE_CHECKING:
    import lance
    import polars as pl
    from .._lancedb import OptimizeStats


def _deprecated_keyword(old_name: str, new_name: str):
    """Keep old remote-only keyword names without changing the Table signature."""

    def decorate(method):
        @wraps(method)
        def wrapped(self, *args, **kwargs):
            if old_name in kwargs:
                if new_name in kwargs:
                    raise TypeError(f"Cannot specify both {old_name} and {new_name}")
                warnings.warn(
                    f"{old_name} is deprecated; use {new_name} instead",
                    DeprecationWarning,
                    stacklevel=2,
                )
                kwargs[new_name] = kwargs.pop(old_name)
            return method(self, *args, **kwargs)

        return wrapped

    return decorate


class RemoteTable(Table):
    def __init__(
        self,
        table: AsyncTable,
        db_name: str,
        *,
        connection_state: Optional[Union[str, Callable[[], str]]] = None,
        namespace_path: Optional[List[str]] = None,
    ):
        self._table_handle = table
        self._name = table.name
        self.db_name = db_name
        self._connection_state = connection_state
        self._namespace_path = list(namespace_path or [])
        self._checkout_version: Optional[int] = None
        # The branch this handle is scoped to (None == main). Persisted so a
        # fork/pickle reopen restores the branch instead of reverting to main.
        self._branch: Optional[str] = None
        self._pid = os.getpid()

    def _serialized_connection_state(self) -> str:
        if self._connection_state is None:
            raise RuntimeError(
                "Cannot reopen this LanceDB Enterprise table because it does not "
                "carry serialized connection state"
            )
        if callable(self._connection_state):
            self._connection_state = self._connection_state()
        return self._connection_state

    @property
    def _table(self) -> AsyncTable:
        self._ensure_open()
        assert self._table_handle is not None
        return self._table_handle

    @_table.setter
    def _table(self, table: AsyncTable) -> None:
        self._table_handle = table
        self._name = table.name
        self._pid = os.getpid()

    def _ensure_open(self) -> None:
        pid = os.getpid()
        if self._table_handle is not None and self._pid == pid:
            return

        # Pickle clears the handle; fork inherits a handle created in the
        # parent process. In both cases reopen before touching the Rust client.
        from lancedb import deserialize_conn

        db = deserialize_conn(self._serialized_connection_state(), for_worker=True)
        # Reopen on the same branch and pinned version (branch=None / version=None
        # reproduce the plain main-latest open).
        table = db.open_table(
            self._name,
            namespace_path=self._namespace_path,
            branch=self._branch,
            version=self._checkout_version,
        )

        self._table_handle = table._table
        self.db_name = table.db_name
        self._pid = pid

    def __getstate__(self) -> dict:
        return {
            "connection_state": self._serialized_connection_state(),
            "db_name": self.db_name,
            "name": self.name,
            "namespace_path": self._namespace_path,
            "checkout_version": self._checkout_version,
            "branch": self._branch,
        }

    def __setstate__(self, state: dict) -> None:
        self._table_handle = None
        self._name = state["name"]
        self.db_name = state["db_name"]
        self._connection_state = state["connection_state"]
        self._namespace_path = state["namespace_path"]
        self._checkout_version = state["checkout_version"]
        self._branch = state.get("branch")
        self._pid = None

    @property
    def name(self) -> str:
        """The name of the table"""
        return self._name

    @property
    def namespace(self) -> List[str]:
        return self._namespace_path

    @deprecation.deprecated(
        deprecated_in="0.33.1",
        current_version=__version__,
        details="Use update_field_metadata() instead.",
    )
    def replace_field_metadata(self, field_name: str, new_metadata: Dict[str, str]):
        LOOP.run(self._table.replace_field_metadata(field_name, new_metadata))

    def __repr__(self) -> str:
        identifier = "$".join([*self._namespace_path, self.name])
        return f"RemoteTable({self.db_name}.{identifier})"

    @property
    def schema(self) -> pa.Schema:
        """The [Arrow Schema](https://arrow.apache.org/docs/python/api/datatypes.html#)
        of this Table

        """
        return LOOP.run(self._table.schema())

    @property
    def version(self) -> int:
        """Get the current version of the table"""
        return LOOP.run(self._table.version())

    @property
    def tags(self) -> Tags:
        return Tags(self._table)

    @property
    def branches(self) -> Branches:
        """Branch management for the table.

        ``create``/``checkout`` return a new table handle scoped to the branch;
        writes on it do not affect ``main``.
        """
        return Branches(self)

    def current_branch(self) -> Optional[str]:
        """The branch this table handle is scoped to, or ``None`` for ``main``."""
        return self._table.current_branch()

    def _wrap_branch_handle(
        self, async_table: AsyncTable, version: Optional[int] = None
    ) -> "RemoteTable":
        # A branch handle stays a RemoteTable with the same connection context.
        # Record the branch and version pin so a fork/pickle reopen restores both.
        handle = RemoteTable(
            async_table,
            self.db_name,
            connection_state=self._connection_state,
            namespace_path=self._namespace_path,
        )
        handle._branch = async_table.current_branch()
        handle._checkout_version = version
        return handle

    @cached_property
    def embedding_functions(self) -> Dict[str, EmbeddingFunctionConfig]:
        """
        Get the embedding functions for the table

        Returns
        -------
        funcs: dict
            A mapping of the vector column to the embedding function
            or empty dict if not configured.
        """
        return EmbeddingFunctionRegistry.get_instance().parse_functions(
            self.schema.metadata
        )

    def list_versions(self):
        """List all versions of the table"""
        return LOOP.run(self._table.list_versions())

    def delta(
        self,
        from_version: int | str,
        to_version: Optional[int | str] = None,
    ) -> TableDelta:
        """Compare two versions or tags.

        Streamed version deltas are not supported by LanceDB Enterprise tables;
        this raises ``NotImplementedError``.
        """
        async_delta = LOOP.run(self._table.delta(from_version, to_version))
        return TableDelta(async_delta._inner)

    def to_arrow(self, *, blob_mode: BlobMode = "lazy") -> pa.Table:
        """to_arrow() is not supported in LanceDB Enterprise."""
        validate_blob_mode(blob_mode)
        raise NotImplementedError(
            "to_arrow() is not supported in LanceDB Enterprise. "
            "Use table.search().to_batches() to stream results or "
            "table.search().to_arrow() to materialize them."
        )

    def to_pandas(self, blob_mode: BlobMode = "lazy", **kwargs):
        """to_pandas() is not supported in LanceDB Enterprise."""
        validate_blob_mode(blob_mode)
        raise NotImplementedError(
            "to_pandas() is not supported in LanceDB Enterprise. "
            "Use table.search().to_pandas() instead."
        )

    def to_lance(self, **kwargs) -> "lance.LanceDataset":
        """Direct Lance dataset access is not supported in LanceDB Enterprise.

        Use ``table.search().to_arrow()`` to read query results through the server.
        """
        return LOOP.run(self._table.to_lance(**kwargs))

    def to_polars(self, batch_size=None) -> "pl.LazyFrame":
        """Use ``table.search().to_polars()`` to read query results."""
        raise NotImplementedError(
            "to_polars() is not supported in LanceDB Enterprise. "
            "Use table.search().to_polars() instead."
        )

    def checkout(self, version: Union[int, str, datetime]):
        """Check out a version number, tag, or timestamp as a read-only view in place.

        A timestamp selects the highest retained version on this branch whose
        reported commit time is at or before the cutoff.

        A tag must belong to this handle's current branch. To read a tag on
        another branch, first obtain that branch's handle with
        `table.branches.checkout("branch_name")`, then call `checkout(tag)` on
        that handle. A tag on another branch raises an error without changing
        the current selection.

        Call `checkout_latest()` to return to the latest version of this branch.
        """
        result = LOOP.run(self._table.checkout(version))
        self._checkout_version = self.version
        return result

    def checkout_latest(self):
        result = LOOP.run(self._table.checkout_latest())
        self._checkout_version = None
        return result

    def restore(self, version: Optional[Union[int, str]] = None):
        result = LOOP.run(self._table.restore(version))
        self._checkout_version = None
        return result

    def list_indices(self) -> Iterable[IndexConfig]:
        """List all the indices on the table"""
        return LOOP.run(self._table.list_indices())

    def tokenize(
        self,
        query: str,
        *,
        column: Optional[str] = None,
        index_name: Optional[str] = None,
    ) -> Iterable[FtsToken]:
        """Tokenize a query using the tokenizer configured on an FTS index.

        Model-backed tokenizers such as ``jieba/*`` and ``lindera/*`` are
        rebuilt in the client process from index metadata. In LanceDB Enterprise,
        this means the same tokenizer model files must also exist locally
        (under ``LANCE_LANGUAGE_MODEL_HOME``) and must match the files the
        server uses. A mismatch cannot be detected: the returned tokens may
        differ from what the server's index produces. If the model files are
        missing, an error naming the tokenizer is raised.
        """
        return LOOP.run(
            self._table.tokenize(query, column=column, index_name=index_name)
        )

    @_deprecated_keyword("index_uuid", "index_name")
    def index_stats(self, index_name: str) -> Optional[IndexStatistics]:
        """List all the stats of a specified index"""
        return LOOP.run(self._table.index_stats(index_name))

    @deprecation.deprecated(
        deprecated_in="0.25.0",
        current_version=__version__,
        details="Use create_index() with config=BTree()/Bitmap()/LabelList() instead.",
    )
    def create_scalar_index(
        self,
        column: str,
        *,
        replace: bool = True,
        index_type: ScalarIndexType = "BTREE",
        wait_timeout: Optional[timedelta] = None,
        name: Optional[str] = None,
        exist_ok: bool = False,
    ):
        """Create a scalar index on a column.

        .. deprecated:: 0.25.0
            Use :meth:`create_index` with a BTree, Bitmap, or LabelList config instead.
            Example: ``table.create_index("column", config=BTree())``
        """
        if index_type == "scalar":
            warnings.warn(
                'index_type="scalar" is deprecated; use "BTREE" instead',
                DeprecationWarning,
                stacklevel=2,
            )
            index_type = "BTREE"
        if index_type == "BTREE":
            config = BTree()
        elif index_type == "BITMAP":
            config = Bitmap()
        elif index_type == "LABEL_LIST":
            config = LabelList()
        else:
            raise ValueError(f"Unknown index type {index_type}")
        return LOOP.run(
            self._table.create_index(
                column,
                replace=replace,
                exist_ok=exist_ok,
                config=config,
                wait_timeout=wait_timeout,
                name=name,
            )
        )

    @deprecation.deprecated(
        deprecated_in="0.25.0",
        current_version=__version__,
        details="Use create_index() with config=FTS() instead.",
    )
    @_deprecated_keyword("column", "field_names")
    def create_fts_index(
        self,
        field_names: Union[str, List[str]],
        *,
        ordering_field_names: Optional[Union[str, List[str]]] = None,
        replace: bool = False,
        writer_heap_size: Optional[int] = 1024 * 1024 * 1024,
        use_tantivy: bool = False,
        tokenizer_name: Optional[str] = None,
        with_position: bool = False,
        # tokenizer configs:
        base_tokenizer: BaseTokenizerType = "simple",
        language: str = "English",
        max_token_length: Optional[int] = 40,
        lower_case: bool = True,
        stem: Optional[bool] = None,
        remove_stop_words: Optional[bool] = None,
        custom_stop_words: Optional[List[str]] = None,
        ascii_folding: bool = True,
        ngram_min_length: int = 3,
        ngram_max_length: int = 3,
        prefix_only: bool = False,
        block_size: int = 128,
        document_granularity: DocumentGranularity = DocumentGranularity.ROW,
        wait_timeout: Optional[timedelta] = None,
        name: Optional[str] = None,
        exist_ok: bool = False,
    ):
        """Create a full-text search index on a column.

        .. deprecated:: 0.25.0
            Use :meth:`create_index` with an FTS config instead.
            Example: ``table.create_index("text_column", config=FTS())``
        """
        if use_tantivy:
            raise ValueError(
                "Tantivy-based FTS has been removed. "
                "Remove use_tantivy and recreate the index with native FTS."
            )
        if ordering_field_names is not None:
            raise ValueError(
                "ordering_field_names was only supported by the removed "
                "Tantivy-based FTS implementation."
            )
        if writer_heap_size != 1024 * 1024 * 1024:
            raise ValueError(
                "writer_heap_size was only supported by the removed "
                "Tantivy-based FTS implementation."
            )
        if not isinstance(field_names, str):
            raise ValueError(
                "Native FTS indexes can only be created on a single field "
                "at a time. To search over multiple text fields, create a "
                "separate FTS index for each field."
            )

        if tokenizer_name is None:
            tokenizer_configs = {
                "base_tokenizer": base_tokenizer,
                "language": language,
                "with_position": with_position,
                "max_token_length": max_token_length,
                "lower_case": lower_case,
                "stem": stem,
                "remove_stop_words": remove_stop_words,
                "custom_stop_words": custom_stop_words,
                "ascii_folding": ascii_folding,
                "ngram_min_length": ngram_min_length,
                "ngram_max_length": ngram_max_length,
                "prefix_only": prefix_only,
            }
        else:
            tokenizer_configs = self.infer_tokenizer_configs(tokenizer_name)
            tokenizer_configs["custom_stop_words"] = custom_stop_words

        config = FTS(
            block_size=block_size,
            document_granularity=document_granularity,
            **tokenizer_configs,
        )

        try:
            LOOP.run(
                self._table.create_index(
                    field_names,
                    replace=replace,
                    exist_ok=exist_ok,
                    config=config,
                    name=name,
                    wait_timeout=wait_timeout,
                )
            )
        except (ValueError, RuntimeError) as e:
            _maybe_add_fts_error_note(
                e,
                base_tokenizer=config.base_tokenizer,
                language=config.language,
            )
            raise e

    # New unified API overload
    @overload
    def create_index(
        self,
        column: str,
        /,
        *,
        config: IndexConfigType,
        replace: bool = ...,
        wait_timeout: Optional[timedelta] = ...,
        name: Optional[str] = ...,
        exist_ok: bool = ...,
        train: bool = ...,
    ) -> None: ...

    # Legacy API overload (deprecated)
    @overload
    def create_index(
        self,
        metric: Literal["l2", "cosine", "dot", "hamming"] = ...,
        num_partitions: Optional[int] = ...,
        num_sub_vectors: Optional[int] = ...,
        vector_column_name: str = ...,
        replace: bool = ...,
        accelerator: Optional[str] = ...,
        index_cache_size: Optional[int] = ...,
        num_bits: int = ...,
        index_type: Literal[
            "IVF_FLAT", "IVF_SQ", "IVF_PQ", "IVF_RQ", "IVF_HNSW_SQ", "IVF_HNSW_PQ"
        ] = ...,
        max_iterations: int = ...,
        sample_rate: int = ...,
        m: int = ...,
        ef_construction: int = ...,
        *,
        wait_timeout: Optional[timedelta] = ...,
        name: Optional[str] = ...,
        exist_ok: bool = ...,
        train: bool = ...,
        target_partition_size: Optional[int] = ...,
    ) -> None: ...

    def create_index(
        self,
        metric: str = "l2",
        num_partitions: Optional[int] = None,
        num_sub_vectors: Optional[int] = None,
        vector_column_name: str = VECTOR_COLUMN_NAME,
        replace: bool = True,
        accelerator: Optional[str] = None,
        index_cache_size: Optional[int] = None,
        num_bits: int = 8,
        index_type: Literal[
            "IVF_FLAT",
            "IVF_SQ",
            "IVF_PQ",
            "IVF_RQ",
            "IVF_HNSW_SQ",
            "IVF_HNSW_PQ",
            "IVF_HNSW_FLAT",
        ] = "IVF_PQ",
        max_iterations: int = 50,
        sample_rate: int = 256,
        m: int = 20,
        ef_construction: int = 300,
        *,
        config: Optional[IndexConfigType] = None,
        wait_timeout: Optional[timedelta] = None,
        name: Optional[str] = None,
        exist_ok: bool = False,
        train: bool = True,
        target_partition_size: Optional[int] = None,
    ):
        """Create an index on a column.

        This method supports both the new unified API and the legacy API
        for backwards compatibility. The new API takes the column name as the
        first positional argument and an index configuration object via
        ``config``; the legacy API takes the distance metric as the first
        argument plus separate ``vector_column_name`` / ``num_partitions`` /
        etc. parameters, and emits a ``DeprecationWarning``.

        Parameters
        ----------
        metric : str
            For new API: the column name to index.
            For legacy API: the distance metric ("l2", "cosine", "dot", "hamming").
        config : IndexConfigType, optional
            The index configuration object. If provided, uses the new unified API.
            Can be one of: IvfFlat, IvfPq, IvfSq, IvfRq, HnswPq, HnswSq,
            BTree, Bitmap, LabelList, Fm, NGram, ZoneMap, RTree, ScalarPlugin, FTS.
        replace : bool, default True
            Whether to replace an existing index on this column.
        wait_timeout : timedelta, optional
            Timeout to wait for async indexing to complete.
        name : str, optional
            Custom name for the index.
        train : bool, default True
            Whether to train the index with existing data.

        Examples
        --------
        New API (recommended):

        >>> table.create_index(  # doctest: +SKIP
        ...     "vector", config=IvfPq(distance_type="l2")
        ... )
        >>> table.create_index("category", config=BTree())  # doctest: +SKIP
        >>> table.create_index("content", config=FTS())  # doctest: +SKIP

        Legacy API (deprecated):

        >>> table.create_index(  # doctest: +SKIP
        ...     "l2", vector_column_name="vector"
        ... )
        """
        # Detect whether this is a legacy API call
        legacy_params = _legacy_create_index_params(
            num_partitions=num_partitions,
            num_sub_vectors=num_sub_vectors,
            vector_column_name=vector_column_name,
            accelerator=accelerator,
            index_cache_size=index_cache_size,
            num_bits=num_bits,
            index_type=index_type,
            max_iterations=max_iterations,
            sample_rate=sample_rate,
            m=m,
            ef_construction=ef_construction,
            target_partition_size=target_partition_size,
        )
        is_legacy = self._is_legacy_create_index_call(metric, config, legacy_params)

        if is_legacy:
            warnings.warn(
                "The create_index() API with metric/num_partitions parameters is "
                "deprecated and will be removed in a future version. "
                "Please migrate to the new unified API:\n"
                "  # Old (deprecated):\n"
                "  table.create_index('l2', vector_column_name='my_vector')\n"
                "  # New (recommended):\n"
                "  table.create_index('my_vector', config=IvfPq(distance_type='l2'))",
                DeprecationWarning,
                stacklevel=2,
            )

            # Legacy API: first arg is usually the distance metric
            column, metric = self._legacy_create_index_column(
                metric, vector_column_name
            )

            if accelerator is not None:
                logging.warning(
                    "GPU accelerator is not supported in LanceDB Enterprise "
                    "and will be ignored."
                )

            # Build config from legacy parameters
            config = self._build_vector_config_from_legacy_params(
                metric=metric,
                index_type="IVF_PQ"
                if index_type.upper() == "VECTOR"
                else index_type.upper(),
                num_partitions=num_partitions,
                num_sub_vectors=num_sub_vectors,
                num_bits=num_bits,
                max_iterations=max_iterations,
                sample_rate=sample_rate,
                m=m,
                ef_construction=ef_construction,
                target_partition_size=target_partition_size,
                accelerator=None,
            )

        else:
            column = metric

        return LOOP.run(
            self._table.create_index(
                column,
                replace=replace,
                exist_ok=exist_ok,
                config=config,
                wait_timeout=wait_timeout,
                name=name,
                train=train,
            )
        )

    def create_index_async(
        self,
        column: str,
        *,
        config: IndexConfigType,
        replace: Optional[bool] = None,
        wait_timeout: Optional[timedelta] = None,
        name: Optional[str] = None,
        exist_ok: bool = False,
        train: bool = True,
    ) -> Job:
        """Create an index, returning a handle to the indexing job.

        The job may already be complete when returned; callers must not assume
        the index exists until :meth:`Job.wait` returns.
        """
        return Job(
            LOOP.run(
                self._table.create_index_async(
                    column,
                    replace=replace,
                    exist_ok=exist_ok,
                    config=config,
                    wait_timeout=wait_timeout,
                    name=name,
                    train=train,
                )
            )
        )

    def add(
        self,
        data: DATA,
        mode: str = "append",
        on_bad_vectors: str = "error",
        fill_value: float = 0.0,
        progress: Optional[Union[bool, Callable, Any]] = None,
        write_parallelism: Optional[int] = None,
        allow_external_blob_outside_bases: bool = False,
        retries: Optional[int] = None,
    ) -> AddResult:
        """Add more data to the [Table][lancedb.table.Table].

        It has the same API signature as the LanceDB Embedded version.

        Parameters
        ----------
        data: DATA
            The data to insert into the table. Acceptable types are:

            - dict or list-of-dict

            - pandas.DataFrame

            - pyarrow.Table, pyarrow.RecordBatch, or pyarrow.RecordBatchReader
        mode: str
            The mode to use when writing the data. Valid values are
            "append" and "overwrite".
        on_bad_vectors: str, default "error"
            What to do if any of the vectors are not the same size or contains NaNs.
            One of "error", "drop", "fill".
        fill_value: float, default 0.
            The value to use when filling vectors. Only used if on_bad_vectors="fill".
        progress: bool, callable, or tqdm-like, optional
            A callback or tqdm-compatible progress bar. See
            :meth:`Table.add` for details.
        write_parallelism: int, optional
            Number of partitions to write in parallel. Higher values increase
            throughput but also peak memory use, since each partition buffers
            data in flight. Defaults to an estimate based on the data size,
            capped at the number of CPU cores. Lower this if bulk ingestion is
            using too much memory.
        allow_external_blob_outside_bases: bool, default False
            Not supported in LanceDB Enterprise. Setting this raises.
        retries: int, optional
            Override the retry budget for this call (0 to 255). Zero disables
            retries, including multipart parts. Ambiguous commits are never replayed.

        Returns
        -------
        AddResult
            An object containing the new version number of the table after adding data.
        """
        progress, owns = _normalize_progress(progress)
        try:
            return LOOP.run(
                self._table.add(
                    data,
                    mode=mode,
                    on_bad_vectors=on_bad_vectors,
                    fill_value=fill_value,
                    progress=progress,
                    write_parallelism=write_parallelism,
                    allow_external_blob_outside_bases=allow_external_blob_outside_bases,
                    retries=retries,
                )
            )
        finally:
            if owns:
                progress.close()

    def begin_write(self, mode: AddMode = "append") -> StagedWrite:
        return StagedWrite(LOOP.run(self._table.begin_write(mode)))

    def open_write(self, write_id: str) -> StagedWrite:
        return StagedWrite(LOOP.run(self._table.open_write(write_id)))

    def search(
        self,
        query: Union[VEC, str, os.PathLike[str]] = None,
        vector_column_name: Optional[str] = None,
        query_type="auto",
        ordering_field_name: Optional[str] = None,
        fts_columns: Optional[Union[str, List[str]]] = None,
        fast_search: Optional[bool] = None,
        *,
        operator: Optional[Union[FullTextOperator, Literal["AND", "OR"]]] = None,
    ) -> LanceQueryBuilder:
        """Create a search query to find the nearest neighbors
        of the given query vector. We currently support
        [vector search](https://lancedb.com/docs/search/vector-search/)

        All query options are defined in
        [LanceVectorQueryBuilder][lancedb.query.LanceVectorQueryBuilder].

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("db://...", api_key="...", # doctest: +SKIP
        ...                      region="...") # doctest: +SKIP
        >>> data = [
        ...    {"original_width": 100, "caption": "bar", "vector": [0.1, 2.3, 4.5]},
        ...    {"original_width": 2000, "caption": "foo",  "vector": [0.5, 3.4, 1.3]},
        ...    {"original_width": 3000, "caption": "test", "vector": [0.3, 6.2, 2.6]}
        ... ]
        >>> table = db.create_table("my_table", data) # doctest: +SKIP
        >>> query = [0.4, 1.4, 2.4]
        >>> (table.search(query) # doctest: +SKIP
        ...     .where("original_width > 1000", prefilter=True) # doctest: +SKIP
        ...     .select(["caption", "original_width"]) # doctest: +SKIP
        ...     .limit(2) # doctest: +SKIP
        ...     .to_pandas()) # doctest: +SKIP
          caption  original_width           vector  _distance # doctest: +SKIP
        0     foo            2000  [0.5, 3.4, 1.3]   5.220000 # doctest: +SKIP
        1    test            3000  [0.3, 6.2, 2.6]  23.089996 # doctest: +SKIP

        Parameters
        ----------
        query: list/np.ndarray/str/PIL.Image.Image, default None
            The targeted vector to search for.

            - *default None*.
            Acceptable types are: list, np.ndarray, PIL.Image.Image
            Use a path object with `query_type="vector"` when the embedding
            function supports image files.

        vector_column_name: str, optional
            The name of the vector column to search.

            - If not specified then the vector column is inferred from
            the table schema

            - If the table has multiple vector columns and the query needs a
            vector column, specify *vector_column_name* to resolve ambiguity.

        query_type: str, default "auto"
            The type of search: "auto", "vector", "fts", or "hybrid".
            With "auto", a string query uses full-text search if no vector
            column has an embedding function. Otherwise, it uses the embedding
            function for the inferred or specified vector column, when available.

        fast_search: bool, optional
            Skip a flat search of unindexed data. This may improve
            search performance but search results will not include unindexed data.

            - *default None*, which leaves fast search disabled.

        operator: "AND" or "OR", optional
            Combine terms in a string full-text query; the default is OR.
            Use ``query_type="fts"`` when the table also has embeddings.

        Returns
        -------
        LanceQueryBuilder
            A query builder object representing the query.
            Once executed, the query returns

            - selected columns

            - the vector

            - and also the "_distance" column which is the distance between the query
            vector and the returned vector.
        """
        if isinstance(query, FullTextQuery):
            query_type = "fts"
        if (
            vector_column_name is None
            and query_type != "fts"
            and not (query is None and query_type != "hybrid")
        ):
            schema = self.schema
        else:
            schema = None
        vector_column_name = infer_vector_column_name(
            schema=schema,
            query_type=query_type,
            query=query,
            vector_column_name=vector_column_name,
        )

        return LanceQueryBuilder.create(
            self,
            query,
            query_type,
            vector_column_name=vector_column_name,
            ordering_field_name=ordering_field_name,
            fts_columns=fts_columns or [],
            fast_search=fast_search,
            operator=operator,
        )

    def _execute_query(
        self,
        query: Query,
        *,
        batch_size: Optional[int] = None,
        timeout: Optional[timedelta] = None,
    ) -> pa.RecordBatchReader:
        async_iter = LOOP.run(
            self._table._execute_query(query, batch_size=batch_size, timeout=timeout)
        )

        def iter_sync():
            try:
                while True:
                    yield LOOP.run(async_iter.__anext__())
            except StopAsyncIteration:
                return

        return pa.RecordBatchReader.from_batches(async_iter.schema, iter_sync())

    def _execute_arrow(
        self,
        query: Query,
        *,
        timeout: Optional[timedelta] = None,
    ) -> pa.Table:
        return LOOP.run(self._table._execute_arrow(query, timeout=timeout))

    def _explain_plan(self, query: Query, verbose: Optional[bool] = False) -> str:
        return LOOP.run(self._table._explain_plan(query, verbose))

    def _analyze_plan(
        self,
        query: Query,
        *,
        distributed_metrics: AnalyzePlanDistributedMetrics = "aggregate",
    ) -> str:
        return LOOP.run(
            self._table._analyze_plan(query, distributed_metrics=distributed_metrics)
        )

    def _output_schema(self, query: Query) -> pa.Schema:
        return LOOP.run(self._table._output_schema(query))

    def merge_insert(self, on: Union[str, Iterable[str]]) -> LanceMergeInsertBuilder:
        """Returns a [`LanceMergeInsertBuilder`][lancedb.merge.LanceMergeInsertBuilder]
        that can be used to create a "merge insert" operation.

        See [`Table.merge_insert`][lancedb.table.Table.merge_insert] for more details.
        """
        return super().merge_insert(on)

    def _do_merge(
        self,
        merge: LanceMergeInsertBuilder,
        new_data: DATA,
        on_bad_vectors: str,
        fill_value: float,
        retries: Optional[int] = None,
    ) -> MergeResult:
        return LOOP.run(
            self._table._do_merge(merge, new_data, on_bad_vectors, fill_value, retries)
        )

    @_deprecated_keyword("predicate", "where")
    def delete(self, where: Union[str, Expr]) -> DeleteResult:
        """Delete rows from the table.

        This can be used to delete a single row, many rows, all rows, or
        sometimes no rows (if your predicate matches nothing).

        Parameters
        ----------
        where: Union[str, Expr]
            The SQL where clause to use when deleting rows.

            - For example, 'x = 2' or 'x IN (1, 2, 3)'.

            The filter must not be empty, or it will error.

        Returns
        -------
        DeleteResult
            An object containing the new version number of the table after deletion.

        Examples
        --------
        >>> import lancedb
        >>> data = [
        ...    {"x": 1, "vector": [1, 2]},
        ...    {"x": 2, "vector": [3, 4]},
        ...    {"x": 3, "vector": [5, 6]}
        ... ]
        >>> db = lancedb.connect("db://...", api_key="...", # doctest: +SKIP
        ...                      region="...") # doctest: +SKIP
        >>> table = db.create_table("my_table", data) # doctest: +SKIP
        >>> table.search([10,10]).to_pandas() # doctest: +SKIP
           x      vector  _distance # doctest: +SKIP
        0  3  [5.0, 6.0]       41.0 # doctest: +SKIP
        1  2  [3.0, 4.0]       85.0 # doctest: +SKIP
        2  1  [1.0, 2.0]      145.0 # doctest: +SKIP
        >>> table.delete("x = 2") # doctest: +SKIP
        >>> table.search([10,10]).to_pandas() # doctest: +SKIP
           x      vector  _distance # doctest: +SKIP
        0  3  [5.0, 6.0]       41.0 # doctest: +SKIP
        1  1  [1.0, 2.0]      145.0 # doctest: +SKIP

        If you have a list of values to delete, you can combine them into a
        stringified list and use the `IN` operator:

        >>> to_remove = [1, 3] # doctest: +SKIP
        >>> to_remove = ", ".join([str(v) for v in to_remove]) # doctest: +SKIP
        >>> table.delete(f"x IN ({to_remove})") # doctest: +SKIP
        >>> table.search([10,10]).to_pandas() # doctest: +SKIP
           x      vector  _distance # doctest: +SKIP
        0  2  [3.0, 4.0]       85.0 # doctest: +SKIP
        """
        return LOOP.run(self._table.delete(where))

    def update(
        self,
        where: Optional[Union[str, Expr]] = None,
        values: Optional[dict] = None,
        *,
        values_sql: Optional[Dict[str, str]] = None,
    ) -> UpdateResult:
        """
        This can be used to update zero to all rows depending on how many
        rows match the where clause.

        Embeddings are not computed by this method. Updating an embedding source
        column requires providing all associated vector columns in the same call;
        otherwise a ValueError is raised. Use `merge_insert` to recompute embeddings
        automatically.

        Parameters
        ----------
        where: str or [Expr][lancedb.expr.Expr], optional
            The filter condition. Can be a SQL string or a type-safe
            [Expr][lancedb.expr.Expr] built with [col][lancedb.expr.col] and
            [lit][lancedb.expr.lit]. The filter must not be empty, or it will
            error.
        values: dict, optional
            The values to update. The keys are the column names and the values
            are the values to set.
        values_sql: dict, optional
            The values to update, expressed as SQL expression strings. These can
            reference existing columns. For example, {"x": "x + 1"} will increment
            the x column by 1.

        Returns
        -------
        UpdateResult
            - rows_updated: The number of rows that were updated
            - version: The new version number of the table after the update

        Examples
        --------
        >>> import lancedb
        >>> data = [
        ...    {"x": 1, "vector": [1, 2]},
        ...    {"x": 2, "vector": [3, 4]},
        ...    {"x": 3, "vector": [5, 6]}
        ... ]
        >>> db = lancedb.connect("db://...", api_key="...", # doctest: +SKIP
        ...                      region="...") # doctest: +SKIP
        >>> table = db.create_table("my_table", data) # doctest: +SKIP
        >>> table.to_pandas() # doctest: +SKIP
           x      vector # doctest: +SKIP
        0  1  [1.0, 2.0] # doctest: +SKIP
        1  2  [3.0, 4.0] # doctest: +SKIP
        2  3  [5.0, 6.0] # doctest: +SKIP
        >>> table.update(where="x = 2", values={"vector": [10, 10]}) # doctest: +SKIP
        >>> table.to_pandas() # doctest: +SKIP
           x        vector # doctest: +SKIP
        0  1    [1.0, 2.0] # doctest: +SKIP
        1  3    [5.0, 6.0] # doctest: +SKIP
        2  2  [10.0, 10.0] # doctest: +SKIP

        """
        return LOOP.run(
            self._table.update(where=where, updates=values, updates_sql=values_sql)
        )

    def cleanup_old_versions(
        self,
        older_than: Optional[timedelta] = None,
        *,
        delete_unverified: bool = False,
    ):
        """
        cleanup_old_versions() is a no-op in LanceDB Enterprise.
        """
        warnings.warn(
            "cleanup_old_versions() is a no-op in LanceDB Enterprise. "
            "Use cleanup_async() to submit durable cleanup explicitly.",
            stacklevel=2,
        )
        pass

    def compact_files(self, *args, **kwargs):
        """
        compact_files() is a no-op in LanceDB Enterprise.
        """
        warnings.warn(
            "compact_files() is a no-op in LanceDB Enterprise.",
            stacklevel=2,
        )
        pass

    def explain_cleanup(self, *, min_age_seconds: Optional[int] = None) -> CleanupPlan:
        """Preview cleanup without submitting a job or deleting files."""
        return LOOP.run(self._table.explain_cleanup(min_age_seconds=min_age_seconds))

    def cleanup_async(
        self, *, min_age_seconds: Optional[int] = None
    ) -> Job[CleanupResult]:
        """Submit cleanup. See

        [Table.cleanup_async][lancedb.table.Table.cleanup_async].
        """
        return Job(LOOP.run(self._table.cleanup_async(min_age_seconds=min_age_seconds)))

    def compact_async(
        self, *, compaction_options: Optional[CompactionOptions] = None
    ) -> Job[CompactionResult]:
        return Job(
            LOOP.run(self._table.compact_async(compaction_options=compaction_options))
        )

    def optimize(
        self,
        *,
        cleanup_older_than: Optional[timedelta] = None,
        delete_unverified: bool = False,
        retrain: bool = False,
        compaction_options: Optional[CompactionOptions] = None,
    ) -> OptimizeStats:
        """Compact the table's data files via a durable, asynchronous
        Enterprise job. Pruning old versions and index optimization are not
        yet supported remotely, so this call skips them and returns
        successfully with zeroed pruning statistics once the compaction job
        has been submitted; it does not wait for that job to finish. The
        per-job options ``target_rows_per_fragment``, ``max_source_rows``,
        ``io_buffer_size``, and ``batch_size`` are supported on compatible
        servers. Omitted fields inherit table tuning, then deployment/built-in
        defaults. Other non-default settings raise ``NotImplementedError``
        before submission. Errors from older servers are propagated without
        retrying with the settings removed.
        """
        return LOOP.run(
            self._table.optimize(
                cleanup_older_than=cleanup_older_than,
                delete_unverified=delete_unverified,
                retrain=retrain,
                compaction_options=compaction_options,
            )
        )

    def optimize_indices(
        self,
        *,
        num_indices_to_merge: Optional[int] = None,
        enable_partition_rebalancing: bool = False,
        index_names: Optional[List[str]] = None,
        retrain: bool = False,
        max_rows_per_task: Optional[int] = None,
        max_rows_per_segment: Optional[int] = None,
        max_rows_to_consolidate: Optional[int] = None,
    ) -> None:
        LOOP.run(
            self._table.optimize_indices(
                num_indices_to_merge=num_indices_to_merge,
                enable_partition_rebalancing=enable_partition_rebalancing,
                index_names=index_names,
                retrain=retrain,
                max_rows_per_task=max_rows_per_task,
                max_rows_per_segment=max_rows_per_segment,
                max_rows_to_consolidate=max_rows_to_consolidate,
            )
        )

    def count_rows(self, filter: Optional[str] = None) -> int:
        return LOOP.run(self._table.count_rows(filter))

    def add_columns(
        self,
        transforms: Mapping[str, str | FunctionApplication]
        | FunctionApplication
        | pa.Field
        | List[pa.Field]
        | pa.Schema
        | DATA
        | pa.RecordBatch
        | pa.RecordBatchReader
        | pl.DataFrame
        | None = None,
        *,
        computed: Dict[str, str] | None = None,
        auto_refresh_enabled: bool | None = None,
        auto_refresh_interval_seconds: int | None = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
    ) -> AddColumnsResult:
        return LOOP.run(
            self._table.add_columns(
                transforms,
                computed=computed,
                auto_refresh_enabled=auto_refresh_enabled,
                auto_refresh_interval_seconds=auto_refresh_interval_seconds,
                total_cpu_millis=total_cpu_millis,
                total_memory_bytes=total_memory_bytes,
                total_gpu_count=total_gpu_count,
            )
        )

    def refresh_column(
        self,
        column: str,
        *,
        where: Optional[str] = None,
        batch_size: Optional[int] = None,
        max_concurrency: Optional[int] = None,
        publication_interval_rows: Optional[int] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        supervisor_resources: Optional[Dict[str, int]] = None,
        planning_workers: Optional[Dict[str, Any]] = None,
        gpu_class: Optional[str] = None,
        total_gpu_count: Optional[int] = None,
        retry_policy: Optional[FunctionRetryPolicy] = None,
        error_policy: Optional[Literal["fail", "skip"]] = None,
        max_failed_fraction: Optional[float] = None,
        max_failed_rows: Optional[int] = None,
        row_timeout_seconds: Optional[float] = None,
        init_timeout_seconds: Optional[float] = None,
        num_workers: Optional[int] = None,
        max_job_attempts: Optional[int] = None,
        max_executor_processes_per_worker: Optional[int] = None,
        retry_errors: bool = False,
        retry_job_id: Optional[str] = None,
        retry_error_type: Optional[str] = None,
        include_quarantined: bool = False,
        function_version: Optional[str] = None,
        recompute: Optional[Literal["failed", "all", "none"]] = None,
    ):
        return LOOP.run(
            self._table.refresh_column(
                column,
                where=where,
                batch_size=batch_size,
                max_concurrency=max_concurrency,
                publication_interval_rows=publication_interval_rows,
                total_cpu_millis=total_cpu_millis,
                total_memory_bytes=total_memory_bytes,
                supervisor_resources=supervisor_resources,
                planning_workers=planning_workers,
                gpu_class=gpu_class,
                total_gpu_count=total_gpu_count,
                retry_policy=retry_policy,
                error_policy=error_policy,
                max_failed_fraction=max_failed_fraction,
                max_failed_rows=max_failed_rows,
                row_timeout_seconds=row_timeout_seconds,
                init_timeout_seconds=init_timeout_seconds,
                num_workers=num_workers,
                max_job_attempts=max_job_attempts,
                max_executor_processes_per_worker=max_executor_processes_per_worker,
                retry_errors=retry_errors,
                retry_job_id=retry_job_id,
                retry_error_type=retry_error_type,
                include_quarantined=include_quarantined,
                function_version=function_version,
                recompute=recompute,
            )
        )

    def refresh_column_async(
        self,
        column: str,
        *,
        where: Optional[str] = None,
        batch_size: Optional[int] = None,
        max_concurrency: Optional[int] = None,
        publication_interval_rows: Optional[int] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        supervisor_resources: Optional[Dict[str, int]] = None,
        planning_workers: Optional[Dict[str, Any]] = None,
        gpu_class: Optional[str] = None,
        total_gpu_count: Optional[int] = None,
        retry_policy: Optional[FunctionRetryPolicy] = None,
        error_policy: Optional[Literal["fail", "skip"]] = None,
        max_failed_fraction: Optional[float] = None,
        max_failed_rows: Optional[int] = None,
        row_timeout_seconds: Optional[float] = None,
        init_timeout_seconds: Optional[float] = None,
        num_workers: Optional[int] = None,
        max_job_attempts: Optional[int] = None,
        max_executor_processes_per_worker: Optional[int] = None,
        retry_errors: bool = False,
        retry_job_id: Optional[str] = None,
        retry_error_type: Optional[str] = None,
        include_quarantined: bool = False,
        function_version: Optional[str] = None,
        recompute: Optional[Literal["failed", "all", "none"]] = None,
    ) -> Job[RefreshColumnResult]:
        return Job(
            LOOP.run(
                self._table.refresh_column_async(
                    column,
                    where=where,
                    batch_size=batch_size,
                    max_concurrency=max_concurrency,
                    publication_interval_rows=publication_interval_rows,
                    total_cpu_millis=total_cpu_millis,
                    total_memory_bytes=total_memory_bytes,
                    supervisor_resources=supervisor_resources,
                    planning_workers=planning_workers,
                    gpu_class=gpu_class,
                    total_gpu_count=total_gpu_count,
                    retry_policy=retry_policy,
                    error_policy=error_policy,
                    max_failed_fraction=max_failed_fraction,
                    max_failed_rows=max_failed_rows,
                    row_timeout_seconds=row_timeout_seconds,
                    init_timeout_seconds=init_timeout_seconds,
                    num_workers=num_workers,
                    max_job_attempts=max_job_attempts,
                    max_executor_processes_per_worker=max_executor_processes_per_worker,
                    retry_errors=retry_errors,
                    retry_job_id=retry_job_id,
                    retry_error_type=retry_error_type,
                    include_quarantined=include_quarantined,
                    function_version=function_version,
                    recompute=recompute,
                )
            )
        )

    def resume_refresh(self, job_id: str) -> Job[RefreshColumnResult]:
        return Job(LOOP.run(self._table.resume_refresh(job_id)))

    def function_errors(
        self,
        job_id: Optional[str] = None,
        column: Optional[str] = None,
        limit: Optional[int] = None,
        history: bool = False,
        page_token: Optional[str] = None,
    ):
        return LOOP.run(
            self._table.function_errors(
                job_id=job_id,
                column=column,
                limit=limit,
                history=history,
                page_token=page_token,
            )
        ).as_sync(self)

    def quarantine_failed(
        self,
        column: str,
        *,
        error_type: Optional[str] = None,
        job_id: Optional[str] = None,
        after_attempts: Optional[int] = None,
        quarantined: bool = True,
    ) -> int:
        return LOOP.run(
            self._table.quarantine_failed(
                column,
                error_type=error_type,
                job_id=job_id,
                after_attempts=after_attempts,
                quarantined=quarantined,
            )
        )

    def function_provenance(
        self,
        column: str,
        *,
        limit: Optional[int] = None,
        version: Optional[int] = None,
    ) -> FunctionProvenance:
        return LOOP.run(
            self._table.function_provenance(column, limit=limit, version=version)
        )

    def column_statuses(
        self, column: Optional[str] = None
    ) -> list[FunctionColumnStatus]:
        return LOOP.run(self._table.column_statuses(column=column))

    def column_status(self, column: str) -> FunctionColumnStatus:
        return LOOP.run(self._table.column_status(column))

    def wait_fresh(
        self, column: str, timeout: Optional[timedelta] = None
    ) -> FunctionColumnStatus:
        return LOOP.run(self._table.wait_fresh(column, timeout))

    def alter_columns(
        self, *alterations: Iterable[Dict[str, str]]
    ) -> AlterColumnsResult:
        return LOOP.run(self._table.alter_columns(*alterations))

    def update_field_metadata(
        self, *updates: dict[str, Any]
    ) -> UpdateFieldMetadataResult:
        return LOOP.run(self._table.update_field_metadata(*updates))

    def drop_columns(self, columns: Iterable[str]) -> DropColumnsResult:
        return LOOP.run(self._table.drop_columns(columns))

    def set_unenforced_primary_key(self, columns: Union[str, Iterable[str]]) -> None:
        """Set the unenforced primary key for this table to a single column."""
        return LOOP.run(self._table.set_unenforced_primary_key(columns))

    def enable_rte(self, spec: "RTEWriteSpec") -> None:
        """Install an RTEWriteSpec."""
        return LOOP.run(self._table.enable_rte(spec))

    def disable_rte(self) -> None:
        """Remove the RTEWriteSpec."""
        return LOOP.run(self._table.disable_rte())

    def get_rte_spec(self) -> Optional["RTEWriteSpec"]:
        """Read the installed RTEWriteSpec, or ``None``."""
        return LOOP.run(self._table.get_rte_spec())

    def get_table_overrides(self) -> dict[str, Any]:
        """Read Enterprise table overrides for this table."""
        return LOOP.run(self._table.get_table_overrides())

    def update_table_overrides(self, **overrides: Any) -> dict[str, Any]:
        """Merge Enterprise table overrides using a non-atomic read-modify-write.

        See [the async method][lancedb.AsyncTable.update_table_overrides]
        for merge behavior and concurrency limitations.
        """
        return LOOP.run(self._table.update_table_overrides(**overrides))

    def reset_table_overrides(self) -> dict[str, Any]:
        """Clear Enterprise table overrides for this table."""
        return LOOP.run(self._table.reset_table_overrides())

    # WAL-PK-FUSION: delete both hooks.
    def _hybrid_pk_fusion_learned(self) -> bool:
        # `self._table` is the async table, which owns the Rust handle.
        return self._table._hybrid_pk_fusion_learned()

    def _note_hybrid_pk_fusion(self) -> None:
        self._table._note_hybrid_pk_fusion()

    def checkpoint_rte(self) -> None:
        """Synchronous version of
        [`AsyncTable.checkpoint_rte`][lancedb.AsyncTable.checkpoint_rte]."""
        return LOOP.run(self._table.checkpoint_rte())

    def flush_rte(self) -> None:
        """Synchronous version of
        [`AsyncTable.flush_rte`][lancedb.AsyncTable.flush_rte]."""
        return LOOP.run(self._table.flush_rte())

    def compact_rte(self) -> None:
        """Synchronous version of
        [`AsyncTable.compact_rte`][lancedb.AsyncTable.compact_rte]."""
        return LOOP.run(self._table.compact_rte())

    def get_rte_stats(self, *, include_sstable_rows: bool = False) -> Optional[dict]:
        """Synchronous version of
        [`AsyncTable.get_rte_stats`][lancedb.AsyncTable.get_rte_stats]."""
        return LOOP.run(
            self._table.get_rte_stats(include_sstable_rows=include_sstable_rows)
        )

    def close_rte_writers(self) -> None:
        """No-op in LanceDB Enterprise (no local shard writers)."""
        return LOOP.run(self._table.close_rte_writers())

    @_deprecated_keyword("index_name", "name")
    def drop_index(self, name: str) -> None:
        return LOOP.run(self._table.drop_index(name))

    def prewarm_index(self, name: str) -> None:
        """Prewarm an index in the table.

        This is a hint to the database that the index will be accessed in the
        future and should be loaded into memory if possible.  This can reduce
        cold-start latency for subsequent queries.

        This call initiates prewarming and returns once the request is accepted.
        It is idempotent and safe to call from multiple clients concurrently.

        Parameters
        ----------
        name: str
            The name of the index to prewarm
        """
        return LOOP.run(self._table.prewarm_index(name))

    def prewarm_data(
        self,
        columns: Optional[List[str]] = None,
        *,
        filter: Optional[str] = None,
        concurrency: Optional[int] = None,
        parameters: Optional[QueryParameters] = None,
    ) -> None:
        """Prewarm data for the table.

        This is a hint to the database that the given columns will be accessed
        in the future and the database should prefetch the data if possible.
        Currently only supported in LanceDB Enterprise.

        This call initiates prewarming and returns once the request is accepted.
        Uses SQL PREWARM and requires Flight SQL connectivity. To track the
        durable warming job, use ``prewarm_data_async()``.

        This operation has a large upfront cost but can speed up future queries
        that need to fetch the given columns.  Large columns such as embeddings
        or binary data may not be practical to prewarm.  This feature is intended
        for workloads that issue many queries against the same columns.

        Parameters
        ----------
        columns: list of str, optional
            The columns to prewarm. If None, all columns are prewarmed.
        filter: str, optional
            A single SQL predicate for conservative metadata pruning.
        parameters: sequence, mapping, or one-row Arrow batch/table, optional
            Scalar values for ``$1``/``$name`` placeholders in ``filter``.
            Values are sent separately from SQL; requires server support.
        concurrency: int, optional
            Positive per-executor warming concurrency; omitted uses the server default.

        Examples
        --------
        >>> table.prewarm_data(  # doctest: +SKIP
        ...     ["payload"], filter="quality > 0.7", concurrency=4)
        """
        return LOOP.run(
            self._table.prewarm_data(
                columns, filter=filter, concurrency=concurrency, parameters=parameters
            )
        )

    def explain_prewarm_data(
        self,
        columns: Optional[List[str]] = None,
        *,
        filter: Optional[str] = None,
        concurrency: Optional[int] = None,
        parameters: Optional[QueryParameters] = None,
    ) -> PrewarmDataPlan:
        """Preview prewarm without submitting a warming job.

        See [Table.explain_prewarm_data][lancedb.table.Table.explain_prewarm_data]
        for options, permissions, snapshot semantics, and limitations.
        """
        return LOOP.run(
            self._table.explain_prewarm_data(
                columns, filter=filter, concurrency=concurrency, parameters=parameters
            )
        )

    def prewarm_data_async(
        self,
        columns: Optional[List[str]] = None,
        *,
        filter: Optional[str] = None,
        concurrency: Optional[int] = None,
        parameters: Optional[QueryParameters] = None,
    ) -> Job[PrewarmDataResult]:
        return Job(
            LOOP.run(
                self._table.prewarm_data_async(
                    columns,
                    filter=filter,
                    concurrency=concurrency,
                    parameters=parameters,
                )
            )
        )

    def wait_for_index(
        self, index_names: Iterable[str], timeout: timedelta = timedelta(seconds=300)
    ):
        return LOOP.run(self._table.wait_for_index(index_names, timeout))

    def stats(self):
        return LOOP.run(self._table.stats())

    @property
    def uri(self) -> str:
        """The table URI (storage location).

        In LanceDB Enterprise, this fetches the location from the server via describe.
        """
        return LOOP.run(self._table.uri())

    def take_offsets(
        self,
        offsets: list[int],
        *,
        with_row_id: bool = False,
        preserve_order: bool = False,
    ) -> LanceTakeQueryBuilder:
        builder = LanceTakeQueryBuilder(
            self._table.take_offsets(offsets, preserve_order=preserve_order)
        )
        if with_row_id:
            builder.with_row_id()
        return builder

    def take_row_ids(
        self, row_ids: list[int], *, with_row_id: bool = False
    ) -> LanceTakeQueryBuilder:
        builder = LanceTakeQueryBuilder(self._table.take_row_ids(row_ids))
        if with_row_id:
            builder.with_row_id()
        return builder

    def uses_v2_manifest_paths(self) -> bool:
        return LOOP.run(self._table.uses_v2_manifest_paths())

    def migrate_v2_manifest_paths(self):
        return LOOP.run(self._table.migrate_manifest_paths_v2())

    def blob_columns(self) -> list[str]:
        return LOOP.run(self._table.blob_columns())

    def fetch_blobs(
        self,
        column: str,
        row_ids: Union[list[int], pa.Array, pa.ChunkedArray, pa.Table],
    ) -> pa.LargeBinaryArray:
        return LOOP.run(self._table.fetch_blobs(column, row_ids))

    def fetch_blob_ranges(self, column: str, requests) -> pa.LargeBinaryArray:
        return LOOP.run(self._table.fetch_blob_ranges(column, list(requests)))

    def fetch_blob_files(
        self,
        column: str,
        row_ids: Union[list[int], pa.Array, pa.ChunkedArray, pa.Table],
        *,
        buffer_size: Optional[int] = None,
    ) -> "list[Optional[BlobFile]]":
        return LOOP.run(
            self._table.fetch_blob_files(column, row_ids, buffer_size=buffer_size)
        )

    def take_blob_files(
        self,
        column: str,
        offsets: Sequence[int],
        *,
        buffer_size: Optional[int] = None,
    ) -> "list[Optional[BlobFile]]":
        return LOOP.run(
            self._table.take_blob_files(column, offsets, buffer_size=buffer_size)
        )

    def open_blob_file(
        self,
        descriptor: Union[dict, pa.StructScalar, None],
        *,
        buffer_size: Optional[int] = None,
    ) -> Optional[BlobFile]:
        return LOOP.run(self._table.open_blob_file(descriptor, buffer_size=buffer_size))

    def head(self, n=5) -> pa.Table:
        """
        Return the first `n` rows of the table.

        Parameters
        ----------
        n: int, default 5
            The number of rows to return.
        """
        return LOOP.run(self._table.query().limit(n).to_arrow())


def add_index(tbl: pa.Table, i: int) -> pa.Table:
    return tbl.add_column(
        0,
        pa.field("query_index", pa.uint32()),
        pa.array([i] * len(tbl), pa.uint32()),
    )

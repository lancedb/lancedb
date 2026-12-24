# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from __future__ import annotations

from abc import abstractmethod
import asyncio
from datetime import timedelta
from pathlib import Path
from dataclasses import asdict
import json
import sys
import warnings
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Generator,
    Iterable,
    List,
    Literal,
    Optional,
    Self,
    Sequence,
    Tuple,
    Union,
)
from uuid import UUID
from urllib.parse import urlparse
from urllib.request import url2pathname

if sys.version_info >= (3, 12):
    from typing import override

    class EnforceOverrides:
        pass
else:
    from overrides import EnforceOverrides, override  # type: ignore

from lancedb.listing import (
    AsyncListing,
    AsyncNamespaceListing,
    AsyncTableListing,
    Listing,
    NamespaceListing,
    TableListing,
    validate_page_limit,
)
from lancedb.embeddings.registry import EmbeddingFunctionRegistry

from lancedb._struct_offsets import importable_reader
from lancedb.common import data_to_reader, sanitize_uri, validate_schema
from lancedb.background_loop import LOOP

from . import __version__
from .server_info import ServerInfo
from ._function_checkout import CheckoutProject
from ._lancedb import _append_doc_url, connect as lancedb_connect  # type: ignore
from .functions import FunctionVersion, FunctionDefinition
from .graph import (
    AsyncPropertyGraph,
    EdgeTable,
    NodeTable,
    PropertyGraph,
    _definition_json,
)
from .job import AsyncJob, Job, _opened_job, _typed_job
from .storage_integration import SecretReference, StorageIntegrationInfo
from .sql import AsyncQuery as AsyncSqlQuery
from .sql import Query as SqlQuery
from .sql import QueryDescription, QueryParameters, to_parameter_batch
from .materialized_view import (
    AsyncMaterializedView,
    MaterializedView,
    MaterializedViewSource,
    SelectArg,
    normalize_select,
    _validate_create_materialized_view,
)
from .secrets import (
    EnvVarSecret,
    SecretInfo,
    validate_namespace_path,
    validate_secret_name,
)
from .table import (
    AsyncTable,
    LanceTable,
    Table,
    sanitize_create_table,
)
from .util import (
    get_uri_scheme,
    validate_table_name,
)
from .view import ViewDescription

import deprecation

if TYPE_CHECKING:
    import pyarrow as pa
    from lance_namespace import (
        LanceNamespace,
        CreateNamespaceResponse,
        DropNamespaceResponse,
        DescribeNamespaceResponse,
    )

    from .arrow import AsyncRecordBatchReader
    from .pydantic import LanceModel

    from ._lancedb import Connection as LanceDbConnection
    from ._lancedb import GpuClass
    from ._lancedb import JobInfo
    from .common import DATA, URI
    from .embeddings import EmbeddingFunctionConfig
    from ._lancedb import Session

from .namespace_utils import (
    _normalize_create_namespace_mode,
    _normalize_drop_namespace_mode,
    _normalize_drop_namespace_behavior,
)
from .resources import _resource_options


def _view_description(
    described: Tuple[str, List[str], str, str, List[str], "pa.Schema"],
) -> ViewDescription:
    """Name the fields the binding returns positionally."""
    (
        name,
        namespace_path,
        query,
        default_database,
        default_namespace_path,
        schema,
    ) = described
    return ViewDescription(
        name=name,
        query=query,
        default_database=default_database,
        schema=schema,
        namespace_path=namespace_path,
        default_namespace_path=default_namespace_path,
    )


def _function_input_storage_options(
    integration: Optional[str], scope: Optional[str], kms_key_arn: Optional[str]
) -> Dict[str, str]:
    return {
        name: value
        for name, value in (
            ("storage_integration", integration),
            ("storage_integration_scope", scope),
            ("storage_integration_kms_key_arn", kms_key_arn),
        )
        if value is not None
    }


def _normalize_function_version(version: Optional[Union[int, str]]) -> Optional[str]:
    if version is None:
        return None
    if isinstance(version, bool):
        raise TypeError("version must be an int, str, or None")
    if isinstance(version, int):
        return str(version)
    if isinstance(version, str):
        return version
    raise TypeError("version must be an int, str, or None")


def _function_registration_decoder():
    """Parse a registration result and emit its server warnings once.

    The warnings come from the scalar environment or, for a multiarchitecture
    image, each measured platform entry. They are part of the registration job
    result, not a new client-side package policy. Catalog get/list readbacks
    use ``FunctionVersion.from_json`` directly and therefore do not replay
    them.
    """
    warned = False

    def decode(payload: str) -> FunctionVersion:
        nonlocal warned
        version = FunctionVersion.from_json(payload)
        if not warned:
            environments = [
                environment
                for environment in (
                    version.resolved_environment,
                    *version.resolved_environments.values(),
                )
                if environment is not None
            ]
            for environment in environments:
                for message in environment.warnings:
                    warnings.warn(message, UserWarning, stacklevel=3)
            warned = True
        return version

    return decode


class DBConnection(EnforceOverrides):
    """An active LanceDB connection interface.

    Use [close][lancedb.db.DBConnection.close] to release the connection's
    underlying resources, or use the connection as a context manager to close it
    automatically when leaving the block, including when an exception is raised.

    Examples
    --------
    >>> import lancedb
    >>> with lancedb.connect("memory://") as db:
    ...     assert db.is_open()
    >>> db.is_open()
    False
    """

    def __enter__(self) -> DBConnection:
        return self

    def __exit__(self, *_) -> None:
        self.close()

    @abstractmethod
    def is_open(self) -> bool:
        """Return True if the connection is open."""
        pass

    @abstractmethod
    def close(self) -> None:
        """Close the connection, releasing any underlying resources.

        It is safe to call this method multiple times. Database operations on a
        closed connection raise ``RuntimeError: Connection is closed``.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> db.close()
        >>> db.is_open()
        False
        """
        pass

    def list_namespaces(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> NamespaceListing:
        """List immediate child namespace names in the given namespace.

        Parameters
        ----------
        namespace_path: List[str], default []
            The parent namespace to list namespaces in.
            Empty list represents root namespace.
        page_token: str, optional
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit: int, optional
            The maximum number of results to return.

        Returns
        -------
        NamespaceListing
            Response containing namespace names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        return NamespaceListing(AsyncNamespaceListing(None, empty=True))

    def create_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> CreateNamespaceResponse:
        """Create a new namespace.

        Parameters
        ----------
        namespace_path: List[str]
            The namespace identifier to create.
        mode: str, optional
            Creation mode - "create" (fail if exists), "exist_ok" (skip if exists),
            or "overwrite" (replace if exists). Case insensitive.
        properties: Dict[str, str], optional
            Properties to set on the namespace.

        Returns
        -------
        CreateNamespaceResponse
            Response containing the properties of the created namespace.
        """
        raise NotImplementedError(
            "Namespace operations are not supported for this connection type"
        )

    def drop_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        behavior: Optional[str] = None,
    ) -> DropNamespaceResponse:
        """Drop a namespace.

        Parameters
        ----------
        namespace_path: List[str]
            The namespace identifier to drop.
        mode: str, optional
            Whether to skip if not exists ("SKIP") or fail ("FAIL"). Case insensitive.
        behavior: str, optional
            Whether to restrict drop if not empty ("RESTRICT") or cascade ("CASCADE").
            Case insensitive.

        Returns
        -------
        DropNamespaceResponse
            Response containing properties and transaction_id if applicable.
        """
        raise NotImplementedError(
            "Namespace operations are not supported for this connection type"
        )

    def describe_namespace(
        self, namespace_path: List[str]
    ) -> DescribeNamespaceResponse:
        """Describe a namespace.

        Parameters
        ----------
        namespace_path: List[str]
            The namespace identifier to describe.

        Returns
        -------
        DescribeNamespaceResponse
            Response containing the namespace properties.
        """
        raise NotImplementedError(
            "Namespace operations are not supported for this connection type"
        )

    def namespace_exists(self, namespace_id: List[str]) -> bool:
        """Check if a namespace exists.

        Parameters
        ----------
        namespace_id: List[str]
            The namespace identifier to check.

        Returns
        -------
        bool
            True if the namespace exists, False otherwise.

        Raises
        ------
        NotImplementedError
            If the connection type does not support namespace operations.
        """
        raise NotImplementedError(
            "Namespace operations are not supported for this connection type"
        )

    def table_exists(self, table_id: List[str]) -> bool:
        """Check if a table exists.

        Use this method instead of checking membership in
        ``list_tables().tables``, which contains only one page of table names.

        Parameters
        ----------
        table_id: List[str]
            The table identifier to check (full path including namespace
            segments and table name).

        Returns
        -------
        bool
            True if the table exists, False if it is not found.
            Other errors, including permission errors, are propagated.

        Raises
        ------
        NotImplementedError
            If the connection type does not support table existence checks.

        Examples
        --------
        >>> def check_table(conn):
        ...     root_exists = conn.table_exists(["events"])
        ...     nested_exists = conn.table_exists(["analytics", "events"])
        ...     return root_exists, nested_exists
        """
        raise NotImplementedError(
            "Namespace operations are not supported for this connection type"
        )

    def list_tables(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> TableListing:
        """Iterate over all tables in this database, fetching pages as needed.

        ``list_tables().tables`` contains only the first page (100 names by
        default). Use ``list(list_tables())`` to collect all names, or
        ``table_exists([name])`` to check whether a particular table exists.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to list tables in.
            None or empty list represents root namespace.
        page_token: str, optional
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit: int, optional
            The maximum number of results to return, default 100.
            Zero returns an empty page without a continuation token.

        Returns
        -------
        TableListing
            Response containing table names and optional page_token for pagination.
        """
        raise NotImplementedError(
            "list_tables is not supported for this connection type"
        )

    @abstractmethod
    def table_names(
        self,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> Iterable[str]:
        """List all tables in this database, in sorted order

        Parameters
        ----------
        namespace_path: List[str], default []
            The namespace to list tables in.
            Empty list represents root namespace.
        page_token: str, optional
            The token to use for pagination. If not present, start from the beginning.
            Typically, this token is last table name from the previous page.
        limit: int, optional
            The maximum number of tables to return. None returns all tables;
            zero returns an empty list.

        Returns
        -------
        Iterable of str
        """
        pass

    def create_storage_integration(
        self,
        name: str,
        storage_prefix: str,
        *,
        aws_role_arn: Optional[str] = None,
        aws_access_key_id_secret: Optional[Union[str, SecretReference]] = None,
        aws_secret_access_key_secret: Optional[Union[str, SecretReference]] = None,
        aws_region: Optional[str] = None,
        storage_provider: Literal["S3", "AZURE", "GCP", "HUGGINGFACE"] = "S3",
        azure_storage_account: Optional[str] = None,
        azure_tenant_id_secret: Optional[Union[str, SecretReference]] = None,
        azure_client_id_secret: Optional[Union[str, SecretReference]] = None,
        azure_client_secret_secret: Optional[Union[str, SecretReference]] = None,
        azure_storage_account_access_key_secret: Optional[
            Union[str, SecretReference]
        ] = None,
        gcp_credentials_json_secret: Optional[Union[str, SecretReference]] = None,
        huggingface_token_secret: Optional[Union[str, SecretReference]] = None,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> StorageIntegrationInfo:
        """Register storage access, preserving existing configuration with
        ``exist_ok=True``. Existing names are errors by default.
        """
        raise NotImplementedError

    def describe_storage_integration(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> StorageIntegrationInfo:
        raise NotImplementedError

    def list_storage_integrations(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        raise NotImplementedError

    def drop_storage_integration(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        raise NotImplementedError

    @abstractmethod
    def create_table(
        self,
        name: str,
        data: Optional[DATA] = None,
        schema: Optional[Union[pa.Schema, LanceModel]] = None,
        mode: str = "create",
        exist_ok: bool = False,
        on_bad_vectors: str = "error",
        fill_value: float = 0.0,
        embedding_functions: Optional[List[EmbeddingFunctionConfig]] = None,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        data_storage_version: Optional[str] = None,
        enable_v2_manifest_paths: Optional[bool] = None,
        initial_bases: Optional[List[Any]] = None,
        allow_external_blob_outside_bases: bool = False,
        edition: Optional[str] = None,
        features: Optional[List[str]] = None,
    ) -> Table:
        """Create a [Table][lancedb.table.Table] in the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], default []
            The namespace to create the table in.
            Empty list represents root namespace.
        data: The data to initialize the table, *optional*
            User must provide at least one of `data` or `schema`.
            Acceptable types are:

            - list-of-dict

            - columnar mapping of column names to equal-length 1D/2D
              `numpy.ndarray`, `pyarrow.Array`, or `pyarrow.ChunkedArray`
              (single-row dicts are rejected)

            - pandas.DataFrame

            - duckdb.DuckDBPyRelation, which is read fully into memory as a
              pyarrow.Table before it is written

            - pyarrow.Table or pyarrow.RecordBatch
        schema: The schema of the table, *optional*
            Acceptable types are:

            - pyarrow.Schema

            - [LanceModel][lancedb.pydantic.LanceModel]

            Plain binary values are cast into blob columns declared with
            [blob][lancedb.schema.blob]. To construct Arrow record batches
            explicitly, use [blob_array][lancedb.schema.blob_array].
        mode: str; default "create"
            The mode to use when creating the table.
            Can be "create", "overwrite", or "exist_ok".
            By default, if the table already exists, an exception is raised.
            If you want to overwrite the table, use mode="overwrite".
            To open an existing table without adding data, use mode="exist_ok".
        exist_ok: bool, default False
            If a table by the same name already exists, then raise an exception
            if exist_ok=False. If exist_ok=True, then open the existing table;
            it will not add the provided data but will validate against any
            schema that's specified.
        on_bad_vectors: str, default "error"
            How to handle vectors with incorrect sizes, NaNs, or null elements.
            One of "error", "drop", "fill", "null".
        fill_value: float
            The value to use when filling vectors. Only used if on_bad_vectors="fill".
            NaN or null elements and missing trailing elements are replaced with this
            value. Valid elements are preserved, and vectors longer than the expected
            dimension are truncated.
        storage_options: dict, optional
            Additional options for the storage backend. Options already set on the
            connection will be inherited by the table, but can be overridden here.
            See available options at
            <https://docs.lancedb.com/storage/>

            To enable stable row IDs (row IDs remain stable after compaction,
            update, delete, and merges), set `new_table_enable_stable_row_ids`
            to `"true"` in `storage_options` when connecting to the database
            or when creating the table.
        data_storage_version: optional, str, default "stable"
            Deprecated.  Set `storage_options` when connecting to the database and set
            `new_table_data_storage_version` in the options.
        enable_v2_manifest_paths: optional, bool, default False
            Deprecated.  Set `storage_options` when connecting to the database and set
            `new_table_enable_v2_manifest_paths` in the options.
        initial_bases: list, optional
            Storage bases to register in the table's manifest in the same
            commit that creates it, so a create with data stays atomic. Each
            entry can be a [BasePath][lancedb.schema.BasePath], a dict with
            `path`, `name`, `is_dataset_root`, and `id` keys, or a
            `lance.DatasetBasePath`. Blob URIs that fall under a registered
            base are stored relative to it; other URIs need
            `allow_external_blob_outside_bases=True`. `None` and an empty
            list are equivalent. When supplying IDs for multiple bases, use
            distinct explicit non-zero IDs; [BasePath][lancedb.schema.BasePath]
            describes the pinned-Lance limitation.
        allow_external_blob_outside_bases: bool, default False
            Store blob URIs that do not fall under a registered base. The row
            keeps a reference, so the objects have to stay readable. Set
            `initial_bases` instead when the URIs share a registered prefix.
            Defaults to rejecting such URIs. The opt-in applies only to the
            initial data; a later `add()` must enable it again.
        edition: str, optional
            The edition of the new table, such as `"16"`. An edition is a named set
            of table features and a default data file version. Lance versions from
            that number on can read and write the table. By default, LanceDB
            Embedded uses the default of the Lance library, and LanceDB Enterprise
            uses the default that its operator configured. An explicit data storage
            version wins over the edition's.
        features: list of str, optional
            Table features to enable in addition to those of the edition, such as
            `["stable_row_ids"]`. With `exist_ok`, an existing table that lacks a
            requested feature is an error. To change the features of an existing
            table, use
            [Table.update_features][lancedb.table.Table.update_features].
        Returns
        -------
        LanceTable
            A reference to the newly created table.

        !!! note

            The vector index won't be created by default.
            To create the index, call the `create_index` method on the table.

        Examples
        --------

        Can create with list of tuples or dictionaries:

        >>> import lancedb
        >>> db = lancedb.connect("./.lancedb")
        >>> data = [{"vector": [1.1, 1.2], "lat": 45.5, "long": -122.7},
        ...         {"vector": [0.2, 1.8], "lat": 40.1, "long":  -74.1}]
        >>> db.create_table("my_table", data)
        LanceTable(name='my_table', ...)
        >>> db["my_table"].head()
        pyarrow.Table
        vector: fixed_size_list<item: float>[2]
          child 0, item: float
        lat: double
        long: double
        ----
        vector: [[[1.1,1.2],[0.2,1.8]]]
        lat: [[45.5,40.1]]
        long: [[-122.7,-74.1]]

        You can also pass a pandas DataFrame:

        >>> import pandas as pd
        >>> data = pd.DataFrame({
        ...    "vector": [[1.1, 1.2], [0.2, 1.8]],
        ...    "lat": [45.5, 40.1],
        ...    "long": [-122.7, -74.1]
        ... })
        >>> db.create_table("table2", data)
        LanceTable(name='table2', ...)
        >>> db["table2"].head()
        pyarrow.Table
        vector: fixed_size_list<item: float>[2]
          child 0, item: float
        lat: double
        long: double
        ----
        vector: [[[1.1,1.2],[0.2,1.8]]]
        lat: [[45.5,40.1]]
        long: [[-122.7,-74.1]]

        Data is converted to Arrow before being written to disk. For maximum
        control over how data is saved, either provide the PyArrow schema to
        convert to or else provide a [PyArrow Table][pyarrow.Table] directly.

        >>> import pyarrow as pa
        >>> custom_schema = pa.schema([
        ...   pa.field("vector", pa.list_(pa.float32(), 2)),
        ...   pa.field("lat", pa.float32()),
        ...   pa.field("long", pa.float32())
        ... ])
        >>> db.create_table("table3", data, schema = custom_schema)
        LanceTable(name='table3', ...)
        >>> db["table3"].head()
        pyarrow.Table
        vector: fixed_size_list<item: float>[2]
          child 0, item: float
        lat: float
        long: float
        ----
        vector: [[[1.1,1.2],[0.2,1.8]]]
        lat: [[45.5,40.1]]
        long: [[-122.7,-74.1]]


        It is also possible to create an table from `[Iterable[pa.RecordBatch]]`:


        >>> import pyarrow as pa
        >>> def make_batches():
        ...     for i in range(5):
        ...         yield pa.RecordBatch.from_arrays(
        ...             [
        ...                 pa.array([[3.1, 4.1], [5.9, 26.5]],
        ...                     pa.list_(pa.float32(), 2)),
        ...                 pa.array(["foo", "bar"]),
        ...                 pa.array([10.0, 20.0]),
        ...             ],
        ...             ["vector", "item", "price"],
        ...         )
        >>> schema=pa.schema([
        ...     pa.field("vector", pa.list_(pa.float32(), 2)),
        ...     pa.field("item", pa.utf8()),
        ...     pa.field("price", pa.float32()),
        ... ])
        >>> db.create_table("table4", make_batches(), schema=schema)
        LanceTable(name='table4', ...)

        """
        raise NotImplementedError(
            "create_table is not supported for this connection type"
        )

    def __getitem__(self, name: str) -> LanceTable:
        return self.open_table(name)

    def open_table(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        index_cache_size: Optional[int] = None,
        base_store_params: Optional[Dict[str, Dict[str, str]]] = None,
        allow_external_blob_outside_bases: bool = False,
        branch: Optional[str] = None,
        version: Optional[int] = None,
    ) -> Table:
        """Open a Lance Table in the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], optional
            The namespace to open the table from.
            None or empty list represents root namespace.
        index_cache_size: int, default 256
            **Deprecated**: Use session-level cache configuration instead.
            Create a Session with custom cache sizes and pass it to lancedb.connect().

            Set the size of the index cache, specified as a number of entries

            The exact meaning of an "entry" will depend on the type of index:
            * IVF - there is one entry for each IVF partition
            * BTREE - there is one entry for the entire index

            This cache applies to the entire opened table, across all indices.
            Setting this value higher will increase performance on larger datasets
            at the expense of more RAM. Setting this creates an independent
            table-scoped cache instead of sharing the connection's Session
            caches; omit it to retain aggregate cache budgeting.
        storage_options: dict, optional
            Additional options for the storage backend. Options already set on the
            connection will be inherited by the table, but can be overridden here.
            See available options at
            <https://docs.lancedb.com/storage/>
        base_store_params: dict of str to dict, optional
            Explicit external storage prefix grants and independent storage
            options for shallow clones or multi-base tables. Unlike
            ``storage_options``, each entry applies only to its matching base
            prefix and never inherits primary table credentials. Not supported
            for LanceDB Enterprise connections.
        allow_external_blob_outside_bases: bool, default False
            Allow reading unregistered external blob references (``base_id = 0``)
            and ungranted storage bases from trusted legacy tables. Prefer
            ``base_store_params`` for tables with registered storage bases.
            Not supported for LanceDB Enterprise connections.
        branch: str, optional
            If provided, open a handle scoped to this branch instead of the
            default branch. Reads and writes operate in the branch's context.
        version: int, optional
            If provided, open the table pinned to this version, producing a
            read-only handle. Composes with ``branch``: when both are given,
            opens that branch at the version; otherwise opens ``main`` at the
            version. Call ``checkout_latest`` to return to a writable state.

        Returns
        -------
        A LanceTable object representing the table.
        """
        raise NotImplementedError(
            "open_table is not supported for this connection type"
        )

    def create_materialized_view(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: SelectArg = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        exist_ok: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> MaterializedView:
        """Define a materialized view named ``name`` over the table ``source``.

        ``exist_ok=True`` preserves an existing view's definition, data and
        refresh settings without refreshing it. Existing names error by default.

        LanceDB Embedded creation and refresh require a source build with the
        ``experimental-functions`` Cargo feature. Published packages leave it
        disabled; LanceDB Enterprise operations remain available.

        The view is populated before creation returns. Pass
        ``with_no_data=True`` to create only its definition and empty backing
        table. The view is a normal table: it can be queried, indexed and
        searched, and it appears in ``table_names``.

        Parameters
        ----------
        name: str
            The name of the view.
        source: str, optional
            The name of the source table. Required when ``query`` is omitted.
        query: str, optional
            The complete defining SQL query, including any GROUP BY or FROM
            Function. Mutually exclusive with ``source``, ``select``, ``where``
            and ``limit``. Supported query shapes depend on the backend.
        select: list or dict, optional
            The view's columns: column names, ``(alias, SQL expression)``
            pairs, or a dict of the same. Omitting it selects every source
            column, expanded against the source schema at creation time.
        where: str, optional
            SQL predicate; only matching source rows appear in the view.
        limit: int, optional
            Cap the view at this many rows, in materialization order.
        with_no_data: bool, default False
            Skip the initial refresh and leave the backing table empty.
        auto_refresh_enabled: bool, optional
            Enable or disable automatic refresh in LanceDB Enterprise.
            When omitted, the server determines whether automatic refresh is enabled.
            LanceDB Embedded does not support automatic refresh.
        auto_refresh_interval_seconds: float, optional
            Positive, finite refresh interval in seconds in LanceDB Enterprise.
            When omitted, the server determines when to refresh.

        total_cpu_millis: int, optional
            Default total CPU budget in millicores for initial population and
            refreshes. Overrides Function defaults. LanceDB Enterprise only.
        total_memory_bytes: int, optional
            Default total memory budget in bytes. LanceDB Enterprise only.
        total_gpu_count: int, optional
            Default total GPU budget across workers. LanceDB Enterprise only.

        Returns
        -------
        MaterializedView

        Examples
        --------
        >>> view = db.create_materialized_view(  # doctest: +SKIP
        ...     "events_by_kind",
        ...     query="SELECT kind, count(*) AS n FROM events GROUP BY kind",
        ... )
        """
        _resource_options(
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        raise NotImplementedError(
            _append_doc_url(
                "materialized views are not supported on this connection type",
                "materialized_views",
            )
        )

    def create_materialized_view_async(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: SelectArg = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        exist_ok: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> Job[None]:
        """Submit materialized-view creation and return its job.

        ``exist_ok=True`` preserves an existing view without refreshing it.
        A skipped creation returns a completed job without a registry job ID.

        The job may already be complete in LanceDB Embedded. In LanceDB
        Distributed, creation submits CREATE MATERIALIZED VIEW through the SQL
        server and the returned ``id`` is the registry job ID. That ID can be
        reopened with :meth:`open_job`, and the handle supports registry
        progress, events, cancellation, and ``wait`` while the job runs.
        Wait for the job before opening or querying the view.

        Servers without early registry-handle support return a connection-scoped
        query job instead. Its ID cannot be reopened with :meth:`open_job`.
        """
        _resource_options(
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        raise NotImplementedError(
            _append_doc_url(
                "materialized views are not supported on this connection type",
                "materialized_views",
            )
        )

    def open_materialized_view(self, name: str) -> MaterializedView:
        """Open the materialized view named ``name``.

        Raises ``ValueError`` if the table exists but is not a materialized
        view.
        """
        raise NotImplementedError(
            _append_doc_url(
                "materialized views are not supported on this connection type",
                "materialized_views",
            )
        )

    def list_materialized_views(
        self, *, page_token: Optional[str] = None, page_limit: Optional[int] = None
    ) -> Listing[str]:
        """The names of the materialized views in this database.

        Local listings inspect table schemas one page at a time.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        raise NotImplementedError(
            _append_doc_url(
                "materialized views are not supported on this connection type",
                "materialized_views",
            )
        )

    def drop_materialized_view(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a materialized view.

        In LanceDB Enterprise, drops wait for the SQL command to remove the
        catalog binding.
        Physical cleanup continues in the background.
        """
        raise NotImplementedError(
            _append_doc_url(
                "materialized views are not supported on this connection type",
                "materialized_views",
            )
        )

    def drop_materialized_view_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> Job[None]:
        """Start dropping a materialized view and return its job.

        The job may already be complete in LanceDB Embedded. In LanceDB
        Enterprise, jobs have
        type ``query`` and use the SQL query ID as ``id``. Waiting confirms
        catalog removal; physical cleanup continues in the background.
        """
        raise NotImplementedError(
            _append_doc_url(
                "materialized views are not supported on this connection type",
                "materialized_views",
            )
        )

    def drop_table(self, name: str, namespace_path: Optional[List[str]] = None):
        """Drop a table from the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], default []
            The namespace to drop the table from.
            Empty list represents root namespace.
        """
        if namespace_path is None:
            namespace_path = []
        raise NotImplementedError(
            "drop_table is not supported for this connection type"
        )

    def drop_table_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> Job:
        """Start dropping a table and return its cleanup job."""
        raise NotImplementedError(
            "drop_table_async is not supported for this connection type"
        )

    def rename_table(
        self,
        cur_name: str,
        new_name: str,
        cur_namespace_path: Optional[List[str]] = None,
        new_namespace_path: Optional[List[str]] = None,
    ):
        """Rename a table in the database.

        Parameters
        ----------
        cur_name: str
            The current name of the table.
        new_name: str
            The new name of the table.
        cur_namespace_path: List[str], optional
            The namespace of the current table.
            None or empty list represents root namespace.
        new_namespace_path: List[str], optional
            The namespace to move the table to.
            If not specified, defaults to the same as cur_namespace.
        """
        if cur_namespace_path is None:
            cur_namespace_path = []
        if new_namespace_path is None:
            new_namespace_path = cur_namespace_path
        raise NotImplementedError(
            "rename_table is not supported for this connection type"
        )

    def drop_database(self):
        """
        Drop database
        This is the same thing as dropping all the tables
        """
        raise NotImplementedError(
            "drop_database is not supported for this connection type"
        )

    def drop_all_tables(self, namespace_path: Optional[List[str]] = None):
        """
        Drop all tables from the database

        Lists the tables in the selected namespace and drops them one at a time.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to drop all tables from.
            None or empty list represents root namespace.
        """
        if namespace_path is None:
            namespace_path = []
        raise NotImplementedError(
            "drop_all_tables is not supported for this connection type"
        )

    @property
    def uri(self) -> str:
        """The URI of this database."""
        return self._uri

    def _all_table_names(self) -> Generator[str, None, None]:
        page_token = None
        seen_tokens = set()
        while True:
            response = self.list_tables(page_token=page_token)
            page_token = response.page_token
            if page_token:
                if page_token in seen_tokens:
                    raise RuntimeError("table listing repeated its page token")
                seen_tokens.add(page_token)
            yield from response.tables
            if not page_token:
                return

    def __iter__(self) -> Generator[str, None, None]:
        """Iterate over table names in the root namespace across all pages."""
        yield from self._all_table_names()

    def __len__(self) -> int:
        """Return the number of tables in the root namespace across all pages."""
        return sum(1 for _ in self._all_table_names())

    def __contains__(self, name: str) -> bool:
        """Return whether the root namespace contains the named table."""
        return self.table_exists([name])

    def namespace_client(self) -> LanceNamespace:
        """Get the equivalent namespace client for this connection.

        For native storage connections, this returns a DirectoryNamespace
        pointing to the same root with the same storage options.

        For namespace connections, this returns the backing namespace client.

        For LanceDB Enterprise connections, this returns a RestNamespace
        with the same URI and authentication headers.

        Returns
        -------
        LanceNamespace
            The namespace client for this connection.
        """
        raise NotImplementedError(
            "namespace_client is not supported for this connection type"
        )

    def serialize(self) -> str:
        """Serialize this connection for reconstruction.

        The returned string can be passed to :func:`lancedb.deserialize_conn`
        to recreate an equivalent connection, e.g. in a remote worker.

        Returns
        -------
        str
            Serialized representation of this connection.
        """
        raise NotImplementedError("serialize is not supported for this connection type")

    def create_function(
        self,
        definition: FunctionDefinition,
        *,
        secrets: Optional[Sequence[EnvVarSecret]] = None,
        storage_integration: Optional[str] = None,
        storage_integration_scope: Optional[str] = None,
        storage_integration_kms_key_arn: Optional[str] = None,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
        refresh_lock: bool = False,
        progress: Any = False,
    ) -> FunctionVersion:
        """Build and register a scalar Python function, then return its version.

        ``exist_ok=True`` returns the existing named Function version unchanged.
        By default, registration retains its existing version-creation behavior.

        The server builds the OCI image and registers the completed artifact.
        This is the blocking counterpart of :meth:`create_function_async`.
        LanceDB Embedded connections raise ``NotImplementedError``.

        Parameters
        ----------
        definition : FunctionDefinition
            A callable decorated with [function][lancedb.function].
        secrets : sequence of EnvVarSecret, optional
            One [EnvVarSecret][lancedb.secrets.EnvVarSecret] per credential the
            Function needs, each naming a Secret and the environment variable
            its value arrives in. The Function's source is unchanged by this;
            it reads the variable the way it already did.
        storage_integration : str, optional
            One AWS role Storage Integration supplying read-only Function input
            objects through the AWS default credential chain.
        storage_integration_scope : str, optional
            A narrower S3 directory URI ending in `/` or an exact object URI.
            Required for a catch-all integration. A concrete bucket or
            directory is inherited when this argument is omitted.
        storage_integration_kms_key_arn : str, optional
            One AWS KMS key for reading SSE-KMS input objects.
        namespace_path : list of str, optional
            The namespace holding the Function. None or an empty list is the
            root namespace.
        refresh_lock : bool, default False
            Ask the server to resolve a fresh environment lock instead of
            reusing the published version's lock.
        progress : bool, callable, or tqdm-like object, default False
            Display lifecycle state and elapsed time, or receive structured
            snapshots through a callback. See [Job.wait][lancedb.job.Job.wait].

        Notes
        -----
        When the registration job resolves, each resolved-environment warning
        reported by the server is emitted as a Python ``UserWarning``. Catalog
        reads do not replay those registration warnings.

        Examples
        --------
        ```python
        db.create_secret("model-api-key", os.environ["MODEL_API_KEY"])
        db.create_function(
            analyze_caption,
            secrets=[
                EnvVarSecret(
                    secret_name="model-api-key", env_variable="MODEL_API_KEY"
                )
            ],
        )
        ```
        """
        job = self.create_function_async(
            definition,
            secrets=secrets,
            **_function_input_storage_options(
                storage_integration,
                storage_integration_scope,
                storage_integration_kms_key_arn,
            ),
            exist_ok=exist_ok,
            namespace_path=namespace_path,
            refresh_lock=refresh_lock,
        )
        if progress is False or progress is None:
            return job.wait()
        return job.wait(progress=progress)

    def create_function_from_checkout(
        self,
        project: CheckoutProject,
        module: str,
        export: str,
        *,
        git_commit: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
        progress: Any = False,
    ) -> FunctionVersion:
        """Build and register a Function exported by a committed uv project.

        The named export must be a `FunctionDefinition.from_module` definition.
        Dependencies come from the project's lock. The project and dependencies
        are installed before the Function runs. Use a trusted project because
        the authoring environment imports the selected module locally.

        Optionally pass a full 40- or 64-digit hexadecimal Git object ID as
        `git_commit`. This records provenance without selecting the checkout
        or changing the Function version. Registering the same content again
        updates the recorded commit. Omit it to clear the value or to use
        older servers.
        """
        job = self.create_function_from_checkout_async(
            project,
            module,
            export,
            git_commit=git_commit,
            namespace_path=namespace_path,
        )
        if progress is False or progress is None:
            return job.wait()
        return job.wait(progress=progress)

    def create_function_from_checkout_async(
        self,
        project: CheckoutProject,
        module: str,
        export: str,
        *,
        git_commit: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
    ) -> Job[FunctionVersion]:
        """Submit a checkout Function and return its registration job.

        See [registration][lancedb.db.DBConnection.create_function_from_checkout]
        for the optional `git_commit` provenance.
        """
        raise NotImplementedError(
            "Checkout Function registration requires LanceDB Enterprise"
        )

    def create_function_async(
        self,
        definition: FunctionDefinition,
        *,
        secrets: Optional[Sequence[EnvVarSecret]] = None,
        storage_integration: Optional[str] = None,
        storage_integration_scope: Optional[str] = None,
        storage_integration_kms_key_arn: Optional[str] = None,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
        refresh_lock: bool = False,
    ) -> Job[FunctionVersion]:
        """Submit a scalar Python function for building and registration.

        ``exist_ok=True`` preserves an existing named version and its metadata.
        The default retains the existing version-creation behavior.

        The server-side job builds the OCI image, then registers the completed
        artifact. The returned job has type ``query`` and the SQL query UUID as
        its ID. Waiting on it returns the immutable Function version.
        LanceDB Embedded connections raise ``NotImplementedError``.

        ``refresh_lock`` asks the server to resolve a fresh environment lock
        instead of reusing the published version's lock. Waiting on the job
        emits the server's resolved-environment warnings as Python warnings;
        reading the same version later does not repeat them. The Storage
        Integration arguments have the same meaning as in
        [create_function][lancedb.db.DBConnection.create_function].
        """
        raise NotImplementedError(
            _append_doc_url(
                "Function catalog operations are not supported "
                "for this connection type",
                "functions",
            )
        )

    def get_function(
        self,
        name: str,
        *,
        version: Optional[Union[int, str]] = None,
        namespace_path: Optional[List[str]] = None,
    ) -> FunctionVersion:
        """Open an immutable Function version from the remote catalog.

        ``version`` may be an integer or string. When omitted, the server
        resolves the latest currently visible revision and returns that exact
        immutable version.
        """
        raise NotImplementedError(
            _append_doc_url(
                "Function catalog operations are not supported "
                "for this connection type",
                "functions",
            )
        )

    def list_functions(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[FunctionVersion]:
        """List every published immutable Function version in a namespace.

        Functions in child namespaces are not included. Results are ordered by
        Function name then numeric version. Remote connections use
        ``SHOW FUNCTIONS HISTORY`` to include every revision.
        LanceDB Embedded connections raise
        ``NotImplementedError``.

        Examples
        --------
        List the identities available to use in Function-backed columns:

        ```python
        [(function.name, function.version) for function in db.list_functions()]
        ```

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        raise NotImplementedError(
            _append_doc_url(
                "Function catalog operations are not supported "
                "for this connection type",
                "functions",
            )
        )

    def drop_function(
        self,
        name: str,
        *,
        version: str,
        namespace_path: Optional[List[str]] = None,
    ) -> bool:
        """Drop one published Function revision, preserving its siblings.

        Returns True when the revision was removed and False for a repeated drop
        or a missing name. A revision never published under an existing name is
        an error. Dropping the last visible revision releases the name and
        schedules physical cleanup in the background. When the remote server
        reports dependent warnings, they are emitted as ``UserWarning`` before
        this method returns. Use
        :meth:`drop_function_async` to
        access the query job, whose completion confirms catalog removal of the
        revision. Local connections raise NotImplementedError.
        """
        raise NotImplementedError(
            _append_doc_url(
                "Function catalog operations are not supported "
                "for this connection type",
                "functions",
            )
        )

    def drop_function_async(
        self,
        name: str,
        *,
        version: str,
        namespace_path: Optional[List[str]] = None,
    ) -> Tuple[bool, Job]:
        """Drop one Function revision and return its SQL query job.

        The boolean reports removal of the requested revision from the catalog;
        sibling revisions and their grants remain available. The job has type
        ``query`` and its ID is the SQL query UUID. Repeated waits confirm that
        revision's removal. Only the last visible revision's drop releases the
        name and schedules background object cleanup. LanceDB Embedded
        connections raise NotImplementedError.
        """
        raise NotImplementedError(
            _append_doc_url(
                "Function catalog operations are not supported "
                "for this connection type",
                "functions",
            )
        )

    def create_secret(
        self,
        name: str,
        value: str,
        *,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> None:
        """Create a named Secret in this database.

        Fails if the name is taken unless ``exist_ok=True``, which leaves the
        existing value unchanged. Use :meth:`alter_secret` to rotate a Secret.
        Nothing reads the value back: it is bound to a Function by
        name and resolved by the service when that Function runs. Local
        connections raise ``NotImplementedError``.

        Examples
        --------
        >>> db.create_secret("api-key", "credential", exist_ok=True)  # doctest: +SKIP
        """
        raise NotImplementedError(
            _append_doc_url(
                "Secret operations are not supported for this connection type",
                "secrets",
            )
        )

    def alter_secret(
        self, name: str, value: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Replace the credential behind an existing Secret.

        Fails if it does not exist. Every Function bound to the Secret uses the
        new value from its next job, and no new Function version is created --
        which is how a rotation reaches columns pinned to a version registered
        before it. LanceDB Embedded connections raise ``NotImplementedError``.
        """
        raise NotImplementedError(
            _append_doc_url(
                "Secret operations are not supported for this connection type",
                "secrets",
            )
        )

    def list_secrets(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        """The names of every Secret in this database.

        Names only. No method returns a stored credential, by construction
        rather than by policy. LanceDB Embedded connections raise
        ``NotImplementedError``.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        raise NotImplementedError(
            _append_doc_url(
                "Secret operations are not supported for this connection type",
                "secrets",
            )
        )

    def drop_secret(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a Secret.

        Functions bound to it fail at their next job, naming the Secret; that
        is the revocation path. The name becomes free to reuse, and a new
        Secret under it is picked up by everything still bound to that name.
        LanceDB Embedded connections raise ``NotImplementedError``.
        """
        raise NotImplementedError(
            _append_doc_url(
                "Secret operations are not supported for this connection type",
                "secrets",
            )
        )

    def describe_secret(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> SecretInfo:
        """What this database records about a Secret: name and timestamps.

        Never the value -- there is no code path that could return one. Local
        connections raise ``NotImplementedError``.
        """
        raise NotImplementedError(
            _append_doc_url(
                "Secret operations are not supported for this connection type",
                "secrets",
            )
        )

    def create_view(
        self,
        name: str,
        query: str,
        *,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> ViewDescription:
        """Create a view: a named query the database plans on every read.

        The query is planned once, at creation, so one that cannot be planned
        is refused now rather than at the first read. A view holds no rows, and
        its readers see its sources as they are at read time.

        A name already taken is an error unless ``exist_ok=True``, which returns
        the existing view's stored query and schema without changing them.
        Changing a view is a drop followed by a create. LanceDB Embedded
        connections raise ``NotImplementedError``.

        >>> import lancedb
        >>> db = lancedb.connect("db://my_database")  # doctest: +SKIP
        >>> view = db.create_view(
        ...     "adults", "SELECT name FROM people WHERE age >= 18"
        ... )  # doctest: +SKIP
        >>> view.schema  # doctest: +SKIP
        name: string
        """
        raise NotImplementedError(
            _append_doc_url(
                "View operations are not supported for this connection type",
                "views",
            )
        )

    def describe_view(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> ViewDescription:
        """What this database records about a view: its defining query and the
        schema that query resolved to.

        The schema is the one recorded at creation; a source altered since then
        shows up when the view is read. LanceDB Embedded connections raise
        ``NotImplementedError``.
        """
        raise NotImplementedError(
            _append_doc_url(
                "View operations are not supported for this connection type",
                "views",
            )
        )

    def drop_view(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a view and wait for catalog removal.

        The tables it reads are untouched: a view holds no rows of its own. Use
        :meth:`drop_view_async` to retain its SQL query job. Completion confirms
        catalog removal; physical cleanup continues in the background.
        LanceDB Embedded connections raise ``NotImplementedError``.
        """
        raise NotImplementedError(
            _append_doc_url(
                "View operations are not supported for this connection type",
                "views",
            )
        )

    def drop_view_async(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> "Job[None]":
        """Drop a view and return its SQL query job.

        The job has type ``query`` and its ID is the SQL query UUID. Call
        :meth:`Job.wait` to confirm catalog removal. Physical cleanup continues
        in the background. Local connections raise ``NotImplementedError``.
        """
        raise NotImplementedError(
            _append_doc_url(
                "View operations are not supported for this connection type",
                "views",
            )
        )

    def list_views(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        """The names of the views in one namespace.

        Names only; a definition comes from
        [describe_view][lancedb.db.DBConnection.describe_view]. Local
        connections raise ``NotImplementedError``.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        raise NotImplementedError(
            _append_doc_url(
                "View operations are not supported for this connection type",
                "views",
            )
        )

    def create_property_graph(
        self,
        name: str,
        nodes: Sequence[NodeTable],
        edges: Sequence[EdgeTable] = (),
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> PropertyGraph:
        """Create a property graph over tables in its namespace.

        Each [NodeTable][lancedb.graph.NodeTable] names the table holding one
        label's nodes and its key column, and each
        [EdgeTable][lancedb.graph.EdgeTable] the table holding one label's
        edges and the node keys its source and destination columns reference
        -- the shape of SQL/PGQ's ``CREATE PROPERTY GRAPH``. The graph stores
        nothing else: a query reads its tables through SQL ``GRAPH_TABLE``, as
        they are when it runs.

        The database checks the definition against the tables now, so one they
        cannot satisfy is refused here rather than at the first query. A name
        another property graph holds is an error. Local connections raise
        ``NotImplementedError``.

        >>> import lancedb
        >>> from lancedb.graph import EdgeTable, Endpoint, NodeTable
        >>> db = lancedb.connect("db://my_database")  # doctest: +SKIP
        >>> graph = db.create_property_graph(
        ...     "social",
        ...     nodes=[NodeTable("person", key="person_id", label="Person")],
        ...     edges=[
        ...         EdgeTable(
        ...             "knows",
        ...             label="KNOWS",
        ...             source=Endpoint("src_id", references=("person", "person_id")),
        ...             destination=Endpoint(
        ...                 "dst_id", references=("person", "person_id")
        ...             ),
        ...         )
        ...     ],
        ... )  # doctest: +SKIP
        >>> graph.describe().nodes[0].properties  # doctest: +SKIP
        ['person_id', 'name']
        """
        raise NotImplementedError(
            "Property graph operations are not supported for this connection type"
        )

    def open_property_graph(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> PropertyGraph:
        """Open the property graph named ``name``.

        The graph is described to check that it exists, so a name no property
        graph holds raises [HttpError][lancedb.remote.errors.HttpError] with
        ``status_code`` 404. Local connections raise ``NotImplementedError``.
        """
        raise NotImplementedError(
            "Property graph operations are not supported for this connection type"
        )

    def drop_property_graph(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a property graph and wait for its definition to be deleted.

        The tables it reads are untouched: a property graph holds no rows of
        its own. Local connections raise ``NotImplementedError``.
        """
        raise NotImplementedError(
            "Property graph operations are not supported for this connection type"
        )

    def list_property_graphs(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        """The names of the property graphs in one namespace.

        Names only; a definition comes from
        [PropertyGraph.describe][lancedb.graph.PropertyGraph.describe]. Local
        connections raise ``NotImplementedError``.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        raise NotImplementedError(
            "Property graph operations are not supported for this connection type"
        )

    def open_job(self, job_id: str) -> Job:
        """Open a server-side job by id, returning a handle with its record
        already populated.

        The returned [Job][lancedb.job.Job] answers for its own state,
        specification, result, failure and event history, so there is no
        separate connection-level call for any of them.

        For a column refresh, ``wait()`` returns a
        [RefreshColumnResult][lancedb.functions.RefreshColumnResult], including
        when the refresh was started through SQL. Other job types return
        ``None`` from ``wait()``; their persisted result is available through
        ``job.result()`` after ``job.checkout_latest()``.

        Raises `JobNotFoundError` when the server has no such job, the way
        `open_table` does for a missing table.
        """
        raise NotImplementedError(
            _append_doc_url(
                "open_job is not supported for this connection type",
                "jobs",
            )
        )

    def server_info(self) -> ServerInfo:
        """Return the responding server's build and Function runtime information.

        This call submits no query, Function, or job. The response is a
        JSON-compatible dictionary, convenient to include in a bug report::

            info = db.server_info()
            print(info["query_node"])  # release, git_sha, build_date

        Requires System Usage permission. Embedded connections and older
        servers without this endpoint raise ``NotImplementedError``.
        Different calls can reach different builds during a rolling upgrade.
        Configured images do not identify the version of a running job.
        """
        raise NotImplementedError("Server build discovery requires a remote connection")

    def list_gpu_classes(self) -> List[GpuClass]:
        """List the operator-configured Function GPU classes.

        Each record names the class and reports its configured GPU model,
        memory, per-worker GPU limit, and CPU, memory, and ephemeral-storage
        limits. This describes configured hardware, not current free capacity.

        LanceDB Enterprise only; the principal needs System Usage permission.
        Raises ``NotImplementedError`` when the server predates
        ``GET /v1/gpu/classes``.
        """
        raise NotImplementedError(
            _append_doc_url(
                "GPU class discovery is not supported for this connection type",
                "gpu_classes",
            )
        )

    def list_jobs(
        self,
        *,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
        table: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
        state: Optional[
            Literal["in_progress", "succeeded", "failed", "canceled", "timed_out"]
        ] = None,
        job_type: Optional[str] = None,
        job_types: Optional[List[str]] = None,
        created_at_gte_millis: Optional[int] = None,
        created_at_lt_millis: Optional[int] = None,
    ) -> Listing[JobInfo]:
        """List server-side jobs, optionally filtered before pagination.

        ``table`` names a table in ``namespace_path`` (the root by default).
        Listings include all branches of the table. A namespace filter requires
        ``table``.
        ``state`` uses registry states such as ``in_progress``, ``succeeded``,
        ``failed``, ``timed_out``, and ``canceled``, rather than the SDK's
        ``running``/``finished`` labels. Set either ``job_type`` or ``job_types``.
        Creation-time bounds are Unix milliseconds, inclusive at
        ``created_at_gte_millis`` and exclusive at ``created_at_lt_millis``.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total.
        Resume a ``page_token`` with the same filters. Requests and errors occur
        during iteration. See [pagination state][lancedb.listing.AsyncListing].

        For example, to inspect up to five jobs without fetching all history::

            jobs = db.list_jobs(table="events", page_limit=5)
            first_five = jobs[:5]
        """
        raise NotImplementedError(
            _append_doc_url(
                "list_jobs is not supported for this connection type",
                "jobs",
            )
        )

    def cancel_job(self, job_id: str) -> bool:
        """Request cancellation of a server-side job by id.

        Returns True if the server accepted the cancellation, False if no
        such job exists. Cancelling an already-terminal job is a no-op
        success.
        """
        raise NotImplementedError(
            _append_doc_url(
                "cancel_job is not supported for this connection type",
                "jobs",
            )
        )

    def pause_job(self, job_id: str) -> str:
        """Pause a server-side job by id.

        The job's workers drain and it stays parked until resumed. Returns
        "pausing", "already_paused", or "committing" -- a job finalizing its
        results cannot be parked; retry shortly.
        """
        raise NotImplementedError(
            _append_doc_url(
                "pause_job is not supported for this connection type",
                "jobs",
            )
        )

    def resume_job(self, job_id: str) -> str:
        """Resume a paused server-side job by id.

        Its workers pick their work back up from checkpoints. Returns
        "resumed", "still_pausing" -- the pause's worker drain is not
        confirmed yet; retry shortly -- or "not_paused".
        """
        raise NotImplementedError(
            _append_doc_url(
                "resume_job is not supported for this connection type",
                "jobs",
            )
        )

    def execute_query(
        self,
        query: str,
        *,
        default_namespace_path: Optional[List[str]] = None,
        parameters: Optional[QueryParameters] = None,
        timeout: Optional[timedelta] = None,
        read_timeout: Optional[timedelta] = None,
        cancel_on_drop: bool = False,
    ) -> pa.RecordBatchReader:
        """Execute SQL and return a blocking Arrow reader.

        This submits through :meth:`execute_query_async` and waits until the
        initial result stream is readable. It does not wait for the full query
        to finish. A statement that ran as a server-side SQL job exposes the
        durable Job Registry id in the reader schema metadata under
        ``x-lancedb-sql-job-id``. Use :meth:`execute_query_async` when the
        query handle itself is needed.
        """
        return self.execute_query_async(
            query,
            default_namespace_path=default_namespace_path,
            parameters=parameters,
            timeout=timeout,
            read_timeout=read_timeout,
            cancel_on_drop=cancel_on_drop,
        ).reader()

    def execute_query_async(
        self,
        query: str,
        *,
        default_namespace_path: Optional[List[str]] = None,
        parameters: Optional[QueryParameters] = None,
        timeout: Optional[timedelta] = None,
        read_timeout: Optional[timedelta] = None,
        cancel_on_drop: bool = False,
    ) -> SqlQuery:
        """Start executing SQL and return its query handle.

        ``parameters`` binds values to the statement's ``$1`` / ``$name``
        placeholders. They travel as Arrow rather than as SQL text, so a
        float keeps its exact value and type and a vector stays a compact
        fixed-size list. A list binds by position, a dict binds by name, and
        a one-row ``pyarrow.RecordBatch`` or ``pyarrow.Table`` binds both
        ways. A 1-D numpy or pyarrow array becomes a fixed-size list of its
        element type, the shape of a vector column:

        .. code-block:: python

            db.execute_query(
                "SELECT id FROM docs ORDER BY distance(vector, $1) LIMIT $2",
                parameters=[np.array([0.1, 0.2, 0.3], dtype=np.float32), 10],
            )

        Parameters are supported in queries and, on compatible Enterprise servers,
        scalar filter values in ``PREWARM`` and ``EXPLAIN PREWARM``. Support for
        other statement types depends on the server.

        With or without parameters, the server chooses whether to stream rows on the
        initial call or return a polling continuation. The reader follows
        either path transparently. Dropping an unread handle or its reader
        stops a directly streamed query. Set ``cancel_on_drop=True`` to also
        attempt cancellation of deferred Flight execution when its unread handle
        or reader is dropped. By default, deferred queries can be detached.
        Open ``reader()`` directly: a streamed query needs its reader to make
        progress and reports ``running`` until the stream ends.
        Once a server-side SQL job exists, ``describe().job_id`` exposes its
        durable Job Registry id while the query is still running. This is
        separate from the connection-scoped query ``id``.

        ``timeout`` limits submission and result consumption together, starting
        when the query is submitted. It also applies before a reader is opened.
        ``read_timeout`` overrides the connection's limit for each server read.
        Both accept ``datetime.timedelta``. On expiry or a failed result read,
        the SDK stops reading and attempts to cancel Flight execution.
        Cancellation on drop is best effort and requires the connection's runtime
        to remain alive. Durable server-side jobs require explicit
        ``cancel_job(query.job_id)`` regardless of these options.

        LanceDB Embedded connections do not support SQL.
        """
        raise NotImplementedError(
            _append_doc_url("SQL is not supported for this connection type", "sql")
        )

    def describe_query(self, query_id: Union[UUID, str]) -> QueryDescription:
        """Describe a submitted SQL query by its connection-scoped id."""
        raise NotImplementedError(
            _append_doc_url("SQL is not supported for this connection type", "sql")
        )


def _normalize_local_uri(uri: URI) -> Tuple[URI, Optional[Path]]:
    """Normalize local filesystem paths and explicit ``file:`` URIs.

    Returns ``(normalized_uri, local_dir)``. Explicit ``file:`` URIs are decoded
    case-insensitively with query-string preservation; non-local authorities are
    preserved for Windows UNC paths and rejected on non-Windows platforms. Plain
    filesystem paths keep literal percent sequences.
    """
    if isinstance(uri, Path):
        path = uri.expanduser().absolute()
        return path, path

    if get_uri_scheme(uri) != "file":
        return uri, None

    parsed = urlparse(uri)
    if parsed.scheme.lower() == "file":
        if parsed.netloc and parsed.netloc.lower() != "localhost":
            if sys.platform != "win32":
                raise ValueError(
                    f"Unsupported non-local authority {parsed.netloc!r} "
                    f"in file URI: {uri}"
                )
            # Preserve Windows UNC authorities (e.g. file://server/share/path) intact.
            return uri, None

        raw_path = url2pathname(parsed.path)
        if sys.platform == "win32":
            # On Windows, a path like /C:/path should become C:/path
            if len(raw_path) >= 3 and raw_path[0] == "/" and raw_path[2] == ":":
                raw_path = raw_path[1:]

        local_path = Path(raw_path).expanduser().absolute()
        if parsed.query:
            return f"{local_path.as_uri()}?{parsed.query}", local_path
        return local_path, local_path

    # Plain filesystem path: '%' and '?' are literal characters.
    local_path = Path(uri).expanduser().absolute()
    return local_path, local_path


class LanceDBConnection(DBConnection):
    """
    A connection to a LanceDB database.

    Parameters
    ----------
    uri: str or Path
        The root uri of the database.
    read_consistency_interval: timedelta, default None
        The interval at which to check for updates to the table from other
        processes. If None, then consistency is not checked. For performance
        reasons, this is the default. For strong consistency, set this to
        zero seconds. Then every read will check for updates from other
        processes. As a compromise, you can set this to a non-zero timedelta
        for eventual consistency. If more than that interval has passed since
        the last check, then the table will be checked for updates. Note: this
        consistency only applies to read operations. Write operations are
        always consistent.

    Examples
    --------
    >>> import lancedb
    >>> db = lancedb.connect("./.lancedb")
    >>> db.create_table("my_table", data=[{"vector": [1.1, 1.2], "b": 2},
    ...                                   {"vector": [0.5, 1.3], "b": 4}])
    LanceTable(name='my_table', ...)
    >>> db.create_table("another_table", data=[{"vector": [0.4, 0.4], "b": 6}])
    LanceTable(name='another_table', ...)
    >>> sorted(db.list_tables())
    ['another_table', 'my_table']
    >>> len(db)
    2
    >>> db["my_table"]
    LanceTable(name='my_table', ...)
    >>> "my_table" in db
    True
    >>> db.drop_table("my_table")
    >>> db.drop_table("another_table")
    """

    def __init__(
        self,
        uri: URI,
        *,
        read_consistency_interval: Optional[timedelta] = None,
        storage_options: Optional[Dict[str, str]] = None,
        session: Optional[Session] = None,
        manifest_enabled: bool = False,
        namespace_client_properties: Optional[Dict[str, str]] = None,
        _inner: Optional[LanceDbConnection] = None,
    ):
        self.storage_options = storage_options
        self._manifest_enabled = manifest_enabled
        self._namespace_client_properties = namespace_client_properties
        # The native connection does not expose the Python Session wrapper.
        # Keep the object supplied by the caller so this property stays
        # synchronous for debugger inspection.
        self._session = session
        if _inner is not None:
            self._conn = (
                _inner
                if isinstance(_inner, AsyncConnection)
                else AsyncConnection(_inner, session=session)
            )
            # Native-derived wrappers resolve this in their async reconstruction
            # path so construction never synchronously re-enters LOOP.
            self._read_consistency_interval = read_consistency_interval
            self._cached_namespace_client = None
            return

        uri, local_dir = _normalize_local_uri(uri)
        if local_dir is not None:
            local_dir.mkdir(parents=True, exist_ok=True)

        if read_consistency_interval is not None:
            read_consistency_interval_secs = read_consistency_interval.total_seconds()
        else:
            read_consistency_interval_secs = None

        async def do_connect():
            return await lancedb_connect(
                sanitize_uri(uri),
                None,
                None,
                None,
                None,
                read_consistency_interval_secs,
                None,
                storage_options,
                session,
                manifest_enabled,
                namespace_client_properties,
            )

        # TODO: It would be nice if we didn't store self.storage_options but it is
        # currently used by the LanceTable.to_lance method.  This doesn't _really_
        # work because some paths like LanceDBConnection.from_inner will lose the
        # storage_options.  Also, this class really shouldn't be holding any state
        # beyond _conn.
        self._conn = AsyncConnection(LOOP.run(do_connect()), session=session)
        # Keep property access synchronous so debugger introspection cannot wait on
        # the background loop while that thread is suspended at a breakpoint.
        self._read_consistency_interval = read_consistency_interval
        self._cached_namespace_client: Optional[LanceNamespace] = None

    @property
    def read_consistency_interval(self) -> Optional[timedelta]:
        return self._read_consistency_interval

    @property
    def session(self) -> Optional[Session]:
        """Return the session supplied when this connection was opened.

        None when the caller did not pass a session, including connections
        reconstructed with :meth:`from_inner`.
        """
        return self._session

    @property
    def uri(self) -> str:
        return self._conn.uri

    @classmethod
    def from_inner(
        cls,
        inner: LanceDbConnection,
        read_consistency_interval: Optional[timedelta],
    ):
        return cls(
            None,
            read_consistency_interval=read_consistency_interval,
            _inner=inner,
        )

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(uri={self._conn.uri!r})"

    @override
    def is_open(self) -> bool:
        return self._conn.is_open()

    @override
    def close(self) -> None:
        self._conn.close()

    @override
    def serialize(self) -> str:
        import json

        rci = self.read_consistency_interval
        return json.dumps(
            {
                "connection_type": "local",
                "uri": self.uri,
                "storage_options": self.storage_options,
                "manifest_enabled": self._manifest_enabled,
                "namespace_client_properties": self._namespace_client_properties,
                "read_consistency_interval_seconds": (
                    rci.total_seconds() if rci is not None else None
                ),
            }
        )

    def _pickle_state(self) -> str:
        """Serialize this connection for pickle-based workers."""
        if self._session is not None:
            raise TypeError(
                "Cannot pickle a LanceDBConnection created with a Session; "
                "Session objects are not serializable. Create the Session in "
                "each worker process instead."
            )
        if self.uri.startswith("memory://"):
            raise TypeError(
                "Cannot pickle an in-memory LanceDBConnection because its tables "
                "exist only in this process. Pickle a LanceTable instead to "
                "export its data, or connect to a persistent URI."
            )
        return self.serialize()

    def __getstate__(self) -> dict[str, str]:
        return {"serialized": self._pickle_state()}

    def __setstate__(self, state: dict[str, str]) -> None:
        from . import deserialize_conn

        connection = deserialize_conn(state["serialized"], for_worker=True)
        if not isinstance(connection, LanceDBConnection):
            raise TypeError(
                "Serialized connection did not reconstruct a LanceDBConnection"
            )
        self.__dict__.update(connection.__dict__)

    async def _async_get_table_names(self, start_after: Optional[str], limit: int):
        conn = AsyncConnection(await lancedb_connect(self.uri))
        return await conn.table_names(start_after=start_after, limit=limit)

    @property
    def _inner(self) -> LanceDbConnection:
        return self._conn._inner

    @override
    def list_namespaces(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> NamespaceListing:
        """List immediate child namespace names in the given namespace.

        Parameters
        ----------
        namespace_path: List[str], optional
            The parent namespace to list namespaces in.
            None or empty list represents root namespace.
        page_token: str, optional
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit: int, optional
            The maximum number of results to return.

        Returns
        -------
        NamespaceListing
            Response containing namespace names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        return NamespaceListing(
            self._conn.list_namespaces(
                namespace_path=namespace_path, page_token=page_token, limit=limit
            )
        )

    @override
    def create_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> CreateNamespaceResponse:
        return LOOP.run(
            self._conn.create_namespace(
                namespace_path=namespace_path,
                mode=mode,
                properties=properties,
            )
        )

    @override
    def drop_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        behavior: Optional[str] = None,
    ) -> DropNamespaceResponse:
        from lance_namespace.errors import NamespaceNotEmptyError

        try:
            return LOOP.run(
                self._conn.drop_namespace(
                    namespace_path=namespace_path,
                    mode=mode,
                    behavior=behavior,
                )
            )
        except RuntimeError as e:
            if "Namespace not empty" in str(e):
                raise NamespaceNotEmptyError(str(e)) from e
            raise

    @override
    def describe_namespace(
        self, namespace_path: List[str]
    ) -> DescribeNamespaceResponse:
        return LOOP.run(self._conn.describe_namespace(namespace_path=namespace_path))

    @override
    def namespace_exists(self, namespace_id: List[str]) -> bool:
        return LOOP.run(self._conn.namespace_exists(namespace_id))

    @override
    def table_exists(self, table_id: List[str]) -> bool:
        return LOOP.run(self._conn.table_exists(table_id))

    @override
    def list_tables(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> TableListing:
        """Iterate over all tables in this database, fetching pages as needed.

        The ``tables`` attribute contains only the current page (100 names by
        default). Iterate over the listing to visit all pages, or use
        ``table_exists([name])`` to check for a particular table.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to list tables in.
            None or empty list represents root namespace.
        page_token: str, optional
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit: int, optional
            The maximum number of results to return, default 100.
            Zero returns an empty page without a continuation token.

        Returns
        -------
        TableListing
            Response containing table names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        return TableListing(
            self._conn.list_tables(
                namespace_path=namespace_path, page_token=page_token, limit=limit
            )
        )

    @override
    def table_names(
        self,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> Iterable[str]:
        """Get the names of all tables in the database. The names are sorted.

        .. deprecated::
            Iterate over :meth:`list_tables` to get all names, or use
            :meth:`table_exists` to check for a particular table. The listing's
            ``tables`` attribute contains only one page.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to list tables in.
        page_token: str, optional
            The token to use for pagination.
        limit: int, optional
            The maximum number of tables to return. None returns all tables;
            zero returns an empty list.

        Returns
        -------
        Iterator of str.
            A list of table names.
        """
        import warnings

        warnings.warn(
            "table_names() is deprecated, iterate list_tables() for all names "
            "or use table_exists([name]) to check existence",
            DeprecationWarning,
            stacklevel=2,
        )
        if namespace_path is None:
            namespace_path = []
        return LOOP.run(
            self._conn.table_names(
                namespace_path=namespace_path, start_after=page_token, limit=limit
            )
        )

    @override
    def create_table(
        self,
        name: str,
        data: Optional[DATA] = None,
        schema: Optional[Union[pa.Schema, LanceModel]] = None,
        mode: str = "create",
        exist_ok: bool = False,
        on_bad_vectors: str = "error",
        fill_value: float = 0.0,
        embedding_functions: Optional[List[EmbeddingFunctionConfig]] = None,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        data_storage_version: Optional[str] = None,
        enable_v2_manifest_paths: Optional[bool] = None,
        initial_bases: Optional[List[Any]] = None,
        allow_external_blob_outside_bases: bool = False,
        edition: Optional[str] = None,
        features: Optional[List[str]] = None,
    ) -> LanceTable:
        """Create a table in the database.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to create the table in.

        See
        ---
        DBConnection.create_table
        """
        if namespace_path is None:
            namespace_path = []
        validate_table_name(name)

        tbl = LanceTable.create(
            self,
            name,
            data,
            schema,
            mode=mode,
            exist_ok=exist_ok,
            on_bad_vectors=on_bad_vectors,
            fill_value=fill_value,
            embedding_functions=embedding_functions,
            namespace_path=namespace_path,
            storage_options=storage_options,
            data_storage_version=data_storage_version,
            enable_v2_manifest_paths=enable_v2_manifest_paths,
            initial_bases=initial_bases,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            edition=edition,
            features=features,
        )
        return tbl

    @override
    def open_table(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        index_cache_size: Optional[int] = None,
        location: Optional[str] = None,
        base_store_params: Optional[Dict[str, Dict[str, str]]] = None,
        allow_external_blob_outside_bases: bool = False,
        branch: Optional[str] = None,
        version: Optional[int] = None,
    ) -> LanceTable:
        """Open a table in the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], optional
            The namespace to open the table from.  When non-empty, the
            table is resolved through the directory namespace client.
        location: str, optional
            The explicit location (URI) of the table. If provided, the table will be
            opened from this location instead of deriving it from the database URI
            and table name.
        base_store_params: dict of str to dict, optional
            Explicit external storage prefix grants and independent storage
            options for shallow clones or multi-base tables.
        allow_external_blob_outside_bases: bool, default False
            Allow reading unregistered external blob references (``base_id = 0``)
            and ungranted storage bases from trusted legacy tables.
        branch: str, optional
            If provided, open a handle scoped to this branch instead of the
            default branch. Reads and writes operate in the branch's context.
        version: int, optional
            If provided, open the table pinned to this version, producing a
            read-only handle. Composes with ``branch``: when both are given,
            opens that branch at the version; otherwise opens ``main`` at the
            version. Call ``checkout_latest`` to return to a writable state.

        Returns
        -------
        A LanceTable object representing the table.
        """
        if namespace_path is None:
            namespace_path = []
        if index_cache_size is not None:
            import warnings

            warnings.warn(
                "index_cache_size is deprecated. Use session-level cache "
                "configuration instead. Create a Session with custom cache sizes "
                "and pass it to lancedb.connect().",
                DeprecationWarning,
                stacklevel=2,
            )

        try:
            tbl = LanceTable.open(
                self,
                name,
                namespace_path=namespace_path,
                storage_options=storage_options,
                index_cache_size=index_cache_size,
                location=location,
                base_store_params=base_store_params,
                allow_external_blob_outside_bases=allow_external_blob_outside_bases,
                branch=branch,
                version=version,
            )
        except (RuntimeError, ValueError) as e:
            if namespace_path and (
                "Table not found" in str(e) or "was not found" in str(e)
            ):
                from lance_namespace.errors import TableNotFoundError

                table_id = namespace_path + [name]
                raise TableNotFoundError(
                    f"Table not found: {'$'.join(table_id)}"
                ) from e
            raise

        return tbl

    @override
    def create_materialized_view(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: SelectArg = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        exist_ok: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> MaterializedView:
        """Define a materialized view named ``name`` over the table ``source``.

        ``exist_ok=True`` preserves an existing view's definition, data and
        refresh settings without refreshing it. Existing names error by default.

        LanceDB Embedded creation and refresh require a source build with the
        ``experimental-functions`` Cargo feature. Published packages leave it
        disabled; LanceDB Enterprise operations remain available.
        See
        [DBConnection.create_materialized_view][lancedb.db.DBConnection.create_materialized_view].

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("./.lancedb")
        >>> data = [{"name": "ada", "age": 36}, {"name": "kid", "age": 7}]
        >>> table = db.create_table("people", data)
        >>> view = db.create_materialized_view(  # doctest: +SKIP
        ...     "adults",
        ...     "people",
        ...     select=["name", ("shout", "upper(name)")],
        ...     where="age >= 18",
        ... )
        >>> view.table.count_rows()  # doctest: +SKIP
        1
        """
        _resource_options(
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        LOOP.run(
            self._conn.create_materialized_view(
                name,
                source,
                query=query,
                select=select,
                where=where,
                limit=limit,
                with_no_data=with_no_data,
                exist_ok=exist_ok,
                auto_refresh_enabled=auto_refresh_enabled,
                auto_refresh_interval_seconds=auto_refresh_interval_seconds,
                total_cpu_millis=total_cpu_millis,
                total_memory_bytes=total_memory_bytes,
                total_gpu_count=total_gpu_count,
                gpu_class=gpu_class,
                gpu_count=gpu_count,
            )
        )
        return MaterializedView(self.open_table(name))

    @override
    def create_materialized_view_async(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: SelectArg = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        exist_ok: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> Job[None]:
        _resource_options(
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        job = LOOP.run(
            self._conn.create_materialized_view_async(
                name,
                source,
                query=query,
                select=select,
                where=where,
                limit=limit,
                with_no_data=with_no_data,
                exist_ok=exist_ok,
                auto_refresh_enabled=auto_refresh_enabled,
                auto_refresh_interval_seconds=auto_refresh_interval_seconds,
                total_cpu_millis=total_cpu_millis,
                total_memory_bytes=total_memory_bytes,
                total_gpu_count=total_gpu_count,
                gpu_class=gpu_class,
                gpu_count=gpu_count,
            )
        )
        return Job(job)

    @override
    def open_materialized_view(self, name: str) -> MaterializedView:
        """Open the materialized view named ``name``."""
        view = MaterializedView(self.open_table(name))
        view.definition
        return view

    @override
    def list_materialized_views(
        self, *, page_token: Optional[str] = None, page_limit: Optional[int] = None
    ) -> Listing[str]:
        """The names of the materialized views in this database.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return Listing(
            self._conn.list_materialized_views(
                page_token=page_token, page_limit=page_limit
            )
        )

    @override
    def drop_materialized_view(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> None:
        if namespace_path is None:
            namespace_path = []
        LOOP.run(self._conn.drop_materialized_view(name, namespace_path=namespace_path))

    @override
    def drop_materialized_view_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> Job[None]:
        if namespace_path is None:
            namespace_path = []
        job = LOOP.run(
            self._conn.drop_materialized_view_async(name, namespace_path=namespace_path)
        )
        return Job(job)

    def clone_table(
        self,
        target_table_name: str,
        source_uri: str,
        *,
        target_namespace_path: Optional[List[str]] = None,
        source_version: Optional[int] = None,
        source_tag: Optional[str] = None,
        is_shallow: bool = True,
        exist_ok: bool = False,
    ) -> LanceTable:
        """Clone a table from a source table.

        A shallow clone creates a new table that shares the underlying data files
        with the source table but has its own independent manifest. A deep clone
        copies the data, deletion, index, and managed blob files into an
        independent table.

        Parameters
        ----------
        target_table_name: str
            The name of the target table to create.
        source_uri: str
            The URI of the source table to clone from.
        target_namespace_path: List[str], optional
            The namespace for the target table.
            None or empty list represents root namespace.
        source_version: int, optional
            The version of the source table to clone.
        source_tag: str, optional
            The tag of the source table to clone.
        is_shallow: bool, default True
            Whether to perform a shallow clone (True) or deep clone (False).
        exist_ok: bool, default False
            Return the existing target unchanged instead of cloning over it.

        Returns
        -------
        A LanceTable object representing the cloned table.
        """
        if target_namespace_path is None:
            target_namespace_path = []
        async_table = LOOP.run(
            self._conn.clone_table(
                target_table_name,
                source_uri,
                target_namespace_path=target_namespace_path,
                source_version=source_version,
                source_tag=source_tag,
                is_shallow=is_shallow,
                exist_ok=exist_ok,
            )
        )
        return LanceTable(
            self,
            target_table_name,
            namespace_path=target_namespace_path,
            _async=async_table,
        )

    @override
    def drop_table(
        self,
        name: str,
        namespace_path: Optional[List[str]] = None,
        ignore_missing: bool = False,
    ):
        """Drop a table from the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], optional
            The namespace to drop the table from.
        ignore_missing: bool, default False
            If True, ignore if the table does not exist.
        """
        if namespace_path is None:
            namespace_path = []
        LOOP.run(
            self._conn.drop_table(
                name, namespace_path=namespace_path, ignore_missing=ignore_missing
            )
        )

    @override
    def drop_table_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> Job:
        """Start dropping a table and return its cleanup job.

        The table may become unavailable before its data files are removed.
        Call :meth:`Job.wait` to wait for cleanup to finish.
        """
        if namespace_path is None:
            namespace_path = []
        job = LOOP.run(self._conn.drop_table_async(name, namespace_path=namespace_path))
        return Job(job if isinstance(job, AsyncJob) else AsyncJob(job))

    @override
    def drop_all_tables(self, namespace_path: Optional[List[str]] = None):
        if namespace_path is None:
            namespace_path = []
        LOOP.run(self._conn.drop_all_tables(namespace_path=namespace_path))

    @override
    def rename_table(
        self,
        cur_name: str,
        new_name: str,
        cur_namespace_path: Optional[List[str]] = None,
        new_namespace_path: Optional[List[str]] = None,
    ):
        """Rename a table in the database.

        Parameters
        ----------
        cur_name: str
            The current name of the table.
        new_name: str
            The new name of the table.
        cur_namespace_path: List[str], optional
            The namespace of the current table.
        new_namespace_path: List[str], optional
            The namespace to move the table to.
        """
        if cur_namespace_path is None:
            cur_namespace_path = []
        if new_namespace_path is None:
            new_namespace_path = cur_namespace_path
        LOOP.run(
            self._conn.rename_table(
                cur_name,
                new_name,
                cur_namespace_path=cur_namespace_path,
                new_namespace_path=new_namespace_path,
            )
        )

    @override
    def open_job(self, job_id: str) -> Job:
        """Open a server-side job by id. See
        [DBConnection.open_job][lancedb.db.DBConnection.open_job].
        """
        return Job(LOOP.run(self._conn.open_job(job_id)))

    @override
    def create_function_async(
        self,
        definition: FunctionDefinition,
        *,
        secrets: Optional[Sequence[EnvVarSecret]] = None,
        storage_integration: Optional[str] = None,
        storage_integration_scope: Optional[str] = None,
        storage_integration_kms_key_arn: Optional[str] = None,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
        refresh_lock: bool = False,
    ) -> Job[FunctionVersion]:
        job = LOOP.run(
            self._conn.create_function_async(
                definition,
                secrets=secrets,
                **_function_input_storage_options(
                    storage_integration,
                    storage_integration_scope,
                    storage_integration_kms_key_arn,
                ),
                exist_ok=exist_ok,
                namespace_path=namespace_path,
                refresh_lock=refresh_lock,
            )
        )
        return Job(job)

    @override
    def get_function(
        self,
        name: str,
        *,
        version: Optional[Union[int, str]] = None,
        namespace_path: Optional[List[str]] = None,
    ) -> FunctionVersion:
        version = _normalize_function_version(version)
        return LOOP.run(
            self._conn.get_function(
                name, version=version, namespace_path=namespace_path
            )
        )

    @override
    def list_functions(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[FunctionVersion]:
        """List functions.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return Listing(
            self._conn.list_functions(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    @override
    def drop_function(
        self,
        name: str,
        *,
        version: str,
        namespace_path: Optional[List[str]] = None,
    ) -> bool:
        return LOOP.run(
            self._conn.drop_function(
                name, version=version, namespace_path=namespace_path
            )
        )

    @override
    def drop_function_async(
        self,
        name: str,
        *,
        version: str,
        namespace_path: Optional[List[str]] = None,
    ) -> Tuple[bool, Job]:
        dropped, job = LOOP.run(
            self._conn.drop_function_async(
                name, version=version, namespace_path=namespace_path
            )
        )
        return dropped, Job(job)

    @override
    def create_storage_integration(
        self,
        name: str,
        storage_prefix: str,
        *,
        aws_role_arn: Optional[str] = None,
        aws_access_key_id_secret: Optional[Union[str, SecretReference]] = None,
        aws_secret_access_key_secret: Optional[Union[str, SecretReference]] = None,
        aws_region: Optional[str] = None,
        storage_provider: Literal["S3", "AZURE", "GCP", "HUGGINGFACE"] = "S3",
        azure_storage_account: Optional[str] = None,
        azure_tenant_id_secret: Optional[Union[str, SecretReference]] = None,
        azure_client_id_secret: Optional[Union[str, SecretReference]] = None,
        azure_client_secret_secret: Optional[Union[str, SecretReference]] = None,
        azure_storage_account_access_key_secret: Optional[
            Union[str, SecretReference]
        ] = None,
        gcp_credentials_json_secret: Optional[Union[str, SecretReference]] = None,
        huggingface_token_secret: Optional[Union[str, SecretReference]] = None,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> StorageIntegrationInfo:
        return LOOP.run(
            self._conn.create_storage_integration(
                name,
                storage_prefix,
                aws_role_arn=aws_role_arn,
                aws_access_key_id_secret=aws_access_key_id_secret,
                aws_secret_access_key_secret=aws_secret_access_key_secret,
                aws_region=aws_region,
                storage_provider=storage_provider,
                azure_storage_account=azure_storage_account,
                azure_tenant_id_secret=azure_tenant_id_secret,
                azure_client_id_secret=azure_client_id_secret,
                azure_client_secret_secret=azure_client_secret_secret,
                azure_storage_account_access_key_secret=azure_storage_account_access_key_secret,
                gcp_credentials_json_secret=gcp_credentials_json_secret,
                huggingface_token_secret=huggingface_token_secret,
                exist_ok=exist_ok,
                namespace_path=namespace_path,
            )
        )

    @override
    def describe_storage_integration(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> StorageIntegrationInfo:
        return LOOP.run(
            self._conn.describe_storage_integration(name, namespace_path=namespace_path)
        )

    @override
    def list_storage_integrations(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        return Listing(
            self._conn.list_storage_integrations(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    @override
    def drop_storage_integration(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        LOOP.run(
            self._conn.drop_storage_integration(name, namespace_path=namespace_path)
        )

    @override
    def create_secret(
        self,
        name: str,
        value: str,
        *,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> None:
        LOOP.run(
            self._conn.create_secret(
                name, value, exist_ok=exist_ok, namespace_path=namespace_path
            )
        )

    @override
    def alter_secret(
        self, name: str, value: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        LOOP.run(self._conn.alter_secret(name, value, namespace_path=namespace_path))

    @override
    def list_secrets(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        """List secrets.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return Listing(
            self._conn.list_secrets(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    @override
    def drop_secret(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        LOOP.run(self._conn.drop_secret(name, namespace_path=namespace_path))

    @override
    def describe_secret(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> SecretInfo:
        return LOOP.run(self._conn.describe_secret(name, namespace_path=namespace_path))

    @override
    def create_view(
        self,
        name: str,
        query: str,
        *,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> ViewDescription:
        return LOOP.run(
            self._conn.create_view(
                name, query, exist_ok=exist_ok, namespace_path=namespace_path
            )
        )

    @override
    def describe_view(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> ViewDescription:
        return LOOP.run(self._conn.describe_view(name, namespace_path=namespace_path))

    @override
    def drop_view(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        LOOP.run(self._conn.drop_view(name, namespace_path=namespace_path))

    @override
    def drop_view_async(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> "Job[None]":
        return Job(
            LOOP.run(self._conn.drop_view_async(name, namespace_path=namespace_path))
        )

    @override
    def list_views(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        """List views.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return Listing(
            self._conn.list_views(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    @override
    def create_property_graph(
        self,
        name: str,
        nodes: Sequence[NodeTable],
        edges: Sequence[EdgeTable] = (),
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> PropertyGraph:
        return PropertyGraph(
            LOOP.run(
                self._conn.create_property_graph(
                    name, nodes, edges, namespace_path=namespace_path
                )
            )
        )

    @override
    def open_property_graph(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> PropertyGraph:
        return PropertyGraph(
            LOOP.run(
                self._conn.open_property_graph(name, namespace_path=namespace_path)
            )
        )

    @override
    def drop_property_graph(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        LOOP.run(self._conn.drop_property_graph(name, namespace_path=namespace_path))

    @override
    def list_property_graphs(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> Listing[str]:
        """List property graphs.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return Listing(
            self._conn.list_property_graphs(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    @override
    def list_jobs(
        self,
        *,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
        table: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
        state: Optional[
            Literal["in_progress", "succeeded", "failed", "canceled", "timed_out"]
        ] = None,
        job_type: Optional[str] = None,
        job_types: Optional[List[str]] = None,
        created_at_gte_millis: Optional[int] = None,
        created_at_lt_millis: Optional[int] = None,
    ) -> Listing[JobInfo]:
        """List server-side jobs, optionally filtered before pagination.

        ``table`` names a table in ``namespace_path`` (the root by default).
        Listings include all branches of the table. A namespace filter requires
        ``table``.
        ``state`` uses registry states such as ``in_progress``, ``succeeded``,
        ``failed``, ``timed_out``, and ``canceled``, rather than the SDK's
        ``running``/``finished`` labels. Set either ``job_type`` or ``job_types``.
        Creation-time bounds are Unix milliseconds, inclusive at
        ``created_at_gte_millis`` and exclusive at ``created_at_lt_millis``.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total.
        Resume a ``page_token`` with the same filters. Requests and errors occur
        during iteration. See [pagination state][lancedb.listing.AsyncListing].

        For example, to inspect up to five jobs without fetching all history::

            jobs = db.list_jobs(table="events", page_limit=5)
            first_five = jobs[:5]
        """
        return Listing(
            self._conn.list_jobs(
                page_token=page_token,
                page_limit=page_limit,
                table=table,
                namespace_path=namespace_path,
                state=state,
                job_type=job_type,
                job_types=job_types,
                created_at_gte_millis=created_at_gte_millis,
                created_at_lt_millis=created_at_lt_millis,
            )
        )

    @override
    def cancel_job(self, job_id: str) -> bool:
        """Request cancellation of a server-side job by id.

        Returns True if the server accepted the cancellation, False if no
        such job exists. Cancelling an already-terminal job is a no-op
        success.
        """
        return LOOP.run(self._conn.cancel_job(job_id))

    @override
    def pause_job(self, job_id: str) -> str:
        """Pause a server-side job by id.

        Returns "pausing", "already_paused", or "committing".
        """
        return LOOP.run(self._conn.pause_job(job_id))

    @override
    def resume_job(self, job_id: str) -> str:
        """Resume a paused server-side job by id.

        Returns "resumed", "still_pausing", or "not_paused".
        """
        return LOOP.run(self._conn.resume_job(job_id))

    @override
    def namespace_client(self) -> LanceNamespace:
        """Get the equivalent namespace client for this connection.

        Returns a DirectoryNamespace pointing to the same root with the
        same storage options.  The result is cached for the lifetime of
        this connection.

        Returns
        -------
        LanceNamespace
            The namespace client for this connection.
        """
        if self._cached_namespace_client is None:
            self._cached_namespace_client = LOOP.run(self._conn.namespace_client())
        return self._cached_namespace_client

    @deprecation.deprecated(
        deprecated_in="0.15.1",
        removed_in="0.17",
        current_version=__version__,
        details="Use drop_all_tables() instead",
    )
    @override
    def drop_database(self):
        LOOP.run(self._conn.drop_all_tables())


class AsyncConnection(object):
    """An active LanceDB connection

    To obtain a connection you can use the [connect_async][lancedb.connect_async]
    function.

    This could be a LanceDB Embedded connection (using Lance) or a connection
    to LanceDB Enterprise.

    Embedded connections do not currently hold any open resources but they may do so in
    the future (for example, for shared cache or connections to catalog services)
    Enterprise connections represent an open connection to the server.  The
    [close][lancedb.db.AsyncConnection.close] method can be used to release any
    underlying resources eagerly.  The connection can also be used as a context manager.

    Connections can be shared on multiple threads and are expected to be long lived.
    Connections can also be used as a context manager, however, in many cases a single
    connection can be used for the lifetime of the application and so this is often
    not needed.  Closing a connection is optional.  If it is not closed then it will
    be automatically closed when the connection object is deleted.

    Examples
    --------

    >>> import lancedb
    >>> async def doctest_example():
    ...   async with await lancedb.connect_async("/tmp/my_dataset") as conn:
    ...     # do something with the connection
    ...     pass
    ...   # conn is closed here
    """

    def __init__(
        self,
        connection: LanceDbConnection,
        *,
        session: Optional[Session] = None,
    ):
        self._inner = connection
        self._session = session

    @property
    def session(self) -> Optional[Session]:
        """Return the session supplied when this connection was opened."""
        return self._session

    def __repr__(self):
        return self._inner.__repr__()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_) -> None:
        self.close()

    def is_open(self):
        """Return True if the connection is open."""
        return self._inner.is_open()

    def close(self):
        """Close the connection, releasing any underlying resources.

        It is safe to call this method multiple times.

        Any attempt to use the connection after it is closed will result in an error."""
        self._inner.close()

    @property
    def uri(self) -> str:
        return self._inner.uri

    async def get_read_consistency_interval(self) -> Optional[timedelta]:
        interval_secs = await self._inner.get_read_consistency_interval()
        if interval_secs is not None:
            return timedelta(seconds=interval_secs)
        else:
            return None

    def list_namespaces(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> AsyncNamespaceListing:
        """List immediate child namespace names in the given namespace.

        Parameters
        ----------
        namespace_path: List[str], optional
            The parent namespace to list namespaces in.
            None or empty list represents root namespace.
        page_token: str, optional
            The token to use for pagination. If not present, start from the beginning.
        limit: int, optional
            The maximum number of results to return.

        Returns
        -------
        AsyncNamespaceListing
            Response containing namespace names and optional pagination token
        """
        if namespace_path is None:
            namespace_path = []
        validate_page_limit(limit)
        inner = self._inner.list_namespaces(
            namespace_path=namespace_path, page_token=page_token, limit=limit
        )
        if limit == 0:
            return AsyncNamespaceListing(None, empty=True)
        return AsyncNamespaceListing(inner, page_token)

    async def create_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> CreateNamespaceResponse:
        """Create a new namespace.

        Parameters
        ----------
        namespace_path: List[str]
            The namespace identifier to create.
        mode: str, optional
            Creation mode - "create", "exist_ok", or "overwrite". Case insensitive.
        properties: Dict[str, str], optional
            Properties to associate with the namespace

        Returns
        -------
        CreateNamespaceResponse
            Response containing namespace properties

        Raises
        ------
        TypeError
            If mode is not a string or None.
        """
        from lance_namespace import CreateNamespaceResponse

        result = await self._inner.create_namespace(
            namespace_path,
            mode=_normalize_create_namespace_mode(mode),
            properties=properties,
        )
        return CreateNamespaceResponse(**result)

    async def drop_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        behavior: Optional[str] = None,
    ) -> DropNamespaceResponse:
        """Drop a namespace.

        Parameters
        ----------
        namespace_path: List[str]
            The namespace identifier to drop.
        mode: str, optional
            Whether to skip if not exists ("SKIP") or fail ("FAIL"). Case insensitive.
        behavior: str, optional
            Whether to restrict drop if not empty ("RESTRICT") or cascade ("CASCADE").
            Case insensitive.

        Returns
        -------
        DropNamespaceResponse
            Response containing properties and transaction_id if applicable.

        Raises
        ------
        TypeError
            If mode or behavior is not a string or None.
        """
        from lance_namespace import DropNamespaceResponse

        result = await self._inner.drop_namespace(
            namespace_path,
            mode=_normalize_drop_namespace_mode(mode),
            behavior=_normalize_drop_namespace_behavior(behavior),
        )
        return DropNamespaceResponse(**result)

    async def describe_namespace(
        self, namespace_path: List[str]
    ) -> DescribeNamespaceResponse:
        """Describe a namespace.

        Parameters
        ----------
        namespace_path: List[str]
            The namespace identifier to describe.

        Returns
        -------
        DescribeNamespaceResponse
            Response containing the namespace properties.
        """
        from lance_namespace import DescribeNamespaceResponse

        result = await self._inner.describe_namespace(namespace_path)
        return DescribeNamespaceResponse(**result)

    async def namespace_exists(self, namespace_id: List[str]) -> bool:
        """Check if a namespace exists.

        Parameters
        ----------
        namespace_id: List[str]
            The namespace identifier to check. An empty list represents root.

        Returns
        -------
        bool
            True if the namespace exists, False if it is not found.
            Other errors, including permission errors, are propagated.

        Examples
        --------
        >>> async def check_namespace(conn):
        ...     return await conn.namespace_exists(["analytics"])
        """
        return await self._inner.namespace_exists(namespace_id)

    async def table_exists(self, table_id: List[str]) -> bool:
        """Check if a table exists.

        Use this method instead of checking membership in an awaited listing's
        ``tables`` attribute, which contains only one page of table names.

        Parameters
        ----------
        table_id: List[str]
            The full identifier, including namespace segments and table name.
            Must contain at least the table name.

        Returns
        -------
        bool
            True if the table exists, False if it is not found.
            Other errors, including permission errors, are propagated.

        Examples
        --------
        >>> async def check_table(conn):
        ...     return await conn.table_exists(["analytics", "events"])
        """
        return await self._inner.table_exists(table_id)

    def list_tables(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> AsyncTableListing:
        """Iterate over all tables in this database, fetching pages as needed.

        The ``tables`` attribute contains only the current page (100 names by
        default). Iterate over the listing to visit all pages, or use
        ``table_exists([name])`` to check for a particular table.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to list tables in.
            None or empty list represents root namespace.
        page_token: str, optional
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit: int, optional
            The maximum number of results to return, default 100.
            Zero returns an empty page without a continuation token.

        Returns
        -------
        AsyncTableListing
            Response containing table names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        validate_page_limit(limit)
        inner = self._inner.list_tables(
            namespace_path=namespace_path, page_token=page_token, limit=limit
        )
        if limit == 0:
            return AsyncTableListing(None, empty=True)
        return AsyncTableListing(inner, page_token)

    async def table_names(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        start_after: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Iterable[str]:
        """List all tables in this database, in sorted order

        .. deprecated::
            Iterate over :meth:`list_tables` to get all names, or use
            :meth:`table_exists` to check for a particular table. The listing's
            ``tables`` attribute contains only one page.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to list tables in.
            None or empty list represents root namespace.
        start_after: str, optional
            If present, only return names that come lexicographically after the supplied
            value.

            This can be combined with limit to implement pagination by setting this to
            the last table name from the previous page.
        limit: int, optional
            The maximum number of tables to return. None returns all tables;
            zero returns an empty list.

        Returns
        -------
        Iterable of str
        """
        import warnings

        warnings.warn(
            "table_names() is deprecated, iterate list_tables() for all names "
            "or use table_exists([name]) to check existence",
            DeprecationWarning,
            stacklevel=2,
        )
        if namespace_path is None:
            namespace_path = []
        return await self._inner.table_names(
            namespace_path=namespace_path, start_after=start_after, limit=limit
        )

    async def create_table(
        self,
        name: str,
        data: Optional[DATA] = None,
        schema: Optional[Union[pa.Schema, LanceModel]] = None,
        mode: Optional[Literal["create", "overwrite"]] = None,
        exist_ok: Optional[bool] = None,
        on_bad_vectors: Optional[str] = None,
        fill_value: Optional[float] = None,
        storage_options: Optional[Dict[str, str]] = None,
        *,
        namespace_path: Optional[List[str]] = None,
        embedding_functions: Optional[List[EmbeddingFunctionConfig]] = None,
        location: Optional[str] = None,
        namespace_client: Optional[Any] = None,
        initial_bases: Optional[List[Any]] = None,
        allow_external_blob_outside_bases: bool = False,
        edition: Optional[str] = None,
        features: Optional[List[str]] = None,
    ) -> AsyncTable:
        """Create an [AsyncTable][lancedb.table.AsyncTable] in the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], default []
            The namespace to create the table in.
            Empty list represents root namespace.
        data: The data to initialize the table, *optional*
            User must provide at least one of `data` or `schema`.
            Acceptable types are:

            - list-of-dict

            - columnar mapping of column names to equal-length 1D/2D
              `numpy.ndarray`, `pyarrow.Array`, or `pyarrow.ChunkedArray`
              (single-row dicts are rejected)

            - pandas.DataFrame

            - duckdb.DuckDBPyRelation, which is read fully into memory as a
              pyarrow.Table before it is written

            - pyarrow.Table or pyarrow.RecordBatch
        schema: The schema of the table, *optional*
            Acceptable types are:

            - pyarrow.Schema

            - [LanceModel][lancedb.pydantic.LanceModel]

            Plain binary values are cast into blob columns declared with
            [blob][lancedb.schema.blob]. To construct Arrow record batches
            explicitly, use [blob_array][lancedb.schema.blob_array].
        mode: Literal["create", "overwrite", "exist_ok"]; default "create"
            The mode to use when creating the table.
            Can be "create", "overwrite", or "exist_ok".
            By default, if the table already exists, an exception is raised.
            If you want to overwrite the table, use mode="overwrite".
            To open an existing table without adding data, use mode="exist_ok".
        exist_ok: bool, default False
            If a table by the same name already exists, then raise an exception
            if exist_ok=False. If exist_ok=True, then open the existing table;
            it will not add the provided data but will validate against any
            schema that's specified.
        on_bad_vectors: str, default "error"
            How to handle vectors with incorrect sizes, NaNs, or null elements.
            One of "error", "drop", "fill", "null".
        fill_value: float
            The value to use when filling vectors. Only used if on_bad_vectors="fill".
            NaN or null elements and missing trailing elements are replaced with this
            value. Valid elements are preserved, and vectors longer than the expected
            dimension are truncated.
        storage_options: dict, optional
            Additional options for the storage backend. Options already set on the
            connection will be inherited by the table, but can be overridden here.
            See available options at
            <https://docs.lancedb.com/storage/>

            To enable stable row IDs (row IDs remain stable after compaction,
            update, delete, and merges), set `new_table_enable_stable_row_ids`
            to `"true"` in `storage_options` when connecting to the database
            or when creating the table.
        initial_bases: list, optional
            Storage bases to register in the table's manifest in the same
            commit that creates it, so a create with data stays atomic. Each
            entry can be a [BasePath][lancedb.schema.BasePath], a dict with
            `path`, `name`, `is_dataset_root`, and `id` keys, or a
            `lance.DatasetBasePath`. Blob URIs that fall under a registered
            base are stored relative to it; other URIs need
            `allow_external_blob_outside_bases=True`. `None` and an empty
            list are equivalent. When supplying IDs for multiple bases, use
            distinct explicit non-zero IDs; [BasePath][lancedb.schema.BasePath]
            describes the pinned-Lance limitation.
        allow_external_blob_outside_bases: bool, default False
            Store blob URIs that do not fall under a registered base. The row
            keeps a reference, so the objects have to stay readable. Requires
            initial `data`; the opt-in applies only to that initial write, and
            a later `add()` must enable it again. Defaults to rejecting such
            URIs.
        edition: str, optional
            The edition of the new table, such as `"16"`. An edition is a named set
            of table features and a default data file version. Lance versions from
            that number on can read and write the table. By default, LanceDB
            Embedded uses the default of the Lance library, and LanceDB Enterprise
            uses the default that its operator configured. An explicit data storage
            version wins over the edition's.
        features: list of str, optional
            Table features to enable in addition to those of the edition, such as
            `["stable_row_ids"]`. With `exist_ok`, an existing table that lacks a
            requested feature is an error. To change the features of an existing
            table, use
            [AsyncTable.update_features][lancedb.table.AsyncTable.update_features].

        Returns
        -------
        AsyncTable
            A reference to the newly created table.

        !!! note

            The vector index won't be created by default.
            To create the index, call the `create_index` method on the table.

        Examples
        --------

        Can create with list of tuples or dictionaries:

        >>> import lancedb
        >>> async def doctest_example():
        ...     db = await lancedb.connect_async("./.lancedb")
        ...     data = [{"vector": [1.1, 1.2], "lat": 45.5, "long": -122.7},
        ...             {"vector": [0.2, 1.8], "lat": 40.1, "long":  -74.1}]
        ...     my_table = await db.create_table("my_table", data)
        ...     print(await my_table.query().limit(5).to_arrow())
        >>> import asyncio
        >>> asyncio.run(doctest_example())
        pyarrow.Table
        vector: fixed_size_list<item: float>[2]
          child 0, item: float
        lat: double
        long: double
        ----
        vector: [[[1.1,1.2],[0.2,1.8]]]
        lat: [[45.5,40.1]]
        long: [[-122.7,-74.1]]

        You can also pass a pandas DataFrame:

        >>> import pandas as pd
        >>> data = pd.DataFrame({
        ...    "vector": [[1.1, 1.2], [0.2, 1.8]],
        ...    "lat": [45.5, 40.1],
        ...    "long": [-122.7, -74.1]
        ... })
        >>> async def pandas_example():
        ...     db = await lancedb.connect_async("./.lancedb")
        ...     my_table = await db.create_table("table2", data)
        ...     print(await my_table.query().limit(5).to_arrow())
        >>> asyncio.run(pandas_example())
        pyarrow.Table
        vector: fixed_size_list<item: float>[2]
          child 0, item: float
        lat: double
        long: double
        ----
        vector: [[[1.1,1.2],[0.2,1.8]]]
        lat: [[45.5,40.1]]
        long: [[-122.7,-74.1]]

        Data is converted to Arrow before being written to disk. For maximum
        control over how data is saved, either provide the PyArrow schema to
        convert to or else provide a [PyArrow Table][pyarrow.Table] directly.

        >>> import pyarrow as pa
        >>> custom_schema = pa.schema([
        ...   pa.field("vector", pa.list_(pa.float32(), 2)),
        ...   pa.field("lat", pa.float32()),
        ...   pa.field("long", pa.float32())
        ... ])
        >>> async def with_schema():
        ...     db = await lancedb.connect_async("./.lancedb")
        ...     my_table = await db.create_table("table3", data, schema = custom_schema)
        ...     print(await my_table.query().limit(5).to_arrow())
        >>> asyncio.run(with_schema())
        pyarrow.Table
        vector: fixed_size_list<item: float>[2]
          child 0, item: float
        lat: float
        long: float
        ----
        vector: [[[1.1,1.2],[0.2,1.8]]]
        lat: [[45.5,40.1]]
        long: [[-122.7,-74.1]]


        It is also possible to create an table from `[Iterable[pa.RecordBatch]]`:


        >>> import pyarrow as pa
        >>> def make_batches():
        ...     for i in range(5):
        ...         yield pa.RecordBatch.from_arrays(
        ...             [
        ...                 pa.array([[3.1, 4.1], [5.9, 26.5]],
        ...                     pa.list_(pa.float32(), 2)),
        ...                 pa.array(["foo", "bar"]),
        ...                 pa.array([10.0, 20.0]),
        ...             ],
        ...             ["vector", "item", "price"],
        ...         )
        >>> schema=pa.schema([
        ...     pa.field("vector", pa.list_(pa.float32(), 2)),
        ...     pa.field("item", pa.utf8()),
        ...     pa.field("price", pa.float32()),
        ... ])
        >>> async def iterable_example():
        ...     db = await lancedb.connect_async("./.lancedb")
        ...     await db.create_table("table4", make_batches(), schema=schema)
        >>> asyncio.run(iterable_example())
        """
        if namespace_path is None:
            namespace_path = []
        if get_uri_scheme(self.uri) == "db":
            # The Enterprise create endpoint has no way to express either
            # option. Reject before sanitizing or reading `data`, and do not
            # point at a local-only or remote `add` path.
            if initial_bases:
                raise NotImplementedError(
                    "initial_bases is not supported for table creation in "
                    "LanceDB Enterprise"
                )
            if allow_external_blob_outside_bases:
                raise NotImplementedError(
                    "allow_external_blob_outside_bases is not supported for table "
                    "creation in LanceDB Enterprise"
                )
        if data is None and allow_external_blob_outside_bases:
            raise ValueError(
                "allow_external_blob_outside_bases requires initial data; "
                "pass it to add() for later writes"
            )
        metadata = None

        if embedding_functions is not None:
            # If we passed in embedding functions explicitly
            # then we'll override any schema metadata that
            # may was implicitly specified by the LanceModel schema
            registry = EmbeddingFunctionRegistry.get_instance()
            metadata = registry.get_table_metadata(embedding_functions)

        # Defining defaults here and not in function prototype.  In the future
        # these defaults will move into rust so better to keep them as None.
        if on_bad_vectors is None:
            on_bad_vectors = "error"

        if fill_value is None:
            fill_value = 0.0

        # Input preparation may advance a user-provided iterator.  Keep that work
        # off the background event loop so an iterator can use the synchronous
        # LanceDB API without blocking the loop that API needs to make progress.
        data, schema = await asyncio.to_thread(
            sanitize_create_table,
            data,
            schema,
            metadata,
            on_bad_vectors,
            fill_value,
            allow_batch_text_reuse=True,
        )
        validate_schema(schema)

        if exist_ok is None:
            exist_ok = False
        if mode is None:
            mode = "create"
        if mode == "create" and exist_ok:
            mode = "exist_ok"

        if data is None:
            new_table = await self._inner.create_empty_table(
                name,
                mode,
                schema,
                namespace_path=namespace_path,
                storage_options=storage_options,
                location=location,
                namespace_client=namespace_client,
                initial_bases=initial_bases,
                edition=edition,
                features=features,
            )
        else:
            data = importable_reader(data_to_reader(data, schema))
            new_table = await self._inner.create_table(
                name,
                mode,
                data,
                namespace_path=namespace_path,
                storage_options=storage_options,
                location=location,
                namespace_client=namespace_client,
                initial_bases=initial_bases,
                allow_external_blob_outside_bases=allow_external_blob_outside_bases,
                edition=edition,
                features=features,
            )

        return AsyncTable(new_table, session=self._session)

    async def open_table(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        index_cache_size: Optional[int] = None,
        location: Optional[str] = None,
        namespace_client: Optional[Any] = None,
        managed_versioning: Optional[bool] = None,
        base_store_params: Optional[Dict[str, Dict[str, str]]] = None,
        allow_external_blob_outside_bases: bool = False,
        branch: Optional[str] = None,
        version: Optional[int] = None,
    ) -> AsyncTable:
        """Open a Lance Table in the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], optional
            The namespace to open the table from.
            None or empty list represents root namespace.
        storage_options: dict, optional
            Additional options for the storage backend. Options already set on the
            connection will be inherited by the table, but can be overridden here.
            See available options at
            <https://docs.lancedb.com/storage/>
        index_cache_size: int, default 256
            **Deprecated**: Use session-level cache configuration instead.
            Create a Session with custom cache sizes and pass it to lancedb.connect().

            Set the size of the index cache, specified as a number of entries

            The exact meaning of an "entry" will depend on the type of index:
            * IVF - there is one entry for each IVF partition
            * BTREE - there is one entry for the entire index

            This cache applies to the entire opened table, across all indices.
            Setting this value higher will increase performance on larger datasets
            at the expense of more RAM. Setting this creates an independent
            table-scoped cache instead of sharing the connection's Session
            caches; omit it to retain aggregate cache budgeting.
        location: str, optional
            The explicit location (URI) of the table. If provided, the table will be
            opened from this location instead of deriving it from the database URI
            and table name.
        managed_versioning: bool, optional
            Whether managed versioning is enabled for this table. If provided,
            avoids a redundant describe_table call when namespace_client is set.
        base_store_params: dict of str to dict, optional
            Explicit external storage prefix grants and independent storage
            options for shallow clones or multi-base tables. Not supported for
            LanceDB Enterprise connections.
        allow_external_blob_outside_bases: bool, default False
            Allow reading unregistered external blob references (``base_id = 0``)
            and ungranted storage bases from trusted legacy tables. Not
            supported for LanceDB Enterprise connections.
        branch: str, optional
            If provided, open a handle scoped to this branch instead of the
            default branch. Reads and writes operate in the branch's context.
        version: int, optional
            If provided, open the table pinned to this version, producing a
            read-only handle. Composes with ``branch``: when both are given,
            opens that branch at the version; otherwise opens ``main`` at the
            version. Call ``checkout_latest`` to return to a writable state.

        Returns
        -------
        A LanceTable object representing the table.
        """
        if namespace_path is None:
            namespace_path = []
        # "main" is the default branch, so treat it as no branch: remote rejects
        # every branch checkout (even "main"), and the version still applies.
        target_branch = branch if (branch is not None and branch != "main") else None
        table = await self._inner.open_table(
            name,
            namespace_path=namespace_path,
            storage_options=storage_options,
            index_cache_size=index_cache_size,
            location=location,
            namespace_client=namespace_client,
            managed_versioning=managed_versioning,
            base_store_params=base_store_params,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            branch=target_branch,
            version=version,
        )
        return AsyncTable(
            table,
            base_store_params=base_store_params,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            session=self._session,
            checkout_version=version,
        )

    async def _materialized_view_source(
        self,
        source: MaterializedViewSource,
        select: SelectArg,
        where: Optional[str],
        limit: Optional[int],
    ) -> Tuple[str, Dict[str, str]]:
        return source, {}

    async def create_materialized_view(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: SelectArg = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        exist_ok: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> AsyncMaterializedView:
        """Define a materialized view named ``name`` over the table ``source``.

        ``exist_ok=True`` preserves an existing view's definition, data and
        refresh settings without refreshing it. Existing names error by default.

        LanceDB Embedded creation and refresh require a source build with the
        ``experimental-functions`` Cargo feature. Published packages leave it
        disabled; LanceDB Enterprise operations remain available.
        See
        [DBConnection.create_materialized_view][lancedb.db.DBConnection.create_materialized_view].
        """
        _resource_options(
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        _validate_create_materialized_view(source, query, select, where, limit)
        if source is not None:
            source, native_options = await self._materialized_view_source(
                source, select, where, limit
            )
        else:
            native_options = {}
        if query is not None:
            native_options["query"] = query
        inner = await self._inner.create_materialized_view(
            name,
            source,
            projections=normalize_select(select),
            filter=where,
            limit=limit,
            with_no_data=with_no_data,
            exist_ok=exist_ok,
            auto_refresh_enabled=auto_refresh_enabled,
            auto_refresh_interval_seconds=auto_refresh_interval_seconds,
            total_cpu_millis=total_cpu_millis,
            total_memory_bytes=total_memory_bytes,
            total_gpu_count=total_gpu_count,
            **native_options,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        return AsyncMaterializedView(AsyncTable(inner, session=self._session))

    async def create_materialized_view_async(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: SelectArg = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        exist_ok: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> AsyncJob[None]:
        """Submit materialized-view creation and return its job.

        ``exist_ok=True`` preserves an existing view without refreshing it.
        A skipped creation returns a completed job without a registry job ID.

        Wait for the returned job before opening or querying the view. In LanceDB
        Enterprise, creation uses SQL; ``job_type`` is ``"query"`` and ``id``
        identifies that query on this connection.
        """
        _resource_options(
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        _validate_create_materialized_view(source, query, select, where, limit)
        if source is not None:
            source, native_options = await self._materialized_view_source(
                source, select, where, limit
            )
        else:
            native_options = {}
        if query is not None:
            native_options["query"] = query
        inner = await self._inner.create_materialized_view_async(
            name,
            source,
            projections=normalize_select(select),
            filter=where,
            limit=limit,
            with_no_data=with_no_data,
            exist_ok=exist_ok,
            auto_refresh_enabled=auto_refresh_enabled,
            auto_refresh_interval_seconds=auto_refresh_interval_seconds,
            total_cpu_millis=total_cpu_millis,
            total_memory_bytes=total_memory_bytes,
            total_gpu_count=total_gpu_count,
            **native_options,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        return AsyncJob(inner)

    async def open_materialized_view(self, name: str) -> AsyncMaterializedView:
        """Open the materialized view named ``name``.

        Raises ``ValueError`` if the table exists but is not a materialized
        view.
        """
        view = AsyncMaterializedView(await self.open_table(name))
        await view.definition()
        return view

    def list_materialized_views(
        self, *, page_token: Optional[str] = None, page_limit: Optional[int] = None
    ) -> AsyncListing[str]:
        """The names of the materialized views in this database.

        Local listings inspect table schemas one page at a time.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return AsyncListing(
            self._inner.list_materialized_views(
                page_token=page_token, page_limit=page_limit
            )
        )

    async def drop_materialized_view(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> None:
        """Drop a materialized view.

        In LanceDB Enterprise, drops wait for the SQL command to remove the
        catalog binding.
        Physical cleanup continues in the background.
        """
        if namespace_path is None:
            namespace_path = []
        await self._inner.drop_materialized_view(name, namespace_path=namespace_path)

    async def drop_materialized_view_async(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> AsyncJob[None]:
        """Start dropping a materialized view and return its job.

        In LanceDB Enterprise, the job has type ``query`` and its ID identifies
        the SQL query. Await :meth:`AsyncJob.wait` for catalog removal; physical
        cleanup continues in the background.
        """
        if namespace_path is None:
            namespace_path = []
        return AsyncJob(
            await self._inner.drop_materialized_view_async(
                name, namespace_path=namespace_path
            )
        )

    async def clone_table(
        self,
        target_table_name: str,
        source_uri: str,
        *,
        target_namespace_path: Optional[List[str]] = None,
        source_version: Optional[int] = None,
        source_tag: Optional[str] = None,
        is_shallow: bool = True,
        exist_ok: bool = False,
    ) -> AsyncTable:
        """Clone a table from a source table.

        A shallow clone creates a new table that shares the underlying data files
        with the source table but has its own independent manifest. A deep clone
        copies the data, deletion, index, and managed blob files into an
        independent table.

        Parameters
        ----------
        target_table_name: str
            The name of the target table to create.
        source_uri: str
            The URI of the source table to clone from.
        target_namespace_path: List[str], optional
            The namespace for the target table.
            None or empty list represents root namespace.
        source_version: int, optional
            The version of the source table to clone.
        source_tag: str, optional
            The tag of the source table to clone.
        is_shallow: bool, default True
            Whether to perform a shallow clone (True) or deep clone (False).
        exist_ok: bool, default False
            Return the existing target unchanged instead of cloning over it.

        Returns
        -------
        An AsyncTable object representing the cloned table.
        """
        if target_namespace_path is None:
            target_namespace_path = []
        table = await self._inner.clone_table(
            target_table_name,
            source_uri,
            target_namespace_path=target_namespace_path,
            source_version=source_version,
            source_tag=source_tag,
            is_shallow=is_shallow,
            exist_ok=exist_ok,
        )
        return AsyncTable(table, session=self._session)

    async def rename_table(
        self,
        cur_name: str,
        new_name: str,
        cur_namespace_path: Optional[List[str]] = None,
        new_namespace_path: Optional[List[str]] = None,
    ):
        """Rename a table in the database.

        Parameters
        ----------
        cur_name: str
            The current name of the table.
        new_name: str
            The new name of the table.
        cur_namespace_path: List[str], optional
            The namespace of the current table.
            None or empty list represents root namespace.
        new_namespace_path: List[str], optional
            The namespace to move the table to.
            If not specified, defaults to the same as cur_namespace.
        """
        if cur_namespace_path is None:
            cur_namespace_path = []
        if new_namespace_path is None:
            new_namespace_path = cur_namespace_path
        await self._inner.rename_table(
            cur_name,
            new_name,
            cur_namespace_path=cur_namespace_path,
            new_namespace_path=new_namespace_path,
        )

    async def drop_table(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
        ignore_missing: bool = False,
    ):
        """Drop a table from the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], default []
            The namespace to drop the table from.
            Empty list represents root namespace.
        ignore_missing: bool, default False
            If True, ignore if the table does not exist.
        """
        if namespace_path is None:
            namespace_path = []
        try:
            await self._inner.drop_table(name, namespace_path=namespace_path)
        except ValueError as e:
            if not ignore_missing:
                raise e
            if f"Table '{name}' was not found" not in str(e):
                raise e

    async def drop_table_async(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> AsyncJob:
        """Start dropping a table and return its cleanup job.

        The table may become unavailable before its data files are removed.
        Await :meth:`AsyncJob.wait` to wait for cleanup to finish.
        """
        if namespace_path is None:
            namespace_path = []
        return AsyncJob(
            await self._inner.drop_table_async(name, namespace_path=namespace_path)
        )

    async def drop_all_tables(self, namespace_path: Optional[List[str]] = None):
        """Drop all tables from the database.

        Lists the tables in the selected namespace and drops them one at a time.

        Parameters
        ----------
        namespace_path: List[str], optional
            The namespace to drop all tables from.
            None or empty list represents root namespace.
        """
        if namespace_path is None:
            namespace_path = []
        await self._inner.drop_all_tables(namespace_path=namespace_path)

    async def open_job(self, job_id: str) -> AsyncJob:
        """Open a server-side job by id. See
        [DBConnection.open_job][lancedb.db.DBConnection.open_job].
        """
        return _opened_job(await self._inner.open_job(job_id))

    async def server_info(self) -> ServerInfo:
        """Read the responding server's build information. See
        [DBConnection.server_info][lancedb.db.DBConnection.server_info].
        """
        return json.loads(await self._inner.server_info())

    async def list_gpu_classes(self) -> List[GpuClass]:
        """List configured Function GPU classes. See
        [DBConnection.list_gpu_classes][lancedb.db.DBConnection.list_gpu_classes].
        """
        return await self._inner.list_gpu_classes()

    async def create_function_from_checkout(
        self,
        project: CheckoutProject,
        module: str,
        export: str,
        *,
        git_commit: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
    ) -> FunctionVersion:
        """Build a checkout Function and wait for its registered version.

        `git_commit` records a full hexadecimal Git object ID (40 or 64 digits)
        without affecting version identity. Omit it for older servers.
        """
        job = await self.create_function_from_checkout_async(
            project,
            module,
            export,
            git_commit=git_commit,
            namespace_path=namespace_path,
        )
        return await job.wait()

    async def create_function_from_checkout_async(
        self,
        project: CheckoutProject,
        module: str,
        export: str,
        *,
        git_commit: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
    ) -> AsyncJob[FunctionVersion]:
        """Submit an exported checkout Function through Flight SQL.

        See [registration][lancedb.db.AsyncConnection.create_function_from_checkout]
        for the optional `git_commit` provenance.
        """
        if not isinstance(project, CheckoutProject):
            raise TypeError("project must be a CheckoutProject")
        request, lock = await asyncio.to_thread(project._prepare, module, export)
        inner = await self._inner.create_function_async(
            request.to_canonical_json(),
            namespace_path,
            checkout_project=lock,
            git_commit=git_commit,
        )
        return _typed_job(inner, _function_registration_decoder())

    async def create_function_async(
        self,
        definition: FunctionDefinition,
        *,
        secrets: Optional[Sequence[EnvVarSecret]] = None,
        storage_integration: Optional[str] = None,
        storage_integration_scope: Optional[str] = None,
        storage_integration_kms_key_arn: Optional[str] = None,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
        refresh_lock: bool = False,
    ) -> AsyncJob[FunctionVersion]:
        """Submit a scalar Python function for building and registration.

        ``exist_ok=True`` preserves an existing named version and its metadata.
        The default retains the existing version-creation behavior.

        The server-side job builds the OCI image, then registers the completed
        artifact. The returned job has type ``query`` and the SQL query UUID as
        its ID. Waiting on it returns the immutable Function version. See
        [create_function][lancedb.db.DBConnection.create_function] for the
        Storage Integration arguments.
        ``secrets`` is a sequence of
        [EnvVarSecret][lancedb.secrets.EnvVarSecret], each naming a Secret and
        the environment variable its value arrives in. ``namespace_path`` is
        the namespace the Function is registered in; None or an empty list is
        the root. LanceDB Embedded connections raise ``NotImplementedError``.
        ``refresh_lock`` asks the server to resolve a fresh environment lock
        instead of reusing the published version's lock.
        """
        if not isinstance(definition, FunctionDefinition):
            raise TypeError("create_function_async requires a @function definition")
        storage = _function_input_storage_options(
            storage_integration,
            storage_integration_scope,
            storage_integration_kms_key_arn,
        )
        request = (
            definition.bind_secrets(secrets)
            .with_refresh_lock(refresh_lock)
            ._with_input_storage(storage)
        )
        inner = await self._inner.create_function_async(
            request.to_canonical_json(), namespace_path, exist_ok=exist_ok
        )
        return _typed_job(inner, _function_registration_decoder())

    async def get_function(
        self,
        name: str,
        *,
        version: Optional[Union[int, str]] = None,
        namespace_path: Optional[List[str]] = None,
    ) -> FunctionVersion:
        """Open an immutable Function version from the remote catalog.

        ``version`` may be an integer or string. When omitted, the server
        resolves the latest currently visible revision and returns that exact
        immutable version.
        """
        version = _normalize_function_version(version)
        return FunctionVersion.from_json(
            await self._inner.get_function(name, version, namespace_path)
        )

    def list_functions(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> AsyncListing[FunctionVersion]:
        """List every published immutable Function version in a namespace.

        Functions in child namespaces are not included. Results are ordered by
        Function name then version. LanceDB Embedded connections raise
        ``NotImplementedError``.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return AsyncListing(
            self._inner.list_functions(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            ),
            FunctionVersion.from_json,
        )

    async def drop_function(
        self,
        name: str,
        *,
        version: str,
        namespace_path: Optional[List[str]] = None,
    ) -> bool:
        """Drop one published Function revision, preserving its siblings.

        Returns True when the requested revision was removed and False for a
        repeated drop or a missing name. A revision never published under an
        existing name is an error. Only the last visible revision's removal
        releases the name and schedules background object cleanup. When the
        remote server reports a warning, it is emitted as ``UserWarning``
        before this method returns, subject to the standard ``warnings``
        filters. A warnings-as-errors setting can therefore raise after the
        catalog removal; it does not roll back the drop. Older servers that
        omit the warning field remain silent.
        """
        dropped, drop_warnings = await self._drop_function_with_warnings(
            name, version, namespace_path
        )
        for warning in drop_warnings:
            warnings.warn(warning, UserWarning, stacklevel=2)
        return dropped

    async def _drop_function_with_warnings(
        self,
        name: str,
        version: str,
        namespace_path: Optional[List[str]] = None,
    ) -> Tuple[bool, List[str]]:
        return await self._inner._drop_function_with_warnings(
            name, version, namespace_path
        )

    async def drop_function_async(
        self,
        name: str,
        *,
        version: str,
        namespace_path: Optional[List[str]] = None,
    ) -> Tuple[bool, AsyncJob]:
        """Drop one Function revision and return its SQL query job.

        The boolean reports removal of the requested revision from the catalog;
        sibling revisions and their grants remain available. The job has type
        ``query`` and its ID is the SQL query UUID. Repeated waits confirm that
        revision's removal. Only the last visible revision's drop releases the
        name and schedules background object cleanup.
        """
        dropped, job = await self._inner.drop_function_async(
            name, version, namespace_path
        )
        return dropped, AsyncJob(job)

    async def create_storage_integration(
        self,
        name: str,
        storage_prefix: str,
        *,
        aws_role_arn: Optional[str] = None,
        aws_access_key_id_secret: Optional[Union[str, SecretReference]] = None,
        aws_secret_access_key_secret: Optional[Union[str, SecretReference]] = None,
        aws_region: Optional[str] = None,
        storage_provider: Literal["S3", "AZURE", "GCP", "HUGGINGFACE"] = "S3",
        azure_storage_account: Optional[str] = None,
        azure_tenant_id_secret: Optional[Union[str, SecretReference]] = None,
        azure_client_id_secret: Optional[Union[str, SecretReference]] = None,
        azure_client_secret_secret: Optional[Union[str, SecretReference]] = None,
        azure_storage_account_access_key_secret: Optional[
            Union[str, SecretReference]
        ] = None,
        gcp_credentials_json_secret: Optional[Union[str, SecretReference]] = None,
        huggingface_token_secret: Optional[Union[str, SecretReference]] = None,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> StorageIntegrationInfo:
        """Register cloud storage access using database-owned credential Secrets.

        ``namespace_path`` follows Secret naming rules. A SecretReference can name
        another database; a string names a root Secret in this database.
        For Azure, set ``storage_provider="AZURE"``, ``azure_storage_account``,
        and either ``azure_storage_account_access_key_secret`` or the three
        Secret references for tenant ID, client ID and client secret.
        For GCP, set ``storage_provider="GCP"`` and ``gcp_credentials_json_secret``
        to a Secret containing the application credentials JSON file content.
        For Hugging Face, set ``storage_provider="HUGGINGFACE"`` and
        optionally set ``huggingface_token_secret`` to a Secret containing the
        token; omitting it selects anonymous access at the default rate limits.
        Registration returns setup instructions without verifying storage access.

        ``exist_ok=True`` returns the stored configuration unchanged when the
        integration exists, preserving its provider, prefix and credential
        bindings. Existing names are errors by default.
        """
        azure_service_principal = (
            azure_tenant_id_secret,
            azure_client_id_secret,
            azure_client_secret_secret,
        )
        azure_options = azure_service_principal + (
            azure_storage_account_access_key_secret,
        )
        if storage_provider != "HUGGINGFACE" and huggingface_token_secret is not None:
            raise ValueError(
                "Hugging Face options require storage_provider HUGGINGFACE"
            )
        if storage_provider != "GCP" and gcp_credentials_json_secret is not None:
            raise ValueError("GCP credential options require storage_provider GCP")
        if storage_provider == "HUGGINGFACE":
            if any(
                value is not None
                for value in azure_options
                + (
                    azure_storage_account,
                    aws_role_arn,
                    aws_access_key_id_secret,
                    aws_secret_access_key_secret,
                    aws_region,
                    gcp_credentials_json_secret,
                )
            ):
                raise ValueError("Hugging Face cannot contain other cloud options")
        elif storage_provider == "GCP":
            if gcp_credentials_json_secret is None:
                raise ValueError("GCP requires gcp_credentials_json_secret")
            if azure_storage_account is not None or any(
                value is not None
                for value in azure_options
                + (
                    aws_role_arn,
                    aws_access_key_id_secret,
                    aws_secret_access_key_secret,
                    aws_region,
                )
            ):
                raise ValueError("GCP integrations cannot contain AWS or Azure options")
        elif storage_provider == "AZURE":
            if not azure_storage_account:
                raise ValueError("Azure integrations require azure_storage_account")
            valid_credentials = (
                all(value is None for value in azure_service_principal)
                if azure_storage_account_access_key_secret is not None
                else all(value is not None for value in azure_service_principal)
            )
            if not valid_credentials:
                raise ValueError(
                    "Specify either azure_storage_account_access_key_secret or "
                    "all three Azure service principal Secret references"
                )
            if any(
                value is not None
                for value in (
                    aws_role_arn,
                    aws_access_key_id_secret,
                    aws_secret_access_key_secret,
                    aws_region,
                )
            ):
                raise ValueError("Azure integrations cannot contain AWS options")
        elif storage_provider == "S3":
            if azure_storage_account is not None or any(
                value is not None for value in azure_options
            ):
                raise ValueError("S3 integrations cannot contain Azure options")
            role_mode = aws_role_arn is not None
            key_mode = (
                aws_access_key_id_secret is not None
                and aws_secret_access_key_secret is not None
            )
            if role_mode == key_mode or (
                role_mode
                and (
                    aws_access_key_id_secret is not None
                    or aws_secret_access_key_secret is not None
                )
            ):
                raise ValueError(
                    "Specify either aws_role_arn or "
                    "both AWS credential Secret references"
                )

        else:
            raise ValueError("storage_provider must be S3, AZURE, GCP or HUGGINGFACE")

        def reference(value):
            if value is None:
                return None
            if isinstance(value, str):
                value = SecretReference(value)
            if not isinstance(value, SecretReference):
                raise TypeError(
                    "Credential secrets must be names or SecretReference objects"
                )
            return asdict(value)

        request = {
            "storage_provider": storage_provider,
            "storage_prefix": storage_prefix,
            "aws_role_arn": aws_role_arn,
            "aws_region": aws_region,
            "azure_storage_account": azure_storage_account,
            "azure_tenant_id_secret": reference(azure_tenant_id_secret),
            "azure_client_id_secret": reference(azure_client_id_secret),
            "azure_client_secret_secret": reference(azure_client_secret_secret),
            "azure_storage_account_access_key_secret": reference(
                azure_storage_account_access_key_secret
            ),
            "gcp_credentials_json_secret": reference(gcp_credentials_json_secret),
            "huggingface_token_secret": reference(huggingface_token_secret),
            "aws_access_key_id_secret": reference(aws_access_key_id_secret),
            "aws_secret_access_key_secret": reference(aws_secret_access_key_secret),
        }
        if exist_ok:
            request["exist_ok"] = True
        info = await self._inner.create_storage_integration(
            validate_secret_name(name),
            json.dumps(request),
            list(validate_namespace_path(namespace_path)),
        )
        return StorageIntegrationInfo(**json.loads(info))

    async def describe_storage_integration(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> StorageIntegrationInfo:
        """Return configuration and Secret references without credential values."""
        return StorageIntegrationInfo(
            **json.loads(
                await self._inner.describe_storage_integration(
                    validate_secret_name(name),
                    list(validate_namespace_path(namespace_path)),
                )
            )
        )

    def list_storage_integrations(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> AsyncListing[str]:
        """Lazily list one namespace of this database's storage integrations."""
        return AsyncListing(
            self._inner.list_storage_integrations(
                namespace_path=list(validate_namespace_path(namespace_path)),
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    async def drop_storage_integration(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a storage integration with ownership permission."""
        await self._inner.drop_storage_integration(
            validate_secret_name(name), list(validate_namespace_path(namespace_path))
        )

    async def create_secret(
        self,
        name: str,
        value: str,
        *,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> None:
        """Create a named Secret in this database.

        Fails if the name is taken unless ``exist_ok=True``, which leaves the
        existing value unchanged. Use :meth:`alter_secret` to rotate a Secret.
        Nothing reads the value back.

        Examples
        --------
        >>> await db.create_secret(  # doctest: +SKIP
        ...     "api-key", "credential", exist_ok=True
        ... )
        """
        await self._inner.create_secret(
            validate_secret_name(name),
            value,
            list(validate_namespace_path(namespace_path)),
            exist_ok=exist_ok,
        )

    async def alter_secret(
        self, name: str, value: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Replace the credential behind an existing Secret.

        Fails if it does not exist. Bound Functions use the new value from
        their next job, with no new Function version.
        """
        await self._inner.alter_secret(
            validate_secret_name(name),
            value,
            list(validate_namespace_path(namespace_path)),
        )

    def list_secrets(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> AsyncListing[str]:
        """The names of every Secret in this database. Names only.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return AsyncListing(
            self._inner.list_secrets(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    async def drop_secret(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a Secret. Bound Functions fail at their next job."""
        await self._inner.drop_secret(
            validate_secret_name(name), list(validate_namespace_path(namespace_path))
        )

    async def describe_secret(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> SecretInfo:
        """What this database records about a Secret. Never the value."""
        name, created_at_millis, updated_at_millis = await self._inner.describe_secret(
            validate_secret_name(name),
            list(validate_namespace_path(namespace_path)),
        )
        return SecretInfo(
            name=name,
            created_at_millis=created_at_millis,
            updated_at_millis=updated_at_millis,
        )

    async def create_view(
        self,
        name: str,
        query: str,
        *,
        exist_ok: bool = False,
        namespace_path: Optional[List[str]] = None,
    ) -> ViewDescription:
        """Create a view: a named query the database plans on every read.

        See
        [DBConnection.create_view][lancedb.db.DBConnection.create_view].
        """
        return _view_description(
            await self._inner.create_view(
                name, query, list(namespace_path or []), exist_ok=exist_ok
            )
        )

    async def describe_view(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> ViewDescription:
        """What this database records about a view: query and schema."""
        return _view_description(
            await self._inner.describe_view(name, list(namespace_path or []))
        )

    async def drop_view(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a view and wait for catalog removal.

        The tables it reads are untouched. Use :meth:`drop_view_async` to get
        its SQL query job. Completion confirms catalog removal; physical cleanup
        continues in the background.
        """
        await self._inner.drop_view(name, list(namespace_path or []))

    async def drop_view_async(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> AsyncJob[None]:
        """Drop a view and return its SQL query job.

        The job has type ``query`` and its ID is the SQL query UUID. Await
        :meth:`AsyncJob.wait` to confirm catalog removal. Physical cleanup
        continues in the background.
        """
        if namespace_path is None:
            namespace_path = []
        return AsyncJob(
            await self._inner.drop_view_async(name, namespace_path=namespace_path)
        )

    def list_views(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> AsyncListing[str]:
        """The names of the views in one namespace.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return AsyncListing(
            self._inner.list_views(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    async def create_property_graph(
        self,
        name: str,
        nodes: Sequence[NodeTable],
        edges: Sequence[EdgeTable] = (),
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> AsyncPropertyGraph:
        """Create a property graph over tables in its namespace.

        See
        [DBConnection.create_property_graph][lancedb.db.DBConnection.create_property_graph].
        """
        definition = _definition_json(nodes, edges)
        graph = AsyncPropertyGraph(self._inner, name, namespace_path)
        await self._inner.create_property_graph(name, definition, graph.namespace_path)
        return graph

    async def open_property_graph(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> AsyncPropertyGraph:
        """Open the property graph named ``name``, describing it to check that
        it exists.

        See
        [DBConnection.open_property_graph][lancedb.db.DBConnection.open_property_graph].
        """
        graph = AsyncPropertyGraph(self._inner, name, namespace_path)
        await graph.describe()
        return graph

    async def drop_property_graph(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a property graph and wait for its definition to be deleted.

        The tables it reads are untouched.
        """
        await self._inner.drop_property_graph(name, list(namespace_path or []))

    def list_property_graphs(
        self,
        *,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
    ) -> AsyncListing[str]:
        """The names of the property graphs in one namespace.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return AsyncListing(
            self._inner.list_property_graphs(
                namespace_path=namespace_path,
                page_token=page_token,
                page_limit=page_limit,
            )
        )

    def list_jobs(
        self,
        *,
        page_token: Optional[str] = None,
        page_limit: Optional[int] = None,
        table: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
        state: Optional[
            Literal["in_progress", "succeeded", "failed", "canceled", "timed_out"]
        ] = None,
        job_type: Optional[str] = None,
        job_types: Optional[List[str]] = None,
        created_at_gte_millis: Optional[int] = None,
        created_at_lt_millis: Optional[int] = None,
    ) -> AsyncListing[JobInfo]:
        """List server-side jobs, optionally filtered before pagination.

        ``table`` names a table in ``namespace_path`` (the root by default).
        Listings include all branches of the table. A namespace filter requires
        ``table``.
        ``state`` uses registry states such as ``in_progress``, ``succeeded``,
        ``failed``, ``timed_out``, and ``canceled``, rather than the SDK's
        ``running``/``finished`` labels. Set either ``job_type`` or ``job_types``.
        Creation-time bounds are Unix milliseconds, inclusive at
        ``created_at_gte_millis`` and exclusive at ``created_at_lt_millis``.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total.
        Resume a ``page_token`` with the same filters. Requests and errors occur
        during iteration. See [pagination state][lancedb.listing.AsyncListing].

        For example, to inspect up to five jobs without fetching all history::

            jobs = db.list_jobs(table="events", page_limit=5)
            first_five = []
            async for job in jobs:
                first_five.append(job)
                if len(first_five) == 5:
                    break
        """
        return AsyncListing(
            self._inner.list_jobs(
                page_token=page_token,
                page_limit=page_limit,
                table=table,
                namespace_path=namespace_path,
                state=state,
                job_type=job_type,
                job_types=job_types,
                created_at_gte_millis=created_at_gte_millis,
                created_at_lt_millis=created_at_lt_millis,
            )
        )

    async def cancel_job(self, job_id: str) -> bool:
        """Request cancellation of a server-side job by id.

        Returns True if the server accepted the cancellation, False if no
        such job exists. Cancelling an already-terminal job is a no-op
        success.
        """
        return await self._inner.cancel_job(job_id)

    async def pause_job(self, job_id: str) -> str:
        """Pause a server-side job by id.

        The job's workers drain and it stays parked until resumed. Returns
        "pausing", "already_paused", or "committing" -- a job finalizing its
        results cannot be parked; retry shortly.
        """
        return await self._inner.pause_job(job_id)

    async def resume_job(self, job_id: str) -> str:
        """Resume a paused server-side job by id.

        Its workers pick their work back up from checkpoints. Returns
        "resumed", "still_pausing" -- retry shortly -- or "not_paused".
        """
        return await self._inner.resume_job(job_id)

    async def execute_query(
        self,
        query: str,
        *,
        default_namespace_path: Optional[List[str]] = None,
        parameters: Optional[QueryParameters] = None,
        timeout: Optional[timedelta] = None,
        read_timeout: Optional[timedelta] = None,
        cancel_on_drop: bool = False,
    ) -> AsyncRecordBatchReader:
        """Execute SQL and return an asynchronous Arrow reader.

        This submits through :meth:`execute_query_async` and waits until the
        initial result stream is readable. It does not wait for the full query
        to finish. A statement that ran as a server-side SQL job exposes the
        durable Job Registry id in the reader schema metadata under
        ``x-lancedb-sql-job-id``. Use :meth:`execute_query_async` when the
        query handle itself is needed.
        """
        submitted = await self.execute_query_async(
            query,
            default_namespace_path=default_namespace_path,
            parameters=parameters,
            timeout=timeout,
            read_timeout=read_timeout,
            cancel_on_drop=cancel_on_drop,
        )
        return await submitted.reader()

    async def execute_query_async(
        self,
        query: str,
        *,
        default_namespace_path: Optional[List[str]] = None,
        parameters: Optional[QueryParameters] = None,
        timeout: Optional[timedelta] = None,
        read_timeout: Optional[timedelta] = None,
        cancel_on_drop: bool = False,
    ) -> AsyncSqlQuery:
        """Start executing SQL and return its query handle.

        The database from ``connect_async`` is used for unqualified database
        references. The namespace defaults to ``["public"]``. ``parameters``
        binds values to ``$1`` / ``$name`` placeholders; see
        [DBConnection.execute_query_async][lancedb.db.DBConnection.execute_query_async].
        ``timeout`` covers submission through result consumption, including
        time before opening a reader. ``read_timeout`` limits each server read.
        ``cancel_on_drop=True`` also attempts to cancel deferred Flight execution
        when its unread handle or reader is dropped. See the synchronous method
        above for cancellation and durable-job behavior.
        LanceDB Embedded connections raise ``NotImplementedError``.
        """
        return AsyncSqlQuery(
            await self._inner.execute_query_async(
                query,
                default_namespace_path=default_namespace_path,
                parameters=to_parameter_batch(parameters),
                timeout=timeout,
                read_timeout=read_timeout,
                cancel_on_drop=cancel_on_drop,
            )
        )

    async def describe_query(self, query_id: Union[UUID, str]) -> QueryDescription:
        """Describe a submitted SQL query by its UUID or string ID.

        For a handle with ``job_type == "query"``, pass its ``id`` on the
        connection that submitted it. Registry job IDs are not query IDs.
        """
        if isinstance(query_id, str):
            query_id = UUID(query_id)
        return await self._inner.describe_query(query_id)

    async def namespace_client(self) -> LanceNamespace:
        """Get the equivalent namespace client for this connection.

        For native storage connections, this returns a DirectoryNamespace
        pointing to the same root with the same storage options.

        For namespace connections, this returns the backing namespace client.

        For LanceDB Enterprise connections, this returns a RestNamespace
        with the same URI and authentication headers.

        Returns
        -------
        LanceNamespace
            The namespace client for this connection.
        """
        from lance_namespace import connect as namespace_connect

        config = await self._inner.namespace_client_config()
        return namespace_connect(config["impl"], config["properties"])

    @deprecation.deprecated(
        deprecated_in="0.15.1",
        removed_in="0.17",
        current_version=__version__,
        details="Use drop_all_tables() instead",
    )
    async def drop_database(self):
        """
        Drop database
        This is the same thing as dropping all the tables
        """
        await self._inner.drop_all_tables()

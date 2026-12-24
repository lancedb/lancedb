# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from __future__ import annotations

from lancedb.server_info import ServerInfo

from dataclasses import replace
from datetime import timedelta
import json
from concurrent.futures import ThreadPoolExecutor
import sys
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    List,
    Literal,
    Optional,
    Sequence,
    Tuple,
    Union,
)
from urllib.parse import urlparse
from uuid import UUID
import warnings

if sys.version_info >= (3, 12):
    from typing import override
else:
    from overrides import override

# Remove this import to fix circular dependency
# from lancedb import connect_async
from lancedb.remote import ClientConfig, RetryConfig, TimeoutConfig, TlsConfig
import pyarrow as pa

from ..common import DATA
from .._function_checkout import CheckoutProject
from lancedb.listing import Listing, NamespaceListing, TableListing
from ..db import (
    DBConnection,
    LOOP,
    _function_input_storage_options,
    _normalize_function_version,
)
from ..functions import FunctionVersion, FunctionDefinition
from ..graph import EdgeTable, NodeTable, PropertyGraph
from ..job import AsyncJob, Job
from ..sql import Query as SqlQuery
from ..sql import QueryDescription, QueryParameters
from ..materialized_view import MaterializedView, MaterializedViewSource, SelectArg
from ..secrets import EnvVarSecret, SecretInfo
from ..storage_integration import SecretReference, StorageIntegrationInfo
from ..view import ViewDescription

if TYPE_CHECKING:
    from lance_namespace import (
        LanceNamespace,
        CreateNamespaceResponse,
        DescribeNamespaceResponse,
        DropNamespaceResponse,
    )

    from .._lancedb import GpuClass, JobInfo, Session
from ..embeddings import EmbeddingFunctionConfig
from ..pydantic import LanceModel
from ..table import Table
from ..util import validate_table_name
from ..resources import _resource_options


def _duration_seconds(value: Optional[timedelta]) -> Optional[float]:
    return value.total_seconds() if value is not None else None


def _timeout_config_to_dict(
    config: Optional[TimeoutConfig],
) -> Optional[dict[str, Any]]:
    if config is None:
        return None
    return {
        "timeout": _duration_seconds(config.timeout),
        "connect_timeout": _duration_seconds(config.connect_timeout),
        "read_timeout": _duration_seconds(config.read_timeout),
        "pool_idle_timeout": _duration_seconds(config.pool_idle_timeout),
    }


def _retry_config_to_dict(config: RetryConfig) -> dict[str, Any]:
    return {
        "retries": config.retries,
        "connect_retries": config.connect_retries,
        "read_retries": config.read_retries,
        "backoff_factor": config.backoff_factor,
        "backoff_jitter": config.backoff_jitter,
        "statuses": config.statuses,
    }


def _tls_config_to_dict(config: Optional[TlsConfig]) -> Optional[dict[str, Any]]:
    if config is None:
        return None
    return {
        "cert_file": config.cert_file,
        "key_file": config.key_file,
        "ssl_ca_cert": config.ssl_ca_cert,
        "assert_hostname": config.assert_hostname,
    }


def _client_config_to_dict(config: ClientConfig) -> dict[str, Any]:
    if config.header_provider is not None:
        raise ValueError(
            "Cannot serialize a LanceDB Enterprise connection with a header_provider. "
            "Use static api_key/extra_headers or provide a worker-side "
            "connection factory instead."
        )
    return {
        "user_agent": config.user_agent,
        "retry_config": _retry_config_to_dict(config.retry_config),
        "timeout_config": _timeout_config_to_dict(config.timeout_config),
        "blob_request_concurrency": config.blob_request_concurrency,
        "extra_headers": config.extra_headers,
        "id_delimiter": config.id_delimiter,
        "tls_config": _tls_config_to_dict(config.tls_config),
        "header_provider": None,
        "user_id": config.user_id,
    }


class RemoteDBConnection(DBConnection):
    """A connection to a LanceDB Enterprise database."""

    def __init__(
        self,
        db_url: str,
        api_key: str,
        region: str,
        host_override: Optional[str] = None,
        request_thread_pool: Optional[ThreadPoolExecutor] = None,
        client_config: Union[ClientConfig, Dict[str, Any], None] = None,
        connection_timeout: Optional[float] = None,
        read_timeout: Optional[float] = None,
        storage_options: Optional[Dict[str, str]] = None,
        read_consistency_interval: Optional[timedelta] = None,
        sql_host_override: Optional[str] = None,
    ):
        """Connect to a LanceDB Enterprise database."""
        if isinstance(client_config, dict):
            client_config = ClientConfig(**client_config)
        elif client_config is None:
            client_config = ClientConfig()

        # These are legacy options from the old Python-based client. We keep them
        # here for backwards compatibility, but will remove them in a future release.
        if request_thread_pool is not None:
            warnings.warn(
                "request_thread_pool is no longer used and will be removed in "
                "a future release.",
                DeprecationWarning,
                stacklevel=2,
            )

        if connection_timeout is not None or read_timeout is not None:
            timeout_config = (
                replace(client_config.timeout_config)
                if client_config.timeout_config is not None
                else TimeoutConfig()
            )
            client_config = replace(client_config, timeout_config=timeout_config)

        if connection_timeout is not None:
            warnings.warn(
                "connection_timeout is deprecated and will be removed in a future "
                "release. Please use client_config.timeout_config.connect_timeout "
                "instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            client_config.timeout_config.connect_timeout = timedelta(
                seconds=connection_timeout
            )

        if read_timeout is not None:
            warnings.warn(
                "read_timeout is deprecated and will be removed in a future release. "
                "Please use client_config.timeout_config.read_timeout instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            client_config.timeout_config.read_timeout = timedelta(seconds=read_timeout)

        parsed = urlparse(db_url)
        if parsed.scheme != "db":
            raise ValueError(f"Invalid scheme: {parsed.scheme}, only accepts db://")
        self.db_url = db_url
        self.api_key = api_key
        self.region = region
        self.host_override = host_override
        self.sql_host_override = sql_host_override
        self.storage_options = storage_options
        self._read_consistency_interval = read_consistency_interval
        self.db_name = parsed.netloc

        self.client_config = client_config

        # Import connect_async here to avoid circular import
        from lancedb import connect_async

        self._conn = LOOP.run(
            connect_async(
                db_url,
                api_key=api_key,
                region=region,
                host_override=host_override,
                sql_host_override=sql_host_override,
                client_config=client_config,
                storage_options=storage_options,
                read_consistency_interval=read_consistency_interval,
            )
        )

    @classmethod
    def _from_catalog(
        cls,
        inner,
        name,
        endpoint,
        api_key,
        client_config,
        oauth_config,
        sql_host_override,
        storage_options,
        read_consistency_interval: Optional[timedelta] = None,
    ):
        config = (
            ClientConfig(**client_config)
            if isinstance(client_config, dict)
            else (client_config or ClientConfig())
        )
        headers = {
            key: value
            for key, value in (config.extra_headers or {}).items()
            if key.lower() not in ("x-lancedb-database", "x-lancedb-database-prefix")
        }
        headers["x-lancedb-database"] = name
        result = cls.__new__(cls)
        result.db_url = inner.uri
        result.db_name = name
        result.api_key = api_key or ""
        result.region = "us-east-1"
        result.host_override = endpoint
        result.sql_host_override = sql_host_override
        result.storage_options = storage_options
        result._read_consistency_interval = read_consistency_interval
        result.client_config = replace(config, extra_headers=headers)
        result._catalog_oauth = oauth_config is not None
        result._conn = inner
        return result

    def __repr__(self) -> str:
        return f"RemoteConnect(name={self.db_name})"

    @property
    @override
    def uri(self) -> str:
        return self._conn.uri

    @property
    def session(self) -> Optional["Session"]:
        """LanceDB Enterprise connections do not expose a local cache session."""
        raise NotImplementedError(
            "session is not supported by LanceDB Enterprise connections"
        )

    @property
    def read_consistency_interval(self) -> Optional[timedelta]:
        """LanceDB Enterprise connections do not expose a read consistency interval."""
        raise NotImplementedError(
            "read_consistency_interval is not supported by LanceDB Enterprise "
            "connections"
        )

    @override
    def serialize(self) -> str:
        if getattr(self, "_catalog_oauth", False):
            raise ValueError(
                "Cannot serialize a catalog connection using OAuth; "
                "provide a worker-side connection factory"
            )
        payload = {
            "connection_type": "remote",
            "db_url": self.db_url,
            "api_key": self.api_key,
            "region": self.region,
            "host_override": self.host_override,
            "sql_host_override": self.sql_host_override,
            "client_config": _client_config_to_dict(self.client_config),
            "storage_options": self.storage_options,
        }
        if self._read_consistency_interval is not None:
            payload["read_consistency_interval_seconds"] = (
                self._read_consistency_interval.total_seconds()
            )
        return json.dumps(payload)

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
        return LOOP.run(
            self._conn.create_namespace(
                namespace_path=namespace_path, mode=mode, properties=properties
            )
        )

    @override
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
        return LOOP.run(
            self._conn.drop_namespace(
                namespace_path=namespace_path, mode=mode, behavior=behavior
            )
        )

    @override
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
        return LOOP.run(self._conn.describe_namespace(namespace_path=namespace_path))

    @override
    def namespace_exists(self, namespace_id: List[str]) -> bool:
        """Check if a namespace exists.

        ``namespace_id`` contains the namespace segments; an empty list represents
        root. Returns False only if the namespace is not found. Other errors,
        including permission errors, are propagated.

        Examples
        --------
        >>> def check_namespace(conn):
        ...     return conn.namespace_exists(["analytics"])
        """
        return LOOP.run(self._conn.namespace_exists(namespace_id))

    @override
    def table_exists(self, table_id: List[str]) -> bool:
        """Check if a table exists.

        ``table_id`` contains the namespace segments followed by the table name.
        Returns False only if the table is not found. Other errors, including
        permission errors, are propagated.

        Examples
        --------
        >>> def check_table(conn):
        ...     return conn.table_exists(["analytics", "events"])
        """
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
        """List the names of all tables in the database.

        .. deprecated::
            Iterate over :meth:`list_tables` to get all names, or use
            :meth:`table_exists` to check for a particular table. The listing's
            ``tables`` attribute contains only one page.

        Parameters
        ----------
        namespace_path: List[str], default []
            The namespace to list tables in.
            Empty list represents root namespace.
        page_token: str
            The last token to start the new page.
        limit: int, optional
            The maximum number of tables to return. None returns all tables;
            zero returns an empty list.

        Returns
        -------
        An iterator of table names.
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
        from .table import RemoteTable

        if namespace_path is None:
            namespace_path = []
        table = LOOP.run(
            self._conn.open_table(
                name,
                namespace_path=namespace_path,
                storage_options=storage_options,
                index_cache_size=index_cache_size,
                base_store_params=base_store_params,
                allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            )
        )
        tbl = RemoteTable(
            table,
            self.db_name,
            connection_state=self.serialize,
            namespace_path=namespace_path,
        )
        if branch is not None:
            tbl = tbl.branches.checkout(branch, version)
        elif version is not None:
            tbl.checkout(version)
        return tbl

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
    ) -> Table:
        """Clone a table from a source table.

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
            On LanceDB Enterprise, support depends on the deployment catalog.
        exist_ok: bool, default False
            Return the existing target unchanged instead of cloning over it.

        Returns
        -------
        A RemoteTable object representing the cloned table.
        """
        from .table import RemoteTable

        if target_namespace_path is None:
            target_namespace_path = []
        table = LOOP.run(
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
        return RemoteTable(
            table,
            self.db_name,
            connection_state=self.serialize,
            namespace_path=target_namespace_path,
        )

    @override
    def create_table(
        self,
        name: str,
        data: DATA = None,
        schema: Optional[Union[pa.Schema, LanceModel]] = None,
        mode: Optional[str] = None,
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
        namespace_path: List[str], optional
            The namespace to create the table in.
            None or empty list represents root namespace.
        data: The data to initialize the table, *optional*
            User must provide at least one of `data` or `schema`.
            Acceptable types are:

            - dict or list-of-dict

            - pandas.DataFrame

            - pyarrow.Table or pyarrow.RecordBatch
        schema: The schema of the table, *optional*
            Acceptable types are:

            - pyarrow.Schema

            - [LanceModel][lancedb.pydantic.LanceModel]
        mode: str, default "create"
            The mode to use when creating the table.
            Can be either "create", "overwrite", or "exist_ok".
        exist_ok: bool, default False
            If exist_ok is True, and mode is None or "create", mode will be changed
            to "exist_ok".
        on_bad_vectors: str, default "error"
            What to do if any of the vectors are not the same size or contains NaNs.
            One of "error", "drop", "fill".
        fill_value: float
            The value to use when filling vectors. Only used if on_bad_vectors="fill".
        embedding_functions: list of EmbeddingFunctionConfig, optional
            The embedding functions to store in the table schema and use to
            generate vectors when creating the table or adding data.
        storage_options: dict, optional
            Not supported in LanceDB Enterprise. Raises NotImplementedError.
        data_storage_version: str, optional
            Not supported in LanceDB Enterprise. Raises NotImplementedError.
        enable_v2_manifest_paths: bool, optional
            Not supported in LanceDB Enterprise. Raises NotImplementedError.
        initial_bases: list, optional
            Not supported in LanceDB Enterprise. Raises NotImplementedError.
        allow_external_blob_outside_bases: bool, default False
            Not supported in LanceDB Enterprise. Raises NotImplementedError.
        edition: str, optional
            The edition of the new table, such as `"15"`. An edition is a named set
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
        >>> db = lancedb.connect("db://...", api_key="...", # doctest: +SKIP
        ...                      region="...")              # doctest: +SKIP
        >>> data = [{"vector": [1.1, 1.2], "lat": 45.5, "long": -122.7},
        ...         {"vector": [0.2, 1.8], "lat": 40.1, "long":  -74.1}]
        >>> db.create_table("my_table", data) # doctest: +SKIP
        LanceTable(my_table)

        You can also pass a pandas DataFrame:

        >>> import pandas as pd
        >>> data = pd.DataFrame({
        ...    "vector": [[1.1, 1.2], [0.2, 1.8]],
        ...    "lat": [45.5, 40.1],
        ...    "long": [-122.7, -74.1]
        ... })
        >>> db.create_table("table2", data) # doctest: +SKIP
        LanceTable(table2)

        >>> custom_schema = pa.schema([
        ...   pa.field("vector", pa.list_(pa.float32(), 2)),
        ...   pa.field("lat", pa.float32()),
        ...   pa.field("long", pa.float32())
        ... ])
        >>> db.create_table("table3", data, schema = custom_schema) # doctest: +SKIP
        LanceTable(table3)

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
        >>> db.create_table("table4", make_batches(), schema=schema) # doctest: +SKIP
        LanceTable(table4)

        """
        for option, value in (
            ("data_storage_version", data_storage_version),
            ("enable_v2_manifest_paths", enable_v2_manifest_paths),
        ):
            if value is not None:
                raise NotImplementedError(
                    f"{option} is not supported for table creation in "
                    "LanceDB Enterprise"
                )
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
        if exist_ok:
            if mode == "create":
                mode = "exist_ok"
            elif not mode:
                mode = "exist_ok"
        if namespace_path is None:
            namespace_path = []
        validate_table_name(name)

        from .table import RemoteTable

        table = LOOP.run(
            self._conn.create_table(
                name,
                data,
                namespace_path=namespace_path,
                mode=mode,
                schema=schema,
                on_bad_vectors=on_bad_vectors,
                fill_value=fill_value,
                embedding_functions=embedding_functions,
                storage_options=storage_options,
                edition=edition,
                features=features,
            )
        )
        return RemoteTable(
            table,
            self.db_name,
            connection_state=self.serialize,
            namespace_path=namespace_path,
        )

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
        _resource_options(
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        from .table import RemoteTable

        view = LOOP.run(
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
        return MaterializedView(
            RemoteTable(
                view.table,
                self.db_name,
                connection_state=self.serialize,
                namespace_path=[],
            )
        )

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
        view = MaterializedView(self.open_table(name))
        view.definition
        return view

    @override
    def list_materialized_views(
        self, *, page_token: Optional[str] = None, page_limit: Optional[int] = None
    ) -> Listing[str]:
        """List materialized views.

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

    @override
    def drop_table(self, name: str, namespace_path: Optional[List[str]] = None):
        """Drop a table from the database.

        Parameters
        ----------
        name: str
            The name of the table.
        namespace_path: List[str], optional
            The namespace to drop the table from.
            None or empty list represents root namespace.
        """
        if namespace_path is None:
            namespace_path = []
        LOOP.run(self._conn.drop_table(name, namespace_path=namespace_path))

    @override
    def drop_table_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> Job:
        """Start dropping a table and return its cleanup job."""
        if namespace_path is None:
            namespace_path = []
        job = LOOP.run(self._conn.drop_table_async(name, namespace_path=namespace_path))
        return Job(job if isinstance(job, AsyncJob) else AsyncJob(job))

    @override
    def drop_all_tables(self, namespace_path: Optional[List[str]] = None):
        """Drop all tables from the database.

        Lists the tables in the selected namespace and drops them one at a time.
        """
        LOOP.run(self._conn.drop_all_tables(namespace_path=namespace_path))

    @override
    def drop_database(self):
        """Deprecated alias for ``drop_all_tables()``."""
        LOOP.run(self._conn.drop_database())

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
    def server_info(self) -> ServerInfo:
        """Read the responding server's build information. See
        [DBConnection.server_info][lancedb.db.DBConnection.server_info].
        """
        return LOOP.run(self._conn.server_info())

    @override
    def list_gpu_classes(self) -> List[GpuClass]:
        """List configured Function GPU classes. See
        [DBConnection.list_gpu_classes][lancedb.db.DBConnection.list_gpu_classes].
        """
        return LOOP.run(self._conn.list_gpu_classes())

    @override
    def create_function_from_checkout_async(
        self,
        project: CheckoutProject,
        module: str,
        export: str,
        *,
        git_commit: Optional[str] = None,
        namespace_path: Optional[List[str]] = None,
    ) -> Job[FunctionVersion]:
        job = LOOP.run(
            self._conn.create_function_from_checkout_async(
                project,
                module,
                export,
                git_commit=git_commit,
                namespace_path=namespace_path,
            )
        )
        return Job(job)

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
        dropped, drop_warnings = LOOP.run(
            self._conn._drop_function_with_warnings(
                name, version=version, namespace_path=namespace_path
            )
        )
        for warning in drop_warnings:
            warnings.warn(warning, UserWarning, stacklevel=2)
        return dropped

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
    def describe_secret(
        self, name: str, *, namespace_path: Optional[List[str]] = None
    ) -> SecretInfo:
        return LOOP.run(self._conn.describe_secret(name, namespace_path=namespace_path))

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
    ) -> Job[None]:
        job = LOOP.run(self._conn.drop_view_async(name, namespace_path=namespace_path))
        return Job(job)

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
        """Start executing SQL through this LanceDB Enterprise connection.

        Unqualified tables use this connection's database and the
        ``["public"]`` namespace by default. Fully qualified table names may
        reference other databases available to the same deployment.
        ``parameters`` binds values to ``$1`` / ``$name`` placeholders; see
        [DBConnection.execute_query_async][lancedb.db.DBConnection.execute_query_async].
        """
        return SqlQuery(
            LOOP.run(
                self._conn.execute_query_async(
                    query,
                    default_namespace_path=default_namespace_path,
                    parameters=parameters,
                    timeout=timeout,
                    read_timeout=read_timeout,
                    cancel_on_drop=cancel_on_drop,
                )
            )
        )

    @override
    def describe_query(self, query_id: Union[UUID, str]) -> QueryDescription:
        """Describe a submitted SQL query by its connection-scoped id."""
        return LOOP.run(
            self._conn.describe_query(
                query_id,
            )
        )

    @override
    def namespace_client(self) -> LanceNamespace:
        """Get the equivalent namespace client for this connection.

        Returns a RestNamespace with the same URI and authentication headers.

        Returns
        -------
        LanceNamespace
            The namespace client for this connection.
        """
        return LOOP.run(self._conn.namespace_client())

    @override
    def is_open(self) -> bool:
        return self._conn.is_open()

    @override
    def close(self) -> None:
        self._conn.close()

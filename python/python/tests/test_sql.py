# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import socket
import threading
from datetime import datetime, timedelta
from uuid import UUID

import numpy as np
import pytest
import pyarrow as pa

import lancedb
from lancedb import _lancedb
from lancedb.arrow import AsyncRecordBatchReader
from lancedb.db import AsyncConnection
from lancedb.remote.db import RemoteDBConnection
from lancedb.namespace import AsyncLanceNamespaceDBConnection
from lancedb.sql import AsyncQuery, Query, to_parameter_batch

NIL_QUERY_ID = UUID(int=0)


class FakeNativeQuery:
    id = UUID("0198f1b2-c3d4-7e5f-8123-456789abcdef")
    job_id = None

    async def reader(self):
        return pa.table({"value": [1, 2]})


class FakeNativeConnection:
    def __init__(self):
        self.parameters = []
        self.options = []

    async def execute_query_async(
        self,
        query,
        *,
        default_namespace_path=None,
        parameters=None,
        timeout=None,
        read_timeout=None,
        cancel_on_drop=False,
    ):
        self.parameters.append(parameters)
        self.options.append((timeout, read_timeout, cancel_on_drop))
        return FakeNativeQuery()


class FakeAsyncConnection:
    async def execute_query_async(
        self,
        query,
        *,
        default_namespace_path=None,
        parameters=None,
        timeout=None,
        read_timeout=None,
        cancel_on_drop=False,
    ):
        return AsyncQuery(FakeNativeQuery())


def remote_connection(sql_host_override=None):
    return lancedb.connect(
        "db://analytics",
        api_key="test-key",
        host_override="http://localhost:10024",
        sql_host_override=sql_host_override,
    )


def test_sql_is_connection_scoped():
    assert hasattr(lancedb, "sql")
    assert not callable(lancedb.sql)
    assert not hasattr(_lancedb, "sql")
    assert not hasattr(remote_connection(), "sql")
    assert hasattr(remote_connection(), "execute_query")
    assert hasattr(remote_connection(), "execute_query_async")
    assert hasattr(remote_connection(), "describe_query")


def test_query_id_is_uuid():
    query = AsyncQuery(FakeNativeQuery())
    assert isinstance(query.id, UUID)
    assert Query(query).id == query.id


def test_query_job_id_is_optional_and_separate_from_query_id():
    native = FakeNativeQuery()
    native.job_id = "j1-durable"
    query = AsyncQuery(native)
    assert query.id != query.job_id
    assert query.job_id == "j1-durable"
    assert Query(query).job_id == "j1-durable"


def test_connection_serializes_sql_host_override():
    endpoint = "grpc+tls://sql.example.com:10026"
    restored = lancedb.deserialize_conn(
        remote_connection(sql_host_override=endpoint).serialize()
    )
    assert restored.sql_host_override == endpoint


@pytest.mark.asyncio
async def test_async_sql_reader_is_record_batch_stream():
    reader = await AsyncQuery(FakeNativeQuery()).reader()
    assert isinstance(reader, AsyncRecordBatchReader)
    assert (await reader.read_all())[0].column(0).to_pylist() == [1, 2]


def test_sync_sql_reader_is_record_batch_reader():
    reader = Query(AsyncQuery(FakeNativeQuery())).reader()
    assert isinstance(reader, pa.RecordBatchReader)
    assert reader.read_all().column(0).to_pylist() == [1, 2]


def test_execute_query_returns_blocking_reader():
    connection = RemoteDBConnection.__new__(RemoteDBConnection)
    connection._conn = FakeAsyncConnection()
    reader = connection.execute_query("SELECT 1")
    assert isinstance(reader, pa.RecordBatchReader)
    assert reader.read_all().column(0).to_pylist() == [1, 2]


@pytest.mark.asyncio
async def test_async_execute_query_returns_async_reader():
    connection = AsyncConnection(FakeNativeConnection())
    reader = await connection.execute_query("SELECT 1")
    assert isinstance(reader, AsyncRecordBatchReader)
    assert (await reader.read_all())[0].column(0).to_pylist() == [1, 2]


def test_local_connection_rejects_sql(tmp_path):
    connection = lancedb.connect(tmp_path)
    with pytest.raises(NotImplementedError, match="SQL"):
        connection.execute_query("SELECT 1")
    with pytest.raises(NotImplementedError, match="SQL"):
        connection.execute_query_async("SELECT 1")
    with pytest.raises(NotImplementedError, match="SQL"):
        connection.describe_query(NIL_QUERY_ID)


@pytest.mark.asyncio
async def test_local_async_connection_rejects_sql(tmp_path):
    connection = await lancedb.connect_async(tmp_path)
    with pytest.raises(NotImplementedError, match="SQL"):
        await connection.execute_query("SELECT 1")
    with pytest.raises(NotImplementedError, match="SQL"):
        await connection.execute_query_async("SELECT 1")
    with pytest.raises(NotImplementedError, match="SQL"):
        await connection.describe_query(NIL_QUERY_ID)


@pytest.mark.asyncio
async def test_async_namespace_connection_rejects_sql(tmp_path):
    connection = lancedb.connect_namespace_async("dir", {"root": str(tmp_path)})
    with pytest.raises(NotImplementedError, match="SQL"):
        await connection.execute_query("SELECT 1")
    with pytest.raises(NotImplementedError, match="SQL"):
        await connection.execute_query_async("SELECT 1")
    with pytest.raises(NotImplementedError, match="SQL"):
        await connection.describe_query(NIL_QUERY_ID)


@pytest.mark.asyncio
@pytest.mark.parametrize("identity", [NIL_QUERY_ID, str(NIL_QUERY_ID)])
async def test_describe_query_accepts_uuid_and_job_id_string(identity):
    calls = []

    class NativeConnection:
        async def describe_query(self, query_id):
            calls.append(query_id)

    connection = AsyncConnection(NativeConnection())
    await connection.describe_query(identity)
    assert calls == [NIL_QUERY_ID]


def test_describe_query_rejects_registry_job_id():
    with pytest.raises(ValueError, match="UUID"):
        remote_connection().describe_query("registry-job-id")


@pytest.mark.parametrize(
    "default_namespace_path",
    ["public", ("public",), [1]],
)
def test_execute_query_async_requires_namespace_path_list(default_namespace_path):
    with pytest.raises(ValueError, match="default_namespace_path"):
        remote_connection().execute_query_async(
            "SELECT 1", default_namespace_path=default_namespace_path
        )


def test_execute_query_async_rejects_invalid_endpoint():
    connection = remote_connection(sql_host_override="invalid://localhost")
    with pytest.raises(ValueError, match="sql_host_override"):
        connection.execute_query_async("SELECT 1")


@pytest.mark.parametrize(
    "default_namespace_path",
    [[""], ["café"], ["pub\tlic"], ["events$raw"]],
)
def test_execute_query_async_rejects_invalid_namespace_components(
    default_namespace_path,
):
    with pytest.raises(ValueError, match="default_namespace_path"):
        remote_connection().execute_query_async(
            "SELECT 1", default_namespace_path=default_namespace_path
        )


def test_positional_parameters_keep_their_types():
    vector = np.array([0.1, 0.2, 0.3], dtype=np.float32)
    dictionary_type = pa.dictionary(pa.int8(), pa.string())
    dictionary_value = pa.array(["a"], type=dictionary_type)[0]
    batch = to_parameter_batch(
        [
            42,
            1.5,
            "a",
            np.float32(0.25),
            vector,
            pa.scalar(7, pa.int16()),
            dictionary_value,
        ]
    )
    assert batch.num_rows == 1
    assert batch.schema.names == ["1", "2", "3", "4", "5", "6", "7"]
    assert batch.schema.types == [
        pa.int64(),
        pa.float64(),
        pa.string(),
        pa.float32(),
        pa.list_(pa.float32(), 3),
        pa.int16(),
        dictionary_type,
    ]
    assert batch.column(6)[0].equals(dictionary_value)
    sent = batch.column(4).flatten().to_numpy()
    assert sent.dtype == np.float32
    assert sent.tobytes() == vector.tobytes()


def test_non_native_numpy_parameters():
    vector = np.ma.array(
        [1.5, 2.5], mask=[False, True], dtype=np.dtype("f4").newbyteorder("S")
    )
    count = np.array(7, dtype=np.dtype("i4").newbyteorder("S"))
    batch = to_parameter_batch({"v": vector, "k": count})

    assert batch.schema.types == [pa.list_(pa.float32(), 2), pa.int32()]
    assert batch.to_pylist() == [{"v": [1.5, None], "k": 7}]


@pytest.mark.parametrize("kind", ["datetime64", "timedelta64"])
def test_numpy_time_unit_multiplier_parameters(kind):
    values = np.array([2, "NaT"], dtype=f"{kind}[3ms]")
    batch = to_parameter_batch(
        [values[0], values[:1].reshape(()), values, [values[0], values[1]]]
    )

    plain = values.astype(f"{kind}[ms]")
    expected = pa.array(plain[:1])
    assert batch.column(0) == expected
    assert batch.column(1) == expected
    assert batch.column(2) == pa.FixedSizeListArray.from_arrays(pa.array(plain), 2)
    assert batch.column(3).to_pylist() == [pa.array(plain).to_pylist()]
    assert expected[0].value == 6


def test_numpy_time_unit_multiplier_parameter_overflow():
    with pytest.raises(OverflowError, match="out of range"):
        to_parameter_batch({"t": np.timedelta64(2**62, "3ms")})

    # A masked value is sent as null, however large it is.
    cells = np.empty(2, dtype=object)
    cells[:] = [np.timedelta64(2**62, "3ms"), np.timedelta64(2, "3ms")]
    batch = to_parameter_batch({"t": np.ma.array(cells, mask=[True, False])})
    assert batch.to_pylist() == [{"t": [None, timedelta(milliseconds=6)]}]


def test_pandas_parameters_keep_nanoseconds():
    pd = pytest.importorskip("pandas")
    when = pd.Timestamp(123456789, unit="ns")
    batch = to_parameter_batch(
        [
            when,
            when.tz_localize("UTC").tz_convert("Asia/Manila"),
            pd.Timedelta(123456789, unit="ns"),
        ]
    )

    assert batch.schema.types == [
        pa.timestamp("ns"),
        pa.timestamp("ns", tz="Asia/Manila"),
        pa.duration("ns"),
    ]
    assert [column[0].value for column in batch.columns] == [123456789] * 3

    nested = to_parameter_batch(
        [[when], {"at": when, "n": 1}, np.array([when, None], dtype=object)]
    )
    assert nested.schema.types == [
        pa.list_(pa.timestamp("ns")),
        pa.struct([("at", pa.timestamp("ns")), ("n", pa.int64())]),
        pa.list_(pa.timestamp("ns"), 2),
    ]
    assert nested.column(0)[0][0].value == 123456789
    assert nested.column(1)[0]["at"].value == 123456789
    assert nested.column(2)[0][0].value == 123456789

    # Only the times that hold pandas nanoseconds get nanosecond types.
    far = datetime(3000, 1, 1)
    zoned = when.tz_localize("UTC").tz_convert("Asia/Manila")
    cells = np.ma.array(np.array([zoned, zoned], dtype=object), mask=[False, True])
    mixed = to_parameter_batch(
        [{"at": when, "far": far}, [{"d": pd.Timedelta(5, unit="ns")}], cells]
    )
    assert mixed.schema.types == [
        pa.struct([("at", pa.timestamp("ns")), ("far", pa.timestamp("us"))]),
        pa.list_(pa.struct([("d", pa.duration("ns"))])),
        pa.list_(pa.timestamp("ns", tz="Asia/Manila"), 2),
    ]
    assert mixed.column(0)[0]["far"].as_py() == far
    assert mixed.column(1)[0][0]["d"].value == 5
    assert mixed.column(2)[0].values.to_pylist() == [zoned, None]

    keyed = to_parameter_batch(
        [
            {b"at": when},
            [{"at": when}, {"other": far}],
            np.array(when, dtype=object),
            {when},
        ]
    )
    assert keyed.schema.types == [
        pa.struct([("at", pa.timestamp("ns"))]),
        pa.list_(
            pa.struct([("at", pa.timestamp("ns")), ("other", pa.timestamp("us"))])
        ),
        pa.timestamp("ns"),
        pa.list_(pa.timestamp("ns")),
    ]
    assert keyed.column(3)[0][0].value == 123456789

    # A count or NumPy time next to a pandas time would change in nanoseconds,
    # so those times keep the type pyarrow infers.
    count = 1_700_000_000_000_000
    late = pd.Timestamp(count * 1000 + 789, unit="ns")
    siblings = to_parameter_batch(
        [
            [late, count],
            [late, np.datetime64(count, "us")],
            np.array([late, count], dtype=object),
            [pd.Timedelta(123456789, unit="ns"), 5],
            [late, datetime(2023, 1, 1)],
            [{"a": late, "b": late}, {"a": None, "b": datetime(3000, 1, 1)}],
        ]
    )
    assert siblings.schema.types == [
        pa.list_(pa.timestamp("us")),
        pa.list_(pa.timestamp("us")),
        pa.list_(pa.timestamp("us"), 2),
        pa.list_(pa.duration("us")),
        pa.list_(pa.timestamp("ns")),
        pa.list_(pa.struct([("a", pa.timestamp("ns")), ("b", pa.timestamp("us"))])),
    ]
    assert siblings.column(0)[0][1].as_py() == datetime(2023, 11, 14, 22, 13, 20)
    assert siblings.column(3)[0][1].as_py() == timedelta(microseconds=5)

    before = to_parameter_batch([pd.Timestamp(-1, unit="ns")]).column(0)
    assert before.type == pa.timestamp("ns") and before[0].value == -1
    if hasattr(when, "unit"):
        # Coarser units are bound as before, even outside the nanosecond range.
        far = pd.Timestamp("3000-01-01").as_unit("s")
        assert to_parameter_batch([far]).column(0)[0].as_py() == far.to_pydatetime()
        # pyarrow misreads such a Timedelta on pandas 2 (apache/arrow#37291).
        wait = pd.Timedelta(123, unit="s").as_unit("s")
        batch = to_parameter_batch([wait, {wait}])
        assert batch.schema.types == [pa.duration("us"), pa.list_(pa.duration("us"))]
        assert batch.to_pylist() == [
            {"1": timedelta(seconds=123), "2": [timedelta(seconds=123)]}
        ]


def test_named_parameters_and_batches():
    half = pa.array(np.array([1.0, 2.0], dtype=np.float16))
    batch = to_parameter_batch({"vector": half, "k": 3})
    assert batch.schema.names == ["vector", "k"]
    assert batch.schema.field("vector").type == pa.list_(pa.float16(), 2)

    row = pa.record_batch({"id": [1]})
    assert to_parameter_batch(row) is row
    assert to_parameter_batch(pa.table({"id": [1]})).equals(row)
    assert to_parameter_batch(None) is None

    # Rust cannot import a struct that has an offset inside another struct.
    points = pa.array([{"point": {"x": 1}}, {"point": {"x": 2}}])
    row = pa.record_batch({"shape": points}).slice(1)
    batch = to_parameter_batch(row)
    assert batch.equals(row)
    assert batch.column("shape").field("point").offset == 0


@pytest.mark.parametrize(
    "parameters",
    [pa.record_batch({"id": [1, 2]}), pa.table({"id": pa.array([], pa.int64())})],
)
def test_parameters_are_exactly_one_row(parameters):
    with pytest.raises(ValueError, match="exactly one row"):
        to_parameter_batch(parameters)


@pytest.mark.parametrize(
    "parameters", ["SELECT 1", b"abc", bytearray(b"abc"), memoryview(b"abc")]
)
def test_parameters_must_be_a_collection(parameters):
    with pytest.raises(TypeError, match="query parameters"):
        to_parameter_batch(parameters)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(np.array([], dtype=np.float32), id="numpy-float32"),
        pytest.param(np.array([], dtype=np.int64), id="numpy-int64"),
        pytest.param(pa.array([], type=pa.float32()), id="pyarrow-array"),
        pytest.param(pa.chunked_array([], type=pa.float32()), id="chunked-empty"),
        pytest.param(
            pa.chunked_array([pa.array([], type=pa.float32())]),
            id="chunked-empty-chunk",
        ),
    ],
)
@pytest.mark.parametrize("named", [False, True], ids=["positional", "named"])
def test_empty_vector_parameter_raises_value_error(value, named):
    parameters = {"vector": value} if named else [value]
    with pytest.raises(ValueError, match="vector query parameter must not be empty"):
        to_parameter_batch(parameters)


@pytest.mark.parametrize("named", [False, True], ids=["positional", "named"])
def test_empty_list_scalar_parameter_is_preserved(named):
    scalar = pa.scalar([], type=pa.list_(pa.float32()))
    batch = to_parameter_batch({"items": scalar} if named else [scalar])
    assert batch is not None
    assert batch.num_rows == 1
    assert batch.schema.names == ["items" if named else "1"]
    assert batch.schema.types == [pa.list_(pa.float32())]
    assert batch.column(0).to_pylist() == [[]]


@pytest.mark.asyncio
async def test_async_execute_query_sends_parameters_as_a_batch():
    native = FakeNativeConnection()
    connection = AsyncConnection(native)
    await connection.execute_query("SELECT $1", parameters=[1])
    await connection.execute_query_async("SELECT 1")
    sent, unparameterized = native.parameters
    assert sent.equals(pa.record_batch({"1": [1]}))
    assert unparameterized is None


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", [1001, 86399999999999, 1000, None])
@pytest.mark.parametrize("named", [False, True])
async def test_async_query_preserves_arrow_scalar_values(raw, named):
    value = pa.scalar(raw, pa.time64("ns"))
    native = FakeNativeConnection()
    connection = AsyncConnection(native)
    await connection.execute_query_async(
        "SELECT $time" if named else "SELECT $1",
        parameters={"time": value} if named else [value],
    )
    (sent,) = native.parameters
    assert sent.schema.types == [value.type]
    assert sent.column(0).cast(pa.int64()).to_pylist() == [raw]


@pytest.mark.asyncio
@pytest.mark.parametrize("named", [False, True])
@pytest.mark.parametrize(
    "value",
    [
        pa.scalar(None, pa.list_(pa.float32(), 2)),
        pa.scalar(None, pa.list_(pa.int64())),
        pa.scalar(None, pa.map_(pa.string(), pa.int64())),
        pa.scalar([[1, None], None], pa.list_(pa.list_(pa.int64()))),
    ],
    ids=["null-vector", "null-list", "null-map", "nested-null-list"],
)
async def test_async_query_preserves_arrow_scalars_with_nulls(value, named):
    native = FakeNativeConnection()
    connection = AsyncConnection(native)
    await connection.execute_query_async(
        "SELECT $value" if named else "SELECT $1",
        parameters={"value": value} if named else [value],
    )
    (sent,) = native.parameters
    assert sent.num_rows == 1
    assert sent.schema.names == ["value" if named else "1"]
    assert sent.column(0).type == value.type
    assert sent.column(0)[0].equals(value)


class SqlParameterExtensionType(pa.ExtensionType):
    def __init__(self, storage_type):
        super().__init__(storage_type, "lancedb.test.sql_parameter")

    def __arrow_ext_serialize__(self):
        return b""

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type, serialized):
        return cls(storage_type)


@pytest.mark.parametrize(
    "wrap_type",
    [
        pytest.param(SqlParameterExtensionType, id="extension-storage"),
        pytest.param(
            lambda child: SqlParameterExtensionType(
                pa.struct([("value", pa.list_(child))])
            ),
            id="extension-storage-fields",
        ),
        pytest.param(lambda child: pa.struct([("value", child)]), id="struct"),
        pytest.param(lambda child: pa.list_(child, 2), id="fixed-size-list"),
        pytest.param(lambda child: pa.map_(pa.string(), child), id="map"),
        pytest.param(lambda child: pa.dictionary(pa.int8(), child), id="dictionary"),
        pytest.param(
            lambda child: pa.dense_union(
                [pa.field("id", pa.int16()), pa.field("value", child)]
            ),
            id="union",
        ),
        pytest.param(
            lambda child: pa.run_end_encoded(pa.int16(), child), id="run-end-encoded"
        ),
    ],
)
@pytest.mark.parametrize("named", [False, True], ids=["positional", "named"])
def test_execute_query_rejects_nested_extension_scalar_types(
    wrap_type, named, monkeypatch
):
    from unittest.mock import Mock

    parameter_type = wrap_type(pa.fixed_shape_tensor(pa.float32(), [2]))
    scalar_class = (
        pa.ExtensionScalar
        if isinstance(parameter_type, pa.BaseExtensionType)
        else pa.Scalar
    )
    # A type-only stand-in keeps the test out of native scalar conversion.
    parameter = Mock(spec=scalar_class, type=parameter_type, is_valid=False)

    def unexpected_array_construction(*args, **kwargs):
        pytest.fail("reject unsupported scalar types before constructing an array")

    monkeypatch.setattr(pa, "repeat", unexpected_array_construction)
    monkeypatch.setattr(pa, "nulls", unexpected_array_construction)
    monkeypatch.setattr(pa, "array", unexpected_array_construction)
    with pytest.raises(
        pa.ArrowNotImplementedError, match="nested Arrow extension types"
    ):
        remote_connection().execute_query(
            "SELECT $value" if named else "SELECT $1",
            parameters={"value": parameter} if named else [parameter],
        )


@pytest.fixture
def struct_parameter_type():
    storage_type = pa.struct([("time", pa.time64("ns")), ("id", pa.int16())])
    extension_type = SqlParameterExtensionType(storage_type)
    pa.register_extension_type(extension_type)
    try:
        yield extension_type
    finally:
        pa.unregister_extension_type(extension_type.extension_name)


@pytest.mark.parametrize("named", [False, True])
def test_parameters_reach_the_server_as_the_values_that_were_sent(
    named, struct_parameter_type
):
    """A round trip through the bindings against a Flight server that answers
    each exchange with the parameter row it received."""
    flight = pytest.importorskip("pyarrow.flight")

    class EchoServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0")
            self.commands = []
            self.lock = threading.Lock()

        def do_exchange(self, context, descriptor, reader, writer):
            parameters = reader.read_all()
            with self.lock:
                self.commands.append(descriptor.command)
            writer.begin(parameters.schema)
            writer.write_table(parameters)
            writer.close()

    vector = np.array([0.1, 1e-45, -0.0], dtype=np.float32)
    tensor_type = pa.fixed_shape_tensor(pa.float32(), [2])
    tensors = pa.ExtensionArray.from_storage(
        tensor_type, pa.array([[0.5, 1.25], None], type=tensor_type.storage_type)
    )
    struct_storage = pa.array(
        [{"time": 1001, "id": 7}, None], type=struct_parameter_type.storage_type
    )
    structs = pa.ExtensionArray.from_storage(struct_parameter_type, struct_storage)
    parameters = {
        "vector": vector,
        "k": 10,
        "time": pa.scalar(1001, pa.time64("ns")),
        "null_vector": pa.scalar(None, pa.list_(pa.float32(), 2)),
        "null_list": pa.scalar(None, pa.list_(pa.int64())),
        "null_map": pa.scalar(None, pa.map_(pa.string(), pa.int64())),
        "nested_list": pa.scalar([[1, None], None], pa.list_(pa.list_(pa.int64()))),
        "tensor": tensors[0],
        "null_tensor": tensors[1],
        "struct_extension": structs[0],
        "null_struct_extension": structs[1],
    }
    with EchoServer() as server:
        db = lancedb.connect(
            "db://analytics",
            api_key="test-key",
            host_override="http://localhost:10024",
            sql_host_override=f"grpc://127.0.0.1:{server.port}",
        )
        echoed = db.execute_query(
            "SELECT echo",
            parameters=parameters if named else list(parameters.values()),
        ).read_all()
        (command,) = server.commands

    assert b"CommandStatementQuery" in command
    assert b"SELECT echo" in command
    assert echoed.schema.names == (
        list(parameters) if named else [str(i + 1) for i in range(len(parameters))]
    )
    echoed = echoed.rename_columns(list(parameters))
    assert echoed.schema.field("vector").type == pa.list_(pa.float32(), 3)
    received = echoed.column("vector").combine_chunks().flatten().to_numpy()
    assert received.view(np.uint32).tolist() == vector.view(np.uint32).tolist()
    assert echoed.column("k").to_pylist() == [10]
    assert echoed.schema.field("time").type == pa.time64("ns")
    assert echoed.column("time").cast(pa.int64()).to_pylist() == [1001]
    for name in (
        "null_vector",
        "null_list",
        "null_map",
        "nested_list",
        "tensor",
        "null_tensor",
    ):
        value = parameters[name]
        assert echoed.schema.field(name).type == value.type
        assert echoed.column(name)[0].equals(value)

    for row, name in enumerate(("struct_extension", "null_struct_extension")):
        extension = echoed.column(name).combine_chunks()
        assert extension.type == struct_parameter_type
        assert extension[0].is_valid == (row == 0)
        storage = extension.storage
        assert storage.field("time").type == pa.time64("ns")
        assert storage.field("id").type == pa.int16()
        assert storage.equals(struct_storage.slice(row, 1))


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    ("exist_ok", "status"),
    [
        (None, "created"),
        (False, "created"),
        (True, "created"),
        (True, "already_exists"),
    ],
)
async def test_create_secret_exist_ok_reaches_sql(asynchronous, exist_ok, status):
    flight = pytest.importorskip("pyarrow.flight")

    class SecretServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0")
            self.writes = []

        def do_exchange(self, context, descriptor, reader, writer):
            self.writes.append((descriptor.command, reader.read_all()))
            result = pa.table({"status": [status]})
            writer.begin(result.schema)
            writer.write_table(result)
            writer.close()

    with SecretServer() as server:
        options = {
            "api_key": "test-key",
            "host_override": "http://localhost:10024",
            "sql_host_override": f"grpc://127.0.0.1:{server.port}",
        }
        kwargs = {"namespace_path": ["team", "production"]}
        if exist_ok is not None:
            kwargs["exist_ok"] = exist_ok
        if asynchronous:
            db = await lancedb.connect_async("db://analytics", **options)
            await db.create_secret("api-key", "credential's value", **kwargs)
        else:
            db = lancedb.connect("db://analytics", **options)
            db.create_secret("api-key", "credential's value", **kwargs)
        ((command, parameters),) = server.writes

    prefix = "CREATE SECRET IF NOT EXISTS" if exist_ok else "CREATE SECRET"
    sql = f'{prefix} "api-key" TYPE = GENERIC_STRING SECRET_STRING = $1'
    assert sql.encode() in command
    assert b"credential's value" not in command
    assert parameters.column(0).to_pylist() == ["credential's value"]


@pytest.mark.parametrize("job_id", [None, "sql-job-1"])
def test_sql_input_error_metadata_crosses_native_boundary(job_id):
    flight = pytest.importorskip("pyarrow.flight")
    from lancedb.exceptions import JobFailedError, ColumnNotFoundError
    from lancedb.remote.errors import SqlColumnNotFoundError

    request_ids = []

    class Metadata(flight.ServerMiddleware):
        def sending_headers(self):
            headers = {
                "x-lancedb-error-code": "column_not_found",
                "x-job-request-id": "worker-request",
            }
            if job_id is not None:
                headers["x-lancedb-sql-job-id"] = job_id
            return headers

    class Factory(flight.ServerMiddlewareFactory):
        def start_call(self, info, headers):
            request_ids.append(headers["x-request-id"][0])
            return Metadata()

    class RejectingServer(flight.FlightServerBase):
        def __init__(self):
            super().__init__("grpc://127.0.0.1:0", middleware={"metadata": Factory()})

        def do_get(self, context, ticket):
            context.add_trailer("x-lancedb-error-code", "column_not_found")
            context.add_trailer("x-job-request-id", "worker-request")
            if job_id is not None:
                context.add_trailer("x-lancedb-sql-job-id", job_id)
            raise pa.ArrowInvalid("No column 'missing' in table events")

    with RejectingServer() as server:
        db = lancedb.connect(
            "db://analytics",
            api_key="test-key",
            host_override="http://localhost:10024",
            sql_host_override=f"grpc://127.0.0.1:{server.port}",
        )
        expected = JobFailedError if job_id is not None else SqlColumnNotFoundError
        with pytest.raises(expected) as exc_info:
            db.execute_query("SELECT missing FROM events").read_all()
    error = exc_info.value
    if job_id is not None:
        assert error.job_id == job_id
        assert error.request_id == request_ids[-1]
        assert error.job_request_id == "worker-request"
        error = error.__cause__
    assert isinstance(error, SqlColumnNotFoundError)
    assert isinstance(error, ColumnNotFoundError)
    assert error.request_id == request_ids[-1]
    assert error.job_id == job_id
    assert error.job_request_id == "worker-request"
    assert error.grpc_code == 3
    assert str(error).startswith("No column 'missing' in table events")
    assert not str(error).startswith("SQL error")


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["execute_query", "execute_query_async"])
async def test_async_sql_execution_controls_are_forwarded(method):
    native = FakeNativeConnection()
    connection = AsyncConnection(native)
    await getattr(connection, method)(
        "SELECT 1",
        timeout=timedelta(seconds=30),
        read_timeout=timedelta(seconds=5),
        cancel_on_drop=True,
    )
    assert native.options == [(timedelta(seconds=30), timedelta(seconds=5), True)]


@pytest.mark.parametrize("method", ["execute_query", "execute_query_async"])
def test_sync_sql_execution_controls_are_forwarded(method):
    native = FakeNativeConnection()
    connection = RemoteDBConnection.__new__(RemoteDBConnection)
    connection._conn = AsyncConnection(native)
    getattr(connection, method)(
        "SELECT 1",
        timeout=timedelta(seconds=30),
        read_timeout=timedelta(seconds=5),
        cancel_on_drop=True,
    )
    assert native.options == [(timedelta(seconds=30), timedelta(seconds=5), True)]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_cancel_sql_stream(asynchronous):
    flight = pytest.importorskip("pyarrow.flight")
    from lancedb.exceptions import JobCancelledError

    release = threading.Event()
    batch = pa.record_batch({"value": [42]})

    class Server(flight.FlightServerBase):
        def do_get(self, context, ticket):
            def batches():
                yield batch
                release.wait(timeout=10)

            return flight.GeneratorStream(batch.schema, batches())

    with Server("grpc://127.0.0.1:0") as server:
        options = {
            "api_key": "test-key",
            "host_override": "http://localhost:10024",
            "sql_host_override": f"grpc://127.0.0.1:{server.port}",
        }
        try:
            if asynchronous:
                db = await lancedb.connect_async("db://analytics", **options)
                query = await db.execute_query_async("SELECT 42")
                reader = await query.reader()
                await query.cancel()
                with pytest.raises(JobCancelledError):
                    await anext(reader)
                assert (await db.describe_query(query.id)).status == "cancelled"
            else:
                db = lancedb.connect("db://analytics", **options)
                query = db.execute_query_async("SELECT 42")
                reader = query.reader()
                query.cancel()
                with pytest.raises(JobCancelledError):
                    reader.read_next_batch()
                assert db.describe_query(query.id).status == "cancelled"
        finally:
            release.set()

        if asynchronous:
            query = await db.execute_query_async("SELECT 42")
            assert [row async for row in await query.reader()] == [batch]
            await query.cancel()
            description = await query.describe()
        else:
            query = db.execute_query_async("SELECT 42")
            assert list(query.reader()) == [batch]
            query.cancel()
            description = query.describe()
        assert description.status == "finished"
        assert "progress=1.0" in repr(description)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["execute_query", "execute_query_async"])
async def test_namespace_sql_execution_controls_are_forwarded(method):
    native = FakeNativeConnection()
    connection = AsyncLanceNamespaceDBConnection.__new__(
        AsyncLanceNamespaceDBConnection
    )
    connection._inner = AsyncConnection(native)
    await getattr(connection, method)(
        "SELECT 1",
        timeout=timedelta(seconds=30),
        read_timeout=timedelta(seconds=5),
        cancel_on_drop=True,
    )
    assert native.options == [(timedelta(seconds=30), timedelta(seconds=5), True)]


def test_execute_query_derived_endpoint_connect_error_names_override():
    # Hold the derived port open without listening so another process cannot
    # claim it. Connecting either fails immediately (refused) or times out.
    with socket.socket() as sql_socket:
        sql_socket.bind(("127.0.0.1", 0))
        sql_port = sql_socket.getsockname()[1]
        rest_port = sql_port - 1
        db = lancedb.connect(
            "db://smoke",
            api_key="test-key",
            host_override=f"http://127.0.0.1:{rest_port}",
            client_config={"timeout_config": {"connect_timeout": 5}},
        )
        with pytest.raises(RuntimeError) as exc_info:
            db.execute_query("CREATE DATABASE IF NOT EXISTS smoke")

    message = str(exc_info.value)
    assert f"http://127.0.0.1:{sql_port}" in message
    assert "Flight SQL" in message
    assert "sql_host_override" in message
    assert "Public SQL" not in message


def test_execute_query_derived_endpoint_silent_listener_names_override():
    stop = threading.Event()
    held = []
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(4)
    listener.settimeout(0.1)
    sql_port = listener.getsockname()[1]
    rest_port = sql_port - 1

    def accept_silently():
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
                held.append(conn)
            except TimeoutError:
                continue
            except OSError:
                break

    worker = threading.Thread(target=accept_silently, daemon=True)
    worker.start()
    try:
        db = lancedb.connect(
            "db://smoke",
            api_key="test-key",
            host_override=f"http://127.0.0.1:{rest_port}",
            client_config={"timeout_config": {"connect_timeout": 5}},
        )
        with pytest.raises(RuntimeError) as exc_info:
            db.execute_query(
                "CREATE DATABASE IF NOT EXISTS smoke",
                read_timeout=timedelta(milliseconds=300),
            )
    finally:
        stop.set()
        listener.close()
        worker.join(timeout=2)
        for conn in held:
            conn.close()

    message = str(exc_info.value)
    assert "SQL query submission timed out" in message
    assert f"http://127.0.0.1:{sql_port}" in message
    assert "Flight SQL" in message
    assert "sql_host_override" in message
    assert "Public SQL" not in message


def test_execute_query_without_sql_host_override_succeeds_on_derived_port():
    flight = pytest.importorskip("pyarrow.flight")
    batch = pa.record_batch({"ok": [1]})

    class EchoServer(flight.FlightServerBase):
        def do_get(self, context, ticket):
            return flight.RecordBatchStream(pa.Table.from_batches([batch]))

    with EchoServer("grpc://127.0.0.1:0") as server:
        db = lancedb.connect(
            "db://smoke",
            api_key="test-key",
            host_override=f"http://127.0.0.1:{server.port - 1}",
        )
        result = db.execute_query("CREATE DATABASE IF NOT EXISTS smoke").read_all()
        assert result.to_pydict() == {"ok": [1]}


def test_execute_query_https_host_override_names_flight_sql_override():
    db = lancedb.connect(
        "db://smoke",
        api_key="test-key",
        host_override="https://127.0.0.1:10024",
    )
    with pytest.raises(ValueError) as exc_info:
        db.execute_query("CREATE DATABASE IF NOT EXISTS smoke")

    message = str(exc_info.value)
    assert "Flight SQL" in message
    assert "sql_host_override" in message
    assert "Public SQL" not in message

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import inspect
from datetime import timedelta

import pyarrow as pa
import pytest

import lancedb
from lancedb.index import FTS, BTree, Bitmap, IvfFlat
from lancedb.namespace import LanceNamespace
from lance_namespace.errors import PermissionDeniedError, ServiceUnavailableError


PUSHDOWN_OPERATIONS = [
    "InsertIntoTable",
    "UpdateTable",
    "MergeInsertIntoTable",
    "DeleteFromTable",
    "CreateTableIndex",
]


class RecordingDirectoryNamespace(LanceNamespace):
    def __init__(self, root):
        namespace = pytest.importorskip("lance.namespace")
        self.directory = namespace.DirectoryNamespace(root=str(root))
        self.writes = []
        self.reply_error = None

    def reply(self, response):
        if self.reply_error:
            raise self.reply_error
        return response

    def namespace_id(self):
        return f"recording:{self.directory.namespace_id()}"

    def describe_table(self, request):
        return self.directory.describe_table(request)

    def insert_into_table(self, request, data):
        self.writes.append(("InsertIntoTable", request))
        return self.reply(self.directory.insert_into_table(request, data))

    def update_table(self, request):
        self.writes.append(("UpdateTable", request))
        return self.reply(self.directory.update_table(request))

    def merge_insert_into_table(self, request, data):
        self.writes.append(("MergeInsertIntoTable", request))
        return self.reply(self.directory.merge_insert_into_table(request, data))

    def delete_from_table(self, request):
        self.writes.append(("DeleteFromTable", request))
        return self.reply(self.directory.delete_from_table(request))

    def create_table_index(self, request):
        self.writes.append(("CreateTableIndex", request))
        return self.reply(self.directory.create_table_index(request))


@pytest.fixture(params=["native", "recording"])
def recording_namespace(request, tmp_path):
    if request.param == "recording":
        return RecordingDirectoryNamespace(tmp_path)
    return None


@pytest.fixture(params=["sync", "async"])
def namespace_connections(request, tmp_path, recording_namespace):
    properties = {"root": str(tmp_path)}
    connect, custom_connect = (
        (lancedb.connect_namespace_async, lancedb.AsyncLanceNamespaceDBConnection)
        if request.param == "async"
        else (lancedb.connect_namespace, lancedb.LanceNamespaceDBConnection)
    )
    normal = connect("dir", properties)
    if recording_namespace is None:
        pushdown = connect(
            "dir",
            properties,
            namespace_client_pushdown_operations=PUSHDOWN_OPERATIONS,
        )
    else:
        pushdown = custom_connect(
            recording_namespace,
            namespace_client_pushdown_operations=PUSHDOWN_OPERATIONS,
        )
    return normal, pushdown


async def call(obj, method, *args, **kwargs):
    member = getattr(obj, method)
    result = member(*args, **kwargs) if callable(member) else member
    return await result if inspect.isawaitable(result) else result


def update_values(table, values):
    return {
        "updates" if isinstance(table, lancedb.table.AsyncTable) else "values": values
    }


async def rows(table):
    data = await call(table, "to_arrow")
    return sorted((row["id"], row["kind"], row["text"]) for row in data.to_pylist())


@pytest.mark.asyncio
@pytest.mark.parametrize("recording_namespace", ["recording"], indirect=True)
@pytest.mark.parametrize(
    ("branch", "error"),
    [(None, ConnectionError), ("feature", ServiceUnavailableError)],
)
async def test_namespace_writes_with_lost_replies_refresh_handle(
    namespace_connections, recording_namespace, branch, error
):
    normal, db = namespace_connections
    created = await call(normal, "create_table", "events", [{"id": 1}, {"id": 2}])
    if branch:
        await call(created.branches, "create", branch)
    table = await call(db, "open_table", "events", branch=branch)

    async def check(ids, obj, method, *args, **kwargs):
        recording_namespace.reply_error = error("reply lost")
        with pytest.raises(RuntimeError, match="reply lost"):
            await call(obj, method, *args, **kwargs)
        recording_namespace.reply_error = None
        # The write committed, so this handle must see what a new one sees.
        reopened = await call(normal, "open_table", "events", branch=branch)
        assert await call(table, "version") == await call(reopened, "version")
        assert sorted((await call(table, "to_arrow"))["id"].to_pylist()) == ids

    await check([1, 2, 3], table, "add", [{"id": 3}])
    await check([2, 3], table, "delete", "id = 1")
    values = update_values(table, {"id": 12})
    await check([3, 12], table, "update", where="id = 2", **values)
    await check([3, 12], table, "create_index", "id", config=BTree(), name="pushed")
    assert [i.name for i in await call(table, "list_indices")] == ["pushed"]
    merge = table.merge_insert("id").when_not_matched_insert_all()
    await check([3, 4, 12], merge, "execute", [{"id": 4}])

    # The next add uses the new column type.
    await check(["a"], table, "add", pa.table({"id": ["a"]}), mode="overwrite")
    await call(table, "add", pa.table({"id": ["b"]}))
    assert sorted((await call(table, "to_arrow"))["id"].to_pylist()) == ["a", "b"]


@pytest.mark.asyncio
@pytest.mark.parametrize("recording_namespace", ["recording"], indirect=True)
async def test_refused_namespace_write_keeps_handle_version(
    namespace_connections, recording_namespace
):
    normal, db = namespace_connections
    other = await call(normal, "create_table", "events", [{"id": 1}])
    table = await call(db, "open_table", "events")
    version = await call(table, "version")
    await call(other, "add", [{"id": 2}])

    def refuse(request):
        raise PermissionDeniedError("denied")

    recording_namespace.delete_from_table = refuse
    with pytest.raises(RuntimeError, match="denied"):
        await call(table, "delete", "id = 1")
    assert await call(table, "version") == version


@pytest.mark.parametrize("recording_namespace", ["recording"], indirect=True)
def test_index_with_lost_reply_reaches_open_rte_writer(tmp_path, recording_namespace):
    db = lancedb.LanceNamespaceDBConnection(
        recording_namespace,
        namespace_client_pushdown_operations=["CreateTableIndex"],
    )
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), ("text", "string")])
    lancedb.connect_namespace("dir", {"root": str(tmp_path)}).create_table(
        "docs", pa.table({"id": [1], "text": ["alpha"]}, schema=schema)
    )
    table = db.open_table("docs")
    table.set_unenforced_primary_key("id")
    table.enable_rte(lancedb.RTEWriteSpec.unsharded())
    merge = table.merge_insert("id").when_matched_update_all()
    merge.when_not_matched_insert_all().execute(
        pa.table({"id": [2], "text": ["gamma"]}, schema=schema)
    )

    recording_namespace.reply_error = ConnectionError("reply lost")
    with pytest.raises(RuntimeError, match="reply lost"):
        table.create_index("text", config=FTS())
    found = table.search("gamma", query_type="fts", fts_columns="text").to_arrow()
    assert found["id"].to_pylist() == [2]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("branch", "recording_namespace"),
    [
        pytest.param(None, "native", id="main"),
        pytest.param("feature", "native", id="branch-native"),
        pytest.param("feature", "recording", id="branch-recording"),
    ],
    indirect=["recording_namespace"],
)
async def test_namespace_mutations_refresh_handle(
    namespace_connections, branch, recording_namespace
):
    normal, db = namespace_connections
    initial = [
        {"id": 1, "kind": "a", "text": "first"},
        {"id": 1, "kind": "b", "text": "protected"},
        {"id": 3, "kind": "stale", "text": "obsolete"},
    ]
    path = ["analytics"]
    await call(normal, "create_namespace", path)
    if branch:
        main = await call(
            normal, "create_table", "events", initial, namespace_path=path
        )
        await call(main.branches, "create", branch)
        table = await call(
            db, "open_table", "events", namespace_path=path, branch=branch
        )
    else:
        table = await call(db, "create_table", "events", initial, namespace_path=path)
    version = await call(table, "version")
    with pytest.raises(NotImplementedError, match="InsertIntoTable.*write_parallelism"):
        await call(table, "add", initial[:1], write_parallelism=2)

    add = await call(table, "add", [{"id": 2, "kind": "a", "text": "second"}])
    assert add.version == await call(table, "version") == version + 1
    assert (2, "a", "second") in await rows(table)

    update = await call(
        table,
        "update",
        where="id = 1 AND kind = 'a'",
        **update_values(table, {"text": "O'Reilly"}),
    )
    assert update.version == await call(table, "version") == add.version + 1
    assert update.rows_updated == 1
    assert (1, "a", "O'Reilly") in await rows(table)

    merge = (
        table.merge_insert(["id", "kind"])
        .when_matched_update_all(where="source.text <> 'ignore'")
        .when_not_matched_by_source_delete("kind = 'stale'")
        .use_index(False)
    )
    result = await call(
        merge,
        "execute",
        [
            {"id": 1, "kind": "a", "text": "replacement"},
            {"id": 2, "kind": "a", "text": "ignore"},
            {"id": 9, "kind": "unused", "text": "do not insert"},
        ],
    )
    assert result.version == await call(table, "version") == update.version + 1
    assert (
        result.num_inserted_rows,
        result.num_updated_rows,
        result.num_deleted_rows,
    ) == (
        0,
        1,
        1,
    )
    assert result.num_rows == 1
    assert await rows(table) == [
        (1, "a", "replacement"),
        (1, "b", "protected"),
        (2, "a", "second"),
    ]

    # Advance storage with another handle so a pre-write count on the pushdown
    # handle would misreport how many rows its delete actually removed.
    other = await call(
        normal, "open_table", "events", namespace_path=path, branch=branch
    )
    external_add = await call(other, "add", [{"id": 2, "kind": "b", "text": "second"}])
    delete = await call(table, "delete", "id = 2")
    assert delete.version == await call(table, "version") == external_add.version + 1
    assert delete.num_deleted_rows == 2
    assert await rows(table) == [(1, "a", "replacement"), (1, "b", "protected")]

    await call(table, "create_index", "id", config=BTree(), name="pushed_id")
    assert await call(table, "version") == delete.version + 1
    job = await call(
        table, "create_index_async", "kind", config=Bitmap(), name="pushed_kind"
    )
    await call(job, "wait")
    assert {index.name for index in await call(table, "list_indices")} == {
        "pushed_id",
        "pushed_kind",
    }

    overwrite = await call(table, "add", initial[:1], mode="overwrite")
    reopened = await call(
        normal, "open_table", "events", namespace_path=path, branch=branch
    )
    assert (
        overwrite.version
        == await call(table, "version")
        == await call(reopened, "version")
    )
    assert await rows(table) == await rows(reopened) == [(1, "a", "first")]
    if branch:
        main = await call(normal, "open_table", "events", namespace_path=path)
        assert (await call(main, "to_arrow")).to_pylist() == initial
    if recording_namespace is not None:
        writes = recording_namespace.writes
        assert [op for op, _ in writes] == [
            *PUSHDOWN_OPERATIONS,
            "CreateTableIndex",
            "InsertIntoTable",
        ]
        assert all(request.id == [*path, "events"] for _, request in writes)
        assert all(request.branch == branch for _, request in writes)
        merge_request = writes[2][1]
        assert merge_request.on == ["id", "kind"]
        assert merge_request.use_index is False
        assert merge_request.when_not_matched_insert_all is False


@pytest.mark.asyncio
async def test_namespace_mutations_reject_history_and_options(
    namespace_connections, recording_namespace
):
    normal, db = namespace_connections
    live = await call(normal, "create_table", "events", [{"id": 0}])
    await call(live, "add", [{"id": 1}])
    table = await call(db, "open_table", "events")
    await call(table, "checkout", 1)
    merge = table.merge_insert("id").when_not_matched_insert_all()
    for obj, method, args, kwargs in [
        (table, "add", ([{"id": 7}],), {"mode": "overwrite"}),
        (table, "update", (), update_values(table, {"id": 7})),
        (merge, "execute", ([{"id": 7}],), {}),
        (table, "delete", ("true",), {}),
        (table, "create_index", ("id",), {"config": BTree()}),
        (table, "create_index_async", ("id",), {"config": BTree()}),
    ]:
        with pytest.raises(ValueError, match="specific version is checked out"):
            await call(obj, method, *args, **kwargs)
    assert await call(table, "version") == 1

    await call(table, "checkout_latest")
    with pytest.raises(NotImplementedError, match="InsertIntoTable.*write_parallelism"):
        await call(table, "add", [{"id": 7}], write_parallelism=2)
    with pytest.raises(ValueError, match="update predicate must not be empty"):
        await call(table, "update", where=" ", **update_values(table, {"id": 7}))
    with pytest.raises(NotImplementedError, match="MergeInsertIntoTable.*timeout"):
        await call(merge, "execute", [{"id": 7}], timeout=timedelta(seconds=1))
    with pytest.raises(
        NotImplementedError,
        match="MergeInsertIntoTable.*allow_external_blob_outside_bases",
    ):
        await call(
            merge, "execute", [{"id": 7}], allow_external_blob_outside_bases=True
        )
    with pytest.raises(NotImplementedError, match="CreateTableIndex.*train"):
        await call(table, "create_index", "id", config=BTree(), train=False)
    if recording_namespace is not None:
        assert recording_namespace.writes == []
    reopened = await call(normal, "open_table", "events")
    assert await call(reopened, "version") == 2
    assert (await call(reopened, "to_arrow"))["id"].to_pylist() == [0, 1]
    assert await call(reopened, "list_indices") == []


@pytest.mark.asyncio
async def test_namespace_vector_options(namespace_connections, recording_namespace):
    normal, db = namespace_connections
    await call(normal, "create_table", "vectors", [{"vector": [1.0, 2.0]}])
    table = await call(db, "open_table", "vectors")
    version = await call(table, "version")
    with pytest.raises(NotImplementedError, match="CreateTableIndex.*num_partitions"):
        await call(table, "create_index", "vector", config=IvfFlat(num_partitions=3))
    assert await call(table, "version") == version
    if recording_namespace is not None:
        assert recording_namespace.writes == []

    await call(table, "create_index", "vector", config=IvfFlat(distance_type="cosine"))
    stats = await call(table, "index_stats", "vector_idx")
    assert stats.distance_type == "cosine"
    version = await call(table, "version")
    with pytest.raises(NotImplementedError, match="CreateTableIndex.*replacing"):
        await call(table, "create_index", "vector", config=IvfFlat(), replace=True)
    assert await call(table, "version") == version
    if recording_namespace is not None:
        [(operation, request)] = recording_namespace.writes
        assert operation == "CreateTableIndex"
        assert request.distance_type == "cosine"


@pytest.mark.asyncio
async def test_namespace_default_index_of_binary_vectors(namespace_connections):
    normal, db = namespace_connections
    vectors = pa.array([[1, 2]], pa.list_(pa.uint8(), 2))
    await call(normal, "create_table", "bits", pa.table({"vector": vectors}))
    table = await call(db, "open_table", "bits")
    await call(table, "create_index", "vector")
    stats = await call(table, "index_stats", "vector_idx")
    assert (stats.index_type, stats.distance_type) == ("IVF_FLAT", "hamming")

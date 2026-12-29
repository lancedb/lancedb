# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import importlib.util
import os
from datetime import timedelta
from uuid import uuid4

import pyarrow as pa
import pytest
import requests

import lancedb
from lancedb.exceptions import (
    InvalidPageTokenError,
    MetadataCancelled,
    MetadataPending,
    PaginationUnsupportedError,
    QueryMismatchError,
    SnapshotMismatchError,
)
from lancedb.index import FTS, IvfFlat
from lancedb.query_result import QueryMetadata, QueryPage, TotalHits


@pytest.fixture(params=["embedded", "enterprise"])
def pagination_connection_args(tmp_path, request):
    if request.param == "embedded":
        return {"uri": tmp_path}
    return enterprise_pagination_connection_args()


def enterprise_pagination_connection_args():
    port = os.environ.get("LANCEDB_PAGINATION_TEST_PORT")
    if port is None:
        pytest.skip("Set LANCEDB_PAGINATION_TEST_PORT for an isolated Sophon server")
    return {
        "uri": "db://dev",
        "api_key": "sk_localtest",
        "host_override": f"http://127.0.0.1:{int(port)}",
    }


@pytest.fixture
def order_rows():
    return [
        {"id": 1, "tenant": 8, "score": 1},
        {"id": 2, "tenant": 7, "score": 20},
        {"id": 3, "tenant": 7, "score": 10},
        {"id": 4, "tenant": 7, "score": None},
        {"id": 5, "tenant": 7, "score": 20},
    ]


def vector_rows(rows):
    return pa.table(
        {
            "id": pa.array([row[0] for row in rows], type=pa.int32()),
            "tenant": pa.array([row[1] for row in rows], type=pa.int32()),
            "vector": pa.array(
                [[row[2], 0.0] for row in rows], type=pa.list_(pa.float32(), 2)
            ),
        }
    )


@pytest.fixture
def flat_vector_rows():
    return vector_rows(
        [
            (99, 8, 0.0),
            (80, 7, 2.0),
            (90, 7, 1.0),
            (20, 7, -2.0),
            (70, 7, 4.0),
            (60, 7, 3.0),
            *((i, 7, float(i)) for i in range(5, 12)),
        ]
    )


def test_sync_cursor_conformance(pagination_connection_args, order_rows):
    db = lancedb.connect(**pagination_connection_args)
    name = f"pagination_{uuid4().hex}"
    table = db.create_table(name, order_rows)
    try:
        first_scan = table.search().select(["id"]).paginate(2).to_page()
        assert [row["id"] for row in first_scan.to_list()] == [1, 2]
        assert first_scan.has_more is True
        scan = (
            table.search()
            .select(["id"])
            .paginate(3, page_token=first_scan.next_page_token)
            .to_page()
        )
        assert [row["id"] for row in scan.to_list()] == [3, 4, 5]
        assert scan.next_page_token is None

        # --8<-- [start:ordered_sync]
        token = None
        pages = []
        while True:
            page = (
                table.search()
                .where("tenant = 7")
                .order_by([("score", "asc")])
                .select(["id"])
                .paginate(2, page_token=token, max_results=3)
                .to_page()
            )
            pages.append([row["id"] for row in page.to_list()])
            token = page.next_page_token
            if token is None:
                break
        # --8<-- [end:ordered_sync]
        assert pages == [[3, 2], [5]]

        query = table.search().where("tenant = 7").select(["id"])
        capped = query.paginate(10, max_results=1).to_page()
        assert [row["id"] for row in capped.to_list()] == [2]
        assert capped.has_more is False
    finally:
        db.drop_table(name)


@pytest.mark.asyncio
async def test_async_cursor_conformance(pagination_connection_args, order_rows):
    db = await lancedb.connect_async(**pagination_connection_args)
    name = f"pagination_{uuid4().hex}"
    table = await db.create_table(name, order_rows)
    try:
        first_scan = await table.query().select(["id"]).paginate(2).to_page()
        assert [row["id"] for row in first_scan.to_list()] == [1, 2]
        assert first_scan.has_more is True
        scan = await (
            table.query()
            .select(["id"])
            .paginate(3, page_token=first_scan.next_page_token)
            .to_page()
        )
        assert [row["id"] for row in scan.to_list()] == [3, 4, 5]
        assert scan.next_page_token is None

        # --8<-- [start:ordered_async]
        token = None
        pages = []
        while True:
            page = await (
                table.query()
                .where("tenant = 7")
                .order_by([("score", "asc")])
                .select(["id"])
                .paginate(2, page_token=token, max_results=3)
                .to_page()
            )
            pages.append([row["id"] for row in page.to_list()])
            token = page.next_page_token
            if token is None:
                break
        # --8<-- [end:ordered_async]
        assert pages == [[3, 2], [5]]

        query = table.query().where("tenant = 7").select(["id"])
        capped = await query.paginate(10, max_results=1).to_page()
        assert [row["id"] for row in capped.to_list()] == [2]
        assert capped.has_more is False
    finally:
        await db.drop_table(name)


def test_sync_flat_vector_cursor_conformance(
    pagination_connection_args, flat_vector_rows
):
    db = lancedb.connect(**pagination_connection_args)
    name = f"vector_pagination_{uuid4().hex}"
    table = db.create_table(name, flat_vector_rows)
    try:
        # --8<-- [start:flat_vector_sync]
        def vector_query(vector):
            return (
                table.search(vector, vector_column_name="vector", query_type="vector")
                .distance_type("l2")
                .bypass_vector_index()
                .where("tenant = 7", prefilter=True)
            )

        query_vector = [0.0, 0.0]
        first = vector_query(query_vector).select(["id"]).paginate(2).to_page()
        # --8<-- [end:flat_vector_sync]
        assert [row["id"] for row in first.to_list()] == [90, 80]
        token = first.next_page_token
        assert token is not None

        table.add(vector_rows([(77, 7, 2.5)]))
        fresh = (
            vector_query(query_vector)
            .select(["id"])
            .paginate(10, max_results=4)
            .to_page()
        )
        assert [row["id"] for row in fresh.to_list()] == [90, 80, 20, 77]
        assert fresh.next_page_token is None

        with pytest.raises(QueryMismatchError):
            vector_query([1.0, 0.0]).paginate(10, page_token=token).to_page()
        with pytest.raises(PaginationUnsupportedError):
            (
                table.search(query_vector)
                .where("tenant = 7", prefilter=False)
                .paginate(2)
                .to_page()
            )

        last = (
            vector_query(query_vector)
            .select(["id", "tenant"])
            .paginate(10, page_token=token)
            .to_page()
        )
        assert [row["id"] for row in last.to_list()] == [20, 60, 70, *range(5, 12)]
        assert "tenant" in last.schema.names
        assert last.next_page_token is None
    finally:
        db.drop_table(name)


@pytest.mark.asyncio
async def test_async_flat_vector_cursor_conformance(
    pagination_connection_args, flat_vector_rows
):
    db = await lancedb.connect_async(**pagination_connection_args)
    name = f"vector_pagination_{uuid4().hex}"
    table = await db.create_table(name, flat_vector_rows)
    try:
        # --8<-- [start:flat_vector_async]
        def vector_query(vector):
            return (
                table.query()
                .nearest_to(vector)
                .column("vector")
                .distance_type("l2")
                .bypass_vector_index()
                .where("tenant = 7")
            )

        query_vector = [0.0, 0.0]
        first = await vector_query(query_vector).select(["id"]).paginate(2).to_page()
        # --8<-- [end:flat_vector_async]
        assert [row["id"] for row in first.to_list()] == [90, 80]
        token = first.next_page_token
        assert token is not None

        await table.add(vector_rows([(77, 7, 2.5)]))
        fresh = await (
            vector_query(query_vector)
            .select(["id"])
            .paginate(10, max_results=4)
            .to_page()
        )
        assert [row["id"] for row in fresh.to_list()] == [90, 80, 20, 77]
        assert fresh.next_page_token is None

        with pytest.raises(QueryMismatchError):
            await vector_query([1.0, 0.0]).paginate(10, page_token=token).to_page()
        with pytest.raises(PaginationUnsupportedError):
            await vector_query(query_vector).postfilter().paginate(2).to_page()

        last = await (
            vector_query(query_vector)
            .select(["id", "tenant"])
            .paginate(10, page_token=token)
            .to_page()
        )
        assert [row["id"] for row in last.to_list()] == [20, 60, 70, *range(5, 12)]
        assert "tenant" in last.schema.names
        assert last.next_page_token is None
    finally:
        await db.drop_table(name)


def rest_vector_page(connection_args, table_name, **params):
    server = connection_args["host_override"]
    return requests.post(
        f"{server}/v1/table/{table_name}/query/",
        headers={
            "x-api-key": connection_args["api_key"],
            "x-lancedb-database": "dev",
            "accept": "application/vnd.apache.arrow.stream",
        },
        json={
            "vector": [0.0, 0.0],
            "vector_column": "vector",
            "distance_type": "l2",
            "prefilter": True,
            "filter": "tenant = 7",
            "columns": ["id"],
            **params,
        },
        timeout=30,
    )


def rest_page_ids(response):
    assert response.status_code == 200, response.text
    assert response.headers["x-lancedb-pagination-version"] == "1"
    with pa.ipc.open_stream(response.content) as reader:
        return reader.read_all()["id"].to_pylist()


def test_enterprise_rest_and_sdk_flat_vector_interop(flat_vector_rows):
    connection_args = enterprise_pagination_connection_args()
    db = lancedb.connect(**connection_args)
    name = f"rest_vector_pagination_{uuid4().hex}"
    table = db.create_table(name, flat_vector_rows)

    def flat_page(**params):
        return rest_vector_page(
            connection_args, name, bypass_vector_index=True, **params
        )

    try:
        first = flat_page(page_size=2)
        assert rest_page_ids(first) == [90, 80]
        token = first.headers["x-lancedb-next-page-token"]

        mismatch = flat_page(page_size=10, page_token=token, vector=[1.0, 0.0])
        assert mismatch.status_code == 400
        assert mismatch.headers["x-lancedb-error-code"] == "pagination_query_mismatch"
        unsupported = flat_page(page_size=2, prefilter=False)
        assert unsupported.status_code == 400
        assert unsupported.headers["x-lancedb-error-code"] == "pagination_unsupported"

        table.add(vector_rows([(77, 7, 2.5)]))
        fresh = flat_page(page_size=10, max_results=4)
        assert rest_page_ids(fresh) == [90, 80, 20, 77]
        assert "x-lancedb-next-page-token" not in fresh.headers

        last = (
            table.search([0.0, 0.0], vector_column_name="vector", query_type="vector")
            .distance_type("l2")
            .bypass_vector_index()
            .where("tenant = 7", prefilter=True)
            .select(["id", "tenant"])
            .paginate(10, page_token=token)
            .to_page()
        )
        assert [row["id"] for row in last.to_list()] == [20, 60, 70, *range(5, 12)]
        assert "tenant" in last.schema.names
        assert last.next_page_token is None
    finally:
        db.drop_table(name)


def test_enterprise_rest_and_sdk_ivf_flat_vector_interop():
    connection_args = enterprise_pagination_connection_args()
    db = lancedb.connect(**connection_args)
    name = f"ivf_vector_pagination_{uuid4().hex}"
    row_count = 512
    table = db.create_table(
        name,
        vector_rows(
            [
                (i, 7 if i % 3 else 8, float(i - row_count // 2))
                for i in range(row_count)
            ]
        ),
    )
    try:
        partitions = 4
        table.create_index(
            "vector",
            config=IvfFlat(num_partitions=partitions),
            name="vector_idx",
            wait_timeout=timedelta(seconds=60),
        )
        stats = table.index_stats("vector_idx")
        assert stats is not None and stats.index_type == "IVF_FLAT"
        assert stats.num_indexed_rows == row_count
        assert stats.num_unindexed_rows == 0

        # Probe all partitions in both clients. The fixture checks indexed
        # continuation and membership without assuming progressive expansion.
        sdk_ids = []
        sdk_token = None
        for _ in range(row_count):
            page = (
                table.search(
                    [0.0, 0.0], vector_column_name="vector", query_type="vector"
                )
                .distance_type("l2")
                .where("tenant = 7", prefilter=True)
                .nprobes(partitions)
                .select(["id"])
                .paginate(19, page_token=sdk_token)
                .to_page()
            )
            sdk_ids.extend(row["id"] for row in page.to_list())
            sdk_token = page.next_page_token
            if sdk_token is None:
                break
        assert sdk_token is None

        rest_ids = []
        rest_token = None
        for _ in range(row_count):
            continuation = {"page_token": rest_token} if rest_token else {}
            response = rest_vector_page(
                connection_args, name, nprobes=partitions, page_size=31, **continuation
            )
            rest_ids.extend(rest_page_ids(response))
            rest_token = response.headers.get("x-lancedb-next-page-token")
            if rest_token is None:
                break
        assert rest_token is None
        expected_ids = {i for i in range(row_count) if i % 3}
        assert len(sdk_ids) == len(expected_ids)
        assert set(sdk_ids) == expected_ids
        assert sdk_ids == rest_ids
    finally:
        db.drop_table(name)


def test_sync_fts_ties_across_cursor_pages(tmp_path):
    db = lancedb.connect(tmp_path)
    expected_ids = list(range(12))
    table = db.create_table(
        "documents", pa.table({"id": expected_ids, "text": ["alpha"] * 12})
    )
    table.create_index("text", config=FTS())

    token = None
    ids = []
    scores = set()
    for size in (5, 3, 4):
        page = (
            table.search("alpha", query_type="fts", fts_columns="text")
            .select(["id", "_score"])
            .paginate(size, page_token=token)
            .to_page()
        )
        assert len(page) == size
        rows = page.to_list()
        ids.extend(row["id"] for row in rows)
        scores.update(row["_score"] for row in rows)
        token = page.next_page_token
        assert page.has_more is (len(ids) < len(expected_ids))
    assert token is None
    assert ids == expected_ids
    assert len(scores) == 1


@pytest.mark.asyncio
async def test_async_fts_ties_across_cursor_pages(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    expected_ids = list(range(12))
    table = await db.create_table(
        "documents", pa.table({"id": expected_ids, "text": ["alpha"] * 12})
    )
    await table.create_index("text", config=FTS())

    token = None
    ids = []
    scores = set()
    for size in (5, 3, 4):
        page = await (
            table.query()
            .nearest_to_text("alpha", columns="text")
            .select(["id", "_score"])
            .paginate(size, page_token=token)
            .to_page()
        )
        assert len(page) == size
        rows = page.to_list()
        ids.extend(row["id"] for row in rows)
        scores.update(row["_score"] for row in rows)
        token = page.next_page_token
        assert page.has_more is (len(ids) < len(expected_ids))
    assert token is None
    assert ids == expected_ids
    assert len(scores) == 1


def test_query_metadata_one_arg_backward_compat():
    meta = QueryMetadata(TotalHits(5, "eq"))
    assert meta.total_hits == TotalHits(5, "eq")
    assert meta.next_page_token is None


def test_sync_three_row_default_options_tokens_and_cancellation(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        data=[
            {"id": 10, "label": "a"},
            {"id": 20, "label": "b"},
            {"id": 30, "label": "c"},
        ],
    )

    # Default track_total_hits=False via to_result() must publish tokens on Pages 1-2
    # and None on Page 3.
    token = None
    seen_ids = []
    tokens = []
    for _ in range(3):
        query = table.search().paginate(1, page_token=token)
        with query.to_result() as result:
            with pytest.raises(MetadataPending):
                result.metadata()
            for batch in result:
                seen_ids.extend(batch.column("id").to_pylist())
            meta = result.metadata()
            assert meta.total_hits is None
            tokens.append(meta.next_page_token)
            token = meta.next_page_token

    assert seen_ids == [10, 20, 30]
    assert tokens[0] is not None
    assert tokens[1] is not None
    assert tokens[2] is None

    # Cancelling before EOF must NOT publish next_page_token.
    result = table.search().paginate(1).to_result()
    result.close()
    with pytest.raises(MetadataCancelled):
        result.metadata()


def test_sync_to_page_order_by_max_results_and_total_hits(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "scored",
        data=[
            {"id": 1, "score": 30},
            {"id": 2, "score": None},
            {"id": 3, "score": 10},
            {"id": 4, "score": 20},
            {"id": 5, "score": None},
        ],
    )

    p1 = (
        table.search()
        .order_by([("score", "asc")])
        .select(["id"])
        .paginate(2, max_results=4)
        .to_page(track_total_hits=True)
    )
    assert isinstance(p1, QueryPage)
    assert len(p1) == 2
    assert p1.has_more is True
    assert p1.next_page_token is not None
    assert p1.metadata.total_hits == TotalHits(5, "eq")
    assert [row["id"] for row in p1.to_list()] == [3, 4]
    assert p1.to_arrow().num_rows == 2
    if importlib.util.find_spec("pandas") is not None:
        assert len(p1.to_pandas()) == 2

    # Page 2 changes page_size and projection while keeping max_results=4.
    p2 = (
        table.search()
        .order_by([("score", "asc")])
        .select(["id", "score"])
        .paginate(3, page_token=p1.next_page_token, max_results=4)
        .to_page()
    )
    assert len(p2) == 2
    assert p2.has_more is False
    assert p2.next_page_token is None
    assert [row["id"] for row in p2.to_list()] == [1, 2]
    assert set(p2.schema.names) == {"id", "score"}

    # Empty page preserves schema cleanly.
    empty = table.search().where("id > 999").paginate(2).to_page()
    assert len(empty) == 0
    assert empty.has_more is False
    assert empty.next_page_token is None
    assert empty.to_arrow().schema.names == ["id", "score"]
    assert empty.to_list() == []


def test_sync_d1_guards_and_error_types(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        data=[
            {"id": 1, "text": "hello", "vector": [1.0, 0.0]},
            {"id": 2, "text": "world", "vector": [0.0, 1.0]},
            {"id": 3, "text": "hello world", "vector": [1.0, 1.0]},
        ],
    )

    # Explicit limit(0), limit(10), offset(0) rejected in both call orders.
    for query in [
        table.search().limit(0).paginate(2),
        table.search().paginate(2).limit(0),
        table.search().limit(10).paginate(2),
        table.search().paginate(2).limit(10),
        table.search().offset(0).paginate(2),
        table.search().paginate(2).offset(0),
        table.search().page_token("lpt1.abc"),
        table.search().max_results(5),
    ]:
        with pytest.raises(ValueError):
            query.to_page()

    # Invalid page_size values rejected immediately.
    with pytest.raises(ValueError):
        table.search().paginate(0)
    with pytest.raises(ValueError):
        table.search().paginate(-1)

    # to_page() without paginate() rejected.
    with pytest.raises(ValueError):
        table.search().to_page()

    # Legacy non-metadata terminals reject paginated queries (vector & hybrid too).
    with pytest.raises(ValueError, match="to_page"):
        table.search().paginate(2).to_arrow()
    with pytest.raises(ValueError, match="to_page"):
        table.search().paginate(2).to_batches()
    with pytest.raises(ValueError, match="to_page"):
        table.search([1.0, 0.0]).paginate(2).to_arrow()
    with pytest.raises(ValueError, match="to_page"):
        table.search(query_type="hybrid").vector([1.0, 0.0]).text("hello").paginate(
            2
        ).to_batches()

    # Plan inspection rejects paginated queries instead of running unpaginated scans.
    with pytest.raises(PaginationUnsupportedError):
        table.search().paginate(2).explain_plan()
    with pytest.raises(PaginationUnsupportedError):
        table.search().paginate(2).analyze_plan()
    with pytest.raises(PaginationUnsupportedError):
        table.search(query_type="hybrid").vector([1.0, 0.0]).text("hello").paginate(
            2
        ).explain_plan()

    # Hybrid and multi-vector search fail closed with PaginationUnsupportedError;
    # single-vector search paginates end-to-end across pages.
    vp1 = table.search([1.0, 0.0]).paginate(2).to_page()
    assert len(vp1) == 2
    assert vp1.has_more is True
    vp2 = table.search([1.0, 0.0]).paginate(2, page_token=vp1.next_page_token).to_page()
    assert len(vp2) == 1
    assert vp2.has_more is False
    assert sorted([r["id"] for r in vp1.to_list() + vp2.to_list()]) == [1, 2, 3]

    with pytest.raises(PaginationUnsupportedError):
        table.search(query_type="hybrid").vector([1.0, 0.0]).text("hello").paginate(
            2
        ).to_page()
    with pytest.raises(PaginationUnsupportedError):
        table.search([[1.0, 0.0], [0.0, 1.0]]).paginate(2).to_page()
    with pytest.raises(ValueError):
        table.search([1.0, 0.0]).limit(5).paginate(2).to_page()

    # Namespace query pushdown fails closed with PaginationUnsupportedError.
    orig_pushdown = table._uses_python_query_pushdown
    try:
        table._uses_python_query_pushdown = lambda _req: True
        with pytest.raises(PaginationUnsupportedError, match="namespace"):
            table.search().paginate(2).to_page()
    finally:
        table._uses_python_query_pushdown = orig_pushdown

    # Snapshot pinning across concurrent write, QueryMismatchError, and
    # InvalidPageTokenError.
    p1 = table.search().paginate(2).to_page()
    table.add([{"id": 4, "text": "extra", "vector": [0.5, 0.5]}])
    p2 = table.search().paginate(2, page_token=p1.next_page_token).to_page()
    assert [row["id"] for row in p2.to_list()] == [3]
    assert p2.has_more is False

    with pytest.raises(QueryMismatchError):
        table.search().where("id > 0").paginate(
            2, page_token=p1.next_page_token
        ).to_page()

    with pytest.raises(InvalidPageTokenError):
        table.search().paginate(2, page_token="not-a-valid-token").to_page()

    # Drop + recreate at same version triggers SnapshotMismatchError.
    old_version = table.version
    old_token = table.search().paginate(1).to_page().next_page_token
    db.drop_table("items")
    recreated = db.create_table(
        "items", data=[{"id": 100, "text": "new", "vector": [0.0, 0.0]}]
    )
    while recreated.version < old_version:
        recreated.add([{"id": 200, "text": "more", "vector": [1.0, 1.0]}])
    with pytest.raises(SnapshotMismatchError):
        recreated.search().paginate(1, page_token=old_token).to_page()


@pytest.mark.asyncio
async def test_async_vector_pagination_pinned_snapshot_and_max_results(tmp_path):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "vec_items",
        data=[
            {"id": 1, "vector": [0.0, 0.0]},
            {"id": 2, "vector": [1.0, 0.0]},
            {"id": 3, "vector": [2.0, 0.0]},
            {"id": 4, "vector": [3.0, 0.0]},
        ],
    )

    p1 = await table.query().nearest_to([0.0, 0.0]).paginate(2).to_page()
    assert [row["id"] for row in p1.to_list()] == [1, 2]
    assert p1.has_more is True

    # Intervening closer append must not leak into pinned page 2.
    await table.add([{"id": 99, "vector": [0.0, 0.0]}])
    p2 = (
        await table.query()
        .nearest_to([0.0, 0.0])
        .paginate(2, page_token=p1.next_page_token)
        .to_page()
    )
    assert [row["id"] for row in p2.to_list()] == [3, 4]
    assert p2.has_more is False

    capped = (
        await table.query().nearest_to([0.0, 0.0]).paginate(2, max_results=3).to_page()
    )
    assert len(capped) == 2
    assert capped.has_more is True
    capped2 = (
        await table.query()
        .nearest_to([0.0, 0.0])
        .paginate(2, page_token=capped.next_page_token, max_results=3)
        .to_page()
    )
    assert len(capped2) == 1
    assert capped2.has_more is False


@pytest.mark.asyncio
async def test_async_three_row_default_options_tokens_cancellation_and_to_page(
    tmp_path,
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "items",
        data=pa.table({"id": [10, 20, 30], "label": ["a", "b", "c"]}),
    )

    token = None
    seen_ids = []
    tokens = []
    for _ in range(3):
        query = table.query().paginate(1, page_token=token)
        async with await query.to_result() as result:
            with pytest.raises(MetadataPending):
                result.metadata()
            async for batch in result:
                seen_ids.extend(batch.column("id").to_pylist())
            meta = result.metadata()
            assert meta.total_hits is None
            tokens.append(meta.next_page_token)
            token = meta.next_page_token

    assert seen_ids == [10, 20, 30]
    assert tokens[0] is not None
    assert tokens[1] is not None
    assert tokens[2] is None

    # Early close must NOT publish next_page_token.
    result = await table.query().paginate(1).to_result()
    await result.close()
    with pytest.raises(MetadataCancelled):
        result.metadata()

    # Async to_page() + to_arrow() rejection + D1 checks.
    p1 = await table.query().paginate(2).to_page(track_total_hits=True)
    assert len(p1) == 2
    assert p1.has_more is True
    assert p1.metadata.total_hits == TotalHits(3, "eq")
    p2 = await table.query().paginate(2).page_token(p1.next_page_token).to_page()
    assert len(p2) == 1
    assert p2.has_more is False

    with pytest.raises(ValueError, match="to_page"):
        await table.query().paginate(2).to_arrow()
    with pytest.raises(ValueError, match="to_page"):
        await table.query().paginate(2).to_batches()
    with pytest.raises(ValueError):
        await table.query().limit(10).paginate(2).to_page()
    with pytest.raises(ValueError):
        await table.query().paginate(2).offset(0).to_page()
    with pytest.raises(PaginationUnsupportedError):
        await table.query().nearest_to([[1.0, 0.0], [0.0, 1.0]]).paginate(2).to_page()
    with pytest.raises(PaginationUnsupportedError):
        await table.query().paginate(2).explain_plan()
    with pytest.raises(PaginationUnsupportedError):
        await table.query().paginate(2).analyze_plan()

    # Calling page_token(None) on a reused async builder must clear the native token.
    reused = table.query().paginate(1)
    first = await reused.to_page()
    assert [row["id"] for row in first.to_list()] == [10]
    second = await reused.page_token(first.next_page_token).to_page()
    assert [row["id"] for row in second.to_list()] == [20]
    restarted = await reused.page_token(None).to_page()
    assert [row["id"] for row in restarted.to_list()] == [10]

    # Async query conversions preserve pagination state and to_query_object() keeps it.
    q_obj = (
        table.query()
        .paginate(2, page_token=first.next_page_token, max_results=5)
        .to_query_object()
    )
    assert q_obj.page_size == 2
    assert q_obj.page_token == first.next_page_token
    assert q_obj.max_results == 5

    fts_query = table.query().paginate(1).nearest_to_text("a")
    assert fts_query._page_size == 1
    assert fts_query.to_query_object().page_size == 1
    with pytest.raises(ValueError, match="to_page"):
        await fts_query.to_arrow()
    with pytest.raises(PaginationUnsupportedError):
        await table.query().paginate(1).nearest_to([[1.0, 0.0], [0.0, 1.0]]).to_page()
    with pytest.raises(ValueError):
        await table.query().paginate(1).nearest_to([1.0, 0.0]).to_page()


@pytest.mark.asyncio
async def test_continuation_schema_stability_and_blob_pandas_guard(tmp_path):
    # 1. Adding a blob v2 column in a newer version must NOT inject `_rowid`
    # into a continuation against the pre-blob snapshot.
    sync_db = lancedb.connect(tmp_path / "blob_add")
    sync_tbl = sync_db.create_table("t", data=[{"id": 1}, {"id": 2}, {"id": 3}])
    p1 = sync_tbl.search().paginate(1).to_page()
    assert p1.schema.names == ["id"]
    blob_field = pa.field(
        "image",
        pa.large_binary(),
        nullable=True,
        metadata={b"lance-encoding:blob": b"true"},
    )
    sync_tbl.add_columns(pa.schema([blob_field]))
    p2 = sync_tbl.search().paginate(1, page_token=p1.next_page_token).to_page()
    assert p2.schema.names == ["id"]
    assert "_rowid" not in p2.schema.names
    assert [row["id"] for row in p2.to_list()] == [2]

    # 2. Local disk blob table must reject sync and async `to_pandas()` on
    # paginated queries instead of bypassing into Lance scanner, and its
    # `output_schema()` must match `to_page().schema` across pages without
    # injecting an unrequested `_rowid` column.
    with pytest.raises(ValueError, match="to_page"):
        sync_tbl.search().paginate(1).to_pandas()
    async_db = await lancedb.connect_async(tmp_path / "blob_add")
    async_tbl = await async_db.open_table("t")
    with pytest.raises(ValueError, match="to_page"):
        await async_tbl.query().paginate(1).to_pandas()

    blob_q1 = async_tbl.query().paginate(1)
    blob_out_schema = await blob_q1.output_schema()
    blob_p1 = await blob_q1.to_page()
    assert blob_out_schema.names == ["id", "image"]
    assert blob_p1.schema.names == blob_out_schema.names
    blob_q2 = async_tbl.query().paginate(1, page_token=blob_p1.next_page_token)
    blob_p2 = await blob_q2.to_page()
    assert blob_p2.schema.names == blob_out_schema.names

    # Reusing an async builder after `to_arrow()` on a blob table must NOT leak
    # auto-injected `_rowid` into subsequent paginated `to_page()` or
    # `output_schema()` calls, while explicit `with_row_id()` stays preserved.
    reused_blob_q = async_tbl.query()
    _ = await reused_blob_q.to_arrow()
    reused_p1 = await reused_blob_q.paginate(1).to_page()
    assert reused_p1.schema.names == ["id", "image"]
    assert (await reused_blob_q.output_schema()).names == ["id", "image"]
    reused_p2 = (
        await async_tbl.query()
        .paginate(1, page_token=reused_p1.next_page_token)
        .to_page()
    )
    assert reused_p2.schema.names == ["id", "image"]

    explicit_q = async_tbl.query().with_row_id()
    _ = await explicit_q.to_arrow()
    explicit_p1 = await explicit_q.paginate(1).to_page()
    assert explicit_p1.schema.names == ["id", "image", "_rowid"]

    # 3. Continuation `output_schema()` matches `to_page().schema` after dropping
    # a column in a newer version, and rejects stale drop+recreate tokens.
    evo_db = await lancedb.connect_async(tmp_path / "schema_evo")
    evo_tbl = await evo_db.create_table(
        "items",
        data=pa.table({"id": [1, 2, 3], "oldcol": ["x", "y", "z"]}),
    )
    first = await evo_tbl.query().paginate(1).to_page()
    assert first.schema.names == ["id", "oldcol"]
    await evo_tbl.drop_columns(["oldcol"])
    continuation = evo_tbl.query().paginate(1, page_token=first.next_page_token)
    assert (await continuation.output_schema()).names == ["id", "oldcol"]
    second = await continuation.to_page()
    assert second.schema.names == ["id", "oldcol"]

    stale_token = first.next_page_token
    await evo_db.drop_table("items")
    recreated = await evo_db.create_table("items", data=pa.table({"new_name": [1, 2]}))
    with pytest.raises(SnapshotMismatchError):
        await recreated.query().paginate(1, page_token=stale_token).output_schema()


@pytest.mark.parametrize("pushdown", [False, True])
def test_namespace_reopened_handle_resumes_page_token(tmp_path, pushdown):
    root = tmp_path / ("pushdown" if pushdown else "plain")
    root.mkdir()
    kwargs = {}
    if pushdown:
        kwargs["namespace_client_pushdown_operations"] = ["QueryTable"]
    db = lancedb.connect_namespace("dir", {"root": str(root)}, **kwargs)
    rows = [{"id": i} for i in range(7)]
    created = db.create_table("t", rows)
    reopened = db.open_table("t")

    q1 = created.search()
    if pushdown:
        q1 = q1.batch_readahead(1)
    p1 = q1.paginate(4).to_page()
    assert p1.to_arrow()["id"].to_pylist() == [0, 1, 2, 3]
    assert p1.next_page_token is not None

    q2 = reopened.search()
    if pushdown:
        q2 = q2.batch_readahead(1)
    p2 = q2.paginate(4, page_token=p1.next_page_token).to_page()
    assert p2.to_arrow()["id"].to_pylist() == [4, 5, 6]
    assert p2.next_page_token is None

    db.drop_table("t")
    recreated = db.create_table("t", rows)
    q3 = recreated.search()
    if pushdown:
        q3 = q3.batch_readahead(1)
    with pytest.raises(SnapshotMismatchError):
        q3.paginate(4, page_token=p1.next_page_token).to_page()


def test_sync_plain_query_forwards_postfilter(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", data=[{"id": 1}, {"id": 2}, {"id": 3}])
    db.create_table("acl", data=[{"id": 1}, {"id": 2}])

    assert table.search().to_query_object().postfilter is None
    assert table.search().where("id > 0").to_query_object().postfilter is None
    assert (
        table.search().where("id > 0", prefilter=False).to_query_object().postfilter
        is True
    )

    with pytest.raises(PaginationUnsupportedError, match="postfilter"):
        table.search().where("id > 0", prefilter=False).paginate(2).to_page()

    with pytest.raises(NotImplementedError, match="prefiltering"):
        table.search().where("id IN (SELECT id FROM acl)", prefilter=False).to_list()


def test_sync_pagination_after_clearing_limit_or_offset(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", [{"id": 1}, {"id": 2}, {"id": 3}])

    for query in (
        table.search().limit(10).limit(None),
        table.search().offset(2).offset(None),
    ):
        first = query.paginate(2).to_page()
        assert first.to_list() == [{"id": 1}, {"id": 2}]
        assert first.next_page_token is not None
        last = query.page_token(first.next_page_token).to_page()
        assert last.to_list() == [{"id": 3}]
        assert last.next_page_token is None

    # Clearing one setting must not hide an explicit zero on the other.
    with pytest.raises(ValueError, match="limit"):
        table.search().limit(0).offset(None).paginate(2).to_page()
    with pytest.raises(ValueError, match="offset"):
        table.search().offset(0).limit(None).paginate(2).to_page()


def test_sync_negative_limit_rejected_with_pagination(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        data=[
            {"id": 1, "text": "hello"},
            {"id": 2, "text": "hello world"},
            {"id": 3, "text": "world"},
        ],
    )
    table.create_index("text", config=lancedb.index.FTS())

    # Non-paginated limit(-1) keeps its legacy "no limit" behavior.
    assert len(table.search().limit(-1).to_list()) == 3

    for query in [
        table.search().limit(-1).paginate(2),
        table.search().paginate(2).limit(-1),
        table.search("hello", query_type="fts").limit(-1).paginate(2),
    ]:
        with pytest.raises(ValueError, match="limit"):
            query.to_page()


@pytest.mark.asyncio
async def test_paginate_validation_error_leaves_builder_unchanged(tmp_path):
    sync_db = lancedb.connect(tmp_path / "sync")
    sync_table = sync_db.create_table("items", data=[{"id": 1}, {"id": 2}])

    sync_q = sync_table.search()
    with pytest.raises(ValueError, match="max_results"):
        sync_q.paginate(2, max_results=-1)
    with pytest.raises(TypeError, match="page_token"):
        sync_q.paginate(2, page_token=123)  # type: ignore[arg-type]
    with pytest.raises(OverflowError, match="max_results"):
        sync_q.paginate(2, max_results=2**100)
    assert not sync_q._has_pagination()
    assert sync_q.to_query_object().page_size is None
    assert [row["id"] for row in sync_q.to_list()] == [1, 2]

    async_db = await lancedb.connect_async(tmp_path / "async")
    async_table = await async_db.create_table("items", data=pa.table({"id": [1, 2]}))

    async_q = async_table.query()
    with pytest.raises(ValueError, match="max_results"):
        async_q.paginate(2, max_results=-1)
    with pytest.raises(TypeError, match="page_token"):
        async_q.paginate(2, page_token=123)  # type: ignore[arg-type]
    with pytest.raises(OverflowError, match="max_results"):
        async_q.paginate(2, max_results=2**100)
    assert not async_q._has_pagination()
    assert async_q.to_query_object().page_size is None
    assert [row["id"] for row in await async_q.to_list()] == [1, 2]

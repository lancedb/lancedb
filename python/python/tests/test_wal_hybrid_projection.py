# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""WAL-PK-FUSION: delete this file with `lancedb/_wal_hybrid.py`."""

import lancedb
import pyarrow as pa
import pytest
from lancedb._wal_hybrid import WAL_ROW_ID_UNSUPPORTED, _with_pk_columns
from lancedb.expr import Expr, col
from lancedb.index import FTS, IvfFlat
from lancedb.query import AsyncQueryBase, LanceQueryBuilder
from lancedb.rerankers import RRFReranker
from test_eager_collector import _CountingInnerProxy
from test_wal_hybrid import _install_learned_hooks, _REFUSAL, _wal_hybrid

_ALIAS_CASES = [
    pytest.param(
        {"id": "category", "text": "text"},
        "text",
        ["_rowid", "__lancedb_wal_pk_0"],
        id="dynamic",
    ),
    pytest.param(
        {"id": col("category"), "text": col("text")},
        "text",
        ["_rowid", "__lancedb_wal_pk_0"],
        id="expr",
    ),
    pytest.param(
        {"id": "category", "__lancedb_wal_pk_0": "text"},
        "__lancedb_wal_pk_0",
        ["_rowid", "__lancedb_wal_pk_1"],
        id="dynamic_collision",
    ),
    pytest.param(
        {"id": col("category"), "__lancedb_wal_pk_0": col("text")},
        "__lancedb_wal_pk_0",
        ["_rowid", "__lancedb_wal_pk_1"],
        id="expr_collision",
    ),
]
_SPECIAL_PKS = [
    pytest.param("userId", id="camel_case"),
    pytest.param("order", id="sql_keyword"),
    pytest.param("doc-id", id="hyphenated"),
    pytest.param('doc"id', id="double_quote"),
    pytest.param("with`tick", id="backtick"),
]


def _alias_pk_data(pk_name: str = "id") -> pa.Table:
    schema = pa.schema(
        [
            pa.field(
                pk_name,
                pa.string(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("category", pa.string()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    return pa.table(
        {
            pk_name: ["row1", "row2"],
            "category": ["same", "same"],
            "text": ["alpha one", "alpha two"],
            "vector": [[1.0, 0.0], [0.9, 0.1]],
        },
        schema=schema,
    )


def _refuse_sync_row_id(monkeypatch, table):
    learned = _install_learned_hooks(monkeypatch, table)
    execute_arrow = LanceQueryBuilder._execute_arrow_prepared

    def refuse(self, query, *args, **kwargs):
        if query.with_row_id:
            raise _REFUSAL
        return execute_arrow(self, query, *args, **kwargs)

    monkeypatch.setattr(LanceQueryBuilder, "_execute_arrow_prepared", refuse)
    return learned


def _refuse_async_row_id(monkeypatch, table):
    learned = _install_learned_hooks(monkeypatch, table)
    orig = AsyncQueryBase._execute_eager

    async def refuse(self, *args, **kwargs):
        if self._with_row_id is True:
            raise _REFUSAL
        return await orig(self, *args, **kwargs)

    monkeypatch.setattr(AsyncQueryBase, "_execute_eager", refuse)
    return learned


@pytest.mark.parametrize(("projection", "text_col", "forbidden"), _ALIAS_CASES)
def test_sync_wal_hybrid_aliased_pk_preserves_rows_and_alias(
    tmp_path, monkeypatch, projection, text_col, forbidden
):
    table = lancedb.connect(tmp_path).create_table("rte_alias", _alias_pk_data())
    table.create_index("text", config=FTS(with_position=True))
    learned = _refuse_sync_row_id(monkeypatch, table)
    for _ in range(2):
        res = (
            table.search(query_type="hybrid", fts_columns=["text"])
            .vector([1.0, 0.0])
            .text("alpha")
            .select(projection)
            .limit(5)
            .to_arrow()
        )
        assert learned[0] is True
        assert res.num_rows == 2
        assert res.column("id").to_pylist() == ["same", "same"]
        assert sorted(res.column(text_col).to_pylist()) == ["alpha one", "alpha two"]
        assert all(name not in res.column_names for name in forbidden)


@pytest.mark.asyncio
@pytest.mark.parametrize(("projection", "text_col", "forbidden"), _ALIAS_CASES)
async def test_async_wal_hybrid_aliased_pk_preserves_rows_and_alias(
    tmp_path, monkeypatch, projection, text_col, forbidden
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("rte_alias_async", _alias_pk_data())
    await table.create_index("text", config=FTS(with_position=True))
    _refuse_async_row_id(monkeypatch, table)
    for _ in range(2):
        query = (
            table.vector_search([1.0, 0.0])
            .nearest_to_text("alpha")
            .select(projection)
            .limit(5)
        )
        proxy = _CountingInnerProxy(query._inner, wrap_children=True)
        query._inner = proxy
        res = await query.to_arrow()
        assert res.num_rows == 2
        assert res.column("id").to_pylist() == ["same", "same"]
        assert sorted(res.column(text_col).to_pylist()) == ["alpha one", "alpha two"]
        assert all(name not in res.column_names for name in forbidden)
        assert proxy.to_query_request_calls == 0


@pytest.mark.parametrize("pk_name", _SPECIAL_PKS[:-1])
def test_sync_native_rte_hybrid_special_pk_list_projection(tmp_path, pk_name):
    table = lancedb.connect(tmp_path).create_table(
        "rte_special_list", _alias_pk_data(pk_name)
    )
    table.create_index("text", config=FTS(with_position=True), name="text_idx")
    table.create_index("vector", config=IvfFlat(num_partitions=1), name="vector_idx")
    table.enable_rte(
        lancedb.RTEWriteSpec.unsharded().with_maintained_indexes(
            ["text_idx", "vector_idx"]
        )
    )
    res = (
        table.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select(["text"])
        .limit(5)
        .to_arrow()
    )
    assert res.num_rows == 2
    assert res.column_names == ["text", "_relevance_score"]
    assert sorted(res.column("text").to_pylist()) == ["alpha one", "alpha two"]


@pytest.mark.parametrize("pk_name", _SPECIAL_PKS)
@pytest.mark.parametrize(
    ("projection", "expected"),
    [
        (["text"], ["text"]),
        ({"t": "text"}, ["t"]),
        ({"t": col("text")}, ["t"]),
        ({"t": col("text"), "u": "text"}, ["t", "u"]),
    ],
    ids=["list", "dynamic", "expr", "mixed"],
)
def test_sync_wal_hybrid_special_pk_projections(
    tmp_path, monkeypatch, pk_name, projection, expected
):
    table = lancedb.connect(tmp_path).create_table(
        "rte_special_pk", _alias_pk_data(pk_name)
    )
    table.create_index("text", config=FTS(with_position=True))
    _refuse_sync_row_id(monkeypatch, table)
    res = (
        table.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    assert res.num_rows == 2
    assert res.column_names == [*expected, "_relevance_score"]
    assert sorted(res.column(expected[0]).to_pylist()) == ["alpha one", "alpha two"]


@pytest.mark.asyncio
@pytest.mark.parametrize("pk_name", _SPECIAL_PKS)
@pytest.mark.parametrize(
    ("projection", "expected"),
    [(["text"], "text"), ({"t": "text"}, "t"), ({"t": col("text")}, "t")],
    ids=["list", "dynamic", "expr"],
)
async def test_async_wal_hybrid_special_pk_projections(
    tmp_path, monkeypatch, pk_name, projection, expected
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("rte_special_pk_async", _alias_pk_data(pk_name))
    await table.create_index("text", config=FTS(with_position=True))
    _refuse_async_row_id(monkeypatch, table)
    res = (
        await table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    assert res.num_rows == 2
    assert res.column_names == [expected, "_relevance_score"]
    assert sorted(res.column(expected).to_pylist()) == ["alpha one", "alpha two"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "projection",
    [
        {"userId": "category", "t": "text"},
        {"userId": col("category"), "t": col("text")},
    ],
    ids=["dynamic", "expr"],
)
async def test_wal_hybrid_composite_pk_shadow_and_special_names(
    tmp_path, monkeypatch, projection
):
    def pk_meta(pos: bytes):
        return {b"lance-schema:unenforced-primary-key:position": pos}

    data = pa.table(
        {
            "userId": ["u1", "u1"],
            "order": ["o1", "o2"],
            "category": ["same", "same"],
            "text": ["alpha one", "alpha two"],
            "vector": [[1.0, 0.0], [0.9, 0.1]],
        },
        schema=pa.schema(
            [
                pa.field("userId", pa.string(), nullable=False, metadata=pk_meta(b"1")),
                pa.field("order", pa.string(), nullable=False, metadata=pk_meta(b"2")),
                pa.field("category", pa.string()),
                pa.field("text", pa.string()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ]
        ),
    )
    sync_tbl = lancedb.connect(tmp_path / "s").create_table("rte_comp", data)
    sync_tbl.create_index("text", config=FTS(with_position=True))
    _refuse_sync_row_id(monkeypatch, sync_tbl)
    sync_res = (
        sync_tbl.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    db = await lancedb.connect_async(tmp_path / "a")
    async_tbl = await db.create_table("rte_comp_async", data)
    await async_tbl.create_index("text", config=FTS(with_position=True))
    _refuse_async_row_id(monkeypatch, async_tbl)
    async_res = (
        await async_tbl.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    for res in (sync_res, async_res):
        assert res.num_rows == 2
        assert res.column_names == ["userId", "t", "_relevance_score"]
        assert res.column("userId").to_pylist() == ["same", "same"]
        assert sorted(res.column("t").to_pylist()) == ["alpha one", "alpha two"]


def test_wal_hybrid_injects_raw_pk_names_without_quoting():
    for pk_name in ("id", "userId", "order", "doc-id", 'doc"id', "with`tick"):
        cols, injected, stamp = _with_pk_columns({"t": "text"}, [pk_name])
        assert cols == {"t": "text", pk_name: pk_name}
        assert injected == stamp == [pk_name]
    cols, injected, stamp = _with_pk_columns(
        [("id", "category"), ("__lancedb_wal_pk_0", "text")], ["id"]
    )
    assert cols == {
        "id": "category",
        "__lancedb_wal_pk_0": "text",
        "__lancedb_wal_pk_1": "id",
    }
    assert injected == stamp == ["__lancedb_wal_pk_1"]


@pytest.mark.parametrize("pk_name", ["id", "order"])
@pytest.mark.parametrize(
    ("proj_kind", "shadowed"),
    [
        ("dynamic", False),
        ("expr", False),
        ("dynamic_shadow", True),
        ("expr_shadow", True),
    ],
)
def test_sync_wal_hybrid_injected_pk_ignores_backtick_named_sibling(
    tmp_path, monkeypatch, pk_name, proj_kind, shadowed
):
    sibling = f"`{pk_name}`"
    data = _alias_pk_data(pk_name).append_column(sibling, pa.array(["same", "same"]))
    table = lancedb.connect(tmp_path).create_table("collision_sync", data)
    table.create_index("text", config=FTS(with_position=True))
    _refuse_sync_row_id(monkeypatch, table)
    projections = {
        "dynamic": ({"t": "text"}, ["t"]),
        "expr": ({"t": col("text")}, ["t"]),
        "dynamic_shadow": ({pk_name: "category", "t": "text"}, [pk_name, "t"]),
        "expr_shadow": ({pk_name: col("category"), "t": col("text")}, [pk_name, "t"]),
    }
    projection, expected_cols = projections[proj_kind]
    res = (
        table.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    assert res.num_rows == 2
    assert res.column_names == [*expected_cols, "_relevance_score"]
    assert sorted(res.column("t").to_pylist()) == ["alpha one", "alpha two"]
    if shadowed:
        assert res.column(pk_name).to_pylist() == ["same", "same"]


@pytest.mark.asyncio
@pytest.mark.parametrize("pk_name", ["id", "order"])
@pytest.mark.parametrize(
    ("proj_kind", "shadowed"),
    [
        ("dynamic", False),
        ("expr", False),
        ("dynamic_shadow", True),
        ("expr_shadow", True),
    ],
)
async def test_async_wal_hybrid_injected_pk_ignores_backtick_named_sibling(
    tmp_path, monkeypatch, pk_name, proj_kind, shadowed
):
    sibling = f"`{pk_name}`"
    data = _alias_pk_data(pk_name).append_column(sibling, pa.array(["same", "same"]))
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("collision_async", data)
    await table.create_index("text", config=FTS(with_position=True))
    _refuse_async_row_id(monkeypatch, table)
    projections = {
        "dynamic": ({"t": "text"}, ["t"]),
        "expr": ({"t": col("text")}, ["t"]),
        "dynamic_shadow": ({pk_name: "category", "t": "text"}, [pk_name, "t"]),
        "expr_shadow": ({pk_name: col("category"), "t": col("text")}, [pk_name, "t"]),
    }
    projection, expected_cols = projections[proj_kind]
    res = (
        await table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    assert res.num_rows == 2
    assert res.column_names == [*expected_cols, "_relevance_score"]
    assert sorted(res.column("t").to_pylist()) == ["alpha one", "alpha two"]
    if shadowed:
        assert res.column(pk_name).to_pylist() == ["same", "same"]


def test_wal_hybrid_expr_injection_and_empty_results():
    builder = _wal_hybrid(columns={"id": col("category"), "text": col("text")})
    builder._create_query_builders()
    assert builder._pk_fusion.injected == ["__lancedb_wal_pk_0"]
    assert builder._pk_fusion.stamp_columns == ["__lancedb_wal_pk_0"]
    for leg in (builder._vector_query, builder._fts_query):
        assert isinstance(leg._columns["id"], Expr)
        assert isinstance(leg._columns["text"], Expr)
        assert leg._columns["__lancedb_wal_pk_0"] == "id"

    def empty(score_col: str) -> pa.Table:
        return pa.table(
            {
                "id": pa.array([], pa.string()),
                "text": pa.array([], pa.string()),
                "__lancedb_wal_pk_0": pa.array([], pa.string()),
                score_col: pa.array([], pa.float32()),
            }
        )

    vec_s, fts_s = builder._pk_fusion.stamp(empty("_distance"), empty("_score"))
    assert builder._pk_fusion.strip(vec_s).column_names == ["id", "text", "_distance"]
    assert fts_s.num_rows == 0
    all_b = _wal_hybrid()
    all_b._create_query_builders()
    assert all_b._pk_fusion.injected == []
    assert all_b._pk_fusion.stamp_columns == ["id"]


_ROW_ID_ALIAS_CASES = [
    pytest.param(
        {"_rowid": "category", "t": "text"},
        ["_rowid", "t"],
        "t",
        ["__lancedb_hybrid_row_id", "__lancedb_wal_pk_0", "id"],
        id="dynamic",
    ),
    pytest.param(
        {"_rowid": col("category"), "t": col("text")},
        ["_rowid", "t"],
        "t",
        ["__lancedb_hybrid_row_id", "__lancedb_wal_pk_0", "id"],
        id="expr",
    ),
    pytest.param(
        {"_rowid": col("category"), "t": "text"},
        ["_rowid", "t"],
        "t",
        ["__lancedb_hybrid_row_id", "__lancedb_wal_pk_0", "id"],
        id="mixed_expr_str",
    ),
    pytest.param(
        {"_rowid": "category", "t": col("text")},
        ["_rowid", "t"],
        "t",
        ["__lancedb_hybrid_row_id", "__lancedb_wal_pk_0", "id"],
        id="mixed_str_expr",
    ),
    pytest.param(
        {"_rowid": "category", "__lancedb_hybrid_row_id": "text"},
        ["_rowid", "__lancedb_hybrid_row_id"],
        "__lancedb_hybrid_row_id",
        ["__lancedb_hybrid_row_id_", "__lancedb_wal_pk_0", "id"],
        id="dynamic_alias_collision",
    ),
    pytest.param(
        {"_rowid": col("category"), "__lancedb_hybrid_row_id": col("text")},
        ["_rowid", "__lancedb_hybrid_row_id"],
        "__lancedb_hybrid_row_id",
        ["__lancedb_hybrid_row_id_", "__lancedb_wal_pk_0", "id"],
        id="expr_alias_collision",
    ),
    pytest.param(
        {"_rowid": "category", "id": "text"},
        ["_rowid", "id"],
        "id",
        ["__lancedb_hybrid_row_id", "__lancedb_wal_pk_0"],
        id="dynamic_pk_shadow",
    ),
    pytest.param(
        {"_rowid": col("category"), "id": col("text")},
        ["_rowid", "id"],
        "id",
        ["__lancedb_hybrid_row_id", "__lancedb_wal_pk_0"],
        id="expr_pk_shadow",
    ),
]


def _distinct_category_pk_data(pk_name: str = "id") -> pa.Table:
    schema = pa.schema(
        [
            pa.field(
                pk_name,
                pa.string(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("category", pa.string()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    return pa.table(
        {
            pk_name: ["row1", "row2"],
            "category": ["cat1", "cat2"],
            "text": ["alpha one", "alpha two"],
            "vector": [[1.0, 0.0], [0.9, 0.1]],
        },
        schema=schema,
    )


@pytest.mark.parametrize(
    ("projection", "expected_cols", "text_col", "forbidden"), _ROW_ID_ALIAS_CASES
)
def test_sync_wal_hybrid_aliased_row_id_preserves_values_and_order(
    tmp_path, monkeypatch, projection, expected_cols, text_col, forbidden
):
    table = lancedb.connect(tmp_path).create_table(
        "rte_rowid_alias_sync", _distinct_category_pk_data()
    )
    table.create_index("text", config=FTS(with_position=True))
    learned = _refuse_sync_row_id(monkeypatch, table)
    for _ in range(2):
        query = (
            table.search(query_type="hybrid", fts_columns=["text"])
            .vector([1.0, 0.0])
            .text("alpha")
            .select(projection)
            .limit(5)
        )
        res = query.to_arrow()
        assert learned[0] is True
        assert res.num_rows == 2
        assert res.column_names == [*expected_cols, "_relevance_score"]
        assert sorted(
            zip(res.column("_rowid").to_pylist(), res.column(text_col).to_pylist())
        ) == [("cat1", "alpha one"), ("cat2", "alpha two")]
        assert all(name not in res.column_names for name in forbidden)
        assert query.to_batches(1).read_all().equals(res)

    all_scores = (
        table.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select(projection)
        .rerank(RRFReranker(return_score="all"))
        .limit(5)
        .to_arrow()
    )
    assert all_scores.num_rows == 2
    assert all_scores.column_names == [
        *expected_cols,
        "_distance",
        "_score",
        "_relevance_score",
    ]
    assert sorted(
        zip(
            all_scores.column("_rowid").to_pylist(),
            all_scores.column(text_col).to_pylist(),
        )
    ) == [("cat1", "alpha one"), ("cat2", "alpha two")]

    empty = (
        table.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .where("text = 'missing'")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    assert empty.num_rows == 0
    assert empty.column_names == [*expected_cols, "_relevance_score"]
    assert empty.schema.field("_rowid").type == pa.string()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("projection", "expected_cols", "text_col", "forbidden"), _ROW_ID_ALIAS_CASES
)
async def test_async_wal_hybrid_aliased_row_id_preserves_values_and_order(
    tmp_path, monkeypatch, projection, expected_cols, text_col, forbidden
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("rte_rowid_alias_async", _distinct_category_pk_data())
    await table.create_index("text", config=FTS(with_position=True))
    _refuse_async_row_id(monkeypatch, table)
    for _ in range(2):
        query = (
            table.vector_search([1.0, 0.0])
            .nearest_to_text("alpha")
            .select(projection)
            .limit(5)
        )
        proxy = _CountingInnerProxy(query._inner, wrap_children=True)
        query._inner = proxy
        res = await query.to_arrow()
        assert res.num_rows == 2
        assert res.column_names == [*expected_cols, "_relevance_score"]
        assert sorted(
            zip(res.column("_rowid").to_pylist(), res.column(text_col).to_pylist())
        ) == [("cat1", "alpha one"), ("cat2", "alpha two")]
        assert all(name not in res.column_names for name in forbidden)
        assert proxy.to_query_request_calls == 0
        reader = await query.to_batches(max_batch_length=1)
        assert pa.Table.from_batches(
            await reader.read_all(), schema=reader.schema
        ).equals(res)

    all_scores = (
        await table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select(projection)
        .rerank(RRFReranker(return_score="all"))
        .limit(5)
        .to_arrow()
    )
    assert all_scores.num_rows == 2
    assert all_scores.column_names == [
        *expected_cols,
        "_distance",
        "_score",
        "_relevance_score",
    ]
    assert sorted(
        zip(
            all_scores.column("_rowid").to_pylist(),
            all_scores.column(text_col).to_pylist(),
        )
    ) == [("cat1", "alpha one"), ("cat2", "alpha two")]

    empty = (
        await table.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .where("text = 'missing'")
        .select(projection)
        .limit(5)
        .to_arrow()
    )
    assert empty.num_rows == 0
    assert empty.column_names == [*expected_cols, "_relevance_score"]
    assert empty.schema.field("_rowid").type == pa.string()


@pytest.mark.asyncio
async def test_wal_hybrid_aliased_row_id_avoids_pk_named_internal_prefix(
    tmp_path, monkeypatch
):
    data = _distinct_category_pk_data("__lancedb_hybrid_row_id")
    sync_tbl = lancedb.connect(tmp_path / "s").create_table("rte_prefix_pk_sync", data)
    sync_tbl.create_index("text", config=FTS(with_position=True))
    _refuse_sync_row_id(monkeypatch, sync_tbl)
    sync_res = (
        sync_tbl.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select({"_rowid": "category", "t": "text"})
        .limit(5)
        .to_arrow()
    )

    db = await lancedb.connect_async(tmp_path / "a")
    async_tbl = await db.create_table("rte_prefix_pk_async", data)
    await async_tbl.create_index("text", config=FTS(with_position=True))
    _refuse_async_row_id(monkeypatch, async_tbl)
    async_res = (
        await async_tbl.vector_search([1.0, 0.0])
        .nearest_to_text("alpha")
        .select({"_rowid": col("category"), "t": col("text")})
        .limit(5)
        .to_arrow()
    )

    for res in (sync_res, async_res):
        assert res.num_rows == 2
        assert res.column_names == ["_rowid", "t", "_relevance_score"]
        assert sorted(
            zip(res.column("_rowid").to_pylist(), res.column("t").to_pylist())
        ) == [("cat1", "alpha one"), ("cat2", "alpha two")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "projection",
    [
        {"_rowid": "_rowid", "t": "text"},
        {"_rowid": "`_rowid`", "t": "text"},
        {"_rowid": col("_rowid"), "t": col("text")},
    ],
    ids=["raw", "backtick", "expr"],
)
async def test_wal_hybrid_identity_row_id_projection_still_refused(
    tmp_path, monkeypatch, projection
):
    data = _distinct_category_pk_data()
    sync_tbl = lancedb.connect(tmp_path / "s").create_table("rte_id_sync", data)
    sync_tbl.create_index("text", config=FTS(with_position=True))
    _refuse_sync_row_id(monkeypatch, sync_tbl)
    with pytest.raises(NotImplementedError, match="use_rte") as sync_err:
        (
            sync_tbl.search(query_type="hybrid", fts_columns=["text"])
            .vector([1.0, 0.0])
            .text("alpha")
            .select(projection)
            .limit(5)
            .to_arrow()
        )
    assert str(sync_err.value) == WAL_ROW_ID_UNSUPPORTED

    db = await lancedb.connect_async(tmp_path / "a")
    async_tbl = await db.create_table("rte_id_async", data)
    await async_tbl.create_index("text", config=FTS(with_position=True))
    _refuse_async_row_id(monkeypatch, async_tbl)
    with pytest.raises(NotImplementedError, match="use_rte") as async_err:
        await (
            async_tbl.vector_search([1.0, 0.0])
            .nearest_to_text("alpha")
            .select(projection)
            .limit(5)
            .to_arrow()
        )
    assert str(async_err.value) == WAL_ROW_ID_UNSUPPORTED


def test_wal_hybrid_strip_preserves_schema_metadata_when_restoring_row_id():
    builder = _wal_hybrid(columns={"_rowid": "category", "t": "text"})
    builder._create_query_builders()
    assert builder._pk_fusion.row_id_alias == "__lancedb_hybrid_row_id"
    schema = pa.schema(
        [
            pa.field("__lancedb_hybrid_row_id", pa.string()),
            pa.field("t", pa.string()),
            pa.field("id", pa.string()),
            pa.field("_rowid", pa.uint64()),
            pa.field("_relevance_score", pa.float32()),
        ],
        metadata={b"lancedb:query_version": b"7"},
    )
    table = pa.table(
        {
            "__lancedb_hybrid_row_id": ["cat1"],
            "t": ["alpha"],
            "id": ["row1"],
            "_rowid": pa.array([0], type=pa.uint64()),
            "_relevance_score": pa.array([1.0], type=pa.float32()),
        },
        schema=schema,
    )
    stripped = builder._pk_fusion.strip(table)
    assert stripped.column_names == ["_rowid", "t", "_relevance_score"]
    assert stripped.column("_rowid").to_pylist() == ["cat1"]
    assert stripped.schema.metadata == {b"lancedb:query_version": b"7"}


@pytest.mark.parametrize(
    "source",
    [
        "_ROWID",
        "(_rowid)",
        "(`_rowid`)",
        "_rowid /* hi */",
        "_rowid -- hi\n",
        "/* outer /* inner */ outer */ (( _ROWID )) /* b */",
    ],
)
@pytest.mark.asyncio
async def test_wal_hybrid_refuses_sql_row_id_identity_variants(tmp_path, source):
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            pa.field(
                "id",
                pa.string(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    tbl = db.create_table(
        "t",
        pa.table(
            {
                "id": ["row1", "row2"],
                "text": ["alpha one", "alpha two"],
                "vector": [[1.0, 0.0], [0.9, 0.1]],
            },
            schema=schema,
        ),
    )
    tbl.create_index("text", config=FTS(with_position=True))
    tbl._hybrid_pk_fusion_learned = lambda: True

    with pytest.raises(NotImplementedError) as sync_err:
        (
            tbl.search(query_type="hybrid", fts_columns=["text"])
            .vector([1.0, 0.0])
            .text("alpha")
            .select({"_rowid": source})
            .limit(5)
            .to_arrow()
        )
    assert str(sync_err.value) == WAL_ROW_ID_UNSUPPORTED

    adb = await lancedb.connect_async(tmp_path)
    atbl = await adb.open_table("t")
    atbl._hybrid_pk_fusion_learned = lambda: True
    with pytest.raises(NotImplementedError) as async_err:
        await (
            atbl.vector_search([1.0, 0.0])
            .nearest_to_text("alpha", columns=["text"])
            .select({"_rowid": source})
            .limit(5)
            .to_arrow()
        )
    assert str(async_err.value) == WAL_ROW_ID_UNSUPPORTED


@pytest.mark.parametrize(
    "source,expected",
    [
        ("_ROWID", ["u1", "u2"]),
        ("(_rowid)", ["p1", "p2"]),
        ("`_ROWID`", ["u1", "u2"]),
        (col("_ROWID"), ["u1", "u2"]),
        ("'_rowid'", ["_rowid", "_rowid"]),
        ('"_rowid"', ["_rowid", "_rowid"]),
        ('("_rowid")', ["_rowid", "_rowid"]),
    ],
)
@pytest.mark.asyncio
async def test_wal_hybrid_preserves_literal_rowid_like_columns_and_literals(
    tmp_path, source, expected
):
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            pa.field(
                "id",
                pa.string(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("_ROWID", pa.string()),
            pa.field("(_rowid)", pa.string()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    tbl = db.create_table(
        "t",
        pa.table(
            {
                "id": ["row1", "row2"],
                "_ROWID": ["u1", "u2"],
                "(_rowid)": ["p1", "p2"],
                "text": ["alpha one", "alpha two"],
                "vector": [[1.0, 0.0], [0.9, 0.1]],
            },
            schema=schema,
        ),
    )
    tbl.create_index("text", config=FTS(with_position=True))
    tbl._hybrid_pk_fusion_learned = lambda: True

    sync_res = (
        tbl.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select({"_rowid": source, "t": "text"})
        .limit(5)
        .to_arrow()
    )
    assert sync_res.column_names == ["_rowid", "t", "_relevance_score"]
    assert sorted(sync_res.column("_rowid").to_pylist()) == sorted(expected)

    adb = await lancedb.connect_async(tmp_path)
    atbl = await adb.open_table("t")
    atbl._hybrid_pk_fusion_learned = lambda: True
    async_res = await (
        atbl.vector_search([1.0, 0.0])
        .nearest_to_text("alpha", columns=["text"])
        .select({"_rowid": source, "t": "text"})
        .limit(5)
        .to_arrow()
    )
    assert async_res.column_names == ["_rowid", "t", "_relevance_score"]
    assert sorted(async_res.column("_rowid").to_pylist()) == sorted(expected)


@pytest.mark.parametrize("blob_mode", ["lazy", "bytes", "descriptions"])
@pytest.mark.asyncio
async def test_wal_hybrid_rowid_alias_survives_blob_modes(tmp_path, blob_mode):
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            pa.field(
                "id",
                pa.string(),
                nullable=False,
                metadata={b"lance-schema:unenforced-primary-key:position": b"1"},
            ),
            pa.field("category", pa.string()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    tbl = db.create_table(
        "t",
        pa.table(
            {
                "id": ["row1", "row2"],
                "category": ["cat1", "cat2"],
                "text": ["alpha one", "alpha two"],
                "vector": [[1.0, 0.0], [0.9, 0.1]],
            },
            schema=schema,
        ),
    )
    tbl.create_index("text", config=FTS(with_position=True))
    tbl._hybrid_pk_fusion_learned = lambda: True

    sync_arrow = (
        tbl.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select({"_rowid": "category", "t": "text"})
        .limit(5)
        .to_arrow(blob_mode=blob_mode)
    )
    assert sync_arrow.column_names == ["_rowid", "t", "_relevance_score"]
    assert sorted(sync_arrow.column("_rowid").to_pylist()) == ["cat1", "cat2"]

    sync_batches = (
        tbl.search(query_type="hybrid", fts_columns=["text"])
        .vector([1.0, 0.0])
        .text("alpha")
        .select({"_rowid": "category", "t": "text"})
        .limit(5)
        .to_batches(blob_mode=blob_mode)
        .read_all()
    )
    assert sync_batches.column_names == ["_rowid", "t", "_relevance_score"]
    assert sorted(sync_batches.column("_rowid").to_pylist()) == ["cat1", "cat2"]

    adb = await lancedb.connect_async(tmp_path)
    atbl = await adb.open_table("t")
    atbl._hybrid_pk_fusion_learned = lambda: True
    async_arrow = await (
        atbl.vector_search([1.0, 0.0])
        .nearest_to_text("alpha", columns=["text"])
        .select({"_rowid": "category", "t": "text"})
        .limit(5)
        .to_arrow(blob_mode=blob_mode)
    )
    assert async_arrow.column_names == ["_rowid", "t", "_relevance_score"]
    assert sorted(async_arrow.column("_rowid").to_pylist()) == ["cat1", "cat2"]

    async_reader = await (
        atbl.vector_search([1.0, 0.0])
        .nearest_to_text("alpha", columns=["text"])
        .select({"_rowid": "category", "t": "text"})
        .limit(5)
        .to_batches(blob_mode=blob_mode)
    )
    async_batches = pa.Table.from_batches(
        await async_reader.read_all(), schema=async_reader.schema
    )
    assert async_batches.column_names == ["_rowid", "t", "_relevance_score"]
    assert sorted(async_batches.column("_rowid").to_pylist()) == ["cat1", "cat2"]

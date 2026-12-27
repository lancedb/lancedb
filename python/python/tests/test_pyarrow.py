# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from packaging.version import Version

import lancedb
from lancedb.integrations.pyarrow import PyarrowDatasetAdapter, PyarrowScannerAdapter


def test_dataset_adapter(tmp_path):
    data = pa.table({"x": [1, 2, 3, 4], "y": [5, 6, 7, 8]})
    conn = lancedb.connect(tmp_path)
    tbl = conn.create_table("test", data)

    adapter = PyarrowDatasetAdapter(tbl)

    assert adapter.count_rows() == 4
    assert adapter.count_rows("x > 2") == 2
    assert adapter.schema == data.schema
    assert adapter.head(2) == data.slice(0, 2)
    assert adapter.to_table() == data
    assert adapter.to_batches().read_all() == data
    assert adapter.scanner().to_table() == data
    assert adapter.scanner().to_batches().read_all() == data

    assert adapter.scanner().projected_schema == data.schema
    assert adapter.scanner(columns=["x"]).projected_schema == pa.schema(
        [data.schema.field("x")]
    )
    assert adapter.scanner(columns=["x"]).to_table() == pa.table({"x": [1, 2, 3, 4]})

    # Make sure we bypass the limit
    data = pa.table({"x": range(100)})
    tbl = conn.create_table("test2", data)

    adapter = PyarrowDatasetAdapter(tbl)

    assert adapter.count_rows() == 100
    assert adapter.to_table().num_rows == 100
    assert adapter.head(10).num_rows == 10

    # Empty table
    tbl = conn.create_table("test3", None, schema=pa.schema({"x": pa.int64()}))
    adapter = PyarrowDatasetAdapter(tbl)

    assert adapter.count_rows() == 0
    assert adapter.to_table().num_rows == 0
    assert adapter.head(10).num_rows == 0

    assert adapter.scanner().projected_schema == pa.schema({"x": pa.int64()})


def test_dataset_adapter_expression_filter(tmp_path):
    data = pa.table({"x": [1, 2, 3, 4], "y": [5, 6, 7, 8]})
    conn = lancedb.connect(tmp_path)
    tbl = conn.create_table("test", data)

    adapter = PyarrowDatasetAdapter(tbl)
    filt = pc.field("x") > 2

    assert adapter.count_rows(filt) == 2
    assert adapter.to_table(filter=filt) == data.slice(2, 2)
    assert adapter.head(1, filter=filt) == data.slice(2, 1)
    # The filter can reference a column that is not projected
    assert adapter.to_table(columns=["y"], filter=filt) == pa.table({"y": [7, 8]})
    assert adapter.scanner(filter=filt).count_rows() == 2


def test_dataset_adapter_head_zero(tmp_path):
    data = pa.table({"x": [1, 2, 3, 4], "y": [5, 6, 7, 8]})
    conn = lancedb.connect(tmp_path)
    tbl = conn.create_table("test", data)
    adapter = PyarrowDatasetAdapter(tbl)

    for filt in ("x > 2", pc.field("x") > 2):
        result = adapter.head(0, columns=["y"], filter=filt)
        assert result.num_rows == 0
        assert result.schema == adapter.head(1, columns=["y"], filter=filt).schema

        scanner = adapter.scanner(columns=["y"], filter=filt)
        result = scanner.head(0)
        assert result.num_rows == 0
        assert result.schema == scanner.head(1).schema


@pytest.mark.parametrize("use_scanner", [False, True])
@pytest.mark.parametrize("nested", [False, True])
def test_dataset_adapter_expression_head_zero_blob_schema(
    tmp_path, use_scanner, nested
):
    blob = (
        pa.field("payload", pa.struct([lancedb.blob("image")]))
        if nested
        else lancedb.blob("payload")
    )
    schema = pa.schema([pa.field("id", pa.int64()), blob])
    table = lancedb.connect(tmp_path).create_table("test", schema=schema)
    payload = {"image": b"hello"} if nested else b"hello"
    table.add(pa.table({"id": [1], "payload": [payload]}))
    dataset = PyarrowDatasetAdapter(table)
    filt = pc.field("id") > 0

    def head(n):
        if use_scanner:
            return dataset.scanner(columns=["payload"], filter=filt).head(n)
        return dataset.head(n, columns=["payload"], filter=filt)

    expected = head(1).schema
    assert head(0).schema == expected


@pytest.mark.parametrize("nested", [False, True])
def test_dataset_adapter_schema_matches_blob_scan(tmp_path, nested):
    blob = lancedb.blob("payload")
    if nested:
        blob = pa.field("payload", pa.struct([lancedb.blob("image")]))
    schema = pa.schema([pa.field("id", pa.int64()), blob])
    table = lancedb.connect(tmp_path).create_table("test", schema=schema)
    payloads = [{"image": b"hello"} if nested else b"hello", None]
    table.add(pa.table({"id": [1, 2], "payload": payloads}))

    dataset = PyarrowDatasetAdapter(table)
    assert dataset.schema == dataset.to_table().schema

    frame = table.to_polars().collect().sort("id")
    assert frame["id"].to_list() == [1, 2]
    descriptors = frame["payload"].to_list()
    first = descriptors[0]["image"] if nested else descriptors[0]
    assert first["size"] == 5


@pytest.mark.parametrize("filt", [None, "id > 0", pc.field("id") > 0])
@pytest.mark.parametrize(
    "columns",
    [["image"], ["_rowid", "image"], ["image", "_rowid", "id"], ["id"], ["_rowid"]],
)
def test_dataset_adapter_returns_requested_blob_columns(tmp_path, columns, filt):
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = lancedb.connect(tmp_path).create_table("test", schema=schema)
    table.add(pa.table({"id": [1, 2], "image": [b"cat", b"horse"]}))
    dataset = PyarrowDatasetAdapter(table)
    expected = dataset.to_table().select(columns)

    options = {"columns": columns, "filter": filt}
    assert dataset.to_table(**options) == expected
    assert dataset.head(1, **options) == expected.slice(0, 1)
    assert dataset.head(0, **options).schema == expected.schema
    scanner = dataset.scanner(**options)
    assert scanner.projected_schema == expected.schema
    with scanner.to_reader() as reader:
        assert reader.schema == expected.schema
        assert reader.read_all() == expected

    frame = table.to_polars().select(columns).collect()
    assert frame.columns == columns


@pytest.mark.parametrize("use_scanner", [False, True])
def test_dataset_adapter_expression_head_zero_row_id_filter(tmp_path, use_scanner):
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("payload")])
    table = lancedb.connect(tmp_path).create_table("test", schema=schema)
    table.add([{"id": 1, "payload": b"one"}])
    dataset = PyarrowDatasetAdapter(table)
    filt = pc.field("_rowid") >= 0

    def head(n):
        if use_scanner:
            return dataset.scanner(columns=["id"], filter=filt).head(n)
        return dataset.head(n, columns=["id"], filter=filt)

    expected = head(1).schema
    assert head(0).schema == expected


def test_dataset_adapter_projected_schema_does_not_evaluate_filter(tmp_path):
    data = pa.table({"raw": ["bad"], "id": [1]})
    table = lancedb.connect(tmp_path).create_table("test", data)
    filt = pc.field("raw").cast(pa.int64()) > 0

    expected = pa.dataset.dataset(data).scanner(columns=["id"], filter=filt)
    scanner = PyarrowDatasetAdapter(table).scanner(columns=["id"], filter=filt)
    assert scanner.projected_schema == expected.projected_schema


def test_dataset_adapter_expression_head_zero_does_not_consume_batches():
    schema = pa.schema({"x": pa.int64()})
    reads = []

    def batches():
        for i in range(64):
            reads.append(i)
            yield pa.record_batch([[i]], schema=schema)

    class Query:
        def limit(self, _):
            return self

        def to_batches(self, **_):
            return pa.RecordBatchReader.from_batches(schema, batches())

    table = SimpleNamespace(
        search=Query,
        schema=schema,
        _table=SimpleNamespace(_inner=SimpleNamespace(_is_native=lambda: True)),
    )
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") < 0)

    assert scanner.head(0).schema == schema
    assert reads == []

    for columns, filt in [
        (["missing"], pc.field("x") < 0),
        (None, pc.field("missing") < 0),
    ]:
        with pytest.raises(pa.ArrowInvalid) as head_one_error:
            PyarrowScannerAdapter(table, columns=columns, filter=filt).head(1)
        with pytest.raises(pa.ArrowInvalid) as head_zero_error:
            PyarrowScannerAdapter(table, columns=columns, filter=filt).head(0)
        assert head_zero_error.type is head_one_error.type


def test_dataset_adapter_expression_head_zero_does_not_query_namespace():
    rows = pa.table({"x": range(64)})
    table = lancedb.connect("memory://").create_table("test", rows)
    requests = []

    class Namespace:
        def query_table(self, request):
            result = rows.slice(0, request.k)
            requests.append((request.k, len(result)))
            out = pa.BufferOutputStream()
            with pa.ipc.new_file(out, rows.schema) as writer:
                writer.write_table(result)
            return out.getvalue().to_pybytes()

    table._namespace_client = Namespace()
    table._pushdown_operations = {"QueryTable"}
    adapter = PyarrowDatasetAdapter(table)
    filt = pc.field("x") < 0

    assert adapter.head(0, filter=filt).num_rows == 0
    assert adapter.scanner(filter=filt).head(0).num_rows == 0
    assert requests == []


@pytest.mark.parametrize("use_scanner", [False, True])
def test_dataset_adapter_expression_head_zero_skips_filter_evaluation(
    tmp_path, use_scanner
):
    # PyArrow returns the projected empty table without evaluating the filter,
    # so a value the filter cannot cast must not break a schema probe.
    data = pa.table({"raw": ["bad"], "id": [1]})
    tbl = lancedb.connect(tmp_path).create_table("test", data)
    filt = pc.field("raw").cast(pa.int64()) > 0

    def probe(dataset):
        if use_scanner:
            return dataset.scanner(columns=["id"], filter=filt).head(0)
        return dataset.head(0, columns=["id"], filter=filt)

    expected = probe(pa.dataset.dataset(data))
    assert expected.equals(data.select(["id"]).slice(0, 0))
    assert probe(PyarrowDatasetAdapter(tbl)).equals(expected)


def test_dataset_adapter_readahead_forwarding_and_validation(tmp_path, monkeypatch):
    data = pa.table({"x": list(range(50)), "y": [f"row-{i}" for i in range(50)]})
    conn = lancedb.connect(tmp_path)
    tbl = conn.create_table("readahead_test", data.slice(0, 25))
    tbl.add(data.slice(25, 25))
    adapter = PyarrowDatasetAdapter(tbl)

    # PyArrow validation semantics: reject < 0 and non-int, accept 0/bool/positive.
    for kw in ("batch_readahead", "fragment_readahead"):
        with pytest.raises(ValueError, match="non-negative"):
            adapter.scanner(**{kw: -1})
        with pytest.raises(TypeError, match="integer"):
            adapter.scanner(**{kw: "1"})

    # 0 and bool values must work (clamped to 1 for Lance) on both SQL and
    # Expression filter paths, and None must be omitted from Scanner.from_batches.
    for br, fr in [(0, 0), (False, True), (1, 1), (None, 2), (2, None)]:
        sql_tbl = adapter.to_table(
            filter="x >= 10", batch_readahead=br, fragment_readahead=fr
        )
        assert sql_tbl["x"].to_pylist() == list(range(10, 50))
        expr_tbl = adapter.to_table(
            filter=pc.field("x") >= 10, batch_readahead=br, fragment_readahead=fr
        )
        assert expr_tbl["x"].to_pylist() == list(range(10, 50))

    # Local native table to_reader(limit=None) must not issue a redundant
    # table.count_rows() pre-scan on either SQL or Expression filter paths.
    def fail_count_rows(*args, **kwargs):
        raise AssertionError("redundant table.count_rows() pre-scan must not run")

    monkeypatch.setattr(tbl, "count_rows", fail_count_rows)
    assert adapter.scanner(
        filter="x >= 40", batch_readahead=1, fragment_readahead=1
    ).to_table()["x"].to_pylist() == list(range(40, 50))
    assert adapter.scanner(
        filter=pc.field("x") >= 40, batch_readahead=1, fragment_readahead=1
    ).to_table()["x"].to_pylist() == list(range(40, 50))

    # Verify hints are actually forwarded onto the LanceDB query builder.
    recorded = {}
    orig_search = tbl.search

    def spy_search(*args, **kwargs):
        q = orig_search(*args, **kwargs)
        orig_br = q.batch_readahead
        orig_fr = q.fragment_readahead

        def capture_br(val):
            recorded["batch_readahead"] = val
            return orig_br(val)

        def capture_fr(val):
            recorded["fragment_readahead"] = val
            return orig_fr(val)

        q.batch_readahead = capture_br
        q.fragment_readahead = capture_fr
        return q

    monkeypatch.setattr(tbl, "search", spy_search)
    adapter.to_table(batch_readahead=0, fragment_readahead=2)
    assert recorded == {"batch_readahead": 1, "fragment_readahead": 2}


def test_dataset_adapter_readahead_ignored_on_rte_table(tmp_path):
    from lancedb._lancedb import RTEWriteSpec

    conn = lancedb.connect(tmp_path)
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("val", pa.string())]
    )
    tbl = conn.create_table(
        "rte_pyarrow",
        pa.table({"id": [1, 2], "val": ["a", "b"]}, schema=schema),
    )
    tbl.set_unenforced_primary_key(["id"])
    tbl.enable_rte(RTEWriteSpec.unsharded())

    adapter = PyarrowDatasetAdapter(tbl)
    out = adapter.to_table(batch_readahead=1, fragment_readahead=1)
    assert sorted(out["id"].to_pylist()) == [1, 2]


def test_dataset_adapter_readahead_survives_concurrent_rte_enable(
    tmp_path, monkeypatch
):
    from datetime import timedelta
    from lancedb._lancedb import RTEWriteSpec

    conn = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("val", pa.string())]
    )
    tbl = conn.create_table(
        "rte_race_pyarrow",
        pa.table({"id": [1, 2, 3], "val": ["a", "b", "c"]}, schema=schema),
    )
    tbl.set_unenforced_primary_key(["id"])

    scanner = PyarrowDatasetAdapter(tbl).scanner(
        batch_readahead=1, fragment_readahead=1
    )
    orig_can_forward = scanner._can_forward_readahead_hints

    def enable_rte_after_hint_check():
        can_forward = orig_can_forward()
        assert can_forward is True
        writer = conn.open_table("rte_race_pyarrow")
        writer.enable_rte(RTEWriteSpec.unsharded())
        return can_forward

    monkeypatch.setattr(
        scanner, "_can_forward_readahead_hints", enable_rte_after_hint_check
    )
    out = scanner.to_table()
    assert sorted(out["id"].to_pylist()) == [1, 2, 3]


@pytest.mark.parametrize("filt", [None, "a > 0", pc.field("a") > 0])
def test_dataset_adapter_empty_columns_projection(tmp_path, filt):
    data = pa.table({"a": [1, 2], "b": ["x", "y"]})
    table = lancedb.connect(tmp_path).create_table("empty_cols", data)
    adapter = PyarrowDatasetAdapter(table)

    expected = pa.dataset.dataset(data).to_table(columns=[])
    result = adapter.to_table(columns=[], filter=filt)
    assert result.schema == expected.schema
    assert result.num_columns == 0
    assert result.num_rows == 2

    scanner = adapter.scanner(columns=[], filter=filt)
    assert scanner.projected_schema == expected.schema
    assert scanner.head(0).schema == expected.schema
    assert adapter.head(0, columns=[], filter=filt).schema == expected.schema


def test_dataset_adapter_dataset_schema(tmp_path):
    data = pa.table({"x": [1, 2], "y": [3, 4]})
    table = lancedb.connect(tmp_path).create_table("test", data)

    scanner = PyarrowDatasetAdapter(table).scanner(columns=["x"])
    assert scanner.dataset_schema == data.schema
    assert scanner.projected_schema == pa.schema([data.schema.field("x")])


@pytest.mark.skipif(
    Version(pa.__version__) < Version("19"),
    reason="write_dataset doesn't read Arrow streams",
)
@pytest.mark.parametrize("filt", [None, "x > 2", pc.field("x") > 2])
def test_dataset_adapter_write_dataset(tmp_path, filt):
    data = pa.table({"x": [1, 2, 3, 4], "y": [5, 6, 7, 8]})
    table = lancedb.connect(tmp_path / "db").create_table("test", data)
    adapter = PyarrowDatasetAdapter(table)

    pa.dataset.write_dataset(adapter, tmp_path / "all", format="parquet")
    assert pa.dataset.dataset(tmp_path / "all").to_table() == data

    scanner = adapter.scanner(columns=["y"], filter=filt)
    pa.dataset.write_dataset(scanner, tmp_path / "some", format="parquet")
    expected = data.select(["y"]).slice(0 if filt is None else 2)
    assert pa.dataset.dataset(tmp_path / "some").to_table() == expected


def test_dataset_adapter_batch_size_validation(tmp_path):
    data = pa.table({"x": [1, 2, 3, 4, 5]})
    table = lancedb.connect(tmp_path).create_table("test", data)
    adapter = PyarrowDatasetAdapter(table)

    for bad_non_positive in (0, -1, False, np.int64(-1), np.uint32(0)):
        with pytest.raises(ValueError, match="batch_size must be positive"):
            adapter.scanner(batch_size=bad_non_positive)
        with pytest.raises(ValueError, match="batch_size must be positive"):
            adapter.to_table(batch_size=bad_non_positive)

    for bad_type in ("2", 1.5):
        with pytest.raises(TypeError, match="batch_size must be an integer"):
            adapter.scanner(batch_size=bad_type)


@pytest.mark.parametrize("batch_size", [2, np.int64(2), np.uint32(2)])
def test_dataset_adapter_integer_batch_size(tmp_path, batch_size):
    data = pa.table({"x": [1, 2, 3, 4, 5]})
    table = lancedb.connect(tmp_path).create_table("test", data)
    adapter = PyarrowDatasetAdapter(table)

    batches = list(adapter.to_batches(batch_size=batch_size))
    assert [b.num_rows for b in batches] == [2, 2, 1]
    assert adapter.to_table(batch_size=batch_size) == data

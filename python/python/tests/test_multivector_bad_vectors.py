# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""on_bad_vectors for multivector columns: list<fixed_size_list<float>>."""

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import (
    EmbeddingFunctionConfig,
    TextEmbeddingFunction,
    get_registry,
    register,
)

DIM = 4
CLEAN = [[1.0] * DIM, [2.0] * DIM]
BAD_ROW_GOOD_TOKEN = [3.0] * DIM


def _multivector_type(value_type=pa.float32(), large=False):
    outer = pa.large_list if large else pa.list_
    return outer(pa.list_(value_type, DIM))


def _schema(value_type=pa.float32(), large=False, nullable=True):
    return pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", _multivector_type(value_type, large), nullable),
        ]
    )


def _data(bad="nan", value_type=pa.float32(), large=False):
    """Rows: 0 clean, 1 one bad token, 2 null multivector, 3 empty multivector."""
    tokens = np.array(CLEAN + [BAD_ROW_GOOD_TOKEN, [4.0] * DIM], dtype=np.float64)
    mask = np.zeros(tokens.shape, dtype=bool)
    if bad == "nan":
        tokens[3, 0] = np.nan
    else:
        mask[3, 0] = True
    # Build float16 values from NumPy: PyArrow 16 cannot convert Python floats.
    values = pa.array(
        tokens.ravel().astype(value_type.to_pandas_dtype()),
        type=value_type,
        mask=mask.ravel(),
    )
    inner = pa.FixedSizeListArray.from_arrays(values, DIM)
    offsets_type = pa.int64() if large else pa.int32()
    outer = (pa.LargeListArray if large else pa.ListArray).from_arrays(
        pa.array([0, 2, 4, 4, 4], type=offsets_type),
        inner,
        mask=pa.array([False, False, True, False]),
    )
    return pa.Table.from_arrays(
        [
            pa.array([0, 1, 2, 3], pa.int64()),
            outer.cast(_multivector_type(value_type, large)),
        ],
        schema=_schema(value_type, large),
    )


def _expected(policy, fill_value=9.0):
    bad_row = [BAD_ROW_GOOD_TOKEN, [fill_value] + [4.0] * (DIM - 1)]
    rows = {0: CLEAN, 1: bad_row, 2: None, 3: []}
    if policy == "drop":
        del rows[1]
    elif policy == "null":
        rows[1] = None
    return rows


def _rows(arrow):
    if not isinstance(arrow, pa.Table):
        arrow = arrow.to_arrow()
    return {row["id"]: row["vector"] for row in arrow.sort_by("id").to_pylist()}


def _assert_rows(arrow, policy, value_type=pa.float32(), large=False):
    if not isinstance(arrow, pa.Table):
        arrow = arrow.to_arrow()
    assert arrow.schema.field("vector").type == _multivector_type(value_type, large)
    assert _rows(arrow) == _expected(policy)


def _write_sync(db, operation, data, **kwargs):
    if operation == "create_table":
        return db.create_table("t", data, **kwargs)
    table = db.create_table("t", schema=data.schema)
    if operation == "add":
        table.add(data, **kwargs)
    else:
        table.merge_insert("id").when_not_matched_insert_all().execute(data, **kwargs)
    return table


async def _write_async(db, operation, data, **kwargs):
    if operation == "create_table":
        return await db.create_table("t", data, **kwargs)
    table = await db.create_table("t", schema=data.schema)
    if operation == "add":
        await table.add(data, **kwargs)
    else:
        await (
            table.merge_insert("id")
            .when_not_matched_insert_all()
            .execute(data, **kwargs)
        )
    return table


OPERATIONS = ["create_table", "add", "merge_insert"]
POLICIES = ["drop", "fill", "null"]
# Errors raised by the native writer reach Python as RuntimeError.
BAD_VECTOR_ERROR = (ValueError, RuntimeError)
BAD_VECTOR_MATCH = "NaN"


@pytest.mark.parametrize("bad", ["nan", "null"])
@pytest.mark.parametrize("operation", OPERATIONS)
def test_multivector_policies_sync(mem_db, operation, bad):
    for policy in POLICIES:
        db = lancedb.connect("memory://")
        table = _write_sync(
            db, operation, _data(bad), on_bad_vectors=policy, fill_value=9.0
        )
        _assert_rows(table, policy)

    with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
        _write_sync(mem_db, operation, _data(bad), on_bad_vectors="error")
    # "error" is the default policy.
    with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
        _write_sync(lancedb.connect("memory://"), operation, _data(bad))


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["nan", "null"])
@pytest.mark.parametrize("operation", OPERATIONS)
async def test_multivector_policies_async(operation, bad):
    for policy in POLICIES:
        db = await lancedb.connect_async("memory://")
        table = await _write_async(
            db, operation, _data(bad), on_bad_vectors=policy, fill_value=9.0
        )
        _assert_rows(await table.to_arrow(), policy)

    for kwargs in ({"on_bad_vectors": "error"}, {}):
        db = await lancedb.connect_async("memory://")
        with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
            await _write_async(db, operation, _data(bad), **kwargs)


# float32 in a List is covered by test_multivector_policies_sync.
@pytest.mark.parametrize(
    "value_type, large",
    [
        (pa.float16(), False),
        (pa.float16(), True),
        (pa.float32(), True),
        (pa.float64(), False),
        (pa.float64(), True),
    ],
)
@pytest.mark.parametrize("bad", ["nan", "null"])
def test_multivector_value_and_list_types(mem_db, value_type, large, bad):
    data = _data(bad, value_type, large)
    for policy in POLICIES:
        db = lancedb.connect("memory://")
        table = db.create_table("t", data, on_bad_vectors=policy, fill_value=9.0)
        _assert_rows(table, policy, value_type, large)

    # The default add() validates in the native writer, not in Python.
    table = mem_db.create_table("t", schema=data.schema)
    with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
        table.add(data)
    assert table.count_rows() == 0
    table.add(data.filter(pa.compute.not_equal(data["id"], 1)))
    assert _rows(table) == {0: CLEAN, 2: None, 3: []}


@pytest.mark.parametrize("operation", OPERATIONS)
def test_null_token_in_multivector_is_kept(operation):
    """Null inner vectors are kept under every policy, like null single vectors."""
    vector_type = _multivector_type()
    clean = pa.table(
        {
            "id": pa.array([0, 1], pa.int64()),
            "vector": pa.array([CLEAN, [[5.0] * DIM, None]], vector_type),
        }
    )
    for policy in ("error", *POLICIES):
        table = _write_with_schema(
            operation, clean.schema, clean, on_bad_vectors=policy, fill_value=7.0
        )
        assert _rows(table) == {0: CLEAN, 1: [[5.0] * DIM, None]}, policy

    # Mixing a bad non-null vector with a null inner vector still applies the policy.
    mixed = pa.table(
        {
            "id": pa.array([0, 1, 2], pa.int64()),
            "vector": pa.array(
                [
                    [[5.0] * DIM, None],
                    [[5.0, float("nan"), 5.0, 5.0], None],
                    [None],
                ],
                vector_type,
            ),
        }
    )
    with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
        _write_with_schema(operation, mixed.schema, mixed)
    expected = {
        "drop": {0: [[5.0] * DIM, None], 2: [None]},
        "fill": {
            0: [[5.0] * DIM, None],
            1: [[5.0, 7.0, 5.0, 5.0], None],
            2: [None],
        },
        "null": {0: [[5.0] * DIM, None], 1: None, 2: [None]},
    }
    for policy, rows in expected.items():
        table = _write_with_schema(
            operation, mixed.schema, mixed, on_bad_vectors=policy, fill_value=7.0
        )
        assert _rows(table) == rows, policy

    # Wrong-dimension non-null vector beside a null inner vector.
    wrong_dim = pa.table(
        {
            "id": pa.array([0, 1], pa.int64()),
            "vector": pa.array(
                [[[1.0, 2.0], None], [None]], pa.list_(pa.list_(pa.float32()))
            ),
        }
    )
    filled_wrong_dim = _write_with_schema(
        operation, _schema(), wrong_dim, on_bad_vectors="fill", fill_value=7.0
    )
    assert _rows(filled_wrong_dim) == {
        0: [[1.0, 2.0, 7.0, 7.0], None],
        1: [None],
    }

    # float16 mixed bad vector and null inner vector.
    f16_vals = pa.array(
        np.array([5.0, np.nan, 5.0, 5.0, 1.0, 2.0, 3.0, 4.0], dtype=np.float16)
    )
    f16_inner = pa.FixedSizeListArray.from_arrays(
        f16_vals, DIM, mask=pa.array([False, True])
    )
    f16_mv = pa.ListArray.from_arrays(pa.array([0, 2], pa.int32()), f16_inner).cast(
        _multivector_type(pa.float16())
    )
    f16_data = pa.table({"id": pa.array([0], pa.int64()), "vector": f16_mv})
    filled_f16 = _write_with_schema(
        operation, f16_data.schema, f16_data, on_bad_vectors="fill", fill_value=7.0
    )
    assert _rows(filled_f16) == {0: [[5.0, 7.0, 5.0, 5.0], None]}


def test_multivector_list_input_follows_target_schema(mem_db):
    """Python lists are checked against the table's inner dimension (#3871)."""
    table = mem_db.create_table("t", schema=_schema())
    rows = [
        {"id": 0, "vector": [[1, 1, 1, 1]]},
        {"id": 1, "vector": [[2, 2]]},
        {"id": 2, "vector": [[3.0, float("nan"), 3.0, 3.0]]},
    ]
    table.add(rows, on_bad_vectors="drop")
    assert _rows(table) == {0: [[1.0] * DIM]}

    table.add(
        pa.table(
            {
                "id": pa.array([3], pa.int64()),
                "vector": pa.array([[[1, 2]]], pa.list_(pa.list_(pa.int64()))),
            }
        ),
        on_bad_vectors="fill",
        fill_value=0.0,
    )
    assert _rows(table)[3] == [[1.0, 2.0, 0.0, 0.0]]


def test_multivector_inner_dimension_mismatch_fill(mem_db):
    """A fixed-size inner vector of another width is padded or truncated."""
    table = mem_db.create_table("t", schema=_schema())
    wide = pa.list_(pa.list_(pa.float32(), DIM + 1))
    data = pa.table(
        {
            "id": pa.array([0], pa.int64()),
            "vector": pa.array([[[1.0, 2.0, 3.0, 4.0, 5.0]]], wide),
        }
    )
    table.add(data, on_bad_vectors="fill", fill_value=0.0)
    assert _rows(table) == {0: [[1.0, 2.0, 3.0, 4.0]]}


def test_null_policy_keeps_non_nullable_multivector(mem_db):
    """on_bad_vectors="null" cannot store a null in a non-nullable column."""
    schema = _schema(nullable=False)
    data = _data()
    clean = data.filter(pa.compute.equal(data["id"], 0)).cast(schema)
    table = mem_db.create_table("t", clean, schema=schema, on_bad_vectors="null")
    assert not table.schema.field("vector").nullable

    bad = data.filter(pa.compute.equal(data["id"], 1)).cast(schema)
    with pytest.raises(BAD_VECTOR_ERROR, match="is not nullable"):
        table.add(bad, on_bad_vectors="null")
    assert table.count_rows() == 1


def test_clean_multivector_is_unchanged():
    data = _data()
    data = data.filter(pa.compute.not_equal(data["id"], 1))
    for policy in ["error", "drop", "fill", "null"]:
        db = lancedb.connect("memory://")
        table = db.create_table("t", data, on_bad_vectors=policy)
        table.add(data, on_bad_vectors=policy)
        assert table.schema == data.schema
        assert table.to_arrow()["vector"].to_pylist() == 2 * [CLEAN, None, []]


def _write_with_schema(operation, schema, data, **kwargs):
    db = lancedb.connect("memory://")
    if operation == "create_table":
        return db.create_table("t", data, schema=schema, **kwargs)
    table = db.create_table("t", schema=schema)
    if operation == "add":
        table.add(data, **kwargs)
    else:
        table.merge_insert("id").when_not_matched_insert_all().execute(data, **kwargs)
    return table


@pytest.mark.parametrize("operation", OPERATIONS)
def test_multivector_of_null_vectors(operation):
    """[None] arrives as list<null>: a row holding one null vector is kept."""
    data = [{"id": 0, "vector": [None]}]
    for policy in ("error", *POLICIES):
        table = _write_with_schema(
            operation, _schema(), data, on_bad_vectors=policy, fill_value=9.0
        )
        assert _rows(table) == {0: [None]}, policy


WIDE = 128


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("source", ["python_rows", "narrow_vectors"])
def test_unnamed_wide_multivector_follows_target(operation, source):
    """A column named neither vector nor embedding is a multivector by its type."""
    tokens_type = pa.list_(pa.list_(pa.float32(), WIDE))
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("tokens", tokens_type)])
    if source == "python_rows":
        # Arrives as list<list<double>>.
        data = [
            {"id": 0, "tokens": [[float("nan")] * WIDE]},
            {"id": 1, "tokens": [[1.0] * WIDE]},
        ]
        good, filled = [[1.0] * WIDE], [[9.0] * WIDE]
    else:
        narrow = pa.list_(pa.list_(pa.float32(), 5))
        data = pa.table(
            {
                "id": pa.array([0, 1], pa.int64()),
                "tokens": pa.array([[[1.0, 2.0, 3.0, 4.0, 5.0]], []], narrow),
            }
        )
        good, filled = [], [[1.0, 2.0, 3.0, 4.0, 5.0] + [9.0] * (WIDE - 5)]

    with pytest.raises(BAD_VECTOR_ERROR):
        _write_with_schema(operation, schema, data)
    expected = {
        "drop": {1: good},
        "fill": {0: filled, 1: good},
        "null": {0: None, 1: good},
    }
    for policy, rows in expected.items():
        table = _write_with_schema(
            operation, schema, data, on_bad_vectors=policy, fill_value=9.0
        )
        assert {row["id"]: row["tokens"] for row in table.to_arrow().to_pylist()} == (
            rows
        ), policy


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("source", ["inferred", "explicit_arrow", "explicit_python"])
def test_narrow_unnamed_multivector_honors_policies(operation, source):
    """Typed narrow multivectors match Rust even without a vector-like name."""
    keypoints_type = pa.list_(pa.list_(pa.float32(), 3))
    schema = pa.schema(
        [pa.field("id", pa.int64()), pa.field("keypoints", keypoints_type)]
    )
    rows_py = [
        {"id": 0, "keypoints": [[1.0, float("nan"), 3.0]]},
        {"id": 1, "keypoints": [[4.0, 5.0, 6.0]]},
    ]
    data = pa.table(
        {
            "id": pa.array([0, 1], pa.int64()),
            "keypoints": pa.array(
                [row["keypoints"] for row in rows_py],
                keypoints_type,
            ),
        }
    )

    def write(**kwargs):
        if source == "explicit_arrow":
            return _write_with_schema(operation, schema, data, **kwargs)
        if source == "explicit_python":
            return _write_with_schema(operation, schema, rows_py, **kwargs)
        db = lancedb.connect("memory://")
        if operation == "create_table":
            return db.create_table("t", data, **kwargs)
        table = db.create_table("t", data.slice(1, 1))
        if operation == "add":
            table.add(data.slice(0, 1), **kwargs)
        else:
            table.merge_insert("id").when_not_matched_insert_all().execute(
                data.slice(0, 1), **kwargs
            )
        return table

    with pytest.raises(BAD_VECTOR_ERROR):
        write()
    expected = {
        "drop": {1: [[4.0, 5.0, 6.0]]},
        "fill": {0: [[1.0, 9.0, 3.0]], 1: [[4.0, 5.0, 6.0]]},
        "null": {0: None, 1: [[4.0, 5.0, 6.0]]},
    }
    for policy, rows in expected.items():
        table = write(on_bad_vectors=policy, fill_value=9.0)
        assert {
            row["id"]: row["keypoints"] for row in table.to_arrow().to_pylist()
        } == rows, policy


def test_sliced_multivector_batch():
    """Batches can start at a non-zero offset into their arrays."""
    data = _data().slice(1)
    assert data["vector"].chunks[0].offset == 1
    for policy in POLICIES:
        table = lancedb.connect("memory://").create_table("t", schema=data.schema)
        table.add(data, on_bad_vectors=policy, fill_value=9.0)
        expected = _expected(policy)
        del expected[0]
        assert _rows(table) == expected, policy


@pytest.fixture
def inherited_multivector_table(mem_db, monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())

    @register("multivector-overwrite-testing")
    class MultivectorEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[[1.0, len(text)]] for text in texts]

    metadata = get_registry().get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="text",
                vector_column="vector",
                function=MultivectorEmbedding.create(),
            )
        ]
    )
    vector_type = pa.list_(pa.list_(pa.float32(), 2))
    schema = pa.schema(
        [pa.field("text", pa.string()), pa.field("vector", vector_type)],
        metadata=metadata,
    )
    table = mem_db.create_table("docs", schema=schema)
    table.add([{"text": "existing", "vector": [[9.0, 9.0]]}])
    return table, vector_type


def test_overwrite_inherited_embedding_multivector(inherited_multivector_table):
    """Overwrite infers the multivector type after the policies run.

    Variable-length nested lists bypass the policies and fail in the native
    writer, leaving the table unchanged. A canonical multivector is repaired.
    """
    table, vector_type = inherited_multivector_table
    vectors = [[[1.0, 2.0]], [[3.0, float("nan")], [4.0, 5.0]]]
    rows = [{"text": t, "vector": v} for t, v in zip(["ok", "bad"], vectors)]
    for policy in ("error", *POLICIES):
        with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
            table.add(rows, mode="overwrite", on_bad_vectors=policy)
        assert table.to_arrow()["text"].to_pylist() == ["existing"], policy

    canonical = pa.table(
        {"text": ["ok", "bad"], "vector": pa.array(vectors, vector_type)}
    )
    expected = {
        "drop": {"ok": [[1.0, 2.0]]},
        "fill": {"ok": [[1.0, 2.0]], "bad": [[3.0, 0.0], [4.0, 5.0]]},
        "null": {"ok": [[1.0, 2.0]], "bad": None},
    }
    for policy, rows_after in expected.items():
        table.add(canonical, mode="overwrite", on_bad_vectors=policy)
        result = table.to_arrow()
        assert result.schema.field("vector").type == vector_type
        assert dict(zip(*result.to_pydict().values())) == rows_after, policy


@pytest.mark.parametrize("operation", OPERATIONS)
def test_multivector_fixed_size_outer_list_target_schema(operation):
    """Fixed-size outer lists are normalized and checked against the target schema."""
    child = pa.list_(pa.float32(), 2)
    target_type = pa.list_(child)
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("vector", target_type)])
    data = pa.table(
        {
            "id": pa.array([0, 1, 2], pa.int64()),
            "vector": pa.array(
                [[[float("nan"), 1.0]], None, [[2.0, 2.0]]],
                type=pa.list_(child, 1),
            ),
        }
    )

    with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
        _write_with_schema(operation, schema, data)

    expected = {
        "drop": {1: None, 2: [[2.0, 2.0]]},
        "fill": {0: [[9.0, 1.0]], 1: None, 2: [[2.0, 2.0]]},
        "null": {0: None, 1: None, 2: [[2.0, 2.0]]},
    }
    for policy, rows in expected.items():
        table = _write_with_schema(
            operation, schema, data, on_bad_vectors=policy, fill_value=9.0
        )
        assert table.schema.field("vector").type == target_type
        assert _rows(table) == rows, policy

    sliced = pa.table(
        {
            "id": pa.array([99, 0, 1, 2], pa.int64()),
            "vector": pa.array(
                [[[float("nan"), 9.0]], [[float("nan"), 1.0]], None, [[2.0, 2.0]]],
                type=pa.list_(child, 1),
            ),
        }
    ).slice(1, 3)
    assert sliced["vector"].chunks[0].offset == 1
    sliced_table = _write_with_schema(
        operation, schema, sliced, on_bad_vectors="fill", fill_value=9.0
    )
    assert _rows(sliced_table) == expected["fill"]

    null_outer = pa.table(
        {
            "id": pa.array([0, 1, 2], pa.int64()),
            "vector": pa.array([[None], None, [None]], type=pa.list_(pa.null(), 1)),
        }
    )
    for policy in ("error", *POLICIES):
        kept = _write_with_schema(
            operation, schema, null_outer, on_bad_vectors=policy, fill_value=9.0
        )
        assert kept.schema.field("vector").type == target_type
        assert _rows(kept) == {0: [None], 1: None, 2: [None]}, policy


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("value_type", [pa.float32(), pa.float16()])
def test_multivector_boolean_and_float16_integer_inputs(operation, value_type):
    """Boolean rows (including empty/null) and integer->float16 inputs work."""
    target_type = pa.list_(pa.list_(value_type, 2))
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("vector", target_type)])

    empty_bool = pa.table(
        {
            "id": pa.array([0, 1], pa.int64()),
            "vector": pa.array([None, []], type=pa.list_(pa.list_(pa.bool_()))),
        }
    )
    for policy in ("error", *POLICIES):
        table = _write_with_schema(
            operation, schema, empty_bool, on_bad_vectors=policy, fill_value=7.0
        )
        assert table.schema.field("vector").type == target_type
        assert _rows(table) == {0: None, 1: []}, policy

    bad_bool = pa.table(
        {
            "id": pa.array([0, 1, 2], pa.int64()),
            "vector": pa.array(
                [[[True, False]], [[True, None]], [[True]]],
                type=pa.list_(pa.list_(pa.bool_())),
            ),
        }
    )
    filled_bool = _write_with_schema(
        operation, schema, bad_bool, on_bad_vectors="fill", fill_value=7.0
    )
    assert _rows(filled_bool) == {
        0: [[1.0, 0.0]],
        1: [[1.0, 7.0]],
        2: [[1.0, 7.0]],
    }

    int_data = pa.table(
        {
            "id": pa.array([0, 1], pa.int64()),
            "vector": pa.array(
                [[[1, 2]], [[3, None]]], type=pa.list_(pa.list_(pa.int64()))
            ),
        }
    )
    with pytest.raises(BAD_VECTOR_ERROR, match=BAD_VECTOR_MATCH):
        _write_with_schema(operation, schema, int_data)
    expected = {
        "drop": {0: [[1.0, 2.0]]},
        "fill": {0: [[1.0, 2.0]], 1: [[3.0, 7.0]]},
        "null": {0: [[1.0, 2.0]], 1: None},
    }
    for policy, rows in expected.items():
        table = _write_with_schema(
            operation, schema, int_data, on_bad_vectors=policy, fill_value=7.0
        )
        assert _rows(table) == rows, policy

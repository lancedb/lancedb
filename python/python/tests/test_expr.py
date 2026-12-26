# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Tests for the type-safe expression builder API."""

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from uuid import UUID

import numpy as np
import pyarrow as pa
import pytest
import pytest_asyncio

import lancedb
from lancedb.expr import Expr, col, func, lit
from lancedb.index import FTS, Bitmap, BTree


# ── unit tests for Expr construction ─────────────────────────────────────────


class TestExprConstruction:
    def test_col_returns_expr(self):
        e = col("age")
        assert isinstance(e, Expr)

    def test_lit_int(self):
        e = lit(42)
        assert isinstance(e, Expr)

    def test_lit_float(self):
        e = lit(3.14)
        assert isinstance(e, Expr)

    def test_lit_str(self):
        e = lit("hello")
        assert isinstance(e, Expr)

    def test_lit_bool(self):
        e = lit(True)
        assert isinstance(e, Expr)

    def test_lit_bytes(self):
        e = lit(b"\xde\xad\xbe\xef")
        assert isinstance(e, Expr)

    def test_lit_bytes_empty(self):
        e = lit(b"")
        assert isinstance(e, Expr)

    def test_lit_unsupported_type_raises(self):
        with pytest.raises(Exception):
            lit([1, 2, 3])

    def test_func(self):
        e = func("lower", col("name"))
        assert isinstance(e, Expr)
        assert e.to_sql() == "lower(`name`)"

    def test_func_unknown_raises(self):
        with pytest.raises(Exception):
            func("not_a_real_function", col("x"))

    def test_lit_date(self):
        e = lit(date(2024, 1, 1))
        assert isinstance(e, Expr)

    def test_lit_datetime(self):
        # Naive datetime
        e = lit(datetime(2024, 1, 1, 10, 0))
        assert isinstance(e, Expr)

    def test_lit_datetime_tz(self):
        # Timezone-aware datetime
        tz = timezone(timedelta(hours=5))
        dt = datetime(2024, 1, 1, 10, 0, tzinfo=tz)
        e = lit(dt)
        assert isinstance(e, Expr)

    def test_lit_decimal_precision(self):
        # High precision Decimal that would be rounded if converted to float
        d = Decimal("1.234567890123456789")
        e = lit(d)
        assert isinstance(e, Expr)

    @pytest.mark.parametrize(
        "value, decimal_type",
        [
            ("1E-7", pa.decimal128(12, 7)),
            ("-1.23E-7", pa.decimal128(12, 9)),
            ("1E+3", pa.decimal128(12, 0)),
            ("-1.23E+5", pa.decimal128(12, 0)),
            ("0E-7", pa.decimal128(12, 7)),
            ("-0E+3", pa.decimal128(12, 0)),
            ("1E-38", pa.decimal128(38, 38)),
            (
                "0.50000000000000000000000000000000000000",
                pa.decimal128(38, 38),
            ),
            (
                "-0.99999999999999999999999999999999999999",
                pa.decimal128(38, 38),
            ),
            ("1E+37", pa.decimal128(38, 0)),
            ("1.234567890123456789012345678901234567E+37", pa.decimal128(38, 0)),
            ("0E+128", pa.decimal128(1, 0)),
        ],
    )
    def test_lit_decimal_exponent_query(self, tmp_path, value, decimal_type):
        expected = Decimal(value)
        table = lancedb.connect(tmp_path).create_table(
            "decimals",
            pa.table(
                {
                    "id": [1, 2],
                    # Arrow's Python ingestion rejects 0E+128 even though its
                    # numeric value is representable. Store canonical zero to
                    # exercise the expression literal independently of ingestion.
                    "price": pa.array(
                        [Decimal(0) if expected.is_zero() else expected, None],
                        type=decimal_type,
                    ),
                }
            ),
        )
        predicate = col("price") == lit(expected)
        result = table.search().where(predicate).to_arrow()
        assert result["id"].to_pylist() == [1]
        assert result["price"].to_pylist() == [expected]
        # Exercise the SQL serializer and parser as well as the typed query path.
        sql_result = table.search().where(predicate.to_sql()).to_arrow()
        assert sql_result["id"].to_pylist() == [1]
        assert sql_result["price"].to_pylist() == [expected]

    @pytest.mark.parametrize(
        "value",
        [
            "NaN",
            "sNaN",
            "Infinity",
            "-Infinity",
            "1E-39",
            "1E+38",
            "1E+129",
            "1E+1000000000",
            "0E+129",
            "12345678901234567890123456789012345678E+1",
            "9" * 39,
        ],
    )
    def test_lit_decimal_unrepresentable_raises(self, value):
        with pytest.raises(ValueError):
            lit(Decimal(value))


class TestExprOperators:
    def test_eq_operator(self):
        e = col("x") == lit(1)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x = 1)"

    def test_ne_operator(self):
        e = col("x") != lit(1)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x <> 1)"

    def test_lt_operator(self):
        e = col("age") < lit(18)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(age < 18)"

    def test_le_operator(self):
        e = col("age") <= lit(18)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(age <= 18)"

    def test_gt_operator(self):
        e = col("age") > lit(18)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(age > 18)"

    def test_ge_operator(self):
        e = col("age") >= lit(18)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(age >= 18)"

    def test_and_operator(self):
        e = (col("age") > lit(18)) & (col("status") == lit("active"))
        assert isinstance(e, Expr)
        assert e.to_sql() == "((age > 18) AND (`status` = 'active'))"

    def test_or_operator(self):
        e = (col("a") == lit(1)) | (col("b") == lit(2))
        assert isinstance(e, Expr)
        assert e.to_sql() == "((a = 1) OR (b = 2))"

    def test_invert_operator(self):
        e = ~(col("active") == lit(True))
        assert isinstance(e, Expr)
        assert e.to_sql() == "NOT (active = true)"

    def test_add_operator(self):
        e = col("x") + lit(1)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x + 1)"

    def test_sub_operator(self):
        e = col("x") - lit(1)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x - 1)"

    def test_mul_operator(self):
        e = col("price") * lit(1.1)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(price * 1.1)"

    def test_div_operator(self):
        e = col("total") / lit(2)
        assert isinstance(e, Expr)
        assert e.to_sql() == "(total / 2)"

    def test_radd(self):
        e = lit(1) + col("x")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(1 + x)"

    def test_rmul(self):
        e = lit(2) * col("x")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(2 * x)"

    def test_coerce_plain_int(self):
        # Operators should auto-wrap plain Python values via lit()
        e = col("age") > 18
        assert isinstance(e, Expr)
        assert e.to_sql() == "(age > 18)"

    def test_coerce_plain_str(self):
        e = col("name") == "alice"
        assert isinstance(e, Expr)
        assert e.to_sql() == "(`name` = 'alice')"

    def test_reflexive_comparisons(self):
        # 10 < col("age") swaps to col("age") > 10
        assert (10 < col("age")).to_sql() == "(age > 10)"
        assert (10 <= col("age")).to_sql() == "(age >= 10)"
        assert (10 > col("age")).to_sql() == "(age < 10)"
        assert (10 >= col("age")).to_sql() == "(age <= 10)"
        assert (10 == col("age")).to_sql() == "(age = 10)"
        assert (10 != col("age")).to_sql() == "(age <> 10)"

    def test_reflexive_logical(self):
        # True & Expr calls Expr.__rand__(True)
        assert (True & (col("age") > 18)).to_sql() == "(true AND (age > 18))"
        assert (False | (col("age") > 18)).to_sql() == "(false OR (age > 18))"

    @pytest.mark.parametrize("logical_operator", ["and", "or"])
    def test_long_logical_chain_across_table_operations(self, mem_db, logical_operator):
        table = mem_db.create_table(
            f"long_{logical_operator}_expression",
            data=[
                {"id": 0, "value": "unchanged"},
                {"id": 1, "value": "unchanged"},
            ],
        )
        predicate = col("id") == 1
        for _ in range(1_024):
            condition = col("id") == 1
            if logical_operator == "and":
                predicate = predicate & condition
            else:
                predicate = predicate | condition

        sql = predicate.to_sql()
        assert sql.count(f" {logical_operator.upper()} ") == 1_024
        assert table.search().where(predicate).to_arrow()["id"].to_pylist() == [1]
        assert table.count_rows(predicate) == 1

        update = table.update(where=predicate, values={"value": "updated"})
        assert update.rows_updated == 1
        assert table.search().where(predicate).to_arrow()["value"].to_pylist() == [
            "updated"
        ]

        deleted = table.delete(predicate)
        assert deleted.num_deleted_rows == 1
        assert table.count_rows() == 1


class TestExprBytesLiteral:
    def test_bytes_to_sql(self):
        e = lit(b"\xde\xad\xbe\xef")
        assert e.to_sql() == "X'DEADBEEF'"

    def test_empty_bytes_to_sql(self):
        e = lit(b"")
        assert e.to_sql() == "X''"

    def test_bytes_repr(self):
        e = lit(b"\x01\x02")
        assert repr(e) == "Expr(X'0102')"

    def test_bytes_equality_expr_sql(self):
        e = col("data") == lit(b"\xca\xfe")
        assert e.to_sql() == "(`data` = X'CAFE')"

    def test_bytes_ne_expr_sql(self):
        e = col("data") != lit(b"\xff")
        assert e.to_sql() == "(`data` <> X'FF')"

    def test_bytes_compound_expr_sql(self):
        e = (col("data") == lit(b"\x01")) & (col("id") > lit(5))
        assert e.to_sql() == "((`data` = X'01') AND (id > 5))"

    def test_bytes_in_function_call(self):
        # Regression test: binary literals inside scalar function calls
        # used to fail because DataFusion's unparser does not support Binary
        # scalars.  Now handled via a placeholder-substitution rewrite.
        e = func("contains", col("data"), lit(b"\xff"))
        assert e.to_sql() == "contains(`data`, X'FF')"

    def test_bytes_in_not(self):
        e = ~(col("data") == lit(b"\xff"))
        assert e.to_sql() == "NOT (`data` = X'FF')"


class TestExprStringMethods:
    def test_lower(self):
        e = col("name").lower()
        assert isinstance(e, Expr)
        assert e.to_sql() == "lower(`name`)"

    def test_upper(self):
        e = col("name").upper()
        assert isinstance(e, Expr)
        assert e.to_sql() == "upper(`name`)"

    def test_contains(self):
        e = col("text").contains(lit("hello"))
        assert isinstance(e, Expr)
        assert e.to_sql() == "contains(`text`, 'hello')"

    def test_contains_with_str_coerce(self):
        e = col("text").contains("hello")
        assert isinstance(e, Expr)
        assert e.to_sql() == "contains(`text`, 'hello')"

    def test_chained_lower_eq(self):
        e = col("name").lower() == lit("alice")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(lower(`name`) = 'alice')"


class TestExprCast:
    def test_cast_string(self):
        e = col("id").cast("string")
        assert isinstance(e, Expr)
        assert e.to_sql() == "arrow_cast(id, 'Utf8')"

    def test_cast_int32(self):
        e = col("score").cast("int32")
        assert isinstance(e, Expr)
        assert e.to_sql() == "arrow_cast(score, 'Int32')"

    def test_cast_float64(self):
        e = col("val").cast("float64")
        assert isinstance(e, Expr)
        assert e.to_sql() == "arrow_cast(val, 'Float64')"

    def test_cast_pyarrow_type(self):
        e = col("score").cast(pa.int32())
        assert isinstance(e, Expr)
        assert e.to_sql() == "arrow_cast(score, 'Int32')"

    def test_cast_pyarrow_float64(self):
        e = col("val").cast(pa.float64())
        assert isinstance(e, Expr)
        assert e.to_sql() == "arrow_cast(val, 'Float64')"

    def test_cast_pyarrow_string(self):
        e = col("id").cast(pa.string())
        assert isinstance(e, Expr)
        assert e.to_sql() == "arrow_cast(id, 'Utf8')"

    def test_cast_pyarrow_and_string_equivalent(self):
        # pa.int32() and "int32" should produce equivalent SQL
        sql_str = col("x").cast("int32").to_sql()
        sql_pa = col("x").cast(pa.int32()).to_sql()
        assert sql_str == sql_pa


class TestExprNamedMethods:
    def test_eq_method(self):
        e = col("x").eq(lit(1))
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x = 1)"

    def test_gt_method(self):
        e = col("x").gt(lit(0))
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x > 0)"

    def test_and_method(self):
        e = col("x").gt(lit(0)).and_(col("y").lt(lit(10)))
        assert isinstance(e, Expr)
        assert e.to_sql() == "((x > 0) AND (y < 10))"

    def test_or_method(self):
        e = col("x").eq(lit(1)).or_(col("x").eq(lit(2)))
        assert isinstance(e, Expr)
        assert e.to_sql() == "((x = 1) OR (x = 2))"


class TestExprRepr:
    def test_repr(self):
        e = col("age") > lit(18)
        assert repr(e) == "Expr((age > 18))"

    def test_to_sql(self):
        e = col("age") > 18
        assert e.to_sql() == "(age > 18)"

    def test_unhashable(self):
        e = col("x")
        with pytest.raises(TypeError):
            {e: 1}


class TestExprTruthiness:
    """``bool(Expr)`` must raise instead of silently keeping one operand."""

    def test_bool_raises(self):
        with pytest.raises(TypeError, match="truth value of an Expr is ambiguous"):
            bool(col("x") == 1)

    def test_bool_error_points_to_operators(self):
        with pytest.raises(TypeError, match=r"'&'.*'\|'.*'~'"):
            bool(col("x") > 1)

    def test_and_raises(self):
        with pytest.raises(TypeError, match="ambiguous"):
            (col("id") > 7) and (col("g") == 0)  # noqa: B015

    def test_or_raises(self):
        with pytest.raises(TypeError, match="ambiguous"):
            (col("id") > 7) or (col("g") == 0)  # noqa: B015

    def test_not_raises(self):
        with pytest.raises(TypeError, match="ambiguous"):
            not (col("id") > 7)  # noqa: B015

    def test_chained_comparison_raises(self):
        with pytest.raises(TypeError, match="ambiguous"):
            lit(2) < col("id") < lit(5)  # noqa: B015
        with pytest.raises(TypeError, match="ambiguous"):
            2 < col("id") < 5  # noqa: B015

    def test_if_raises(self):
        with pytest.raises(TypeError, match="ambiguous"):
            if col("x"):
                pass

    def test_membership_in_list_raises(self):
        # list membership evaluates ``item == expr`` and calls bool() on the
        # result, which used to be silently (and wrongly) True.
        with pytest.raises(TypeError, match="ambiguous"):
            col("x") in [1, 2, 3]  # noqa: B015

    def test_any_all_raise(self):
        with pytest.raises(TypeError, match="ambiguous"):
            any([col("x") > 1])
        with pytest.raises(TypeError, match="ambiguous"):
            all([col("x") > 1])

    def test_operators_still_combine(self):
        a, b = col("id") > 7, col("g") == 0
        assert (a & b).to_sql() == "((id > 7) AND (g = 0))"
        assert (a | b).to_sql() == "((id > 7) OR (g = 0))"
        assert (~a).to_sql() == "NOT (id > 7)"
        assert ((lit(2) < col("id")) & (col("id") < lit(5))).to_sql() == (
            "((2 < id) AND (id < 5))"
        )

    def test_identity_and_isinstance_checks_do_not_use_truthiness(self):
        e = col("x") == 1
        assert e is not None
        assert isinstance(e, Expr)
        assert e is e


class TestExprReflexive:
    def test_reflexive_eq(self):
        e = 1 == col("x")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x = 1)"

    def test_reflexive_ne(self):
        e = 1 != col("x")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x <> 1)"

    def test_reflexive_lt(self):
        # 1 < x  =>  (x > 1)
        e = 1 < col("x")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x > 1)"

    def test_reflexive_gt(self):
        # 1 > x  =>  (x < 1)
        e = 1 > col("x")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(x < 1)"

    def test_reflexive_and(self):
        e = True & col("active")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(true AND active)"

    def test_reflexive_or(self):
        e = False | col("inactive")
        assert isinstance(e, Expr)
        assert e.to_sql() == "(false OR inactive)"


# ── integration tests: end-to-end query against a real table ─────────────────


@pytest.fixture
def simple_table(tmp_path):
    db = lancedb.connect(str(tmp_path))
    data = pa.table(
        {
            "id": [1, 2, 3, 4, 5],
            "name": ["Alice", "Bob", "Charlie", "alice", "BOB"],
            "age": [25, 17, 30, 22, 15],
            "score": [1.5, 2.0, 3.5, 4.0, 0.5],
        }
    )
    return db.create_table("test", data)


class TestExprFilter:
    def test_simple_gt_filter(self, simple_table):
        result = simple_table.search().where(col("age") > lit(20)).to_arrow()
        assert result.num_rows == 3  # ages 25, 30, 22

    def test_compound_and_filter(self, simple_table):
        result = (
            simple_table.search()
            .where((col("age") > lit(18)) & (col("score") > lit(2.0)))
            .to_arrow()
        )
        assert result.num_rows == 2  # (30, 3.5) and (22, 4.0)

    def test_string_equality_filter(self, simple_table):
        result = simple_table.search().where(col("name") == lit("Bob")).to_arrow()
        assert result.num_rows == 1

    def test_or_filter(self, simple_table):
        result = (
            simple_table.search()
            .where((col("age") < lit(18)) | (col("age") > lit(28)))
            .to_arrow()
        )
        assert result.num_rows == 3  # ages 17, 30, 15

    def test_coercion_no_lit(self, simple_table):
        # Python values should be auto-coerced
        result = simple_table.search().where(col("age") > 20).to_arrow()
        assert result.num_rows == 3

    def test_string_sql_still_works(self, simple_table):
        # Backwards compatibility: plain strings still accepted
        result = simple_table.search().where("age > 20").to_arrow()
        assert result.num_rows == 3


@pytest_asyncio.fixture(params=["sync", "async"])
async def projection_query(request, simple_table, tmp_db_async):
    if request.param == "sync":
        return simple_table.search()
    async_table = await tmp_db_async.open_table(simple_table.name)
    return async_table.query()


class TestExprProjection:
    @pytest.mark.asyncio
    async def test_select_with_expr(self, projection_query):
        result = await self._project(
            projection_query,
            {"id": col("id"), "double_score": col("score") * lit(2), "null": lit(None)},
        )
        assert result.to_pydict() == {
            "id": [1, 2, 3, 4, 5],
            "double_score": [3.0, 4.0, 7.0, 8.0, 1.0],
            "null": [None] * 5,
        }
        assert result.schema.types == [pa.int64(), pa.float64(), pa.null()]

    @pytest.mark.asyncio
    async def test_select_mixed_str_and_expr(self, projection_query):
        result = await self._project(
            projection_query,
            {
                "id": "id",
                "upper_name": "upper(name)",
                "double_score": col("score") * lit(2),
                "tag": lit("tag"),
            },
        )
        assert result.to_pydict() == {
            "id": [1, 2, 3, 4, 5],
            "upper_name": ["ALICE", "BOB", "CHARLIE", "ALICE", "BOB"],
            "double_score": [3.0, 4.0, 7.0, 8.0, 1.0],
            "tag": ["tag"] * 5,
        }
        assert result.schema.types == [
            pa.int64(),
            pa.string(),
            pa.float64(),
            pa.string(),
        ]

    @staticmethod
    async def _project(query, columns):
        result = query.select(columns).to_arrow()
        if isinstance(result, pa.Table):
            return result
        return await result

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "columns, message",
        [
            pytest.param(
                {"a": col("score"), "b": 42}, "values must be str or Expr", id="value"
            ),
            pytest.param({1: "id"}, "keys must be str", id="key"),
        ],
    )
    async def test_select_invalid_dict(self, projection_query, columns, message):
        with pytest.raises(TypeError, match=message):
            projection_query.select(columns)

    @pytest.mark.asyncio
    async def test_select_empty_dict(self, simple_table, tmp_db_async):
        result = simple_table.search().select({}).to_arrow()
        assert result.schema == pa.schema([])
        assert result.num_rows == 5

        async_table = await tmp_db_async.open_table(simple_table.name)
        result = await async_table.query().select({}).to_arrow()
        assert result.schema == pa.schema([])
        assert result.num_rows == 5

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["take_offsets", "take_row_ids"])
    async def test_take_query_select_expr_and_mixed(
        self, simple_table, tmp_db_async, method
    ):
        async_table = await tmp_db_async.open_table(simple_table.name)
        if method == "take_row_ids":
            row_ids = (
                simple_table.search().with_row_id(True).to_arrow()["_rowid"].to_pylist()
            )
            indices = [row_ids[0], row_ids[2]]
        else:
            indices = [0, 2]

        expr_proj = {"id": col("id"), "double_score": col("score") * lit(2)}
        mixed_proj = {
            "id": "id",
            "upper_name": "upper(name)",
            "double_score": col("score") * lit(2),
        }

        for table in (simple_table, async_table):
            expr_res = await self._project(getattr(table, method)(indices), expr_proj)
            assert expr_res.to_pydict() == {
                "id": [1, 3],
                "double_score": [3.0, 7.0],
            }
            assert expr_res.schema.types == [pa.int64(), pa.float64()]

            mixed_res = await self._project(getattr(table, method)(indices), mixed_proj)
            assert mixed_res.to_pydict() == {
                "id": [1, 3],
                "upper_name": ["ALICE", "CHARLIE"],
                "double_score": [3.0, 7.0],
            }
            assert mixed_res.schema.types == [pa.int64(), pa.string(), pa.float64()]

    def test_select_list_of_columns(self, simple_table):
        # Plain list of str still works
        result = simple_table.search().select(["id", "name"]).to_arrow()
        assert result.schema.names == ["id", "name"]


# ── column name edge cases ────────────────────────────────────────────────────


class TestColNaming:
    """Unit tests verifying that col() preserves identifiers exactly.

    Identifiers that need quoting (camelCase, spaces, leading digits, unicode)
    are wrapped in backticks to match the lance SQL parser's dialect.
    """

    def test_camel_case_preserved_in_sql(self):
        # camelCase is quoted with backticks so the case round-trips correctly.
        assert col("firstName").to_sql() == "`firstName`"

    def test_camel_case_in_expression(self):
        assert (col("firstName") > lit(18)).to_sql() == "(`firstName` > 18)"

    def test_space_in_name_quoted(self):
        assert col("first name").to_sql() == "`first name`"

    def test_space_in_expression(self):
        assert (col("first name") == lit("A")).to_sql() == "(`first name` = 'A')"

    def test_leading_digit_quoted(self):
        assert col("2fast").to_sql() == "`2fast`"

    def test_unicode_quoted(self):
        assert col("名前").to_sql() == "`名前`"

    def test_snake_case_unquoted(self):
        # Plain snake_case needs no quoting.
        assert col("first_name").to_sql() == "first_name"


@pytest.fixture
def special_col_table(tmp_path):
    db = lancedb.connect(str(tmp_path))
    data = pa.table(
        {
            "firstName": ["Alice", "Bob", "Charlie"],
            "first name": ["A", "B", "C"],
            "score": [10, 20, 30],
        }
    )
    return db.create_table("special", data)


class TestColNamingIntegration:
    def test_camel_case_filter(self, special_col_table):
        result = (
            special_col_table.search()
            .where(col("firstName") == lit("Alice"))
            .to_arrow()
        )
        assert result.num_rows == 1
        assert result["firstName"][0].as_py() == "Alice"

    def test_space_in_col_filter(self, special_col_table):
        result = (
            special_col_table.search().where(col("first name") == lit("B")).to_arrow()
        )
        assert result.num_rows == 1

    def test_camel_case_projection(self, special_col_table):
        result = (
            special_col_table.search()
            .select({"upper_name": col("firstName").upper()})
            .to_arrow()
        )
        assert "upper_name" in result.schema.names
        assert sorted(result["upper_name"].to_pylist()) == ["ALICE", "BOB", "CHARLIE"]


@pytest.fixture
def type_check_table(tmp_path):
    """Fixture that creates a table with Date32 and Decimal128 columns."""
    db = lancedb.connect(str(tmp_path))
    schema = pa.schema(
        [
            ("date", pa.date32()),
            ("decimal", pa.decimal128(10, 2)),
            ("binary", pa.binary()),
        ]
    )
    data = pa.table(
        {
            "date": [date(2024, 1, 1), date(2024, 1, 2)],
            "decimal": [Decimal("10.50"), Decimal("20.75")],
            "binary": [b"\x01", b"\x02"],
        },
        schema=schema,
    )
    return db.create_table("extended_types", data)


class TestExtendedTypeIntegration:
    """Integration tests verifying that typed literals work correctly in filters."""

    def test_date_integration(self, type_check_table):
        """Verify that Date32 literals are correctly parsed and filtered."""
        result = (
            type_check_table.search()
            .where(col("date") == lit(date(2024, 1, 1)))
            .to_arrow()
        )
        assert result.num_rows == 1
        assert result["date"][0].as_py() == date(2024, 1, 1)

    @pytest.mark.parametrize("tz", [None, "America/New_York"])
    def test_pandas_timestamp_nanoseconds(self, tz):
        pd = pytest.importorskip("pandas")
        db = lancedb.connect("memory://")
        timestamps = pa.array([-1, 0, 1], type=pa.timestamp("ns", tz))
        table = db.create_table("events", pa.table({"id": [1, 2, 3], "ts": timestamps}))

        for ticks, expected in [(-1, 1), (0, 2), (1, 3)]:
            instant = pd.Timestamp(ticks, unit="ns", tz=tz)
            rows = table.search().where(col("ts") == lit(instant)).select(["id"])
            assert rows.to_list() == [{"id": expected}]

    def test_pandas_nat_in_timestamp_filter(self, mem_db):
        pd = pytest.importorskip("pandas")
        timestamps = pa.array([1001, None, 1002], type=pa.timestamp("ns"))
        table = mem_db.create_table(
            "events", pa.table({"id": [1, 2, 3], "ts": timestamps})
        )
        values = pd.Series([pd.NaT, pd.Timestamp(1001, unit="ns")])

        result = table.search().where(col("ts").isin(values.tolist())).select(["id"])

        assert result.to_list() == [{"id": 1}]
        assert lit(pd.NaT).to_sql() == lit(None).to_sql()

    def test_pandas_na_in_nullable_filter(self, mem_db):
        pd = pytest.importorskip("pandas")
        values = pd.Series([1, pd.NA], dtype="Int64")
        table = mem_db.create_table("measurements", pa.table({"value": [1, None, 2]}))
        predicate = col("value").isin(values)

        for where in (predicate, predicate.to_sql()):
            assert table.search().where(where).to_list() == [{"value": 1}]
        assert lit(pd.NA).to_sql() == lit(None).to_sql()

    def test_uuid_integration(self):
        db = lancedb.connect("memory://")
        first, second = UUID(int=1), UUID(int=2)
        ids = pa.array([first.bytes, second.bytes], type=pa.binary(16))
        if hasattr(pa, "uuid"):  # added in pyarrow 18
            ids = ids.cast(pa.uuid())
        table = db.create_table("ids", pa.table({"id": ids, "x": [1, 2]}))

        for filt in (col("id") == lit(second), col("id").isin([second])):
            assert table.search().where(filt).select(["x"]).to_list() == [{"x": 2}]

    @pytest.mark.parametrize(
        "column, first, second",
        [
            (
                pa.array(["red", "blue"]).dictionary_encode(),
                Enum("Color", {"RED": "red"}).RED,
                Enum("Color", {"BLUE": "blue"}).BLUE,
            ),
            (
                pa.array([time(9, 30), time(17, 0, 0, 1)]),
                time(9, 30),
                time(17, 0, 0, 1),
            ),
            (
                pa.array([-1500, 2000], pa.duration("ms")),
                timedelta(seconds=-1.5),
                timedelta(seconds=2),
            ),
        ],
        ids=["enum", "time", "timedelta"],
    )
    def test_enum_time_and_timedelta_integration(self, mem_db, column, first, second):
        table = mem_db.create_table("t", pa.table({"id": [1, 2], "x": column}))

        for filt in (
            col("x") == lit(second),
            col("x").isin([second]),
            col("x") != first,
        ):
            for where in (filt, filt.to_sql()):
                rows = table.search().where(where).select(["id"]).to_list()
                assert rows == [{"id": 2}]

    def test_pandas_timedelta_nanoseconds(self, mem_db):
        pd = pytest.importorskip("pandas")
        durations = pa.array([0, 1], type=pa.duration("ns"))
        table = mem_db.create_table("t", pa.table({"id": [1, 2], "x": durations}))

        filt = col("x") == lit(pd.Timedelta(1, unit="ns"))

        assert table.search().where(filt).select(["id"]).to_list() == [{"id": 2}]

    def test_lit_rejects_time_with_timezone(self):
        with pytest.raises(ValueError, match="timezone"):
            lit(time(9, 30, tzinfo=timezone.utc))

    def test_decimal_integration(self, tmp_path):
        """A Decimal literal must retain full 128-bit precision in a filter.

        1.234567890123456789 and 1.234567890123456790 differ only in the last
        digit and are indistinguishable once truncated to f64.  The filter
        therefore returns the single expected row only if ``lit(Decimal)``
        produces a true ``Decimal128`` scalar rather than being coerced to f64.
        """
        low = Decimal("1.234567890123456789")
        high = Decimal("1.234567890123456790")

        db = lancedb.connect(str(tmp_path / "decimal_precision"))
        schema = pa.schema([("val", pa.decimal128(19, 18))])
        table = db.create_table(
            "decimal_precision",
            pa.table({"val": [low, high]}, schema=schema),
        )

        result = table.search().where(col("val") < lit(high)).to_arrow()
        assert result.num_rows == 1
        assert result["val"][0].as_py() == low

        class Price(Decimal):
            def __str__(self):
                return f"${super().__str__()}"

        result = table.search().where(col("val") == lit(Price(high))).to_arrow()
        assert result["val"].to_pylist() == [high]

    def test_binary_integration(self, type_check_table):
        """Verify that Binary literals are correctly filtered."""
        result = (
            type_check_table.search().where(col("binary") == lit(b"\x01")).to_arrow()
        )
        assert result.num_rows == 1
        assert result["binary"][0].as_py() == b"\x01"

    @pytest.mark.parametrize(
        "value",
        [
            -(2**63) - 1,
            2**64,
            10**400,
            -(10**400),
        ],
    )
    def test_out_of_range_int_literal_raises_overflow(self, value):
        """Out-of-range ints must raise OverflowError instead of coercing to f64."""
        with pytest.raises(OverflowError, match="64-bit integer range"):
            lit(value)
        with pytest.raises(OverflowError, match="64-bit integer range"):
            _ = col("id") == value

    def test_64bit_int_boundary_literals(self, tmp_path):
        """Exact i64::MIN, i64::MAX, and u64::MAX boundaries remain accepted."""
        db = lancedb.connect(str(tmp_path / "int_boundaries"))
        signed = db.create_table(
            "signed",
            pa.table({"id": pa.array([-(2**63), 0, 2**63 - 1], type=pa.int64())}),
        )
        assert signed.search().where(col("id") == lit(-(2**63))).to_list() == [
            {"id": -(2**63)}
        ]
        assert signed.search().where(col("id") == lit(2**63 - 1)).to_list() == [
            {"id": 2**63 - 1}
        ]

        unsigned = db.create_table(
            "unsigned",
            pa.table({"id": pa.array([0, 2**63, 2**64 - 1], type=pa.uint64())}),
        )
        assert unsigned.search().where(col("id") == lit(2**64 - 1)).to_list() == [
            {"id": 2**64 - 1}
        ]


# ── bytes / binary column integration tests ───────────────────────────────────


@pytest.fixture
def binary_table(tmp_path):
    db = lancedb.connect(str(tmp_path))
    data = pa.table(
        {
            "id": [1, 2, 3],
            "payload": pa.array(
                [b"\x01\x02", b"\xca\xfe", b"\xff\x00"],
                type=pa.binary(),
            ),
        }
    )
    return db.create_table("binary_test", data)


class TestExprIsin:
    def test_isin_ints(self):
        assert col("id").isin([1, 2, 3]).to_sql() == "id IN (1, 2, 3)"

    def test_isin_strs(self):
        assert (
            col("status").isin(["active", "pending"]).to_sql()
            == "`status` IN ('active', 'pending')"
        )

    def test_isin_coerces_and_mixes(self):
        assert col("id").isin([lit(1), 2]).to_sql() == "id IN (1, 2)"

    def test_isin_empty(self):
        assert col("id").isin([]).to_sql() == "false"

    def test_isin_filter(self, simple_table):
        result = simple_table.search().where(col("id").isin([1, 3, 5])).to_arrow()
        assert result.num_rows == 3


@pytest.mark.parametrize(
    "expr, sql, ids",
    [
        (
            (~col("flag")).isin([True, False]),
            "(NOT flag) IN (true, false)",
            [1, 3, 4],
        ),
        (
            col("flag") == col("id").isin([1, 3]),
            "(flag = (id IN (1, 3)))",
            [1],
        ),
        ((~col("flag")) <= True, "((NOT flag) <= true)", [1, 3, 4]),
        ((~col("flag")) < col("active"), "((NOT flag) < active)", [1]),
    ],
)
def test_sql_keeps_operand_parentheses(tmp_path, expr, sql, ids):
    table = lancedb.connect(tmp_path).create_table(
        "flags",
        pa.table(
            {
                "id": [1, 2, 3, 4],
                "flag": [True, None, False, True],
                "active": [True, True, False, False],
            }
        ),
    )
    # where() uses the expression directly, while count_rows() and update()
    # convert it to SQL. All of them must select the same rows.
    result = table.search().where(expr).to_arrow()
    assert sorted(result["id"].to_pylist()) == ids
    assert table.count_rows(expr) == len(ids)
    assert table.update(where=expr, values={"id": 0}).rows_updated == len(ids)
    assert expr.to_sql() == sql


# ── null checks ──────────────────────────────────────────────────────────────


@pytest.fixture
def null_table(mem_db):
    return mem_db.create_table(
        "nulls",
        pa.table(
            {
                "id": [1, 2, 3, 4],
                "s": ["a", None, "b", None],
                "n": [None, 1, 2, None],
                "flag": [True, None, False, True],
                "firstName": ["x", None, "y", "z"],
                "hit": [0, 0, 0, 0],
            }
        ),
    )


# These filters can use a scalar index on `s` or `n`.
INDEXABLE_NULL_CHECKS = [
    (col("s").is_null(), "s IS NULL", [2, 4]),
    (col("s").is_not_null(), "s IS NOT NULL", [1, 3]),
    (~col("s").is_null(), "NOT s IS NULL", [1, 3]),
    (col("s").is_null() & (col("id") > 2), "(s IS NULL AND (id > 2))", [4]),
    (
        col("s").is_null() == col("n").is_null(),
        "((s IS NULL) = (n IS NULL))",
        [3, 4],
    ),
]
OTHER_NULL_CHECKS = [
    (col("s").is_null() | (col("id") == 1), "(s IS NULL OR (id = 1))", [1, 2, 4]),
    ((~col("flag")).is_null(), "(NOT flag) IS NULL", [2]),
    ((col("n") + 1).is_null(), "(n + 1) IS NULL", [1, 4]),
    (col("firstName").is_null(), "`firstName` IS NULL", [2]),
    (col("id").is_null(), "id IS NULL", []),
]


@pytest.mark.parametrize(
    "expr, sql, ids, indexed",
    [(*case, False) for case in INDEXABLE_NULL_CHECKS + OTHER_NULL_CHECKS]
    + [(*case, True) for case in INDEXABLE_NULL_CHECKS],
)
def test_null_checks(null_table, expr, sql, ids, indexed):
    if indexed:
        null_table.create_index("s", config=BTree())
        null_table.create_index("n", config=Bitmap())
        plan = null_table.search().where(expr).explain_plan(True)
        assert "ScalarIndexQuery" in plan

    assert expr.to_sql() == sql
    result = null_table.search().where(expr).to_arrow()
    assert sorted(result["id"].to_pylist()) == ids
    assert null_table.count_rows(expr) == len(ids)
    assert null_table.update(where=expr, values={"hit": 1}).rows_updated == len(ids)
    updated = null_table.search().where("hit = 1").to_arrow()
    assert sorted(updated["id"].to_pylist()) == ids
    assert null_table.delete(expr).num_deleted_rows == len(ids)
    remaining = null_table.to_arrow()["id"].to_pylist()
    assert sorted(remaining) == [i for i in [1, 2, 3, 4] if i not in ids]


@pytest.mark.parametrize(
    "values",
    [
        pa.array([float("nan"), None, 1.0]),
        pa.array([[], None, [1]], pa.list_(pa.int64())),
        pa.array([{"a": None}, None, {"a": 1}], pa.struct({"a": pa.int64()})),
    ],
    ids=["nan", "empty_list", "struct_with_null_field"],
)
def test_null_checks_column_types(mem_db, values):
    # Only the second value is null. NaN, an empty list and a struct whose
    # field is null are not.
    table = mem_db.create_table("types", pa.table({"id": [1, 2, 3], "x": values}))
    nulls = table.search().where(col("x").is_null()).to_arrow()
    assert nulls["id"].to_pylist() == [2]
    not_nulls = table.search().where(col("x").is_not_null()).to_arrow()
    assert sorted(not_nulls["id"].to_pylist()) == [1, 3]


def test_null_check_projection(null_table):
    columns = {"id": col("id"), "missing": col("s").is_null()}
    result = null_table.search().select(columns).to_arrow().sort_by("id")
    assert result.to_pydict() == {
        "id": [1, 2, 3, 4],
        "missing": [False, True, False, True],
    }


def test_null_check_merge_insert(null_table):
    source = null_table.search().where("id = 2").to_arrow()
    result = (
        null_table.merge_insert("id")
        .when_not_matched_by_source_delete(col("s").is_null())
        .execute(source)
    )
    # Row 2 is null too, but it is in the source, so only row 4 is deleted.
    assert result.num_deleted_rows == 1
    assert sorted(null_table.to_arrow()["id"].to_pylist()) == [1, 2, 3]


@pytest.fixture
def number_table(mem_db):
    return mem_db.create_table(
        "numbers",
        pa.table(
            {
                "id": [1, 2, 3, 4, 5],
                "n": pa.array([-7, -2, None, 3, 8], pa.int32()),
                "f": pa.array([-1.5, 0.3, None, 2.5, float("nan")], pa.float32()),
                "hit": [0, 0, 0, 0, 0],
            }
        ),
    )


@pytest.mark.parametrize(
    "expr, sql, ids",
    [
        # As in SQL, the result of % takes the sign of the left side.
        (col("n") % 3 == 2, "((n % 3) = 2)", [5]),
        (col("n") % 3 == -1, "((n % 3) = -1)", [1]),
        (10 % col("n") == 1, "((10 % n) = 1)", [4]),
        (col("f") % 2 == 0.5, "((f % 2) = 0.5)", [4]),
        (col("n") * 2 % 5 == 1, "(((n * 2) % 5) = 1)", [4, 5]),
        (-col("n") > 0, "(-n > 0)", [1, 2]),
        (-col("f") < -1, "(-f < -1)", [4]),
        (-(col("n") + 1) > 0, "(-(n + 1) > 0)", [1, 2]),
        (-col("n") % 4 == 3, "((-n % 4) = 3)", [1]),
        ((-col("n")).isin([2, 7]), "-n IN (2, 7)", [1, 2]),
        ((-col("n")).is_null(), "-n IS NULL", [3]),
        # "--" starts a comment in SQL, so a repeated minus needs parentheses.
        (-(-col("n")) > 0, "(-(-n) > 0)", [4, 5]),
        (-(-(-col("n"))) > 0, "(-(-(-n)) > 0)", [1, 2]),
        # A negated number stays a literal and takes the column's type.
        (col("f") == -lit(-0.3), "(f = 0.3)", [2]),
        (col("f").isin([-lit(1.5)]), "f IN (-1.5)", [1]),
        (col("n") > -lit(-5), "(n > 5)", [5]),
        (abs(col("n")) > 5, "(abs(n) > 5)", [1, 5]),
        (abs(col("f")) == 1.5, "(abs(f) = 1.5)", [1]),
        (abs(col("n") - 5) < 4, "(abs((n - 5)) < 4)", [4, 5]),
        (func("abs", col("n")) == 3, "(abs(n) = 3)", [4]),
        (-abs(col("n")) == -2, "(-abs(n) = -2)", [2]),
        (abs(-col("n") % 3) == 1, "(abs((-n % 3)) = 1)", [1]),
    ],
)
def test_arithmetic_operators(number_table, expr, sql, ids):
    assert expr.to_sql() == sql
    result = number_table.search().where(expr).to_arrow()
    assert sorted(result["id"].to_pylist()) == ids
    assert number_table.count_rows(expr) == len(ids)
    assert number_table.update(where=expr, values={"hit": 1}).rows_updated == len(ids)
    updated = number_table.search().where("hit = 1").to_arrow()
    assert sorted(updated["id"].to_pylist()) == ids
    assert number_table.delete(expr).num_deleted_rows == len(ids)
    remaining = number_table.to_arrow()["id"].to_pylist()
    assert sorted(remaining) == [i for i in [1, 2, 3, 4, 5] if i not in ids]


def test_negate_literal():
    assert (-lit(2**63)).to_sql() == str(-(2**63))
    assert (-lit(-(2**63))).to_sql() == str(2**63)
    with pytest.raises(OverflowError, match="64-bit integer range"):
        -lit(2**63 + 1)


@pytest.mark.parametrize("unit", ["us", "ns"])
def test_timedelta_literal_sign(mem_db, unit):
    if unit == "ns":
        pd = pytest.importorskip("pandas")
        delta = pd.Timedelta(1, unit="ns")
    else:
        delta = timedelta(days=1, microseconds=5)
    values = pa.array([-delta, delta, None], pa.duration(unit))
    table = mem_db.create_table("durations", pa.table({"id": [1, 2, 3], "d": values}))
    for expr, expected in [(-lit(delta), [1]), (abs(lit(-delta)), [2])]:
        result = table.search().where(col("d") == expr).to_arrow()
        assert result["id"].to_pylist() == expected


def test_abs_literal_takes_column_type(number_table):
    # As for a negated number, 0.3 is compared as float32.
    result = number_table.search().where(col("f") == abs(lit(-0.3))).to_arrow()
    assert result["id"].to_pylist() == [2]
    assert abs(lit(-3)).to_sql() == "3"


def test_negate_unsupported_type(mem_db):
    table = mem_db.create_table("text", pa.table({"s": ["a"]}))
    with pytest.raises(ValueError, match="Negation only supports numeric"):
        table.search().where(-col("s") == 1).to_arrow()


def test_arithmetic_operators_projection(number_table):
    columns = {
        "id": col("id"),
        "mod": col("n") % 3,
        "neg": -col("n"),
        "double_neg": -(-col("n")),
        "abs": abs(col("n")),
    }
    result = number_table.search().select(columns).to_arrow().sort_by("id")
    assert result.to_pydict() == {
        "id": [1, 2, 3, 4, 5],
        "mod": [-1, -2, None, 0, 2],
        "neg": [7, 2, None, -3, -8],
        "double_neg": [-7, -2, None, 3, 8],
        "abs": [7, 2, None, 3, 8],
    }


@pytest.mark.parametrize(
    "target, value, ids",
    [
        (col("id"), np.int64(3), [3]),
        (col("id"), np.int32(3), [3]),
        (col("score"), np.float32(1.5), [1]),
        (col("id") == 3, np.bool_(True), [3]),
    ],
)
def test_numpy_scalar_literal(simple_table, target, value, ids):
    assert lit(value).to_sql() == lit(value.item()).to_sql()
    result = simple_table.search().where(target == value).to_arrow()
    assert result["id"].to_pylist() == ids


def test_numpy_isin_and_unsupported_values(simple_table):
    result = simple_table.search().where(col("id").isin(np.array([1, 3]))).to_arrow()
    assert result["id"].to_pylist() == [1, 3]
    with pytest.raises(TypeError, match="Unsupported literal type"):
        lit(np.array(3))


@pytest.mark.parametrize("tz", [None, "America/New_York"])
@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
@pytest.mark.parametrize("dtype", ["h", "m", "25s", "s", "ms", "us", "ns"])
def test_numpy_datetime_literal(mem_db, unit, tz, dtype):
    # Ten hours before, at, and ten hours after the literal.
    hours = pa.array(np.array([-10, 0, 10]) * 3600 + 1_704_070_800, pa.int64())
    ts = hours.cast(pa.timestamp("s")).cast(pa.timestamp(unit))
    ts = ts.cast(pa.int64()).cast(pa.timestamp(unit, tz))
    table = mem_db.create_table("t", pa.table({"id": [1, 2, 3], "ts": ts}))
    value = np.datetime64("2024-01-01T01:00:00").astype(f"datetime64[{dtype}]")

    for filt, ids in (
        (col("ts") == value, [2]),
        (col("ts") > value, [3]),
        (value <= col("ts"), [2, 3]),
        (col("ts").isin(np.array([value])), [2]),
    ):
        for where in (filt, filt.to_sql()):
            rows = table.search().where(where).select(["id"]).to_list()
            assert [row["id"] for row in rows] == ids


def test_numpy_datetime_keeps_nanoseconds(mem_db):
    ts = pa.array([1001, 1002, None], pa.timestamp("ns"))
    table = mem_db.create_table("t", pa.table({"id": [1, 2, 3], "ts": ts}))
    values = np.array([1002, "NaT"], dtype="datetime64[ns]")

    rows = table.search().where(col("ts").isin(values)).select(["id"]).to_list()

    assert rows == [{"id": 2}]
    assert table.count_rows(values[0] <= col("ts")) == 1
    assert lit(values[1]).to_sql() == lit(None).to_sql()


@pytest.mark.parametrize("dtype", ["D", "W", "M", "Y"])
def test_numpy_date_literal(mem_db, dtype):
    days = pa.array([date(1959, 12, 31), date(1960, 1, 1), date(1960, 1, 7)])
    data = pa.table({"id": [1, 2, 3], "day": days, "ts": days.cast(pa.timestamp("s"))})
    table = mem_db.create_table("t", data)
    # 1960-01-07 is a Thursday, the day on which NumPy starts its weeks.
    value = np.datetime64("1960-01-07").astype(f"datetime64[{dtype}]")
    first = date(1960, 1, 7) if dtype in ("D", "W") else date(1960, 1, 1)

    assert lit(value).to_sql() == col("x").cast("date32").to_sql().replace(
        "x", str((first - date(1970, 1, 1)).days)
    )
    for name in ("day", "ts"):
        rows = table.search().where(col(name) == value).select(["day"]).to_list()
        assert rows == [{"day": first}]


@pytest.mark.parametrize("dtype", ["m", "2s", "s", "ms", "us", "ns"])
def test_numpy_timedelta_literal(mem_db, dtype):
    data = pa.table(
        {
            "id": [1, 2, 3],
            "d": pa.array([-60, 60, None], pa.duration("s")),
            "ts": pa.array([0, 120, None], pa.timestamp("us")),
        }
    )
    table = mem_db.create_table("t", data)
    minute = np.timedelta64(1, "m").astype(f"timedelta64[{dtype}]")

    for filt, id in (
        (col("d") == minute, 2),
        (minute <= col("d"), 2),
        (col("d") == -lit(minute), 1),
        (col("d") == abs(lit(-minute)), 2),
        (col("ts") + minute == np.datetime64(60, "s"), 1),
    ):
        rows = table.search().where(filt).select(["id"]).to_list()
        assert rows == [{"id": id}]
    assert lit(np.timedelta64("NaT")).to_sql() == lit(None).to_sql()


@pytest.mark.parametrize(
    "value", [np.int64(2), np.float32(1.5), np.bool_(True), np.timedelta64(1, "ns")]
)
def test_numpy_value_on_the_left(value):
    x = col("x")
    for filt, expected in (
        (value == x, x == value),
        (value != x, x != value),
        (value < x, x > value),
        (value <= x, x >= value),
        (value > x, x < value),
        (value >= x, x <= value),
        (value + x, lit(value) + x),
        (value - x, lit(value) - x),
    ):
        assert filt.to_sql() == expected.to_sql()


def test_numpy_functions_of_expressions():
    x, hour = col("x"), np.timedelta64(1, "h")
    for expr, expected in (
        (np.add(1, x), 1 + x),
        (np.subtract(x, hour), x - hour),
        (np.less(hour, x), x > hour),
        (np.bitwise_and(x > 1, x < 5), (x > 1) & (x < 5)),
        (np.array([1, 2])[0] * x, 1 * x),
        ((np.array([1, 2]) + x)[1], 2 + x),
    ):
        assert expr.to_sql() == expected.to_sql()
    with pytest.raises(TypeError, match="ambiguous"):
        np.array([1, 2]) < x


@pytest.mark.parametrize(
    "value, message",
    [
        (np.datetime64(1, "ps"), "sub-nanosecond"),
        (np.datetime64(2**62, "h"), "out of range"),
        (np.datetime64(2**31, "D"), "out of range"),
        (np.datetime64(2**62, "Y"), "out of range"),
        (np.timedelta64(2**62, "m"), "out of range"),
        (np.timedelta64(1, "Y"), "Cannot represent"),
        (np.timedelta64(1, "ps"), "Cannot represent"),
    ],
)
def test_numpy_time_literal_out_of_range(value, message):
    with pytest.raises(ValueError, match=message):
        lit(value)


class TestExprBytesIntegration:
    def test_binary_equality_filter(self, binary_table):
        result = (
            binary_table.search().where(col("payload") == lit(b"\xca\xfe")).to_arrow()
        )
        assert result.num_rows == 1
        assert result["id"][0].as_py() == 2

    def test_binary_ne_filter(self, binary_table):
        result = (
            binary_table.search().where(col("payload") != lit(b"\x01\x02")).to_arrow()
        )
        assert result.num_rows == 2

    def test_binary_compound_filter(self, binary_table):
        result = (
            binary_table.search()
            .where((col("payload") == lit(b"\x01\x02")) | (col("id") == lit(3)))
            .to_arrow()
        )
        assert result.num_rows == 2


# ── datetime / timezone integration for lit() (issue #3262) ──────────────────


class TestExprDatetimeTimezoneIntegration:
    """Integration coverage for lit(datetime) against table timestamp columns.

    PyArrow stores naive timestamps as UTC wall-clock microseconds. Python's
    datetime.timestamp() treats naive values as *local* time, which used to
    shift lit(naive) by the host UTC offset and break equality filters on
    non-UTC machines. These cases lock the expected semantics.
    """

    def test_both_naive_match(self, tmp_path):
        """Table naive + lit naive with the same wall clock must match."""
        db = lancedb.connect(str(tmp_path / "naive"))
        ts = datetime(2024, 7, 1, 10, 0, 0)
        table = db.create_table(
            "t", [{"id": 1, "ts": ts}, {"id": 2, "ts": datetime(2024, 7, 2, 10, 0, 0)}]
        )
        result = table.search().where(col("ts") == lit(ts)).to_list()
        assert len(result) == 1
        assert result[0]["id"] == 1

    @pytest.mark.parametrize(
        "ts", [datetime.max, datetime.max.replace(tzinfo=timezone.utc)]
    )
    def test_lit_preserves_last_microsecond(self, tmp_path, ts):
        db = lancedb.connect(str(tmp_path))
        table = db.create_table(
            "t", [{"ts": ts - timedelta(microseconds=1)}, {"ts": ts}]
        )
        result = table.search().where(col("ts") == lit(ts)).to_list()
        assert result == [{"ts": ts}]

    @pytest.mark.parametrize(
        "year, offset",
        [
            (1, None),
            (1, timedelta(hours=1)),
            (2500, None),
            (2500, timedelta(hours=5, minutes=30)),
        ],
    )
    def test_lit_preserves_microseconds_far_from_epoch(self, tmp_path, year, offset):
        ts = datetime(year, 1, 1, microsecond=1)
        value = ts if offset is None else (ts + offset).replace(tzinfo=timezone(offset))
        expr = lit(value)
        assert ts.isoformat(sep=" ") in expr.to_sql()

        db = lancedb.connect(str(tmp_path))
        table = db.create_table(
            "t", [{"ts": ts}, {"ts": ts + timedelta(microseconds=1)}]
        )
        result = table.search().where(col("ts") == expr).to_list()
        assert result == [{"ts": ts}]

    def test_both_same_timezone_match(self, tmp_path):
        """Table UTC + lit UTC for the same instant must match."""
        db = lancedb.connect(str(tmp_path / "utc"))
        ts = datetime(2024, 7, 1, 10, 0, 0, tzinfo=timezone.utc)
        table = db.create_table(
            "t",
            pa.table(
                {
                    "id": [1, 2],
                    "ts": pa.array(
                        [ts, datetime(2024, 7, 2, 10, 0, 0, tzinfo=timezone.utc)],
                        type=pa.timestamp("us", tz="UTC"),
                    ),
                }
            ),
        )
        result = table.search().where(col("ts") == lit(ts)).to_list()
        assert len(result) == 1
        assert result[0]["id"] == 1

    def test_different_timezones_same_instant(self, tmp_path):
        """UTC table row equals lit of the same instant in a different zone."""
        db = lancedb.connect(str(tmp_path / "diff_tz"))
        ts_utc = datetime(2024, 7, 1, 10, 0, 0, tzinfo=timezone.utc)
        # Same instant as 06:00 in UTC-4
        ts_est = datetime(2024, 7, 1, 6, 0, 0, tzinfo=timezone(timedelta(hours=-4)))
        table = db.create_table(
            "t",
            pa.table(
                {
                    "id": [1],
                    "ts": pa.array([ts_utc], type=pa.timestamp("us", tz="UTC")),
                }
            ),
        )
        result = table.search().where(col("ts") == lit(ts_est)).to_list()
        assert len(result) == 1
        assert result[0]["id"] == 1

    @pytest.mark.parametrize("tz", ["America/New_York", "+05:30"])
    def test_table_in_other_timezone(self, mem_db, tz):
        """An aware lit is compared as an instant, whatever zone the column has."""
        hours = [datetime(2024, 7, 1, h, tzinfo=timezone.utc) for h in (9, 10, 11)]
        ts = pa.array(hours, type=pa.timestamp("us", tz=tz))
        table = mem_db.create_table("t", pa.table({"id": [1, 2, 3], "ts": ts}))

        def matches(expr):
            return table.search().where(expr).to_arrow()["id"].to_pylist()

        assert matches(col("ts") < lit(hours[1])) == [1]
        assert matches(col("ts") == lit(hours[1])) == [2]
        assert matches(col("ts").isin([hours[0], hours[2]])) == [1, 3]

    @pytest.mark.parametrize("tz", [None, "America/New_York"])
    @pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
    def test_naive_literal_on_every_unit(self, mem_db, unit, tz):
        """A naive lit is exact wall-clock time, whatever unit the column has."""
        zone = timezone(timedelta(hours=-4)) if tz else None
        hours = [datetime(2024, 7, 1, h, tzinfo=zone) for h in (9, 10, 11)]
        ts = pa.array(hours, type=pa.timestamp(unit, tz=tz))
        data = pa.table({"id": [1, 2, 3], "ts": ts})

        # 1 us after 10:00 matches no row and lies between the last two.
        ten = datetime(2024, 7, 1, 10)
        after_ten = ten + timedelta(microseconds=1)
        for expr, expected in [
            (col("ts") == lit(ten), [2]),
            (col("ts") == lit(after_ten), []),
            (col("ts") < lit(after_ten), [1, 2]),
        ]:
            table = mem_db.create_table("t", data, mode="overwrite")
            assert table.search().where(expr).to_arrow()["id"].to_pylist() == expected

            assert table.delete(expr).num_deleted_rows == len(expected)
            table = mem_db.create_table("t", data, mode="overwrite")
            merge = table.merge_insert("id").when_not_matched_by_source_delete(expr)
            source = pa.table({"id": [0], "ts": ts[:1]})
            assert merge.execute(source).num_deleted_rows == len(expected)

    def test_table_tz_literal_naive(self, tmp_path):
        """UTC table + naive lit uses wall-clock equality (10:00 == 10:00 UTC)."""
        db = lancedb.connect(str(tmp_path / "tz_naive"))
        ts_utc = datetime(2024, 7, 1, 10, 0, 0, tzinfo=timezone.utc)
        ts_naive = datetime(2024, 7, 1, 10, 0, 0)
        table = db.create_table(
            "t",
            pa.table(
                {
                    "id": [1],
                    "ts": pa.array([ts_utc], type=pa.timestamp("us", tz="UTC")),
                }
            ),
        )
        result = table.search().where(col("ts") == lit(ts_naive)).to_list()
        assert len(result) == 1
        assert result[0]["id"] == 1

    def test_table_naive_literal_aware(self, tmp_path):
        """Naive table + UTC lit with the same wall clock must match."""
        db = lancedb.connect(str(tmp_path / "naive_aware"))
        ts_naive = datetime(2024, 7, 1, 10, 0, 0)
        ts_utc = datetime(2024, 7, 1, 10, 0, 0, tzinfo=timezone.utc)
        table = db.create_table("t", [{"id": 1, "ts": ts_naive}])
        result = table.search().where(col("ts") == lit(ts_utc)).to_list()
        assert len(result) == 1
        assert result[0]["id"] == 1

    def test_naive_lit_sql_is_wall_clock_not_local_shifted(self):
        """Regression: naive lit must not apply the host local UTC offset."""
        ts = datetime(2024, 7, 1, 10, 0, 0)
        sql = lit(ts).to_sql()
        # Must encode 10:00 wall clock, not 10:00+local_offset.
        assert "2024-07-01 10:00:00" in sql


# ── where(Expr) must never rely on the truthiness of the filter ──────────────


@pytest.fixture
def search_table(tmp_path):
    db = lancedb.connect(str(tmp_path))
    data = pa.table(
        {
            "id": list(range(12)),
            "g": [i % 2 for i in range(12)],
            "text": ["keep" if i < 9 else "other" for i in range(12)],
            "vector": pa.FixedSizeListArray.from_arrays(
                pa.array([float(i) for i in range(12) for _ in range(2)], pa.float32()),
                2,
            ),
        }
    )
    table = db.create_table("search", data)
    table.create_index("text", config=FTS())
    return table


def _ids(rows):
    return sorted(r["id"] for r in rows)


class TestExprWhereBuilders:
    def test_chained_comparison_is_rejected_before_querying(self, search_table):
        # The silent bug: this used to return ids 0..4 (lower bound dropped).
        with pytest.raises(TypeError, match="ambiguous"):
            search_table.search().where(lit(2) < col("id") < lit(5))

    def test_plain_where_expr(self, search_table):
        where = (lit(2) < col("id")) & (col("id") < lit(5))
        rows = search_table.search().where(where).limit(100).to_list()
        assert _ids(rows) == [3, 4]

    def test_vector_where_expr(self, search_table):
        where = (col("id") > lit(7)) & (col("g") == lit(0))
        rows = search_table.search([0.0, 0.0]).where(where).limit(100).to_list()
        assert _ids(rows) == [8, 10]

    def test_fts_where_expr(self, search_table):
        where = (col("id") > lit(3)) | (col("g") == lit(1))
        rows = (
            search_table.search("keep", query_type="fts")
            .where(where)
            .limit(100)
            .to_list()
        )
        # "keep" matches ids 0..8; filter keeps id > 3 or odd ids.
        assert _ids(rows) == [1, 3, 4, 5, 6, 7, 8]

    def test_hybrid_where_expr(self, search_table):
        # The hybrid builder used to test ``if self._where:``; that must not
        # call bool() on an Expr now that it raises.
        where = (col("id") > lit(3)) & (col("g") == lit(0))
        rows = (
            search_table.search(query_type="hybrid")
            .vector([0.0, 0.0])
            .text("keep")
            .where(where)
            .limit(100)
            .to_list()
        )
        # Hybrid search fuses the vector and FTS results, and the filter applies
        # to both sides: the vector side alone returns every row passing it.
        assert _ids(rows) == [4, 6, 8, 10]

    def test_hybrid_where_sql_string_still_works(self, search_table):
        rows = (
            search_table.search(query_type="hybrid")
            .vector([0.0, 0.0])
            .text("keep")
            .where("id > 3 AND g = 0")
            .limit(100)
            .to_list()
        )
        assert _ids(rows) == [4, 6, 8, 10]

    def test_hybrid_empty_where_is_ignored(self, search_table):
        rows = (
            search_table.search(query_type="hybrid")
            .vector([0.0, 0.0])
            .text("keep")
            .where("")
            .limit(100)
            .to_list()
        )
        assert _ids(rows) == list(range(12))

    def test_repeated_where_expr_combines(self, search_table):
        rows = (
            search_table.search()
            .where(col("id") > lit(2))
            .where(col("id") < lit(5))
            .limit(100)
            .to_list()
        )
        assert _ids(rows) == [3, 4]

    def test_query_model_with_expr_filter(self, search_table):
        query = search_table.search().where(col("id") > lit(2)).to_query_object()
        assert isinstance(query.filter, Expr)

    @pytest.mark.asyncio
    async def test_async_where_expr(self, tmp_path):
        db = await lancedb.connect_async(str(tmp_path))
        table = await db.create_table(
            "t", pa.table({"id": list(range(12)), "g": [i % 2 for i in range(12)]})
        )
        where = (col("id") > lit(7)) & (col("g") == lit(0))
        rows = await table.query().where(where).to_list()
        assert _ids(rows) == [8, 10]
        with pytest.raises(TypeError, match="ambiguous"):
            table.query().where(lit(2) < col("id") < lit(5))

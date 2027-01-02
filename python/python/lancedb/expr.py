# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Type-safe expression builder for filters and projections.

Instead of writing raw SQL strings you can build expressions with Python
operators::

    from lancedb.expr import col, lit

    # filter: age > 18 AND status = 'active'
    filt = (col("age") > lit(18)) & (col("status") == lit("active"))

    # projection: compute a derived column
    proj = {"score": col("raw_score") * lit(1.5)}

    table.search().where(filt).select(proj).to_list()
"""

from __future__ import annotations

import operator
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import Iterable, Union
from uuid import UUID

import numpy as np
import pyarrow as pa

from lancedb._lancedb import PyExpr, expr_col, expr_lit, expr_func
from lancedb.dependencies import _check_for_pandas, pandas as pd
from lancedb.util import numpy_datetime_to_arrow, numpy_timedelta_to_arrow

__all__ = ["Expr", "col", "lit", "func"]

_NOT_LITERAL = object()

_STR_TO_PA_TYPE: dict = {
    "bool": pa.bool_(),
    "boolean": pa.bool_(),
    "int8": pa.int8(),
    "int16": pa.int16(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "uint8": pa.uint8(),
    "uint16": pa.uint16(),
    "uint32": pa.uint32(),
    "uint64": pa.uint64(),
    "float16": pa.float16(),
    "float32": pa.float32(),
    "float": pa.float32(),
    "float64": pa.float64(),
    "double": pa.float64(),
    "string": pa.string(),
    "utf8": pa.string(),
    "str": pa.string(),
    "large_string": pa.large_utf8(),
    "large_utf8": pa.large_utf8(),
    "date32": pa.date32(),
    "date": pa.date32(),
    "date64": pa.date64(),
}


def _coerce(value: "ExprLike") -> "Expr":
    """Return *value* as an :class:`Expr`, wrapping plain Python values via
    :func:`lit` if needed."""
    if isinstance(value, Expr):
        return value
    return lit(value)


def _is_signed_literal(value: object) -> bool:
    """Whether Python can change the sign of a literal before it is sent.

    The query engine cannot negate a duration.
    """
    return isinstance(
        value, (int, float, timedelta, np.timedelta64)
    ) and not isinstance(value, bool)


# NumPy's comparisons, with the operators for ``expr <= value`` and ``value <= expr``.
_COMPARISONS = {
    np.equal: (operator.eq, operator.eq),
    np.not_equal: (operator.ne, operator.ne),
    np.less: (operator.lt, operator.gt),
    np.less_equal: (operator.le, operator.ge),
    np.greater: (operator.gt, operator.lt),
    np.greater_equal: (operator.ge, operator.le),
}


def _as_object(value: object) -> object:
    """Wrap an expression in an object array, which NumPy does not dispatch on."""
    if isinstance(value, np.generic):
        value = lit(value)
    if not isinstance(value, Expr):
        return value
    array = np.empty((), dtype=object)
    array[()] = value
    return array


# Type alias used in annotations.
ExprLike = Union[
    "Expr",
    bool,
    int,
    float,
    str,
    bytes,
    date,
    datetime,
    time,
    timedelta,
    Decimal,
    UUID,
    Enum,
]


class Expr:
    """A type-safe expression node.

    Construct instances with :func:`col` and :func:`lit`, then combine them
    using Python operators or the named methods below.

    Examples
    --------
    >>> from lancedb.expr import col, lit
    >>> filt = (col("age") > lit(18)) & (col("name").lower() == lit("alice"))
    >>> proj = {"double": col("x") * lit(2)}

    Notes
    -----
    An ``Expr`` has no Python truth value: ``bool(expr)`` raises ``TypeError``.
    Combine expressions with ``&``, ``|`` and ``~`` (wrapping each comparison in
    parentheses) instead of ``and``, ``or`` and ``not``, and write a range as
    ``(col("x") > 1) & (col("x") < 5)`` rather than ``1 < col("x") < 5``.

    Comparing with ``None`` never matches a row, as in SQL. To check for missing
    values, use [is_null][lancedb.expr.Expr.is_null] or
    [is_not_null][lancedb.expr.Expr.is_not_null].

    As in a SQL filter, a literal takes the type of the column it is compared
    with, so ``col("score") > 0.3`` does not match a ``float32`` 0.3. Use
    ``col("score").cast("float64")`` to compare in another type.

    The result of ``%`` takes the sign of the left side, as in SQL: where ``x`` is
    -7, ``col("x") % 3`` is -1, not 2 as in Python.
    """

    # Make Expr unhashable so that == returns an Expr rather than being used
    # for dict keys / set membership.
    __hash__ = None  # type: ignore[assignment]

    def __array_ufunc__(self, ufunc, method, *inputs, **kwargs):
        """Evaluate ``np_value <= expr`` and ``np.add(1, expr)``.

        NumPy itself would turn a nanosecond datetime64 or timedelta64 into a
        plain int.
        """
        # For ``np_value <= expr`` the value comes as an array without dimensions.
        inputs = [
            value[()] if isinstance(value, np.ndarray) and value.ndim == 0 else value
            for value in inputs
        ]
        if (
            ufunc in _COMPARISONS
            and method == "__call__"
            and not kwargs
            and not any(isinstance(value, np.ndarray) for value in inputs)
        ):
            left, right = inputs
            compare, reflected = _COMPARISONS[ufunc]
            if isinstance(left, Expr):
                return compare(left, right)
            return reflected(right, left)
        # As objects, the operators of the expressions do the rest.
        return getattr(ufunc, method)(*map(_as_object, inputs), **kwargs)

    def __init__(
        self,
        inner: PyExpr,
        *,
        column_path: str | None = None,
        literal_value: object = _NOT_LITERAL,
    ) -> None:
        self._inner = inner
        self._column_path = column_path
        self._literal_value = literal_value

    def __bool__(self) -> bool:
        # An Expr describes a predicate that the query engine evaluates per row,
        # so it has no Python truth value. Without this, ``and`` / ``or`` /
        # ``not`` and chained comparisons (``1 < col("x") < 5``) would silently
        # keep a single operand and drop the rest of the filter.
        raise TypeError(
            "The truth value of an Expr is ambiguous. Combine expressions with "
            "'&' (and), '|' (or) and '~' (not), and wrap each comparison in "
            "parentheses, e.g. (col('x') > 1) & (col('x') < 5). Do not use "
            "'and', 'or', 'not', 'in' or chained comparisons such as "
            "1 < col('x') < 5; use Expr.isin() for membership."
        )

    # ── comparisons ──────────────────────────────────────────────────────────

    def __eq__(self, other: ExprLike) -> "Expr":  # type: ignore[override]
        """Equal to (``col("x") == 1``)."""
        return Expr(self._inner.eq(_coerce(other)._inner))

    def __ne__(self, other: ExprLike) -> "Expr":  # type: ignore[override]
        """Not equal to (``col("x") != 1``)."""
        return Expr(self._inner.ne(_coerce(other)._inner))

    def __lt__(self, other: ExprLike) -> "Expr":
        """Less than (``col("x") < 1``)."""
        return Expr(self._inner.lt(_coerce(other)._inner))

    def __le__(self, other: ExprLike) -> "Expr":
        """Less than or equal to (``col("x") <= 1``)."""
        return Expr(self._inner.lte(_coerce(other)._inner))

    def __gt__(self, other: ExprLike) -> "Expr":
        """Greater than (``col("x") > 1``)."""
        return Expr(self._inner.gt(_coerce(other)._inner))

    def __ge__(self, other: ExprLike) -> "Expr":
        """Greater than or equal to (``col("x") >= 1``)."""
        return Expr(self._inner.gte(_coerce(other)._inner))

    # ── logical ──────────────────────────────────────────────────────────────

    def __and__(self, other: "Expr") -> "Expr":
        """Logical AND (``expr_a & expr_b``)."""
        return Expr(self._inner.and_(_coerce(other)._inner))

    def __rand__(self, other: ExprLike) -> "Expr":
        """Right-hand logical AND (``True & expr``)."""
        return Expr(_coerce(other)._inner.and_(self._inner))

    def __or__(self, other: "Expr") -> "Expr":
        """Logical OR (``expr_a | expr_b``)."""
        return Expr(self._inner.or_(_coerce(other)._inner))

    def __ror__(self, other: ExprLike) -> "Expr":
        """Right-hand logical OR (``False | expr``)."""
        return Expr(_coerce(other)._inner.or_(self._inner))

    def __invert__(self) -> "Expr":
        """Logical NOT (``~expr``)."""
        return Expr(self._inner.not_())

    # ── arithmetic ───────────────────────────────────────────────────────────

    def __add__(self, other: ExprLike) -> "Expr":
        """Add (``col("x") + 1``)."""
        return Expr(self._inner.add(_coerce(other)._inner))

    def __radd__(self, other: ExprLike) -> "Expr":
        """Right-hand add (``1 + col("x")``)."""
        return Expr(_coerce(other)._inner.add(self._inner))

    def __sub__(self, other: ExprLike) -> "Expr":
        """Subtract (``col("x") - 1``)."""
        return Expr(self._inner.sub(_coerce(other)._inner))

    def __rsub__(self, other: ExprLike) -> "Expr":
        """Right-hand subtract (``1 - col("x")``)."""
        return Expr(_coerce(other)._inner.sub(self._inner))

    def __mul__(self, other: ExprLike) -> "Expr":
        """Multiply (``col("x") * 2``)."""
        return Expr(self._inner.mul(_coerce(other)._inner))

    def __rmul__(self, other: ExprLike) -> "Expr":
        """Right-hand multiply (``2 * col("x")``)."""
        return Expr(_coerce(other)._inner.mul(self._inner))

    def __truediv__(self, other: ExprLike) -> "Expr":
        """Divide (``col("x") / 2``)."""
        return Expr(self._inner.div(_coerce(other)._inner))

    def __rtruediv__(self, other: ExprLike) -> "Expr":
        """Right-hand divide (``1 / col("x")``)."""
        return Expr(_coerce(other)._inner.div(self._inner))

    def __mod__(self, other: ExprLike) -> "Expr":
        """Remainder (``col("x") % 2``), with the sign of the left side."""
        return Expr(self._inner.modulo(_coerce(other)._inner))

    def __rmod__(self, other: ExprLike) -> "Expr":
        """Right-hand remainder (``10 % col("x")``)."""
        return Expr(_coerce(other)._inner.modulo(self._inner))

    def __neg__(self) -> "Expr":
        """Negate (``-col("x")``)."""
        # Keep a negated number a literal, so that it still takes the type of
        # the column it is compared with.
        value = self._literal_value
        if _is_signed_literal(value):
            return lit(-value)
        return Expr(self._inner.neg())

    def __abs__(self) -> "Expr":
        """Absolute value (``abs(col("x"))``)."""
        value = self._literal_value
        if _is_signed_literal(value):
            return lit(abs(value))
        return Expr(self._inner.abs())

    # ── string methods ───────────────────────────────────────────────────────

    def lower(self) -> "Expr":
        """Convert string column values to lowercase."""
        return Expr(self._inner.lower())

    def upper(self) -> "Expr":
        """Convert string column values to uppercase."""
        return Expr(self._inner.upper())

    def contains(self, substr: "ExprLike") -> "Expr":
        """Return True where the string contains *substr*."""
        return Expr(self._inner.contains(_coerce(substr)._inner))

    def isin(self, values: "Iterable[ExprLike]") -> "Expr":
        """Return True where the value is one of *values* (SQL ``IN``)."""
        inner = [_coerce(v)._inner for v in values]
        return Expr(self._inner.isin(inner))

    # ── type cast ────────────────────────────────────────────────────────────

    def cast(self, data_type: Union[str, "pa.DataType"]) -> "Expr":
        """Cast values to *data_type*.

        Parameters
        ----------
        data_type:
            A PyArrow ``DataType`` (e.g. ``pa.int32()``) or one of the type
            name strings: ``"bool"``, ``"int8"``, ``"int16"``, ``"int32"``,
            ``"int64"``, ``"uint8"``–``"uint64"``, ``"float32"``,
            ``"float64"``, ``"string"``, ``"date32"``, ``"date64"``.
        """
        if isinstance(data_type, str):
            try:
                data_type = _STR_TO_PA_TYPE[data_type]
            except KeyError:
                raise ValueError(
                    f"unsupported data type: '{data_type}'. Supported: "
                    f"{', '.join(_STR_TO_PA_TYPE)}"
                )
        return Expr(self._inner.cast(data_type))

    # ── null checks ──────────────────────────────────────────────────────────

    def is_null(self) -> "Expr":
        """Return True where the value is NULL (SQL ``IS NULL``).

        Use this instead of ``col("x") == None``, which never matches a row
        because comparing with NULL is never true in SQL.

        Examples
        --------
        >>> from lancedb.expr import col
        >>> col("age").is_null() | (col("age") > 18)
        Expr((age IS NULL OR (age > 18)))
        """
        return Expr(self._inner.is_null())

    def is_not_null(self) -> "Expr":
        """Return True where the value is not NULL (SQL ``IS NOT NULL``).

        Use this instead of ``col("x") != None``, which never matches a row
        because comparing with NULL is never true in SQL.

        Examples
        --------
        >>> from lancedb.expr import col
        >>> col("age").is_not_null()
        Expr(age IS NOT NULL)
        """
        return Expr(self._inner.is_not_null())

    # ── named comparison helpers (alternative to operators) ──────────────────

    def eq(self, other: ExprLike) -> "Expr":
        """Equal to."""
        return self.__eq__(other)

    def ne(self, other: ExprLike) -> "Expr":
        """Not equal to."""
        return self.__ne__(other)

    def lt(self, other: ExprLike) -> "Expr":
        """Less than."""
        return self.__lt__(other)

    def lte(self, other: ExprLike) -> "Expr":
        """Less than or equal to."""
        return self.__le__(other)

    def gt(self, other: ExprLike) -> "Expr":
        """Greater than."""
        return self.__gt__(other)

    def gte(self, other: ExprLike) -> "Expr":
        """Greater than or equal to."""
        return self.__ge__(other)

    def and_(self, other: "Expr") -> "Expr":
        """Logical AND."""
        return self.__and__(other)

    def or_(self, other: "Expr") -> "Expr":
        """Logical OR."""
        return self.__or__(other)

    # ── utilities ────────────────────────────────────────────────────────────

    def _column_name(self) -> str | None:
        """Return the source name when this is a bare column expression."""
        return self._inner.column_name()

    def to_sql(self) -> str:
        """Render the expression as a SQL string (useful for debugging)."""
        return self._inner.to_sql()

    def __repr__(self) -> str:
        return f"Expr({self._inner.to_sql()})"


# ── free functions ────────────────────────────────────────────────────────────


def col(name: str) -> Expr:
    """Reference a table column by name.

    Parameters
    ----------
    name:
        The column name.

    Examples
    --------
    >>> from lancedb.expr import col, lit
    >>> col("age") > lit(18)
    Expr((age > 18))
    """
    return Expr(expr_col(name), column_path=name)


def lit(
    value: Union[
        bool,
        int,
        float,
        str,
        bytes,
        date,
        datetime,
        time,
        timedelta,
        Decimal,
        UUID,
        Enum,
        None,
    ],
) -> Expr:
    """Create a literal (constant) value expression.

    Parameters
    ----------
    value:
        A Python ``bool``, ``int``, ``float``, ``str``, ``bytes``, ``date``,
        ``datetime``, ``time`` without a timezone, ``timedelta``, ``Decimal``,
        ``UUID``, ``Enum`` member, or ``None`` for SQL NULL. A ``UUID`` becomes
        its 16 bytes, which is how UUID columns store it. An ``Enum`` member
        becomes its value. A ``time`` can only be compared with microsecond time
        columns, the type Arrow gives Python ``time`` values. NumPy boolean,
        integer and floating point scalars are converted with ``.item()``.
        ``np.datetime64`` and ``np.timedelta64`` keep their unit, down to
        nanoseconds. pandas ``NA`` and ``NaT`` and NumPy ``NaT`` are converted to
        SQL NULL. ``np.longdouble`` is not supported on platforms where it is
        wider than ``float64``.

    Notes
    -----
    A timezone-aware ``datetime`` is compared as an instant, whatever timezone
    the column has. A naive one is compared as wall-clock time in the column's
    timezone. If a clock change skips or repeats that time, the filter raises an
    error, so pass an aware ``datetime`` there.

    An ``np.datetime64`` has no timezone and is compared as UTC, as in
    ``update()``. For a pandas column with a timezone, ``.values`` holds UTC times
    too. To compare with the local time of the column instead, pass a naive
    ``datetime``, for example ``value.astype("datetime64[us]").item()``. An
    ``np.datetime64`` without a time of day, such as
    ``np.datetime64("2024-01-01")``, is a date.

    Selecting an aware ``datetime`` literal returns ``timestamp[us, tz=UTC]``.
    Cast the literal for another type: ``pa.timestamp("us", tz="Asia/Tokyo")``
    gives the same instant in that timezone, and ``pa.timestamp("us")`` gives
    the UTC time without a timezone.

    Examples
    --------
    >>> from lancedb.expr import col, lit
    >>> col("price") * lit(1.1)
    Expr((price * 1.1))
    """
    # timedelta64 subclasses np.integer, but .item() would lose its unit.
    if isinstance(value, (np.datetime64, np.timedelta64)):
        if isinstance(value, np.datetime64):
            scalar = numpy_datetime_to_arrow(value)
        else:
            scalar = numpy_timedelta_to_arrow(value)
        if scalar is None:
            return lit(None)
        return Expr(expr_lit(scalar.value).cast(scalar.type), literal_value=value)

    if isinstance(value, (np.bool_, np.integer, np.floating)):
        value = value.item()

    # Write the member's value, as ingestion and update() do.
    if isinstance(value, Enum):
        return lit(value.value)

    if isinstance(value, UUID):
        value = value.bytes

    if _check_for_pandas(value):
        if value is pd.NA or value is pd.NaT:
            value = None
        elif isinstance(value, pd.Timestamp):
            # Preserve nanoseconds and dates outside the nanosecond range.
            unit = getattr(value, "unit", "ns")  # pandas < 2 always used nanoseconds
            dtype = pa.timestamp(unit, tz="UTC" if value.tzinfo else None)
            ticks = int(value.asm8.view("i8"))
            return Expr(expr_lit(ticks).cast(dtype), literal_value=value)
        elif isinstance(value, pd.Timedelta):
            unit = getattr(value, "unit", "ns")
            ticks = int(value.asm8.view("i8"))
            return Expr(expr_lit(ticks).cast(pa.duration(unit)), literal_value=value)

    if value is not None and not isinstance(
        value,
        (bool, int, float, str, bytes, date, datetime, time, timedelta, Decimal),
    ):
        raise TypeError(f"Unsupported literal type: {type(value).__name__}")

    if isinstance(value, (time, timedelta)):
        if isinstance(value, time) and value.utcoffset() is not None:
            raise ValueError(
                "time values with a timezone cannot be used as literals, "
                "because Arrow time columns do not store one"
            )
        scalar = pa.scalar(value)
        return Expr(expr_lit(scalar.value).cast(scalar.type), literal_value=value)

    if isinstance(value, datetime) and value.utcoffset() is not None:
        # expr_lit returns the UTC wall clock without a zone. A column in another
        # zone would read that as its own local time, so attach the zone here.
        utc = pa.timestamp("us", tz="UTC")
        return Expr(expr_lit(value).cast(utc), literal_value=value)

    return Expr(expr_lit(value), literal_value=value)


def func(name: str, *args: ExprLike) -> Expr:
    """Call an arbitrary SQL function by name.

    Parameters
    ----------
    name:
        The SQL function name (e.g. ``"lower"``, ``"upper"``).
    *args:
        The function arguments as :class:`Expr` or plain Python literals.

    Examples
    --------
    >>> from lancedb.expr import col, func
    >>> func("lower", col("name"))
    Expr(lower(`name`))
    """
    inner_args = [_coerce(a)._inner for a in args]
    return Expr(expr_func(name, inner_args))

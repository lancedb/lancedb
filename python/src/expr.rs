// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! PyO3 bindings for the LanceDB expression builder API.
//!
//! This module exposes [`PyExpr`] and helper free functions so Python can
//! build type-safe filter / projection expressions that map directly to
//! DataFusion [`Expr`] nodes, bypassing SQL string parsing.

use std::ops::{Add, Div, Mul, Neg, Not, Rem, Sub};

use arrow::{datatypes::DataType, pyarrow::PyArrowType};
use datafusion::logical_expr::{BinaryExpr, Operator};
use datafusion_common::ScalarValue;
use lancedb::expr::{
    DfExpr, abs, col as ldb_col, contains, expr_cast, is_in, lit as df_lit, lower, upper,
};
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDate, PyDateTime, PyInt, PyType};
use pyo3::{
    Bound, PyAny, PyResult,
    exceptions::{PyOverflowError, PyValueError},
    prelude::*,
    pyfunction,
};

/// A type-safe DataFusion expression.
///
/// Instances are constructed via the free functions [`expr_col`] and
/// [`expr_lit`] and combined with the methods on this struct.  On the Python
/// side a thin wrapper class (`lancedb.expr.Expr`) delegates to these methods
/// and adds Python operator overloads.
#[pyclass(name = "PyExpr", from_py_object)]
#[derive(Clone)]
pub struct PyExpr(pub DfExpr);

/// Combine two expressions while keeping associative boolean operators balanced.
///
/// Python builds a chain such as `a | b | c` one operation at a time. Appending
/// each operand directly would create a left-deep DataFusion tree, which can
/// overflow the stack in expression visitors and produces SQL nested deeply
/// enough to exceed the parser recursion limit. Flattening only the matching
/// associative operator preserves operand order and gives the result logarithmic
/// depth.
fn combine_associative(left: DfExpr, right: DfExpr, op: Operator) -> DfExpr {
    let mut pending = vec![right, left];
    let mut operands = Vec::new();

    while let Some(expr) = pending.pop() {
        match expr {
            DfExpr::BinaryExpr(binary) if binary.op == op => {
                pending.push(*binary.right);
                pending.push(*binary.left);
            }
            other => operands.push(other),
        }
    }

    while operands.len() > 1 {
        let mut next_level = Vec::with_capacity(operands.len().div_ceil(2));
        let mut level = operands.into_iter();
        while let Some(left) = level.next() {
            match level.next() {
                Some(right) => next_level.push(DfExpr::BinaryExpr(BinaryExpr::new(
                    Box::new(left),
                    op,
                    Box::new(right),
                ))),
                None => next_level.push(left),
            }
        }
        operands = next_level;
    }

    operands.pop().expect("left and right supply operands")
}

#[pymethods]
impl PyExpr {
    // ── comparisons ──────────────────────────────────────────────────────────

    fn eq(&self, other: &Self) -> Self {
        Self(self.0.clone().eq(other.0.clone()))
    }

    fn ne(&self, other: &Self) -> Self {
        Self(self.0.clone().not_eq(other.0.clone()))
    }

    fn lt(&self, other: &Self) -> Self {
        Self(self.0.clone().lt(other.0.clone()))
    }

    fn lte(&self, other: &Self) -> Self {
        Self(self.0.clone().lt_eq(other.0.clone()))
    }

    fn gt(&self, other: &Self) -> Self {
        Self(self.0.clone().gt(other.0.clone()))
    }

    fn gte(&self, other: &Self) -> Self {
        Self(self.0.clone().gt_eq(other.0.clone()))
    }

    // ── logical ──────────────────────────────────────────────────────────────

    fn and_(&self, other: &Self) -> Self {
        Self(combine_associative(
            self.0.clone(),
            other.0.clone(),
            Operator::And,
        ))
    }

    fn or_(&self, other: &Self) -> Self {
        Self(combine_associative(
            self.0.clone(),
            other.0.clone(),
            Operator::Or,
        ))
    }

    /// Logical NOT.
    fn not_(&self) -> Self {
        Self(self.0.clone().not())
    }

    // ── arithmetic ───────────────────────────────────────────────────────────

    /// Add expressions.
    fn add(&self, other: &Self) -> Self {
        Self(self.0.clone().add(other.0.clone()))
    }

    /// Subtract expressions.
    fn sub(&self, other: &Self) -> Self {
        Self(self.0.clone().sub(other.0.clone()))
    }

    /// Multiply expressions.
    fn mul(&self, other: &Self) -> Self {
        Self(self.0.clone().mul(other.0.clone()))
    }

    /// Divide expressions.
    fn div(&self, other: &Self) -> Self {
        Self(self.0.clone().div(other.0.clone()))
    }

    /// Remainder of dividing expressions.
    fn modulo(&self, other: &Self) -> Self {
        Self(self.0.clone().rem(other.0.clone()))
    }

    /// Negate the expression.
    fn neg(&self) -> Self {
        Self(self.0.clone().neg())
    }

    /// Absolute value of the expression.
    fn abs(&self) -> Self {
        Self(abs(self.0.clone()))
    }

    // ── string functions ─────────────────────────────────────────────────────

    /// Convert string column to lowercase.
    fn lower(&self) -> Self {
        Self(lower(self.0.clone()))
    }

    /// Convert string column to uppercase.
    fn upper(&self) -> Self {
        Self(upper(self.0.clone()))
    }

    /// Test whether the string contains `substr`.
    fn contains(&self, substr: &Self) -> Self {
        Self(contains(self.0.clone(), substr.0.clone()))
    }

    // ── membership ───────────────────────────────────────────────────────────

    /// Return true where the value is one of the given expressions (SQL ``IN``).
    fn isin(&self, list: Vec<Self>) -> Self {
        let items: Vec<DfExpr> = list.into_iter().map(|e| e.0).collect();
        Self(is_in(self.0.clone(), items))
    }

    // ── type cast ────────────────────────────────────────────────────────────

    /// Cast the expression to `data_type`.
    ///
    /// `data_type` must be a PyArrow `DataType` (e.g. `pa.int32()`).
    /// On the Python side, `lancedb.expr.Expr.cast` also accepts type name
    /// strings via `pa.lib.ensure_type` before forwarding here.
    fn cast(&self, data_type: PyArrowType<DataType>) -> Self {
        Self(expr_cast(self.0.clone(), data_type.0))
    }

    // ── null checks ──────────────────────────────────────────────────────────

    /// Return true where the value is NULL (SQL ``IS NULL``).
    fn is_null(&self) -> Self {
        Self(self.0.clone().is_null())
    }

    /// Return true where the value is not NULL (SQL ``IS NOT NULL``).
    fn is_not_null(&self) -> Self {
        Self(self.0.clone().is_not_null())
    }

    // ── utilities ────────────────────────────────────────────────────────────

    /// Return the referenced column name for a bare column expression.
    fn column_name(&self) -> Option<String> {
        match &self.0 {
            DfExpr::Column(column) if column.relation.is_none() => Some(column.name.clone()),
            _ => None,
        }
    }

    /// Render the expression as a SQL string (useful for debugging).
    fn to_sql(&self) -> PyResult<String> {
        lancedb::expr::expr_to_sql_string(&self.0).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    fn __repr__(&self) -> PyResult<String> {
        let sql =
            lancedb::expr::expr_to_sql_string(&self.0).unwrap_or_else(|_| "<expr>".to_string());
        Ok(format!("PyExpr({})", sql))
    }
}

// ── free functions ────────────────────────────────────────────────────────────

/// Create a column reference expression.
///
/// The column name is preserved exactly as given (case-sensitive), so
/// `col("firstName")` correctly references a field named `firstName`.
#[pyfunction]
pub fn expr_col(name: &str) -> PyExpr {
    PyExpr(ldb_col(name))
}

/// Create a literal value expression.
///
/// Supported Python types: `bool`, `int`, `float`, `str`, `bytes`, `date`,
/// `datetime`, `Decimal`, and `None` (SQL NULL).
#[pyfunction]
pub fn expr_lit(value: Bound<'_, PyAny>) -> PyResult<PyExpr> {
    if value.is_none() {
        return Ok(PyExpr(df_lit(ScalarValue::Null)));
    }
    // bool must be checked before int because bool is a subclass of int in Python
    if let Ok(b) = value.extract::<bool>() {
        return Ok(PyExpr(df_lit(b)));
    }
    if let Ok(i) = value.extract::<i64>() {
        return Ok(PyExpr(df_lit(i)));
    }
    if let Ok(i) = value.extract::<u64>() {
        return Ok(PyExpr(df_lit(i)));
    }
    // Reject out-of-range Python ints before falling through to f64, which
    // would silently round large integers to inexact floats (or fail with a
    // misleading "unsupported literal type: int" error above f64::MAX).
    if value.is_instance_of::<PyInt>() {
        return Err(PyOverflowError::new_err(format!(
            "integer literal is outside the supported 64-bit integer range [{}, {}]",
            i64::MIN,
            u64::MAX
        )));
    }
    // Decimal must be checked before f64: Python's Decimal implements __float__,
    // so value.extract::<f64>() would succeed and silently truncate the value to
    // f64, losing precision. Build a Decimal128 scalar to preserve it instead.
    static DECIMAL: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let decimal = DECIMAL.import(value.py(), "decimal", "Decimal")?;
    if value.is_instance(decimal)? {
        let s = decimal
            .call_method1("__str__", (&value,))?
            .extract::<String>()?;
        // Parse the decimal string into an i128 value, precision, and scale.
        let (val, precision, scale) = parse_decimal(&s)?;
        return Ok(PyExpr(df_lit(ScalarValue::Decimal128(
            Some(val),
            precision,
            scale,
        ))));
    }
    if let Ok(f) = value.extract::<f64>() {
        return Ok(PyExpr(df_lit(f)));
    }
    if let Ok(s) = value.extract::<String>() {
        return Ok(PyExpr(df_lit(s)));
    }
    if value.is_instance_of::<PyBytes>() {
        let bytes = value.extract::<Vec<u8>>()?;
        return Ok(PyExpr(df_lit(ScalarValue::Binary(Some(bytes)))));
    }

    // datetime.datetime is a subclass of datetime.date, so it must be checked first.
    //
    // Match Arrow's UTC wall clock for naive values. Subtract the actual offset
    // for aware values without losing microseconds to datetime.timestamp()'s float.
    if let Ok(dt) = value.cast::<PyDateTime>() {
        let date = dt.extract::<chrono::NaiveDate>()?;
        let time = dt.call_method0("time")?.extract::<chrono::NaiveTime>()?;
        let offset = dt
            .call_method0("utcoffset")?
            .extract::<Option<chrono::TimeDelta>>()?
            .unwrap_or_default();
        let micros = (date.and_time(time) - offset).and_utc().timestamp_micros();
        return Ok(PyExpr(df_lit(ScalarValue::TimestampMicrosecond(
            Some(micros),
            None,
        ))));
    }
    if let Ok(d) = value.cast::<PyDate>() {
        let ordinal: i32 = d.call_method0("toordinal")?.extract()?;
        let days = ordinal - 719163; // Unix epoch is 1970-01-01
        return Ok(PyExpr(df_lit(ScalarValue::Date32(Some(days)))));
    }

    Err(PyValueError::new_err(format!(
        "unsupported literal type: {}. Supported: bool, int, float, str, bytes, date, datetime, Decimal",
        value.get_type().name()?
    )))
}

fn parse_decimal(s: &str) -> PyResult<(i128, u8, i8)> {
    let s = s.trim();
    let (mantissa, exponent) = match s.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (
            mantissa,
            exponent.parse::<i64>().map_err(|e| {
                PyValueError::new_err(format!("failed to parse decimal exponent: {}", e))
            })?,
        ),
        None => (s, 0),
    };
    let fractional_digits = mantissa.find('.').map_or(0, |pos| mantissa.len() - pos - 1);
    // Keep the coefficient intact instead of expanding an exponent into zeros.
    // Arrow Decimal128 has at most 38 digits and an i8 scale (at most 38).
    let mut scale = i64::try_from(fractional_digits)
        .ok()
        .and_then(|fractional_digits| fractional_digits.checked_sub(exponent))
        .and_then(|scale| i8::try_from(scale).ok())
        .filter(|scale| *scale <= 38)
        .ok_or_else(|| PyValueError::new_err("decimal scale is outside Decimal128 range"))?;

    let digits = mantissa.replace('.', "");
    let mut val = digits
        .parse::<i128>()
        .map_err(|e| PyValueError::new_err(format!("failed to parse decimal digits: {}", e)))?;

    // Strip non-significant leading zeros (such as the leading "0" in "0.<38 digits>")
    // while keeping at least one digit for zero and ensuring precision >= scale.
    let mut precision = digits
        .trim_start_matches('-')
        .trim_start_matches('0')
        .len()
        .max(1)
        .max(usize::try_from(scale).unwrap_or(0));
    if scale < 0 {
        // Arrow cannot cast SQL text to a decimal with negative scale. Normalize
        // positive exponents within Decimal128's bounded coefficient range.
        if val != 0 {
            let shift = -i16::from(scale) as u32;
            precision += shift as usize;
            if precision > 38 {
                return Err(PyValueError::new_err(
                    "decimal precision exceeds Decimal128 maximum of 38",
                ));
            }
            val = 10_i128
                .checked_pow(shift)
                .and_then(|factor| val.checked_mul(factor))
                .ok_or_else(|| PyValueError::new_err("decimal coefficient exceeds i128 range"))?;
        }
        scale = 0;
    }
    if precision > 38 {
        return Err(PyValueError::new_err(
            "decimal precision exceeds Decimal128 maximum of 38",
        ));
    }

    Ok((val, precision as u8, scale))
}

/// Call an arbitrary registered SQL function by name.
///
/// See `lancedb::expr::func` for the list of supported function names.
#[pyfunction]
pub fn expr_func(name: &str, args: Vec<PyExpr>) -> PyResult<PyExpr> {
    let df_args: Vec<DfExpr> = args.into_iter().map(|e| e.0).collect();
    lancedb::expr::func(name, df_args)
        .map(PyExpr)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn associative_chains_remain_balanced() {
        let operand_count: i64 = 1_025;
        let mut expr = ldb_col("value").eq(df_lit(0_i64));
        for value in 1..operand_count {
            expr = combine_associative(expr, ldb_col("value").eq(df_lit(value)), Operator::Or);
        }

        let mut pending = vec![(&expr, 1_usize)];
        let mut leaf_count = 0;
        let mut max_depth = 0;
        while let Some((expr, depth)) = pending.pop() {
            match expr {
                DfExpr::BinaryExpr(binary) if binary.op == Operator::Or => {
                    pending.push((&binary.right, depth + 1));
                    pending.push((&binary.left, depth + 1));
                }
                _ => {
                    leaf_count += 1;
                    max_depth = max_depth.max(depth);
                }
            }
        }

        assert_eq!(leaf_count, operand_count as usize);
        assert!(max_depth <= 12, "unexpected expression depth: {max_depth}");
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Primary-key predicate parsing for RTE deletes.
//!
//! An RTE table deletes by writing tombstone rows keyed by primary key into the
//! active MemTable rather than scanning and rewriting base fragments. A delete
//! predicate on an RTE table must therefore bind every primary-key column to
//! literal values:
//!
//! - `pk = v`
//! - `pk IN (v1, v2, ...)`
//! - `(pk1, pk2, ...) IN ((v1, v2, ...), ...)`
//! - `pk1 = v1 AND pk2 = v2 [AND ...]`
//!
//! Anything else — a non-PK column, an unbound PK column, a range, `OR`,
//! `NOT IN`, or a non-literal expression — is rejected with
//! [`Error::InvalidInput`] rather than silently widening into a base-only
//! delete.

use std::sync::Arc;

use arrow_array::types::{
    Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BooleanArray, LargeBinaryArray,
    LargeStringArray, PrimitiveArray, RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Schema as ArrowSchema};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::{BinaryExpr, Expr as DfExpr, Operator, expr::InList, lit};
use datafusion_sql::sqlparser::{
    ast::{BinaryOperator, Expr as SqlExpr, UnaryOperator, Value},
    parser::{Parser, ParserError},
    tokenizer::{Token, Tokenizer},
};

use crate::error::{Error, Result};
use crate::expr::PredicateDialect;
use crate::table::Predicate;

/// Accepted predicate shapes, cited in refusal errors.
pub const PK_ONLY_SHAPES: &str = "an RTE table delete must address rows by primary key \
     only: use `pk = v`, `pk IN (...)`, `(pk1, ...) IN ((...), ...)`, or `pk1 = v1 AND ...`";

/// Parse a delete [`Predicate`] into a primary-key-only [`RecordBatch`].
///
/// The returned batch has columns in `pk_columns` order with exact fields
/// copied from `schema`, and at least one row.
pub fn parse_pk_predicate(
    predicate: Predicate<'_>,
    schema: &ArrowSchema,
    pk_columns: &[String],
) -> Result<RecordBatch> {
    match predicate {
        Predicate::String(sql) => pk_batch_from_sql(sql, schema, pk_columns),
        Predicate::Expr(expr) => pk_batch_from_df_expr(expr, schema, pk_columns),
    }
}

/// Build a DataFusion filter expression selecting the primary keys in
/// `key_batch`: `pk = v` or `pk IN (...)` for a single-column primary key, or
/// an `OR` of per-row `(pk1 = v1 AND ...)` conjunctions for a composite key.
pub fn build_pk_filter_expr(pk_columns: &[String], key_batch: &RecordBatch) -> Result<DfExpr> {
    let num_rows = key_batch.num_rows();
    if num_rows == 0 {
        return Err(Error::InvalidInput {
            message: "delete key batch has no rows".to_string(),
        });
    }
    if pk_columns.len() == 1 {
        let name = &pk_columns[0];
        let arr = key_batch
            .column_by_name(name)
            .ok_or_else(|| Error::InvalidInput {
                message: format!("primary key column '{name}' missing from delete key batch"),
            })?;
        let mut literals = Vec::with_capacity(num_rows);
        for row in 0..num_rows {
            let scalar = scalar_at(arr.as_ref(), row)?;
            if !literals.contains(&scalar) {
                literals.push(scalar);
            }
        }
        let col_expr = DfExpr::Column(Column::new_unqualified(name));
        if literals.len() == 1 {
            Ok(col_expr.eq(lit(literals.into_iter().next().expect("non-empty"))))
        } else {
            Ok(col_expr.in_list(literals.into_iter().map(lit).collect(), false))
        }
    } else {
        let mut clauses = Vec::with_capacity(num_rows);
        for row in 0..num_rows {
            let mut eqs = Vec::with_capacity(pk_columns.len());
            for pk in pk_columns {
                let arr = key_batch
                    .column_by_name(pk)
                    .ok_or_else(|| Error::InvalidInput {
                        message: format!("primary key column '{pk}' missing from delete key batch"),
                    })?;
                eqs.push(
                    DfExpr::Column(Column::new_unqualified(pk))
                        .eq(lit(scalar_at(arr.as_ref(), row)?)),
                );
            }
            clauses.push(balanced_reduce(eqs, DfExpr::and));
        }
        Ok(balanced_reduce(clauses, DfExpr::or))
    }
}

/// Combine a non-empty list of expressions into a balanced binary tree so
/// recursive cloning and resolution stay `O(log N)` deep instead of `O(N)`.
pub fn balanced_reduce(mut exprs: Vec<DfExpr>, combine: impl Fn(DfExpr, DfExpr) -> DfExpr) -> DfExpr {
    debug_assert!(!exprs.is_empty());
    while exprs.len() > 1 {
        let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut iter = exprs.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(combine(left, right));
            } else {
                next.push(left);
            }
        }
        exprs = next;
    }
    exprs.pop().expect("exprs is non-empty")
}

pub fn scalar_at(col: &dyn Array, row: usize) -> Result<ScalarValue> {
    ScalarValue::try_from_array(col, row).map_err(|e| Error::Runtime {
        message: format!("delete: failed to read primary key scalar: {e}"),
    })
}

/// Parse a SQL delete predicate into a primary-key-only [`RecordBatch`].
pub fn pk_batch_from_sql(
    predicate: &str,
    schema: &ArrowSchema,
    pk_columns: &[String],
) -> Result<RecordBatch> {
    if predicate.trim().is_empty() {
        return Err(Error::InvalidInput {
            message: format!("delete predicate cannot be empty; {PK_ONLY_SHAPES}"),
        });
    }
    let unparsable = |e: ParserError| Error::InvalidInput {
        message: format!("could not parse delete predicate '{predicate}': {e}"),
    };
    let dialect = PredicateDialect::default();
    let tokens = Tokenizer::new(&dialect, predicate)
        .tokenize_with_location()
        .map_err(|e| unparsable(e.into()))?;
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(tokens);
    let expr = parser.parse_expr().map_err(unparsable)?;
    if parser.peek_token().token != Token::EOF {
        return Err(Error::InvalidInput {
            message: format!(
                "unexpected trailing token `{}` in delete predicate '{predicate}'",
                parser.peek_token().token
            ),
        });
    }
    pk_batch_from_sql_expr(expr, schema, pk_columns)
}

pub fn pk_batch_from_sql_expr(
    expr: SqlExpr,
    schema: &ArrowSchema,
    pk_columns: &[String],
) -> Result<RecordBatch> {
    let expr = unnest_sql(expr);

    let (cols, rows): (Vec<String>, Vec<Vec<SqlExpr>>) = match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => (vec![sql_column_name(&left)?], vec![vec![*right]]),
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut cols = Vec::new();
            let mut vals = Vec::new();
            collect_sql_and_eqs(*left, &mut cols, &mut vals)?;
            collect_sql_and_eqs(*right, &mut cols, &mut vals)?;
            (cols, vec![vals])
        }
        SqlExpr::InList {
            expr,
            list,
            negated: false,
        } => {
            let cols = sql_column_list(&expr)?;
            let mut rows = Vec::with_capacity(list.len());
            for item in list {
                let vals = sql_value_list(item)?;
                if vals.len() != cols.len() {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "delete predicate IN-list arity mismatch: {} key column(s) but a tuple has {}",
                            cols.len(),
                            vals.len()
                        ),
                    });
                }
                rows.push(vals);
            }
            (cols, rows)
        }
        _ => {
            return Err(Error::InvalidInput {
                message: PK_ONLY_SHAPES.to_string(),
            });
        }
    };

    validate_bound_pk_columns(&cols, pk_columns, rows.len())?;

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(pk_columns.len());
    let mut fields = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let pos = cols
            .iter()
            .position(|c| c == pk)
            .expect("validated bind above");
        let field = schema
            .field_with_name(pk)
            .map_err(|_| Error::InvalidInput {
                message: format!("primary key column '{pk}' not in table schema"),
            })?;
        let values: Vec<&SqlExpr> = rows.iter().map(|r| &r[pos]).collect();
        arrays.push(
            build_pk_array_from_sql(field.data_type(), &values).map_err(|m| {
                Error::InvalidInput {
                    message: format!("primary key column '{pk}': {m}"),
                }
            })?,
        );
        fields.push(field.clone());
    }
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).map_err(|e| Error::Runtime {
        message: format!("failed to build delete key batch: {e}"),
    })
}

pub fn collect_sql_and_eqs(
    expr: SqlExpr,
    cols: &mut Vec<String>,
    vals: &mut Vec<SqlExpr>,
) -> Result<()> {
    match unnest_sql(expr) {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_sql_and_eqs(*left, cols, vals)?;
            collect_sql_and_eqs(*right, cols, vals)?;
            Ok(())
        }
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            cols.push(sql_column_name(&left)?);
            vals.push(*right);
            Ok(())
        }
        _ => Err(Error::InvalidInput {
            message: PK_ONLY_SHAPES.to_string(),
        }),
    }
}

pub fn unnest_sql(expr: SqlExpr) -> SqlExpr {
    match expr {
        SqlExpr::Nested(inner) => unnest_sql(*inner),
        other => other,
    }
}

pub fn unnest_sql_ref(expr: &SqlExpr) -> &SqlExpr {
    match expr {
        SqlExpr::Nested(inner) => unnest_sql_ref(inner),
        other => other,
    }
}

pub fn sql_column_name(expr: &SqlExpr) -> Result<String> {
    match expr {
        SqlExpr::Identifier(id) => Ok(id.value.clone()),
        SqlExpr::CompoundIdentifier(_) => Err(Error::InvalidInput {
            message: format!(
                "qualified or nested column reference `{expr}` is not allowed in an RTE primary-key delete predicate"
            ),
        }),
        SqlExpr::Nested(inner) => sql_column_name(inner),
        other => Err(Error::InvalidInput {
            message: format!("expected a primary-key column, got `{other}`"),
        }),
    }
}

pub fn sql_column_list(expr: &SqlExpr) -> Result<Vec<String>> {
    match expr {
        SqlExpr::Tuple(items) => items.iter().map(sql_column_name).collect(),
        SqlExpr::Nested(inner) => sql_column_list(inner),
        single => Ok(vec![sql_column_name(single)?]),
    }
}

pub fn sql_value_list(expr: SqlExpr) -> Result<Vec<SqlExpr>> {
    match expr {
        SqlExpr::Tuple(items) => Ok(items),
        SqlExpr::Nested(inner) => sql_value_list(*inner),
        single => Ok(vec![single]),
    }
}

pub fn build_pk_array_from_sql(
    dt: &DataType,
    exprs: &[&SqlExpr],
) -> std::result::Result<ArrayRef, String> {
    match dt {
        DataType::Int8 => sql_int_key_array::<Int8Type>(exprs),
        DataType::Int16 => sql_int_key_array::<Int16Type>(exprs),
        DataType::Int32 => sql_int_key_array::<Int32Type>(exprs),
        DataType::Int64 => sql_int_key_array::<Int64Type>(exprs),
        DataType::UInt8 => sql_int_key_array::<UInt8Type>(exprs),
        DataType::UInt16 => sql_int_key_array::<UInt16Type>(exprs),
        DataType::UInt32 => sql_int_key_array::<UInt32Type>(exprs),
        DataType::UInt64 => sql_int_key_array::<UInt64Type>(exprs),
        DataType::Utf8 => {
            let values: Vec<String> = exprs
                .iter()
                .map(|e| parse_sql_str(e))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(StringArray::from(values)))
        }
        DataType::LargeUtf8 => {
            let values: Vec<String> = exprs
                .iter()
                .map(|e| parse_sql_str(e))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(LargeStringArray::from(values)))
        }
        DataType::Utf8View => {
            let values: Vec<String> = exprs
                .iter()
                .map(|e| parse_sql_str(e))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(StringViewArray::from(values)))
        }
        DataType::Boolean => {
            let values: Vec<bool> = exprs
                .iter()
                .map(|e| parse_sql_bool(e))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(BooleanArray::from(values)))
        }
        DataType::Binary => {
            let values: Vec<Vec<u8>> = exprs
                .iter()
                .map(|e| parse_sql_binary(e))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(BinaryArray::from_iter_values(values)))
        }
        DataType::LargeBinary => {
            let values: Vec<Vec<u8>> = exprs
                .iter()
                .map(|e| parse_sql_binary(e))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(LargeBinaryArray::from_iter_values(values)))
        }
        other => Err(format!(
            "unsupported primary-key type {other:?} for RTE predicate delete"
        )),
    }
}

pub fn sql_int_key_array<T>(exprs: &[&SqlExpr]) -> std::result::Result<ArrayRef, String>
where
    T: ArrowPrimitiveType,
    T::Native: TryFrom<i128>,
{
    let values = exprs
        .iter()
        .map(|e| {
            let n = parse_sql_int(e)?;
            T::Native::try_from(n)
                .map_err(|_| format!("integer key {n} out of range for {:?}", T::DATA_TYPE))
        })
        .collect::<std::result::Result<Vec<_>, String>>()?;
    Ok(Arc::new(PrimitiveArray::<T>::from_iter_values(values)))
}

pub fn parse_sql_int(expr: &SqlExpr) -> std::result::Result<i128, String> {
    match unnest_sql_ref(expr) {
        SqlExpr::Value(v) => match &v.value {
            Value::Number(s, false) => s
                .parse::<i128>()
                .map_err(|_| format!("expected an integer key literal, got `{expr}`")),
            _ => Err(format!("expected an integer key literal, got `{expr}`")),
        },
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => {
            let n = parse_sql_int(inner)?;
            n.checked_neg()
                .ok_or_else(|| format!("integer key `{expr}` out of range"))
        }
        SqlExpr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => parse_sql_int(inner),
        _ => Err(format!("expected an integer key literal, got `{expr}`")),
    }
}

pub fn parse_sql_str(expr: &SqlExpr) -> std::result::Result<String, String> {
    match unnest_sql_ref(expr) {
        SqlExpr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => Ok(s.clone()),
            _ => Err(format!(
                "expected a quoted string key literal, got `{expr}`"
            )),
        },
        _ => Err(format!(
            "expected a quoted string key literal, got `{expr}`"
        )),
    }
}

pub fn parse_sql_bool(expr: &SqlExpr) -> std::result::Result<bool, String> {
    match unnest_sql_ref(expr) {
        SqlExpr::Value(v) => match v.value {
            Value::Boolean(b) => Ok(b),
            _ => Err(format!("expected a boolean key literal, got `{expr}`")),
        },
        _ => Err(format!("expected a boolean key literal, got `{expr}`")),
    }
}

/// Parse a `X'0A1B'` literal the way Lance filters do: with an odd number of
/// digits, the first digit is a byte of its own.
pub fn parse_sql_binary(expr: &SqlExpr) -> std::result::Result<Vec<u8>, String> {
    let digits = match unnest_sql_ref(expr) {
        SqlExpr::Value(v) => match &v.value {
            Value::HexStringLiteral(s) => s
                .chars()
                .map(|c| c.to_digit(16).map(|digit| digit as u8))
                .collect::<Option<Vec<u8>>>(),
            _ => None,
        },
        _ => None,
    }
    .ok_or_else(|| format!("expected a binary key literal such as X'0A1B', got `{expr}`"))?;
    let mut bytes: Vec<u8> = digits
        .rchunks(2)
        .map(|pair| pair.iter().fold(0, |byte, digit| byte << 4 | digit))
        .collect();
    bytes.reverse();
    Ok(bytes)
}

/// Convert a DataFusion [`DfExpr`] delete predicate into a primary-key-only
/// [`RecordBatch`].
pub fn pk_batch_from_df_expr(
    expr: &DfExpr,
    schema: &ArrowSchema,
    pk_columns: &[String],
) -> Result<RecordBatch> {
    let (cols, rows): (Vec<String>, Vec<Vec<ScalarValue>>) = match expr {
        DfExpr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => (
            vec![df_column_name(left)?],
            vec![vec![df_literal_value(right)?]],
        ),
        DfExpr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            let mut cols = Vec::new();
            let mut vals = Vec::new();
            collect_df_and_eqs(left, &mut cols, &mut vals)?;
            collect_df_and_eqs(right, &mut cols, &mut vals)?;
            (cols, vec![vals])
        }
        DfExpr::InList(InList {
            expr,
            list,
            negated: false,
        }) => {
            let col = df_column_name(expr)?;
            let mut rows = Vec::with_capacity(list.len());
            for item in list {
                rows.push(vec![df_literal_value(item)?]);
            }
            (vec![col], rows)
        }
        _ => {
            return Err(Error::InvalidInput {
                message: PK_ONLY_SHAPES.to_string(),
            });
        }
    };

    validate_bound_pk_columns(&cols, pk_columns, rows.len())?;

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(pk_columns.len());
    let mut fields = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let pos = cols
            .iter()
            .position(|c| c == pk)
            .expect("validated bind above");
        let field = schema
            .field_with_name(pk)
            .map_err(|_| Error::InvalidInput {
                message: format!("primary key column '{pk}' not in table schema"),
            })?;
        let values: Vec<&ScalarValue> = rows.iter().map(|r| &r[pos]).collect();
        arrays.push(
            build_pk_array_from_scalars(field.data_type(), &values).map_err(|m| {
                Error::InvalidInput {
                    message: format!("primary key column '{pk}': {m}"),
                }
            })?,
        );
        fields.push(field.clone());
    }
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).map_err(|e| Error::Runtime {
        message: format!("failed to build delete key batch: {e}"),
    })
}

pub fn collect_df_and_eqs(
    expr: &DfExpr,
    cols: &mut Vec<String>,
    vals: &mut Vec<ScalarValue>,
) -> Result<()> {
    match expr {
        DfExpr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            collect_df_and_eqs(left, cols, vals)?;
            collect_df_and_eqs(right, cols, vals)?;
            Ok(())
        }
        DfExpr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            cols.push(df_column_name(left)?);
            vals.push(df_literal_value(right)?);
            Ok(())
        }
        _ => Err(Error::InvalidInput {
            message: PK_ONLY_SHAPES.to_string(),
        }),
    }
}

pub fn df_column_name(expr: &DfExpr) -> Result<String> {
    match expr {
        DfExpr::Column(col) if col.relation.is_none() => Ok(col.name.clone()),
        DfExpr::Column(col) => Err(Error::InvalidInput {
            message: format!(
                "qualified column reference `{col}` is not allowed in an RTE primary-key delete predicate"
            ),
        }),
        other => Err(Error::InvalidInput {
            message: format!("expected a primary-key column, got `{other}`"),
        }),
    }
}

pub fn df_literal_value(expr: &DfExpr) -> Result<ScalarValue> {
    match expr {
        DfExpr::Literal(val, _) => Ok(val.clone()),
        DfExpr::Negative(inner) => match df_literal_value(inner)? {
            ScalarValue::Int8(Some(v)) => Ok(ScalarValue::Int64(Some(-(v as i64)))),
            ScalarValue::Int16(Some(v)) => Ok(ScalarValue::Int64(Some(-(v as i64)))),
            ScalarValue::Int32(Some(v)) => Ok(ScalarValue::Int64(Some(-(v as i64)))),
            ScalarValue::Int64(Some(v)) => v
                .checked_neg()
                .map(|n| ScalarValue::Int64(Some(n)))
                .ok_or_else(|| Error::InvalidInput {
                    message: format!("integer key `{expr}` out of range"),
                }),
            other => Err(Error::InvalidInput {
                message: format!("expected an integer key literal, got `-{other}`"),
            }),
        },
        other => Err(Error::InvalidInput {
            message: format!("expected a literal key value, got `{other}`"),
        }),
    }
}

pub fn build_pk_array_from_scalars(
    dt: &DataType,
    scalars: &[&ScalarValue],
) -> std::result::Result<ArrayRef, String> {
    match dt {
        DataType::Int8 => scalar_int_key_array::<Int8Type>(scalars),
        DataType::Int16 => scalar_int_key_array::<Int16Type>(scalars),
        DataType::Int32 => scalar_int_key_array::<Int32Type>(scalars),
        DataType::Int64 => scalar_int_key_array::<Int64Type>(scalars),
        DataType::UInt8 => scalar_int_key_array::<UInt8Type>(scalars),
        DataType::UInt16 => scalar_int_key_array::<UInt16Type>(scalars),
        DataType::UInt32 => scalar_int_key_array::<UInt32Type>(scalars),
        DataType::UInt64 => scalar_int_key_array::<UInt64Type>(scalars),
        DataType::Utf8 => {
            let values: Vec<String> = scalars
                .iter()
                .map(|v| parse_scalar_str(v))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(StringArray::from(values)))
        }
        DataType::LargeUtf8 => {
            let values: Vec<String> = scalars
                .iter()
                .map(|v| parse_scalar_str(v))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(LargeStringArray::from(values)))
        }
        DataType::Utf8View => {
            let values: Vec<String> = scalars
                .iter()
                .map(|v| parse_scalar_str(v))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(StringViewArray::from(values)))
        }
        DataType::Boolean => {
            let values: Vec<bool> = scalars
                .iter()
                .map(|v| parse_scalar_bool(v))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(BooleanArray::from(values)))
        }
        DataType::Binary => {
            let values: Vec<Vec<u8>> = scalars
                .iter()
                .map(|v| parse_scalar_binary(v))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(BinaryArray::from_iter_values(values)))
        }
        DataType::LargeBinary => {
            let values: Vec<Vec<u8>> = scalars
                .iter()
                .map(|v| parse_scalar_binary(v))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Arc::new(LargeBinaryArray::from_iter_values(values)))
        }
        other => Err(format!(
            "unsupported primary-key type {other:?} for RTE predicate delete"
        )),
    }
}

pub fn scalar_int_key_array<T>(scalars: &[&ScalarValue]) -> std::result::Result<ArrayRef, String>
where
    T: ArrowPrimitiveType,
    T::Native: TryFrom<i128>,
{
    let values = scalars
        .iter()
        .map(|s| {
            let n = parse_scalar_int(s)?;
            T::Native::try_from(n)
                .map_err(|_| format!("integer key {n} out of range for {:?}", T::DATA_TYPE))
        })
        .collect::<std::result::Result<Vec<_>, String>>()?;
    Ok(Arc::new(PrimitiveArray::<T>::from_iter_values(values)))
}

pub fn parse_scalar_int(val: &ScalarValue) -> std::result::Result<i128, String> {
    match val {
        ScalarValue::Int8(Some(v)) => Ok(*v as i128),
        ScalarValue::Int16(Some(v)) => Ok(*v as i128),
        ScalarValue::Int32(Some(v)) => Ok(*v as i128),
        ScalarValue::Int64(Some(v)) => Ok(*v as i128),
        ScalarValue::UInt8(Some(v)) => Ok(*v as i128),
        ScalarValue::UInt16(Some(v)) => Ok(*v as i128),
        ScalarValue::UInt32(Some(v)) => Ok(*v as i128),
        ScalarValue::UInt64(Some(v)) => Ok(*v as i128),
        other => Err(format!("expected an integer key literal, got `{other}`")),
    }
}

pub fn parse_scalar_str(val: &ScalarValue) -> std::result::Result<String, String> {
    match val {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Ok(s.clone()),
        other => Err(format!("expected a string key literal, got `{other}`")),
    }
}

pub fn parse_scalar_bool(val: &ScalarValue) -> std::result::Result<bool, String> {
    match val {
        ScalarValue::Boolean(Some(b)) => Ok(*b),
        other => Err(format!("expected a boolean key literal, got `{other}`")),
    }
}

pub fn parse_scalar_binary(val: &ScalarValue) -> std::result::Result<Vec<u8>, String> {
    match val {
        ScalarValue::Binary(Some(b))
        | ScalarValue::LargeBinary(Some(b))
        | ScalarValue::BinaryView(Some(b))
        | ScalarValue::FixedSizeBinary(_, Some(b)) => Ok(b.clone()),
        other => Err(format!("expected a binary key literal, got `{other}`")),
    }
}

/// Validate that the predicate binds every primary-key column exactly once and
/// produces at least one key tuple.
pub fn validate_bound_pk_columns(
    cols: &[String],
    pk_columns: &[String],
    num_rows: usize,
) -> Result<()> {
    let mut got: Vec<&str> = cols.iter().map(String::as_str).collect();
    got.sort_unstable();
    let deduped_len = {
        let mut d = got.clone();
        d.dedup();
        d.len()
    };
    if deduped_len != got.len() {
        return Err(Error::InvalidInput {
            message: format!(
                "RTE delete predicate names a primary-key column more than once: {cols:?}"
            ),
        });
    }
    let mut want: Vec<&str> = pk_columns.iter().map(String::as_str).collect();
    want.sort_unstable();
    if got != want {
        return Err(Error::InvalidInput {
            message: format!(
                "RTE delete predicate must bind exactly the primary-key columns {pk_columns:?}, got {cols:?}"
            ),
        });
    }
    if num_rows == 0 {
        return Err(Error::InvalidInput {
            message: "RTE delete predicate matched no keys".to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::{col, is_in, lit};
    use arrow_array::cast::AsArray;
    use arrow_schema::Field;

    #[test]
    fn sql_valid_key_shapes_and_types() {
        // Single integer PK: bare, backtick/double-quoted, negative, and IN list.
        let s_i64 = ArrowSchema::new(vec![Field::new("id", DataType::Int64, false)]);
        let pk_id = vec!["id".to_string()];
        assert_eq!(
            parse_pk_predicate(Predicate::String("(`id` = -42)"), &s_i64, &pk_id)
                .unwrap()
                .column(0)
                .as_primitive::<Int64Type>()
                .value(0),
            -42
        );
        assert_eq!(
            parse_pk_predicate(Predicate::String(r#"("id" IN (1, 2, 3))"#), &s_i64, &pk_id)
                .unwrap()
                .column(0)
                .as_primitive::<Int64Type>()
                .values(),
            &[1, 2, 3]
        );

        // Unsigned range checks.
        let s_u8 = ArrowSchema::new(vec![Field::new("id", DataType::UInt8, false)]);
        assert_eq!(
            parse_pk_predicate(Predicate::String("id = 255"), &s_u8, &pk_id)
                .unwrap()
                .column(0)
                .as_primitive::<UInt8Type>()
                .value(0),
            u8::MAX
        );
        assert!(parse_pk_predicate(Predicate::String("id = -1"), &s_u8, &pk_id).is_err());
        assert!(parse_pk_predicate(Predicate::String("id = 256"), &s_u8, &pk_id).is_err());

        // String escaping and boolean keys.
        let s_str = ArrowSchema::new(vec![Field::new("k", DataType::Utf8, false)]);
        let b = parse_pk_predicate(
            Predicate::String("k IN ('alice', 'it''s')"),
            &s_str,
            &["k".to_string()],
        )
        .unwrap();
        assert_eq!(b.column(0).as_string::<i32>().value(1), "it's");

        let s_bool = ArrowSchema::new(vec![Field::new("flag", DataType::Boolean, false)]);
        assert!(
            parse_pk_predicate(
                Predicate::String("flag = true"),
                &s_bool,
                &["flag".to_string()]
            )
            .unwrap()
            .column(0)
            .as_boolean()
            .value(0)
        );

        // Composite PK: reversed tuple IN reorders columns to PK order; AND conjunction works.
        let s_comp = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("shard", DataType::Utf8, false),
        ]);
        let pk_comp = vec!["id".to_string(), "shard".to_string()];
        let b = parse_pk_predicate(
            Predicate::String("(shard, id) IN (('a', 1), ('b', 2))"),
            &s_comp,
            &pk_comp,
        )
        .unwrap();
        assert_eq!(b.column(0).as_primitive::<Int64Type>().values(), &[1, 2]);
        assert_eq!(b.column(1).as_string::<i32>().value(0), "a");

        let b = parse_pk_predicate(
            Predicate::String("shard = 'us' AND id = 7"),
            &s_comp,
            &pk_comp,
        )
        .unwrap();
        assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), 7);
        assert_eq!(b.column(1).as_string::<i32>().value(0), "us");
    }

    #[test]
    fn binary_keys_from_sql_and_expr() {
        let pk = vec!["k".to_string()];
        for dtype in [DataType::Binary, DataType::LargeBinary] {
            let schema = ArrowSchema::new(vec![Field::new("k", dtype.clone(), false)]);
            let keys = |predicate: Predicate<'_>| {
                let batch = parse_pk_predicate(predicate, &schema, &pk).unwrap();
                assert_eq!(batch.schema().as_ref(), &schema);
                let keys = arrow_cast::cast(batch.column(0), &DataType::Binary).unwrap();
                keys.as_binary::<i32>()
                    .iter()
                    .map(|key| key.unwrap().to_vec())
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                keys(Predicate::String("k IN (X'00fF', x'', (X'ABC'))")),
                vec![vec![0x00, 0xff], vec![], vec![0x0a, 0xbc]]
            );
            let bytes = vec![0x00, 0xff];
            for value in [
                ScalarValue::Binary(Some(bytes.clone())),
                ScalarValue::LargeBinary(Some(bytes.clone())),
                ScalarValue::BinaryView(Some(bytes.clone())),
                ScalarValue::FixedSizeBinary(2, Some(bytes.clone())),
            ] {
                let expr = col("k").eq(lit(value));
                assert_eq!(keys(Predicate::Expr(&expr)), vec![bytes.clone()]);
            }

            for bad in ["k = X'0G'", "k = 'ab'", "k = 1", "k = NULL"] {
                let err = parse_pk_predicate(Predicate::String(bad), &schema, &pk).unwrap_err();
                assert!(
                    err.to_string().contains("binary key literal"),
                    "{bad}: {err}"
                );
            }
            for bad in [lit("ab"), lit(ScalarValue::Binary(None))] {
                let expr = col("k").eq(bad);
                assert!(parse_pk_predicate(Predicate::Expr(&expr), &schema, &pk).is_err());
            }
        }
    }

    #[test]
    fn sql_rejects_invalid_non_pk_and_qualified_predicates() {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("shard", DataType::Utf8, false),
            Field::new("value", DataType::Int64, true),
            Field::new(
                "metadata",
                DataType::Struct(vec![Field::new("id", DataType::Int64, false)].into()),
                false,
            ),
        ]);
        let pk_comp = vec!["id".to_string(), "shard".to_string()];
        for bad in [
            "",
            "value = 5",
            "id = 1",
            "id IN (1, 2)",
            "id > 5",
            "id = 1 OR id = 2",
            "id NOT IN (1, 2)",
            "(id, id) IN ((1, 2))",
            "id = 1 AND id = 2",
            "id = 1 AND value = 2",
            "(id, shard) IN ((1, 'a', 9))",
            "id = 1 AND shard = 'a' trailing",
            "id = NULL AND shard = 'a'",
        ] {
            assert!(
                parse_pk_predicate(Predicate::String(bad), &schema, &pk_comp).is_err(),
                "expected rejection for `{bad}`"
            );
        }

        let pk_single = vec!["id".to_string()];
        for qualified in [
            "metadata.id = 1",
            "metadata.id IN (1, 2)",
            "unrelated.id = 1",
            "t.id = 1",
        ] {
            assert!(
                parse_pk_predicate(Predicate::String(qualified), &schema, &pk_single).is_err(),
                "expected rejection for `{qualified}`"
            );
        }
    }

    #[test]
    fn df_expr_accepts_keys_and_rejects_invalid_shapes() {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("region", DataType::Utf8, false),
        ]);
        let pk1 = vec!["id".to_string()];
        let pk2 = vec!["id".to_string(), "region".to_string()];

        assert_eq!(
            parse_pk_predicate(Predicate::Expr(&col("id").eq(lit(5_i64))), &schema, &pk1)
                .unwrap()
                .column(0)
                .as_primitive::<Int32Type>()
                .value(0),
            5
        );
        assert_eq!(
            parse_pk_predicate(
                Predicate::Expr(&is_in(col("id"), vec![lit(1_i64), lit(2_i64)])),
                &schema,
                &pk1,
            )
            .unwrap()
            .column(0)
            .as_primitive::<Int32Type>()
            .values(),
            &[1, 2]
        );
        let comp_expr = col("id").eq(lit(3_i64)).and(col("region").eq(lit("eu")));
        let b = parse_pk_predicate(Predicate::Expr(&comp_expr), &schema, &pk2).unwrap();
        assert_eq!(b.column(0).as_primitive::<Int32Type>().value(0), 3);
        assert_eq!(b.column(1).as_string::<i32>().value(0), "eu");

        let qualified = DfExpr::Column(Column::new(Some("metadata"), "id")).eq(lit(1_i32));
        for (expr, pk) in [
            (col("id").gt(lit(1)), &pk1),
            (col("id").eq(lit(1)).or(col("id").eq(lit(2))), &pk1),
            (col("id").in_list(vec![lit(1)], true), &pk1),
            (col("id").eq(lit(1)), &pk2),
            (qualified, &pk1),
        ] {
            assert!(parse_pk_predicate(Predicate::Expr(&expr), &schema, pk).is_err());
        }
    }

    #[test]
    fn composite_delete_batch_depth_stays_balanced() {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("region", DataType::Int32, false),
        ]);
        let pk = vec!["id".to_string(), "region".to_string()];
        let tuples = (0..4096)
            .map(|i| format!("({i}, {i})"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("(id, region) IN ({tuples})");
        let keys = parse_pk_predicate(Predicate::String(&sql), &schema, &pk).unwrap();
        assert_eq!(keys.num_rows(), 4096);
        let filter = build_pk_filter_expr(&pk, &keys).unwrap();
        assert_eq!(filter, filter.clone());
    }
}

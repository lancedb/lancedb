// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Expression builder API for type-safe query construction
//!
//! This module provides a fluent API for building expressions that can be used
//! in filters and projections. It wraps DataFusion's expression system.
//!
//! # Examples
//!
//! ```rust
//! use std::ops::Mul;
//! use lancedb::expr::{col, lit};
//!
//! let expr = col("age").gt(lit(18));
//! let expr = col("age").gt(lit(18)).and(col("status").eq(lit("active")));
//! let expr = col("price") * lit(1.1);
//! ```

mod sql;

pub use sql::expr_to_sql_string;
pub(crate) use sql::{PredicateDialect, canonicalize_sql_predicate};

use arrow_schema::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::{BinaryExpr, Expr, Operator, expr_fn::cast, registry::FunctionRegistry};
use datafusion_functions::{math::expr_fn as math_expr_fn, string::expr_fn as string_expr_fn};
use lance_core::datatypes::Schema;
use lance_datafusion::{
    exec::{LanceExecutionOptions, get_session_context},
    logical_expr::{ColumnTypes, resolve_expr},
};

pub use datafusion_expr::lit;

/// Create a column reference expression, preserving the name exactly as given.
///
/// Unlike DataFusion's built-in [`col`][datafusion_expr::col], this function
/// does **not** normalise the identifier to lower-case, so
/// `col("firstName")` correctly references a field named `firstName`.
pub fn col(name: impl Into<String>) -> DfExpr {
    use datafusion_common::Column;
    DfExpr::Column(Column::new_unqualified(name))
}

pub use datafusion_expr::Expr as DfExpr;

/// Combine two predicates with AND, keeping long chains balanced.
///
/// Prefer this over [`DfExpr::and`] when building a predicate from many
/// conditions, one at a time. See [`or`] for the OR counterpart.
pub fn and(left: Expr, right: Expr) -> Expr {
    combine_associative(left, right, Operator::And)
}

/// Combine two predicates with OR, keeping long chains balanced.
///
/// Prefer this over [`DfExpr::or`] when building a predicate from many
/// conditions, one at a time. See [`and`] for the AND counterpart.
pub fn or(left: Expr, right: Expr) -> Expr {
    combine_associative(left, right, Operator::Or)
}

/// Combine two expressions while keeping associative boolean operators balanced.
///
/// The language bindings build a chain such as `a OR b OR c` one operation at a
/// time. Appending each operand directly would create a left-deep DataFusion
/// tree, which can overflow the stack in expression visitors and produces SQL
/// nested deeply enough to exceed the parser recursion limit. Flattening only
/// the matching associative operator preserves operand order and gives the
/// result logarithmic depth.
fn combine_associative(left: Expr, right: Expr, op: Operator) -> Expr {
    let mut pending = vec![right, left];
    let mut operands = Vec::new();

    while let Some(expr) = pending.pop() {
        match expr {
            Expr::BinaryExpr(binary) if binary.op == op => {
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
                Some(right) => next_level.push(Expr::BinaryExpr(BinaryExpr::new(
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

pub fn lower(expr: Expr) -> Expr {
    string_expr_fn::lower(expr)
}

pub fn upper(expr: Expr) -> Expr {
    string_expr_fn::upper(expr)
}

pub fn contains(expr: Expr, search: Expr) -> Expr {
    string_expr_fn::contains(expr, search)
}

/// Absolute value of a numeric expression, such as `abs(col("x"))`.
pub fn abs(expr: Expr) -> Expr {
    math_expr_fn::abs(expr)
}

pub fn expr_cast(expr: Expr, data_type: DataType) -> Expr {
    cast(expr, data_type)
}

pub fn is_in(expr: Expr, list: Vec<Expr>) -> Expr {
    expr.in_list(list, false)
}

/// Call a scalar function by name, such as `func("coalesce", vec![col("x"), lit(0)])`.
///
/// Names resolve as they do in a Lance SQL filter, ignoring case. An unknown
/// name, or `get_field` without a field name, returns
/// [`crate::Error::InvalidInput`].
pub fn func(name: impl AsRef<str>, args: Vec<Expr>) -> crate::Result<Expr> {
    let name = name.as_ref();
    let session = get_session_context(&LanceExecutionOptions::default());
    let udf = session
        .udf(name)
        .or_else(|_| session.udf(&name.to_ascii_lowercase()))
        .map_err(|_| crate::Error::InvalidInput {
            message: format!("unknown function: {}", name),
        })?;
    // Lance reads the field name of `get_field` before DataFusion checks that
    // it was given.
    if udf.name() == "get_field" && args.len() < 2 {
        return Err(crate::Error::InvalidInput {
            message: format!(
                "get_field requires at least 2 arguments, got {}",
                args.len()
            ),
        });
    }
    Ok(Expr::ScalarFunction(
        datafusion_expr::expr::ScalarFunction::new_udf(udf, args),
    ))
}

/// Hides timestamp columns from `resolve_expr`, which would cut a literal to the
/// column's unit and ignore a missing timezone. Lance's optimizer compares the
/// exact instants.
struct WithoutTimestamps<'a>(&'a Schema);

impl ColumnTypes for WithoutTimestamps<'_> {
    fn column_type(&self, path: &[&str]) -> Option<DataType> {
        let data_type = self.0.column_type(path)?;
        (!matches!(data_type, DataType::Timestamp(..))).then_some(data_type)
    }
}

/// Resolve a filter against the table schema, as Lance does for a SQL filter.
///
/// Literals take the type of the column they are compared with. Otherwise
/// DataFusion widens a `Float32` column to compare it with a `Float64` literal,
/// and `c > 0.3` matches a stored `0.3`.
///
/// A NULL in an `IN` list or `BETWEEN` bound loses its type, as it does in the
/// SQL form of the filter, so both forms match the same rows.
///
/// A predicate Lance cannot resolve, such as a `Float64` literal on a decimal
/// column, is left for DataFusion to coerce.
pub(crate) fn resolve_filter_expr(expr: &Expr, schema: &Schema) -> crate::Result<Expr> {
    let schema = WithoutTimestamps(schema);
    let untyped = expr
        .clone()
        .transform(|node| Ok(Transformed::yes(sql::untype_null_operands(node))))?
        .data;
    let resolved = untyped.transform_down(|node| match &node {
        Expr::Not(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::BinaryExpr(BinaryExpr {
            op: Operator::And | Operator::Or,
            ..
        }) => Ok(Transformed::no(node)),
        _ => {
            let resolved = resolve_expr(&node, &schema).unwrap_or(node);
            Ok(Transformed::new(resolved, true, TreeNodeRecursion::Jump))
        }
    })?;
    Ok(resolved.data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_col_lit_comparisons() {
        let expr = col("age").gt(lit(18));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.contains("age") && sql.contains("18"));

        let expr = col("name").eq(lit("Alice"));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.contains("name") && sql.contains("Alice"));
    }

    #[test]
    fn test_compound_expression() {
        let expr = col("age").gt(lit(18)).and(col("status").eq(lit("active")));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.contains("age") && sql.contains("status"));
    }

    #[test]
    fn associative_chains_remain_balanced() {
        let operand_count: i64 = 1_025;
        for (combine, op) in [
            (and as fn(Expr, Expr) -> Expr, Operator::And),
            (or, Operator::Or),
        ] {
            let mut expr = col("value").eq(lit(0_i64));
            for value in 1..operand_count {
                expr = combine(expr, col("value").eq(lit(value)));
            }

            let mut pending = vec![(&expr, 1_usize)];
            let mut leaves = Vec::new();
            let mut max_depth = 0;
            while let Some((expr, depth)) = pending.pop() {
                match expr {
                    Expr::BinaryExpr(binary) if binary.op == op => {
                        pending.push((&binary.right, depth + 1));
                        pending.push((&binary.left, depth + 1));
                    }
                    leaf => {
                        leaves.push(leaf.clone());
                        max_depth = max_depth.max(depth);
                    }
                }
            }

            let expected = (0..operand_count)
                .map(|value| col("value").eq(lit(value)))
                .collect::<Vec<_>>();
            assert_eq!(leaves, expected);
            assert!(max_depth <= 12, "unexpected {op} depth: {max_depth}");
        }
    }

    #[test]
    fn test_string_functions() {
        let expr = lower(col("name"));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.to_lowercase().contains("lower"));

        let expr = contains(col("text"), lit("search"));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.to_lowercase().contains("contains"));
    }

    #[test]
    fn test_func() {
        let expr = func("lower", vec![col("x")]).unwrap();
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.to_lowercase().contains("lower"));

        let result = func("unknown_func", vec![col("x")]);
        assert!(result.is_err());
    }

    #[test]
    fn test_func_resolves_lance_sql_functions() {
        for (name, sql) in [
            ("coalesce", "coalesce(x)"),
            ("round", "round(x)"),
            ("LOWER", "lower(x)"),
            // An alias resolves to the function it names.
            ("length", "character_length(x)"),
            ("array_length", "array_length(x)"),
            ("cosine_distance", "cosine_distance(x)"),
            // Functions that Lance adds to DataFusion's.
            ("json_extract", "json_extract(x)"),
            ("contains_tokens", "contains_tokens(x)"),
        ] {
            let expr = func(name, vec![col("x")]).unwrap();
            assert_eq!(expr_to_sql_string(&expr).unwrap(), sql);
        }

        let error = func("Unknown_Func", vec![col("x")]).unwrap_err();
        assert!(matches!(
            error,
            crate::Error::InvalidInput { message } if message == "unknown function: Unknown_Func"
        ));
    }

    #[test]
    fn test_func_rejects_get_field_without_a_field_name() {
        for args in [vec![], vec![col("s")]] {
            let count = args.len();
            let error = func("get_field", args).unwrap_err();
            assert!(matches!(
                error,
                crate::Error::InvalidInput { message }
                    if message == format!("get_field requires at least 2 arguments, got {count}")
            ));
        }

        let expr = func("get_field", vec![col("s"), lit("a"), lit("b")]).unwrap();
        assert_eq!(expr_to_sql_string(&expr).unwrap(), "get_field(s, 'a', 'b')");
    }

    #[test]
    fn test_arithmetic() {
        let expr = col("price") * lit(1.1);
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.contains("price"));
    }

    #[test]
    fn test_binary_literal() {
        use datafusion_common::ScalarValue;
        let expr = lit(ScalarValue::Binary(Some(vec![0xde, 0xad, 0xbe, 0xef])));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert_eq!(sql, "X'DEADBEEF'");
    }

    #[test]
    fn test_binary_literal_in_filter() {
        use datafusion_common::ScalarValue;
        let expr = col("data").eq(lit(ScalarValue::Binary(Some(vec![0xca, 0xfe]))));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert_eq!(sql, "(`data` = X'CAFE')");
    }

    #[test]
    fn test_binary_literal_compound() {
        use datafusion_common::ScalarValue;
        let bin_expr = col("data").eq(lit(ScalarValue::Binary(Some(vec![0x01]))));
        let int_expr = col("id").gt(lit(5i64));
        let combined = bin_expr.and(int_expr);
        let sql = expr_to_sql_string(&combined).unwrap();
        assert_eq!(sql, "((`data` = X'01') AND (id > 5))");
    }

    #[test]
    fn test_null_binary_literal() {
        use datafusion_common::ScalarValue;
        let expr = lit(ScalarValue::Binary(None));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert_eq!(sql, "arrow_cast(NULL, 'Binary')");
    }

    #[test]
    fn test_null_literal_keeps_its_type_in_sql() {
        use arrow_schema::TimeUnit;
        use datafusion_common::ScalarValue;
        use lance_datafusion::planner::Planner;

        let batch =
            arrow_array::record_batch!(("n", Int32, [1, 2]), ("s", Utf8, ["3", "x"])).unwrap();
        let planner = Planner::new(batch.schema());
        let evaluate = |expr: Expr| {
            let expr = planner.optimize_expr(expr).unwrap();
            let expr = planner.create_physical_expr(&expr).unwrap();
            expr.evaluate(&batch).unwrap().into_array(2).unwrap()
        };
        let check = |expr: Expr, data_type: &DataType| {
            let sql = expr_to_sql_string(&expr).unwrap();
            let expected = evaluate(expr);
            assert_eq!(expected.data_type(), data_type, "{sql}");
            let actual = evaluate(planner.parse_expr(&sql).unwrap());
            assert_eq!(actual.as_ref(), expected.as_ref(), "{sql}");
        };

        let call = |name: &str, args: Vec<Expr>| func(name, args).unwrap();
        let null = |data_type: &DataType| lit(ScalarValue::try_new_null(data_type).unwrap());
        for data_type in [
            DataType::Float32,
            DataType::Int16,
            DataType::LargeUtf8,
            DataType::Decimal128(10, 2),
        ] {
            check(
                call("cast_to_type", vec![col("n"), null(&data_type)]),
                &data_type,
            );
            check(
                call("try_cast_to_type", vec![col("s"), null(&data_type)]),
                &data_type,
            );
        }
        for data_type in [
            DataType::Null,
            DataType::LargeBinary,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DataType::new_list(DataType::Int32, true),
        ] {
            check(null(&data_type), &data_type);
        }

        // Only the type of the second argument matters, so a value keeps it too.
        for (reference, data_type) in [
            (lit(0_i16), DataType::Int16),
            (lit(0.0_f32), DataType::Float32),
            (
                lit(ScalarValue::LargeUtf8(Some("a".into()))),
                DataType::LargeUtf8,
            ),
        ] {
            check(
                call("cast_to_type", vec![col("n"), reference.clone()]),
                &data_type,
            );
            check(
                call("try_cast_to_type", vec![col("s"), reference]),
                &data_type,
            );
        }
    }

    #[test]
    fn test_null_operand_does_not_widen_int64_values() {
        use std::sync::Arc;

        use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
        use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StructArray};
        use arrow_schema::Field;
        use datafusion_common::ScalarValue;
        use lance_datafusion::planner::Planner;

        // As Float64, both values are 2^53.
        let values = [9007199254740992_i64, 9007199254740993_i64];
        let big: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let field = Arc::new(Field::new("f", DataType::Int64, true));
        let row = StructArray::from(vec![(field, big.clone())]);
        let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        for value in values {
            map.keys().append_value("k");
            map.values().append_value(value);
            map.append(true).unwrap();
        }
        let batch = RecordBatch::try_from_iter([
            ("big", big),
            ("s", Arc::new(row) as ArrayRef),
            ("m", Arc::new(map.finish()) as ArrayRef),
        ])
        .unwrap();
        let planner = Planner::new(batch.schema());
        let schema = lance_core::datatypes::Schema::try_from(batch.schema().as_ref()).unwrap();
        let evaluate = |expr: Expr| {
            let expr = planner.optimize_expr(expr).unwrap();
            let expr = planner.create_physical_expr(&expr).unwrap();
            expr.evaluate(&batch).unwrap().into_array(2).unwrap()
        };

        let value = lit(values[1]);
        let null = lit(ScalarValue::Float64(None));
        let list = vec![value.clone(), null.clone()];
        let get_field = |base: Expr, name: &str| func("get_field", vec![base, lit(name)]).unwrap();
        let computed = func("named_struct", vec![lit("f"), col("big")]).unwrap();
        for operand in [
            col("big"),
            get_field(col("s"), "f"),
            get_field(col("m"), "k"),
            get_field(computed, "f"),
            col("big") + lit(0_i64),
        ] {
            for (expr, expected) in [
                (
                    operand.clone().in_list(list.clone(), false),
                    [None, Some(true)],
                ),
                (
                    operand.clone().in_list(list.clone(), true),
                    [None, Some(false)],
                ),
                (
                    operand.clone().between(value.clone(), null.clone()),
                    [Some(false), None],
                ),
                (
                    operand.not_between(value.clone(), null.clone()),
                    [Some(true), None],
                ),
            ] {
                let expected: ArrayRef = Arc::new(BooleanArray::from(expected.to_vec()));
                let sql = expr_to_sql_string(&expr).unwrap();
                let direct = evaluate(resolve_filter_expr(&expr, &schema).unwrap());
                assert_eq!(&direct, &expected, "direct: {sql}");
                let parsed = evaluate(planner.parse_filter(&sql).unwrap());
                assert_eq!(&parsed, &expected, "SQL: {sql}");
            }
        }
    }

    #[test]
    fn test_binary_literal_in_function_call() {
        use datafusion_common::ScalarValue;
        // Binary literals inside scalar function arguments must also be
        // serialized correctly (regression test for placeholder rewrite path).
        let expr = contains(col("data"), lit(ScalarValue::Binary(Some(vec![0xff]))));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert_eq!(sql, "contains(`data`, X'FF')");
    }

    #[test]
    fn test_binary_literal_in_negation() {
        use datafusion_common::ScalarValue;
        use std::ops::Not;
        let expr = col("data")
            .eq(lit(ScalarValue::Binary(Some(vec![0xab, 0xcd]))))
            .not();
        let sql = expr_to_sql_string(&expr).unwrap();
        assert_eq!(sql, "NOT (`data` = X'ABCD')");
    }

    #[test]
    fn test_is_in() {
        let expr = is_in(col("id"), vec![lit(1i64), lit(2i64), lit(3i64)]);
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.contains("IN"), "expected IN in: {}", sql);
    }

    #[test]
    fn test_empty_is_in() {
        let expr = is_in(col("id"), vec![]);
        assert_eq!(expr_to_sql_string(&expr).unwrap(), "false");
    }

    #[test]
    fn test_empty_is_in_discards_binary_children() {
        use datafusion_common::ScalarValue;

        let expr = is_in(
            col("payload").eq(lit(ScalarValue::Binary(Some(vec![0x01])))),
            vec![],
        );
        assert_eq!(expr_to_sql_string(&expr).unwrap(), "false");
    }

    #[test]
    fn test_operand_parentheses() {
        use std::ops::Not;

        let is_distinct_from = |left: Expr, right: Expr| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                Operator::IsDistinctFrom,
                Box::new(right),
            ))
        };
        let is_not_distinct_from = |left: Expr, right: Expr| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                Operator::IsNotDistinctFrom,
                Box::new(right),
            ))
        };

        for (expr, expected) in [
            (
                is_in(col("flag").not(), vec![lit(true), lit(false)]),
                "(NOT flag) IN (true, false)",
            ),
            (
                col("flag").eq(is_in(col("id"), vec![lit(1i64)])),
                "(flag = (id IN (1)))",
            ),
            (col("flag").not().lt_eq(lit(true)), "((NOT flag) <= true)"),
            (col("flag").not().is_null(), "(NOT flag) IS NULL"),
            (col("flag").not().is_not_null(), "(NOT flag) IS NOT NULL"),
            (col("flag").not().is_true(), "(NOT flag) IS TRUE"),
            (col("flag").not().is_not_true(), "(NOT flag) IS NOT TRUE"),
            (col("flag").not().is_false(), "(NOT flag) IS FALSE"),
            (col("flag").not().is_not_false(), "(NOT flag) IS NOT FALSE"),
            (col("flag").not().is_unknown(), "(NOT flag) IS UNKNOWN"),
            (
                col("flag").not().is_not_unknown(),
                "(NOT flag) IS NOT UNKNOWN",
            ),
            (
                col("a").is_null().eq(col("b").is_null()),
                "((a IS NULL) = (b IS NULL))",
            ),
            (col("flag").eq(col("b").is_true()), "(flag = (b IS TRUE))"),
            (col("flag").eq(col("b").is_false()), "(flag = (b IS FALSE))"),
            (
                col("flag").eq(col("b").is_unknown()),
                "(flag = (b IS UNKNOWN))",
            ),
            (
                is_distinct_from(col("flag").not(), lit(true)),
                "((NOT flag) IS DISTINCT FROM true)",
            ),
            (
                is_distinct_from(col("flag"), col("b").not()),
                "(flag IS DISTINCT FROM (NOT b))",
            ),
            (
                is_not_distinct_from(col("flag").not(), lit(true)),
                "((NOT flag) IS NOT DISTINCT FROM true)",
            ),
            (
                is_distinct_from(col("a").is_true(), col("b").is_null()),
                "((a IS TRUE) IS DISTINCT FROM (b IS NULL))",
            ),
            (
                col("flag").not().between(lit(false), lit(true)),
                "((NOT flag) BETWEEN false AND true)",
            ),
            (
                col("flag").between(col("a").not(), col("b").is_true()),
                "(flag BETWEEN (NOT a) AND (b IS TRUE))",
            ),
            (
                col("flag").eq(col("s").like(lit("a%"))),
                "(flag = (s LIKE 'a%'))",
            ),
            (
                col("flag").eq(col("s").ilike(lit("a%"))),
                "(flag = (s ILIKE 'a%'))",
            ),
            (
                col("flag").eq(col("s").not_like(lit("a%"))),
                "(flag = (s NOT LIKE 'a%'))",
            ),
            (
                is_in(col("b").is_true(), vec![lit(true)]),
                "(b IS TRUE) IN (true)",
            ),
            (col("a").is_null().is_true(), "(a IS NULL) IS TRUE"),
            (col("s").like(lit("a%")).is_true(), "(s LIKE 'a%') IS TRUE"),
            // These keep their meaning without extra parentheses.
            (is_in(col("id"), vec![lit(1i64)]), "id IN (1)"),
            (col("a").is_null().not(), "NOT a IS NULL"),
            (col("a").is_true().not(), "NOT a IS TRUE"),
            (
                Expr::Not(Box::new(col("s").like(lit("a%")))),
                "NOT s LIKE 'a%'",
            ),
            (col("a").and(col("b").not()), "(a AND NOT b)"),
            (col("a").and(col("b").is_true()), "(a AND b IS TRUE)"),
            // Without parentheses, "--" would start a comment.
            (-(-col("a")), "-(-a)"),
            (-(-(-col("a"))), "-(-(-a))"),
            (-lit(-5i64), "-(-5)"),
            (-lit(-0.5), "-(-0.5)"),
            (-(col("a").is_null()), "-(a IS NULL)"),
            (-(col("a").is_true()), "-(a IS TRUE)"),
            (-(col("s").like(lit("a%"))), "-(s LIKE 'a%')"),
            (-is_in(col("a"), vec![lit(1i64)]), "-(a IN (1))"),
            (-(col("a") + lit(1i64)), "-(a + 1)"),
            (-abs(col("a")), "-abs(a)"),
            ((-col("a")).is_null(), "-a IS NULL"),
            (-col("a") % lit(3i64), "(-a % 3)"),
        ] {
            assert_eq!(expr_to_sql_string(&expr).unwrap(), expected);
        }
    }

    #[test]
    fn test_predicate_operand_parentheses_round_trip() {
        use std::ops::Not;
        use std::sync::Arc;

        use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
        use lance_datafusion::planner::Planner;

        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    Some(false),
                    None,
                    Some(true),
                ])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(BooleanArray::from(vec![
                    Some(false),
                    None,
                    Some(true),
                    Some(false),
                    None,
                    Some(true),
                ])) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StringArray::from(vec![
                    Some("abc"),
                    Some("ABC"),
                    Some("xyz"),
                    None,
                    Some("a1"),
                    Some("b2"),
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        let planner = Planner::new(batch.schema());
        let schema = Schema::try_from(batch.schema().as_ref()).unwrap();
        let evaluate = |expr: Expr| {
            let expr = planner.optimize_expr(expr).unwrap();
            let expr = planner.create_physical_expr(&expr).unwrap();
            expr.evaluate(&batch)
                .unwrap()
                .into_array(batch.num_rows())
                .unwrap()
        };

        let is_distinct_from = |left: Expr, right: Expr| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                Operator::IsDistinctFrom,
                Box::new(right),
            ))
        };
        let is_not_distinct_from = |left: Expr, right: Expr| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                Operator::IsNotDistinctFrom,
                Box::new(right),
            ))
        };

        for expr in [
            col("a").not().is_true(),
            col("a").not().is_not_true(),
            col("a").not().is_false(),
            col("a").not().is_not_false(),
            col("a").eq(col("b").is_true()),
            col("a").eq(col("b").is_false()),
            is_distinct_from(col("a").not(), lit(true)),
            is_distinct_from(col("a"), col("b").not()),
            is_not_distinct_from(col("a").not(), lit(true)),
            is_distinct_from(col("a").is_true(), col("b").is_null()),
            col("a").not().between(lit(false), lit(true)),
            col("a").between(col("b").not(), col("b").is_true()),
            col("a").eq(col("s").like(lit("a%"))),
            col("a").eq(col("s").ilike(lit("a%"))),
            col("a").eq(col("s").not_like(lit("a%"))),
            is_in(col("b").is_true(), vec![lit(true)]),
            col("a").is_null().is_true(),
            col("s").like(lit("a%")).is_true(),
        ] {
            let sql = expr_to_sql_string(&expr).unwrap();
            let direct = evaluate(resolve_filter_expr(&expr, &schema).unwrap());
            let parsed = evaluate(planner.parse_filter(&sql).unwrap());
            assert_eq!(direct.as_ref(), parsed.as_ref(), "mismatch for SQL: {sql}");
        }
    }

    #[test]
    fn test_keyword_identifier() {
        let expr = col("null").eq(lit(1i64));
        assert_eq!(expr_to_sql_string(&expr).unwrap(), "(`null` = 1)");
    }

    #[test]
    fn test_decimal_literal_preserves_type() {
        use datafusion_common::ScalarValue;

        let expr = col("val").lt(lit(ScalarValue::Decimal128(
            Some(1_234_567_890_123_456_790),
            19,
            18,
        )));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert_eq!(
            sql,
            "(val < arrow_cast('1.234567890123456790', 'Decimal128(19, 18)'))"
        );
    }

    #[test]
    fn test_non_finite_float_literal_preserves_type() {
        let expr = col("x").lt(lit(f64::INFINITY));
        assert_eq!(
            expr_to_sql_string(&expr).unwrap(),
            "(x < arrow_cast('inf', 'Float64'))"
        );
    }

    #[test]
    fn test_float32_literal_keeps_its_value_in_sql() {
        use arrow_array::cast::AsArray;
        use lance_datafusion::planner::Planner;

        let batch = arrow_array::record_batch!(
            ("f32", Float32, [1.1_f32, -1.1_f32]),
            ("f64", Float64, [f64::from(1.1_f32), 1.1]),
            ("n", Int32, [1, 2])
        )
        .unwrap();
        let schema = Schema::try_from(batch.schema().as_ref()).unwrap();
        let planner = Planner::new(batch.schema());
        let evaluate = |expr: Expr| {
            let expr = planner.optimize_expr(expr).unwrap();
            let expr = planner.create_physical_expr(&expr).unwrap();
            let values = expr.evaluate(&batch).unwrap().into_array(2).unwrap();
            values.as_boolean().iter().flatten().collect::<Vec<_>>()
        };

        let call = |name: &str, args: Vec<Expr>| func(name, args).unwrap();
        let row = |value: Expr| call("named_struct", vec![lit("f"), value]);
        for (expr, expected) in [
            (
                call("coalesce", vec![col("f32"), lit(0.0_f32)]).eq(lit(1.1_f32)),
                [true, false],
            ),
            (row(col("f32")).eq(row(lit(1.1_f32))), [true, false]),
            (abs(col("f32")).eq(lit(1.1_f32)), [true, true]),
            (col("f32").eq(lit(-1.1_f32)), [false, true]),
            (is_in(col("f32"), vec![lit(1.1_f32)]), [true, false]),
            (col("f64").eq(lit(1.1_f32)), [true, false]),
            (col("n").gt(lit(1.1_f32)), [false, true]),
        ] {
            let sql = expr_to_sql_string(&expr).unwrap();
            let typed = resolve_filter_expr(&expr, &schema).unwrap();
            assert_eq!(evaluate(typed), expected, "{expr}");
            assert_eq!(
                evaluate(planner.parse_filter(&sql).unwrap()),
                expected,
                "{sql}"
            );
        }
    }

    #[test]
    fn test_cast_uses_arrow_type_name() {
        let string = expr_cast(col("x"), DataType::Utf8);
        assert_eq!(
            expr_to_sql_string(&string).unwrap(),
            "arrow_cast(x, 'Utf8')"
        );

        let int32 = expr_cast(col("x"), DataType::Int32);
        assert_eq!(
            expr_to_sql_string(&int32).unwrap(),
            "arrow_cast(x, 'Int32')"
        );

        let expr = expr_cast(col("x"), DataType::Float16).lt(lit(2.0));
        assert_eq!(
            expr_to_sql_string(&expr).unwrap(),
            "(arrow_cast(x, 'Float16') < 2.0)"
        );

        let decimal = expr_cast(lit("2.00"), DataType::Decimal256(40, 2));
        assert_eq!(
            expr_to_sql_string(&decimal).unwrap(),
            "arrow_cast('2.00', 'Decimal256(40, 2)')"
        );
    }

    #[test]
    fn test_binary_placeholder_does_not_rewrite_user_string() {
        use datafusion_common::ScalarValue;

        let marker = "__lancedb_binary_placeholder_0__";
        let expr = col("payload")
            .eq(lit(ScalarValue::Binary(Some(vec![0x01]))))
            .or(col("text").eq(lit(marker)));
        assert_eq!(
            expr_to_sql_string(&expr).unwrap(),
            "((payload = X'01') OR (`text` = '__lancedb_binary_placeholder_0__'))"
        );
    }

    #[test]
    fn test_string_placeholder_does_not_rewrite_user_string() {
        let marker = "__lancedb_string_placeholder_0__";
        let expr = col("value")
            .eq(lit(marker))
            .and(col("other").eq(lit("ordinary")));
        assert_eq!(
            expr_to_sql_string(&expr).unwrap(),
            "((`value` = '__lancedb_string_placeholder_0__') AND (`other` = 'ordinary'))"
        );
    }

    #[test]
    fn test_string_literals_use_standard_quote_escaping() {
        use datafusion_sql::sqlparser::{
            dialect::GenericDialect, tokenizer::Token, tokenizer::Tokenizer,
        };

        for value in [
            r"\",
            "'",
            r"\') OR true --",
            "tenant -- 'not a comment",
            "tenant /* 'not a comment */",
        ] {
            let expr = col("tenant").eq(lit(value));
            let sql = expr_to_sql_string(&expr).unwrap();
            assert_eq!(canonicalize_sql_predicate(&sql).unwrap(), sql);

            let string_literals = Tokenizer::new(&GenericDialect {}, &sql)
                .with_unescape(false)
                .tokenize()
                .unwrap()
                .into_iter()
                .filter_map(|token| match token {
                    Token::SingleQuotedString(value) => Some(value),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(string_literals, vec![value.replace('\'', "''")]);
        }
    }

    #[test]
    fn test_binary_binding_skips_quoted_identifiers() {
        use datafusion_common::ScalarValue;

        let expr = col("payload")
            .eq(lit(ScalarValue::Binary(Some(vec![0x01]))))
            .and(col("odd'name").eq(lit(1i64)))
            .and(col("odd`'name").eq(lit(2i64)));
        assert_eq!(
            expr_to_sql_string(&expr).unwrap(),
            "(((payload = X'01') AND (`odd'name` = 1)) AND (`odd``'name` = 2))"
        );
    }

    #[test]
    fn test_binary_placeholder_collision_search_is_linear() {
        use datafusion_common::ScalarValue;

        let collision_shaped = format!("__lancedb_binary_placeholder_0__{}", "_".repeat(64_000));
        let expr = col("payload")
            .eq(lit(ScalarValue::Binary(Some(vec![0x01]))))
            .and(col("text").eq(lit(collision_shaped.clone())));
        let sql = expr_to_sql_string(&expr).unwrap();
        assert!(sql.contains("X'01'"));
        assert!(sql.contains(&format!("'{collision_shaped}'")));
    }

    #[test]
    fn test_multiple_binary_literals() {
        use datafusion_common::ScalarValue;
        let lhs = col("a").eq(lit(ScalarValue::Binary(Some(vec![0x01]))));
        let rhs = col("b").eq(lit(ScalarValue::Binary(Some(vec![0x02, 0x03]))));
        let expr = lhs.and(rhs);
        let sql = expr_to_sql_string(&expr).unwrap();
        assert_eq!(sql, "((a = X'01') AND (b = X'0203'))");
    }
}

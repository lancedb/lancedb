// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    fmt::Write as _,
    ops::ControlFlow,
};

use arrow_array::types::{
    Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
};
use arrow_schema::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, ScalarValue, TableReference};
use datafusion_expr::{Expr, cast};
use datafusion_functions::core::expr_fn::{
    arrow_cast as datafusion_arrow_cast, arrow_try_cast as datafusion_arrow_try_cast,
};
use datafusion_sql::sqlparser::{
    ast::{
        BinaryOperator, Expr as SqlExpr, Ident, ObjectName, UnaryOperator, Value,
        visit_expressions_mut,
    },
    dialect::{Dialect as SqlParserDialect, GenericDialect},
    keywords::ALL_KEYWORDS,
    tokenizer::{Token, Tokenizer},
};
use datafusion_sql::unparser::{self, dialect::Dialect as UnparserDialect};

/// Unparser dialect that matches the quoting style expected by the Lance SQL
/// parser.  Lance uses backtick (`` ` ``) as the only delimited-identifier
/// quote character, so we must produce `` `firstName` `` rather than
/// `"firstName"` for identifiers that require quoting.
///
/// We quote an identifier when it:
/// * is a SQL reserved word, OR
/// * contains characters outside `[a-zA-Z0-9_]`, OR
/// * starts with a digit, OR
/// * contains upper-case letters (unquoted identifiers are normalised to
///   lower-case by the SQL parser, which would break case-sensitive schemas).
struct LanceSqlDialect;

impl UnparserDialect for LanceSqlDialect {
    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        let identifier_upper = identifier.to_ascii_uppercase();
        let needs_quote =
            (identifier_upper != "ID" && ALL_KEYWORDS.contains(&identifier_upper.as_str()))
                || identifier.chars().any(|c| c.is_ascii_uppercase())
                || !identifier.chars().enumerate().all(|(i, c)| {
                    c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit())
                });
        if needs_quote { Some('`') } else { None }
    }

    /// Emit a plain call for functions whose default SQL Lance cannot parse.
    ///
    /// DataFusion writes the nested type functions as `[a]`, `{k: v}`,
    /// `MAP {k: v}`, `a[i]` and `a.k`. `overlay` needs quoting because an
    /// unquoted one starts the `OVERLAY(a PLACING b FROM i)` syntax.
    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &unparser::Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> datafusion_common::Result<Option<SqlExpr>> {
        let name = match func_name {
            "make_array" | "array_element" | "named_struct" | "get_field" | "map" => {
                Ident::new(func_name)
            }
            "overlay" => Ident::with_quote('`', func_name),
            _ => return Ok(None),
        };
        // An empty name skips the special cases and only converts the arguments.
        let mut call = unparser.scalar_function_to_sql("", args)?;
        if let SqlExpr::Function(function) = &mut call {
            function.name = ObjectName::from(vec![name]);
        }
        Ok(Some(call))
    }
}

/// Lance's tokenizer dialect with SQL-standard double-quoted identifiers added.
///
/// Keep this deliberately small: Lance's parser wraps `GenericDialect` and
/// delegates only identifier recognition, leaving every other dialect option at
/// its default. In particular, `/*! ... */` remains an ordinary block comment.
#[derive(Debug, Default)]
pub struct PredicateDialect(GenericDialect);

impl SqlParserDialect for PredicateDialect {
    fn dialect(&self) -> TypeId {
        self.0.dialect()
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        self.0.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.0.is_identifier_part(ch)
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"' || ch == '`'
    }

    fn supports_lambda_functions(&self) -> bool {
        true
    }
}

/// Canonicalize a raw SQL predicate for Lance's parser.
///
/// Lance wraps [`GenericDialect`] for identifier recognition while retaining the
/// default dialect behavior for every other lexical option. [`PredicateDialect`]
/// mirrors that contract and additionally recognizes `"` as an identifier
/// delimiter, allowing this function to rewrite only those identifier tokens.
pub fn canonicalize_sql_predicate(predicate: &str) -> crate::Result<String> {
    let dialect = PredicateDialect::default();
    let tokens = Tokenizer::new(&dialect, predicate)
        .with_unescape(false)
        .tokenize_with_location()
        .map_err(|err| crate::Error::InvalidInput {
            message: format!("invalid SQL predicate: {err}"),
        })?;

    let mut output = String::with_capacity(predicate.len());
    for token in tokens {
        match token.token {
            Token::Word(word) if word.quote_style == Some('"') => {
                // with_unescape(false) retains doubled double quotes. Decode
                // those before escaping any backticks for Lance's delimiter.
                output.push('`');
                let mut chars = word.value.chars().peekable();
                while let Some(ch) = chars.next() {
                    match ch {
                        '"' if chars.peek() == Some(&'"') => {
                            chars.next();
                            output.push('"');
                        }
                        '`' => output.push_str("``"),
                        other => output.push(other),
                    }
                }
                output.push('`');
            }
            other => {
                let _ = write!(output, "{other}");
            }
        }
    }
    Ok(output)
}

/// Prefixes for placeholder strings inserted in place of literals. Chosen to
/// be extremely unlikely to occur in user data.
const BINARY_PLACEHOLDER_PREFIX: &str = "__lancedb_binary_placeholder_";
const STRING_PLACEHOLDER_PREFIX: &str = "__lancedb_string_placeholder_";

enum LiteralBinding {
    String(String),
    Binary(Vec<u8>),
}

fn bytes_to_hex_sql(bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02X}")).collect();
    format!("X'{hex}'")
}

fn string_literals(expr: &Expr) -> HashSet<String> {
    let mut literals = HashSet::new();
    let _ = expr.apply(&mut |e: &Expr| {
        if let Expr::Literal(
            ScalarValue::Utf8(Some(value))
            | ScalarValue::LargeUtf8(Some(value))
            | ScalarValue::Utf8View(Some(value)),
            _,
        ) = e
        {
            literals.insert(value.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    literals
}

fn typed_string_literal(value: String, data_type: DataType) -> Expr {
    datafusion_arrow_cast(
        Expr::Literal(ScalarValue::Utf8(Some(value)), None),
        Expr::Literal(ScalarValue::Utf8(Some(data_type.to_string())), None),
    )
}

fn next_placeholder(
    prefix: &str,
    user_strings: &HashSet<String>,
    bindings: &HashMap<String, LiteralBinding>,
    next_id: &mut usize,
) -> String {
    loop {
        let placeholder = format!("{prefix}{}__", *next_id);
        *next_id += 1;
        if !user_strings.contains(&placeholder) && !bindings.contains_key(&placeholder) {
            return placeholder;
        }
    }
}

fn escape_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn bind_literals(
    sql: &str,
    mut bindings: HashMap<String, LiteralBinding>,
) -> crate::Result<String> {
    let bytes = sql.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;

    // Walk SQL string tokens once. Placeholders are plain, unescaped string
    // literals, so this remains linear even when user strings are large or
    // deliberately resemble the placeholder prefix.
    while index < bytes.len() {
        if bytes[index] == b'`' {
            let identifier_start = index;
            index += 1;
            let mut identifier_end = None;
            while index < bytes.len() {
                if bytes[index] == b'`' {
                    if index + 1 < bytes.len() && bytes[index + 1] == b'`' {
                        index += 2;
                    } else {
                        index += 1;
                        identifier_end = Some(index);
                        break;
                    }
                } else {
                    index += 1;
                }
            }

            let Some(identifier_end) = identifier_end else {
                return Err(crate::Error::InvalidInput {
                    message: "unterminated identifier while binding literals".to_string(),
                });
            };
            output.extend_from_slice(&bytes[identifier_start..identifier_end]);
            continue;
        }

        if bytes[index] != b'\'' {
            output.push(bytes[index]);
            index += 1;
            continue;
        }

        let literal_start = index;
        index += 1;
        let content_start = index;
        let mut escaped = false;
        let mut content_end = None;
        while index < bytes.len() {
            if bytes[index] == b'\'' {
                if index + 1 < bytes.len() && bytes[index + 1] == b'\'' {
                    escaped = true;
                    index += 2;
                } else {
                    content_end = Some(index);
                    index += 1;
                    break;
                }
            } else {
                index += 1;
            }
        }

        let Some(content_end) = content_end else {
            return Err(crate::Error::InvalidInput {
                message: "unterminated string while binding literals".to_string(),
            });
        };

        let placeholder = &sql[content_start..content_end];
        if !escaped && let Some(value) = bindings.remove(placeholder) {
            let rendered = match value {
                LiteralBinding::String(value) => escape_string_literal(&value),
                LiteralBinding::Binary(value) => bytes_to_hex_sql(&value),
            };
            output.extend_from_slice(rendered.as_bytes());
        } else {
            output.extend_from_slice(&bytes[literal_start..index]);
        }
    }

    if !bindings.is_empty() {
        return Err(crate::Error::InvalidInput {
            message: "failed to bind literals while serializing expression".to_string(),
        });
    }

    String::from_utf8(output).map_err(|e| crate::Error::InvalidInput {
        message: format!("failed to bind literals: {e}"),
    })
}

// Lance requires every backtick to be doubled, even after a backslash.
// We rely on DataFusion's sqlparser treating the pre-doubled backticks as
// already escaped and emitting the identifier contents unchanged. If the
// backtick tests in expr/sql.rs, query.rs, or remote/table.rs fail after a
// DataFusion upgrade, check whether sqlparser's escaping rules changed.
fn escape_column(mut column: Column) -> Column {
    if column.name.contains('`') {
        column.name = column.name.replace('`', "``");
    }
    // The unparser emits only the table part of a qualified reference.
    if let Some(relation) = &column.relation
        && relation.table().contains('`')
    {
        column.relation = Some(TableReference::bare(relation.table().replace('`', "``")));
    }
    column
}

fn is_not(expr: &SqlExpr) -> bool {
    matches!(
        expr,
        SqlExpr::UnaryOp {
            op: UnaryOperator::Not,
            ..
        }
    )
}

fn is_predicate(expr: &SqlExpr) -> bool {
    matches!(
        expr,
        SqlExpr::InList { .. }
            | SqlExpr::IsNull(_)
            | SqlExpr::IsNotNull(_)
            | SqlExpr::IsTrue(_)
            | SqlExpr::IsNotTrue(_)
            | SqlExpr::IsFalse(_)
            | SqlExpr::IsNotFalse(_)
            | SqlExpr::IsUnknown(_)
            | SqlExpr::IsNotUnknown(_)
            | SqlExpr::IsDistinctFrom(_, _)
            | SqlExpr::IsNotDistinctFrom(_, _)
            | SqlExpr::Between { .. }
            | SqlExpr::Like { .. }
            | SqlExpr::ILike { .. }
            | SqlExpr::SimilarTo { .. }
            | SqlExpr::RLike { .. }
    )
}

fn needs_operand_parens(expr: &SqlExpr) -> bool {
    is_not(expr) || is_predicate(expr)
}

/// Whether the SQL for `expr` starts with a minus sign.
fn is_negative(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            ..
        } => true,
        SqlExpr::Value(value) => {
            matches!(&value.value, Value::Number(number, _) if number.starts_with('-'))
        }
        _ => false,
    }
}

fn parenthesize(expr: &mut SqlExpr) {
    let inner = std::mem::replace(expr, SqlExpr::value(Value::Null));
    *expr = SqlExpr::Nested(Box::new(inner));
}

/// Add the parentheses that DataFusion's unparser omits around `NOT`, SQL
/// predicates (`IN`, `IS [NOT] NULL/TRUE/FALSE/UNKNOWN`,
/// `IS [NOT] DISTINCT FROM`, `BETWEEN`, `LIKE`/`ILIKE`/`SIMILAR TO`/`RLIKE`),
/// and negative operands.
///
/// SQL applies `NOT` after predicates and comparisons, so `(NOT a) IN (b)`,
/// `(NOT a) IS TRUE`, `(NOT a) IS DISTINCT FROM b`, and
/// `(NOT a) BETWEEN b AND c` change meaning without them. Comparisons and
/// nested predicates like `a = (b IS TRUE)`, `a = (s LIKE 'x%')`,
/// `(a IS TRUE) IN (true)`, and `a IS DISTINCT FROM (b IS NULL)` also need
/// parentheses because SQL precedence would otherwise reassociate or reject
/// them.
///
/// A minus sign binds tighter than all of these. It also needs parentheses
/// around an operand that starts with a minus sign, because `--` starts a
/// comment.
fn parenthesize_operands(ast: &mut SqlExpr) {
    let _ = visit_expressions_mut(ast, |expr| {
        match expr {
            SqlExpr::InList { expr: operand, .. }
            | SqlExpr::IsNull(operand)
            | SqlExpr::IsNotNull(operand)
            | SqlExpr::IsTrue(operand)
            | SqlExpr::IsNotTrue(operand)
            | SqlExpr::IsFalse(operand)
            | SqlExpr::IsNotFalse(operand)
            | SqlExpr::IsUnknown(operand)
            | SqlExpr::IsNotUnknown(operand)
                if needs_operand_parens(operand) =>
            {
                parenthesize(operand);
            }
            SqlExpr::IsDistinctFrom(left, right) | SqlExpr::IsNotDistinctFrom(left, right) => {
                for operand in [left, right] {
                    if needs_operand_parens(operand) {
                        parenthesize(operand);
                    }
                }
            }
            SqlExpr::Between {
                expr, low, high, ..
            } => {
                for operand in [expr, low, high] {
                    if needs_operand_parens(operand) {
                        parenthesize(operand);
                    }
                }
            }
            SqlExpr::Like { expr, pattern, .. }
            | SqlExpr::ILike { expr, pattern, .. }
            | SqlExpr::SimilarTo { expr, pattern, .. }
            | SqlExpr::RLike { expr, pattern, .. } => {
                for operand in [expr, pattern] {
                    if needs_operand_parens(operand) {
                        parenthesize(operand);
                    }
                }
            }
            SqlExpr::BinaryOp { left, op, right }
                if !matches!(op, BinaryOperator::And | BinaryOperator::Or) =>
            {
                for operand in [left, right] {
                    if needs_operand_parens(operand) {
                        parenthesize(operand);
                    }
                }
            }
            SqlExpr::UnaryOp {
                op: UnaryOperator::Minus,
                expr: operand,
            } if is_negative(operand) || needs_operand_parens(operand) => {
                parenthesize(operand);
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
}

fn run_unparser(expr: &Expr) -> crate::Result<String> {
    let mut ast = unparser::Unparser::new(&LanceSqlDialect)
        .expr_to_sql(expr)
        .map_err(|e| crate::Error::InvalidInput {
            message: format!("failed to serialize expression to SQL: {}", e),
        })?;
    parenthesize_operands(&mut ast);
    Ok(ast.to_string())
}

/// Drops the type of a NULL literal.
fn untyped_null(expr: Expr) -> Expr {
    match expr {
        Expr::Literal(value, m) if value.is_null() => Expr::Literal(ScalarValue::Null, m),
        other => other,
    }
}

/// Drops the type of each NULL in an `IN` list or `BETWEEN` bound.
///
/// The type can only change how the other values compare: a Float64 NULL makes
/// DataFusion compare Int64 values as floats. The operand does not tell whether
/// Lance would replace that type with a column's: `get_field` reads both struct
/// fields, which it does, and map values, which it does not.
pub(super) fn untype_null_operands(expr: Expr) -> Expr {
    match expr {
        Expr::InList(mut in_list) => {
            in_list.list = in_list.list.into_iter().map(untyped_null).collect();
            Expr::InList(in_list)
        }
        Expr::Between(mut between) => {
            between.low = Box::new(untyped_null(*between.low));
            between.high = Box::new(untyped_null(*between.high));
            Expr::Between(between)
        }
        other => other,
    }
}

pub fn expr_to_sql_string(expr: &Expr) -> crate::Result<String> {
    // DataFusion's unparser needs a few adaptations before its SQL can be
    // reparsed by Lance without changing the typed expression's semantics:
    //
    // * decimal literals need an explicit cast to preserve precision and scale;
    // * Float32 literals need one because SQL reads `1.1` as a Float64;
    // * typed NULL literals need one because SQL `NULL` has no type, except in
    //   `IN` and `BETWEEN`, where `resolve_filter_expr` drops the type too;
    // * casts need exact Arrow type names rather than SQL type aliases;
    // * an empty IN list is valid in DataFusion but invalid SQL;
    // * literals are replaced with placeholders and restored after unparsing.
    // Eliminate empty membership expressions before visiting their children.
    // Otherwise a discarded binary child could leave behind a stale binding.
    let rewritten = expr
        .clone()
        .transform(|e: Expr| match e {
            Expr::InList(in_list) if in_list.list.is_empty() => Ok(Transformed::yes(
                Expr::Literal(ScalarValue::Boolean(Some(in_list.negated)), None),
            )),
            Expr::InList(_) | Expr::Between(_) => Ok(Transformed::yes(untype_null_operands(e))),
            // These casts read only the type of their second argument, so a typed
            // NULL can stand for a literal whose type SQL would change.
            Expr::ScalarFunction(mut call)
                if matches!(call.func.name(), "cast_to_type" | "try_cast_to_type") =>
            {
                if let Some(Expr::Literal(reference, _)) = call.args.get_mut(1) {
                    *reference = ScalarValue::try_new_null(&reference.data_type())?;
                }
                Ok(Transformed::yes(Expr::ScalarFunction(call)))
            }
            other => Ok(Transformed::no(other)),
        })
        .map_err(|e| crate::Error::InvalidInput {
            message: format!("failed to rewrite expression: {e}"),
        })?
        .data;

    let user_strings = string_literals(&rewritten);
    let mut next_binary_placeholder_id = 0;
    let mut bindings = HashMap::new();
    let rewritten = rewritten
        .transform(|e: Expr| match e {
            Expr::Column(column) => Ok(Transformed::yes(Expr::Column(escape_column(column)))),
            Expr::OuterReferenceColumn(field, column) => Ok(Transformed::yes(
                Expr::OuterReferenceColumn(field, escape_column(column)),
            )),
            Expr::Literal(ScalarValue::Binary(Some(bytes)), m)
            | Expr::Literal(ScalarValue::LargeBinary(Some(bytes)), m) => {
                let placeholder = next_placeholder(
                    BINARY_PLACEHOLDER_PREFIX,
                    &user_strings,
                    &bindings,
                    &mut next_binary_placeholder_id,
                );
                bindings.insert(placeholder.clone(), LiteralBinding::Binary(bytes));
                Ok(Transformed::yes(Expr::Literal(
                    ScalarValue::Utf8(Some(placeholder)),
                    m,
                )))
            }
            Expr::Literal(value, _m) if value.is_null() && !matches!(value, ScalarValue::Null) => {
                Ok(Transformed::yes(datafusion_arrow_cast(
                    Expr::Literal(ScalarValue::Null, None),
                    Expr::Literal(ScalarValue::Utf8(Some(value.data_type().to_string())), None),
                )))
            }
            Expr::Literal(ScalarValue::Decimal32(Some(value), precision, scale), _m) => {
                let value = Decimal32Type::format_decimal(value, precision, scale);
                Ok(Transformed::yes(typed_string_literal(
                    value,
                    DataType::Decimal32(precision, scale),
                )))
            }
            Expr::Literal(ScalarValue::Decimal64(Some(value), precision, scale), _m) => {
                let value = Decimal64Type::format_decimal(value, precision, scale);
                Ok(Transformed::yes(typed_string_literal(
                    value,
                    DataType::Decimal64(precision, scale),
                )))
            }
            Expr::Literal(ScalarValue::Decimal128(Some(value), precision, scale), _m) => {
                let value = Decimal128Type::format_decimal(value, precision, scale);
                Ok(Transformed::yes(typed_string_literal(
                    value,
                    DataType::Decimal128(precision, scale),
                )))
            }
            Expr::Literal(ScalarValue::Decimal256(Some(value), precision, scale), _m) => {
                let value = Decimal256Type::format_decimal(value, precision, scale);
                Ok(Transformed::yes(typed_string_literal(
                    value,
                    DataType::Decimal256(precision, scale),
                )))
            }
            Expr::Literal(ScalarValue::Float16(Some(value)), _m) if !value.is_finite() => Ok(
                Transformed::yes(typed_string_literal(value.to_string(), DataType::Float16)),
            ),
            Expr::Literal(ScalarValue::Float32(Some(value)), _m) if !value.is_finite() => Ok(
                Transformed::yes(typed_string_literal(value.to_string(), DataType::Float32)),
            ),
            // Lance reads this cast as a typed literal, so a comparison with a
            // column of another type resolves as it does for the literal.
            Expr::Literal(ScalarValue::Float32(Some(value)), _m) => {
                let value = Expr::Literal(ScalarValue::Utf8(Some(value.to_string())), None);
                Ok(Transformed::yes(cast(value, DataType::Float32)))
            }
            Expr::Literal(ScalarValue::Float64(Some(value)), _m) if !value.is_finite() => Ok(
                Transformed::yes(typed_string_literal(value.to_string(), DataType::Float64)),
            ),
            Expr::Cast(cast) => Ok(Transformed::yes(datafusion_arrow_cast(
                *cast.expr,
                Expr::Literal(
                    ScalarValue::Utf8(Some(cast.field.data_type().to_string())),
                    None,
                ),
            ))),
            Expr::TryCast(cast) => Ok(Transformed::yes(datafusion_arrow_try_cast(
                *cast.expr,
                Expr::Literal(
                    ScalarValue::Utf8(Some(cast.field.data_type().to_string())),
                    None,
                ),
            ))),
            other => Ok(Transformed::no(other)),
        })
        .map_err(|e| crate::Error::InvalidInput {
            message: format!("failed to rewrite expression: {}", e),
        })?
        .data;

    // DataFusion's SQLParser serializer treats a quote after a backslash as
    // already escaped, but Lance's dialect does not support backslash escapes.
    // Replace every string with an inert placeholder so the serializer cannot
    // misinterpret its contents, then restore each value with standard SQL
    // single-quote doubling below.
    let mut next_string_placeholder_id = 0;
    let rewritten = rewritten
        .transform(|e: Expr| match e {
            Expr::Literal(
                ScalarValue::Utf8(Some(value))
                | ScalarValue::LargeUtf8(Some(value))
                | ScalarValue::Utf8View(Some(value)),
                m,
            ) if !bindings.contains_key(&value) => {
                let placeholder = next_placeholder(
                    STRING_PLACEHOLDER_PREFIX,
                    &user_strings,
                    &bindings,
                    &mut next_string_placeholder_id,
                );
                bindings.insert(placeholder.clone(), LiteralBinding::String(value));
                Ok(Transformed::yes(Expr::Literal(
                    ScalarValue::Utf8(Some(placeholder)),
                    m,
                )))
            }
            other => Ok(Transformed::no(other)),
        })
        .map_err(|e| crate::Error::InvalidInput {
            message: format!("failed to rewrite string literals: {}", e),
        })?
        .data;

    let sql = run_unparser(&rewritten)?;
    if bindings.is_empty() {
        Ok(sql)
    } else {
        bind_literals(&sql, bindings)
    }
}

#[cfg(test)]
mod tests {
    use super::{Column, Expr, TableReference, canonicalize_sql_predicate, expr_to_sql_string};

    #[test]
    fn escapes_backticks_in_qualified_and_outer_columns() {
        use arrow_schema::{DataType, Field};

        let column = Column::new(Some(TableReference::full("c", "s", "t``")), "a\\`b");
        let field = Field::new("a\\`b", DataType::Int32, false);
        for expr in [
            Expr::Column(column.clone()),
            Expr::OuterReferenceColumn(field.into(), column),
        ] {
            assert_eq!(expr_to_sql_string(&expr).unwrap(), "`t`````.`a\\``b`");
        }
    }

    #[test]
    fn normalizes_double_quoted_identifiers() {
        assert_eq!(
            canonicalize_sql_predicate(r#""PartyAbbrev" = 'D'"#).unwrap(),
            "`PartyAbbrev` = 'D'"
        );
        assert_eq!(
            canonicalize_sql_predicate(r#""MetaData"."userId" = 5"#).unwrap(),
            "`MetaData`.`userId` = 5"
        );
        assert_eq!(
            canonicalize_sql_predicate(r#""a""b" = 1"#).unwrap(),
            "`a\"b` = 1"
        );
    }

    #[test]
    fn preserves_quotes_inside_literals_and_backticks() {
        let filter = r#"name = 'Alice "Ace"' AND `quoted"field` = 1"#;
        assert_eq!(canonicalize_sql_predicate(filter).unwrap(), filter);
    }

    #[test]
    fn preserves_literals_and_comments_using_lance_dialect_rules() {
        let predicate = r#"path = '\' AND "PartyAbbrev" = 'D' -- unmatched " in comment"#;
        assert_eq!(
            canonicalize_sql_predicate(predicate).unwrap(),
            r#"path = '\' AND `PartyAbbrev` = 'D' -- unmatched " in comment"#
        );

        let predicate = r#"id = 1 /* unmatched " in block comment */"#;
        assert_eq!(canonicalize_sql_predicate(predicate).unwrap(), predicate);

        let predicate = r#"id = 1 /*! OR "PartyAbbrev" = 'D' */"#;
        assert_eq!(canonicalize_sql_predicate(predicate).unwrap(), predicate);
    }

    #[test]
    fn rejects_unterminated_double_quoted_identifier() {
        let error = canonicalize_sql_predicate(r#""PartyAbbrev = 'D'"#).unwrap_err();
        assert!(matches!(error, crate::Error::InvalidInput { .. }));
    }

    #[test]
    fn canonicalize_sql_predicate_is_idempotent_and_normalizes_neq() {
        assert_eq!(canonicalize_sql_predicate("id != 5").unwrap(), "id <> 5");
        assert_eq!(
            canonicalize_sql_predicate(r#""a`b" = 1"#).unwrap(),
            "`a``b` = 1"
        );
        assert_eq!(
            canonicalize_sql_predicate(r#""a""b" != 1"#).unwrap(),
            "`a\"b` <> 1"
        );
        assert_eq!(
            canonicalize_sql_predicate(r#""a""`b" = 'x != y'"#).unwrap(),
            "`a\"``b` = 'x != y'"
        );

        for predicate in [
            "id != 5",
            r#""a`b" = 1"#,
            r#""a""b" = 1"#,
            r#""PartyAbbrev" = 'D' AND "MetaData"."userId" != 5"#,
            r#"name = 'Alice "Ace"' AND `quoted"field` = 1"#,
            r#"path = '\' AND "PartyAbbrev" = 'D' -- comment"#,
        ] {
            let once = canonicalize_sql_predicate(predicate).unwrap();
            let twice = canonicalize_sql_predicate(&once).unwrap();
            assert_eq!(twice, once, "predicate was not idempotent: {predicate}");
        }
    }
}

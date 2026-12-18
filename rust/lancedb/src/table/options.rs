// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use datafusion_expr::Expr;
use lance::dataset::WriteParams;

/// Describes what happens when a vector either contains NaN or
/// does not have enough values
#[derive(Clone, Debug, Default)]
#[allow(dead_code)] // https://github.com/lancedb/lancedb/issues/992
pub(super) enum BadVectorHandling {
    /// An error is returned
    #[default]
    Error,
    /// The offending row is dropped
    Drop,
    /// The invalid/missing items are replaced by fill_value
    Fill(f32),
    /// The invalid items are replaced by NULL
    None,
}

/// Options to use when writing data
#[derive(Clone, Debug, Default)]
pub struct WriteOptions {
    // Coming soon: https://github.com/lancedb/lancedb/issues/992
    // /// What behavior to take if the data contains invalid vectors
    // pub on_bad_vectors: BadVectorHandling,
    /// Advanced parameters that can be used to customize writes.
    ///
    /// For [`super::Table::add`], requesting overwrite through either
    /// [`super::AddDataBuilder::mode`] (`AddDataMode::Overwrite`) or
    /// [`WriteParams::mode`] (`WriteMode::Overwrite`) overwrites the table;
    /// otherwise `add` appends, including when `WriteParams::mode` is left at
    /// its default (`WriteMode::Create`).
    ///
    /// In LanceDB Enterprise, `add` returns [`crate::Error::NotSupported`] when
    /// `max_rows_per_file`, `max_rows_per_group`, or `max_bytes_per_file` is
    /// non-default, because the remote insert protocol only transmits the write mode.
    pub lance_write_params: Option<WriteParams>,
}

/// Filters that can be used to limit the rows returned by a query
pub enum Filter {
    /// A SQL filter string
    Sql(String),
    /// A Datafusion logical expression
    Datafusion(Expr),
}

/// A predicate for filtering rows in delete operations.
///
/// Accepts either a SQL string or a DataFusion [`Expr`]. Use the [`From`]
/// implementations to convert from `&str` or `&Expr` automatically.
/// See [`super::Table::delete`] for usage examples.
pub enum Predicate<'a> {
    /// A SQL predicate string
    String(&'a str),
    /// A DataFusion logical expression
    Expr(&'a Expr),
}

impl<'a> From<&'a str> for Predicate<'a> {
    fn from(s: &'a str) -> Self {
        Predicate::String(s)
    }
}

impl<'a> From<&'a String> for Predicate<'a> {
    fn from(s: &'a String) -> Self {
        Predicate::String(s.as_str())
    }
}

impl<'a> From<&'a Expr> for Predicate<'a> {
    fn from(e: &'a Expr) -> Self {
        Predicate::Expr(e)
    }
}

#[cfg(test)]
mod tests {
    use datafusion_expr::{col, lit};

    use super::*;

    #[test]
    fn test_write_options_default() {
        let options = WriteOptions::default();
        assert!(options.lance_write_params.is_none());
    }

    #[test]
    fn test_predicate_from_conversions() {
        let from_str: Predicate<'_> = "id > 5".into();
        assert!(matches!(from_str, Predicate::String("id > 5")));

        let owned = String::from("status = 'active'");
        let from_string: Predicate<'_> = (&owned).into();
        assert!(matches!(
            from_string,
            Predicate::String("status = 'active'")
        ));

        let expr = col("id").gt(lit(5));
        let from_expr: Predicate<'_> = (&expr).into();
        assert!(matches!(from_expr, Predicate::Expr(e) if e == &expr));
    }
}

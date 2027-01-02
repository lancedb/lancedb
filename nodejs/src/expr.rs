// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Napi bindings for the LanceDB expression builder API.

use std::ops::{Add, Div, Mul, Neg, Not, Rem, Sub};

use lancedb::expr::{
    DfExpr, abs, and, col as ldb_col, contains, expr_cast, is_in, lit as df_lit, lower, or, upper,
};
use napi::bindgen_prelude::*;
use napi_derive::napi;

#[napi]
#[derive(Clone)]
pub struct Expr {
    pub(crate) inner: DfExpr,
}

#[napi]
impl Expr {
    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn eq(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().eq(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn ne(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().not_eq(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn lt(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().lt(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn lte(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().lt_eq(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn gt(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().gt(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn gte(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().gt_eq(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn and(&self, other: &Expr) -> Self {
        Self {
            inner: and(self.inner.clone(), other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn or(&self, other: &Expr) -> Self {
        Self {
            inner: or(self.inner.clone(), other.inner.clone()),
        }
    }

    #[napi]
    pub fn not(&self) -> Self {
        Self {
            inner: self.inner.clone().not(),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn add(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().add(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn sub(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().sub(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn mul(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().mul(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn div(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().div(other.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn modulo(&self, other: &Expr) -> Self {
        Self {
            inner: self.inner.clone().rem(other.inner.clone()),
        }
    }

    #[napi]
    pub fn neg(&self) -> Self {
        Self {
            inner: self.inner.clone().neg(),
        }
    }

    #[napi]
    pub fn abs(&self) -> Self {
        Self {
            inner: abs(self.inner.clone()),
        }
    }

    #[napi]
    pub fn lower(&self) -> Self {
        Self {
            inner: lower(self.inner.clone()),
        }
    }

    #[napi]
    pub fn upper(&self) -> Self {
        Self {
            inner: upper(self.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn contains(&self, substr: &Expr) -> Self {
        Self {
            inner: contains(self.inner.clone(), substr.inner.clone()),
        }
    }

    #[napi]
    #[allow(clippy::use_self)] // NAPI doesn't allow Self here but clippy reports it
    pub fn is_in(&self, list: Vec<&Expr>) -> Self {
        let items: Vec<DfExpr> = list.into_iter().map(|e| e.inner.clone()).collect();
        Self {
            inner: is_in(self.inner.clone(), items),
        }
    }

    /// Return true where the value is NULL (SQL ``IS NULL``).
    #[napi]
    pub fn is_null(&self) -> Self {
        Self {
            inner: self.inner.clone().is_null(),
        }
    }

    /// Return true where the value is not NULL (SQL ``IS NOT NULL``).
    #[napi]
    pub fn is_not_null(&self) -> Self {
        Self {
            inner: self.inner.clone().is_not_null(),
        }
    }

    #[napi]
    pub fn cast(&self, data_type: String) -> napi::Result<Self> {
        let arrow_type = data_type
            .parse::<arrow_schema::DataType>()
            .map_err(|e| napi::Error::from_reason(format!("Invalid data type: {}", e)))?;
        Ok(Self {
            inner: expr_cast(self.inner.clone(), arrow_type),
        })
    }

    /// The column name when this is a bare column reference, otherwise null.
    #[napi]
    pub fn column_name(&self) -> Option<String> {
        match &self.inner {
            DfExpr::Column(column) if column.relation.is_none() => Some(column.name.clone()),
            _ => None,
        }
    }

    #[napi]
    pub fn to_sql(&self) -> napi::Result<String> {
        lancedb::expr::expr_to_sql_string(&self.inner)
            .map_err(|e| napi::Error::from_reason(e.to_string()))
    }
}

/// Create a column reference expression.
///
/// The column name is preserved exactly as given (case-sensitive), so
/// `col("firstName")` correctly references a field named `firstName`.
#[napi]
#[allow(dead_code)]
pub fn col(name: String) -> Expr {
    Expr {
        inner: ldb_col(name),
    }
}

/// Create a literal (constant) value expression.
#[napi]
#[allow(dead_code)]
pub fn lit(value: napi::bindgen_prelude::Either<String, f64>) -> napi::Result<Expr> {
    match value {
        Either::A(s) => Ok(Expr { inner: df_lit(s) }),
        Either::B(f) => Ok(Expr { inner: df_lit(f) }),
    }
}

/// Create a literal boolean value expression.
#[napi]
#[allow(dead_code)]
pub fn lit_bool(value: bool) -> Expr {
    Expr {
        inner: df_lit(value),
    }
}

/// Create a literal integer value expression.
#[napi]
#[allow(dead_code)]
pub fn lit_int(value: i64) -> Expr {
    Expr {
        inner: df_lit(value),
    }
}

/// Call an arbitrary registered SQL function by name.
#[napi]
#[allow(dead_code)]
pub fn func(name: String, args: Vec<&Expr>) -> napi::Result<Expr> {
    let df_args: Vec<DfExpr> = args.into_iter().map(|e| e.inner.clone()).collect();
    lancedb::expr::func(&name, df_args)
        .map(|inner| Expr { inner })
        .map_err(|e| napi::Error::from_reason(e.to_string()))
}

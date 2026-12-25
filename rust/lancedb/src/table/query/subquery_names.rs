// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Case rules for unquoted names inside `IN (SELECT ...)` filters.
//!
//! DataFusion lowercases an unquoted name before it looks it up. A column
//! `Active` of the inner table is then not found, or worse, found as `active`
//! in the outer table. The rest of a filter follows Lance, where the exact
//! spelling wins. These passes quote each name that matches exactly, scope by
//! scope from the inside out, and leave the others to DataFusion.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    ops::ControlFlow,
};

use arrow_schema::{DataType, FieldRef, SchemaRef};
use datafusion::sql::sqlparser::ast::{
    Expr, Ident, ObjectName, ObjectNamePart, Query, Select, SelectItem, SetExpr, Statement,
    TableAlias, TableFactor, VisitMut, VisitorMut, visit_relations,
};

/// The name DataFusion looks up for `ident`.
fn normalized(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    }
}

fn is_folded(ident: &Ident) -> bool {
    normalized(ident) != ident.value
}

fn quoted(name: String) -> Ident {
    Ident::with_quote('"', name)
}

/// Table names that DataFusion would lowercase, without references to `ctes`.
pub(super) fn folded_tables(statement: &Statement, ctes: &HashSet<String>) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let _ = visit_relations(statement, |name| {
        if let [ObjectNamePart::Identifier(ident)] = name.0.as_slice()
            && is_folded(ident)
            && !ctes.contains(&normalized(ident))
        {
            names.insert(ident.value.clone());
        }
        ControlFlow::<()>::Continue(())
    });
    names
}

/// Read the tables in `exact` by the spelling in the query. The lowercase name
/// becomes their alias, so qualified columns keep working.
pub(super) fn bind_tables(statement: &mut Statement, exact: &HashSet<String>) {
    struct Tables<'a>(&'a HashSet<String>);

    impl VisitorMut for Tables<'_> {
        type Break = ();

        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table { name, alias, .. } = factor
                && let [ObjectNamePart::Identifier(ident)] = name.0.as_slice()
                && is_folded(ident)
                && self.0.contains(&ident.value)
            {
                alias.get_or_insert_with(|| TableAlias {
                    explicit: true,
                    name: quoted(normalized(ident)),
                    columns: vec![],
                    at: None,
                });
                *name = ObjectName::from(vec![quoted(ident.value.clone())]);
            }
            ControlFlow::Continue(())
        }
    }

    let _ = statement.visit(&mut Tables(exact));
}

/// Quote the columns that match a field of `tables` exactly. A scope with a
/// relation that is not in `tables`, such as a derived table, keeps the
/// lowercase lookup for unqualified names.
pub(super) fn bind_columns(statement: &mut Statement, tables: &HashMap<String, SchemaRef>) {
    let _ = statement.visit(&mut Columns {
        tables,
        scopes: vec![],
    });
}

struct Scope {
    /// Name and schema of each relation. The schema is `None` if unknown.
    relations: Vec<(String, Option<SchemaRef>)>,
    /// Output columns, which come first in `ORDER BY`.
    outputs: Vec<String>,
}

struct Columns<'a> {
    tables: &'a HashMap<String, SchemaRef>,
    scopes: Vec<Scope>,
}

impl Columns<'_> {
    fn relations(&self, select: &Select) -> Vec<(String, Option<SchemaRef>)> {
        select
            .from
            .iter()
            .flat_map(|from| {
                std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
            })
            .map(|factor| match factor {
                TableFactor::Table { name, alias, .. } => {
                    let table = match name.0.as_slice() {
                        [ObjectNamePart::Identifier(ident)] => normalized(ident),
                        _ => return (String::new(), None),
                    };
                    let schema = match alias {
                        Some(alias) if !alias.columns.is_empty() => None,
                        _ => self.tables.get(&table).cloned(),
                    };
                    let name = alias.as_ref().map(|alias| normalized(&alias.name));
                    (name.unwrap_or(table), schema)
                }
                TableFactor::Derived {
                    alias: Some(alias), ..
                } => (normalized(&alias.name), None),
                _ => (String::new(), None),
            })
            .collect()
    }

    /// Keep result aliases in `GROUP BY`, `HAVING` and `QUALIFY`. DataFusion finds
    /// them there by their lowercase name, unless a table has such a column.
    fn keep_aliases(&self, select: &mut Select) {
        let relations = self.relations(select);
        let names = select
            .projection
            .iter()
            .filter_map(|item| match item {
                SelectItem::ExprWithAlias { alias, .. } => Some(normalized(alias)),
                _ => None,
            })
            .filter(|name| {
                !relations.iter().any(|(_, schema)| {
                    schema
                        .as_ref()
                        .is_some_and(|schema| schema.field_with_name(name).is_ok())
                })
            })
            .collect();
        let mut aliases = Aliases { names, depth: 0 };
        let _ = select.group_by.visit(&mut aliases);
        let _ = select.having.visit(&mut aliases);
        let _ = select.qualify.visit(&mut aliases);
    }

    fn bind(&self, parts: &mut [Ident]) {
        for scope in self.scopes.iter().rev() {
            let first = normalized(&parts[0]);
            if parts.len() > 1 {
                if let Some((_, schema)) = scope.relations.iter().find(|(name, _)| *name == first) {
                    if let Some(schema) = schema {
                        bind_path(&schema.fields().iter().collect::<Vec<_>>(), &mut parts[1..]);
                    }
                    return;
                }
            } else if scope.outputs.contains(&first) {
                return;
            }
            let Some(schemas) = scope
                .relations
                .iter()
                .map(|(_, schema)| schema.as_ref())
                .collect::<Option<Vec<_>>>()
            else {
                return;
            };
            let fields = schemas
                .iter()
                .flat_map(|schema| schema.fields().iter())
                .collect::<Vec<_>>();
            if bind_path(&fields, parts) {
                return;
            }
        }
    }
}

/// Quotes the lowercase form of the result aliases in `names`.
struct Aliases {
    names: HashSet<String>,
    /// Nested queries can't see the aliases.
    depth: usize,
}

impl VisitorMut for Aliases {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.depth == 0
            && let Expr::Identifier(ident) = expr
            && is_folded(ident)
            && self.names.contains(&normalized(ident))
        {
            *ident = quoted(normalized(ident));
        }
        ControlFlow::Continue(())
    }
}

/// Bind a column and its struct fields. Returns whether the column exists.
fn bind_path(fields: &[&FieldRef], parts: &mut [Ident]) -> bool {
    let Some((ident, rest)) = parts.split_first_mut() else {
        return true;
    };
    let find = |name: &str| fields.iter().find(|field| field.name() == name);
    let field = if let Some(field) = find(&ident.value) {
        ident.quote_style.get_or_insert('"');
        field
    } else if let Some(field) = find(&normalized(ident)) {
        field
    } else {
        return false;
    };
    if let DataType::Struct(children) = field.data_type() {
        bind_path(&children.iter().collect::<Vec<_>>(), rest);
    }
    true
}

fn column_name(expr: &Expr) -> Option<&Ident> {
    match expr {
        Expr::Identifier(ident) => Some(ident),
        Expr::CompoundIdentifier(parts) => parts.last(),
        _ => None,
    }
}

impl VisitorMut for Columns<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        // This scope is for ORDER BY. Each SELECT below adds its own.
        self.scopes.push(match query.body.as_ref() {
            SetExpr::Select(select) => Scope {
                relations: self.relations(select),
                outputs: select
                    .projection
                    .iter()
                    .filter_map(|item| match item {
                        SelectItem::UnnamedExpr(expr) => column_name(expr),
                        SelectItem::ExprWithAlias { alias, .. } => Some(alias),
                        _ => None,
                    })
                    .map(normalized)
                    .collect(),
            },
            _ => Scope {
                relations: vec![(String::new(), None)],
                outputs: vec![],
            },
        });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        self.keep_aliases(select);
        self.scopes.push(Scope {
            relations: self.relations(select),
            outputs: vec![],
        });
        // An outer query finds this column by its lowercase name.
        for item in &mut select.projection {
            if let SelectItem::UnnamedExpr(expr) = item
                && let Some(ident) = column_name(expr)
                && is_folded(ident)
            {
                *item = SelectItem::ExprWithAlias {
                    alias: quoted(normalized(ident)),
                    expr: expr.clone(),
                };
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _: &mut Select) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(ident) => self.bind(std::slice::from_mut(ident)),
            Expr::CompoundIdentifier(parts) => self.bind(parts),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

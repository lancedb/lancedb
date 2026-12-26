// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Case rules for unquoted columns inside `IN (SELECT ...)` filters.
//!
//! DataFusion lowercases an unquoted name before it looks it up. A column
//! `Active` of the inner table is then not found, or worse, found as `active`
//! in the outer table. The rest of a filter follows Lance, where the exact
//! spelling wins. This pass quotes the names that match a column of the tables
//! in their own `FROM` exactly, and leaves every other name to DataFusion.

use std::{
    collections::{HashMap, HashSet},
    ops::ControlFlow,
};

use arrow_schema::{DataType, FieldRef, SchemaRef};
use datafusion::sql::sqlparser::ast::{
    Expr, Ident, JoinOperator, ObjectNamePart, Query, Select, SelectItem, SetExpr, Statement,
    TableFactor, VisitMut, VisitorMut, visit_relations,
};

/// The name DataFusion looks up for `ident`.
pub fn normalized(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    }
}

pub fn is_folded(ident: &Ident) -> bool {
    normalized(ident) != ident.value
}

pub fn quoted(name: String) -> Ident {
    Ident::with_quote('"', name)
}

/// The spelling of a table that the statement names only as `lowercase`, or
/// `None` if it uses that spelling itself or more than one other.
pub(super) fn written_table_name(statement: &Statement, lowercase: &str) -> Option<String> {
    let mut names = HashSet::new();
    let _ = visit_relations(statement, |name| {
        if let [ObjectNamePart::Identifier(ident)] = name.0.as_slice()
            && normalized(ident) == lowercase
        {
            names.insert(ident.value.clone());
        }
        ControlFlow::<()>::Continue(())
    });
    let mut names = names.into_iter();
    names
        .next()
        .filter(|name| names.next().is_none() && name != lowercase)
}

/// Quote the unquoted columns that match a field of `tables` exactly.
pub(super) fn bind_columns(statement: &mut Statement, tables: &HashMap<String, SchemaRef>) {
    let _ = statement.visit(&mut Selects { tables });
}

/// Name and schema of a table in `FROM`. The schema is `None` if unknown.
pub type Relation = (String, Option<SchemaRef>);

pub struct Selects<'a> {
    tables: &'a HashMap<String, SchemaRef>,
}

impl Selects<'_> {
    fn relation(&self, factor: &TableFactor) -> Relation {
        let TableFactor::Table { name, alias, .. } = factor else {
            return (String::new(), None);
        };
        let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
            return (String::new(), None);
        };
        let table = normalized(ident);
        let schema = self.tables.get(&table).cloned();
        match alias {
            Some(alias) if !alias.columns.is_empty() => (normalized(&alias.name), None),
            Some(alias) => (normalized(&alias.name), schema),
            None => (table, schema),
        }
    }

    fn names(&self, select: &Select) -> Names {
        let mut relations = Vec::new();
        for from in &select.from {
            let mut joined = vec![self.relation(&from.relation)];
            for join in &from.joins {
                joined.push(self.relation(&join.relation));
                drop_hidden(&mut joined, &join.join_operator);
            }
            relations.append(&mut joined);
        }
        Names {
            relations,
            outputs: HashSet::new(),
            lambda_params: Vec::new(),
            depth: 0,
        }
    }
}

/// A semi or anti join returns the columns of one side only. The other side is
/// visible in its own `ON` and nowhere else.
pub fn drop_hidden(joined: &mut Vec<Relation>, operator: &JoinOperator) {
    let right = joined.len() - 1;
    match operator {
        JoinOperator::LeftSemi(_) | JoinOperator::LeftAnti(_) => joined.truncate(right),
        JoinOperator::RightSemi(_) | JoinOperator::RightAnti(_) => {
            joined.drain(..right);
        }
        _ => {}
    }
}

impl VisitorMut for Selects<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let SetExpr::Select(select) = query.body.as_ref()
            && let Some(order_by) = &mut query.order_by
        {
            let mut names = self.names(select);
            names.outputs = names.outputs_of(select);
            let _ = order_by.visit(&mut names);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        let mut names = self.names(select);
        let outputs = names.outputs_of(select);

        // These clauses can't see the output columns.
        for item in &mut select.projection {
            let folded = match item {
                SelectItem::UnnamedExpr(expr) => names.column(expr).filter(|i| is_folded(i)),
                _ => None,
            }
            .map(normalized);
            let _ = item.visit(&mut names);
            // An outer query finds this column by its lowercase name.
            if let Some(name) = folded
                && let SelectItem::UnnamedExpr(expr) = item
                && names.column(expr).is_some_and(|ident| !is_folded(ident))
            {
                *item = SelectItem::ExprWithAlias {
                    expr: expr.clone(),
                    alias: quoted(name),
                };
            }
        }
        let _ = select.selection.visit(&mut names);
        // `ON` sees only the relations joined so far.
        let relations = std::mem::take(&mut names.relations);
        for from in &mut select.from {
            names.relations = vec![self.relation(&from.relation)];
            for join in &mut from.joins {
                names.relations.push(self.relation(&join.relation));
                let _ = join.join_operator.visit(&mut names);
                drop_hidden(&mut names.relations, &join.join_operator);
            }
        }
        names.relations = relations;

        // An output column wins in DISTINCT ON, a column of a table elsewhere.
        names.outputs = outputs;
        let _ = select.distinct.visit(&mut names);
        let mut outputs = std::mem::take(&mut names.outputs);
        outputs.retain(|name| !names.has_field(name));
        names.outputs = outputs;
        let _ = select.group_by.visit(&mut names);
        let _ = select.having.visit(&mut names);
        let _ = select.qualify.visit(&mut names);
        ControlFlow::Continue(())
    }
}

/// Binds the names of one `SELECT`, without those of its nested queries.
pub struct Names {
    relations: Vec<Relation>,
    /// Output columns that win over the columns of the tables.
    outputs: HashSet<String>,
    /// Parameters of the lambdas around the current expression. They win over
    /// the columns of the tables.
    lambda_params: Vec<Vec<String>>,
    depth: usize,
}

impl Names {
    /// The identifier of a plain `column` or `table.column`. A struct field has
    /// a different output name.
    fn column<'e>(&self, expr: &'e Expr) -> Option<&'e Ident> {
        match expr {
            Expr::Identifier(ident) => Some(ident),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [table, ident] if self.relation(table).is_some() => Some(ident),
                _ => None,
            },
            _ => None,
        }
    }

    fn outputs_of(&self, select: &Select) -> HashSet<String> {
        select
            .projection
            .iter()
            .filter_map(|item| match item {
                SelectItem::UnnamedExpr(expr) => self.column(expr),
                SelectItem::ExprWithAlias { alias, .. } => Some(alias),
                _ => None,
            })
            .map(normalized)
            .collect()
    }

    fn relation(&self, ident: &Ident) -> Option<&Option<SchemaRef>> {
        let name = normalized(ident);
        self.relations
            .iter()
            .find(|(relation, _)| *relation == name)
            .map(|(_, schema)| schema)
    }

    fn has_field(&self, name: &str) -> bool {
        self.relations
            .iter()
            .filter_map(|(_, schema)| schema.as_ref())
            .any(|schema| schema.field_with_name(name).is_ok())
    }

    fn bind(&self, parts: &mut [Ident]) {
        let first = normalized(&parts[0]);
        if self.lambda_params.iter().flatten().any(|p| *p == first) {
            return;
        }
        if parts.len() > 1
            && let Some(schema) = self.relation(&parts[0])
        {
            if let Some(schema) = schema {
                bind_path(&schema.fields().iter().collect::<Vec<_>>(), &mut parts[1..]);
            }
            return;
        }
        // Any relation with an unknown schema could have the column.
        let schemas = self.relations.iter().map(|(_, schema)| schema.as_ref());
        if let Some(schemas) = schemas.collect::<Option<Vec<_>>>() {
            let fields = schemas.iter().flat_map(|schema| schema.fields().iter());
            bind_path(&fields.collect::<Vec<_>>(), parts);
        }
    }
}

impl VisitorMut for Names {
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
        if self.depth == 0 {
            match expr {
                Expr::Identifier(ident) if !self.outputs.contains(&normalized(ident)) => {
                    self.bind(std::slice::from_mut(ident));
                }
                Expr::CompoundIdentifier(parts) => self.bind(parts),
                _ => {}
            }
        }
        if let Expr::Lambda(lambda) = expr {
            let params = lambda.params.iter().map(|param| normalized(&param.name));
            self.lambda_params.push(params.collect());
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if matches!(expr, Expr::Lambda(_)) {
            self.lambda_params.pop();
        }
        ControlFlow::Continue(())
    }
}

/// Quote a column and its struct fields where the exact spelling exists.
pub fn bind_path(fields: &[&FieldRef], parts: &mut [Ident]) {
    let Some((ident, rest)) = parts.split_first_mut() else {
        return;
    };
    let find = |name: &str| fields.iter().find(|field| field.name() == name);
    let exact = find(&ident.value);
    if exact.is_some() && is_folded(ident) {
        ident.quote_style = Some('"');
    }
    if let Some(field) = exact.or_else(|| find(&normalized(ident)))
        && let DataType::Struct(children) = field.data_type()
    {
        bind_path(&children.iter().collect::<Vec<_>>(), rest);
    }
}

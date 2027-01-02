// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{collections::HashMap, fmt, ops::ControlFlow, sync::Arc};

use arrow_array::{cast::AsArray, types::UInt64Type};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::{
    dataframe::DataFrame,
    execution::SessionStateBuilder,
    prelude::SessionContext,
    sql::{
        parser::Statement as DfStatement,
        resolve::resolve_table_references,
        sqlparser::{
            ast::{
                Expr, Ident, SelectItem, SetExpr, Statement, Value, ValueWithSpan, VisitMut,
                VisitorMut, visit_expressions,
            },
            parser::Parser,
            tokenizer::Token,
        },
    },
};
use datafusion_catalog::{Session, TableProvider};
use datafusion_common::{
    DataFusionError, Result as DfResult, TableReference,
    tree_node::{Transformed, TreeNode, TreeNodeRecursion},
};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::{
    Expr as DfExpr, LogicalPlan, LogicalPlanBuilder, TableProviderFilterPushDown, TableType, col,
};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_stream,
    execution_plan::{Boundedness, EmissionType},
    stream::RecordBatchStreamAdapter,
};
use futures::{TryStreamExt, stream};
use lance::{
    Dataset,
    datafusion::LanceTableProvider,
    dataset::scanner::{RowAddrMask, RowAddrTreeMap, Scanner},
};
use lance_core::ROW_ID;
use lance_datafusion::{planner::Planner, udf::register_functions};
use tokio::sync::OnceCell;

use crate::{
    Error, Result,
    database::OpenTableRequest,
    expr::PredicateDialect,
    query::{QueryDatabase, QueryExecutionOptions, QueryFilter, QueryRequest},
    table::{NativeTable, datafusion::BaseTableAdapter},
};

use super::subquery_names::{bind_columns, written_table_name};

fn field_has_blob_v2(field: &lance_core::datatypes::Field) -> bool {
    field.is_blob_v2() || field.children.iter().any(field_has_blob_v2)
}

/// Mirror `LanceTableProvider`'s field-metadata restoration so bounded
/// subquery eligibility scans preserve top-level and nested Blob v2 field
/// annotations exposed to SQL (for example `arrow_metadata(...)`).
fn restore_field_metadata(
    input: Arc<dyn ExecutionPlan>,
    original: &arrow_schema::Schema,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    use arrow_schema::{DataType, FieldRef, Fields, Schema as ArrowSchema};
    use datafusion_physical_expr::{PhysicalExpr, expressions::Column};
    use datafusion_physical_plan::projection::ProjectionExec;

    fn map_fields(
        fields: &Fields,
        mut update: impl FnMut(&FieldRef) -> Option<FieldRef>,
    ) -> Option<Fields> {
        let mut changed = None;
        for (index, field) in fields.iter().enumerate() {
            if let Some(output) = update(field) {
                changed.get_or_insert_with(|| fields.to_vec())[index] = output;
            }
        }
        changed.map(Fields::from)
    }

    fn item_field(data_type: &DataType) -> Option<&FieldRef> {
        match data_type {
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::ListView(f)
            | DataType::LargeListView(f)
            | DataType::Map(f, _) => Some(f),
            _ => None,
        }
    }

    fn map_item(
        data_type: &DataType,
        update: impl FnOnce(&FieldRef) -> Option<FieldRef>,
    ) -> Option<DataType> {
        match data_type {
            DataType::List(f) => Some(DataType::List(update(f)?)),
            DataType::LargeList(f) => Some(DataType::LargeList(update(f)?)),
            DataType::ListView(f) => Some(DataType::ListView(update(f)?)),
            DataType::LargeListView(f) => Some(DataType::LargeListView(update(f)?)),
            DataType::FixedSizeList(f, n) => Some(DataType::FixedSizeList(update(f)?, *n)),
            DataType::Map(f, sorted) => Some(DataType::Map(update(f)?, *sorted)),
            _ => None,
        }
    }

    fn align_fields(fields: &Fields, original: &Fields) -> Option<Fields> {
        let mut by_name = HashMap::with_capacity(original.len());
        for field in original {
            by_name.entry(field.name()).or_insert(field);
        }
        map_fields(fields, |field| {
            align_field(field, by_name.get(field.name())?)
        })
    }

    fn align_field(field: &FieldRef, original: &FieldRef) -> Option<FieldRef> {
        let nested = match (field.data_type(), original.data_type()) {
            (DataType::Struct(fields), DataType::Struct(source)) => {
                align_fields(fields, source).map(DataType::Struct)
            }
            (input, source) => map_item(input, |child| align_field(child, item_field(source)?)),
        };
        if nested.is_none() && field.metadata() == original.metadata() {
            return None;
        }
        let mut output = field
            .as_ref()
            .clone()
            .with_metadata(original.metadata().clone());
        if let Some(nested) = nested {
            output = output.with_data_type(nested);
        }
        Some(Arc::new(output))
    }

    let Some(fields) = align_fields(input.schema().fields(), original.fields()) else {
        return Ok(input);
    };
    let schema = input.schema();
    let output = ArrowSchema::new_with_metadata(fields, schema.metadata().clone());
    let columns = output
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let mut column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            if field.data_type() != schema.field(index).data_type() {
                column = datafusion_physical_expr::expressions::cast(
                    column,
                    &schema,
                    field.data_type().clone(),
                )?;
            }
            Ok((column, field.name().clone()))
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        columns, input, &output,
    )?))
}

#[derive(Debug)]
struct BoundedDatasetProvider {
    inner: LanceTableProvider,
    dataset: Arc<Dataset>,
    options: QueryExecutionOptions,
    use_scalar_index: Option<bool>,
    ignored_scalar_indices: Vec<String>,
    has_blob_v2: bool,
}

impl BoundedDatasetProvider {
    fn new(
        dataset: Arc<Dataset>,
        options: &QueryExecutionOptions,
        use_scalar_index: Option<bool>,
        ignored_scalar_indices: Vec<String>,
    ) -> Self {
        let mut scan_options = QueryExecutionOptions::default();
        scan_options.copy_scan_memory_bounds_from(options);
        let has_blob_v2 = dataset.schema().fields.iter().any(field_has_blob_v2);
        Self {
            inner: LanceTableProvider::new_with_ordering(dataset.clone(), true, false, false),
            dataset,
            options: scan_options,
            use_scalar_index,
            ignored_scalar_indices,
            has_blob_v2,
        }
    }
}

#[async_trait]
impl TableProvider for BoundedDatasetProvider {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // The default provider cannot carry use_scalar_index or
        // ignored_scalar_indices, so a query that sets either builds its own
        // scanner like a memory-bounded one.
        if !self.options.has_scan_memory_bounds()
            && self.use_scalar_index.is_none()
            && self.ignored_scalar_indices.is_empty()
        {
            return self.inner.scan(state, projection, filters, limit).await;
        }

        let full_schema = self.inner.schema();
        let mut scan = self.dataset.scan();
        if let Some(io_buffer_size) = self.options.io_buffer_size {
            scan.io_buffer_size(io_buffer_size);
        }
        if let Some(batch_readahead) = self.options.batch_readahead {
            scan.batch_readahead(batch_readahead);
        }
        if let Some(fragment_readahead) = self.options.fragment_readahead {
            scan.fragment_readahead(fragment_readahead);
        }
        if let Some(batch_size_bytes) = self.options.batch_size_bytes {
            scan.batch_size_bytes(batch_size_bytes);
        }
        if let Some(projection) = projection {
            let mut columns = Vec::with_capacity(projection.len());
            for field_idx in projection {
                let name = full_schema.field(*field_idx).name();
                if name == ROW_ID {
                    scan.with_row_id();
                } else {
                    columns.push(name.as_str());
                }
            }
            scan.project(&columns)
                .map_err(|err| DataFusionError::External(Box::new(err)))?;
        } else {
            scan.with_row_id();
        }

        let combined_filter = match filters.len() {
            0 => None,
            1 => Some(filters[0].clone()),
            _ => {
                let mut expr = filters[0].clone();
                for filter in &filters[1..] {
                    expr = DfExpr::and(expr, filter.clone());
                }
                Some(expr)
            }
        };
        if let Some(combined_filter) = combined_filter {
            scan.filter_expr(combined_filter);
        }
        scan.limit(limit.map(|l| l as i64), None)
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        scan.scan_in_order(false);
        if let Some(use_scalar_index) = self.use_scalar_index {
            scan.use_scalar_index(use_scalar_index);
        }
        if !self.ignored_scalar_indices.is_empty() {
            scan.with_ignored_scalar_indices(self.ignored_scalar_indices.iter().cloned());
        }

        let plan = scan
            .create_plan()
            .await
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        if self.has_blob_v2 {
            restore_field_metadata(plan, &full_schema)
        } else {
            Ok(plan)
        }
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&DfExpr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }
}

/// Leave ordinary SQL filters to Lance, including literals containing SQL keywords.
pub fn predicate(filter: Option<&QueryFilter>) -> Option<Expr> {
    let Some(QueryFilter::Sql(sql)) = filter else {
        return None;
    };
    parse_predicate(sql)
}

pub(super) fn parse_predicate(sql: &str) -> Option<Expr> {
    if !sql
        .as_bytes()
        .windows(6)
        .any(|word| word.eq_ignore_ascii_case(b"select"))
    {
        return None;
    }

    let dialect = PredicateDialect::default();
    let mut parser = Parser::new(&dialect).try_with_sql(sql).ok()?;
    let expr = parser.parse_expr().ok()?;
    if parser.peek_token().token != Token::EOF {
        return None;
    }
    visit_expressions(&expr, |expr| match expr {
        Expr::InSubquery { .. } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
    .then_some(expr)
}

// DataFusion can lose UNKNOWN when it lowers membership embedded in a
// Boolean expression to a mark join. A positive top-level conjunct only
// retains matches, so FALSE and UNKNOWN are equivalent there.
fn validate_membership_predicate(predicate: &Expr) -> Result<()> {
    use datafusion::sql::sqlparser::ast::BinaryOperator;

    fn positive_conjuncts(expr: &Expr) -> usize {
        match expr {
            Expr::Nested(inner) => positive_conjuncts(inner),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => positive_conjuncts(left) + positive_conjuncts(right),
            Expr::InSubquery { negated: false, .. } => 1,
            _ => 0,
        }
    }

    let mut total = 0;
    let _ = visit_expressions(predicate, |expr| {
        if matches!(expr, Expr::InSubquery { .. }) {
            total += 1;
        }
        ControlFlow::<()>::Continue(())
    });
    if total != positive_conjuncts(predicate) {
        return Err(Error::NotSupported {
            message: "SQL subquery filters require positive IN (SELECT ...) as a standalone predicate or directly joined by AND. NOT IN, Boolean expressions wrapping membership, and nested IN subqueries are not supported.".into(),
        });
    }
    Ok(())
}

/// Replace membership tests with Boolean columns for Lance's scalar planner.
/// Keep the subqueries intact for DataFusion, which resolves their own scopes.
struct MembershipSlots<'a> {
    sql: &'a str,
    schema: &'a Schema,
    names: Vec<String>,
    memberships: Vec<Expr>,
    operands: Vec<Expr>,
    candidate: usize,
}

impl VisitorMut for MembershipSlots<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::InSubquery {
            expr: operand,
            subquery,
            negated,
        } = expr
        {
            let name = loop {
                let name = format!("__lancedb_subquery_{}", self.candidate);
                self.candidate += 1;
                if !self.sql.contains(&name)
                    && !self
                        .schema
                        .fields()
                        .iter()
                        .any(|f| f.name().eq_ignore_ascii_case(&name))
                {
                    break name;
                }
            };
            self.operands.push(*std::mem::replace(
                operand,
                Box::new(Expr::Value(Value::Null.into())),
            ));
            self.memberships.push(Expr::InSubquery {
                expr: operand.clone(),
                subquery: subquery.clone(),
                negated: *negated,
            });
            self.names.push(name.clone());
            *expr = Expr::Identifier(Ident::new(name));
        }
        ControlFlow::Continue(())
    }
}

// SQLParser's formatter also treats a backslash as an escape, which Lance's
// tokenizer does not. Double quotes in decoded literals before rendering them
// so a value such as a backslash followed by an apostrophe round-trips.
fn render_scalar_sql(mut expr: Expr) -> String {
    struct EscapeQuotes;
    impl VisitorMut for EscapeQuotes {
        type Break = ();

        fn post_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<()> {
            if let Value::SingleQuotedString(text) = &mut value.value {
                *text = text.replace('\'', "''");
            }
            ControlFlow::Continue(())
        }
    }

    let _ = expr.visit(&mut EscapeQuotes);
    expr.to_string()
}

pub struct PreparedSubquery {
    pub(super) dataset: Arc<Dataset>,
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    // Only hybrid legs share a cache. A normal plan can be executed repeatedly.
    shared_mask: Option<OnceCell<Arc<RowAddrMask>>>,
}

impl fmt::Debug for PreparedSubquery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedSubquery").finish_non_exhaustive()
    }
}

impl PreparedSubquery {
    #[cfg(test)]
    pub(super) fn plan(&self) -> &Arc<dyn ExecutionPlan> {
        &self.plan
    }

    pub(super) async fn try_new(
        table: &NativeTable,
        dataset: Arc<Dataset>,
        query: &QueryRequest,
        mut predicate: Expr,
        shared: bool,
        options: &QueryExecutionOptions,
    ) -> Result<Self> {
        if !query.prefilter {
            return Err(Error::NotSupported {
                message: "SQL subquery filters require prefiltering.".into(),
            });
        }
        let Some(QueryDatabase(database)) = &query.database else {
            return Err(Error::NotSupported {
                message:
                    "SQL subquery filters require a table opened through a database connection."
                        .into(),
            });
        };

        validate_membership_predicate(&predicate)?;

        // Use the same snapshot for the outer scan and the ranked scan.
        let use_scalar_index = query.use_scalar_index;
        // Index names belong to this table, so only its own scans skip them.
        super::validate_ignored_scalar_indices(&dataset, &query.ignored_scalar_indices).await?;
        let provider = BoundedDatasetProvider::new(
            dataset.clone(),
            options,
            use_scalar_index,
            query.ignored_scalar_indices.clone(),
        );
        let schema = provider.schema();
        let sql = predicate.to_string().to_ascii_lowercase();
        let mut slots = MembershipSlots {
            sql: &sql,
            schema: &schema,
            names: Vec::new(),
            memberships: Vec::new(),
            operands: Vec::new(),
            candidate: 0,
        };
        let _ = predicate.visit(&mut slots);
        let slot_fields = slots
            .names
            .iter()
            .map(|name| Arc::new(Field::new(name, DataType::Boolean, true)));
        let outer_schema = Schema::new_with_metadata(
            schema
                .fields()
                .iter()
                .cloned()
                .chain(slot_fields)
                .collect::<Vec<_>>(),
            schema.metadata().clone(),
        );

        // Parse the outer scalar predicate, including the left operand of each
        // IN, exactly as a Lance filter. DataFusion must not rebind these
        // columns, or reinterpret Lance-specific functions and coercions.
        let filter =
            Planner::new(Arc::new(outer_schema)).parse_filter(&render_scalar_sql(predicate))?;
        let operand_planner = Planner::new(schema.clone());
        let operands = slots
            .operands
            .into_iter()
            .map(|expr| operand_planner.parse_expr(&render_scalar_sql(expr)))
            .collect::<lance_core::Result<Vec<_>>>()?;

        // Only expose the originating connection's tables. In particular, do not
        // enable DataFusion table functions such as readers of arbitrary paths.
        let ctx = SessionContext::new_with_state(
            SessionStateBuilder::new_with_default_features()
                .with_table_functions(HashMap::new())
                .build(),
        );
        register_functions(&ctx);
        let name = Ident::with_quote('`', &table.name);
        let state = ctx.state();
        let DfStatement::Statement(mut statement) =
            state.sql_to_statement(&format!("SELECT 1 FROM {name}"), &Default::default())?
        else {
            unreachable!("generated statement is a SELECT");
        };
        let Statement::Query(query) = statement.as_mut() else {
            unreachable!("generated statement is a SELECT");
        };
        let SetExpr::Select(select) = query.body.as_mut() else {
            unreachable!("generated statement is a SELECT");
        };
        select.projection = slots
            .memberships
            .into_iter()
            .zip(&slots.names)
            .map(|(expr, name)| SelectItem::ExprWithAlias {
                expr,
                alias: Ident::new(name),
            })
            .collect();
        let open = |name: String| {
            database.open_table(OpenTableRequest {
                name,
                namespace_path: table.namespace.clone(),
                index_cache_size: None,
                lance_read_params: None,
                location: None,
                namespace_client: None,
                managed_versioning: None,
            })
        };
        let mut statement = DfStatement::Statement(statement);
        let (references, ctes) = resolve_table_references(&statement, true)?;
        let provider: Arc<dyn TableProvider> = Arc::new(provider);
        let mut schemas = HashMap::from([(table.name.clone(), schema.clone())]);
        ctx.register_table(TableReference::bare(table.name.clone()), provider.clone())?;
        for reference in references {
            let TableReference::Bare { table: name } = reference else {
                return Err(Error::NotSupported {
                    message: "Use unqualified table names in SQL subquery filters.".into(),
                });
            };
            if name.as_ref() == table.name {
                continue;
            }
            // DataFusion lowercases an unquoted name. If there is no such table,
            // read the one with the spelling in the query.
            let written = match &statement {
                DfStatement::Statement(statement) => written_table_name(statement, &name),
                _ => None,
            };
            let source = match (open(name.to_string()).await, written) {
                (Err(Error::TableNotFound { .. }), Some(written)) => {
                    if written == table.name {
                        schemas.insert(name.to_string(), schema.clone());
                        ctx.register_table(TableReference::bare(name), provider.clone())?;
                        continue;
                    }
                    open(written).await?
                }
                (source, _) => source?,
            };
            let source = BaseTableAdapter::try_new(source)
                .await?
                .with_use_scalar_index(use_scalar_index)
                .with_scan_memory_options(options);
            schemas.insert(name.to_string(), source.schema());
            ctx.register_table(TableReference::bare(name), Arc::new(source))?;
        }
        for cte in &ctes {
            schemas.remove(cte.table());
        }
        if let DfStatement::Statement(statement) = &mut statement {
            bind_columns(statement, &schemas);
        }
        let state = ctx.state();
        let LogicalPlan::Projection(memberships) = state.statement_to_plan(statement).await? else {
            return Err(Error::Runtime {
                message: "Expected a SQL subquery projection.".into(),
            });
        };
        let mut bindings = HashMap::new();
        for ((name, membership), operand) in
            slots.names.into_iter().zip(memberships.expr).zip(operands)
        {
            let DfExpr::InSubquery(mut membership) = membership.unalias() else {
                return Err(Error::Runtime {
                    message: "Expected an IN subquery.".into(),
                });
            };
            membership.expr = Box::new(operand);
            bindings.insert(name, DfExpr::InSubquery(membership));
        }
        let filter = filter
            .transform_up(|expr| {
                if let DfExpr::Column(column) = &expr
                    && let Some(membership) = bindings.get(&column.name).cloned()
                {
                    return Ok(Transformed::yes(membership));
                }
                Ok(Transformed::no(expr))
            })?
            .data;
        let plan = LogicalPlanBuilder::from(Arc::unwrap_or_clone(memberships.input))
            .filter(filter)?
            .project([col(ROW_ID)])?
            .build()?;
        let frame = DataFrame::new(state, plan);
        let context = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await?;
        Ok(Self {
            dataset,
            plan,
            context,
            shared_mask: shared.then(OnceCell::new),
        })
    }

    async fn materialize(&self) -> DfResult<Arc<RowAddrMask>> {
        let mut batches = execute_stream(self.plan.clone(), self.context.clone())?;
        let mut rows = RowAddrTreeMap::default();
        while let Some(batch) = batches.try_next().await? {
            rows.extend(
                batch
                    .column(0)
                    .as_primitive::<UInt64Type>()
                    .iter()
                    .flatten(),
            );
        }
        Ok(Arc::new(RowAddrMask::from_allowed(rows)))
    }

    async fn row_mask(&self) -> DfResult<Arc<RowAddrMask>> {
        match &self.shared_mask {
            Some(cell) => cell.get_or_try_init(|| self.materialize()).await.cloned(),
            None => self.materialize().await,
        }
    }
}

/// The Lance scanner needs a concrete mask to build the ranked plan. Build a
/// schema-only preview during planning and defer the actual masked plan until
/// the returned stream is polled, inside the query execution timeout.
pub(super) struct SubqueryPrefilterExec {
    eligibility: Arc<PreparedSubquery>,
    scanner: Scanner,
    query_parallelism: Option<i32>,
    preview: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl SubqueryPrefilterExec {
    pub(super) fn new(
        eligibility: Arc<PreparedSubquery>,
        scanner: Scanner,
        query_parallelism: Option<i32>,
        preview: Arc<dyn ExecutionPlan>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(preview.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            eligibility,
            scanner,
            query_parallelism,
            preview,
            properties,
        }
    }
}

impl fmt::Debug for SubqueryPrefilterExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubqueryPrefilterExec")
            .finish_non_exhaustive()
    }
}

impl DisplayAs for SubqueryPrefilterExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SubqueryPrefilterExec: eligibility before {}",
            self.preview.name()
        )
    }
}

impl ExecutionPlan for SubqueryPrefilterExec {
    fn name(&self) -> &str {
        "SubqueryPrefilterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        // The scanner's preview is not executed and cannot be rewritten.
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "SubqueryPrefilterExec does not have children".into(),
            ));
        }
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_plan::PhysicalExpr>,
        ) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "Invalid SubqueryPrefilterExec partition {partition}"
            )));
        }
        let eligibility = self.eligibility.clone();
        let mut scanner = self.scanner.clone();
        let query_parallelism = self.query_parallelism;
        let stream = stream::once(async move {
            let mask = eligibility.row_mask().await?;
            scanner.with_row_id_prefilter((*mask).clone());
            let plan = super::create_scanner_plan(
                &scanner,
                eligibility.dataset.schema(),
                query_parallelism,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            execute_stream(plan, context)
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use arrow_array::{
        ArrayRef, FixedSizeListArray, Int32Array, RecordBatch, StringArray, UInt64Array,
        types::Float32Type,
    };
    use lance_core::ROW_ID_FIELD;
    use lance_datafusion::exec::OneShotExec;
    use lance_index::scalar::FullTextSearchQuery;
    use lance_namespace::models::CreateNamespaceRequest;

    use crate::{
        Table,
        connection::{NamespaceClientPushdownOperation, connect_namespace},
        query::{ExecutableQuery, HasQuery, QueryBase, QueryExecutionOptions},
    };

    const ELIGIBLE: &str = "id IN (SELECT id FROM acl)";

    async fn fixture() -> (crate::Connection, Table, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let db = connect_namespace(
            "dir",
            HashMap::from([("root".to_string(), dir.path().display().to_string())]),
        )
        .execute()
        .await
        .unwrap();
        let team = vec!["team".into()];
        db.create_namespace(CreateNamespaceRequest {
            id: Some(team.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

        let table = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            (
                "tenantId",
                Arc::new(Int32Array::from(vec![0, 1, 0, 1])) as ArrayRef,
            ),
            (
                "tenantid",
                Arc::new(Int32Array::from(vec![1, 0, 1, 0])) as ArrayRef,
            ),
            (
                "text",
                Arc::new(StringArray::from(vec!["alpha", "alpha", "alpha", "beta"])) as ArrayRef,
            ),
            (
                "vector",
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        [0., 1., 2., 3.].map(|x| Some(vec![Some(x), Some(x)])),
                        2,
                    ),
                ) as ArrayRef,
            ),
        ])
        .unwrap();
        let table = db
            .create_table("chunks", vec![table])
            .namespace(team.clone())
            .execute()
            .await
            .unwrap();
        let keys = |ids| {
            RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(ids)) as ArrayRef)])
                .unwrap()
        };
        db.create_table("acl", vec![keys(vec![2, 3, 4])])
            .namespace(team)
            .execute()
            .await
            .unwrap();
        db.create_table("acl", vec![keys(vec![1])])
            .execute()
            .await
            .unwrap();
        (db, table, dir)
    }

    async fn top_id(table: &Table, filter: &str) -> Vec<i32> {
        top_ids(table, filter, 1).await
    }

    async fn top_ids(table: &Table, filter: &str, limit: usize) -> Vec<i32> {
        let batches: Vec<_> = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])
            .unwrap()
            .only_if(filter)
            .limit(limit)
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_primitive::<arrow_array::types::Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[tokio::test]
    async fn preserves_outer_case_and_lance_functions() {
        let (_, table, _dir) = fixture().await;
        // Opposing values distinguish exact bindings from lowercasing; id 4 is
        // eligible on membership and tenant alone but fails contains_tokens.
        let ordinary = "tenantId = 1 AND contains_tokens(text, 'alpha')";
        assert_eq!(top_id(&table, ordinary).await, vec![2]);
        assert_eq!(
            top_id(&table, &format!("{ordinary} AND {ELIGIBLE}")).await,
            vec![2]
        );
        assert_eq!(
            top_id(&table, "tenantid = 1 AND id IN (SELECT id FROM acl)").await,
            vec![3],
        );
        assert_eq!(
            top_id(
                &table,
                &format!("contains_tokens(text, 'beta') AND {ELIGIBLE}")
            )
            .await,
            vec![4],
        );
        assert_eq!(
            top_id(
                &table,
                "(tenantID = 1 OR id = 999) AND (id IN (SELECT id FROM acl))"
            )
            .await,
            vec![2],
        );
        assert_eq!(
            top_id(
                &table,
                "tenantId = 1 AND id NOT IN (2, 3) AND id IN (SELECT id FROM acl)"
            )
            .await,
            vec![4],
        );
    }

    #[tokio::test]
    async fn subquery_filter_matches_exact_names_before_lowercase() {
        use arrow_array::{BooleanArray, ListArray, StructArray, types::Int32Type};

        fn ints(values: &[i32]) -> ArrayRef {
            Arc::new(Int32Array::from(values.to_vec()))
        }
        fn bools(values: &[bool]) -> ArrayRef {
            Arc::new(BooleanArray::from(values.to_vec()))
        }

        let db = crate::connect("memory://").execute().await.unwrap();
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            [0., 1., 2., 3.].map(|x| Some(vec![Some(x), Some(x)])),
            2,
        );
        let chunks = RecordBatch::try_from_iter([
            ("id", ints(&[1, 2, 3, 4])),
            ("active", bools(&[false, false, true, false])),
            ("Active", bools(&[true, false, false, false])),
            ("vector", Arc::new(vectors) as ArrayRef),
        ])
        .unwrap();
        let table = db.create_table("Chunks", chunks).execute().await.unwrap();
        let meta = StructArray::from(vec![(
            Arc::new(Field::new("UserId", DataType::Int32, true)),
            ints(&[1, 3]),
        )]);
        let nums = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some([Some(10), Some(20)]),
            Some([Some(0), Some(0)]),
        ]);
        let vip = RecordBatch::try_from_iter([
            ("UserId", ints(&[1, 3])),
            ("Active", bools(&[true, false])),
            ("Meta", Arc::new(meta) as ArrayRef),
            ("nums", Arc::new(nums) as ArrayRef),
        ])
        .unwrap();
        db.create_table("Vip", vip).execute().await.unwrap();
        let meta = StructArray::from(vec![(
            Arc::new(Field::new("userid", DataType::Int32, true)),
            ints(&[3, 1]),
        )]);
        let low = RecordBatch::try_from_iter([
            ("userid", ints(&[1, 3])),
            ("meta", Arc::new(meta) as ArrayRef),
            ("active", bools(&[false, true])),
        ])
        .unwrap();
        db.create_table("low", low).execute().await.unwrap();
        let both =
            RecordBatch::try_from_iter([("UserId", ints(&[1])), ("userid", ints(&[2]))]).unwrap();
        db.create_table("both", both).execute().await.unwrap();
        for (name, id) in [("Pair", &[2][..]), ("pair", &[4]), ("other", &[1, 3])] {
            let batch = RecordBatch::try_from_iter([("id", ints(id))]).unwrap();
            db.create_table(name, batch).execute().await.unwrap();
        }

        for (subquery, expected) in [
            // `Active` is a column of the inner table, not `active` of the outer one.
            ("SELECT `UserId` FROM `Vip` WHERE Active = true", vec![1]),
            ("SELECT UserId FROM Vip WHERE Active = true", vec![1]),
            (
                "SELECT v.UserId FROM Vip AS V WHERE v.Active = true",
                vec![1],
            ),
            (
                "SELECT Vip.UserId FROM Vip WHERE Vip.Meta.UserId = 1",
                vec![1],
            ),
            (
                "SELECT UserId FROM Vip ORDER BY UserId DESC LIMIT 1",
                vec![3],
            ),
            (
                "SELECT UserId FROM (SELECT UserId FROM Vip) AS t",
                vec![1, 3],
            ),
            (
                "WITH Kept AS (SELECT UserId FROM Vip) SELECT UserId FROM Kept",
                vec![1, 3],
            ),
            ("SELECT UserId FROM both", vec![1]),
            // Other spellings of a lowercase name still work, also when the
            // outer table has a column with exactly that spelling.
            ("SELECT USERID FROM LOW", vec![1, 3]),
            ("SELECT UserId FROM low WHERE Active = true", vec![3]),
            ("SELECT userid FROM both", vec![2]),
            // A result alias with the spelling of a column stays the alias.
            (
                "SELECT MAX(`UserId`) AS UserId FROM Vip GROUP BY `Active` HAVING UserId > 1",
                vec![3],
            ),
            (
                "SELECT `UserId` / 4 + 1 AS UserId FROM Vip GROUP BY UserId HAVING COUNT(*) = 2",
                vec![1],
            ),
            (
                "SELECT `UserId` FROM (SELECT DISTINCT ON (Active) `UserId`, true AS Active \
                 FROM `Vip` ORDER BY Active, `UserId` DESC) AS t",
                vec![3],
            ),
            // So does a struct field, which has no output name of its own.
            (
                "SELECT Meta.USERID FROM low ORDER BY userid DESC LIMIT 1",
                vec![1],
            ),
            (
                "SELECT t.userid FROM (SELECT userid, Meta.USERID FROM low) AS t",
                vec![1, 3],
            ),
            // A CTE sees the outer table, not the tables of the query it belongs to.
            (
                "WITH Kept AS (SELECT id FROM other WHERE Active = true) SELECT `UserId` FROM `Vip`",
                vec![1, 3],
            ),
            (
                "SELECT a.UserId FROM Vip AS a JOIN other AS b ON UserId = b.id WHERE Active = true",
                vec![1],
            ),
            // `ON` does not see a table that is joined later.
            (
                "SELECT a.userid FROM low AS a JOIN other AS b ON a.userid = b.id AND Active = true \
                 JOIN Vip ON a.userid = Vip.UserId",
                vec![3],
            ),
            // A semi or anti join hides one side after its own `ON`.
            (
                "SELECT a.userid FROM low AS a LEFT SEMI JOIN Vip AS b ON a.userid = b.UserId \
                 WHERE Active = true",
                vec![3],
            ),
            (
                "SELECT a.userid FROM low AS a LEFT ANTI JOIN Vip AS b \
                 ON a.userid = b.UserId AND Active = true WHERE Active = true",
                vec![3],
            ),
            (
                "SELECT b.userid FROM Vip AS a JOIN other AS c ON a.UserId = c.id \
                 RIGHT SEMI JOIN low AS b ON a.UserId = b.userid WHERE Active = true",
                vec![3],
            ),
            (
                "SELECT b.userid FROM Vip AS a RIGHT ANTI JOIN low AS b \
                 ON a.UserId = b.userid AND Active = true WHERE Active = true",
                vec![3],
            ),
            (
                "SELECT a.userid FROM low AS a LEFT SEMI JOIN Vip AS b ON a.userid = b.UserId \
                 JOIN other AS c ON a.userid = c.id AND Active = true",
                vec![3],
            ),
            // A lambda parameter wins over a column.
            (
                "SELECT UserId FROM Vip \
                 WHERE array_length(array_filter(nums, UserId -> UserId > 2)) > 0",
                vec![1],
            ),
            (
                "SELECT UserId FROM both GROUP BY UserId HAVING UserId > 0",
                vec![1],
            ),
            (
                "SELECT UserId FROM Vip GROUP BY UserId ORDER BY UserId LIMIT 1",
                vec![1],
            ),
            // With tables `Pair` and `pair`, an unquoted name still reads `pair`.
            ("SELECT id FROM Pair", vec![4]),
            ("SELECT id FROM `Pair`", vec![2]),
            (
                "WITH `Pair` AS (SELECT 1 AS id) SELECT id FROM Pair",
                vec![4],
            ),
        ] {
            assert_eq!(
                top_ids(&table, &format!("id IN ({subquery})"), 10).await,
                expected,
                "{subquery}"
            );
        }

        // A self reference reads the snapshot of the outer table.
        table.delete("id = 1").await.unwrap();
        table.checkout(1).await.unwrap();
        assert_eq!(
            top_ids(&table, "id IN (SELECT id FROM Chunks)", 10).await,
            vec![1, 2, 3, 4]
        );

        let missing = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])
            .unwrap()
            .only_if("id IN (SELECT id FROM Nope)")
            .execute()
            .await;
        assert!(matches!(missing, Err(Error::TableNotFound { name, .. }) if name == "Nope"));
    }

    #[tokio::test]
    async fn subquery_filter_positive_conjuncts_with_nullable_keys() {
        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef),
            (
                "key",
                Arc::new(Int32Array::from(vec![Some(10), Some(20), None])) as ArrayRef,
            ),
            (
                "vector",
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        [0., 1., 2.].map(|x| Some(vec![Some(x), Some(x)])),
                        2,
                    ),
                ) as ArrayRef,
            ),
        ])
        .unwrap();
        let table = db.create_table("chunks", batch).execute().await.unwrap();
        let keys = RecordBatch::try_from_iter([(
            "key",
            Arc::new(Int32Array::from(vec![Some(20), None])) as ArrayRef,
        )])
        .unwrap();
        db.create_table("acl", keys).execute().await.unwrap();

        let membership = "key IN (SELECT key FROM acl)";
        assert_eq!(top_id(&table, membership).await, vec![2]);
        assert_eq!(
            top_id(
                &table,
                &format!("({membership}) AND (id = 2 OR id = 3) AND {membership}")
            )
            .await,
            vec![2]
        );
        for additional_condition in ["id = 1", "id = 3"] {
            assert!(
                top_id(&table, &format!("{membership} AND {additional_condition}"))
                    .await
                    .is_empty()
            );
        }
        assert!(
            top_id(&table, "key IN (SELECT key FROM acl WHERE key = 999)")
                .await
                .is_empty()
        );
        assert_eq!(
            top_id(&table, "id IN (2, 3) AND id NOT IN (2)").await,
            vec![3]
        );

        for filter in [
            "key NOT IN (SELECT key FROM acl)",
            "key NOT IN (SELECT key FROM acl) OR id = 3",
            "(key IN (SELECT key FROM acl)) IS NULL",
            "NOT (key IN (SELECT key FROM acl))",
            "(key IN (SELECT key FROM acl) OR id = 3)",
            "key IN (SELECT key FROM acl WHERE key NOT IN (SELECT key FROM acl))",
        ] {
            let result = table
                .query()
                .nearest_to(&[0.0_f32, 0.0])
                .unwrap()
                .only_if(filter)
                .execute()
                .await;
            assert!(
                matches!(&result, Err(Error::NotSupported { message })
                    if message.contains("positive IN")),
                "expected an unsupported subquery filter: {filter}"
            );
        }
    }

    #[tokio::test]
    async fn subquery_filter_preserves_cosine_bounds_for_appended_rows() {
        use crate::index::{Index, vector::IvfPqIndexBuilder};

        let db = crate::connect("memory://").execute().await.unwrap();
        let batch = |ids: Vec<i32>, vectors: Vec<Vec<Option<f32>>>| {
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int32Array::from(ids)) as ArrayRef),
                (
                    "vector",
                    Arc::new(
                        FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                            vectors.into_iter().map(Some),
                            8,
                        ),
                    ) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        let mut state = 42_u64;
        let vectors = (0..256)
            .map(|_| {
                let vector = (0..8)
                    .map(|_| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1);
                        (state >> 32) as u32 as f32 / u32::MAX as f32 - 0.5
                    })
                    .collect::<Vec<_>>();
                let norm = vector.iter().map(|v| v * v).sum::<f32>().sqrt();
                vector.into_iter().map(|v| Some(v / norm)).collect()
            })
            .collect();
        let table = db
            .create_table("chunks", batch((0..256).collect(), vectors))
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["vector"],
                Index::IvfPq(
                    IvfPqIndexBuilder::default()
                        .distance_type(crate::DistanceType::Cosine)
                        .num_partitions(1)
                        .num_sub_vectors(1),
                ),
            )
            .execute()
            .await
            .unwrap();
        // The appended row lives outside the index. Its exact cosine
        // distance from [1, 0, ...] is 0.75 on the public scale.
        let mut appended = vec![Some(0.); 8];
        appended[0] = Some(0.25);
        appended[1] = Some((1.0_f32 - 0.25_f32.powi(2)).sqrt());
        table
            .add(batch(vec![256], vec![appended]))
            .execute()
            .await
            .unwrap();
        let keys =
            RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(vec![256])) as ArrayRef)])
                .unwrap();
        db.create_table("acl", keys).execute().await.unwrap();

        let mut mismatches = Vec::new();
        for (lower, upper, expected) in [(None, Some(0.5), vec![]), (Some(0.6), None, vec![256])] {
            for filter in ["id = 256", ELIGIBLE] {
                let batches = table
                    .query()
                    .nearest_to(&[1.0_f32, 0., 0., 0., 0., 0., 0., 0.])
                    .unwrap()
                    .distance_type(crate::DistanceType::Cosine)
                    .distance_range(lower, upper)
                    .only_if(filter)
                    .limit(1)
                    .execute()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                let ids = batches
                    .iter()
                    .flat_map(|b| {
                        b["id"]
                            .as_primitive::<arrow_array::types::Int32Type>()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect::<Vec<_>>();
                if ids != expected {
                    mismatches.push(format!(
                        "{filter}, range ({lower:?}, {upper:?}): expected {expected:?}, got {ids:?}"
                    ));
                }
            }
        }
        assert!(mismatches.is_empty(), "{mismatches:#?}");
    }

    #[tokio::test]
    async fn subquery_filter_bypasses_namespace_pushdown() {
        let (_, table, dir) = fixture().await;
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        let pushed = connect_namespace(
            "dir",
            HashMap::from([("root".to_string(), dir.path().display().to_string())]),
        )
        .pushdown_operations([NamespaceClientPushdownOperation::QueryTable])
        .execute()
        .await
        .unwrap()
        .open_table("chunks")
        .namespace(vec!["team".into()])
        .execute()
        .await
        .unwrap();
        let query = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])
            .unwrap()
            .only_if(ELIGIBLE)
            .limit(1);
        let request = super::super::AnyQuery::VectorQuery(query.current_request().clone());
        for table in [&table, &pushed] {
            let batches = super::super::execute_query(
                table.as_native().unwrap(),
                &request,
                QueryExecutionOptions::default(),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let ids = batches[0]
                .column_by_name("id")
                .unwrap()
                .as_primitive::<arrow_array::types::Int32Type>();
            assert_eq!(ids.values(), &[2]);
            let batches = table
                .query()
                .full_text_search(FullTextSearchQuery::new("alpha".into()))
                .only_if("id IN (SELECT id FROM acl WHERE id = 2)")
                .limit(1)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                batches[0]
                    .column_by_name("id")
                    .unwrap()
                    .as_primitive::<arrow_array::types::Int32Type>()
                    .values(),
                &[2]
            );
        }
    }

    #[tokio::test]
    async fn planning_never_polls_eligibility_and_timeout_covers_execution() {
        let (_, table, _dir) = fixture().await;
        let mut query = table
            .query()
            .nearest_to(&[0.0_f32, 0.0])
            .unwrap()
            .only_if(ELIGIBLE)
            .limit(1);
        let polled = Arc::new(AtomicUsize::new(0));
        let count = polled.clone();
        let schema = Arc::new(Schema::new(vec![ROW_ID_FIELD.clone()]));
        let eligibility = stream::once(async move {
            count.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<DfResult<RecordBatch>>().await
        });
        let eligibility =
            OneShotExec::new(Box::pin(RecordBatchStreamAdapter::new(schema, eligibility)));
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        query.mut_query().prepared_subquery = Some(Arc::new(PreparedSubquery {
            dataset,
            plan: Arc::new(eligibility),
            context: SessionContext::new().task_ctx(),
            shared_mask: None,
        }));

        assert!(
            query
                .explain_plan(false)
                .await
                .unwrap()
                .contains("SubqueryPrefilterExec")
        );
        assert!(
            query
                .output_schema()
                .await
                .unwrap()
                .field_with_name("id")
                .is_ok()
        );
        assert_eq!(polled.load(Ordering::SeqCst), 0);
        let stream = query
            .execute_with_options(QueryExecutionOptions {
                timeout: Some(Duration::from_millis(50)),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(polled.load(Ordering::SeqCst), 0);
        let err = stream.try_collect::<Vec<_>>().await.unwrap_err();
        assert!(matches!(err, Error::Timeout { .. }), "got {err:?}");
        assert_eq!(polled.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn hybrid_legs_share_mask_materialization() {
        let (_, table, _dir) = fixture().await;
        let schema = Arc::new(Schema::new(vec![ROW_ID_FIELD.clone()]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![1]))]).unwrap();
        let eligibility = PreparedSubquery {
            dataset: table.as_native().unwrap().dataset.get().await.unwrap(),
            // This source errors if executed a second time.
            plan: Arc::new(OneShotExec::from_batch(batch)),
            context: SessionContext::new().task_ctx(),
            shared_mask: Some(OnceCell::new()),
        };
        let (left, right) =
            tokio::try_join!(eligibility.row_mask(), eligibility.row_mask()).unwrap();
        assert!(Arc::ptr_eq(&left, &right));
    }
}

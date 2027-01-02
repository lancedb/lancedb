// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::{
    future::Future,
    time::{Duration, Instant},
};

use arrow::compute::concat_batches;
use arrow_array::{
    Array, Float16Array, Float32Array, Float64Array, RecordBatch, UInt64Array,
    cast::AsArray,
    make_array,
    types::{Float32Type, Int64Type, UInt64Type},
};
use arrow_schema::{DataType, Schema, SchemaRef};
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use datafusion_execution::TaskContext;
use datafusion_expr::{Expr, col, lit};
use datafusion_physical_expr::{
    EquivalenceProperties, Partitioning, expressions::col as physical_col,
};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    coalesce_partitions::CoalescePartitionsExec,
    execution_plan::{Boundedness, EmissionType},
    limit::GlobalLimitExec,
    projection::ProjectionExec,
    stream::RecordBatchStreamAdapter,
};
use futures::{FutureExt, StreamExt, TryFutureExt, TryStreamExt, stream, try_join};
use half::f16;
/// Re-export Lance ColumnOrdering type for use in query ordering
pub use lance::dataset::scanner::ColumnOrdering;
use lance::dataset::{ROW_ID, scanner::DatasetRecordBatchStream};
use lance::index::vector::utils::get_vector_type;
use lance_arrow::json::{has_json_fields, lance_json_to_arrow_json};
use lance_arrow::{RecordBatchExt, SchemaExt};
use lance_datafusion::exec::{execute_plan, format_plan as format_analyzed_plan};
use lance_index::scalar::FullTextSearchQuery;
use lance_index::scalar::inverted::SCORE_COL;
use lance_index::vector::DIST_COL;

use crate::connection::NamespaceClientPushdownOperation;
use crate::database::Database;
use crate::error::{Error, Result};
use crate::rerankers::rrf::RRFReranker;
use crate::rerankers::{
    NormalizeMethod, RELEVANCE_SCORE, Reranker, check_reranker_result, extract_row_ids,
    fts_query_reranker_text, relevance_score_field,
};
use crate::table::{BaseTable, NativeTableExt};
use crate::utils::{MaxBatchLengthStream, TimeoutStream, default_vector_column};
use crate::{ApproxMode, DistanceType};
use crate::{
    arrow::{SendableRecordBatchStream, SimpleRecordBatchStream},
    table::AnyQuery,
};

pub mod fast_search;
mod hybrid;
mod metadata;
#[doc(hidden)]
pub mod metadata_reader;
mod pagination;
#[cfg(test)]
mod pagination_tests;
pub use lance::dataset::scanner::{
    HitRelation, MetadataRequest, QueryMetadata, TotalHits, TrackTotalHits,
};
pub use metadata::{MetadataAccessError, MetadataHandle, QueryResult, UnsupportedMetadata};
#[cfg(feature = "remote")]
pub(crate) use pagination::ValidatedPagination;
pub use pagination::{PaginationError, QueryPage};
pub(crate) use pagination::{PaginationRequest, collect_query_page, validate_pagination_request};
pub(crate) mod wal_fusion; // WAL-PK-FUSION: delete with the module.

pub(crate) const DEFAULT_TOP_K: usize = 10;

/// Minimum number of rows each side of a hybrid query fetches before the
/// default RRF fusion. Fusion needs a candidate window larger than the page
/// it returns: with only `limit + offset` rows per side, asking for fewer
/// results can return a different top result instead of a shorter list.
/// Python uses the same value (`DEFAULT_HYBRID_RANK_WINDOW`).
const DEFAULT_HYBRID_RANK_WINDOW: usize = 50;

/// Sets the limit and offset of the two legs of a hybrid query.
///
/// For a positive `limit`, the offset is applied after fusion, so each leg
/// fetches the skipped prefix as well as the page, `limit + offset` rows.
/// With RRF fusion (no reranker set, or one whose
/// [`Reranker::use_default_hybrid_rank_window`] is `true`) each leg fetches at
/// least [`DEFAULT_HYBRID_RANK_WINDOW`] rows. Other rerankers score every row
/// they are given, so they keep `limit + offset`. `limit == 0` leaves both legs
/// untouched so every backend keeps its zero-limit behavior.
///
/// An HNSW index searches for `k * refine_factor` rows and rejects an `ef`
/// below that. When the floor, not the caller's own `limit + offset`, pushes
/// the vector leg past an explicit `ef`, that leg's `ef` is raised to match,
/// so a query that worked with `limit + offset` rows keeps working. Other
/// index types ignore `ef`. A caller's `limit + offset` that is already above
/// `ef` leaves `ef` alone, so it fails as it would without the floor.
fn set_hybrid_leg_window(
    fts: &mut QueryRequest,
    vector: &mut VectorQueryRequest,
    limit: usize,
    offset: usize,
    rank_window: bool,
) {
    if limit == 0 {
        return;
    }
    fts.offset = None;
    vector.base.offset = None;
    let requested = limit.saturating_add(offset);
    let window = if rank_window {
        requested.max(DEFAULT_HYBRID_RANK_WINDOW)
    } else {
        requested
    };
    if window != limit {
        fts.limit = Some(window);
        vector.base.limit = Some(window);
    }
    if let Some(ef) = vector.ef {
        let refine_factor = vector.refine_factor.unwrap_or(1).max(1) as usize;
        let needed = window.saturating_mul(refine_factor);
        if ef < needed && requested.saturating_mul(refine_factor) <= ef {
            vector.ef = Some(needed);
        }
    }
}

/// Which columns should be retrieved from the database
#[derive(Debug, Clone)]
pub enum Select {
    /// Select all non-system columns
    ///
    /// Warning: This will always be slower than selecting only the columns you need.
    All,
    /// Select the provided columns
    Columns(Vec<String>),
    /// Advanced selection which allows for dynamic column calculations
    ///
    /// The first item in each tuple is a name to assign to the output column.
    /// The second item in each tuple is an SQL expression to evaluate the result.
    ///
    /// See [`Query::select`] for more details and examples
    Dynamic(Vec<(String, String)>),
    /// Advanced selection using type-safe DataFusion expressions
    ///
    /// Similar to [`Select::Dynamic`] but uses [`datafusion_expr::Expr`] instead of
    /// raw SQL strings. Use [`crate::expr`] helpers to build expressions:
    ///
    /// ```
    /// use lancedb::expr::{col, lit};
    /// use lancedb::query::Select;
    ///
    /// // SELECT id, id * 2 AS id2 FROM ...
    /// let selection = Select::expr_projection(&[
    ///     ("id", col("id")),
    ///     ("id2", col("id") * lit(2)),
    /// ]);
    /// ```
    ///
    /// Note: For remote/server-side queries the expressions are serialized to SQL strings
    /// automatically (same as [`Select::Dynamic`]).
    Expr(Vec<(String, datafusion_expr::Expr)>),
}

impl Select {
    /// Create a simple selection that only selects the given columns
    ///
    /// This method is a convenience method for creating a [`Select::Columns`] variant
    /// from either Vec<&str> or Vec<String>
    pub fn columns(columns: &[impl AsRef<str>]) -> Self {
        Self::Columns(columns.iter().map(|c| c.as_ref().to_string()).collect())
    }
    /// Create a dynamic selection that allows for advanced column selection
    ///
    /// This method is a convenience method for creating a [`Select::Dynamic`] variant
    /// from either &str or String tuples
    pub fn dynamic(columns: &[(impl AsRef<str>, impl AsRef<str>)]) -> Self {
        Self::Dynamic(
            columns
                .iter()
                .map(|(name, value)| (name.as_ref().to_string(), value.as_ref().to_string()))
                .collect(),
        )
    }
    /// Create a typed-expression projection.
    ///
    /// This is a convenience method for creating a [`Select::Expr`] variant from
    /// a slice of `(name, expr)` pairs where each `expr` is a [`datafusion_expr::Expr`].
    ///
    /// # Example
    /// ```
    /// use lancedb::expr::{col, lit};
    /// use lancedb::query::Select;
    ///
    /// let selection = Select::expr_projection(&[
    ///     ("id", col("id")),
    ///     ("id2", col("id") * lit(2)),
    /// ]);
    /// ```
    pub fn expr_projection(columns: &[(impl AsRef<str>, datafusion_expr::Expr)]) -> Self {
        Self::Expr(
            columns
                .iter()
                .map(|(name, expr)| (name.as_ref().to_string(), expr.clone()))
                .collect(),
        )
    }
}

/// A trait for converting a type to a query vector
///
/// This is primarily intended to allow rust users that are unfamiliar with Arrow
/// a chance to use native types such as Vec<f32> instead of arrow arrays.  It also
/// serves as an integration point for other rust libraries such as polars.
///
/// By accepting the query vector as an array we are potentially allowing any data
/// type to be used as the query vector.  In the future, custom embedding models
/// may be installed.  These models may accept something other than f32.  For example,
/// sentence transformers typically expect the query to be a string.  This means that
/// any kind of conversion library should expect to convert more than just f32.
pub trait IntoQueryVector {
    /// Convert the user's query vector input to a query vector
    ///
    /// This trait exists to allow users to provide many different types as
    /// input to the [`crate::query::QueryBuilder::nearest_to`] method.
    ///
    /// By default, there is no embedding model registered, and the input should
    /// be the vector that the user wants to search with.  LanceDb expects a
    /// fixed-size-list of floats.  This means the input will need to be something
    /// that can be converted to a fixed-size-list of floats (e.g. a Vec<f32>)
    ///
    /// This crate provides a variety of default impls for common types.
    ///
    /// On the other hand, if an embedding model is registered, then the embedding
    /// model will determine the input type.  For example, sentence transformers expect
    /// the input to be strings.  The input should be converted to an array with
    /// a single string value.
    ///
    /// Trait impls should try and convert the source data to the requested data
    /// type if they can and fail with a meaningful error if they cannot.  An
    /// embedding model label is provided to help provide useful error messages.  For
    /// example, "failed to create query vector, the sentence transformer model
    /// expects strings but the input was a list of integers".
    ///
    /// Note that the output is an array but, in most cases, this will be an array of
    /// length one.  The query vector is considered a single "item" and arrays of
    /// length one are how arrow represents scalars.
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>>;
}

// TODO: perhaps support some casts like f32->f64 and maybe even f64->f32?
impl IntoQueryVector for Arc<dyn Array> {
    fn to_query_vector(
        self,
        data_type: &DataType,
        _embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        if data_type != self.data_type() {
            match data_type {
                // If the embedding wants floating point data we can try and cast
                DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                    arrow_cast::cast(&self, data_type).map_err(|e| {
                        Error::InvalidInput {
                            message: format!(
                                "failed to create query vector, the input data type was {:?} but the expected data type was {:?}.  Attempt to cast yielded: {}",
                                self.data_type(),
                                data_type,
                                e
                            ),
                        }
                    })
                },
                // TODO: Should we try and cast even if the embedding wants non-numeric data?
                _ => Err(Error::InvalidInput {
                    message: format!(
                    "failed to create query vector, the input data type was {:?} but the expected data type was {:?}",
                    self.data_type(),
                    data_type
                )})
            }
        } else {
            Ok(self.clone())
        }
    }
}

impl IntoQueryVector for &dyn Array {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        make_array(self.to_data()).to_query_vector(data_type, embedding_model_label)
    }
}

impl IntoQueryVector for &[f16] {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        match data_type {
            DataType::Float16 => {
                let arr: Vec<f16> = self.to_vec();
                Ok(Arc::new(Float16Array::from(arr)))
            }
            DataType::Float32 => {
                let arr: Vec<f32> = self.iter().map(|x| f32::from(*x)).collect();
                Ok(Arc::new(Float32Array::from(arr)))
            }
            DataType::Float64 => {
                let arr: Vec<f64> = self.iter().map(|x| f64::from(*x)).collect();
                Ok(Arc::new(Float64Array::from(arr)))
            }
            _ => Err(Error::InvalidInput {
                message: format!(
                    "failed to create query vector, the input data type was &[f16] but the embedding model \"{}\" expected data type {:?}",
                    embedding_model_label, data_type
                ),
            }),
        }
    }
}

impl IntoQueryVector for &[f32] {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        match data_type {
            DataType::Float16 => {
                let arr: Vec<f16> = self.iter().map(|x| f16::from_f32(*x)).collect();
                Ok(Arc::new(Float16Array::from(arr)))
            }
            DataType::Float32 => {
                let arr: Vec<f32> = self.to_vec();
                Ok(Arc::new(Float32Array::from(arr)))
            }
            DataType::Float64 => {
                let arr: Vec<f64> = self.iter().map(|x| *x as f64).collect();
                Ok(Arc::new(Float64Array::from(arr)))
            }
            _ => Err(Error::InvalidInput {
                message: format!(
                    "failed to create query vector, the input data type was &[f32] but the embedding model \"{}\" expected data type {:?}",
                    embedding_model_label, data_type
                ),
            }),
        }
    }
}

impl IntoQueryVector for &[f64] {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        match data_type {
            DataType::Float16 => {
                let arr: Vec<f16> = self.iter().map(|x| f16::from_f64(*x)).collect();
                Ok(Arc::new(Float16Array::from(arr)))
            }
            DataType::Float32 => {
                let arr: Vec<f32> = self.iter().map(|x| *x as f32).collect();
                Ok(Arc::new(Float32Array::from(arr)))
            }
            DataType::Float64 => {
                let arr: Vec<f64> = self.to_vec();
                Ok(Arc::new(Float64Array::from(arr)))
            }
            _ => Err(Error::InvalidInput {
                message: format!(
                    "failed to create query vector, the input data type was &[f64] but the embedding model \"{}\" expected data type {:?}",
                    embedding_model_label, data_type
                ),
            }),
        }
    }
}

impl<const N: usize> IntoQueryVector for &[f16; N] {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        self.as_slice()
            .to_query_vector(data_type, embedding_model_label)
    }
}

impl<const N: usize> IntoQueryVector for &[f32; N] {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        self.as_slice()
            .to_query_vector(data_type, embedding_model_label)
    }
}

impl<const N: usize> IntoQueryVector for &[f64; N] {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        self.as_slice()
            .to_query_vector(data_type, embedding_model_label)
    }
}

impl IntoQueryVector for Vec<f16> {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        self.as_slice()
            .to_query_vector(data_type, embedding_model_label)
    }
}

impl IntoQueryVector for Vec<f32> {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        self.as_slice()
            .to_query_vector(data_type, embedding_model_label)
    }
}

impl IntoQueryVector for Vec<f64> {
    fn to_query_vector(
        self,
        data_type: &DataType,
        embedding_model_label: &str,
    ) -> Result<Arc<dyn Array>> {
        self.as_slice()
            .to_query_vector(data_type, embedding_model_label)
    }
}

/// Common parameters that can be applied to scans and vector queries
pub trait QueryBase {
    /// Set the maximum number of results to return.
    ///
    /// By default, a plain search has no limit.  If this method is not
    /// called then every valid row from the table will be returned.
    ///
    /// A vector search always has a limit.  If this is not called then
    /// it will default to 10.
    fn limit(self, limit: usize) -> Self;

    /// Set the offset of the query.
    ///
    /// By default, it fetches starting with the first row.
    /// This method can be used to skip the first `offset` rows.
    fn offset(self, offset: usize) -> Self;

    /// Only return rows which match the filter.
    ///
    /// The filter should be supplied as an SQL query string.  For example:
    ///
    /// ```sql
    /// x > 10
    /// y > 0 AND y < 100
    /// x > 5 OR y = 'test'
    /// ```
    ///
    /// Identifiers may be delimited with SQL-standard double quotes or
    /// backticks. String literals must use single quotes.
    ///
    /// Embedded prefilters support positive `IN (SELECT ...)` predicates
    /// alone or combined with other conditions using `AND`. Use unqualified
    /// table names in the same namespace inside the subquery.
    ///
    /// Filtering performance can often be improved by creating a scalar index
    /// on the filter column(s).
    ///
    /// Calling this multiple times combines the filters with a logical AND
    /// (i.e. `(previous) AND (new)`) rather than replacing the previous filter.
    fn only_if(self, filter: impl AsRef<str>) -> Self;

    /// Only return rows which match the filter, using an expression builder.
    ///
    /// Use [`crate::expr`] for building type-safe expressions:
    ///
    /// ```
    /// use lancedb::expr::{col, lit};
    /// use lancedb::query::{QueryBase, ExecutableQuery};
    ///
    /// # use lancedb::Table;
    /// # async fn query(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let results = table.query()
    ///     .only_if_expr(col("age").gt(lit(18)).and(col("status").eq(lit("active"))))
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// As in an SQL filter, a literal takes the type of the column it is compared
    /// with, so `col("score").gt(lit(0.3))` does not match a `Float32` 0.3. Cast
    /// the column with [`expr_cast`](crate::expr::expr_cast) to compare in another
    /// type.
    ///
    /// A timestamp literal keeps its unit. Without a timezone, it is compared as
    /// wall-clock time in the timezone of the column. If a clock change skips or
    /// repeats that time there, the query returns an error, so give the literal a
    /// timezone for such times.
    ///
    /// Note: Expression filters are not supported for LanceDB Enterprise queries.
    /// Use [`QueryBase::only_if`] with SQL strings in LanceDB Enterprise.
    ///
    /// Calling this multiple times combines the expressions with a logical AND
    /// rather than replacing the previous filter.
    fn only_if_expr(self, filter: datafusion_expr::Expr) -> Self;

    /// Perform a full text search on the table.
    ///
    /// The results will be returned in order of BM25 scores.
    ///
    /// This method is only valid on tables that have a full text search index.
    ///
    /// With a limit of 0, LanceDB Embedded returns no rows but still plans the search
    /// if it names its columns or the table has a full text search index. An invalid
    /// search, such as one on a column that isn't text, then returns the same error as
    /// at any other limit. To read only the result schema from Rust, Python or
    /// TypeScript, use a search that also works at a nonzero limit.
    ///
    /// ```
    /// use lance_index::scalar::FullTextSearchQuery;
    /// use lancedb::query::{QueryBase, ExecutableQuery};
    ///
    /// # use lancedb::Table;
    /// # async fn query(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let results = table.query()
    ///     .full_text_search(FullTextSearchQuery::new("hello world".into()))
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    fn full_text_search(self, query: FullTextSearchQuery) -> Self;

    /// Return only the specified columns.
    ///
    /// By default a query will return all columns from the table.  However, this can have
    /// a very significant impact on latency.  LanceDb stores data in a columnar fashion.  This
    /// means we can finely tune our I/O to select exactly the columns we need.
    ///
    /// As a best practice you should always limit queries to the columns that you need.
    ///
    /// You can also use this method to create new "dynamic" columns based on your existing columns.
    /// For example, you may not care about "a" or "b" but instead simply want "a + b".  This is often
    /// seen in the SELECT clause of an SQL query (e.g. `SELECT a+b FROM my_table`).
    ///
    /// To create dynamic columns use [`Select::Dynamic`] (it might be easier to create this with the
    /// helper method [`Select::dynamic`]).  A column will be returned for each tuple provided.  The
    /// first value in that tuple provides the name of the column.  The second value in the tuple is
    /// an SQL string used to specify how the column is calculated.
    ///
    /// For example, an SQL query might state `SELECT a + b AS combined, c`.  The equivalent
    /// input to [`Select::dynamic`] would be `&[("combined", "a + b"), ("c", "c")]`.
    ///
    /// Columns will always be returned in the order given, even if that order is different than
    /// the order used when adding the data.
    fn select(self, selection: Select) -> Self;

    /// Only execute the query over indexed data.
    ///
    /// This allows weak-consistent fast path for queries that only need to access the indexed data.
    ///
    /// Users can use [`crate::Table::optimize`] to merge new data into the index, and make the
    /// new data available for fast search.
    ///
    /// Embedded queries default to `false`. Enterprise REST queries use the
    /// deployment default when fast search is unset.
    ///
    /// For the effect of an explicit metric on Embedded base-table searches,
    /// see [`VectorQuery::distance_type`].
    fn fast_search(self) -> Self;

    /// If this is called then filtering will happen after the vector search instead of
    /// before.
    ///
    /// By default filtering will be performed before the vector search.  This is how
    /// filtering is typically understood to work.  This prefilter step does add some
    /// additional latency.  Creating a scalar index on the filter column(s) can
    /// often improve this latency.  However, sometimes a filter is too complex or scalar
    /// indices cannot be applied to the column.  In these cases postfiltering can be
    /// used instead of prefiltering to improve latency.
    ///
    /// Post filtering applies the filter to the results of the vector search.  This means
    /// we only run the filter on a much smaller set of data.  However, it can cause the
    /// query to return fewer than `limit` results (or even no results) if none of the nearest
    /// results match the filter.
    ///
    /// Post filtering happens during the "refine stage" (described in more detail in
    /// [`Self::refine_factor`]).  This means that setting a higher refine factor can often
    /// help restore some of the results lost by post filtering.
    fn postfilter(self) -> Self;

    /// Return the `_rowid` meta column from the Table.
    fn with_row_id(self) -> Self;

    /// Rerank the results using the specified reranker.
    ///
    /// Vector, full-text, and hybrid queries each invoke their corresponding
    /// [`Reranker`] method. A vector query must produce one ranked list.
    /// Independent vector queries batched into one request are unsupported.
    /// Reranking a single list uses the requested projection, including row IDs
    /// when selected. When an `offset` is configured with a positive `limit`,
    /// the candidate scan fetches `limit + offset` rows without an offset and
    /// applies `offset` after reranking (with `limit == 0`, the zero-limit scan
    /// behavior is preserved). Use [`ExecutableQuery::execute`] to collect
    /// candidates and apply the reranker.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use lancedb::{Table, Result, query::{ExecutableQuery, QueryBase}};
    /// use lancedb::rerankers::rrf::RRFReranker;
    ///
    /// async fn search(table: &Table) -> Result<()> {
    ///     let _results = table.vector_search(&[1.0_f32, 2.0])?
    ///         .limit(10)
    ///         .rerank(Arc::new(RRFReranker::default()))
    ///         .execute().await?;
    ///     Ok(())
    /// }
    /// ```
    fn rerank(self, reranker: Arc<dyn Reranker>) -> Self;

    /// The method to normalize the scores. Can be "rank" or "Score". If "Rank",
    /// the scores are converted to ranks and then normalized. If "Score", the
    /// scores are normalized directly.
    fn norm(self, norm: NormalizeMethod) -> Self;

    /// Control whether vector and full-text search results must be returned in rank order.
    ///
    /// The default is true. With false, the same selected rows and scores may be
    /// delivered in any order. Explicit ordering and rank-dependent operations,
    /// including pagination and hybrid fusion, take precedence.
    ///
    /// For example, use `table.vector_search(&[1.0_f32, 2.0])?.ordered_results(false)`
    /// when processing every hit without consuming the ranking.
    fn ordered_results(mut self, ordered: bool) -> Self
    where
        Self: HasQuery + Sized,
    {
        self.mut_query().ordered_results = ordered;
        self
    }

    /// Sort the results by the specified column(s).
    ///
    /// This allows ordering query results by one or more columns in either ascending or descending order.
    fn order_by(self, ordering: Option<Vec<ColumnOrdering>>) -> Self;

    /// Control RTE read routing for this query.
    ///
    /// By default (unset), when the table carries an RTE write spec (see
    /// [`crate::Table::enable_rte`]), reads are routed through the LSM
    /// scanner so they also return data written via the `merge_insert` LSM path
    /// that has not yet been compacted into the base table (active/frozen
    /// memtables and SSTables); a table without a spec reads the base
    /// table.
    ///
    /// - `use_rte(true)` forces RTE routing and errors if the table has no
    ///   RTE write spec.
    /// - `use_rte(false)` bypasses the RTE and reads the base table only,
    ///   even when a spec is present.
    ///
    /// Note: the LSM scanner does not support every query shape (e.g. reranking,
    /// hybrid search, `order_by`). On an RTE table those shapes error unless
    /// `use_rte(false)` is set, because a base-only read would silently
    /// exclude un-compacted RTE data.
    fn use_rte(self, enable: bool) -> Self;

    /// Control whether the filter may be evaluated with scalar indexes.
    ///
    /// By default, an Embedded query uses a scalar index on a filtered column
    /// when one is available. `use_scalar_index(false)` evaluates the filter
    /// by scanning the column data instead, which can be faster for reads that
    /// select a large share of the table, such as training-data loaders. The
    /// query returns the same rows either way, with one exception: with
    /// `fast_search` on a table that is only partly indexed, the scalar index
    /// also limits results to indexed rows, so turning it off makes matching
    /// unindexed rows visible as well. Turn off `fast_search` when comparing
    /// the index with a scan. Vector and full-text search indexes are not
    /// affected; see [`VectorQuery::bypass_vector_index`] for the vector-index
    /// switch.
    ///
    /// Enterprise tables send `use_scalar_index(false)` with the request. A
    /// LanceDB Enterprise server that does not support the option ignores it
    /// and uses every eligible scalar index, with the same results. On
    /// Enterprise, vector, full-text and MinHash search prefilters accept the
    /// option but keep the indexes the server plans. Queries routed through the
    /// RTE scanner (see [`QueryBase::use_rte`]) ignore it. To skip only some
    /// indexes, use [`QueryBase::ignored_scalar_indices`].
    ///
    /// ```
    /// use lancedb::query::{ExecutableQuery, QueryBase};
    ///
    /// # use lancedb::Table;
    /// # async fn query(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let results = table
    ///     .query()
    ///     .only_if("label = 'cat'")
    ///     .use_scalar_index(false)
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    fn use_scalar_index(mut self, enabled: bool) -> Self
    where
        Self: HasQuery + Sized,
    {
        self.mut_query().use_scalar_index = Some(enabled);
        self
    }

    /// Evaluate the filter without the named scalar indexes.
    ///
    /// The conditions those indexes would answer stay in the filter and are
    /// checked on the rows the rest of the plan selects, while other scalar
    /// indexes are still used. This helps a filter that combines a selective
    /// condition with a broad one: keep the index on the selective column and
    /// skip the index on the broad one. The query returns the same rows either
    /// way, with the same `fast_search` exception as
    /// [`QueryBase::use_scalar_index`].
    ///
    /// Each call replaces the names given before, and an empty list uses every
    /// index again. A name that is not an index of the table is an error. This
    /// option has no effect when [`QueryBase::use_scalar_index`] is `false`.
    ///
    /// Enterprise tables send the names with the request. A LanceDB Enterprise
    /// server that does not support the option ignores it, uses every eligible
    /// scalar index and does not check the names. On Enterprise, vector,
    /// full-text and MinHash search prefilters accept the option but keep the
    /// indexes the server plans. Queries routed through the RTE scanner (see
    /// [`QueryBase::use_rte`]) ignore it.
    ///
    /// ```
    /// use lancedb::query::{ExecutableQuery, QueryBase};
    ///
    /// # use lancedb::Table;
    /// # async fn query(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let results = table
    ///     .query()
    ///     .only_if("task = 't42' AND ts < 1700000000")
    ///     .ignored_scalar_indices(["ts_idx"])
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    fn ignored_scalar_indices<I, S>(mut self, names: I) -> Self
    where
        Self: HasQuery + Sized,
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.mut_query().ignored_scalar_indices = names.into_iter().map(Into::into).collect();
        self
    }

    /// Enable snapshot-bound cursor pagination returning at most `page_size` rows per page.
    ///
    /// Execute paginated queries with [`ExecutableQuery::execute_page`] or
    /// [`ExecutableQuery::execute_with_metadata`] to receive [`QueryMetadata::next_page_token`].
    /// Cannot be combined with explicit [`QueryBase::limit`] or [`QueryBase::offset`];
    /// use [`QueryBase::max_results`] to cap total rows across pages.
    fn paginate(mut self, page_size: usize) -> Self
    where
        Self: HasQuery + Sized,
    {
        self.mut_query()
            .pagination
            .get_or_insert_default()
            .page_size = Some(page_size);
        self
    }

    /// Resume a cursor-paginated query from an opaque token returned by the previous page.
    ///
    /// Passing an empty string starts from the first page.
    fn page_token(mut self, token: impl Into<String>) -> Self
    where
        Self: HasQuery + Sized,
    {
        self.mut_query()
            .pagination
            .get_or_insert_default()
            .page_token = Some(token.into());
        self
    }

    /// Cap the total number of rows emitted across all pages of a paginated query.
    fn max_results(mut self, max_results: usize) -> Self
    where
        Self: HasQuery + Sized,
    {
        self.mut_query()
            .pagination
            .get_or_insert_default()
            .max_results = Some(max_results);
        self
    }
}

pub trait HasQuery {
    fn mut_query(&mut self) -> &mut QueryRequest;
}

impl<T: HasQuery> QueryBase for T {
    fn limit(mut self, limit: usize) -> Self {
        let query = self.mut_query();
        query.limit = Some(limit);
        query.explicit_limit = true;
        self
    }

    fn offset(mut self, offset: usize) -> Self {
        let query = self.mut_query();
        query.offset = Some(offset);
        query.explicit_offset = true;
        self
    }

    fn only_if(mut self, filter: impl AsRef<str>) -> Self {
        self.mut_query().add_sql_filter(filter.as_ref());
        self
    }

    fn only_if_expr(mut self, filter: datafusion_expr::Expr) -> Self {
        self.mut_query().add_filter(QueryFilter::Datafusion(filter));
        self
    }

    fn full_text_search(mut self, query: FullTextSearchQuery) -> Self {
        if self.mut_query().limit.is_none() {
            self.mut_query().limit = Some(DEFAULT_TOP_K);
        }
        self.mut_query().full_text_search = Some(query);
        self
    }

    fn select(mut self, select: Select) -> Self {
        self.mut_query().select = select;
        self
    }

    fn fast_search(mut self) -> Self {
        self.mut_query().set_fast_search(true);
        self
    }

    fn postfilter(mut self) -> Self {
        self.mut_query().prepared_subquery = None;
        self.mut_query().prefilter = false;
        self
    }

    fn with_row_id(mut self) -> Self {
        self.mut_query().with_row_id = true;
        self
    }

    fn rerank(mut self, reranker: Arc<dyn Reranker>) -> Self {
        self.mut_query().reranker = Some(reranker);
        self
    }

    fn norm(mut self, norm: NormalizeMethod) -> Self {
        self.mut_query().norm = Some(norm);
        self
    }

    fn order_by(mut self, ordering: Option<Vec<ColumnOrdering>>) -> Self {
        self.mut_query().order_by = ordering;
        self
    }

    fn use_rte(mut self, enable: bool) -> Self {
        self.mut_query().use_rte = Some(enable);
        self
    }
}

/// Options for controlling the execution of a query
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct QueryExecutionOptions {
    /// The maximum number of rows that will be contained in a single
    /// `RecordBatch` delivered by the query.
    ///
    /// Note: This is a maximum only.  The query may return smaller
    /// batches, even in the middle of a query, to avoid forcing
    /// memory copies due to concatenation.
    ///
    /// Note: Slicing an Arrow RecordBatch is a zero-copy operation
    /// and so the performance penalty of reading smaller batches
    /// is typically very small.
    ///
    /// The default value is 1024. Zero leaves the batch size to the engine.
    pub max_batch_length: u32,
    /// Max duration to wait for the query to execute before timing out.
    ///
    /// The timeout also covers reading the results, so a caller that consumes
    /// the stream slowly can exceed it. For a remote table it counts from when
    /// the query is sent, and the server is given the same timeout.
    pub timeout: Option<Duration>,
    /// How distributed worker metrics should be displayed by
    /// [`ExecutableQuery::analyze_plan`].
    ///
    /// This only affects remote distributed query plans. Local query execution
    /// ignores this option.
    pub analyze_plan_distributed_metrics: AnalyzePlanDistributedMetrics,
    /// Maximum number of bytes to buffer from storage before applying I/O
    /// backpressure on local Embedded scans.
    ///
    /// Must be greater than zero when set (`0` is rejected rather than
    /// disabling backpressure). Bounds storage I/O scheduler buffering only,
    /// not total process RSS. Supported only on local Embedded base-table scans.
    pub io_buffer_size: Option<u64>,
    /// Maximum number of batches to decode concurrently on local Embedded scans.
    ///
    /// Must be greater than zero when set. Supported only on local Embedded
    /// base-table scans.
    pub batch_readahead: Option<usize>,
    /// Maximum number of fragments whose storage reads may be scheduled
    /// concurrently on local Embedded scans.
    ///
    /// Must be greater than zero when set. Applies even when `scan_in_order`
    /// is enabled; set to `1` to avoid overlapping fragment I/O. Supported
    /// only on local Embedded base-table scans.
    pub fragment_readahead: Option<usize>,
    /// Approximate target batch size in bytes for local Embedded scans.
    ///
    /// Must be greater than zero when set. This is a **soft target**, not a
    /// hard memory cap: V2.1+ files use schema estimates plus post-decode
    /// feedback, single oversized rows still make forward progress, and legacy
    /// V2.0 files ignore this setting with a warning. When `max_batch_length`
    /// is also positive, both limits apply and whichever is reached first
    /// determines the batch size. Supported only on local Embedded base-table
    /// scans.
    pub batch_size_bytes: Option<u64>,
    // An omitted batch length keeps the server's batch sizes for Enterprise
    // queries. Embedded queries and takes still use the numeric default.
    pub(crate) use_server_batch_length: bool,
}

impl Default for QueryExecutionOptions {
    fn default() -> Self {
        Self {
            max_batch_length: 1024,
            timeout: None,
            analyze_plan_distributed_metrics: AnalyzePlanDistributedMetrics::Aggregate,
            io_buffer_size: None,
            batch_readahead: None,
            fragment_readahead: None,
            batch_size_bytes: None,
            use_server_batch_length: false,
        }
    }
}

impl QueryExecutionOptions {
    /// Preserve the execution path's default when the caller omits a batch length.
    #[doc(hidden)]
    pub fn with_optional_max_batch_length(mut self, max_batch_length: Option<u32>) -> Self {
        self.use_server_batch_length = max_batch_length.is_none();
        self.max_batch_length = max_batch_length.unwrap_or(Self::default().max_batch_length);
        self
    }

    pub(crate) fn has_scan_memory_bounds(&self) -> bool {
        self.io_buffer_size.is_some()
            || self.batch_readahead.is_some()
            || self.fragment_readahead.is_some()
            || self.batch_size_bytes.is_some()
    }

    pub(crate) fn validate_scan_memory_bounds(&self) -> Result<()> {
        if self.io_buffer_size == Some(0) {
            return Err(Error::InvalidInput {
                message: "io_buffer_size must be greater than 0".to_string(),
            });
        }
        if self.batch_readahead == Some(0) {
            return Err(Error::InvalidInput {
                message: "batch_readahead must be greater than 0".to_string(),
            });
        }
        if self.fragment_readahead == Some(0) {
            return Err(Error::InvalidInput {
                message: "fragment_readahead must be greater than 0".to_string(),
            });
        }
        if self.batch_size_bytes == Some(0) {
            return Err(Error::InvalidInput {
                message: "batch_size_bytes must be greater than 0".to_string(),
            });
        }
        Ok(())
    }

    pub(crate) fn reject_scan_memory_bounds_for(&self, context: &str) -> Result<()> {
        self.validate_scan_memory_bounds()?;
        if self.has_scan_memory_bounds() {
            return Err(Error::NotSupported {
                message: format!(
                    "scan memory options (io_buffer_size, batch_readahead, fragment_readahead, batch_size_bytes) are not supported for {context}"
                ),
            });
        }
        Ok(())
    }

    pub(crate) fn copy_scan_memory_bounds_from(&mut self, other: &Self) {
        self.io_buffer_size = other.io_buffer_size;
        self.batch_readahead = other.batch_readahead;
        self.fragment_readahead = other.fragment_readahead;
        self.batch_size_bytes = other.batch_size_bytes;
    }

    fn without_output_batch_length_limit(&self) -> Self {
        let mut options = self.clone();
        options.max_batch_length = 0;
        options
    }
}

/// How distributed worker metrics are displayed in analyzed query plans.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AnalyzePlanDistributedMetrics {
    /// Preserve the legacy output: aggregate worker metrics into one synthetic tree.
    #[default]
    Aggregate,
    /// Render one raw worker-side tree per distributed worker.
    PerWorker,
    /// Render the aggregate tree followed by the raw per-worker trees.
    Full,
}

impl AnalyzePlanDistributedMetrics {
    #[cfg(feature = "remote")]
    pub(crate) fn as_query_param(self) -> &'static str {
        match self {
            Self::Aggregate => "aggregate",
            Self::PerWorker => "per_worker",
            Self::Full => "full",
        }
    }
}

/// A trait for a query object that can be executed to get results
///
/// There are various kinds of queries but they all return results
/// in the same way.
pub trait ExecutableQuery {
    /// Return the Datafusion [ExecutionPlan].
    ///
    /// The caller can further optimize the plan or execute it.
    ///
    fn create_plan(
        &self,
        options: QueryExecutionOptions,
    ) -> impl Future<Output = Result<Arc<dyn ExecutionPlan>>> + Send;

    /// Execute the query with default options and return results.
    ///
    /// Embedded queries and takes use the default maximum batch length.
    /// To cap batches from an Enterprise query response, pass a positive
    /// `max_batch_length` to [`ExecutableQuery::execute_with_options`].
    fn execute(&self) -> impl Future<Output = Result<SendableRecordBatchStream>> + Send {
        self.execute_with_options(
            QueryExecutionOptions::default().with_optional_max_batch_length(None),
        )
    }

    /// Execute the query and return results
    ///
    /// The query results are returned as a [`SendableRecordBatchStream`].  This is
    /// an Stream of Arrow [`arrow_array::RecordBatch`] (and you can also independently
    /// access the [`arrow_schema::Schema`] without polling the stream).
    ///
    /// Note: The size of the returned batches is not deterministic. Row order
    /// depends on the query shape: an ordinary unfiltered base-only scan of a
    /// fixed table version in Embedded returns manifest order unless
    /// [`Query::scan_in_order`] is set to `false` or a nonempty
    /// [`QueryBase::order_by`] adds a sort. RTE
    /// tables scan the LSM by default; use `use_rte(false)` for the base-only
    /// guarantee. Ranked searches return rank order, while Enterprise and
    /// namespace-pushed scans have no order guarantee.
    ///
    /// LanceDb will use many threads to calculate results and, when
    /// the result set is large, multiple batches will be processed at one time.
    /// This readahead is limited however and backpressure will be applied if this
    /// stream is consumed slowly (this constrains the maximum memory used by a
    /// single query.
    ///
    /// A remote table decodes batches as they arrive when the server streams
    /// query results. If the response stops partway, the stream ends with
    /// `Error::ResponseInterrupted`. The batches already returned are valid but
    /// incomplete, and the query is not retried.
    ///
    /// For simpler access or row-based access we recommend creating extension traits
    /// to convert Arrow data into your internal data model.
    fn execute_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> impl Future<Output = Result<SendableRecordBatchStream>> + Send;

    /// Open a streaming result and publish the requested metadata at successful EOF.
    ///
    /// Exact and bounded counts refer to visible matching rows before pagination.
    /// Unsupported queries fail at execution creation. The default implementation
    /// supports an empty request by executing the ordinary query once.
    ///
    /// ```
    /// # use lancedb::query::{ExecutableQuery, MetadataRequest, TrackTotalHits};
    /// # async fn example(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let fields = MetadataRequest::new().track_total_hits(TrackTotalHits::Exact);
    /// let result = table.query().execute_with_metadata(Default::default(), fields).await?;
    /// let total = result.finish().await?.total_hits.unwrap();
    /// # Ok(())
    /// # }
    /// ```
    fn execute_with_metadata(
        &self,
        options: QueryExecutionOptions,
        fields: MetadataRequest,
    ) -> impl Future<Output = Result<QueryResult>> + Send {
        let stream =
            (fields.total_hits == TrackTotalHits::Off).then(|| self.execute_with_options(options));
        async move {
            let stream = stream
                .ok_or_else(|| {
                    Error::metadata_unsupported("this query does not support total_hits")
                })?
                .await?;
            Ok(QueryResult::from_batches(stream))
        }
    }

    /// Execute one page of a cursor-paginated query with default execution options.
    ///
    /// Requires [`QueryBase::paginate`] to be configured on the query.
    fn execute_page(&self) -> impl Future<Output = Result<QueryPage>> + Send {
        self.execute_page_with_options(
            QueryExecutionOptions::default().with_optional_max_batch_length(None),
        )
    }

    /// Execute one page of a cursor-paginated query with explicit execution options.
    ///
    /// Requires [`QueryBase::paginate`] to be configured on the query.
    fn execute_page_with_options(
        &self,
        _options: QueryExecutionOptions,
    ) -> impl Future<Output = Result<QueryPage>> + Send {
        std::future::ready(Err(Error::pagination_unsupported(
            "this query implementation does not support cursor pagination",
        )))
    }

    /// Explain the plan for a query
    ///
    /// This will create a string representation of the plan that will be used to
    /// execute the query.  This will not execute the query.
    ///
    /// This function can be used to get an understanding of what work will be done by the query
    /// and is useful for debugging query performance.
    ///
    /// A hybrid query runs a vector search and a full-text search, so it returns
    /// the plan of each, under `Vector Search Plan:` and `FTS Search Plan:`. The
    /// results are then combined and reranked outside of these plans.
    fn explain_plan(&self, verbose: bool) -> impl Future<Output = Result<String>> + Send;

    /// Explain the plan for a query using the given execution options.
    ///
    /// Validates execution options (including local scan memory bounds) and
    /// builds the plan with them.
    fn explain_plan_with_options(
        &self,
        verbose: bool,
        options: QueryExecutionOptions,
    ) -> impl Future<Output = Result<String>> + Send {
        let valid = options.validate_scan_memory_bounds();
        let fut = valid.is_ok().then(|| self.explain_plan(verbose));
        async move {
            valid?;
            fut.expect("validated ok above").await
        }
    }

    /// Execute the query and display the runtime metrics
    ///
    /// This shows the same plan as [`ExecutableQuery::explain_plan`] but includes runtime metrics.
    ///
    /// This function will actually execute the query in order to get the runtime metrics.
    /// For a hybrid query it executes both searches but not the reranker.
    ///
    /// A hybrid query on a branch or checked-out version returns an error if the
    /// table pushes queries to a namespace, which has no operation for analysis.
    fn analyze_plan(&self) -> impl Future<Output = Result<String>> + Send {
        self.analyze_plan_with_options(QueryExecutionOptions::default())
    }

    /// Execute the query and display the runtime metrics
    ///
    /// This is the same as [`ExecutableQuery::analyze_plan`] but allows for specifying the execution options.
    fn analyze_plan_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> impl Future<Output = Result<String>> + Send;

    /// Return the output schema for data returned by the query without actually executing the query
    ///
    /// This can be useful when the selection for a query is built dynamically as it is not always
    /// obvious what the output schema will be.
    fn output_schema(&self) -> impl Future<Output = Result<SchemaRef>> + Send {
        self.output_schema_with_options(QueryExecutionOptions::default())
    }

    #[doc(hidden)]
    fn output_schema_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> impl Future<Output = Result<SchemaRef>> + Send {
        self.create_plan(options)
            .and_then(|plan| std::future::ready(Ok(result_schema(plan.schema()))))
    }
}

/// The schema of the batches returned by a plan with the given schema.
///
/// A plan reads JSON columns as they are stored (`lance.json`), but query results
/// contain them as text (`arrow.json`).
fn result_schema(schema: SchemaRef) -> SchemaRef {
    if !schema.fields().iter().any(|field| has_json_fields(field)) {
        return schema;
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| lance_json_to_arrow_json(field))
        .collect::<Vec<_>>();
    Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ))
}

/// A query filter that can be applied to a query
#[derive(Clone, Debug)]
pub enum QueryFilter {
    /// The filter is an SQL string
    Sql(String),
    /// The filter is a Substrait ExtendedExpression message with a single expression
    Substrait(Arc<[u8]>),
    /// The filter is a Datafusion expression
    Datafusion(Expr),
}

fn wrap_sql_operand(sql: &str) -> String {
    if sql
        .rsplit('\n')
        .next()
        .is_some_and(|line| line.contains("--"))
    {
        format!("({sql}\n)")
    } else {
        format!("({sql})")
    }
}

/// Combine two filters with a logical AND.
///
/// This is used when a query receives more than one filter (for example when
/// `where`/`only_if` is called multiple times) so the filters are composed
/// with AND rather than the later filter silently replacing the earlier one.
///
/// SQL string and expression filters are combined within their own
/// representation. When the two representations are mixed, the expression is
/// lowered to SQL (via [`crate::expr::expr_to_sql_string`]) and the filters are
/// combined as SQL strings. Substrait filters cannot be combined and return an
/// error.
fn and_filters(existing: QueryFilter, new: QueryFilter) -> Result<QueryFilter> {
    match (existing, new) {
        (QueryFilter::Sql(lhs), QueryFilter::Sql(rhs)) => Ok(QueryFilter::Sql(format!(
            "{} AND {}",
            wrap_sql_operand(&lhs),
            wrap_sql_operand(&rhs)
        ))),
        (QueryFilter::Datafusion(lhs), QueryFilter::Datafusion(rhs)) => {
            Ok(QueryFilter::Datafusion(lhs.and(rhs)))
        }
        (QueryFilter::Sql(lhs), QueryFilter::Datafusion(rhs)) => {
            let rhs = crate::expr::expr_to_sql_string(&rhs)?;
            Ok(QueryFilter::Sql(format!(
                "{} AND {}",
                wrap_sql_operand(&lhs),
                wrap_sql_operand(&rhs)
            )))
        }
        (QueryFilter::Datafusion(lhs), QueryFilter::Sql(rhs)) => {
            let lhs = crate::expr::expr_to_sql_string(&lhs)?;
            Ok(QueryFilter::Sql(format!(
                "{} AND {}",
                wrap_sql_operand(&lhs),
                wrap_sql_operand(&rhs)
            )))
        }
        _ => Err(Error::InvalidInput {
            message: "cannot combine a Substrait filter with another filter".to_string(),
        }),
    }
}

/// A basic query into a table without any kind of search
///
/// This will result in a (potentially filtered) scan if executed
#[derive(Debug, Clone)]
pub struct QueryRequest {
    /// limit the number of rows to return.
    pub limit: Option<usize>,

    /// Offset of the query.
    pub offset: Option<usize>,

    /// Dataset offsets whose occurrence multiplicity must be restored after
    /// executing the physical lookup represented by this request.
    ///
    /// This is client-side execution metadata used when a [`TakeQuery`] is
    /// converted into a request. It is not sent to remote services.
    #[doc(hidden)]
    pub take_offsets: Option<Vec<u64>>,

    /// Row IDs whose requested order and multiplicity are restored after lookup.
    /// This is client-side metadata, not part of the remote query protocol.
    #[doc(hidden)]
    pub take_row_ids: Option<Vec<u64>>,

    /// Restore `take_offsets` occurrences in the exact requested input order.
    ///
    /// This is client-side execution metadata and is not sent to remote
    /// services. It cannot be combined with an explicit `order_by`.
    #[doc(hidden)]
    pub preserve_order: bool,

    /// Apply filter to the returned rows.
    pub filter: Option<QueryFilter>,

    /// Tracks the SQL string most recently canonicalized by [`Self::add_sql_filter`],
    /// [`Self::add_filter`], or [`crate::table::AnyQuery::canonicalize_in_place`].
    /// Because `filter` is public, dispatch checks exact string equality against
    /// this value so direct construction or in-place mutation of `filter` can never
    /// bypass canonicalization, while cloning `QueryRequest` only bumps an `Arc`
    /// refcount.
    pub(crate) canonicalized_sql: Option<Arc<str>>,

    /// An error recorded while combining repeated filters that could not be
    /// composed (see [`QueryRequest::add_filter`]). It is surfaced when the
    /// query is executed via [`QueryRequest::check_filter`]. We defer the error
    /// because the builder methods that set filters return `Self` rather than a
    /// `Result`.
    pub(crate) filter_error: Option<String>,

    /// Resolves tables referenced by Embedded SQL query filters.
    pub(crate) database: Option<QueryDatabase>,

    /// Per-execution eligibility plan and snapshot shared by the two hybrid legs.
    pub(crate) prepared_subquery: Option<Arc<crate::table::query::PreparedSubquery>>,

    /// Perform a full text search on the table.
    pub full_text_search: Option<FullTextSearchQuery>,

    /// Select column projection.
    pub select: Select,

    /// If set to true, the query is executed only on the indexed data,
    /// and yields faster results.
    ///
    /// By default, this is false.
    pub fast_search: bool,

    // A public fast_search value of false also represents the legacy default.
    // Track when the caller explicitly wants to override an Enterprise default.
    pub(crate) fast_search_explicitly_disabled: bool,

    /// If set to true, the query will return the `_rowid` meta column.
    ///
    /// By default, this is false.
    pub with_row_id: bool,

    pub(crate) with_row_address: bool,

    /// If set to false, the filter will be applied after the vector search.
    pub prefilter: bool,

    /// Implementation of reranker that can be used to reorder or combine query
    /// results, especially if using hybrid search
    pub reranker: Option<Arc<dyn Reranker>>,

    /// Configure how query results are normalized when doing hybrid search
    pub norm: Option<NormalizeMethod>,

    /// If set to true, disables automatic projection of scoring columns (_score, _distance).
    /// When disabled, these columns are only included if explicitly requested in the projection.
    ///
    /// By default, this is false (scoring columns are auto-projected for backward compatibility).
    pub disable_scoring_autoprojection: bool,

    /// Sort the results by the specified column(s).
    ///
    /// This allows ordering query results by one or more columns in either ascending or descending order.
    pub order_by: Option<Vec<ColumnOrdering>>,

    /// Require rank order when delivering search results. Defaults to true.
    pub ordered_results: bool,

    /// Require (`Some(true)`), allow (`Some(false)`), or leave unchanged (`None`)
    /// the scan order. See [`Query::scan_in_order`] for the contract and its
    /// boundaries.
    pub scan_in_order: Option<bool>,

    /// Allow (`Some(true)`), forbid (`Some(false)`), or leave to the
    /// planner (`None`, the default) the use of scalar indexes when
    /// evaluating the filter. See [`QueryBase::use_scalar_index`].
    pub use_scalar_index: Option<bool>,

    /// Names of scalar indexes the filter is evaluated without. Empty (the
    /// default) uses every eligible index. See
    /// [`QueryBase::ignored_scalar_indices`].
    pub ignored_scalar_indices: Vec<String>,

    /// Controls RTE read routing. When unset (the default), a query against a
    /// table that carries an RTE write spec (see
    /// [`crate::Table::enable_rte`]) is routed through the LSM scanner so
    /// it also sees data written via the `merge_insert` LSM path that has not yet
    /// been compacted into the base table — the active and frozen in-memory
    /// memtables and the SSTables, deduplicated by primary key
    /// against the base table (newest generation wins); a table without a spec
    /// reads the base table.
    ///
    /// - `Some(true)` forces RTE routing and errors if the table has no RTE
    ///   write spec.
    /// - `Some(false)` reads only the base table, bypassing the RTE.
    pub use_rte: Option<bool>,

    /// Cursor pagination settings configured via [`QueryBase::paginate`],
    /// [`QueryBase::page_token`], and [`QueryBase::max_results`].
    pub(crate) pagination: Option<PaginationRequest>,

    /// Whether [`QueryBase::limit`] was explicitly called by the caller (distinct
    /// from implicit `DEFAULT_TOP_K` set by `full_text_search()` / `nearest_to()`).
    pub(crate) explicit_limit: bool,

    /// Whether [`QueryBase::offset`] was explicitly called by the caller.
    pub(crate) explicit_offset: bool,

    /// Internal guard set when a sibling hybrid leg requires local execution so
    /// both legs read from the same Embedded snapshot.
    pub(crate) disable_namespace_pushdown: bool,
}

#[derive(Clone)]
pub(crate) struct QueryDatabase(pub(crate) Arc<dyn Database>);

impl fmt::Debug for QueryDatabase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Connection options may contain credentials.
        f.debug_struct("QueryDatabase").finish_non_exhaustive()
    }
}

impl Default for QueryRequest {
    fn default() -> Self {
        Self {
            limit: None,
            offset: None,
            take_offsets: None,
            take_row_ids: None,
            preserve_order: false,
            filter: None,
            canonicalized_sql: None,
            filter_error: None,
            database: None,
            prepared_subquery: None,
            full_text_search: None,
            select: Select::All,
            fast_search: false,
            fast_search_explicitly_disabled: false,
            with_row_id: false,
            with_row_address: false,
            prefilter: true,
            reranker: None,
            norm: None,
            disable_scoring_autoprojection: false,
            order_by: None,
            ordered_results: true,
            scan_in_order: None,
            use_scalar_index: None,
            ignored_scalar_indices: Vec::new(),
            use_rte: None,
            pagination: None,
            explicit_limit: false,
            explicit_offset: false,
            disable_namespace_pushdown: false,
        }
    }
}

fn is_row_id_sql_identity(sql: &str) -> bool {
    let trimmed = sql.trim();
    trimmed == ROW_ID
        || trimmed
            .strip_prefix('`')
            .and_then(|s| s.strip_suffix('`'))
            .is_some_and(|s| s == ROW_ID)
        || trimmed
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .is_some_and(|s| s == ROW_ID)
}

fn is_row_id_expr_identity(expr: &datafusion_expr::Expr) -> bool {
    matches!(
        expr,
        datafusion_expr::Expr::Column(column)
            if column.relation.is_none() && column.name == ROW_ID
    )
}

fn alias_non_identity_row_id_projection(
    select: &mut Select,
    reserved: &[String],
) -> Option<String> {
    let has_non_identity_alias = match select {
        Select::Dynamic(pairs) => pairs
            .iter()
            .any(|(name, sql)| name == ROW_ID && !is_row_id_sql_identity(sql)),
        Select::Expr(pairs) => pairs
            .iter()
            .any(|(name, expr)| name == ROW_ID && !is_row_id_expr_identity(expr)),
        Select::All | Select::Columns(_) => false,
    };
    if !has_non_identity_alias {
        return None;
    }
    let existing_names: Vec<&str> = match select {
        Select::Dynamic(pairs) => pairs.iter().map(|(name, _)| name.as_str()).collect(),
        Select::Expr(pairs) => pairs.iter().map(|(name, _)| name.as_str()).collect(),
        Select::All | Select::Columns(_) => unreachable!(),
    };
    let mut alias = "__lancedb_hybrid_row_id".to_string();
    while existing_names.iter().any(|name| *name == alias)
        || reserved.iter().any(|name| name == &alias)
    {
        alias.push('_');
    }
    match select {
        Select::Dynamic(pairs) => {
            for (name, sql) in pairs.iter_mut() {
                if name == ROW_ID && !is_row_id_sql_identity(sql) {
                    *name = alias.clone();
                }
            }
        }
        Select::Expr(pairs) => {
            for (name, expr) in pairs.iter_mut() {
                if name == ROW_ID && !is_row_id_expr_identity(expr) {
                    *name = alias.clone();
                }
            }
        }
        Select::All | Select::Columns(_) => unreachable!(),
    }
    Some(alias)
}

fn rename_batch_column(batch: RecordBatch, from: &str, to: &str) -> Result<RecordBatch> {
    let schema = batch.schema();
    let fields: Vec<Arc<arrow_schema::Field>> = schema
        .fields()
        .iter()
        .map(|field| {
            if field.name() == from {
                Arc::new(field.as_ref().clone().with_name(to))
            } else {
                field.clone()
            }
        })
        .collect();
    let new_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ));
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        new_schema,
        batch.columns().to_vec(),
        &options,
    )?)
}

impl QueryRequest {
    /// Set the fast-search option for SDK bindings.
    #[doc(hidden)]
    pub fn set_fast_search(&mut self, enabled: bool) {
        self.fast_search = enabled;
        self.fast_search_explicitly_disabled = !enabled;
    }

    /// Get the explicit fast-search option for SDK bindings and REST requests.
    #[doc(hidden)]
    pub fn fast_search_override(&self) -> Option<bool> {
        if self.fast_search {
            Some(true)
        } else {
            self.fast_search_explicitly_disabled.then_some(false)
        }
    }

    pub(crate) fn has_take(&self) -> bool {
        self.take_offsets.is_some() || self.take_row_ids.is_some()
    }

    /// Returns whether the caller requested the system `_rowid` column, either
    /// via [`QueryBase::with_row_id`] or by selecting `_rowid` directly in
    /// [`Select`]. Non-identity expressions aliased to `_rowid` (such as
    /// `Select::expr_projection(&[(ROW_ID, lit(0_u64))])`) are not treated as
    /// requests for the system `_rowid` column.
    pub(crate) fn requests_row_id(&self) -> bool {
        self.with_row_id
            || match &self.select {
                Select::All => false,
                Select::Columns(cols) => cols.iter().any(|c| c == ROW_ID),
                Select::Dynamic(pairs) => pairs
                    .iter()
                    .any(|(name, sql)| name == ROW_ID && is_row_id_sql_identity(sql)),
                Select::Expr(pairs) => pairs
                    .iter()
                    .any(|(name, expr)| name == ROW_ID && is_row_id_expr_identity(expr)),
            }
    }

    /// Clear any configured page token while preserving `page_size` and `max_results`.
    #[doc(hidden)]
    pub fn clear_page_token(&mut self) {
        if let Some(pagination) = &mut self.pagination {
            pagination.page_token = None;
            if pagination.page_size.is_none() && pagination.max_results.is_none() {
                self.pagination = None;
            }
        }
    }

    /// Clear all cursor pagination settings (`paginate`, `page_token`, and
    /// `max_results`) for SDK bindings.
    #[doc(hidden)]
    pub fn clear_pagination(&mut self) {
        self.pagination = None;
    }

    /// Whether any cursor pagination parameter (`paginate`, `page_token`, or
    /// `max_results`) is configured on this request.
    #[doc(hidden)]
    pub fn has_pagination(&self) -> bool {
        self.pagination.is_some()
    }

    /// Cursor pagination settings for language binding serialization.
    #[doc(hidden)]
    pub fn pagination_params(&self) -> (Option<usize>, Option<String>, Option<usize>) {
        match &self.pagination {
            Some(pagination) => (
                pagination.page_size,
                pagination.page_token.clone(),
                pagination.max_results,
            ),
            None => (None, None, None),
        }
    }

    pub(crate) fn add_sql_filter(&mut self, filter: &str) {
        self.prepared_subquery = None;
        let canonical = match crate::expr::canonicalize_sql_predicate(filter) {
            Ok(filter) => filter,
            Err(err) => {
                self.canonicalized_sql = None;
                self.filter_error = Some(err.to_string());
                return;
            }
        };
        self.combine_canonical_filter(QueryFilter::Sql(canonical));
    }

    /// Add a filter, combining it with any existing filter using a logical AND.
    ///
    /// If the new filter cannot be combined with the existing one (because they
    /// use different representations) the error is recorded and surfaced later
    /// by [`Self::check_filter`].
    pub(crate) fn add_filter(&mut self, new: QueryFilter) {
        match new {
            QueryFilter::Sql(filter) => self.add_sql_filter(&filter),
            other => {
                self.prepared_subquery = None;
                self.combine_canonical_filter(other);
            }
        }
    }

    fn combine_canonical_filter(&mut self, new: QueryFilter) {
        let existing_is_canonical_sql = matches!(
            &self.filter,
            Some(QueryFilter::Sql(sql))
                if self.canonicalized_sql.as_deref() == Some(sql.as_str())
        );
        self.canonicalized_sql = None;

        let existing = self.filter.take();
        // In PredicateDialect (GenericDialect), `--` is the only single-line
        // comment delimiter that could swallow the surrounding `)` in
        // `({lhs}) AND ({rhs})` and alter tokenization of a subsequent clause.
        // When neither side contains `--` and both sides are already canonical
        // SQL, the parenthesized conjunction is guaranteed canonical as-is.
        let can_mark_canonical = match (&existing, &new) {
            (None, QueryFilter::Sql(_)) => true,
            (Some(QueryFilter::Sql(lhs)), QueryFilter::Sql(rhs)) => {
                existing_is_canonical_sql && !lhs.contains("--") && !rhs.contains("--")
            }
            _ => false,
        };

        self.filter = Some(match existing {
            None => new,
            Some(existing) => match and_filters(existing, new) {
                Ok(combined) => combined,
                Err(err) => {
                    // The filters were consumed while attempting to combine
                    // them; the recorded error is surfaced by `check_filter`
                    // before the query executes.
                    self.filter_error = Some(err.to_string());
                    return;
                }
            },
        });

        if can_mark_canonical && let Some(QueryFilter::Sql(sql)) = &self.filter {
            self.canonicalized_sql = Some(Arc::from(sql.as_str()));
        }
    }

    /// Return an error if combining filters failed (see [`Self::add_filter`]).
    ///
    /// This must be called by every backend before executing a query.
    pub(crate) fn check_filter(&self) -> Result<()> {
        if let Some(message) = &self.filter_error {
            return Err(Error::InvalidInput {
                message: message.clone(),
            });
        }
        Ok(())
    }
}

/// A builder for LanceDB queries.
///
/// See [`crate::Table::query`] for more details on queries
///
/// See [`QueryBase`] for methods that can be used to parameterize
/// the query.
///
/// See [`ExecutableQuery`] for methods that can be used to execute
/// the query and retrieve results.
///
/// This query object can be reused to issue the same query multiple
/// times.
#[derive(Debug, Clone)]
pub struct Query {
    parent: Arc<dyn BaseTable>,
    request: QueryRequest,
}

impl Query {
    /// Pin this query's namespace requests to `version` on the handle's
    /// current branch, so separately executed hybrid legs read one
    /// snapshot server-side.
    #[doc(hidden)]
    pub async fn pin_namespace_version(&mut self, version: u64) -> Result<()> {
        if let Some(table) = self.parent.as_native() {
            let pinned = crate::table::query::pinned_namespace_table(table, version).await?;
            self.parent = Arc::new(pinned);
        }
        Ok(())
    }

    /// Pin this query's namespace requests to `version` on `branch`,
    /// binding the leg to an independent snapshot handle so a checkout
    /// of the caller's handle cannot retarget it. Used when a binding
    /// captured the hybrid snapshot (branch, version, incarnation)
    /// before executing the legs separately.
    #[doc(hidden)]
    pub async fn pin_namespace_snapshot(
        &mut self,
        branch: Option<String>,
        version: u64,
    ) -> Result<()> {
        if let Some(table) = self.parent.as_native() {
            let pinned =
                crate::table::query::pinned_namespace_table_on_branch(table, branch, version)
                    .await?;
            self.parent = Arc::new(pinned);
        }
        Ok(())
    }
    /// Bind this request to an independent snapshot of the same table.
    #[doc(hidden)]
    pub fn with_query_snapshot(mut self, snapshot: &crate::Table) -> Self {
        self.parent = snapshot.base_table().clone();
        self
    }

    pub(crate) fn new(parent: Arc<dyn BaseTable>) -> Self {
        Self {
            parent,
            request: QueryRequest::default(),
        }
    }

    pub(crate) fn with_database(mut self, database: Option<Arc<dyn Database>>) -> Self {
        self.request.database = database.map(QueryDatabase);
        self
    }

    /// Helper method to convert the query to a VectorQuery with a `query_vector`
    /// of None.  This retrofits to some existing inner paths that work with a
    /// single query object for both vector and plain queries.
    pub(crate) fn into_vector(self) -> VectorQuery {
        VectorQuery::new(self)
    }

    /// Require the results to follow storage order instead of allowing an
    /// unordered scan.
    ///
    /// An unfiltered plain base-only scan of an Embedded table, pinned to one
    /// dataset version, returns rows in that version's manifest order:
    /// fragments in manifest order, then rows in fragment order. Ordinary
    /// unfiltered base-only scans already use Lance's ordered scan by default,
    /// so leaving this unset preserves that behavior. RTE tables scan the LSM
    /// by default and do not provide this guarantee unless `use_rte(false)`
    /// selects the base table. Use `true` when a caller assigns meaning to row
    /// positions and must fail instead of silently receiving a different order.
    ///
    /// Explicit `true` also disables scalar-index filter planning. Legacy
    /// scalar-index plans can materialize index rows in a different sequence,
    /// so filters are evaluated over the manifest-ordered scan instead. Default
    /// filtered scans can still use those plans and may not preserve manifest
    /// order. The filter result is unchanged, but the scan can read more data.
    ///
    /// Leaving this unset preserves the backend default. In particular, a
    /// namespace-backed native table configured for `QueryTable` pushdown may
    /// not preserve order because the request has no order field; request
    /// `true` to execute against Embedded storage.
    ///
    /// The order is fixed only for the dataset version being scanned.
    /// Compaction, updates, or opening a newer version can change it, so pin a
    /// version when positions must remain stable across executions. A latest
    /// handle can also observe a different version between two executions.
    ///
    /// - `true` requires manifest order without adding a sort. A nonempty
    ///   [`QueryBase::order_by`], take query, vector, full-text, hybrid, or
    ///   reranked query conflicts with storage order and fails with
    ///   [`Error::InvalidInput`].
    ///   Enterprise tables and RTE/LSM reads fail with [`Error::NotSupported`]
    ///   because they cannot uphold the requirement; set `use_rte(false)` to
    ///   read the RTE base table in storage order. Namespace-backed native
    ///   tables execute against Embedded storage instead of using `QueryTable`
    ///   pushdown, which has no order field, and fail if that storage cannot be
    ///   read.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use lancedb::query::ExecutableQuery;
    /// # async fn example(table: &lancedb::Table) -> lancedb::Result<()> {
    /// let rows = table.query().scan_in_order(true).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    /// - `false` allows the backend to scan without preserving order. An
    ///   explicit nonempty `order_by` still applies its sort.
    ///
    /// A nonempty `order_by` replaces manifest order with a global sort. Vector
    /// and full-text searches return ranked results regardless of this option.
    pub fn scan_in_order(mut self, ordered: bool) -> Self {
        self.request.scan_in_order = Some(ordered);
        self
    }

    /// Include the physical row address in Embedded base-table scans.
    #[doc(hidden)]
    pub fn with_row_address(mut self, enabled: bool) -> Self {
        self.request.with_row_address = enabled;
        self
    }

    /// Find the nearest vectors to the given query vector.
    ///
    /// This converts the query from a plain query to a vector query.
    ///
    /// This method will attempt to convert the input to the query vector
    /// expected by the embedding model.  If the input cannot be converted
    /// then an error will be returned.
    ///
    /// By default, there is no embedding model, and the input should be
    /// vector/slice of floats.
    /// NaN and infinite components are rejected with [`Error::InvalidInput`]
    /// after conversion to Float32, in both LanceDB Embedded and LanceDB Enterprise.
    ///
    /// If there is only one vector column (a column whose data type is a
    /// fixed size list of floats) then the column does not need to be specified.
    /// If there is more than one vector column you must use [`Query::column`]
    /// to specify which column you would like to compare with.
    ///
    /// A fixed size list of int8 is a vector column too. In LanceDB Embedded, if a
    /// float or uint8 vector column also matches the dimension of the query, that
    /// column is searched unless [`Query::column`] names the int8 one. Every component
    /// of a query against an int8 column must be a whole number from -128 to 127, or
    /// the query fails with [`Error::InvalidInput`] when it runs. Int8 columns do not
    /// support vector indexes, so these queries always use a flat search.
    ///
    /// If no index has been created on the vector column then a vector query
    /// will perform a distance comparison between the query vector and every
    /// vector in the database and then sort the results.  This is sometimes
    /// called a "flat search"
    ///
    /// For small databases, with a few hundred thousand vectors or less, this can
    /// be reasonably fast.  In larger databases you should create a vector index
    /// on the column.  If there is a vector index then an "approximate" nearest
    /// neighbor search (frequently called an ANN search) will be performed.  This
    /// search is much faster, but the results will be approximate.
    ///
    /// The query can be further parameterized using the returned builder.  There
    /// are various search parameters that will let you fine tune your recall
    /// accuracy vs search latency.
    ///
    /// # Arguments
    ///
    /// * `vector` - The vector that will be used for search.
    pub fn nearest_to(self, vector: impl IntoQueryVector) -> Result<VectorQuery> {
        let mut vector_query = self.into_vector();
        vector_query.request.add_query_vector(vector)?;

        if vector_query.request.base.limit.is_none() {
            vector_query.request.base.limit = Some(DEFAULT_TOP_K);
        }

        Ok(vector_query)
    }

    pub fn into_request(self) -> QueryRequest {
        self.request
    }

    pub fn current_request(&self) -> &QueryRequest {
        &self.request
    }

    #[doc(hidden)]
    pub fn disable_namespace_pushdown(mut self) -> Self {
        self.request.disable_namespace_pushdown = true;
        self
    }

    #[doc(hidden)]
    pub fn requires_local_namespace_execution(&self) -> bool {
        crate::table::query::requires_local_namespace_execution(&AnyQuery::Query(
            self.request.clone(),
        ))
    }

    fn single_search_rerank(&self) -> Option<SingleSearchRerank<'_>> {
        Some(SingleSearchRerank {
            reranker: self.request.reranker.as_deref()?,
            search: SingleSearch::FullText(self.request.full_text_search.as_ref()?),
            limit: self.request.limit,
            offset: self.request.offset,
        })
    }

    fn candidate_request(&self) -> AnyQuery {
        let mut request = self.request.clone();
        if self.single_search_rerank().is_some() {
            prepare_single_search_rerank_candidates(&mut request, None, true);
        }
        AnyQuery::Query(request)
    }

    async fn inner_execute_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        Ok(self
            .parent
            .query(&self.candidate_request(), options)
            .await?
            .into())
    }
}

impl HasQuery for Query {
    fn mut_query(&mut self) -> &mut QueryRequest {
        &mut self.request
    }
}

impl ExecutableQuery for Query {
    async fn create_plan(&self, options: QueryExecutionOptions) -> Result<Arc<dyn ExecutionPlan>> {
        self.parent
            .create_plan(&self.candidate_request(), options)
            .await
    }

    async fn execute_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        if self.request.pagination.is_some() {
            return Err(Error::InvalidInput {
                message: "paginated queries require execute_page() or execute_with_metadata() to receive next_page_token".to_string(),
            });
        }
        if let Some(rerank) = self.single_search_rerank() {
            let candidates =
                self.inner_execute_with_options(options.without_output_batch_length_limit());
            return rerank.execute(candidates, options).await;
        }
        self.inner_execute_with_options(options).await
    }

    async fn output_schema(&self) -> Result<SchemaRef> {
        self.output_schema_with_options(QueryExecutionOptions::default())
            .await
    }

    async fn output_schema_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SchemaRef> {
        let input = result_schema(if self.request.pagination.is_some() {
            self.parent
                .paginated_output_schema(&AnyQuery::Query(self.request.clone()), options)
                .await?
        } else {
            self.create_plan(options).await?.schema()
        });
        match self.single_search_rerank() {
            Some(rerank) => rerank.output_schema(&input).await,
            None => Ok(input),
        }
    }

    async fn execute_with_metadata(
        &self,
        options: QueryExecutionOptions,
        fields: MetadataRequest,
    ) -> Result<QueryResult> {
        options.validate_scan_memory_bounds()?;
        if self.request.pagination.is_none() && fields.total_hits == TrackTotalHits::Off {
            return Ok(QueryResult::from_batches(
                self.execute_with_options(options).await?,
            ));
        }
        self.parent
            .query_with_metadata(&AnyQuery::Query(self.request.clone()), options, fields)
            .await
    }

    async fn execute_page_with_options(&self, options: QueryExecutionOptions) -> Result<QueryPage> {
        if self.request.pagination.is_none() {
            return Err(Error::InvalidInput {
                message: "execute_page() requires paginate(page_size) to be configured".to_string(),
            });
        }
        let result = self
            .execute_with_metadata(options, MetadataRequest::new())
            .await?;
        collect_query_page(result).await
    }

    async fn explain_plan(&self, verbose: bool) -> Result<String> {
        let query = AnyQuery::Query(self.request.clone());
        self.parent.explain_plan(&query, verbose).await
    }

    async fn explain_plan_with_options(
        &self,
        verbose: bool,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        let query = AnyQuery::Query(self.request.clone());
        self.parent
            .explain_plan_with_options(&query, verbose, options)
            .await
    }

    async fn analyze_plan_with_options(&self, options: QueryExecutionOptions) -> Result<String> {
        let query = AnyQuery::Query(self.request.clone());
        self.parent.analyze_plan(&query, options).await
    }
}

/// A request for a nearest-neighbors search into a table
#[derive(Debug, Clone)]
pub struct VectorQueryRequest {
    /// The base query
    pub base: QueryRequest,
    /// The column to run the search on
    ///
    /// If None, then the table will need to auto-detect which column to use
    pub column: Option<String>,
    /// The vector(s) to search for
    pub query_vector: Vec<Arc<dyn Array>>,
    /// The legacy number of partitions to search.
    ///
    /// Lance sets both probe bounds to this value. Explicit bounds can override it.
    pub nprobes: Option<usize>,
    /// The minimum number of partitions to search.
    ///
    /// If unset, Lance's default is used.
    pub minimum_nprobes: Option<usize>,
    /// The maximum number of partitions to search.
    ///
    /// If unset, Lance's default is used. Zero represents an explicitly unbounded
    /// maximum on request and wire representations.
    pub maximum_nprobes: Option<usize>,
    /// Optional initial IVF search effort in [0, 1].
    ///
    /// None preserves Auto and fixed `nprobes`; any explicit value overrides
    /// `nprobes` while retaining explicit minimum and maximum bounds.
    pub search_effort: Option<f64>,
    /// IVF partition-search concurrency. None preserves Lance's default.
    /// See [`VectorQuery::query_parallelism`] for supported values.
    pub query_parallelism: Option<i32>,
    /// The lower bound (inclusive) of the distance to search for.
    pub lower_bound: Option<f32>,
    /// The upper bound (exclusive) of the distance to search for.
    pub upper_bound: Option<f32>,
    /// The number of candidates to return during the refine step for HNSW,
    /// defaults to 1.5 * limit.
    pub ef: Option<usize>,
    /// A multiplier to control how many additional rows are taken during the refine step
    pub refine_factor: Option<u32>,
    /// The distance type to use for the search
    pub distance_type: Option<DistanceType>,
    /// The speed / accuracy tradeoff to use for approximate vector search
    pub approx_mode: Option<ApproxMode>,
    /// Default is true. Set to false to enforce a brute force search.
    pub use_index: bool,
}

impl Default for VectorQueryRequest {
    fn default() -> Self {
        Self {
            base: QueryRequest::default(),
            column: None,
            query_vector: Vec::new(),
            nprobes: None,
            minimum_nprobes: None,
            maximum_nprobes: None,
            search_effort: None,
            query_parallelism: None,
            lower_bound: None,
            upper_bound: None,
            ef: None,
            refine_factor: None,
            distance_type: None,
            approx_mode: None,
            use_index: true,
        }
    }
}

impl VectorQueryRequest {
    pub(crate) fn resolve_vector_column(
        &self,
        schema: &lance_core::datatypes::Schema,
        dimension: usize,
    ) -> Result<(String, DataType, DataType)> {
        let column = match &self.column {
            Some(column) => column.clone(),
            None => {
                default_vector_column(&arrow_schema::Schema::from(schema), Some(dimension as i32))?
            }
        };
        let (vector_type, element_type) = get_vector_type(schema, &column)?;
        Ok((column, vector_type, element_type))
    }

    pub(crate) fn validate_rerank_batch(&self, is_batch: bool) -> Result<()> {
        if is_batch && self.base.reranker.is_some() && self.base.full_text_search.is_none() {
            return Err(Error::NotSupported {
                message:
                    "reranking batched vector searches is unsupported. Run one query per vector"
                        .into(),
            });
        }
        Ok(())
    }

    pub(crate) fn validate_query_parallelism(&self) -> Result<()> {
        if let Some(parallelism) = self.query_parallelism
            && parallelism < -1
        {
            return Err(Error::InvalidInput {
                message: format!("query_parallelism must be >= -1, got {parallelism}"),
            });
        }
        Ok(())
    }

    pub(crate) fn validate_search_effort(&self) -> Result<()> {
        if let Some(effort) = self.search_effort
            && (!effort.is_finite() || !(0.0..=1.0).contains(&effort))
        {
            return Err(Error::InvalidInput {
                message: format!("search_effort must be finite and in [0, 1], got {effort}"),
            });
        }
        Ok(())
    }

    fn add_query_vector(&mut self, vector: impl IntoQueryVector) -> Result<()> {
        let vector = vector.to_query_vector(&DataType::Float32, "default")?;
        let array =
            vector
                .as_primitive_opt::<Float32Type>()
                .ok_or_else(|| Error::InvalidInput {
                    message: "VectorQuery vector must be of type Float32".into(),
                })?;
        if array.null_count() > 0 {
            return Err(Error::InvalidInput {
                message: "query vector must not contain null values".into(),
            });
        }
        if array.values().iter().any(|value| !value.is_finite()) {
            return Err(Error::InvalidInput {
                message: "query vector must contain only finite values".into(),
            });
        }
        self.query_vector.push(vector);
        Ok(())
    }

    pub fn from_plain_query(query: QueryRequest) -> Self {
        Self {
            base: query,
            ..Default::default()
        }
    }

    pub(crate) fn with_single_query_vector(&self, query_vector: Arc<dyn Array>) -> Self {
        let Self {
            base,
            column,
            query_vector: _,
            nprobes,
            minimum_nprobes,
            maximum_nprobes,
            search_effort,
            query_parallelism,
            lower_bound,
            upper_bound,
            ef,
            refine_factor,
            distance_type,
            approx_mode,
            use_index,
        } = self;
        Self {
            base: base.clone(),
            column: column.clone(),
            query_vector: vec![query_vector],
            nprobes: *nprobes,
            minimum_nprobes: *minimum_nprobes,
            maximum_nprobes: *maximum_nprobes,
            search_effort: *search_effort,
            query_parallelism: *query_parallelism,
            lower_bound: *lower_bound,
            upper_bound: *upper_bound,
            ef: *ef,
            refine_factor: *refine_factor,
            distance_type: *distance_type,
            approx_mode: *approx_mode,
            use_index: *use_index,
        }
    }
}

/// The two searches of a hybrid query, see [`VectorQuery::prepare_hybrid_legs`].
struct HybridLegs {
    fts_query: Query,
    vector_query: VectorQuery,
    /// The name that a caller's own `_rowid` column has in the legs, if any.
    row_id_alias: Option<String>,
    /// The legs return row IDs and scores only.
    ranks_first: bool,
}

/// A builder for vector searches
///
/// This builder contains methods specific to vector searches.
///
/// /// See [`QueryBase`] for additional methods that can be used to
/// parameterize the query.
///
/// See [`ExecutableQuery`] for methods that can be used to execute
/// the query and retrieve results.
#[derive(Debug, Clone)]
pub struct VectorQuery {
    parent: Arc<dyn BaseTable>,
    pub(crate) request: VectorQueryRequest,
}

impl VectorQuery {
    /// Bind this request to an independent snapshot of the same table.
    #[doc(hidden)]
    pub fn with_query_snapshot(mut self, snapshot: &crate::Table) -> Self {
        self.parent = snapshot.base_table().clone();
        self
    }

    fn new(base: Query) -> Self {
        Self {
            parent: base.parent,
            request: VectorQueryRequest::from_plain_query(base.request),
        }
    }

    pub fn into_request(self) -> VectorQueryRequest {
        self.request
    }

    pub fn current_request(&self) -> &VectorQueryRequest {
        &self.request
    }

    #[doc(hidden)]
    pub fn disable_namespace_pushdown(mut self) -> Self {
        self.request.base.disable_namespace_pushdown = true;
        self
    }

    #[doc(hidden)]
    pub fn requires_local_namespace_execution(&self) -> bool {
        crate::table::query::requires_local_namespace_execution(&AnyQuery::VectorQuery(
            self.request.clone(),
        ))
    }

    fn single_search_rerank(&self) -> Option<SingleSearchRerank<'_>> {
        let base = &self.request.base;
        if base.full_text_search.is_some() || self.request.query_vector.is_empty() {
            return None;
        }
        Some(SingleSearchRerank {
            reranker: base.reranker.as_deref()?,
            search: SingleSearch::Vector,
            limit: Some(base.limit.unwrap_or(DEFAULT_TOP_K)),
            offset: base.offset,
        })
    }

    pub fn into_plain(self) -> Query {
        Query {
            parent: self.parent,
            request: self.request.base,
        }
    }

    /// Set the vector column to query
    ///
    /// This controls which column is compared to the query vector supplied in
    /// the call to [`Query::nearest_to`]
    ///
    /// This parameter must be specified if the table has more than one column
    /// whose data type is a fixed-size-list of floats.
    pub fn column(mut self, column: &str) -> Self {
        self.request.column = Some(column.to_string());
        self
    }

    /// Add another query vector to the search.
    ///
    /// Multiple searches will be dispatched as a batch. Flat searches share
    /// one table scan across the query vectors, avoiding the scan and memory
    /// amplification of issuing the searches concurrently. Indexed searches
    /// may still perform per-vector index work.
    ///
    /// The output data will contain an additional column `query_index` which
    /// will contain the index of the query vector that was used to generate the
    /// result.
    ///
    /// In a hybrid search (with [`QueryBase::full_text_search`]), each query
    /// vector runs as its own hybrid search: the reranker is called once per
    /// query vector, with that vector's results and the full-text results, and
    /// must return the same columns each time. A query vector that finds no
    /// vector matches still gets the full-text matches. As in a batched vector
    /// search, `limit` and `offset` apply to each query vector, so the result
    /// has up to `limit` rows per query vector.
    ///
    /// NaN and infinite components are rejected with [`Error::InvalidInput`]
    /// after conversion to Float32, in both LanceDB Embedded and LanceDB Enterprise.
    pub fn add_query_vector(mut self, vector: impl IntoQueryVector) -> Result<Self> {
        self.request.add_query_vector(vector)?;
        Ok(self)
    }

    /// Set the legacy IVF probe parameter
    ///
    /// This argument is only used when the vector column has an IVF PQ index.
    /// If there is no index then this value is ignored.
    ///
    /// The IVF stage of IVF PQ divides the input into partitions (clusters) of
    /// related values.
    ///
    /// The partition whose centroids are closest to the query vector will be
    /// exhaustiely searched to find matches.  This parameter controls how many
    /// partitions may be searched.
    ///
    /// Increasing this value will increase the recall of your query but will
    /// also increase the latency of your query. If this method is not called,
    /// Lance's adaptive probe defaults are used.
    ///
    /// For best results we recommend tuning this parameter with a benchmark against
    /// your actual data to find the smallest possible value that will still give
    /// you the desired recall.
    ///
    /// LanceDB retains this as `nprobes` through local and remote request
    /// construction. Lance sets both probe bounds to this value only when
    /// [`Self::search_effort`] is unset. For more
    /// fine-grained control see [`VectorQuery::minimum_nprobes`] and
    /// [`VectorQuery::maximum_nprobes`].
    ///
    /// Returns an error if `nprobes` is not greater than 0.
    pub fn nprobes(mut self, nprobes: usize) -> Result<Self> {
        if nprobes == 0 {
            return Err(Error::InvalidInput {
                message: "nprobes must be greater than 0".to_string(),
            });
        }
        self.request.nprobes = Some(nprobes);
        Ok(self)
    }

    /// Set the initial IVF search effort to a finite value in [0, 1].
    ///
    /// None (the default) resolves to 0.5, preserving Auto probing. At 0 the
    /// search starts at the caller minimum; at 1 it searches all partitions
    /// within the caller maximum. Efforts 0.1 and 0.25 target empirical mean
    /// partition-routing recall of 80% and 90%, respectively, for L2, cosine
    /// and dot with k up to 100,000. The budget adapts to the metric and k;
    /// this is a calibration boundary, not a limit on k. Hamming and larger k
    /// retain uncalibrated behavior. Other values interpolate between tiers.
    /// Later probing may continue when too few candidates are found.
    /// Any explicit value, including 0.5, overrides [`Self::nprobes`] regardless
    /// of setter order. Explicit minimum and maximum bounds still apply.
    /// This does not change refinement or HNSW ef and is not a recall guarantee.
    /// Lance's MemWAL LSM scanner does not yet support this option.
    ///
    /// ```
    /// # use lancedb::{Table, query::{QueryBase, ExecutableQuery}};
    /// # async fn example(table: &Table) -> lancedb::Result<()> {
    /// let results = table.query().nearest_to([0.1, 0.2].as_slice())?
    ///     .search_effort(0.75)?.execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn search_effort(mut self, search_effort: impl Into<Option<f64>>) -> Result<Self> {
        self.request.search_effort = search_effort.into();
        self.request.validate_search_effort()?;
        Ok(self)
    }

    /// Set the minimum number of partitions to search
    ///
    /// This argument is only used when the vector column has an IVF PQ index.
    /// If there is no index then this value is ignored.
    ///
    /// See [`VectorQuery::nprobes`] for more details.
    ///
    /// These partitions will be searched on every indexed vector query.
    ///
    /// Will return an error if the value is not greater than 0 or if maximum_nprobes
    /// has been set and is less than the minimum_nprobes.
    pub fn minimum_nprobes(mut self, minimum_nprobes: usize) -> Result<Self> {
        if minimum_nprobes == 0 {
            return Err(Error::InvalidInput {
                message: "minimum_nprobes must be greater than 0".to_string(),
            });
        }
        if let Some(maximum_nprobes) = self.request.maximum_nprobes
            && maximum_nprobes != 0
            && minimum_nprobes > maximum_nprobes
        {
            return Err(Error::InvalidInput {
                message: "minimum_nprobes must be less than or equal to maximum_nprobes"
                    .to_string(),
            });
        }
        self.request.minimum_nprobes = Some(minimum_nprobes);
        Ok(self)
    }

    /// Set the maximum number of partitions to search
    ///
    /// This argument is only used when the vector column has an IVF PQ index.
    /// If there is no index then this value is ignored.
    ///
    /// See [`VectorQuery::nprobes`] for more details.
    ///
    /// If this value is greater than minimum_nprobes then the excess partitions will
    /// only be searched if the initial search does not return enough results.
    /// The bound applies per index segment to initial and later probing without
    /// disabling Auto probing.
    ///
    /// This can be useful when there is a narrow filter to allow these queries to
    /// spend more time searching and avoid potential false negatives.
    ///
    /// Set to None to use Lance's default maximum probe behavior.
    pub fn maximum_nprobes(mut self, maximum_nprobes: Option<usize>) -> Result<Self> {
        if let Some(maximum_nprobes) = maximum_nprobes {
            if maximum_nprobes == 0 {
                return Err(Error::InvalidInput {
                    message: "maximum_nprobes must be greater than 0".to_string(),
                });
            }
            if let Some(minimum_nprobes) = self.request.minimum_nprobes
                && maximum_nprobes < minimum_nprobes
            {
                return Err(Error::InvalidInput {
                    message: "maximum_nprobes must be greater than or equal to minimum_nprobes"
                        .to_string(),
                });
            }
        }
        // Preserve an explicit reset separately from an untouched maximum. The
        // request protocols already use zero to represent an unbounded maximum.
        self.request.maximum_nprobes = Some(maximum_nprobes.unwrap_or(0));
        Ok(self)
    }

    /// Set the distance range for vector search,
    /// only rows with distances in the range [lower_bound, upper_bound) will be returned
    pub fn distance_range(mut self, lower_bound: Option<f32>, upper_bound: Option<f32>) -> Self {
        self.request.lower_bound = lower_bound;
        self.request.upper_bound = upper_bound;
        self
    }

    /// Set the number of candidates to return during the refine step for HNSW
    ///
    /// This argument is only used when the vector column has an HNSW index.
    /// If there is no index then this value is ignored.
    ///
    /// Increasing this value will increase the recall of your query but will
    /// also increase the latency of your query.  The default value is 1.5*limit.
    pub fn ef(mut self, ef: usize) -> Self {
        self.request.ef = Some(ef);
        self
    }

    /// Set partition-search concurrency within each Embedded IVF index segment.
    ///
    /// `None` preserves Lance's default. `0` selects its automatic policy, which
    /// may choose sequential execution depending on the index. `-1` uses the CPU
    /// pool size; `1` selects sequential partition search; values greater than
    /// `1` enable partition-parallel search, capped by the execution CPU budget.
    /// Values below `-1` are rejected.
    ///
    /// This controls how selected IVF partitions are searched, not how many are
    /// probed. It does not set the thread count for a brute-force scan without an
    /// index. More concurrency may reduce latency but increase resource use.
    /// Separate index segments can run concurrently. Enterprise, the shared batch IVF
    /// plan, and RTE vector search return `NotSupported` for any explicit value.
    ///
    /// ```no_run
    /// # use lancedb::{Table, Result};
    /// # use lancedb::query::{QueryBase, ExecutableQuery};
    /// # async fn search(table: &Table, vector: &[f32]) -> Result<()> {
    /// let results = table.query().nearest_to(vector)?
    ///     .query_parallelism(4)?.limit(10).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn query_parallelism(mut self, parallelism: impl Into<Option<i32>>) -> Result<Self> {
        self.request.query_parallelism = parallelism.into();
        self.request.validate_query_parallelism()?;
        Ok(self)
    }

    /// A multiplier to control how many additional rows are taken during the refine step
    ///
    /// This argument is only used when the vector column has an IVF PQ index.
    /// If there is no index then this value is ignored.
    ///
    /// An IVF PQ index stores compressed (quantized) values.  They query vector is compared
    /// against these values and, since they are compressed, the comparison is inaccurate.
    ///
    /// This parameter can be used to refine the results.  It can improve both improve recall
    /// and correct the ordering of the nearest results.
    ///
    /// To refine results LanceDb will first perform an ANN search to find the nearest
    /// `limit` * `refine_factor` results.  In other words, if `refine_factor` is 3 and
    /// `limit` is the default (10) then the first 30 results will be selected.  LanceDb
    /// then fetches the full, uncompressed, values for these 30 results.  The results are
    /// then reordered by the true distance and only the nearest 10 are kept.
    ///
    /// Note: there is a difference between calling this method with a value of 1 and never
    /// calling this method at all.  Calling this method with any value will have an impact
    /// on your search latency.  When you call this method with a `refine_factor` of 1 then
    /// LanceDb still needs to fetch the full, uncompressed, values so that it can potentially
    /// reorder the results.
    ///
    /// Note: if this method is NOT called then the distances returned in the _distance column
    /// will be approximate distances based on the comparison of the quantized query vector
    /// and the quantized result vectors.  This can be considerably different than the true
    /// distance between the query vector and the actual uncompressed vector.
    pub fn refine_factor(mut self, refine_factor: u32) -> Self {
        self.request.refine_factor = Some(refine_factor);
        self
    }

    /// Set the distance metric to use
    ///
    /// When performing a vector search we try and find the "nearest" vectors according
    /// to some kind of distance metric.  This parameter controls which distance metric to
    /// use.  See [`DistanceType`] for more details on the different distance metrics
    /// available.
    ///
    /// On an Embedded base-table search, Lance selects the first index configured
    /// for the requested metric. Ordinary queries can fall back to an exact scan.
    /// With [`QueryBase::fast_search`] and index use enabled, the query
    /// returns [`crate::Error::InvalidInput`] if some vector index covers current
    /// fragments on the column but the selected index is missing or has no
    /// coverage. If no vector index covers current fragments, fast search
    /// returns no rows.
    ///
    /// Omit the metric to select the first index candidate. Disable `fast_search`
    /// to allow an exact scan with a metric the column supports.
    pub fn distance_type(mut self, distance_type: DistanceType) -> Self {
        self.request.distance_type = Some(distance_type);
        self
    }

    /// Set the speed / accuracy tradeoff for approximate vector search.
    ///
    /// This setting is currently used by RQ-quantized indexes (such as IVF_RQ)
    /// and by prefiltered search on HNSW sub-indexes, where
    /// [`ApproxMode::Fast`] enables the ACORN traversal. Other index types
    /// ignore this setting.
    pub fn approx_mode(mut self, approx_mode: ApproxMode) -> Self {
        self.request.approx_mode = Some(approx_mode);
        self
    }

    /// Skip the vector index.
    ///
    /// On an Embedded base-table search, disable [`QueryBase::fast_search`]
    /// to scan eligible vectors exhaustively. With fast search enabled,
    /// bypassing the index returns no rows. An exact scan can provide ground
    /// truth for measuring index recall.
    pub fn bypass_vector_index(mut self) -> Self {
        self.request.use_index = false;
        self
    }

    /// Pin both hybrid legs to one snapshot: the resolved branch version
    /// when both legs push down to the namespace server, otherwise one
    /// Embedded snapshot. Used by language bindings that execute the legs
    /// separately instead of through `execute_hybrid`.
    ///
    /// Freshness: the pin resolves once from the table handle's
    /// currently visible snapshot (its cached branch version, after
    /// any read-consistency refresh; a checked-out handle keeps its
    /// pinned version). Both legs then read that snapshot, so commits
    /// landing after the pin do not affect the query. To read a
    /// fresher snapshot, refresh the handle before querying:
    /// `checkout_latest()` moves it to the branch's latest version,
    /// `checkout(version)` pins an explicit version, and reopening
    /// the table resolves the latest version again. The TypeScript
    /// and Java bindings execute hybrid queries through this Rust
    /// core and inherit the same pinning; their checkout-latest and
    /// checkout-version equivalents (or reopening the table) request
    /// a fresh snapshot the same way.
    #[doc(hidden)]
    pub async fn pin_hybrid_snapshot_with(&mut self, fts_query: &mut Query) -> Result<()> {
        self.pin_hybrid_base_snapshot(fts_query).await?;
        Ok(())
    }

    /// Pin this query's namespace requests to `version` on the handle's
    /// current branch, so separately executed hybrid legs read one
    /// snapshot server-side.
    #[doc(hidden)]
    pub async fn pin_namespace_version(&mut self, version: u64) -> Result<()> {
        if let Some(table) = self.parent.as_native() {
            let pinned = crate::table::query::pinned_namespace_table(table, version).await?;
            self.parent = Arc::new(pinned);
        }
        Ok(())
    }

    /// Pin this query's namespace requests to `version` on `branch`,
    /// binding the leg to an independent snapshot handle so a checkout
    /// of the caller's handle cannot retarget it. Used when a binding
    /// captured the hybrid snapshot (branch, version, incarnation)
    /// before executing the legs separately.
    #[doc(hidden)]
    pub async fn pin_namespace_snapshot(
        &mut self,
        branch: Option<String>,
        version: u64,
    ) -> Result<()> {
        if let Some(table) = self.parent.as_native() {
            let pinned =
                crate::table::query::pinned_namespace_table_on_branch(table, branch, version)
                    .await?;
            self.parent = Arc::new(pinned);
        }
        Ok(())
    }

    /// Bind both legs to one snapshot of the table, and return whether there is one:
    /// reads of an RTE table and Enterprise tables keep the caller's handle.
    async fn pin_hybrid_base_snapshot(&mut self, fts_query: &mut Query) -> Result<bool> {
        if let Some(table) = self.parent.as_native()
            && let Some(snapshot) = crate::table::query::hybrid_base_snapshot(
                table,
                &AnyQuery::Query(fts_query.request.clone()),
                &AnyQuery::VectorQuery(self.request.clone()),
            )
            .await?
        {
            fts_query.parent = snapshot.clone();
            self.parent = snapshot;
            return Ok(true);
        }
        Ok(false)
    }

    /// Share one eligibility plan when a binding executes its hybrid legs separately.
    #[doc(hidden)]
    pub async fn share_subquery_filter_with(&mut self, fts_query: &mut Query) -> Result<()> {
        self.share_subquery_filter_with_options(fts_query, &QueryExecutionOptions::default())
            .await
    }

    #[doc(hidden)]
    pub async fn share_subquery_filter_with_options(
        &mut self,
        fts_query: &mut Query,
        options: &QueryExecutionOptions,
    ) -> Result<()> {
        options.validate_scan_memory_bounds()?;
        let Some(table) = self.parent.as_native() else {
            return Ok(());
        };
        let base = &self.request.base;
        let fts = &fts_query.request;
        if !Arc::ptr_eq(&self.parent, &fts_query.parent)
            || base.use_rte != fts.use_rte
            || base.prefilter != fts.prefilter
            || !matches!((&base.filter, &fts.filter), (Some(QueryFilter::Sql(a)), Some(QueryFilter::Sql(b))) if a == b)
        {
            return Ok(());
        }
        fts.check_filter()?;
        let prepared = crate::table::query::prepare_hybrid_subquery(table, base, options).await?;
        fts_query.request.prepared_subquery = prepared.clone();
        self.request.base.prepared_subquery = prepared;
        Ok(())
    }

    /// Execute a hybrid (vector + full-text) query.
    ///
    /// On a namespace connection with QueryTable pushdown, both legs
    /// read one pinned snapshot: the version the table handle
    /// currently resolves to (its cached branch version, after any
    /// read-consistency refresh), or the checked-out version on a
    /// pinned handle. Both namespace requests carry that version, so
    /// a commit landing between the two leg reads cannot mix
    /// generations in one result, and commits after the pin do not
    /// affect the query. To read a fresher snapshot, refresh the
    /// handle before querying: `checkout_latest()` moves it to the
    /// branch's latest version, `checkout(version)` pins an explicit
    /// version, and reopening the table resolves the latest version
    /// again. Language bindings built on this Rust core (Python,
    /// TypeScript, and Java) inherit the same pinning and request a
    /// fresh snapshot through their checkout-latest/checkout-version
    /// equivalents or by reopening the table.
    pub async fn execute_hybrid(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        options.validate_scan_memory_bounds()?;
        if self.parent.as_native().is_none() {
            options.reject_scan_memory_bounds_for(
                "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
            )?;
            self.reject_enterprise_hybrid_query_parallelism()?;
        }
        // WAL-PK-FUSION: without the fallback, this body is `run_hybrid`'s,
        // with its `pk_fusion` branches taken as `None`.
        wal_fusion::with_pk_fallback(self, |pk_fusion| {
            self.run_hybrid(pk_fusion, options.clone())
        })
        .await
    }

    /// Whether this hybrid query fuses with RRF and so gets the default
    /// candidate window; see [`set_hybrid_leg_window`].
    fn hybrid_rank_window(&self) -> bool {
        self.request
            .base
            .reranker
            .as_ref()
            .is_none_or(|reranker| reranker.use_default_hybrid_rank_window())
    }

    /// Build the full-text and vector queries of a hybrid query, and the name
    /// that a caller's own `_rowid` column has in them, if any.
    fn hybrid_legs(
        &self,
        pk_fusion: Option<&wal_fusion::PkFusion>,
    ) -> Result<(Query, Self, Option<String>)> {
        // clone query and specify we want to include row IDs, which can be needed for reranking
        let mut fts_query = Query::new(self.parent.clone());
        fts_query.request = self.request.base.clone();
        fts_query.request.reranker = None;
        let mut vector_query = self.clone();
        // If a Dynamic or Expr projection aliases a non-`_rowid` expression to
        // `_rowid`, rename it temporarily so `with_row_id` (or WAL PK fusion)
        // supplies real fusion IDs without colliding with the user alias or
        // any primary-key column injected by WAL PK fusion.
        let reserved = pk_fusion.map_or(&[][..], wal_fusion::PkFusion::columns);
        let row_id_alias =
            alias_non_identity_row_id_projection(&mut fts_query.request.select, reserved);
        // WAL-PK-FUSION: without the fallback, keep only the `None` arm.
        match pk_fusion {
            None => {
                if row_id_alias.is_some() {
                    alias_non_identity_row_id_projection(
                        &mut vector_query.request.base.select,
                        reserved,
                    );
                }
                fts_query = fts_query.with_row_id();
                vector_query = vector_query.with_row_id();
            }
            Some(pk_fusion) => {
                pk_fusion.prepare_leg(&mut fts_query.request.select)?;
                vector_query.request.base.select = fts_query.request.select.clone();
            }
        }

        let limit = self.request.base.limit.unwrap_or(DEFAULT_TOP_K);
        let offset = self.request.base.offset.unwrap_or(0);
        // RRF and custom rerankers consume each leg in rank order and require `_distance` / `_score`.
        fts_query.request.ordered_results = true;
        fts_query.request.disable_scoring_autoprojection = false;
        vector_query.request.base.ordered_results = true;
        vector_query.request.base.disable_scoring_autoprojection = false;
        vector_query.request.base.full_text_search = None;
        vector_query.request.base.reranker = None;
        set_hybrid_leg_window(
            &mut fts_query.request,
            &mut vector_query.request,
            limit,
            offset,
            self.hybrid_rank_window(),
        );
        Ok((fts_query, vector_query, row_id_alias))
    }

    /// Build the legs as [`Self::run_hybrid`] executes them: on one snapshot
    /// and with one shared subquery filter.
    ///
    /// When `ranks_first` is set in the result, the legs return row IDs and scores
    /// only, and the selected columns still have to be fetched for the final page.
    async fn prepare_hybrid_legs(
        &self,
        pk_fusion: Option<&wal_fusion::PkFusion>,
        options: &QueryExecutionOptions,
    ) -> Result<HybridLegs> {
        let (mut fts_query, mut vector_query, row_id_alias) = self.hybrid_legs(pk_fusion)?;
        // Keep both hybrid legs on the same local snapshot whenever either leg
        // requires local execution instead of mixing server-latest pushdown
        // results with a local snapshot.
        if fts_query.requires_local_namespace_execution()
            || vector_query.requires_local_namespace_execution()
        {
            fts_query = fts_query.disable_namespace_pushdown();
            vector_query = vector_query.disable_namespace_pushdown();
        }
        let is_pinned = vector_query
            .pin_hybrid_base_snapshot(&mut fts_query)
            .await?;
        vector_query
            .share_subquery_filter_with_options(&mut fts_query, options)
            .await?;
        let ranks_first = is_pinned
            && pk_fusion.is_none()
            && self.can_rank_hybrid_first(&vector_query.parent).await?;
        if ranks_first {
            fts_query.request.select = Select::columns(&[SCORE_COL]);
            vector_query.request.base.select = Select::columns(&[DIST_COL]);
        }
        Ok(HybridLegs {
            fts_query,
            vector_query,
            row_id_alias,
            ranks_first,
        })
    }

    /// Whether the legs of this hybrid query, which read `snapshot`, can leave the
    /// selected columns to one fetch after fusion, see [`Self::fetch_hybrid_page`].
    ///
    /// This takes legs that run in this process, a reranker that ignores the columns,
    /// and a plain selection of the table's own columns.
    async fn can_rank_hybrid_first(&self, snapshot: &Arc<dyn BaseTable>) -> Result<bool> {
        let request = &self.request.base;
        let runs_locally = snapshot.as_native().is_some_and(|table| {
            !table
                .pushdown_operations
                .contains(&NamespaceClientPushdownOperation::QueryTable)
        });
        if !runs_locally
            || self.request.query_vector.len() > 1
            || request
                .reranker
                .as_ref()
                .is_some_and(|reranker| !reranker.ranks_without_columns())
        {
            return Ok(false);
        }
        let schema = snapshot.schema().await?;
        let selected = match &request.select {
            Select::All => schema.fields().iter().map(|field| field.name()).collect(),
            Select::Columns(names) => names.iter().collect::<Vec<_>>(),
            Select::Dynamic(_) | Select::Expr(_) => return Ok(false),
        };
        // The fetched columns and those of the ranking end up in one batch.
        let mut taken = HashSet::from([ROW_ID, DIST_COL, SCORE_COL, RELEVANCE_SCORE]);
        Ok(selected
            .into_iter()
            .all(|name| taken.insert(name) && schema.field_with_name(name).is_ok()))
    }

    /// Fetch the selected columns for `page`, the ranked rows of a hybrid query
    /// whose legs read `snapshot`, and put them in front of its columns.
    async fn fetch_hybrid_page(
        &self,
        snapshot: Arc<dyn BaseTable>,
        page: RecordBatch,
        options: QueryExecutionOptions,
    ) -> Result<RecordBatch> {
        let row_ids = extract_row_ids(&page, "hybrid results")?.values().to_vec();
        let mut take = TakeQuery::from_row_ids(snapshot, row_ids);
        take.request.select = self.request.base.select.clone();
        take.request.use_rte = self.request.base.use_rte;
        let stream = take.execute_with_options(options).await?;
        let schema = stream.schema();
        let rows = concat_batches(&schema, &stream.try_collect::<Vec<_>>().await?)?;
        if rows.num_rows() != page.num_rows() {
            return Err(Error::Runtime {
                message: format!(
                    "hybrid search ranked {} rows but could fetch only {} of them",
                    page.num_rows(),
                    rows.num_rows()
                ),
            });
        }
        let mut fields = schema.fields().to_vec();
        fields.extend(page.schema().fields().iter().cloned());
        let mut columns = rows.columns().to_vec();
        columns.extend(page.columns().iter().cloned());
        let schema = Schema::new_with_metadata(fields, page.schema().metadata().clone());
        Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
    }

    async fn run_hybrid(
        &self,
        pk_fusion: Option<wal_fusion::PkFusion>,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        let max_batch_length = options.max_batch_length as usize;
        let internal_options = options.without_output_batch_length_limit();
        let limit = self.request.base.limit.unwrap_or(DEFAULT_TOP_K);
        let offset = self.request.base.offset.unwrap_or(0);
        let started = Instant::now();
        let HybridLegs {
            fts_query,
            vector_query,
            row_id_alias,
            ranks_first,
        } = self
            .prepare_hybrid_legs(pk_fusion.as_ref(), &internal_options)
            .await?;
        let fts_read = fts_query.inner_execute_with_options(internal_options.clone());
        let vector_read = vector_query.inner_execute_with_options(internal_options.clone());
        #[cfg(test)]
        let (fts_results, vec_results) =
            if let Some(between_legs) = tests::take_hybrid_between_legs() {
                let fts_results = fts_read.await?;
                between_legs.await?;
                (fts_results, vector_read.await?)
            } else {
                try_join!(fts_read, vector_read)?
            };
        #[cfg(not(test))]
        let (fts_results, vec_results) = try_join!(fts_read, vector_read)?;

        // A reranker can replace schema metadata. Only the two producing
        // streams can establish the snapshot of a remote hybrid result.
        let snapshot = |schema: SchemaRef| {
            schema
                .metadata()
                .get("lancedb:query_version")
                .zip(schema.metadata().get("lancedb:query_snapshot"))
                .map(|(version, identity)| (version.clone(), identity.clone()))
        };
        let stream_schemas = (fts_results.schema(), vec_results.schema());
        let fts_snapshot = snapshot(stream_schemas.0.clone());
        let vec_snapshot = snapshot(stream_schemas.1.clone());
        let query_snapshot = fts_snapshot.filter(|value| Some(value) == vec_snapshot.as_ref());

        let (fts_results, vec_results) = try_join!(
            fts_results.try_collect::<Vec<_>>(),
            vec_results.try_collect::<Vec<_>>()
        )?;

        // An empty vector leg still says, through its stream schema, whether it ran
        // several independent query vectors.
        let vec_query_index = hybrid::query_index_field_of(&stream_schemas.1);
        // Preserve leg output schemas even when a leg yields no batches.
        // The WAL primary-key fallback retains its synthesized score schema.
        let (fts_schema, vec_schema) = if pk_fusion.is_none() {
            stream_schemas
        } else {
            let (fts_schema, vec_schema) = hybrid::query_schemas(&fts_results, &vec_results);
            if fts_results.is_empty() && vec_results.is_empty() {
                (
                    Arc::new(arrow_schema::Schema::new_with_metadata(
                        fts_schema.fields().clone(),
                        stream_schemas.0.metadata().clone(),
                    )),
                    Arc::new(arrow_schema::Schema::new_with_metadata(
                        vec_schema.fields().clone(),
                        stream_schemas.1.metadata().clone(),
                    )),
                )
            } else {
                (fts_schema, vec_schema)
            }
        };
        let vec_schema = hybrid::with_query_index_field(vec_schema, vec_query_index);

        // concatenate all the batches together
        let mut fts_results = concat_batches(&fts_schema, fts_results.iter())?;
        let mut vec_results = concat_batches(&vec_schema, vec_results.iter())?;

        // WAL-PK-FUSION: delete.
        if let Some(pk_fusion) = &pk_fusion {
            (vec_results, fts_results) = pk_fusion.stamp(vec_results, fts_results)?;
        }

        let reranker = self
            .request
            .base
            .reranker
            .clone()
            .unwrap_or(Arc::new(RRFReranker::default()));

        let fts = self
            .request
            .base
            .full_text_search
            .as_ref()
            .ok_or(Error::Runtime {
                message: "there should be an FTS search".to_string(),
            })?;
        let fts_query = fts_query_reranker_text(&fts.query);

        let num_query_vectors = self.request.query_vector.len();
        let (query_index_field, fts_results) =
            hybrid::batched_query_index(num_query_vectors, &vec_results, fts_results);
        let mut results = if let Some(field) = query_index_field {
            // Independent query vectors: fuse each one with the full-text results on
            // its own, as if it had been run alone. A query vector whose vector
            // search found nothing still gets the full-text matches. As in a batched
            // vector search, limit and offset apply to each query vector.
            let mut pages = Vec::with_capacity(num_query_vectors);
            for query_index in 0..num_query_vectors {
                let query_index = i32::try_from(query_index).map_err(|_| Error::InvalidInput {
                    message: format!("too many query vectors: {num_query_vectors}"),
                })?;
                let page = self
                    .fuse_hybrid_results(
                        reranker.as_ref(),
                        &fts_query,
                        hybrid::rows_of_query(&vec_results, query_index)?,
                        fts_results.clone(),
                        false,
                        limit,
                        offset,
                    )
                    .await?;
                pages.push(hybrid::with_query_index(page, &field, query_index)?);
            }
            hybrid::concat_query_pages(&pages)?
        } else {
            self.fuse_hybrid_results(
                reranker.as_ref(),
                &fts_query,
                vec_results,
                fts_results,
                num_query_vectors > 1,
                limit,
                offset,
            )
            .await?
        };

        if ranks_first {
            let mut options = internal_options;
            options.timeout = options
                .timeout
                .map(|timeout| timeout.saturating_sub(started.elapsed()));
            results = self
                .fetch_hybrid_page(vector_query.parent.clone(), results, options)
                .await?;
        }

        if self.parent.as_native().is_none() {
            let metadata = results.schema_metadata_mut();
            metadata.remove("lancedb:query_version");
            metadata.remove("lancedb:query_snapshot");
            if let Some((version, identity)) = query_snapshot {
                metadata.insert("lancedb:query_version".into(), version);
                metadata.insert("lancedb:query_snapshot".into(), identity);
            }
        }

        // WAL-PK-FUSION: without the fallback, keep only the `None` arm.
        match &pk_fusion {
            None => {
                if row_id_alias.is_some() || !self.request.base.requests_row_id() {
                    results = results.drop_column(ROW_ID)?;
                }
            }
            Some(pk_fusion) => results = pk_fusion.strip(results)?,
        }
        if let Some(alias) = row_id_alias {
            results = rename_batch_column(results, &alias, ROW_ID)?;
        }

        Ok(single_batch_stream(results, max_batch_length))
    }

    /// Normalize and rerank the results of one hybrid search, then return the
    /// requested page. `batched` says whether `vec_results` holds the rows of
    /// several query vectors, keyed by `query_index`.
    #[allow(clippy::too_many_arguments)]
    async fn fuse_hybrid_results(
        &self,
        reranker: &dyn Reranker,
        fts_query: &str,
        mut vec_results: RecordBatch,
        mut fts_results: RecordBatch,
        batched: bool,
        limit: usize,
        offset: usize,
    ) -> Result<RecordBatch> {
        let original_scores = reranker
            .restore_original_scores()
            .then(|| hybrid::OriginalScores::capture(&vec_results, &fts_results, batched));

        if matches!(self.request.base.norm, Some(NormalizeMethod::Rank)) {
            vec_results = hybrid::rank(vec_results, DIST_COL, None)?;
            fts_results = hybrid::rank(fts_results, SCORE_COL, None)?;
        }

        vec_results = hybrid::normalize_scores(vec_results, DIST_COL, None)?;
        // Higher-is-better FTS scores tie at the best normalized value.
        fts_results = hybrid::normalize_scores_with_tie(fts_results, SCORE_COL, None, 1.0)?;

        let mut results = reranker
            .rerank_hybrid(fts_query, vec_results, fts_results)
            .await?;

        check_reranker_result(&results)?;
        if let Some(original_scores) = &original_scores {
            results = original_scores.restore(results)?;
        }

        let start = if limit == 0 {
            0
        } else {
            offset.min(results.num_rows())
        };
        let len = (results.num_rows() - start).min(limit);
        if len == 0 {
            // Construct a fresh empty batch with the exact schema & metadata
            // so discarded rerank window buffers are released immediately.
            results = RecordBatch::new_empty(results.schema());
        } else if start > 0 || results.num_rows() > len {
            if results.num_columns() == 0 {
                results = results.slice(start, len);
            } else {
                // Compact the sliced page so deep pagination releases discarded
                // window buffers across all Arrow layouts (including `Utf8View`,
                // `BinaryView`, `Dictionary`, `ListView`, and nested columns).
                results = crate::dataloader::permutation::sort::compact_batch_sliced(
                    &results.slice(start, len),
                )?;
            }
        }
        Ok(results)
    }

    /// Reject an explicit `query_parallelism` before either hybrid leg is sent.
    ///
    /// The vector leg rejects it on its own, but the legs run concurrently, so
    /// without this check the text leg could already have reached the server.
    fn reject_enterprise_hybrid_query_parallelism(&self) -> Result<()> {
        self.request.validate_query_parallelism()?;
        if self.request.query_parallelism.is_some() {
            return Err(Error::NotSupported {
                message: "Enterprise vector search does not support query_parallelism".into(),
            });
        }
        Ok(())
    }

    /// Whether [`Self::hybrid_plan`] describes this query. The table rejects a
    /// paginated hybrid query, as before.
    fn has_two_plans(&self) -> bool {
        self.request.base.full_text_search.is_some() && self.request.base.pagination.is_none()
    }

    /// Describe both legs of a hybrid query, which has no single plan.
    ///
    /// Explains the legs when `explain_verbose` is set and analyzes them otherwise.
    async fn hybrid_plan(
        &self,
        explain_verbose: Option<bool>,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        options.validate_scan_memory_bounds()?;
        let mut query = self.clone();
        if let Some(table) = self.parent.as_native() {
            if explain_verbose.is_none()
                && let Some(snapshot) = crate::table::query::hybrid_analysis_snapshot(table).await?
            {
                query.parent = snapshot;
            }
        } else {
            options.reject_scan_memory_bounds_for(
                "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
            )?;
            self.reject_enterprise_hybrid_query_parallelism()?;
        }
        #[cfg(test)]
        if let Some(before_legs) = tests::take_hybrid_between_legs() {
            before_legs.await?;
        }
        // WAL-PK-FUSION: without the fallback, this body is
        // `query.run_hybrid_plan(None, explain_verbose, options)`.
        wal_fusion::with_pk_fallback(&query, |pk_fusion| {
            query.run_hybrid_plan(pk_fusion, explain_verbose, options.clone())
        })
        .await
    }

    async fn run_hybrid_plan(
        &self,
        pk_fusion: Option<wal_fusion::PkFusion>,
        explain_verbose: Option<bool>,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        let options = options.without_output_batch_length_limit();
        let HybridLegs {
            fts_query,
            vector_query,
            ranks_first,
            ..
        } = self
            .prepare_hybrid_legs(pk_fusion.as_ref(), &options)
            .await?;
        let describe = |parent: Arc<dyn BaseTable>, query: AnyQuery| {
            let options = options.clone();
            async move {
                match explain_verbose {
                    Some(verbose) => {
                        parent
                            .explain_plan_with_options(&query, verbose, options)
                            .await
                    }
                    None => parent.analyze_plan(&query, options).await,
                }
            }
        };
        let (vector_plan, fts_plan) = try_join!(
            describe(
                vector_query.parent,
                AnyQuery::VectorQuery(vector_query.request)
            ),
            describe(fts_query.parent, AnyQuery::Query(fts_query.request)),
        )?;
        let mut plan = format!(
            "Vector Search Plan:\n{}\nFTS Search Plan:\n{}",
            vector_plan.trim_end(),
            fts_plan.trim_end()
        );
        if ranks_first {
            plan.push_str("\nFinal ordered take after fusion, offset and limit");
            if explain_verbose.is_none() {
                plan.push_str(" (unprofiled)");
            }
        }
        Ok(plan)
    }

    async fn hybrid_output_schema(&self, options: QueryExecutionOptions) -> Result<SchemaRef> {
        if self.parent.as_native().is_none() {
            options.reject_scan_memory_bounds_for(
                "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
            )?;
            self.reject_enterprise_hybrid_query_parallelism()?;
        }
        // WAL-PK-FUSION: without the fallback, this body is
        // `run_hybrid_output_schema(None, options)`.
        wal_fusion::with_pk_fallback(self, |pk_fusion| {
            self.run_hybrid_output_schema(pk_fusion, options.clone())
        })
        .await
    }

    async fn run_hybrid_output_schema(
        &self,
        pk_fusion: Option<wal_fusion::PkFusion>,
        options: QueryExecutionOptions,
    ) -> Result<SchemaRef> {
        let (fts_query, vector_query, row_id_alias) = self.hybrid_legs(pk_fusion.as_ref())?;

        let (fts_plan, vec_plan) = try_join!(
            fts_query.create_plan(options.clone()),
            vector_query.create_plan(options)
        )?;
        let fts_schema = result_schema(fts_plan.schema());
        let vec_schema = result_schema(vec_plan.schema());

        let mut fts_results = RecordBatch::new_empty(fts_schema.clone());
        let mut vec_results = RecordBatch::new_empty(vec_schema.clone());
        // WAL-PK-FUSION: delete.
        if let Some(pk_fusion) = &pk_fusion {
            (vec_results, fts_results) = pk_fusion.stamp(vec_results, fts_results)?;
        }

        let reranker = self
            .request
            .base
            .reranker
            .clone()
            .unwrap_or_else(|| Arc::new(RRFReranker::default()));
        let fts = self
            .request
            .base
            .full_text_search
            .as_ref()
            .ok_or(Error::Runtime {
                message: "there should be an FTS search".to_string(),
            })?;

        // A batched hybrid search fuses each query vector on its own and puts
        // `query_index` back first; see `run_hybrid`.
        let (query_index_field, fts_results) =
            hybrid::batched_query_index(self.request.query_vector.len(), &vec_results, fts_results);
        if query_index_field.is_some() {
            vec_results = hybrid::rows_of_query(&vec_results, 0)?;
        }
        let mut results = reranker
            .rerank_hybrid(
                &fts_query_reranker_text(&fts.query),
                vec_results,
                fts_results,
            )
            .await?;
        check_reranker_result(&results)?;
        if let Some(field) = &query_index_field {
            results = hybrid::with_query_index(results, field, 0)?;
        }

        if self.parent.as_native().is_none() {
            let snapshot = |schema: &SchemaRef| {
                schema
                    .metadata()
                    .get("lancedb:query_version")
                    .zip(schema.metadata().get("lancedb:query_snapshot"))
                    .map(|(version, identity)| (version.clone(), identity.clone()))
            };
            let query_snapshot =
                snapshot(&fts_schema).filter(|value| Some(value) == snapshot(&vec_schema).as_ref());
            let metadata = results.schema_metadata_mut();
            metadata.remove("lancedb:query_version");
            metadata.remove("lancedb:query_snapshot");
            if let Some((version, identity)) = query_snapshot {
                metadata.insert("lancedb:query_version".into(), version);
                metadata.insert("lancedb:query_snapshot".into(), identity);
            }
        }

        // WAL-PK-FUSION: without the fallback, keep only the `None` arm.
        match &pk_fusion {
            None => {
                if row_id_alias.is_some() || !self.request.base.requests_row_id() {
                    results = results.drop_column(ROW_ID)?;
                }
            }
            Some(pk_fusion) => results = pk_fusion.strip(results)?,
        }
        if let Some(alias) = row_id_alias {
            results = rename_batch_column(results, &alias, ROW_ID)?;
        }

        Ok(results.schema())
    }

    async fn inner_execute_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        Ok(self
            .parent
            .query(&AnyQuery::VectorQuery(self.request.clone()), options)
            .await?
            .into())
    }
}

enum SingleSearch<'a> {
    Vector,
    FullText(&'a FullTextSearchQuery),
}

fn prepare_single_search_rerank_candidates(
    request: &mut QueryRequest,
    default_limit: Option<usize>,
    clear_reranker: bool,
) {
    // The SDK reranks these candidates after backend dispatch. Rerankers
    // can use input rank to compute relevance, so preserve it here.
    request.ordered_results = true;
    if clear_reranker {
        request.reranker = None;
    }
    let effective_limit = request.limit.or(default_limit);
    let offset = request.offset.unwrap_or(0);
    if effective_limit != Some(0) {
        request.offset = None;
        if offset > 0
            && let Some(limit) = effective_limit
        {
            request.limit = Some(limit.saturating_add(offset));
        }
    }
}

struct SingleSearchRerank<'a> {
    reranker: &'a dyn Reranker,
    search: SingleSearch<'a>,
    limit: Option<usize>,
    offset: Option<usize>,
}

impl SingleSearchRerank<'_> {
    async fn output_schema(&self, input: &SchemaRef) -> Result<SchemaRef> {
        let declared = match self.search {
            SingleSearch::Vector => self.reranker.vector_output_schema(input).await?,
            SingleSearch::FullText(_) => self.reranker.fts_output_schema(input).await?,
        };
        let mut output = match declared {
            Some(schema) => schema,
            None => Arc::new(input.try_with_column(relevance_score_field())?),
        };
        let score_fields = output
            .fields()
            .iter()
            .filter(|field| field.name() == RELEVANCE_SCORE);
        if score_fields.count() != 1 {
            return Err(Error::Schema {
                message: format!(
                    "a single-mode reranker must declare exactly one {RELEVANCE_SCORE} field"
                ),
            });
        }
        // The candidate stream is authoritative for query metadata, including
        // the snapshot used for row-addressed blob reads.
        if output.metadata() != input.metadata() {
            Arc::make_mut(&mut output)
                .metadata
                .clone_from(input.metadata());
        }
        Ok(output)
    }

    async fn execute(
        &self,
        candidates: impl Future<Output = Result<SendableRecordBatchStream>> + Send,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        let rerank = async {
            let candidates = candidates.await?;
            let input_schema = candidates.schema();
            let output_schema = self.output_schema(&input_schema).await?;
            let batches = candidates.try_collect::<Vec<_>>().await?;
            let candidates = concat_batches(&input_schema, &batches)?;
            let mut results = match self.search {
                SingleSearch::Vector => self.reranker.rerank_vector("", candidates).await?,
                SingleSearch::FullText(fts) => {
                    self.reranker
                        .rerank_fts(&fts_query_reranker_text(&fts.query), candidates)
                        .await?
                }
            };
            if results.schema().fields() != output_schema.fields() {
                return Err(Error::Schema {
                    message: format!(
                        "reranker returned fields {:?}, but declared {:?}",
                        results.schema().fields(),
                        output_schema.fields()
                    ),
                });
            }
            results
                .schema_metadata_mut()
                .clone_from(output_schema.metadata());
            let offset = self.offset.unwrap_or(0);
            let start = if self.limit == Some(0) {
                0
            } else {
                offset.min(results.num_rows())
            };
            let len = match self.limit {
                Some(limit) => (results.num_rows() - start).min(limit),
                None => results.num_rows() - start,
            };
            if len == 0 {
                results = RecordBatch::new_empty(results.schema());
            } else if start > 0 || results.num_rows() > len {
                if results.num_columns() == 0 {
                    results = results.slice(start, len);
                } else {
                    results = crate::dataloader::permutation::sort::compact_batch_sliced(
                        &results.slice(start, len),
                    )?;
                }
            }
            Ok(single_batch_stream(
                results,
                options.max_batch_length as usize,
            ))
        };

        match options.timeout {
            Some(timeout) => {
                tokio::time::timeout(timeout, rerank)
                    .await
                    .map_err(|_| Error::Timeout {
                        message: format!("Query timeout after {} ms", timeout.as_millis()),
                    })?
            }
            None => rerank.await,
        }
    }
}

fn single_batch_stream(batch: RecordBatch, max_batch_length: usize) -> SendableRecordBatchStream {
    let schema = batch.schema();
    if max_batch_length == 0 || batch.num_rows() <= max_batch_length {
        return Box::pin(SimpleRecordBatchStream::new(
            stream::iter([Ok(batch)]),
            schema,
        ));
    }

    let mut batches = Vec::with_capacity(batch.num_rows().div_ceil(max_batch_length));
    let mut offset = 0;
    while offset < batch.num_rows() {
        let length = (batch.num_rows() - offset).min(max_batch_length);
        batches.push(Ok(batch.slice(offset, length)));
        offset += length;
    }
    Box::pin(SimpleRecordBatchStream::new(stream::iter(batches), schema))
}

impl ExecutableQuery for VectorQuery {
    async fn create_plan(&self, options: QueryExecutionOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let query = AnyQuery::VectorQuery(self.request.clone());
        self.parent.clone().create_plan(&query, options).await
    }

    async fn execute_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        if self.request.base.pagination.is_some() {
            return Err(Error::InvalidInput {
                message: "paginated queries require execute_page() or execute_with_metadata() to receive next_page_token".to_string(),
            });
        }
        if self.request.base.full_text_search.is_some() {
            let hybrid_result = async move { self.execute_hybrid(options).await }
                .boxed()
                .await?;
            return Ok(hybrid_result);
        }

        if let Some(rerank) = self.single_search_rerank() {
            let mut candidate_query = self.clone();
            prepare_single_search_rerank_candidates(
                &mut candidate_query.request.base,
                Some(DEFAULT_TOP_K),
                false,
            );
            let candidates = candidate_query
                .inner_execute_with_options(options.without_output_batch_length_limit());
            return rerank.execute(candidates, options).await;
        }
        self.inner_execute_with_options(options).await
    }

    async fn execute_with_metadata(
        &self,
        options: QueryExecutionOptions,
        fields: MetadataRequest,
    ) -> Result<QueryResult> {
        options.validate_scan_memory_bounds()?;
        if self.request.base.pagination.is_some() {
            let query = AnyQuery::VectorQuery(self.request.clone());
            let _ = validate_pagination_request(&query)?;
            return self
                .parent
                .query_with_metadata(&query, options, fields)
                .await;
        }
        if fields.total_hits != TrackTotalHits::Off {
            return Err(Error::metadata_unsupported(
                "this query does not support total_hits",
            ));
        }
        Ok(QueryResult::from_batches(
            self.execute_with_options(options).await?,
        ))
    }

    async fn execute_page_with_options(&self, options: QueryExecutionOptions) -> Result<QueryPage> {
        if self.request.base.pagination.is_none() {
            return Err(Error::InvalidInput {
                message: "execute_page() requires paginate(page_size) to be configured".to_string(),
            });
        }
        let result = self
            .execute_with_metadata(options, MetadataRequest::new())
            .await?;
        collect_query_page(result).await
    }

    async fn output_schema(&self) -> Result<SchemaRef> {
        self.output_schema_with_options(QueryExecutionOptions::default())
            .await
    }

    async fn output_schema_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SchemaRef> {
        options.validate_scan_memory_bounds()?;
        if self.request.base.pagination.is_some() {
            let query = AnyQuery::VectorQuery(self.request.clone());
            let _ = validate_pagination_request(&query)?;
            return self
                .parent
                .paginated_output_schema(&query, options)
                .await
                .map(result_schema);
        }
        if self.request.base.full_text_search.is_some() {
            return self.hybrid_output_schema(options).await;
        }
        let input = result_schema(self.create_plan(options).await?.schema());
        match self.single_search_rerank() {
            Some(rerank) => rerank.output_schema(&input).await,
            None => Ok(input),
        }
    }

    async fn explain_plan(&self, verbose: bool) -> Result<String> {
        if self.has_two_plans() {
            return self.hybrid_plan(Some(verbose), Default::default()).await;
        }
        let query = AnyQuery::VectorQuery(self.request.clone());
        self.parent.explain_plan(&query, verbose).await
    }

    async fn explain_plan_with_options(
        &self,
        verbose: bool,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        if self.has_two_plans() {
            return self.hybrid_plan(Some(verbose), options).await;
        }
        let query = AnyQuery::VectorQuery(self.request.clone());
        self.parent
            .explain_plan_with_options(&query, verbose, options)
            .await
    }

    async fn analyze_plan_with_options(&self, options: QueryExecutionOptions) -> Result<String> {
        if self.has_two_plans() {
            return self.hybrid_plan(None, options).await;
        }
        let query = AnyQuery::VectorQuery(self.request.clone());
        self.parent.analyze_plan(&query, options).await
    }
}

impl HasQuery for VectorQuery {
    fn mut_query(&mut self) -> &mut QueryRequest {
        &mut self.request.base
    }
}

fn take_occurrences(indices: &[u64]) -> HashMap<u64, usize> {
    let mut occurrences = HashMap::with_capacity(indices.len());
    for index in indices {
        *occurrences.entry(*index).or_insert(0) += 1;
    }
    occurrences
}

fn restore_take_batches(
    batch: RecordBatch,
    indices: &[u64],
    occurrences: &HashMap<u64, usize>,
    ordering_column: &str,
    drop_ordering_column: bool,
    preserve_order: bool,
    max_batch_length: usize,
) -> Result<impl Iterator<Item = Result<RecordBatch>> + use<>> {
    let actual_indices = batch
        .column_by_name(ordering_column)
        .ok_or_else(|| Error::Schema {
            message: format!(
                "take query result did not include ordering column '{ordering_column}'"
            ),
        })?;
    let actual_indices = match actual_indices.data_type() {
        DataType::UInt64 => actual_indices
            .as_primitive::<UInt64Type>()
            .values()
            .to_vec(),
        DataType::Int64 => actual_indices
            .as_primitive::<Int64Type>()
            .values()
            .iter()
            .map(|index| {
                u64::try_from(*index).map_err(|_| Error::Schema {
                    message: format!(
                        "take query ordering column '{ordering_column}' contained a negative index"
                    ),
                })
            })
            .collect::<Result<Vec<_>>>()?,
        data_type => {
            return Err(Error::Schema {
                message: format!(
                    "take query ordering column '{ordering_column}' had unsupported type {data_type}"
                ),
            });
        }
    };

    let mut desired_order = Vec::with_capacity(indices.len());
    if preserve_order {
        let ordering = actual_indices
            .iter()
            .copied()
            .enumerate()
            .map(|(position, index)| (index, position as u64))
            .collect::<HashMap<_, _>>();
        // Missing indices retain the filter-based behavior of returning no row.
        desired_order.extend(
            indices
                .iter()
                .filter_map(|index| ordering.get(index).copied()),
        );
    } else {
        // Unordered offset takes and explicitly sorted queries retain the lookup's
        // order while restoring the multiplicity of each matching row.
        for (position, index) in actual_indices.iter().enumerate() {
            if let Some(count) = occurrences.get(index) {
                desired_order.extend(std::iter::repeat_n(position as u64, *count));
            }
        }
    }

    let identity = desired_order.len() == batch.num_rows()
        && desired_order
            .iter()
            .enumerate()
            .all(|(index, desired)| *desired == index as u64);
    let projection = drop_ordering_column.then(|| {
        batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(i, field)| (field.name() != ordering_column).then_some(i))
            .collect::<Vec<_>>()
    });

    // Slice the *positions* before gathering, not the expanded RecordBatch.
    // A zero-copy slice of the latter retains every repeated payload in memory.
    // Zero means no explicit batch bound. Preserve a single empty lookup batch.
    let len = desired_order.len();
    let chunk_size = if max_batch_length == 0 {
        len.max(1)
    } else {
        max_batch_length
    };
    let positions = UInt64Array::from(desired_order);
    Ok((0..len.max(1)).step_by(chunk_size).map(move |start| {
        let size = chunk_size.min(len - start);
        let gathered = if identity {
            batch.slice(start, size)
        } else {
            arrow_select::take::take_record_batch(&batch, &positions.slice(start, size))?
        };
        // Project after gathering to preserve row counts for zero-column results.
        if let Some(columns) = &projection {
            Ok(gathered.project(columns)?)
        } else {
            Ok(gathered)
        }
    }))
}

#[cfg(test)]
fn restore_take_batch(
    batch: RecordBatch,
    indices: &[u64],
    ordering_column: &str,
    drop_ordering_column: bool,
    preserve_order: bool,
) -> Result<RecordBatch> {
    restore_take_batches(
        batch,
        indices,
        &take_occurrences(indices),
        ordering_column,
        drop_ordering_column,
        preserve_order,
        0,
    )?
    .next()
    .expect("unbounded take emits exactly one batch")
}

/// Restores the logical index occurrence sequence above the physical lookup plan.
///
/// The lookup plan returns each matching row at most once. For ordinary unordered
/// takes this operator expands each input batch incrementally and preserves the
/// lookup's partitioning. Ordered takes collect the distinct physical rows before
/// gathering requested occurrences in bounded batches. Pagination remains above it
/// so it applies to occurrences.
#[derive(Debug)]
struct TakeRestoreExec {
    input: Arc<dyn ExecutionPlan>,
    indices: Vec<u64>,
    occurrences: Arc<HashMap<u64, usize>>,
    ordering_column: String,
    drop_ordering_column: bool,
    preserve_order: bool,
    max_batch_length: usize,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl TakeRestoreExec {
    fn try_new(
        input: Arc<dyn ExecutionPlan>,
        indices: Vec<u64>,
        ordering_column: String,
        drop_ordering_column: bool,
        preserve_order: bool,
        max_batch_length: usize,
    ) -> Result<Self> {
        let schema = if drop_ordering_column {
            let schema = input.schema();
            let columns = schema
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(i, field)| (field.name() != &ordering_column).then_some(i))
                .collect::<Vec<_>>();
            Arc::new(schema.project(&columns)?)
        } else {
            input.schema()
        };
        let partition_count = if preserve_order {
            1
        } else {
            input.output_partitioning().partition_count()
        };
        let emission_type = if preserve_order {
            EmissionType::Final
        } else {
            EmissionType::Incremental
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(partition_count),
            emission_type,
            Boundedness::Bounded,
        ));

        Ok(Self {
            input,
            occurrences: Arc::new(take_occurrences(&indices)),
            indices,
            ordering_column,
            drop_ordering_column,
            preserve_order,
            max_batch_length,
            schema,
            properties,
        })
    }
}

impl DisplayAs for TakeRestoreExec {
    fn fmt_as(
        &self,
        _display_type: DisplayFormatType,
        formatter: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(
            formatter,
            "TakeRestoreExec: occurrences={}",
            self.indices.len()
        )
    }
}

impl ExecutionPlan for TakeRestoreExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }
    fn name(&self) -> &str {
        "TakeRestoreExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![!self.preserve_order]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "TakeRestoreExec expected one child, got {}",
                children.len()
            )));
        }
        let child = children.into_iter().next().unwrap();
        let plan = Self::try_new(
            child,
            self.indices.clone(),
            self.ordering_column.clone(),
            self.drop_ordering_column,
            self.preserve_order,
            self.max_batch_length,
        )
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(Arc::new(plan))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<datafusion_physical_plan::SendableRecordBatchStream> {
        let partition_count = self.input.output_partitioning().partition_count();
        if partition >= partition_count || (self.preserve_order && partition != 0) {
            return Err(DataFusionError::Internal(format!(
                "TakeRestoreExec cannot execute partition {partition}; input has {partition_count} partitions"
            )));
        }

        let input = self.input.execute(partition, context)?;
        let output_schema = self.schema.clone();
        let indices = self.indices.clone();
        let occurrences = self.occurrences.clone();
        let ordering_column = self.ordering_column.clone();
        let drop_ordering_column = self.drop_ordering_column;
        let preserve_order = self.preserve_order;
        let max_batch_length = self.max_batch_length;
        let lookup: Pin<Box<dyn futures::Stream<Item = DataFusionResult<RecordBatch>> + Send>> =
            if preserve_order {
                let input_schema = input.schema();
                Box::pin(stream::once(async move {
                    let batches = input.try_collect::<Vec<_>>().await?;
                    Ok(match batches.len() {
                        0 => RecordBatch::new_empty(input_schema),
                        1 => batches.into_iter().next().unwrap(),
                        _ => concat_batches(&input_schema, &batches)?,
                    })
                }))
            } else {
                Box::pin(input)
            };
        let stream = lookup
            .map(move |batch| -> DataFusionResult<_> {
                let restored = restore_take_batches(
                    batch?,
                    &indices,
                    &occurrences,
                    &ordering_column,
                    drop_ordering_column,
                    preserve_order,
                    max_batch_length,
                )
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
                Ok(stream::iter(restored.map(|batch| {
                    batch.map_err(|error| DataFusionError::External(Box::new(error)))
                })))
            })
            .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            stream,
        )))
    }

    fn supports_limit_pushdown(&self) -> bool {
        false
    }
}

/// A builder for LanceDB take queries.
///
/// See [`crate::Table::query`] for more details on queries
///
/// A `TakeQuery` is a query that is used to select a subset of rows
/// from a table using dataset offsets or row ids.
///
/// See [`ExecutableQuery`] for methods that can be used to execute
/// the query and retrieve results.
///
/// This query object can be reused to issue the same query multiple
/// times.
#[derive(Debug, Clone)]
pub struct TakeQuery {
    parent: Arc<dyn BaseTable>,
    request: QueryRequest,
}

struct TakeLookup {
    request: QueryRequest,
    indices: Vec<u64>,
    ordering_column: String,
    drop_ordering_column: bool,
    output_offset: usize,
    output_limit: Option<usize>,
    preserve_order: bool,
    output_projection: Option<Vec<(String, String)>>,
}

/// Take queries restore rows in the requested offset or row-id order, so an
/// explicit storage-order requirement cannot be honored. Check this before the
/// lookup strips the take selectors and hands the inner request to a scan.
pub(crate) fn validate_take_scan_in_order(request: &QueryRequest) -> Result<()> {
    if request.scan_in_order == Some(true) {
        return Err(Error::InvalidInput {
            message: "scan_in_order(true) conflicts with take by row id or offset, which \
                      defines its own result order"
                .to_string(),
        });
    }
    Ok(())
}

/// Check what needs no table, so that an invalid take fails before any I/O.
fn validate_take_request(request: &QueryRequest, preserve_order: bool) -> Result<()> {
    validate_take_scan_in_order(request)?;
    request.check_filter()?;
    // Row-id takes ignore the flag, see `prepare_take_lookup`.
    if request.take_row_ids.is_none()
        && (preserve_order || request.preserve_order)
        && request
            .order_by
            .as_ref()
            .is_some_and(|order_by| !order_by.is_empty())
    {
        return Err(Error::InvalidInput {
            message: "preserve_order cannot be combined with an explicit order_by".to_string(),
        });
    }
    Ok(())
}

impl TakeQuery {
    /// Bind this request to an independent snapshot of the same table.
    #[doc(hidden)]
    pub fn with_query_snapshot(mut self, snapshot: &crate::Table) -> Self {
        self.parent = snapshot.base_table().clone();
        self
    }

    /// Create a new `TakeQuery` that will return rows at the given offsets.
    ///
    /// See [`crate::Table::take_offsets`] for more details.
    pub fn from_offsets(parent: Arc<dyn BaseTable>, offsets: Vec<u64>) -> Self {
        Self {
            parent,
            request: Self::offsets_request(offsets),
        }
    }

    /// The request [`Self::from_offsets`] runs, for callers without a shared table.
    pub(crate) fn offsets_request(offsets: Vec<u64>) -> QueryRequest {
        let mut seen = HashSet::with_capacity(offsets.len());
        let in_list: Vec<Expr> = offsets
            .iter()
            .copied()
            .filter(|offset| seen.insert(*offset))
            .map(lit)
            .collect();
        QueryRequest {
            filter: Some(QueryFilter::Datafusion(
                col("_rowoffset").in_list(in_list, false),
            )),
            take_offsets: Some(offsets),
            ..Default::default()
        }
    }

    /// Create a new `TakeQuery` that will return rows with the given row ids.
    ///
    /// See [`crate::Table::take_row_ids`] for more details.
    pub fn from_row_ids(parent: Arc<dyn BaseTable>, row_ids: Vec<u64>) -> Self {
        let mut seen = HashSet::with_capacity(row_ids.len());
        let in_list = row_ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .map(lit)
            .collect();
        Self {
            parent,
            request: QueryRequest {
                filter: Some(QueryFilter::Datafusion(col(ROW_ID).in_list(in_list, false))),
                take_row_ids: Some(row_ids),
                ..Default::default()
            },
        }
    }

    /// Preserve the requested offset order when restoring duplicate occurrences.
    ///
    /// Found rows follow the input order, including repeated offsets. Missing
    /// non-negative offsets are omitted. This cannot be combined with an
    /// explicit `order_by`.
    pub fn preserve_order(mut self) -> Self {
        debug_assert!(self.request.take_offsets.is_some());
        self.request.preserve_order = true;
        self
    }

    async fn request_with_row_offset(
        parent: &dyn BaseTable,
        request: &QueryRequest,
    ) -> Result<(QueryRequest, String, bool)> {
        const ROW_OFFSET: &str = "_rowoffset";
        const INTERNAL_ROW_OFFSET: &str = "__lancedb_take_row_offset";

        let mut request = request.clone();
        // The physical lookup must not recursively restore occurrences. The
        // wrapper above this request owns that logical operation.
        request.take_offsets = None;
        // Lance's with_row_id moves the column to the end. An explicit
        // projection already fetches it at the requested position.
        if request.with_row_id && parent.as_any().is::<crate::table::NativeTable>() {
            let explicit_row_id = match &request.select {
                Select::Columns(names) => names.iter().any(|name| name == ROW_ID),
                Select::Dynamic(pairs) => pairs
                    .iter()
                    .any(|(name, expr)| name == ROW_ID && expr == ROW_ID),
                _ => false,
            };
            if explicit_row_id {
                request.with_row_id = false;
            }
        }
        let (ordering_column, drop_ordering_column) = match &mut request.select {
            Select::All => {
                let mut columns = parent
                    .schema()
                    .await?
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect::<Vec<_>>();
                columns.push(ROW_OFFSET.to_string());
                request.select = Select::Columns(columns);
                (ROW_OFFSET.to_string(), true)
            }
            Select::Columns(columns) => {
                if columns.iter().any(|column| column == ROW_OFFSET) {
                    (ROW_OFFSET.to_string(), false)
                } else {
                    columns.push(ROW_OFFSET.to_string());
                    (ROW_OFFSET.to_string(), true)
                }
            }
            Select::Dynamic(columns) => {
                let mut ordering_column = INTERNAL_ROW_OFFSET.to_string();
                while columns.iter().any(|(name, _)| name == &ordering_column) {
                    ordering_column.push('_');
                }
                columns.push((ordering_column.clone(), ROW_OFFSET.to_string()));
                (ordering_column, true)
            }
            Select::Expr(columns) => {
                let mut ordering_column = INTERNAL_ROW_OFFSET.to_string();
                while columns.iter().any(|(name, _)| name == &ordering_column) {
                    ordering_column.push('_');
                }
                columns.push((ordering_column.clone(), col(ROW_OFFSET)));
                (ordering_column, true)
            }
        };

        Ok((request, ordering_column, drop_ordering_column))
    }

    async fn prepare_take_lookup(
        parent: &dyn BaseTable,
        request: &QueryRequest,
        preserve_order: bool,
    ) -> Result<TakeLookup> {
        validate_take_request(request, preserve_order)?;
        let (indices, by_row_id) = match (&request.take_offsets, &request.take_row_ids) {
            (Some(indices), None) => (indices.clone(), false),
            (None, Some(indices)) => (indices.clone(), true),
            _ => {
                return Err(Error::InvalidInput {
                    message: "take lookup requires exactly one of take_offsets or take_row_ids"
                        .to_string(),
                });
            }
        };
        // The explicit flag only applies to offset takes. Row-id takes retain
        // their existing implicit ordering behavior: input order when no sort is
        // requested, and the explicit sort otherwise.
        let explicit_preserve_order = !by_row_id && (preserve_order || request.preserve_order);
        let preserve_order = if by_row_id {
            request.order_by.as_ref().is_none_or(Vec::is_empty)
        } else {
            explicit_preserve_order
        };
        let (mut request, ordering_column, drop_ordering_column, output_projection) = if by_row_id {
            let mut request = request.clone();
            let with_row_id = request.with_row_id;
            let mut names = match &request.select {
                Select::All => None,
                Select::Columns(names) => Some(names.clone()),
                Select::Dynamic(pairs) => {
                    Some(pairs.iter().map(|(name, _)| name.clone()).collect())
                }
                Select::Expr(pairs) => Some(pairs.iter().map(|(name, _)| name.clone()).collect()),
            };
            let selected_row_id = names
                .as_ref()
                .is_some_and(|names| names.iter().any(|name| name == ROW_ID));
            // with_row_id appends the metadata column, but Lance leaves an
            // existing projection alias named _rowid untouched. Rename that
            // alias during lookup so it cannot be mistaken for the real ID.
            let alias = if selected_row_id
                && matches!(request.select, Select::Dynamic(_) | Select::Expr(_))
            {
                let mut alias = "__lancedb_take_row_id".to_string();
                while names.as_ref().is_some_and(|names| names.contains(&alias)) {
                    alias.push('_');
                }
                Some(alias)
            } else {
                None
            };
            match &mut request.select {
                // Remote tables expose metadata through with_row_id, not
                // through the ordinary selected-column list.
                Select::Columns(columns) => columns.retain(|name| name != ROW_ID),
                Select::Dynamic(pairs) => {
                    if let Some(alias) = &alias {
                        for (name, _) in pairs.iter_mut().filter(|(name, _)| name == ROW_ID) {
                            *name = alias.clone();
                        }
                    }
                }
                Select::Expr(pairs) => {
                    if let Some(alias) = &alias {
                        for (name, _) in pairs.iter_mut().filter(|(name, _)| name == ROW_ID) {
                            *name = alias.clone();
                        }
                    }
                }
                Select::All => {}
            }
            if with_row_id && let Some(names) = &mut names {
                if let Some(position) = names.iter().position(|name| name == ROW_ID) {
                    names.remove(position);
                }
                names.push(ROW_ID.to_string());
            }
            let output_projection = if selected_row_id {
                names.map(|names| {
                    names
                        .into_iter()
                        .map(|name| {
                            let input_name = if name == ROW_ID {
                                alias.as_ref().unwrap_or(&name).clone()
                            } else {
                                name.clone()
                            };
                            (input_name, name)
                        })
                        .collect()
                })
            } else {
                None
            };
            let drop_row_id = alias.is_some() || (!with_row_id && !selected_row_id);
            request.with_row_id = true;
            (request, ROW_ID.to_string(), drop_row_id, output_projection)
        } else {
            let (request, column, drop_column) =
                Self::request_with_row_offset(parent, request).await?;
            (request, column, drop_column, None)
        };
        request.take_offsets = None;
        request.take_row_ids = None;
        // The lookup operates on distinct physical rows. Pagination is a logical
        // operation over occurrences and must be applied only after restoration.
        let output_offset = request.offset.take().unwrap_or_default();
        let output_limit = request.limit.take();

        Ok(TakeLookup {
            request,
            indices,
            ordering_column,
            drop_ordering_column,
            output_offset,
            output_limit,
            preserve_order,
            output_projection,
        })
    }

    fn wrap_take_plan(
        lookup: Arc<dyn ExecutionPlan>,
        indices: &[u64],
        ordering_column: String,
        drop_ordering_column: bool,
        pagination: (usize, Option<usize>),
        preserve_order: bool,
        max_batch_length: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (output_offset, output_limit) = pagination;
        let lookup = if preserve_order {
            Arc::new(CoalescePartitionsExec::new(lookup)) as Arc<dyn ExecutionPlan>
        } else {
            lookup
        };
        let restored: Arc<dyn ExecutionPlan> = Arc::new(TakeRestoreExec::try_new(
            lookup,
            indices.to_vec(),
            ordering_column,
            drop_ordering_column,
            preserve_order,
            max_batch_length,
        )?);

        if output_offset > 0 || output_limit.is_some() {
            Ok(Arc::new(GlobalLimitExec::new(
                restored,
                output_offset,
                output_limit,
            )))
        } else {
            Ok(restored)
        }
    }

    fn wrap_take_explanation(
        lookup: &str,
        occurrence_count: usize,
        output_offset: usize,
        output_limit: Option<usize>,
        preserve_order: bool,
    ) -> String {
        fn indent(plan: &str, spaces: usize) -> String {
            let indentation = " ".repeat(spaces);
            plan.lines()
                .map(|line| format!("{indentation}{line}"))
                .collect::<Vec<_>>()
                .join("\n")
        }

        let restored = if preserve_order {
            format!(
                "TakeRestoreExec: occurrences={occurrence_count}\n  CoalescePartitionsExec\n{}",
                indent(lookup, 4)
            )
        } else {
            format!(
                "TakeRestoreExec: occurrences={occurrence_count}\n{}",
                indent(lookup, 2)
            )
        };

        if output_offset > 0 || output_limit.is_some() {
            let fetch = output_limit
                .map(|limit| limit.to_string())
                .unwrap_or_else(|| "None".to_string());
            format!(
                "GlobalLimitExec: skip={output_offset}, fetch={fetch}\n{}",
                indent(&restored, 2)
            )
        } else {
            restored
        }
    }

    /// Convert the `TakeQuery` into a `QueryRequest`.
    pub fn into_request(self) -> QueryRequest {
        self.request
    }

    /// Return the current `QueryRequest` for the `TakeQuery`.
    pub fn current_request(&self) -> &QueryRequest {
        &self.request
    }

    /// Return only the specified columns.
    ///
    /// By default a query will return all columns from the table.  However, this can have
    /// a very significant impact on latency.  LanceDb stores data in a columnar fashion.  This
    /// means we can finely tune our I/O to select exactly the columns we need.
    ///
    /// As a best practice you should always limit queries to the columns that you need.
    ///
    /// You can also use this method to create new "dynamic" columns based on your existing columns.
    /// For example, you may not care about "a" or "b" but instead simply want "a + b".  This is often
    /// seen in the SELECT clause of an SQL query (e.g. `SELECT a+b FROM my_table`).
    ///
    /// To create dynamic columns use [`Select::Dynamic`] (it might be easier to create this with the
    /// helper method [`Select::dynamic`]).  A column will be returned for each tuple provided.  The
    /// first value in that tuple provides the name of the column.  The second value in the tuple is
    /// an SQL string used to specify how the column is calculated.
    ///
    /// For example, an SQL query might state `SELECT a + b AS combined, c`.  The equivalent
    /// input to [`Select::dynamic`] would be `&[("combined", "a + b"), ("c", "c")]`.
    ///
    /// Columns will always be returned in the order given, even if that order is different than
    /// the order used when adding the data.
    pub fn select(mut self, selection: Select) -> Self {
        self.request.select = selection;
        self
    }

    /// Return the `_rowid` meta column from the Table.
    pub fn with_row_id(mut self) -> Self {
        self.request.with_row_id = true;
        self
    }
}

pub(crate) async fn create_take_plan(
    parent: &dyn BaseTable,
    request: &QueryRequest,
    options: QueryExecutionOptions,
    preserve_order: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    options.validate_scan_memory_bounds()?;
    let snapshot;
    let mut parent = parent;
    if let Some(mut native) = parent.as_any().downcast_ref::<crate::table::NativeTable>() {
        validate_take_request(request, preserve_order)?;
        // The direct take and the lookup below each check for a new version.
        // Run both on one snapshot. Like the direct take, leave tables with
        // QueryTable pushdown alone.
        if native.dataset.checks_version_on_read()
            && !native
                .pushdown_operations
                .contains(&NamespaceClientPushdownOperation::QueryTable)
        {
            snapshot = native.with_dataset(native.dataset.new_query_snapshot().await?);
            native = &snapshot;
            parent = native;
        }
        if let Some(plan) = crate::table::query::direct_take::try_create_direct_take_plan(
            native,
            request,
            &options,
            preserve_order,
        )
        .await?
        {
            return Ok(plan);
        }
    } else {
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
    }
    let TakeLookup {
        request,
        indices,
        ordering_column,
        drop_ordering_column,
        output_offset,
        output_limit,
        preserve_order,
        output_projection,
    } = TakeQuery::prepare_take_lookup(parent, request, preserve_order).await?;
    let max_batch_length = options.max_batch_length as usize;
    let lookup_options = if preserve_order {
        options.without_output_batch_length_limit()
    } else {
        options
    };
    let lookup = parent
        .create_plan(&AnyQuery::Query(request), lookup_options)
        .await?;

    let plan = TakeQuery::wrap_take_plan(
        lookup,
        &indices,
        ordering_column,
        drop_ordering_column,
        (output_offset, output_limit),
        preserve_order,
        max_batch_length,
    )?;
    if let Some(projection) = output_projection {
        let schema = plan.schema();
        let expressions = projection
            .into_iter()
            .map(|(input, output)| Ok((physical_col(&input, &schema)?, output)))
            .collect::<DataFusionResult<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(expressions, plan)?))
    } else {
        Ok(plan)
    }
}

pub(crate) async fn explain_take_plan(
    parent: &dyn BaseTable,
    request: &QueryRequest,
    verbose: bool,
    preserve_order: bool,
) -> Result<String> {
    explain_take_plan_with_options(
        parent,
        request,
        verbose,
        preserve_order,
        QueryExecutionOptions::default(),
    )
    .await
}

pub(crate) async fn explain_take_plan_with_options(
    parent: &dyn BaseTable,
    request: &QueryRequest,
    verbose: bool,
    preserve_order: bool,
    options: QueryExecutionOptions,
) -> Result<String> {
    options.validate_scan_memory_bounds()?;
    if let Some(native) = parent.as_any().downcast_ref::<crate::table::NativeTable>() {
        validate_take_scan_in_order(request)?;
        if let Some(plan) = crate::table::query::direct_take::try_create_direct_take_plan(
            native,
            request,
            &options,
            preserve_order,
        )
        .await?
        {
            return Ok(
                datafusion_physical_plan::display::DisplayableExecutionPlan::new(plan.as_ref())
                    .indent(verbose)
                    .to_string(),
            );
        }
    } else {
        options.reject_scan_memory_bounds_for(
            "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
        )?;
    }
    let TakeLookup {
        request,
        indices,
        output_offset,
        output_limit,
        preserve_order,
        output_projection,
        ..
    } = TakeQuery::prepare_take_lookup(parent, request, preserve_order).await?;
    let lookup = parent
        .explain_plan_with_options(&AnyQuery::Query(request), verbose, options)
        .await?;
    let explanation = TakeQuery::wrap_take_explanation(
        &lookup,
        indices.len(),
        output_offset,
        output_limit,
        preserve_order,
    );
    if output_projection.is_some() {
        Ok(format!(
            "ProjectionExec\n{}",
            explanation
                .lines()
                .map(|line| format!("  {line}"))
                .collect::<Vec<_>>()
                .join("\n")
        ))
    } else {
        Ok(explanation)
    }
}

pub(crate) async fn prepare_take_request(
    parent: &dyn BaseTable,
    request: &QueryRequest,
) -> Result<QueryRequest> {
    Ok(TakeQuery::prepare_take_lookup(parent, request, false)
        .await?
        .request)
}

impl HasQuery for TakeQuery {
    fn mut_query(&mut self) -> &mut QueryRequest {
        &mut self.request
    }
}

impl ExecutableQuery for TakeQuery {
    async fn create_plan(&self, options: QueryExecutionOptions) -> Result<Arc<dyn ExecutionPlan>> {
        options.validate_scan_memory_bounds()?;
        if self.parent.as_native().is_none() {
            options.reject_scan_memory_bounds_for(
                "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
            )?;
        }
        if self.request.pagination.is_some() {
            let _ = validate_pagination_request(&AnyQuery::Query(self.request.clone()))?;
            return Err(Error::pagination_unsupported(
                "take queries do not support cursor pagination",
            ));
        }
        if self.request.has_take() {
            return create_take_plan(
                self.parent.as_ref(),
                &self.request,
                options,
                self.request.preserve_order,
            )
            .await;
        }

        let req = AnyQuery::Query(self.request.clone());
        self.parent.clone().create_plan(&req, options).await
    }

    async fn execute_with_options(
        &self,
        options: QueryExecutionOptions,
    ) -> Result<SendableRecordBatchStream> {
        options.validate_scan_memory_bounds()?;
        if self.parent.as_native().is_none() {
            options.reject_scan_memory_bounds_for(
                "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
            )?;
        }
        if self.request.pagination.is_some() {
            return Err(Error::InvalidInput {
                message: "paginated queries require execute_page() or execute_with_metadata() to receive next_page_token".to_string(),
            });
        }
        if self.request.has_take() {
            let plan = self.create_plan(options.clone()).await?;
            let inner = execute_plan(plan, Default::default())?;
            let inner = MaxBatchLengthStream::new_boxed(inner, options.max_batch_length as usize);
            let inner = if let Some(timeout) = options.timeout {
                TimeoutStream::new_boxed(inner, timeout)
            } else {
                inner
            };
            return Ok(DatasetRecordBatchStream::new(inner).into());
        }

        let query = AnyQuery::Query(self.request.clone());
        Ok(SendableRecordBatchStream::from(
            self.parent.clone().query(&query, options).await?,
        ))
    }

    async fn execute_with_metadata(
        &self,
        options: QueryExecutionOptions,
        fields: MetadataRequest,
    ) -> Result<QueryResult> {
        if self.request.pagination.is_some() {
            let _ = validate_pagination_request(&AnyQuery::Query(self.request.clone()))?;
            return Err(Error::pagination_unsupported(
                "take queries do not support cursor pagination",
            ));
        }
        if fields.total_hits != TrackTotalHits::Off {
            return Err(Error::metadata_unsupported(
                "this query does not support total_hits",
            ));
        }
        Ok(QueryResult::from_batches(
            self.execute_with_options(options).await?,
        ))
    }

    async fn execute_page_with_options(&self, options: QueryExecutionOptions) -> Result<QueryPage> {
        if self.request.pagination.is_none() {
            return Err(Error::InvalidInput {
                message: "execute_page() requires paginate(page_size) to be configured".to_string(),
            });
        }
        let result = self
            .execute_with_metadata(options, MetadataRequest::new())
            .await?;
        collect_query_page(result).await
    }

    async fn explain_plan(&self, verbose: bool) -> Result<String> {
        self.explain_plan_with_options(verbose, QueryExecutionOptions::default())
            .await
    }

    async fn explain_plan_with_options(
        &self,
        verbose: bool,
        options: QueryExecutionOptions,
    ) -> Result<String> {
        options.validate_scan_memory_bounds()?;
        if self.parent.as_native().is_none() {
            options.reject_scan_memory_bounds_for(
                "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
            )?;
        }
        if self.request.pagination.is_some() {
            let _ = validate_pagination_request(&AnyQuery::Query(self.request.clone()))?;
            return Err(Error::pagination_unsupported(
                "take queries do not support cursor pagination",
            ));
        }
        if self.request.has_take() {
            return explain_take_plan_with_options(
                self.parent.as_ref(),
                &self.request,
                verbose,
                self.request.preserve_order,
                options,
            )
            .await;
        }

        let query = AnyQuery::Query(self.request.clone());
        self.parent
            .explain_plan_with_options(&query, verbose, options)
            .await
    }

    async fn analyze_plan_with_options(&self, options: QueryExecutionOptions) -> Result<String> {
        options.validate_scan_memory_bounds()?;
        if self.parent.as_native().is_none() || self.parent.analyze_plan_is_remote() {
            options.reject_scan_memory_bounds_for(
                "LanceDB Enterprise (remote) tables; scan memory bounds apply only to local Embedded scans",
            )?;
        }
        if self.request.pagination.is_some() {
            let _ = validate_pagination_request(&AnyQuery::Query(self.request.clone()))?;
            return Err(Error::pagination_unsupported(
                "take queries do not support cursor pagination",
            ));
        }
        if self.request.has_take() {
            if self.parent.analyze_plan_is_remote() {
                let request = prepare_take_request(self.parent.as_ref(), &self.request).await?;
                // Remote analysis is owned by the service. The current wire
                // request represents only the distinct-row lookup, so return
                // the service report unchanged instead of fabricating metrics
                // for client-side restoration operators.
                return self
                    .parent
                    .analyze_plan(&AnyQuery::Query(request), options)
                    .await;
            }

            let plan = self.create_plan(options).await?;
            execute_plan(plan.clone(), Default::default())?
                .try_collect::<Vec<_>>()
                .await?;
            return Ok(format_analyzed_plan(plan));
        }

        let query = AnyQuery::Query(self.request.clone());
        self.parent.analyze_plan(&query, options).await
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use super::*;
    use arrow::{
        array::downcast_array,
        compute::concat_batches,
        datatypes::{Int8Type, Int32Type, UInt8Type},
    };
    use arrow_array::{
        ArrayRef, FixedSizeListArray, Float32Array, Int8Array, Int32Array, RecordBatch,
        RecordBatchIterator, StringArray, StructArray, UInt8Array, cast::AsArray,
        types::Float32Type,
    };
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use datafusion_physical_plan::display::DisplayableExecutionPlan;
    use futures::{StreamExt, TryStreamExt};
    use lance::{dataset::WriteParams, io::StorageParams};
    use lance_io::{assert_io_eq, utils::tracking_store::IOTracker};
    use lance_testing::datagen::{BatchGenerator, IncrementingInt32, RandomVector};
    use rand::seq::IndexedRandom;
    use tempfile::tempdir;

    use crate::rerankers::{
        ReturnScore, linear_combination::LinearCombinationReranker, mrr::MRRReranker,
    };
    use crate::{Table, connect, database::CreateTableMode, index::Index, table::WriteOptions};

    #[test]
    fn test_dyn_array_query_vector_casts_float64_to_float32() {
        let array = Float64Array::from(vec![0.1, 0.2]);

        let query_vector = (&array as &dyn Array)
            .to_query_vector(&DataType::Float32, "default")
            .unwrap();

        assert_eq!(
            query_vector
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap(),
            &Float32Array::from(vec![0.1, 0.2])
        );
    }

    #[test]
    fn test_dyn_array_query_vector_round_trips_same_type() {
        let array = Float64Array::from(vec![0.1, 0.2]);

        let query_vector = (&array as &dyn Array)
            .to_query_vector(&DataType::Float64, "default")
            .unwrap();

        assert_eq!(
            query_vector
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap(),
            &array
        );
    }

    #[test]
    fn test_dyn_array_query_vector_matches_arc_error() {
        let array = Float64Array::from(vec![0.1, 0.2]);
        let arc_array: Arc<dyn Array> = Arc::new(array.clone());

        let dyn_error = (&array as &dyn Array)
            .to_query_vector(&DataType::Utf8, "default")
            .unwrap_err();
        let arc_error = arc_array
            .to_query_vector(&DataType::Utf8, "default")
            .unwrap_err();

        assert_eq!(dyn_error.to_string(), arc_error.to_string());
    }

    #[tokio::test]
    async fn test_nearest_to_dyn_array_casts_float64_query_vector() {
        let conn = connect("memory://dyn_array_query_vector")
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("my_table", make_non_empty_batches())
            .execute()
            .await
            .unwrap();
        let query_vector = Float64Array::from(vec![0.1; 4]);

        let batches = table
            .query()
            .nearest_to(&query_vector as &dyn Array)
            .unwrap()
            .limit(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }

    #[tokio::test]
    async fn test_query_vector_non_finite() {
        let conn = connect("memory://non_finite_vectors")
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table("my_table", make_test_batches())
            .execute()
            .await
            .unwrap();
        let assert_invalid = |result: Result<VectorQuery>| {
            let err = result.unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }));
            assert!(err.to_string().contains("only finite values"));
        };

        // Float64 values can be finite before conversion but overflow Float32.
        for value in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MAX,
            f64::MIN,
        ] {
            assert_invalid(table.query().nearest_to(&[0.1, value as f32]));
            assert_invalid(table.query().nearest_to(vec![0.1, value]));
            assert_invalid(
                table
                    .query()
                    .nearest_to(&[0.1, 0.2])
                    .unwrap()
                    .add_query_vector(vec![0.1, value]),
            );

            let arrays: [Arc<dyn Array>; 3] = [
                Arc::new(Float16Array::from(vec![
                    f16::from_f32(0.1),
                    f16::from_f64(value),
                ])),
                Arc::new(Float32Array::from(vec![0.1, value as f32])),
                Arc::new(Float64Array::from(vec![0.1, value])),
            ];
            for array in arrays {
                assert_invalid(table.query().nearest_to(array.clone()));
                assert_invalid(
                    table
                        .query()
                        .nearest_to(&[0.1, 0.2])
                        .unwrap()
                        .add_query_vector(array),
                );
            }
        }

        table
            .query()
            .nearest_to(&[f32::MIN, f32::MAX])
            .unwrap()
            .add_query_vector(&[0.0, -0.0])
            .unwrap();
    }

    #[tokio::test]
    async fn test_rejects_null_elements_in_query_vector() {
        let batches = make_test_batches();
        let conn = connect("memory://foo").execute().await.unwrap();
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();

        let assert_null_rejected = |res: Result<VectorQuery>| {
            let err = res.expect_err("expected null query vector to fail");
            assert!(
                matches!(err, Error::InvalidInput { ref message } if message.contains("null")),
                "expected InvalidInput mentioning null, got {err:?}"
            );
        };

        let arrays: [Arc<dyn Array>; 3] = [
            Arc::new(Float16Array::from(vec![Some(f16::from_f32(1.0)), None])),
            Arc::new(Float32Array::from(vec![Some(1.0_f32), None])),
            Arc::new(Float64Array::from(vec![Some(1.0_f64), None])),
        ];
        for array in arrays {
            assert_null_rejected(table.vector_search(array.clone()));
            assert_null_rejected(table.query().nearest_to(array.clone()));
            assert_null_rejected(
                table
                    .vector_search(&[1.0_f32, 2.0])
                    .unwrap()
                    .add_query_vector(array),
            );
        }

        let f32_with_null = Float32Array::from(vec![Some(1.0_f32), None]);
        assert_null_rejected(table.vector_search(&f32_with_null as &dyn Array));
    }

    #[tokio::test]
    async fn test_setters_getters() {
        let batches = make_test_batches();
        let conn = connect("memory://foo").execute().await.unwrap();
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();

        let vector = Float32Array::from_iter_values([0.1, 0.2]);
        let query = table.query().nearest_to(&[0.1, 0.2]).unwrap();
        assert_eq!(query.request.nprobes, None);
        assert_eq!(query.request.minimum_nprobes, None);
        assert_eq!(query.request.maximum_nprobes, None);
        assert_eq!(query.request.search_effort, None);

        let effort_query = query
            .clone()
            .nprobes(20)
            .unwrap()
            .search_effort(0.5)
            .unwrap();
        assert_eq!(effort_query.request.search_effort, Some(0.5));
        assert_eq!(effort_query.request.nprobes, Some(20));
        assert_eq!(effort_query.request.minimum_nprobes, None);
        assert_eq!(effort_query.request.maximum_nprobes, None);
        assert_eq!(
            effort_query
                .search_effort(None)
                .unwrap()
                .request
                .search_effort,
            None
        );
        assert_eq!(
            *query
                .request
                .query_vector
                .first()
                .unwrap()
                .as_ref()
                .as_primitive(),
            vector
        );

        let minimum_only_query = query.clone().minimum_nprobes(20).unwrap();
        assert_eq!(minimum_only_query.request.minimum_nprobes, Some(20));
        assert_eq!(minimum_only_query.request.maximum_nprobes, None);

        let maximum_only_query = query.maximum_nprobes(Some(20)).unwrap();
        assert_eq!(maximum_only_query.request.minimum_nprobes, None);
        assert_eq!(maximum_only_query.request.maximum_nprobes, Some(20));

        let explicitly_unbounded_query = table
            .query()
            .nearest_to(&[0.1, 0.2])
            .unwrap()
            .nprobes(20)
            .unwrap()
            .maximum_nprobes(None)
            .unwrap();
        assert_eq!(explicitly_unbounded_query.request.nprobes, Some(20));
        assert_eq!(explicitly_unbounded_query.request.maximum_nprobes, Some(0));

        let bounded_query = table
            .query()
            .nearest_to(&[0.1, 0.2])
            .unwrap()
            .minimum_nprobes(5)
            .unwrap()
            .nprobes(20)
            .unwrap();
        assert_eq!(bounded_query.request.nprobes, Some(20));
        assert_eq!(bounded_query.request.minimum_nprobes, Some(5));
        assert_eq!(bounded_query.request.maximum_nprobes, None);

        let new_vector = Float32Array::from_iter_values([9.8, 8.7]);

        let query = table
            .query()
            .limit(100)
            .offset(1)
            .nearest_to(&[9.8, 8.7])
            .unwrap()
            .nprobes(20)
            .unwrap()
            .postfilter()
            .distance_type(DistanceType::Cosine)
            .approx_mode(ApproxMode::Accurate)
            .refine_factor(999);

        assert_eq!(
            *query
                .request
                .query_vector
                .first()
                .unwrap()
                .as_ref()
                .as_primitive(),
            new_vector
        );
        assert_eq!(query.request.base.limit.unwrap(), 100);
        assert_eq!(query.request.base.offset.unwrap(), 1);
        assert_eq!(query.request.nprobes, Some(20));
        assert_eq!(query.request.minimum_nprobes, None);
        assert_eq!(query.request.maximum_nprobes, None);
        assert!(query.request.use_index);
        assert_eq!(query.request.distance_type, Some(DistanceType::Cosine));
        assert_eq!(query.request.approx_mode, Some(ApproxMode::Accurate));
        assert_eq!(query.request.refine_factor, Some(999));
    }

    #[tokio::test]
    async fn test_nprobes_validation() {
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("my_table", make_test_batches())
            .execute()
            .await
            .unwrap();
        let query = table.query().nearest_to(&[0.1, 0.2]).unwrap();

        assert!(matches!(
            query.clone().nprobes(0),
            Err(Error::InvalidInput { message }) if message == "nprobes must be greater than 0"
        ));

        // Legacy probe counts remain independent until Lance resolves them.
        let mut query = query;
        for nprobes in [30, 1, 50] {
            query = query.nprobes(nprobes).unwrap();
            assert_eq!(query.request.nprobes, Some(nprobes));
            assert_eq!(query.request.minimum_nprobes, None);
            assert_eq!(query.request.maximum_nprobes, None);
        }
    }

    #[test]
    fn test_approx_mode_serde_parse_default_and_display() {
        assert_eq!(ApproxMode::default(), ApproxMode::Normal);
        assert_eq!(
            serde_json::to_string(&ApproxMode::Fast).unwrap(),
            "\"fast\""
        );
        assert_eq!(
            serde_json::from_str::<ApproxMode>("\"accurate\"").unwrap(),
            ApproxMode::Accurate
        );
        assert_eq!("normal".parse::<ApproxMode>().unwrap(), ApproxMode::Normal);
        assert_eq!(ApproxMode::try_from("FAST").unwrap(), ApproxMode::Fast);
        assert_eq!(ApproxMode::Accurate.to_string(), "accurate");
        assert!(ApproxMode::try_from("invalid").is_err());
    }

    #[tokio::test]
    async fn test_vector_query_approx_mode_builder() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");
        let uri = dataset_path.to_str().unwrap();

        let conn = connect(uri).execute().await.unwrap();
        let table = conn
            .create_table("my_table", make_test_batches())
            .execute()
            .await
            .unwrap();

        let query = table
            .query()
            .nearest_to(&[0.1, 0.2])
            .unwrap()
            .approx_mode(ApproxMode::Fast);

        assert_eq!(query.request.approx_mode, Some(ApproxMode::Fast));
    }

    #[tokio::test]
    async fn test_execute() {
        let batches = make_non_empty_batches();
        let conn = connect("memory://foo").execute().await.unwrap();
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();

        let query = table
            .query()
            .limit(10)
            .only_if("id % 2 == 0")
            .nearest_to(&[0.1; 4])
            .unwrap()
            .postfilter();
        let result = query.execute().await;
        let mut stream = result.expect("should have result");
        let mut num_rows = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.expect("should be Ok");
            let ids: &Int32Array = batch["id"].as_primitive();
            assert!(ids.iter().all(|id| id.unwrap() % 2 == 0));
            num_rows += batch.num_rows();
        }
        assert!(num_rows <= 10);

        let query = table
            .query()
            .limit(10)
            .only_if(String::from("id % 2 == 0"))
            .nearest_to(&[0.1; 4])
            .unwrap();
        let result = query.execute().await;
        let mut stream = result.expect("should have result");
        // should only have one batch

        while let Some(batch) = stream.next().await {
            // pre filter should return 10 rows
            assert_eq!(batch.expect("should be Ok").num_rows(), 10);
        }

        let query = table
            .query()
            .limit(10)
            .offset(1)
            .only_if(String::from("id % 2 == 0"))
            .nearest_to(&[0.1; 4])
            .unwrap();
        let result = query.execute().await;
        let mut stream = result.expect("should have result");
        // should only have one batch
        while let Some(batch) = stream.next().await {
            // pre filter should return 10 rows
            assert_eq!(batch.expect("should be Ok").num_rows(), 10);
        }
    }

    #[tokio::test]
    async fn test_limit_usize_max() {
        let conn = connect("memory://foo").execute().await.unwrap();
        let table = conn
            .create_table("my_table", make_non_empty_batches())
            .execute()
            .await
            .unwrap();
        let expected = table.count_rows(None).await.unwrap();

        let batches: Vec<RecordBatch> = table
            .query()
            .limit(usize::MAX)
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(num_rows, expected);

        let batches: Vec<RecordBatch> = table
            .query()
            .limit(usize::MAX)
            .offset(1)
            .nearest_to(&[0.1; 4])
            .unwrap()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(num_rows, expected - 1);
    }

    #[tokio::test]
    async fn test_indexed_vector_limit_usize_max() {
        use crate::index::vector::IvfFlatIndexBuilder;

        let conn = connect("memory://indexed_limit").execute().await.unwrap();
        let table = conn
            .create_table("vectors", make_non_empty_batches())
            .execute()
            .await
            .unwrap();
        table
            .create_index(
                &["vector"],
                Index::IvfFlat(IvfFlatIndexBuilder::default().num_partitions(1)),
            )
            .execute()
            .await
            .unwrap();
        let expected = table.count_rows(None).await.unwrap();

        for limit in [expected, i64::MAX as usize, usize::MAX] {
            for offset in [0, 1, usize::MAX] {
                for (bypass, refine_factor) in [(false, None), (false, Some(2)), (true, None)] {
                    let query = table
                        .query()
                        .limit(limit)
                        .offset(offset)
                        .nearest_to(&[0.1; 4])
                        .unwrap();
                    let query = if bypass {
                        query.bypass_vector_index()
                    } else {
                        query
                    };
                    let query = if let Some(factor) = refine_factor {
                        query.refine_factor(factor)
                    } else {
                        query
                    };
                    let batches: Vec<RecordBatch> =
                        query.execute().await.unwrap().try_collect().await.unwrap();
                    assert_eq!(
                        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                        expected.saturating_sub(offset),
                        "limit={limit}, offset={offset}, bypass={bypass}, refine={refine_factor:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn test_empty_vector_limit_usize_max() {
        let conn = connect("memory://empty_limit").execute().await.unwrap();
        let table = conn
            .create_table("vectors", make_test_batches())
            .execute()
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = table
            .query()
            .limit(usize::MAX)
            .nearest_to(&[0.1; 128])
            .unwrap()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    }

    #[tokio::test]
    async fn test_fts_limit_usize_max_with_offset() {
        let conn = connect("memory://fts_limit").execute().await.unwrap();
        let data = RecordBatch::try_from_iter([(
            "text",
            Arc::new(StringArray::from_iter_values((0..32).map(|_| "hello")))
                as arrow_array::ArrayRef,
        )])
        .unwrap();
        let table = conn
            .create_table("documents", data)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        for limit in [32, i64::MAX as usize, usize::MAX] {
            for offset in [0, 1, i64::MAX as usize, usize::MAX] {
                let batches: Vec<RecordBatch> = table
                    .query()
                    .full_text_search(FullTextSearchQuery::new("hello".into()))
                    .limit(limit)
                    .offset(offset)
                    .execute()
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    32usize.saturating_sub(offset),
                    "limit={limit}, offset={offset}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_repeated_only_if_combines_with_and() {
        use crate::expr::{col, lit};

        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");
        let uri = dataset_path.to_str().unwrap();

        let conn = connect(uri).execute().await.unwrap();
        let table = conn
            .create_table("my_table", make_non_empty_batches())
            .execute()
            .await
            .unwrap();

        let query = table.query().only_if("id > 0").only_if("id < 100");
        match &query.request.filter {
            Some(QueryFilter::Sql(sql)) => assert_eq!(sql, "(id > 0) AND (id < 100)"),
            other => panic!("expected combined SQL filter, got {other:?}"),
        }

        // A single filter is left untouched.
        let query = table.query().only_if("id > 0");
        match &query.request.filter {
            Some(QueryFilter::Sql(sql)) => assert_eq!(sql, "id > 0"),
            other => panic!("expected single SQL filter, got {other:?}"),
        }

        // Expression filters are combined with a logical AND as well.
        let query = table
            .query()
            .only_if_expr(col("id").gt(lit(0i32)))
            .only_if_expr(col("id").lt(lit(100i32)));
        match &query.request.filter {
            Some(QueryFilter::Datafusion(expr)) => {
                assert_eq!(
                    expr,
                    &col("id").gt(lit(0i32)).and(col("id").lt(lit(100i32)))
                );
            }
            other => panic!("expected combined Datafusion filter, got {other:?}"),
        }

        // Mixing an SQL string filter with an expression filter lowers the
        // expression to SQL and combines them as SQL strings.
        let query = table
            .query()
            .only_if("id > 0")
            .only_if_expr(col("id").lt(lit(100i32)));
        match &query.request.filter {
            Some(QueryFilter::Sql(sql)) => {
                let expected = format!(
                    "(id > 0) AND ({})",
                    crate::expr::expr_to_sql_string(&col("id").lt(lit(100i32))).unwrap()
                );
                assert_eq!(sql, &expected);
            }
            other => panic!("expected combined SQL filter, got {other:?}"),
        }
        assert!(query.request.check_filter().is_ok());
        // The combined filter executes without error.
        query.execute().await.unwrap();
    }

    #[tokio::test]
    async fn test_expr_filter_matches_its_sql_form_on_float32() {
        use crate::expr::{col, expr_cast, expr_to_sql_string, lit};

        let conn = connect("memory://").execute().await.unwrap();
        let batch = arrow_array::record_batch!(("c", Float32, [0.1, 0.3, 0.9])).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        for (expr, expected) in [
            (col("c").gt(lit(0.3)), 1),
            (lit(0.3).lt(col("c")), 1),
            (col("c").in_list(vec![lit(0.1), lit(0.3)], false), 2),
            // An explicit cast still compares in Float64.
            (expr_cast(col("c"), DataType::Float64).gt(lit(0.3)), 2),
        ] {
            let sql = expr_to_sql_string(&expr).unwrap();
            for query in [
                table.query().only_if(&sql),
                table.query().only_if_expr(expr),
            ] {
                let stream = query.execute().await.unwrap();
                let batches = stream.try_collect::<Vec<_>>().await.unwrap();
                let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(rows, expected, "{sql}");
            }
        }
    }

    #[tokio::test]
    async fn test_expr_filter_matches_its_sql_form_on_timestamps() {
        use crate::expr::{col, expr_to_sql_string, lit};
        use arrow_array::{TimestampMillisecondArray, TimestampSecondArray, UInt8Array};
        use datafusion_common::ScalarValue;
        use datafusion_expr::cast;
        use datafusion_functions::core::coalesce;

        // 09:00, 10:00 and 15:00 on 1970-01-01, without a timezone and in New York.
        let seconds = TimestampSecondArray::from(vec![32_400, 36_000, 54_000]);
        let new_york = TimestampMillisecondArray::from(vec![50_400_000, 54_000_000, 72_000_000])
            .with_timezone("America/New_York");
        let columns: [(&str, arrow_array::ArrayRef); 4] = [
            ("s", Arc::new(seconds)),
            ("u", Arc::new(UInt8Array::from(vec![255, 1, 1]))),
            ("ny", Arc::new(new_york)),
            ("c", Arc::new(Float32Array::from(vec![0.3, 0.3, 0.9]))),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        let index = Index::BTree(Default::default());
        table.create_index(&["s"], index).execute().await.unwrap();

        let micros = |value| lit(ScalarValue::TimestampMicrosecond(Some(value), None));
        let ten = micros(36_000_000_000);
        let half_past = micros(36_000_500_000);
        for (expr, expected) in [
            (col("s").eq(ten.clone()), 1),
            (col("s").eq(half_past.clone()), 0),
            (half_past.clone().gt(col("s")), 2),
            (
                col("s").between(half_past.clone(), micros(54_000_000_000)),
                1,
            ),
            (
                col("s").in_list(vec![ten.clone(), half_past.clone()], false),
                1,
            ),
            (col("ny").eq(ten.clone()), 1),
            (col("ny").lt(half_past.clone()), 2),
            // The other literals are resolved as without a timestamp: 1 stays wide,
            // so 255 + 1 does not wrap, and 0.3 becomes a Float32.
            (
                (col("u") + lit(1_i64)).lt(cast(col("s"), DataType::Int64) - lit(32_145_i64)),
                2,
            ),
            (
                col("c").in_list(vec![lit(0.3), cast(col("s"), DataType::Float32)], false),
                2,
            ),
            (
                coalesce().call(vec![
                    col("s").eq(half_past).or(col("c").gt(lit(0.3))),
                    lit(false),
                ]),
                1,
            ),
        ] {
            let sql = expr_to_sql_string(&expr).unwrap();
            for query in [
                table.query().only_if(&sql),
                table.query().only_if_expr(expr),
            ] {
                let stream = query.execute().await.unwrap();
                let batches = stream.try_collect::<Vec<_>>().await.unwrap();
                let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(rows, expected, "{sql}");
            }
        }

        let query = table.query().only_if_expr(col("s").eq(ten));
        let plan = query.explain_plan(true).await.unwrap();
        assert!(plan.contains("ScalarIndexQuery"), "{plan}");
    }

    #[tokio::test]
    async fn test_expr_functions_match_their_sql_form() {
        use crate::expr::{col, expr_to_sql_string, func, lit};
        use arrow_array::cast::AsArray;
        use datafusion_common::ScalarValue;

        let conn = connect("memory://").execute().await.unwrap();
        let batch = arrow_array::record_batch!(
            ("s", Utf8, [Some("one"), Some("three"), None]),
            ("n", Int64, [1, 2, 3]),
            ("c", Float64, [0.4, 1.4, 2.6])
        )
        .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        let call = |name: &str, args: Vec<datafusion_expr::Expr>| func(name, args).unwrap();
        let key = "it's";
        let pair = || call("make_array", vec![col("n"), lit(2_i64)]);
        let row = || call("named_struct", vec![lit(key), col("n")]);
        let entries = || {
            let keys = call("make_array", vec![lit(key), lit("other")]);
            call("map", vec![keys, pair()])
        };
        for (expr, sql, expected) in [
            (
                call("coalesce", vec![col("s"), lit("none")]).eq(lit("none")),
                "coalesce(s, 'none') = 'none'",
                1,
            ),
            (
                call("LENGTH", vec![col("s")]).gt(lit(3)),
                "LENGTH(s) > 3",
                1,
            ),
            (
                call("round", vec![col("c")]).gt_eq(lit(1.0)),
                "round(c) >= 1.0",
                2,
            ),
            (
                call(
                    "cast_to_type",
                    vec![col("c"), lit(ScalarValue::Int64(None))],
                )
                .eq(lit(1_i64)),
                "cast_to_type(c, 0) = 1",
                1,
            ),
            (
                call("substr", vec![col("s"), lit(1_i64), lit(2_i64)]).eq(lit("th")),
                "substr(s, 1, 2) = 'th'",
                1,
            ),
            (
                call("overlay", vec![col("s"), lit("T"), lit(1_i64), lit(1_i64)]).eq(lit("Three")),
                "`overlay`(s, 'T', 1, 1) = 'Three'",
                1,
            ),
            (
                call("array_has", vec![pair(), lit(1_i64)]),
                "array_has(make_array(n, 2), 1)",
                1,
            ),
            (
                call("array_element", vec![pair(), lit(1_i64)]).gt(lit(1_i64)),
                "array_element(make_array(n, 2), 1) > 1",
                2,
            ),
            (
                call("get_field", vec![row(), lit(key)]).eq(lit(3_i64)),
                "get_field(named_struct('it''s', n), 'it''s') = 3",
                1,
            ),
            (
                call(
                    "array_has",
                    vec![call("map_values", vec![entries()]), lit(3_i64)],
                ),
                "array_has(map_values(map(make_array('it''s', 'other'), make_array(n, 2))), 3)",
                1,
            ),
        ] {
            let serialized = expr_to_sql_string(&expr).unwrap();
            for query in [
                table.query().only_if(sql),
                table.query().only_if(&serialized),
                table.query().only_if_expr(expr.clone()),
            ] {
                let stream = query.execute().await.unwrap();
                let batches = stream.try_collect::<Vec<_>>().await.unwrap();
                let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(rows, expected, "{sql}");
            }

            let projection = Select::Expr(vec![("matches".to_string(), expr)]);
            let query = table.query().select(projection);
            let stream = query.execute().await.unwrap();
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            let rows: usize = batches
                .iter()
                .map(|batch| batch["matches"].as_boolean().true_count())
                .sum();
            assert_eq!(rows, expected, "{sql}");
        }
    }

    #[tokio::test]
    async fn test_expr_filter_with_a_float_literal_on_a_decimal_column() {
        use crate::expr::{col, lit};

        let conn = connect("memory://").execute().await.unwrap();
        let price = arrow_array::Decimal128Array::from(vec![1500, 1500, 30])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let columns: [(&str, arrow_array::ArrayRef); 2] = [
            ("price", Arc::new(price)),
            ("c", Arc::new(Float32Array::from(vec![0.3, 0.9, 0.9]))),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        // Lance cannot resolve the decimal predicate; the other one still is.
        let filter = col("price").gt(lit(0.3)).and(col("c").gt(lit(0.3)));
        for (filter, expected) in [
            (filter.clone(), 1),
            (filter.clone().is_true(), 1),
            (filter.clone().is_not_false(), 1),
            (filter.clone().is_false(), 2),
            (filter.is_not_true(), 2),
        ] {
            let query = table.query().only_if_expr(filter.clone());
            let stream = query.execute().await.unwrap();
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, expected, "{filter}");
        }
    }

    #[tokio::test]
    async fn test_mixed_filters_keep_backtick_column_names() {
        use crate::expr::{col, lit};

        // Give each pair of easily confused columns opposite values.
        let batch = arrow_array::record_batch!(
            ("idx", Int32, [1, 2]),
            ("a`b", Utf8, ["v", "w"]),
            ("a``b", Utf8, ["w", "v"]),
            ("\\`", Utf8, ["v", "w"]),
            ("\\``", Utf8, ["w", "v"])
        )
        .unwrap();
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();

        for (name, expected) in [("a`b", 1), ("a``b", 2), ("\\`", 1), ("\\``", 2)] {
            let batches = table
                .query()
                .only_if("idx > 0")
                .only_if_expr(col(name).eq(lit("v")))
                .select(Select::columns(&["idx"]))
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_ids(&batches), vec![expected], "{name:?}");
        }
    }

    #[tokio::test]
    async fn test_chained_sql_filters_terminate_line_comments() {
        use crate::expr::{col, lit};

        let batch = arrow_array::record_batch!(
            ("idx", Int32, [1, 2, 3, 4]),
            ("tenant", Utf8, ["a", "a", "b", "b"]),
            ("status", Utf8, ["ok", "bad", "bad", "ok"]),
            ("role", Utf8, ["user", "admin", "admin", "user"])
        )
        .unwrap();
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn.create_table("items", batch).execute().await.unwrap();

        // Chaining SQL filters where lhs or rhs ends with `--` must remain valid SQL.
        let batches = table
            .query()
            .only_if("idx >= 1 -- lower bound")
            .only_if("idx <= 2")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut ids = collect_ids(&batches);
        ids.sort();
        assert_eq!(ids, vec![1, 2]);

        let batches = table
            .query()
            .only_if("idx >= 2")
            .only_if("idx <= 3 -- upper bound")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut ids = collect_ids(&batches);
        ids.sort();
        assert_eq!(ids, vec![2, 3]);

        // An unterminated `--` in lhs must not comment out `) AND (<line1>` in a multiline rhs
        // and silently turn the conjunction into a disjunction across tenants.
        let batches = table
            .query()
            .only_if("tenant = 'a' -- tenant guard")
            .only_if("status = 'ok'\nOR role = 'admin'")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut ids = collect_ids(&batches);
        ids.sort();
        assert_eq!(ids, vec![1, 2]);

        // Mixed SQL + Expr filters with `--` comments also remain valid.
        let batches = table
            .query()
            .only_if("idx = 1 -- filter")
            .only_if_expr(col("tenant").eq(lit("a")))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_ids(&batches), vec![1]);

        let batches = table
            .query()
            .only_if_expr(col("tenant").eq(lit("a")))
            .only_if("idx = 2 -- filter")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_ids(&batches), vec![2]);
    }

    #[tokio::test]
    async fn test_double_quoted_predicates_across_table_operations() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test.lance");
        let uri = dataset_path.to_str().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("PartyAbbrev", DataType::Utf8, false),
            ArrowField::new("path", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["D", "R", "R", "D"])),
                Arc::new(StringArray::from(vec!["\\", "\\", "x", "x"])),
            ],
        )
        .unwrap();

        let conn = connect(uri).execute().await.unwrap();
        let table = conn.create_table("parties", batch).execute().await.unwrap();
        let batches = table
            .query()
            .only_if(r#""PartyAbbrev" = 'D'"#)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(
            table
                .count_rows(Some(r#""PartyAbbrev" = 'D'"#.to_string()))
                .await
                .unwrap(),
            2
        );

        // Public BaseTable dispatch cannot bypass canonicalization.
        let query = AnyQuery::Query(QueryRequest {
            filter: Some(QueryFilter::Sql(r#""PartyAbbrev" = 'D'"#.to_string())),
            ..Default::default()
        });
        let batches = table
            .base_table()
            .query(&query, Default::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(
            table
                .base_table()
                .count_rows(Some(crate::table::Filter::Sql(
                    r#""PartyAbbrev" = 'D'"#.to_string(),
                )))
                .await
                .unwrap(),
            2
        );

        for predicate in [
            r#"id = 1 -- unmatched " in a valid SQL comment"#,
            r#"id = 1 /* unmatched " in a valid SQL comment */"#,
            r#"id = 1 /*! OR "PartyAbbrev" = 'D' */"#,
            r#"path = '\' AND "PartyAbbrev" = 'D'"#,
        ] {
            let batches = table
                .query()
                .only_if(predicate)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        }

        // The same canonical predicate contract applies to both merge filters.
        let source = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["D", "R", "R"])),
                Arc::new(StringArray::from(vec!["\\", "\\", "x"])),
            ],
        )
        .unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge.when_not_matched_by_source_delete(Some(r#""PartyAbbrev" = 'D'"#.to_string()));
        let result = table
            .base_table()
            .merge_insert(
                merge,
                Box::new(crate::data::scannable::RecordBatchReaderScannable::new(
                    Box::new(RecordBatchIterator::new(vec![Ok(source)], schema.clone())),
                )),
            )
            .await
            .unwrap();
        assert_eq!(result.num_deleted_rows, 1);

        let source = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["U", "U", "U"])),
                Arc::new(StringArray::from(vec!["\\", "\\", "x"])),
            ],
        )
        .unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge.when_matched_update_all(Some(r#"target."PartyAbbrev" = 'D'"#.to_string()));
        merge
            .execute(Box::new(RecordBatchIterator::new(vec![Ok(source)], schema)))
            .await
            .unwrap();
        assert_eq!(
            table
                .count_rows(Some(r#""PartyAbbrev" = 'U'"#.to_string()))
                .await
                .unwrap(),
            1
        );

        let update = table
            .update()
            .only_if(r#""PartyAbbrev" = 'R'"#)
            .column("PartyAbbrev", "'X'");
        table.base_table().update(update).await.unwrap();
        assert_eq!(
            table
                .count_rows(Some(r#""PartyAbbrev" = 'X'"#.to_string()))
                .await
                .unwrap(),
            2
        );

        let result = table
            .base_table()
            .delete(crate::table::Predicate::String(r#""PartyAbbrev" = 'X'"#))
            .await
            .unwrap();
        assert_eq!(result.num_deleted_rows, 2);
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_select_with_transform() {
        let batches = make_non_empty_batches();
        let conn = connect("memory://foo").execute().await.unwrap();
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();

        let query = table
            .query()
            .limit(10)
            .select(Select::dynamic(&[("id2", "id * 2"), ("id", "id")]));

        let schema = query.output_schema().await.unwrap();
        assert_eq!(
            schema,
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id2", DataType::Int32, true),
                ArrowField::new("id", DataType::Int32, true),
            ]))
        );

        let result = query.execute().await;
        let mut batches = result
            .expect("should have result")
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let batch = batches.pop().unwrap();

        // id, and id2
        assert_eq!(batch.num_columns(), 2);

        let id: &Int32Array = batch.column_by_name("id").unwrap().as_primitive();
        let id2: &Int32Array = batch.column_by_name("id2").unwrap().as_primitive();

        id.iter().zip(id2.iter()).for_each(|(id, id2)| {
            let id = id.unwrap();
            let id2 = id2.unwrap();
            assert_eq!(id * 2, id2);
        });
    }

    /// JSON columns are stored as binary but returned as text, so the planned
    /// schema has to describe the text.
    #[tokio::test]
    async fn test_output_schema_of_json_columns_matches_execute() {
        let json_field = ArrowField::new("doc", DataType::Utf8, true)
            .with_metadata([("ARROW:extension:name".to_string(), "arrow.json".to_string())].into());
        let nested = StructArray::from(vec![(
            Arc::new(json_field.clone()),
            Arc::new(StringArray::from(vec![Some(r#"{"b":1}"#), None])) as arrow_array::ArrayRef,
        )]);
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            [[0.0, 0.0], [1.0, 1.0]].map(|vector| Some(vector.map(Some))),
            2,
        );
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("text", DataType::Utf8, false),
            json_field,
            ArrowField::new("nested", nested.data_type().clone(), true),
            ArrowField::new("vector", vectors.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["apple", "pear"])),
                Arc::new(StringArray::from(vec![Some(r#"{"a":1}"#), None])),
                Arc::new(nested),
                Arc::new(vectors),
            ],
        )
        .unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn.create_table("docs", batch).execute().await.unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        async fn check(name: &str, query: impl ExecutableQuery) {
            let planned = query.output_schema().await.unwrap();
            let returned = query.execute().await.unwrap().schema();
            assert_eq!(planned.fields(), returned.fields(), "{name}");
            let field = planned.field_with_name("doc").unwrap();
            assert_eq!(field.data_type(), &DataType::Utf8, "{name}");
        }

        let fts = || FullTextSearchQuery::new("apple".to_string());
        let vector = || table.query().nearest_to(&[0.0, 0.0]).unwrap();
        check("scan", table.query()).await;
        check(
            "projection",
            table.query().select(Select::dynamic(&[
                ("doc", "doc"),
                ("a", "json_get_int(doc, 'a')"),
            ])),
        )
        .await;
        check("full text", table.query().full_text_search(fts())).await;
        check("vector", vector()).await;
        check("hybrid", vector().full_text_search(fts())).await;
        check("take", table.take_offsets(vec![0])).await;

        for planned in [
            table.query().paginate(1).output_schema().await.unwrap(),
            vector().paginate(1).output_schema().await.unwrap(),
        ] {
            let field = planned.field_with_name("doc").unwrap();
            assert_eq!(field.data_type(), &DataType::Utf8);
        }
    }

    #[tokio::test]
    async fn test_select_with_expr_projection() {
        // Mirrors test_select_with_transform but uses Select::Expr instead of Select::Dynamic
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path().join("test_expr.lance");
        let uri = dataset_path.to_str().unwrap();

        let batches = make_non_empty_batches();
        let conn = connect(uri).execute().await.unwrap();
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();

        use crate::expr::{col, lit};
        let query = table.query().limit(10).select(Select::expr_projection(&[
            ("id2", col("id") * lit(2i32)),
            ("id", col("id")),
        ]));

        let schema = query.output_schema().await.unwrap();
        assert_eq!(
            schema,
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id2", DataType::Int32, true),
                ArrowField::new("id", DataType::Int32, true),
            ]))
        );

        let result = query.execute().await;
        let mut batches = result
            .expect("should have result")
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let batch = batches.pop().unwrap();

        // id and id2
        assert_eq!(batch.num_columns(), 2);

        let id: &Int32Array = batch.column_by_name("id").unwrap().as_primitive();
        let id2: &Int32Array = batch.column_by_name("id2").unwrap().as_primitive();

        id.iter().zip(id2.iter()).for_each(|(id, id2)| {
            let id = id.unwrap();
            let id2 = id2.unwrap();
            assert_eq!(id * 2, id2);
        });
    }

    #[tokio::test]
    async fn test_execute_no_vector() {
        // test that it's ok to not specify a query vector (just filter / limit)
        let batches = make_non_empty_batches();
        let conn = connect("memory://foo").execute().await.unwrap();
        let table = conn
            .create_table("my_table", batches)
            .execute()
            .await
            .unwrap();

        let query = table.query();
        let result = query.only_if("id % 2 == 0").execute().await;
        let mut stream = result.expect("should have result");
        // should only have one batch
        while let Some(batch) = stream.next().await {
            let b = batch.expect("should be Ok");
            // cast arr into Int32Array
            let arr: &Int32Array = b["id"].as_primitive();
            assert!(arr.iter().all(|x| x.unwrap() % 2 == 0));
        }

        // Reject bad filter
        let result = table.query().only_if("id = 0 AND").execute().await;
        assert!(result.is_err());
    }

    fn make_non_empty_batches() -> Box<dyn arrow_array::RecordBatchReader + Send> {
        let vec = Box::new(RandomVector::new().named("vector".to_string()));
        let id = Box::new(IncrementingInt32::new().named("id".to_string()));
        Box::new(BatchGenerator::new().col(vec).col(id).batch(512))
    }

    fn make_test_batches() -> RecordBatch {
        let dim: usize = 128;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("key", DataType::Int32, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dim as i32,
                ),
                true,
            ),
            ArrowField::new("uri", DataType::Utf8, true),
        ]));
        RecordBatch::new_empty(schema)
    }

    async fn make_test_table(tmp_dir: &tempfile::TempDir) -> Table {
        let dataset_path = tmp_dir.path().join("test.lance");
        let uri = dataset_path.to_str().unwrap();

        let batches = make_non_empty_batches();
        let conn = connect(uri).execute().await.unwrap();
        conn.create_table("my_table", batches)
            .execute()
            .await
            .unwrap()
    }

    async fn make_large_vector_table(tmp_dir: &tempfile::TempDir, rows: usize) -> Table {
        let dataset_path = tmp_dir.path().join("large_test.lance");
        let uri = dataset_path.to_str().unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    4,
                ),
                false,
            ),
        ]));

        let ids = StringArray::from_iter_values((0..rows).map(|i| format!("row-{i}")));
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            (0..rows).map(|i| Some(vec![Some(i as f32), Some(1.0), Some(2.0), Some(3.0)])),
            4,
        );
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(vectors)]).unwrap();

        let conn = connect(uri).execute().await.unwrap();
        conn.create_table("my_table", vec![batch])
            .execute()
            .await
            .unwrap()
    }

    async fn assert_stream_batches_at_most(
        mut results: SendableRecordBatchStream,
        max_batch_length: usize,
    ) {
        let mut saw_batch = false;
        while let Some(batch) = results.next().await {
            let batch = batch.unwrap();
            saw_batch = true;
            assert!(batch.num_rows() <= max_batch_length);
        }
        assert!(saw_batch);
    }

    #[tokio::test]
    async fn metadata_pinned_stream_and_pagination() -> Result<()> {
        let ids = vec![Some(1), Some(2), None, Some(3), Some(2)];
        let expected = ids.iter().filter(|id| id.is_some_and(|i| i >= 2)).count();
        let batch = RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(ids)) as _)])?;
        let conn = connect("memory://sdk_query_result").execute().await?;
        let table = conn.create_table("counts", batch.clone()).execute().await?;
        let query = table
            .query()
            .only_if("id >= 2")
            .offset(1)
            .limit(1)
            .with_row_address(true);
        let exact = MetadataRequest::new().track_total_hits(TrackTotalHits::Exact);
        let mut page = query
            .execute_with_metadata(Default::default(), exact)
            .await?;
        let handle = page.metadata_handle();
        assert!(matches!(
            handle.metadata(),
            Err(MetadataAccessError::Pending)
        ));
        table.add(batch).execute().await?;
        let first = page.try_next().await?.unwrap();
        assert_eq!(first.num_rows(), 1);
        let addresses = first["_rowaddr"]
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .unwrap();
        assert_eq!(addresses.value(0), 3);
        assert!(matches!(
            handle.metadata(),
            Err(MetadataAccessError::Pending)
        ));
        assert!(page.try_next().await?.is_none());
        let hits = handle.metadata().unwrap().total_hits.as_ref().unwrap();
        assert_eq!(
            (hits.value, hits.relation),
            (expected as u64, HitRelation::Exact)
        );
        let subsequent = query
            .execute_with_metadata(Default::default(), exact)
            .await?
            .finish()
            .await?;
        assert_eq!(subsequent.total_hits.unwrap().value, (expected * 2) as u64);
        Ok(())
    }

    #[tokio::test]
    async fn metadata_cap_boundaries() -> Result<()> {
        let batch =
            RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(vec![1, 2, 3])) as _)])?;
        let conn = connect("memory://sdk_cap_boundaries").execute().await?;
        let table = conn.create_table("counts", batch).execute().await?;
        for (cap, value, relation) in [
            (2, 2, HitRelation::GreaterThanOrEqual),
            (3, 3, HitRelation::GreaterThanOrEqual),
            (4, 3, HitRelation::Exact),
            (u64::MAX, 3, HitRelation::Exact),
        ] {
            let request = MetadataRequest::new().track_total_hits(TrackTotalHits::UpTo(
                std::num::NonZeroU64::new(cap).unwrap(),
            ));
            let hits = table
                .query()
                .limit(1)
                .execute_with_metadata(Default::default(), request)
                .await?
                .finish()
                .await?
                .total_hits
                .unwrap();
            assert_eq!((hits.value, hits.relation), (value, relation));
        }
        Ok(())
    }

    #[tokio::test]
    async fn metadata_cancellation_deadline_and_off() -> Result<()> {
        let tmp = tempdir().unwrap();
        let table = make_test_table(&tmp).await;
        let fields = MetadataRequest::new().track_total_hits(TrackTotalHits::Exact);
        let query = table.query().limit(1);
        let mut first = query
            .execute_with_metadata(Default::default(), fields)
            .await?;
        let handle = first.metadata_handle();
        assert!(first.try_next().await?.is_some());
        drop(first);
        assert!(matches!(
            handle.metadata(),
            Err(MetadataAccessError::Cancelled)
        ));

        let mut expired = query
            .execute_with_metadata(
                QueryExecutionOptions {
                    timeout: Some(Duration::ZERO),
                    ..Default::default()
                },
                fields,
            )
            .await?;
        assert!(matches!(
            expired.try_next().await,
            Err(Error::Timeout { .. })
        ));
        expired.close();
        assert!(
            matches!(expired.metadata(), Err(MetadataAccessError::Failed(err)) if matches!(err.as_ref(), Error::Timeout { .. }))
        );

        let ordinary = query
            .execute_with_metadata(Default::default(), MetadataRequest::new())
            .await?
            .finish()
            .await?;
        assert!(ordinary.total_hits.is_none());
        let vector = table.query().nearest_to(&[0.1; 4])?;
        assert!(matches!(
            vector
                .execute_with_metadata(Default::default(), fields)
                .await,
            Err(err) if err.unsupported_metadata().is_some()
        ));
        Ok(())
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn metadata_enterprise_rejects_before_sending() {
        let table = crate::remote::table::RemoteTable::new_mock(
            "counts".into(),
            |_| -> http::Response<Vec<u8>> {
                panic!("unexpected request for unsupported metadata")
            },
            None,
        );
        let request = MetadataRequest::new().track_total_hits(TrackTotalHits::Exact);
        let query = Query::new(Arc::new(table));
        assert!(matches!(
            query
                .execute_with_metadata(Default::default(), request)
                .await,
            Err(err) if err.unsupported_metadata().is_some()
        ));
    }

    #[tokio::test]
    async fn test_execute_with_options() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let mut results = table
            .query()
            .execute_with_options(QueryExecutionOptions {
                max_batch_length: 10,
                ..Default::default()
            })
            .await
            .unwrap();

        while let Some(batch) = results.next().await {
            assert!(batch.unwrap().num_rows() <= 10);
        }
    }

    #[tokio::test]
    async fn test_vector_query_execute_with_options_respects_max_batch_length() {
        let tmp_dir = tempdir().unwrap();
        let table = make_large_vector_table(&tmp_dir, 10_000).await;

        let results = table
            .query()
            .nearest_to(vec![0.0, 1.0, 2.0, 3.0])
            .unwrap()
            .limit(10_000)
            .execute_with_options(QueryExecutionOptions {
                max_batch_length: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_stream_batches_at_most(results, 100).await;
    }

    #[tokio::test]
    async fn test_hybrid_query_execute_with_options_respects_max_batch_length() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path();
        let conn = connect(dataset_path.to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let dims = 2;
        let rows = 512;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));

        let text = StringArray::from_iter_values((0..rows).map(|_| "match"));
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            (0..rows).map(|i| Some(vec![Some(i as f32), Some(0.0)])),
            dims,
        );
        let record_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(text), Arc::new(vectors)]).unwrap();
        let table = conn
            .create_table("my_table", record_batch)
            .execute()
            .await
            .unwrap();

        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .replace(true)
            .execute()
            .await
            .unwrap();

        let results = table
            .query()
            .full_text_search(FullTextSearchQuery::new("match".to_string()))
            .limit(rows)
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .execute_with_options(QueryExecutionOptions {
                max_batch_length: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_stream_batches_at_most(results, 100).await;
    }

    #[tokio::test]
    async fn test_analyze_plan() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let result = table.query().analyze_plan().await.unwrap();
        assert!(result.contains("metrics="));
    }

    #[tokio::test]
    async fn test_analyze_plan_with_options() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let result = table
            .query()
            .analyze_plan_with_options(QueryExecutionOptions {
                max_batch_length: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(result.contains("metrics="));
    }

    fn assert_plan_exists(plan: &Arc<dyn ExecutionPlan>, name: &str) -> bool {
        if plan.name() == name {
            return true;
        }
        plan.children()
            .iter()
            .any(|child| assert_plan_exists(child, name))
    }

    #[tokio::test]
    async fn test_create_execute_plan() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let plan = table
            .query()
            .nearest_to(vec![0.1, 0.2, 0.3, 0.4])
            .unwrap()
            .create_plan(QueryExecutionOptions::default())
            .await
            .unwrap();
        assert_plan_exists(&plan, "KNNFlatSearch");
        assert_plan_exists(&plan, "ProjectionExec");
    }

    #[tokio::test]
    async fn query_base_methods_on_vector_query() {
        // Make sure VectorQuery can be used as a QueryBase
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let mut results = table
            .vector_search(&[1.0, 2.0, 3.0, 4.0])
            .unwrap()
            .limit(1)
            .execute()
            .await
            .unwrap();

        let first_batch = results.next().await.unwrap().unwrap();
        assert_eq!(first_batch.num_rows(), 1);
        assert!(results.next().await.is_none());

        // query with wrong vector dimension
        let error_result = table
            .vector_search(&[1.0, 2.0, 3.0])
            .unwrap()
            .limit(1)
            .execute()
            .await;
        let err = error_result.err().unwrap().to_string();
        assert!(
            err.contains("No vector column found to match with the query vector dimension: 3"),
            "unexpected error: {err}"
        );
        assert!(err.contains("vector (dim=4)"), "unexpected error: {err}");
    }

    #[test]
    fn test_fast_search_override_respects_public_field() {
        let mut request = QueryRequest::default();
        assert_eq!(request.fast_search_override(), None);

        request.fast_search = true;
        assert_eq!(request.fast_search_override(), Some(true));
        request.fast_search = false;
        assert_eq!(request.fast_search_override(), None);

        request.set_fast_search(false);
        assert!(!request.fast_search);
        assert_eq!(request.fast_search_override(), Some(false));
        request.fast_search = true;
        assert_eq!(request.fast_search_override(), Some(true));

        request.set_fast_search(true);
        request.fast_search = false;
        assert_eq!(request.fast_search_override(), None);
    }

    #[tokio::test]
    async fn test_fast_search_plan() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let plan = table
            .query()
            .select(Select::columns(&["_distance"]))
            .nearest_to(vec![0.1, 0.2, 0.3, 0.4])
            .unwrap()
            .fast_search()
            .explain_plan(true)
            .await
            .unwrap();
        assert!(!plan.contains("Take"));
    }

    #[tokio::test]
    async fn test_with_row_id() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let results = table
            .vector_search(&[0.1, 0.2, 0.3, 0.4])
            .unwrap()
            .with_row_id()
            .limit(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        for batch in results {
            assert!(batch.column_by_name("_rowid").is_some());
        }
    }

    #[tokio::test]
    async fn test_distance_range() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let results = table
            .vector_search(&[0.1, 0.2, 0.3, 0.4])
            .unwrap()
            .distance_range(Some(0.0), Some(1.0))
            .limit(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        for batch in results {
            let distances = batch["_distance"].as_primitive::<Float32Type>();
            assert!(distances.iter().all(|d| {
                let d = d.unwrap();
                (0.0..1.0).contains(&d)
            }));
        }
    }

    #[tokio::test]
    async fn test_multiple_query_vectors() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let query = table
            .query()
            .nearest_to(&[0.1, 0.2, 0.3, 0.4])
            .unwrap()
            .add_query_vector(&[0.5, 0.6, 0.7, 0.8])
            .unwrap()
            .limit(1);

        let plan = query.explain_plan(true).await.unwrap();
        assert!(plan.contains("KNNVectorDistance: queries=2"));
        assert!(!plan.contains("UnionExec"));

        let results = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let results = concat_batches(&results[0].schema(), &results).unwrap();
        assert_eq!(results.num_rows(), 2); // One result for each query vector.
        let query_index = results["query_index"].as_primitive::<Int32Type>();
        // We don't guarantee order.
        assert!(query_index.values().contains(&0));
        assert!(query_index.values().contains(&1));

        // Batch KNN does not support a per-query offset, so offset queries keep
        // the legacy per-vector plan to preserve their result semantics.
        let offset_query = table
            .query()
            .nearest_to(&[0.1, 0.2, 0.3, 0.4])
            .unwrap()
            .add_query_vector(&[0.5, 0.6, 0.7, 0.8])
            .unwrap()
            .limit(1)
            .offset(1);
        assert!(
            offset_query
                .explain_plan(true)
                .await
                .unwrap()
                .contains("UnionExec")
        );
        let offset_results = offset_query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            offset_results
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
    }

    #[tokio::test]
    async fn test_multiple_binary_query_vectors() {
        let vectors = FixedSizeListArray::from_iter_primitive::<UInt8Type, _, _>(
            vec![
                Some(vec![Some(0), Some(0)]),
                Some(vec![Some(255), Some(255)]),
            ],
            2,
        );
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("vector", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![0, 1])), Arc::new(vectors)],
        )
        .unwrap();

        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("binary_batch", batch)
            .execute()
            .await
            .unwrap();
        let query = table
            .query()
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .add_query_vector(&[255.0, 255.0])
            .unwrap()
            .distance_type(DistanceType::Hamming)
            .limit(1);

        // Binary queries retain the per-vector plan because Lance's binary
        // nearest path requires primitive UInt8 query arrays.
        assert!(
            query
                .explain_plan(true)
                .await
                .unwrap()
                .contains("UnionExec")
        );

        let results = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let results = concat_batches(&results[0].schema(), &results).unwrap();
        assert_eq!(results.num_rows(), 2);

        let ids = results["id"].as_primitive::<Int32Type>();
        assert!(ids.values().contains(&0));
        assert!(ids.values().contains(&1));
        let query_index = results["query_index"].as_primitive::<Int32Type>();
        assert!(query_index.values().contains(&0));
        assert!(query_index.values().contains(&1));
    }

    async fn int8_vector_table() -> Table {
        let vectors = FixedSizeListArray::from_iter_primitive::<Int8Type, _, _>(
            vec![
                Some(vec![Some(100), Some(0)]),
                Some(vec![Some(-128), Some(127)]),
                Some(vec![Some(-3), Some(-4)]),
            ],
            2,
        );
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("vector", vectors.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![0, 1, 2])), Arc::new(vectors)],
        )
        .unwrap();
        connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table("int8_vectors", batch)
            .execute()
            .await
            .unwrap()
    }

    async fn collect_one_batch(query: &VectorQuery) -> RecordBatch {
        let results = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        concat_batches(&results[0].schema(), &results).unwrap()
    }

    #[rstest::rstest]
    #[case::l2(DistanceType::L2, [2, 0, 1], [0.0, 10625.0, 32786.0])]
    #[case::cosine(DistanceType::Cosine, [2, 1, 0], [0.0, 1.1376, 1.6])]
    #[case::dot(DistanceType::Dot, [2, 1, 0], [-24.0, 125.0, 301.0])]
    #[tokio::test]
    async fn test_int8_vector_search(
        #[case] distance_type: DistanceType,
        #[case] expected_ids: [i32; 3],
        #[case] expected_distances: [f32; 3],
    ) {
        let table = int8_vector_table().await;
        let query = table
            .query()
            .nearest_to(&[-3.0, -4.0])
            .unwrap()
            .distance_type(distance_type);

        let results = collect_one_batch(&query).await;
        assert_eq!(
            results["id"].as_primitive::<Int32Type>().values(),
            &expected_ids
        );
        let distances = results["_distance"].as_primitive::<Float32Type>();
        for (actual, expected) in distances.values().iter().zip(expected_distances) {
            assert!(
                (actual - expected).abs() < 1e-3,
                "{distance_type:?}: {actual} != {expected}"
            );
        }
    }

    // Without an offset the queries share one scan; with one, each query has its own.
    #[rstest::rstest]
    #[case::shared_scan(0, [(0, 0), (1, 1)])]
    #[case::scan_per_query(1, [(0, 2), (1, 2)])]
    #[tokio::test]
    async fn test_int8_vector_batch_search(
        #[case] offset: usize,
        #[case] expected: [(i32, i32); 2],
    ) {
        let table = int8_vector_table().await;
        let query = table
            .query()
            .nearest_to(&[100.0, 0.0])
            .unwrap()
            .add_query_vector(&[-128.0, 127.0])
            .unwrap()
            .limit(1)
            .offset(offset);

        let results = collect_one_batch(&query).await;
        let mut found = results["query_index"]
            .as_primitive::<Int32Type>()
            .values()
            .iter()
            .copied()
            .zip(
                results["id"]
                    .as_primitive::<Int32Type>()
                    .values()
                    .iter()
                    .copied(),
            )
            .collect::<Vec<_>>();
        found.sort();
        assert_eq!(found, expected);
    }

    // Each query has its own scan here, because of the offset or the binary vectors.
    #[rstest::rstest]
    #[case::selected(Select::All, "id")]
    #[case::not_selected(Select::columns(&["extra"]), "id")]
    #[case::other_case(Select::columns(&["extra"]), "ID")]
    #[case::nested(Select::All, "meta.rank")]
    #[case::nested_not_selected(Select::dynamic(&[("double", "id * 2")]), "meta.rank")]
    #[case::expression(Select::expr_projection(&[("extra", crate::expr::col("extra"))]), "id")]
    #[tokio::test]
    async fn test_vector_batch_search_orders_all_rows(
        #[case] select: Select,
        #[case] key: &str,
        #[values(false, true)] binary: bool,
        #[values(false, true)] descending: bool,
    ) {
        let ids = Int32Array::from_iter_values(0..8);
        let vectors: Arc<dyn Array> = if binary {
            let values = (0..8).map(|i| Some(vec![Some(1_u8 << i), Some(0)]));
            Arc::new(FixedSizeListArray::from_iter_primitive::<UInt8Type, _, _>(
                values, 2,
            ))
        } else {
            let values = (0..8).map(|i| Some(vec![Some(i as f32), Some(0.0)]));
            Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(values, 2))
        };
        let rank = ArrowField::new("rank", DataType::Int32, true);
        let meta = StructArray::from(vec![(Arc::new(rank), Arc::new(ids.clone()) as ArrayRef)]);
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("extra", DataType::Int32, false),
            ArrowField::new("meta", meta.data_type().clone(), false),
            ArrowField::new("vector", vectors.data_type().clone(), false),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(ids.clone()),
            Arc::new(ids),
            Arc::new(meta),
            vectors,
        ];
        let table = connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table("vectors", RecordBatch::try_new(schema, columns).unwrap())
            .execute()
            .await
            .unwrap();

        // The queries find rows 6 and 7, 4 and 5, and so on.
        let mut query = table.query().nearest_to(&[0.0, 0.0]).unwrap();
        let queries = [6, 4, 2, 0].map(|i| -> Arc<dyn Array> {
            if binary {
                Arc::new(UInt8Array::from(vec![3_u8 << i, 0]))
            } else {
                Arc::new(Float32Array::from(vec![i as f32 + 0.5, 0.0]))
            }
        });
        query.request.query_vector = queries.to_vec();
        if binary {
            query = query.distance_type(DistanceType::Hamming).limit(2);
        } else {
            query = query.limit(1).offset(1);
        }
        let ordering = ColumnOrdering {
            ascending: !descending,
            nulls_first: false,
            column_name: key.to_string(),
        };
        let unordered = collect_one_batch(&query.clone().select(select.clone())).await;
        let results = collect_one_batch(&query.select(select).order_by(Some(vec![ordering]))).await;

        assert_eq!(results.schema(), unordered.schema());
        let names = ["id", "extra", "double"];
        let name = names
            .iter()
            .find(|name| results.column_by_name(name).is_some())
            .unwrap();
        let found = results[*name].as_primitive::<Int32Type>().values().to_vec();
        let mut expected = found.clone();
        expected.sort();
        if descending {
            expected.reverse();
        }
        assert_eq!(found, expected);
        assert_eq!(found.len(), if binary { 8 } else { 4 });
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_int8_vector_search_rejects_inexact_queries(
        #[values(0.5, 128.0, -129.0)] value: f32,
        #[values(false, true)] is_batch: bool,
    ) {
        let table = int8_vector_table().await;
        let mut query = table.query().nearest_to(&[1.0, value]).unwrap();
        if is_batch {
            query = query.add_query_vector(&[1.0, 2.0]).unwrap();
        }

        let error = query.execute().await.err().unwrap();
        assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
        assert!(
            error.to_string().contains(&format!(
                "int8 column `vector` must contain only whole numbers from -128 to 127, got {value}"
            )),
            "{error}"
        );
    }

    // A request built by hand reaches the table without the Float32 conversion that
    // `nearest_to` applies.
    #[rstest::rstest]
    #[case::float64_fraction(Arc::new(Float64Array::from(vec![0.9, 0.0])), Some("0.9"))]
    #[case::float64_range(Arc::new(Float64Array::from(vec![0.0, 128.0])), Some("128"))]
    #[case::int32_range(Arc::new(Int32Array::from(vec![-129, 0])), Some("-129"))]
    #[case::float64(Arc::new(Float64Array::from(vec![-3.0, -4.0])), None)]
    #[case::int32(Arc::new(Int32Array::from(vec![-3, -4])), None)]
    #[case::int8(Arc::new(Int8Array::from(vec![-3, -4])), None)]
    #[tokio::test]
    async fn test_int8_vector_search_checks_other_query_types(
        #[case] vector: Arc<dyn Array>,
        #[case] rejected: Option<&str>,
        // Two vectors with an offset run one scan each; one vector has a single scan.
        #[values(1, 2)] num_queries: usize,
    ) {
        let table = int8_vector_table().await;
        let request = VectorQueryRequest {
            base: QueryRequest {
                limit: Some(1),
                offset: Some(num_queries - 1),
                ..Default::default()
            },
            query_vector: vec![vector; num_queries],
            ..Default::default()
        };

        let results = table
            .base_table()
            .query(
                &AnyQuery::VectorQuery(request),
                QueryExecutionOptions::default(),
            )
            .await;
        if let Some(value) = rejected {
            let error = results.err().unwrap();
            assert!(matches!(error, Error::InvalidInput { .. }), "{error:?}");
            assert!(
                error.to_string().contains(&format!(
                    "int8 column `vector` must contain only whole numbers from -128 to 127, got {value}"
                )),
                "{error}"
            );
        } else {
            let results = results.unwrap().try_collect::<Vec<_>>().await.unwrap();
            let results = concat_batches(&results[0].schema(), &results).unwrap();
            let expected = if num_queries == 1 {
                vec![2]
            } else {
                vec![0, 0]
            };
            assert_eq!(
                results["id"].as_primitive::<Int32Type>().values(),
                expected.as_slice()
            );
        }
    }

    type HybridBetweenLegs = futures::future::BoxFuture<'static, Result<()>>;

    tokio::task_local! {
        // Scoped to one execution so other tests still run both legs concurrently.
        static HYBRID_BETWEEN_LEGS: std::cell::RefCell<Option<HybridBetweenLegs>>;
    }

    pub(super) fn take_hybrid_between_legs() -> Option<HybridBetweenLegs> {
        HYBRID_BETWEEN_LEGS
            .try_with(|hook| hook.borrow_mut().take())
            .ok()
            .flatten()
    }

    #[tokio::test]
    async fn test_hybrid_search_keeps_one_snapshot_across_a_commit() {
        use arrow_array::ArrayRef;

        let conn = connect("memory://").execute().await.unwrap();
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            [
                Some(vec![Some(0.0), Some(0.0)]),
                Some(vec![Some(10.0), Some(10.0)]),
            ],
            2,
        );
        let rows = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef),
            (
                "generation",
                Arc::new(Int32Array::from(vec![1, 1])) as ArrayRef,
            ),
            (
                "text",
                Arc::new(StringArray::from(vec!["needle", "other"])) as ArrayRef,
            ),
            ("vector", Arc::new(vectors) as ArrayRef),
        ])
        .unwrap();
        let table = conn
            .create_table("hybrid_snapshot", rows)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let query = table
            .query()
            .select(Select::columns(&["id", "generation"]))
            .full_text_search(FullTextSearchQuery::new("needle".to_owned()))
            .limit(1)
            .nearest_to(&[10.0, 10.0])
            .unwrap();
        let before = table.version().await.unwrap();
        let writer = table.clone();
        let between_legs: HybridBetweenLegs = Box::pin(async move {
            writer.update().column("generation", "2").execute().await?;
            Ok(())
        });

        async fn values(query: &VectorQuery) -> Vec<(i32, i32)> {
            let batches: Vec<RecordBatch> =
                query.execute().await.unwrap().try_collect().await.unwrap();
            let mut values = Vec::new();
            for batch in batches {
                let ints = |name| {
                    batch
                        .column_by_name(name)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                };
                values.extend(ints("id").zip(ints("generation")));
            }
            values.sort_unstable();
            values
        }

        // Hybrid limit is applied to the final result as well as each leg. Use two
        // results, with an exact vector distance range making row 1 vector-only.
        let query = query.limit(2).distance_range(None, Some(1.0));
        let actual = HYBRID_BETWEEN_LEGS
            .scope(std::cell::RefCell::new(Some(between_legs)), values(&query))
            .await;
        assert!(table.version().await.unwrap() > before);
        assert_eq!(
            actual,
            vec![(0, 1), (1, 1)],
            "hybrid result must not mix generations"
        );
        assert_eq!(values(&query).await, vec![(0, 2), (1, 2)]);
    }

    #[tokio::test]
    async fn test_hybrid_search() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path();
        let conn = connect(dataset_path.to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));

        let text = StringArray::from(vec!["dog", "cat", "a", "b"]);
        let vectors = vec![
            Some(vec![Some(0.0), Some(0.0)]),
            Some(vec![Some(-2.0), Some(-2.0)]),
            Some(vec![Some(50.0), Some(50.0)]),
            Some(vec![Some(-30.0), Some(-30.0)]),
        ];
        let vector = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(vectors, dims);

        let record_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(text), Arc::new(vector)]).unwrap();
        let table = conn
            .create_table("my_table", record_batch)
            .execute()
            .await
            .unwrap();

        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .replace(true)
            .execute()
            .await
            .unwrap();

        let fts_query = FullTextSearchQuery::new("b".to_string());
        let results = table
            .query()
            .full_text_search(fts_query)
            .limit(2)
            .nearest_to(&[-10.0, -10.0])
            .unwrap()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let batch = &results[0];

        let texts: StringArray = downcast_array(batch.column_by_name("text").unwrap());
        let texts = texts.iter().map(|e| e.unwrap()).collect::<HashSet<_>>();
        assert!(texts.contains("cat")); // should be close by vector search
        assert!(texts.contains("b")); // should be close by fts search
        // With the default RRF window both searches see every row. "b" ranks
        // first in the text search and third in the vector search, and "cat"
        // ranks first in the vector search only.
        let scores = batch["_relevance_score"].as_primitive::<Float32Type>();
        let expected = [1.0_f32 / 61.0 + 1.0 / 63.0, 1.0 / 61.0];
        assert_eq!(scores.len(), expected.len());
        for (score, expected) in scores.values().iter().zip(expected) {
            assert!((score - expected).abs() < 1e-6, "{scores:?}");
        }

        // ensure that this works correctly if there are no matching FTS results
        let fts_query = FullTextSearchQuery::new("z".to_string());
        let results = table
            .query()
            .full_text_search(fts_query)
            .limit(2)
            .nearest_to(&[-10.0, -10.0])
            .unwrap()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = &results[0];
        let texts = batch["text"].as_string::<i32>();
        assert_eq!(texts.value(0), "cat");
        assert_eq!(texts.value(1), "dog");
        let scores = batch["_relevance_score"].as_primitive::<Float32Type>();
        assert_eq!(scores.values().as_ref(), &[1.0 / 61.0, 1.0 / 62.0]);

        // ensure that this works correctly if there are no matching vector results
        // (e.g. distance_range excludes every row while FTS still matches)
        for norm in [NormalizeMethod::Score, NormalizeMethod::Rank] {
            let fts_query = FullTextSearchQuery::new("b".to_string());
            let results = table
                .query()
                .full_text_search(fts_query)
                .limit(2)
                .nearest_to(&[-10.0, -10.0])
                .unwrap()
                .distance_range(Some(0.0), Some(0.001))
                .norm(norm)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let batch = &results[0];
            let texts = batch["text"].as_string::<i32>();
            assert_eq!(texts.len(), 1);
            assert_eq!(texts.value(0), "b");
            let scores = batch["_relevance_score"].as_primitive::<Float32Type>();
            assert_eq!(scores.values().as_ref(), &[1.0 / 61.0]);
        }
    }

    #[tokio::test]
    async fn test_hybrid_search_returns_original_distances_and_scores() {
        let conn = connect("memory://").execute().await.unwrap();
        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    "apple apple apple",
                    "apple banana",
                    "apple cherry kiwi mango",
                    "banana",
                ])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(1.0), Some(0.0)]),
                            Some(vec![Some(0.9), Some(0.1)]),
                            Some(vec![Some(0.0), Some(1.0)]),
                            Some(vec![Some(0.5), Some(0.5)]),
                        ],
                        dims,
                    ),
                ),
            ],
        )
        .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let by_id = |batches: Vec<RecordBatch>, column: &str| {
            let mut values = HashMap::new();
            for batch in batches {
                let ids = batch["id"].as_primitive::<Int32Type>();
                let column = batch[column].as_primitive::<Float32Type>();
                for i in 0..batch.num_rows() {
                    values.insert(ids.value(i), column.is_valid(i).then(|| column.value(i)));
                }
            }
            values
        };
        let distances = by_id(
            table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            "_distance",
        );
        let scores = by_id(
            table
                .query()
                .full_text_search(FullTextSearchQuery::new("apple".to_string()))
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            "_score",
        );
        assert_eq!(distances.len(), 4);
        assert_eq!(scores.len(), 3);

        for norm in [NormalizeMethod::Score, NormalizeMethod::Rank] {
            let query = table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .full_text_search(FullTextSearchQuery::new("apple".to_string()))
                .norm(norm);
            let planned = query.output_schema().await.unwrap();
            let results = query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(planned.fields(), results[0].schema().fields());

            let hybrid_distances = by_id(results.clone(), "_distance");
            let hybrid_scores = by_id(results, "_score");
            assert_eq!(hybrid_distances, distances);
            for id in 1..=4 {
                assert_eq!(
                    hybrid_scores[&id],
                    scores.get(&id).copied().flatten(),
                    "id {id}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_hybrid_search_keeps_scores_written_by_custom_reranker() {
        #[derive(Debug)]
        struct CalibratedScore {
            data_type: DataType,
        }

        #[async_trait::async_trait]
        impl Reranker for CalibratedScore {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                let batch = RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await?;
                let score: arrow_array::ArrayRef = match self.data_type {
                    DataType::Float64 => Arc::new(Float64Array::from(vec![0.0; batch.num_rows()])),
                    _ => Arc::new(Float32Array::from(vec![0.0; batch.num_rows()])),
                };
                let (idx, _) = batch.schema().column_with_name("_score").unwrap();
                let mut fields = batch.schema().fields().to_vec();
                fields[idx] = Arc::new(ArrowField::new("_score", self.data_type.clone(), false));
                let mut columns = batch.columns().to_vec();
                columns[idx] = score;
                Ok(RecordBatch::try_new(
                    Arc::new(ArrowSchema::new(fields)),
                    columns,
                )?)
            }
        }

        let conn = connect("memory://").execute().await.unwrap();
        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["apple", "banana"])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(1.0), Some(0.0)]),
                            Some(vec![Some(0.0), Some(1.0)]),
                        ],
                        dims,
                    ),
                ),
            ],
        )
        .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        for data_type in [DataType::Float64, DataType::Float32] {
            let query = table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .full_text_search(FullTextSearchQuery::new("apple".to_string()))
                .with_row_id()
                .rerank(Arc::new(CalibratedScore {
                    data_type: data_type.clone(),
                }));
            let planned = query.output_schema().await.unwrap();
            let results = query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let batch = concat_batches(&results[0].schema(), &results).unwrap();
            assert_eq!(planned.fields(), batch.schema().fields());
            assert_eq!(batch.num_rows(), 2);

            let field = batch.schema().field_with_name("_score").unwrap().clone();
            assert_eq!(field.data_type(), &data_type);
            assert!(!field.is_nullable());
            let scores = arrow::compute::cast(&batch["_score"], &DataType::Float64).unwrap();
            let scores = scores.as_primitive::<arrow_array::types::Float64Type>();
            assert_eq!(scores.null_count(), 0);
            assert!(scores.values().iter().all(|score| *score == 0.0));
        }
    }

    async fn rank_window_table(rows: &[(i32, &str, [f32; 2])]) -> Table {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    2,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        rows.iter()
                            .map(|r| Some(r.2.iter().copied().map(Some).collect::<Vec<_>>())),
                        2,
                    ),
                ),
            ],
        )
        .unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        table
    }

    #[tokio::test]
    async fn test_hybrid_search_normalizes_single_fts_match_to_one() {
        #[derive(Debug, Default)]
        struct CaptureFts(std::sync::Mutex<Vec<RecordBatch>>);

        #[async_trait::async_trait]
        impl Reranker for CaptureFts {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                self.0.lock().unwrap().push(fts_results.clone());
                RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await
            }
        }

        let table = rank_window_table(&[(0, "apple", [0.0, 0.0]), (1, "banana", [1.0, 0.0])]).await;

        for norm in [NormalizeMethod::Score, NormalizeMethod::Rank] {
            let reranker = Arc::new(CaptureFts::default());
            collect_hybrid(
                rank_window_query(&table)
                    .norm(norm)
                    .rerank(reranker.clone()),
            )
            .await;
            let captured = reranker.0.lock().unwrap();
            assert_eq!(captured.len(), 1);
            let scores = captured[0][SCORE_COL].as_primitive::<Float32Type>();
            assert_eq!(scores.values().as_ref(), &[1.0]);
        }
    }

    fn rank_window_query(table: &Table) -> VectorQuery {
        table
            .query()
            .full_text_search(FullTextSearchQuery::new("apple".to_string()))
            .nearest_to(&[0.0_f32, 0.0])
            .unwrap()
    }

    async fn collect_hybrid(query: VectorQuery) -> RecordBatch {
        let batches = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    /// Ranks like the reranker inside, but asks for the selected columns of every
    /// candidate, as a custom reranker does.
    #[derive(Debug)]
    struct RanksWithColumns(Arc<dyn Reranker>);

    #[async_trait::async_trait]
    impl Reranker for RanksWithColumns {
        async fn rerank_hybrid(
            &self,
            query: &str,
            vector_results: RecordBatch,
            fts_results: RecordBatch,
        ) -> Result<RecordBatch> {
            self.0
                .rerank_hybrid(query, vector_results, fts_results)
                .await
        }

        fn restore_original_scores(&self) -> bool {
            self.0.restore_original_scores()
        }

        fn use_default_hybrid_rank_window(&self) -> bool {
            self.0.use_default_hybrid_rank_window()
        }
    }

    const HYBRID_TAKE: &str = "Final ordered take";

    #[rstest::rstest]
    #[case::every_column(|query: VectorQuery| query)]
    #[case::selected_columns(|query: VectorQuery| query.select(Select::columns(&["text", "id"])))]
    #[case::no_column(|query: VectorQuery| query.select(Select::columns(&[] as &[&str])))]
    #[case::row_ids(|query: VectorQuery| query.select(Select::columns(&["id"])).with_row_id())]
    #[case::second_page(|query: VectorQuery| query.limit(3).offset(4))]
    #[case::past_the_last_row(|query: VectorQuery| query.offset(1000))]
    #[case::filter(|query: VectorQuery| query.only_if("id > 20 AND id < 45"))]
    #[case::rank_normalization(|query: VectorQuery| query.norm(NormalizeMethod::Rank))]
    #[tokio::test]
    async fn test_hybrid_search_fetches_the_same_rows_after_fusion(
        #[case] adapt: fn(VectorQuery) -> VectorQuery,
    ) {
        let texts = (1..=7).map(|n| "apple ".repeat(n)).collect::<Vec<_>>();
        let rows = |ids: std::ops::Range<i32>| {
            ids.map(|id| {
                let position = (id * 37 % 101) as f32;
                (id, texts[(id * 5 % 7) as usize].as_str(), [position, 1.0])
            })
            .collect::<Vec<_>>()
        };
        let table = rank_window_table(&rows(0..40)).await;
        // Rows of another fragment that the text index does not cover, and deleted rows.
        let more = rank_window_table(&rows(40..80)).await;
        let more = more.query().execute().await.unwrap();
        let more = more.try_collect::<Vec<_>>().await.unwrap();
        table.add(more).execute().await.unwrap();
        table.delete("id % 9 = 4").await.unwrap();

        let query = adapt(rank_window_query(&table));
        let all = ReturnScore::All;
        let rerankers: [Arc<dyn Reranker>; 3] = [
            Arc::new(RRFReranker::default()),
            Arc::new(MRRReranker::try_new(0.5, 0.5, all).unwrap()),
            Arc::new(LinearCombinationReranker::try_new(0.7, 1.0, all).unwrap()),
        ];
        for reranker in rerankers {
            let with_columns = query
                .clone()
                .rerank(Arc::new(RanksWithColumns(reranker.clone())));
            let query = query.clone().rerank(reranker);
            let plan = query.explain_plan(false).await.unwrap();
            assert!(plan.contains(HYBRID_TAKE), "{plan}");
            let plan = with_columns.explain_plan(false).await.unwrap();
            assert!(!plan.contains(HYBRID_TAKE), "{plan}");

            let results = collect_hybrid(query.clone()).await;
            assert_eq!(results, collect_hybrid(with_columns).await);
            assert_eq!(results.schema(), query.output_schema().await.unwrap());

            let bounds = QueryExecutionOptions {
                batch_size_bytes: Some(4096),
                ..Default::default()
            };
            let bounded = query.execute_with_options(bounds).await.unwrap();
            let bounded = bounded.try_collect::<Vec<_>>().await.unwrap();
            let bounded = concat_batches(&bounded[0].schema(), &bounded).unwrap();
            assert_eq!(results, bounded);
        }
    }

    #[rstest::rstest]
    #[case::unknown(&["id", "missing"])]
    #[case::computed_by_one_search(&["id", "_distance"])]
    #[case::repeated(&["id", "id"])]
    #[tokio::test]
    async fn test_hybrid_search_still_rejects_columns(#[case] columns: &[&str]) {
        let table = rank_window_table(&[(0, "apple", [0.0, 0.0])]).await;
        let query = rank_window_query(&table).select(Select::columns(columns));
        assert!(query.explain_plan(false).await.is_err());
        assert!(query.execute().await.is_err());
    }

    #[tokio::test]
    async fn test_hybrid_search_fetches_columns_after_fusion_from_the_base_table_only() {
        use crate::index::vector::IvfFlatIndexBuilder;

        let rows = (0..60)
            .map(|id| (id, "apple", [id as f32, 0.0]))
            .collect::<Vec<_>>();
        let table = rank_window_table(&rows).await;
        // A search of an RTE table needs an index on both columns.
        let index = IvfFlatIndexBuilder::default().num_partitions(1);
        table
            .create_index(&["vector"], Index::IvfFlat(index))
            .execute()
            .await
            .unwrap();
        table
            .set_unenforced_primary_key(vec!["id".to_string()])
            .await
            .unwrap();
        let spec = crate::table::RTEWriteSpec::unsharded();
        table.enable_rte(spec).await.unwrap();

        let text = FullTextSearchQuery::new("apple".to_string());
        let text = text.with_column("text".to_string()).unwrap();
        let query = rank_window_query(&table).full_text_search(text);
        let plan = query.explain_plan(false).await.unwrap();
        assert!(!plan.contains(HYBRID_TAKE), "{plan}");
        assert_eq!(collect_hybrid(query.clone()).await.num_rows(), 10);

        let query = query.use_rte(false);
        let plan = query.explain_plan(false).await.unwrap();
        assert!(plan.contains(HYBRID_TAKE), "{plan}");
        let reranker = RanksWithColumns(Arc::new(RRFReranker::default()));
        let with_columns = query.clone().rerank(Arc::new(reranker));
        assert_eq!(
            collect_hybrid(query).await,
            collect_hybrid(with_columns).await
        );
    }

    /// These queries need the selected columns of every candidate.
    #[rstest::rstest]
    #[case::expression(|query: VectorQuery| query.select(Select::dynamic(&[("twice", "id * 2")])))]
    #[case::several_vectors(|query: VectorQuery| query.add_query_vector(&[1.0_f32, 0.0]).unwrap())]
    #[tokio::test]
    async fn test_hybrid_search_keeps_columns_in_both_searches(
        #[case] adapt: fn(VectorQuery) -> VectorQuery,
    ) {
        let rows = (0..60)
            .map(|id| (id, "apple", [id as f32, 0.0]))
            .collect::<Vec<_>>();
        let table = rank_window_table(&rows).await;
        let query = adapt(rank_window_query(&table));
        let plan = query.explain_plan(false).await.unwrap();
        assert!(!plan.contains(HYBRID_TAKE), "{plan}");
        assert!(collect_hybrid(query).await.num_rows() > 0);
    }

    /// 60 rows that match both searches, with `column` added.
    async fn rank_window_table_with(
        field: ArrowField,
        column: ArrayRef,
        params: WriteParams,
    ) -> Table {
        let rows = (0..60)
            .map(|id| (id, "apple", [id as f32, 0.0]))
            .collect::<Vec<_>>();
        let rows = rank_window_table(&rows).await;
        let rows = rows.query().execute().await.unwrap();
        let rows = rows.try_collect::<Vec<_>>().await.unwrap();
        let rows = concat_batches(&rows[0].schema(), &rows).unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("t", rows.try_with_column(field, column).unwrap())
            .write_options(WriteOptions {
                lance_write_params: Some(params),
            })
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        table
    }

    /// Blob columns come back as descriptions, as from both searches.
    #[tokio::test]
    async fn test_hybrid_search_fetches_blob_descriptions_after_fusion() {
        let mut payload = lance::blob::BlobArrayBuilder::new(60);
        for id in 0..60 {
            payload.push_bytes(id.to_string()).unwrap();
        }
        let table = rank_window_table_with(
            lance::blob::blob_field("payload", true),
            payload.finish().unwrap(),
            WriteParams {
                data_storage_version: Some(lance_file::version::LanceFileVersion::V2_2),
                ..Default::default()
            },
        )
        .await;
        let query = rank_window_query(&table).limit(3).offset(1);
        let plan = query.explain_plan(false).await.unwrap();
        assert!(plan.contains(HYBRID_TAKE), "{plan}");
        let reranker = RanksWithColumns(Arc::new(RRFReranker::default()));
        let with_columns = query.clone().rerank(Arc::new(reranker));
        let results = collect_hybrid(query.clone()).await;
        assert_eq!(results, collect_hybrid(with_columns).await);
        assert_eq!(results.schema(), query.output_schema().await.unwrap());
    }

    #[tokio::test]
    async fn test_hybrid_search_reads_columns_of_returned_rows_only() {
        const DOCUMENT_BYTES: usize = 20_000;
        // Random bytes, which the file format cannot compress.
        let documents = (0..60).map(|_| {
            rand::random_iter::<u8>()
                .take(DOCUMENT_BYTES)
                .collect::<Vec<_>>()
        });
        let io_stats = IOTracker::default();
        let table = rank_window_table_with(
            ArrowField::new("document", DataType::Binary, false),
            Arc::new(arrow_array::BinaryArray::from_iter_values(documents)),
            WriteParams {
                // One row per file, so that no read covers several documents.
                max_rows_per_file: 1,
                store_params: Some(StorageParams {
                    backend_wrappers: vec![Arc::new(io_stats.clone())],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        let query = rank_window_query(&table).limit(2);
        let reranker = RanksWithColumns(Arc::new(RRFReranker::default()));
        let with_columns = query.clone().rerank(Arc::new(reranker));

        let mut documents_read = Vec::new();
        for query in [query, with_columns] {
            io_stats.incremental_stats();
            assert_eq!(collect_hybrid(query).await.num_rows(), 2);
            documents_read.push(io_stats.incremental_stats().read_bytes as usize / DOCUMENT_BYTES);
        }
        // Both searches return at least 50 candidates.
        assert!((2..5).contains(&documents_read[0]), "{documents_read:?}");
        assert!(documents_read[1] >= 50, "{documents_read:?}");
    }

    /// The default RRF fusion must see more candidates than the page it
    /// returns, or a smaller `limit` changes the top result (#4758).
    #[tokio::test]
    async fn test_hybrid_search_top_result_does_not_depend_on_limit() {
        // Row 0 is the nearest vector but has no text match, row 2 is the
        // best text match but the farthest vector, and row 1 is second in
        // both searches. Row 1 fuses first, but only if both searches
        // return it.
        let mut rows = vec![
            (0, "zebra", [0.0, 0.0]),
            (1, "apple banana", [1.0, 0.0]),
            (2, "apple apple apple", [100.0, 100.0]),
        ];
        rows.extend((3..10).map(|id| (id, "zebra", [10.0 + id as f32, 0.0])));
        let table = rank_window_table(&rows).await;

        // An explicit `RRFReranker` gets the same window as the default. The
        // vector column has no HNSW index, so `ef` is ignored and must not
        // narrow either window.
        for (explicit_rrf, ef) in [(false, None), (true, None), (false, Some(1))] {
            for limit in [1, 2, 10] {
                let mut query = rank_window_query(&table).limit(limit);
                if explicit_rrf {
                    query = query.rerank(Arc::new(RRFReranker::default()));
                }
                if let Some(ef) = ef {
                    query = query.ef(ef);
                }
                let results = collect_hybrid(query).await;
                assert_eq!(results.num_rows(), limit);
                assert_eq!(
                    results["id"].as_primitive::<Int32Type>().value(0),
                    1,
                    "top result changed with limit({limit}), explicit RRF: {explicit_rrf}, ef: {ef:?}"
                );
            }
        }
    }

    /// A hybrid query has one plan per search, with the limits and filter that
    /// execution gives each of them.
    #[tokio::test]
    async fn test_hybrid_explain_and_analyze_plan_cover_both_searches() {
        let rows = (0..60)
            .map(|id| (id, "apple", [id as f32, 0.0]))
            .collect::<Vec<_>>();
        let table = rank_window_table(&rows).await;
        let query = rank_window_query(&table)
            .only_if("id < 55")
            .limit(2)
            .offset(1);
        let batched = query.clone().add_query_vector(&[1.0_f32, 0.0]).unwrap();

        for query in [query, batched] {
            let explained = query.explain_plan(false).await.unwrap();
            let with_options = query
                .explain_plan_with_options(false, Default::default())
                .await
                .unwrap();
            assert_eq!(explained, with_options);
            let analyzed = query.analyze_plan().await.unwrap();
            for plan in [&explained, &analyzed] {
                let (vector, fts) = plan
                    .strip_prefix("Vector Search Plan:\n")
                    .and_then(|plan| plan.split_once("\nFTS Search Plan:\n"))
                    .unwrap_or_else(|| panic!("{plan}"));
                assert!(vector.contains("KNNVectorDistance"), "{plan}");
                assert!(!vector.contains("MatchQuery"), "{plan}");
                assert!(fts.contains("MatchQuery"), "{plan}");
                assert!(!fts.contains("KNNVectorDistance"), "{plan}");
                for leg in [vector, fts] {
                    // The default RRF window, not the caller's limit and offset.
                    // A batched vector search has no limit node and shows `k`.
                    assert!(leg.contains("fetch=50") || leg.contains("k=50"), "{plan}");
                    assert!(leg.contains("id < "), "{plan}");
                    assert_eq!(leg.contains("output_rows="), plan == &analyzed, "{plan}");
                }
            }
        }

        // An error in either search reaches the caller.
        let missing_text = FullTextSearchQuery::new("apple".to_string())
            .with_column("missing".to_string())
            .unwrap();
        for query in [
            rank_window_query(&table).full_text_search(missing_text),
            rank_window_query(&table).column("missing"),
        ] {
            for err in [
                query.explain_plan(false).await.unwrap_err(),
                query.analyze_plan().await.unwrap_err(),
            ] {
                assert!(err.to_string().contains("missing"), "{err}");
            }
        }
    }

    /// The namespace protocol has no plan analysis. Running it in Embedded on a
    /// branch or pinned handle would read rows without server authorization.
    #[tokio::test]
    async fn test_hybrid_analyze_plan_keeps_namespace_authorization() {
        use crate::connection::NamespaceClientPushdownOperation;
        use lance_namespace::LanceNamespace;
        use lance_namespace::models::QueryTableRequest;

        #[derive(Debug)]
        struct DeniedNamespace;
        #[async_trait::async_trait]
        impl LanceNamespace for DeniedNamespace {
            fn namespace_id(&self) -> String {
                "denied".into()
            }
            async fn query_table(&self, _: QueryTableRequest) -> lance::Result<bytes::Bytes> {
                Err(lance_namespace::error::NamespaceError::PermissionDenied {
                    message: "query denied".into(),
                }
                .into())
            }
        }

        let main = rank_window_table(&[(1, "apple", [0.0, 1.0]), (2, "apple", [1.0, 0.0])]).await;
        let version = main.version().await.unwrap();
        let branch = main
            .create_branch("exp", lance::dataset::refs::Ref::VersionNumber(version))
            .await
            .unwrap();
        let pin = |table: &Table| {
            let native = table.as_native().unwrap().clone();
            async move { Table::from(native.checkout_current().await.unwrap()) }
        };
        let pinned_main = pin(&main).await;
        let pinned_branch = pin(&branch).await;

        for (table, selector) in [
            (main, None),
            (pinned_main, Some(format!("version {version}"))),
            (branch, Some("branch 'exp'".to_string())),
            (pinned_branch, Some("branch 'exp'".to_string())),
        ] {
            let mut native = table.as_native().unwrap().clone();
            native.namespace_client = Some(Arc::new(DeniedNamespace));
            // Without QueryTable pushdown, no server authorizes the queries.
            let local = Table::from(Arc::new(native.clone()) as Arc<dyn BaseTable>);
            let plan = rank_window_query(&local).analyze_plan().await.unwrap();
            assert!(plan.contains("output_rows="), "{plan}");

            native
                .pushdown_operations
                .insert(NamespaceClientPushdownOperation::QueryTable);
            let table = Table::from(Arc::new(native) as Arc<dyn BaseTable>);
            let query = rank_window_query(&table);

            let Err(err) = query.execute().await else {
                panic!("the namespace must authorize the query");
            };
            assert!(err.to_string().contains("query denied"), "{err}");
            // Explaining does not execute the query.
            let plan = query.explain_plan(false).await.unwrap();
            assert!(plan.contains("FTS Search Plan:"), "{plan}");
            // The server returns the selected columns with the rows it authorizes.
            assert!(!plan.contains(HYBRID_TAKE), "{plan}");

            let analyzed = query.analyze_plan().await;
            match selector {
                Some(selector) => {
                    let err = analyzed.unwrap_err();
                    assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
                    assert!(err.to_string().contains(&selector), "{err}");
                }
                // The latest version of main is still analyzed in Embedded. A
                // checkout after the check must not change what is read.
                None => {
                    assert!(analyzed.unwrap().contains("output_rows=2"));
                    let rows = local.query().execute().await.unwrap();
                    let rows = rows.try_collect::<Vec<_>>().await.unwrap();
                    local.add(rows).execute().await.unwrap();
                    let handle = table.clone();
                    let checkout: HybridBetweenLegs =
                        Box::pin(async move { handle.checkout(version).await });
                    let plan = HYBRID_BETWEEN_LEGS
                        .scope(
                            std::cell::RefCell::new(Some(checkout)),
                            query.analyze_plan(),
                        )
                        .await
                        .unwrap();
                    let (vector, fts) = plan.split_once("FTS Search Plan:").unwrap();
                    for leg in [vector, fts] {
                        assert!(leg.contains("output_rows=4"), "{plan}");
                    }
                    let err = query.analyze_plan().await.unwrap_err();
                    assert!(err.to_string().contains("version"), "{err}");
                }
            }
        }
    }

    /// A custom reranker scores every candidate it is given, so it keeps the
    /// caller's `limit + offset` budget per side, and `limit(0)` is unchanged.
    #[tokio::test]
    async fn test_hybrid_search_custom_reranker_keeps_limit_plus_offset_per_side() {
        #[derive(Debug, Default)]
        struct Recording(std::sync::Mutex<Vec<(usize, usize)>>);

        #[async_trait::async_trait]
        impl Reranker for Recording {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                self.0
                    .lock()
                    .unwrap()
                    .push((vector_results.num_rows(), fts_results.num_rows()));
                RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await
            }
        }

        let rows = (0..60)
            .map(|id| (id, "apple", [id as f32, 0.0]))
            .collect::<Vec<_>>();
        let table = rank_window_table(&rows).await;

        for (limit, offset) in [(5, 0), (3, 2)] {
            let recording = Arc::new(Recording::default());
            let results = collect_hybrid(
                rank_window_query(&table)
                    .rerank(recording.clone())
                    .limit(limit)
                    .offset(offset),
            )
            .await;
            assert_eq!(results.num_rows(), limit);
            let per_side = limit + offset;
            assert_eq!(
                *recording.0.lock().unwrap(),
                vec![(per_side, per_side)],
                "limit({limit}).offset({offset})"
            );
        }

        // `limit(0)` gets no floor and keeps its existing Embedded behavior,
        // with or without a reranker: an error with no offset, and no rows
        // with an offset.
        for custom in [false, true] {
            let query = |offset| {
                let query = rank_window_query(&table).limit(0).offset(offset);
                if custom {
                    query.rerank(Arc::new(Recording::default()))
                } else {
                    query
                }
            };
            let err = match query(0).execute().await {
                Ok(stream) => stream.try_collect::<Vec<_>>().await.err(),
                Err(err) => Some(err),
            }
            .expect("limit(0) without an offset must fail on Embedded");
            assert!(err.to_string().contains("k must be positive"), "{err}");
            assert_eq!(collect_hybrid(query(2)).await.num_rows(), 0);
        }
    }

    /// A Boolean query has no single query string, so a reranker gets the text
    /// of its MUST clauses, then of its SHOULD clauses.
    #[tokio::test]
    async fn test_reranker_receives_boolean_query_text() {
        use crate::index::scalar::{BooleanQuery, BoostQuery, FtsQuery, MatchQuery, Occur};

        #[derive(Debug, Default)]
        struct Recording(std::sync::Mutex<Vec<String>>);

        #[async_trait::async_trait]
        impl Reranker for Recording {
            async fn rerank_fts(&self, query: &str, results: RecordBatch) -> Result<RecordBatch> {
                self.0.lock().unwrap().push(query.to_string());
                RRFReranker::default().rerank_fts(query, results).await
            }

            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                self.0.lock().unwrap().push(query.to_string());
                RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await
            }
        }

        let table =
            rank_window_table(&[(0, "apple pie", [0.0, 0.0]), (1, "apple tart", [1.0, 0.0])]).await;
        let clause = |text: &str| FtsQuery::from(MatchQuery::new(text.to_string()));
        let boolean = FtsQuery::from(BooleanQuery::new(vec![
            (Occur::Should, clause("pie")),
            (Occur::MustNot, clause("tart")),
            (Occur::Must, clause("apple")),
        ]));
        let boost = FtsQuery::from(BoostQuery::new(boolean.clone(), clause("tart"), None));

        for query in [boolean, boost] {
            let query = FullTextSearchQuery::new_query(query);
            let recording = Arc::new(Recording::default());
            let hybrid = table
                .query()
                .nearest_to(&[0.0_f32, 0.0])
                .unwrap()
                .full_text_search(query.clone())
                .rerank(recording.clone());
            assert_eq!(collect_hybrid(hybrid.clone()).await.num_rows(), 2);
            hybrid.output_schema().await.unwrap();
            let batched = hybrid.add_query_vector(&[1.0_f32, 0.0]).unwrap();
            assert_eq!(collect_hybrid(batched).await.num_rows(), 4);
            let fts = table
                .query()
                .full_text_search(query)
                .rerank(recording.clone());
            let hits = fts.execute().await.unwrap();
            assert_eq!(hits.try_collect::<Vec<_>>().await.unwrap()[0].num_rows(), 1);
            // One hybrid search, its schema, two query vectors and one text search.
            assert_eq!(*recording.0.lock().unwrap(), vec!["apple pie"; 5]);
        }
    }

    /// The default RRF window must not make an HNSW query fail on an explicit
    /// `ef` that suited the caller's own `limit + offset`.
    #[tokio::test]
    async fn test_hybrid_search_rank_window_respects_explicit_ef() {
        let rows = (0..60)
            .map(|id| (id, "apple", [id as f32, (id % 7) as f32]))
            .collect::<Vec<_>>();
        let table = rank_window_table(&rows).await;
        table
            .create_index(
                &["vector"],
                Index::IvfHnswFlat(
                    crate::index::vector::IvfHnswFlatIndexBuilder::default().num_partitions(1),
                ),
            )
            .execute()
            .await
            .unwrap();

        for (limit, ef, refine_factor) in [(5, 10, None), (10, 10, None), (5, 10, Some(2))] {
            let mut query = rank_window_query(&table).limit(limit).ef(ef);
            if let Some(refine_factor) = refine_factor {
                query = query.refine_factor(refine_factor);
            }
            let results = collect_hybrid(query).await;
            assert_eq!(
                results.num_rows(),
                limit,
                "limit({limit}).ef({ef}), refine_factor {refine_factor:?}"
            );
        }

        // A caller's own window above `ef` still fails, as it does without
        // the floor.
        let err = match rank_window_query(&table).limit(20).ef(10).execute().await {
            Ok(stream) => stream.try_collect::<Vec<_>>().await.err(),
            Err(err) => Some(err),
        }
        .expect("limit above ef must fail");
        assert!(
            err.to_string()
                .contains("ef must be greater than or equal to k"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_hybrid_search_restores_distances_per_query_vector() {
        #[derive(Debug)]
        struct KeepVectorHits;

        #[async_trait::async_trait]
        impl Reranker for KeepVectorHits {
            fn restore_original_scores(&self) -> bool {
                true
            }

            async fn rerank_hybrid(
                &self,
                _query: &str,
                vector_results: RecordBatch,
                _fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                let relevance = Float32Array::from(vec![1.0; vector_results.num_rows()]);
                Ok(vector_results.try_with_column(
                    ArrowField::new("_relevance_score", DataType::Float32, false),
                    Arc::new(relevance),
                )?)
            }
        }

        let conn = connect("memory://").execute().await.unwrap();
        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["apple", "banana"])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(1.0), Some(0.0)]),
                            Some(vec![Some(0.0), Some(1.0)]),
                        ],
                        dims,
                    ),
                ),
            ],
        )
        .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let by_id_and_query = |batches: Vec<RecordBatch>| {
            let mut distances = HashMap::new();
            for batch in batches {
                let ids = batch["id"].as_primitive::<Int32Type>();
                let query_indices = batch["query_index"].as_primitive::<Int32Type>();
                let values = batch["_distance"].as_primitive::<Float32Type>();
                for i in 0..batch.num_rows() {
                    distances.insert((ids.value(i), query_indices.value(i)), values.value(i));
                }
            }
            distances
        };
        let expected = by_id_and_query(
            table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .add_query_vector(&[0.0_f32, 1.0])
                .unwrap()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        assert_eq!(expected.len(), 4);
        assert_ne!(expected[&(1, 0)], expected[&(1, 1)]);

        for norm in [NormalizeMethod::Score, NormalizeMethod::Rank] {
            let results = table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .add_query_vector(&[0.0_f32, 1.0])
                .unwrap()
                .full_text_search(FullTextSearchQuery::new("apple".to_string()))
                .rerank(Arc::new(KeepVectorHits))
                .norm(norm)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(by_id_and_query(results), expected);
        }
    }

    #[tokio::test]
    async fn test_hybrid_search_fuses_each_query_vector() {
        let conn = connect("memory://").execute().await.unwrap();
        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2])),
                Arc::new(StringArray::from(vec![
                    "red apple",
                    "green apple",
                    "banana",
                ])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(0.0), Some(0.0)]),
                            Some(vec![Some(10.0), Some(10.0)]),
                            Some(vec![Some(10.0), Some(10.1)]),
                        ],
                        dims,
                    ),
                ),
            ],
        )
        .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        // The ids each query vector gets, in result order.
        let ids_per_query = |batches: Vec<RecordBatch>| {
            let mut ids: HashMap<i32, Vec<i32>> = HashMap::new();
            for batch in batches {
                let query_indices = batch["query_index"].as_primitive::<Int32Type>();
                let batch_ids = batch["id"].as_primitive::<Int32Type>();
                for i in 0..batch.num_rows() {
                    ids.entry(query_indices.value(i))
                        .or_default()
                        .push(batch_ids.value(i));
                }
            }
            ids
        };
        let hybrid = |first: [f32; 2], second: [f32; 2]| {
            table
                .query()
                .nearest_to(&first)
                .unwrap()
                .add_query_vector(&second)
                .unwrap()
                .full_text_search(FullTextSearchQuery::new("apple".to_string()))
        };

        // Each query vector is fused with the text matches on its own.
        let results = hybrid([0.0, 0.0], [10.0, 10.0])
            .limit(10)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let ids = ids_per_query(results);
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[&0][0], 0);
        assert_eq!(ids[&1][0], 1);
        for query_ids in ids.values() {
            let mut query_ids = query_ids.clone();
            query_ids.sort();
            assert_eq!(query_ids, vec![0, 1, 2]);
        }

        // As in a batched vector search, the limit applies to each query vector.
        let query = hybrid([0.0, 0.0], [10.0, 10.0]).limit(2);
        let planned = query.output_schema().await.unwrap();
        let results = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(planned.fields(), results[0].schema().fields());
        let ids = ids_per_query(results);
        assert_eq!(ids[&0].len(), 2);
        assert_eq!(ids[&1].len(), 2);

        // A query vector whose vector search finds nothing keeps the text matches.
        for (first, second) in [
            ([0.0, 0.0], [100.0, 100.0]),
            ([100.0, 100.0], [200.0, 200.0]),
        ] {
            let results = hybrid(first, second)
                .distance_range(None, Some(1.0))
                .limit(10)
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut ids = ids_per_query(results);
            for query_ids in ids.values_mut() {
                query_ids.sort();
            }
            assert_eq!(ids, HashMap::from([(0, vec![0, 1]), (1, vec![0, 1])]));
        }

        // The reverse: a full-text search that finds nothing still fuses each
        // query vector on its own, so the limit applies to each one.
        let query = table
            .query()
            .nearest_to(&[0.0f32, 0.0])
            .unwrap()
            .add_query_vector(&[10.0f32, 10.0])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("cherry".to_string()))
            .limit(1);
        let planned = query.output_schema().await.unwrap();
        let results = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(planned.fields(), results[0].schema().fields());
        assert_eq!(
            ids_per_query(results),
            HashMap::from([(0, vec![0]), (1, vec![1])])
        );

        // A custom reranker can return different columns for different query
        // vectors. Planning runs it once, on empty inputs, so a batch whose
        // pages disagree is rejected rather than returning a schema that
        // `output_schema()` did not report.
        #[derive(Debug)]
        struct NonEmptyLeg;

        #[async_trait::async_trait]
        impl Reranker for NonEmptyLeg {
            async fn rerank_hybrid(
                &self,
                _query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                let batch = if vector_results.num_rows() == 0 && fts_results.num_rows() > 0 {
                    fts_results
                } else {
                    vector_results
                };
                let scores = Arc::new(Float32Array::from(vec![1.0; batch.num_rows()]));
                let mut fields = batch.schema().fields().to_vec();
                fields.push(Arc::new(ArrowField::new(
                    "_relevance_score",
                    DataType::Float32,
                    false,
                )));
                let mut columns = batch.columns().to_vec();
                columns.push(scores);
                Ok(RecordBatch::try_new(
                    Arc::new(ArrowSchema::new(fields)),
                    columns,
                )?)
            }
        }

        let query = hybrid([0.0, 0.0], [100.0, 100.0])
            .distance_range(None, Some(1.0))
            .select(Select::columns(&["id"]))
            .rerank(Arc::new(NonEmptyLeg))
            .limit(10);
        let planned = query.output_schema().await.unwrap();
        assert!(planned.field_with_name("_score").is_err());
        let err = match query.execute().await {
            Ok(stream) => stream.try_collect::<Vec<_>>().await.unwrap_err(),
            Err(err) => err,
        };
        assert!(err.to_string().contains("different columns"), "{err}");
    }

    #[tokio::test]
    async fn test_hybrid_search_offset_matches_same_window_slice_and_handles_edges() {
        #[derive(Debug)]
        struct ExtraColReranker;

        #[async_trait::async_trait]
        impl Reranker for ExtraColReranker {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                let batch = RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await?;
                let tag = StringArray::from(vec!["custom"; batch.num_rows()]);
                Ok(batch.try_with_column(
                    ArrowField::new("reranker_tag", DataType::Utf8, false),
                    Arc::new(tag),
                )?)
            }
        }

        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec![
                    "alpha beta",
                    "alpha alpha",
                    "alpha gamma",
                    "alpha delta",
                    "alpha epsilon",
                    "alpha zeta",
                ])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(0.0), Some(0.0)]),
                            Some(vec![Some(1.0), Some(0.0)]),
                            Some(vec![Some(2.0), Some(0.0)]),
                            Some(vec![Some(3.0), Some(0.0)]),
                            Some(vec![Some(4.0), Some(0.0)]),
                            Some(vec![Some(5.0), Some(0.0)]),
                        ],
                        dims,
                    ),
                ),
            ],
        )
        .unwrap();

        let table = conn
            .create_table("hybrid_offset", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .replace(true)
            .execute()
            .await
            .unwrap();

        // Same-window oracle: `.limit(2).offset(2)` must match rows `[2..4]` of
        // `.limit(4).offset(0)`. Both fetch the same default RRF window,
        // `max(limit + offset, 50)`, from each search.
        let full_window = table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .with_row_id()
            .limit(4)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let full_window = concat_batches(&full_window[0].schema(), &full_window).unwrap();
        assert_eq!(full_window.num_rows(), 4);

        let paged = table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .with_row_id()
            .limit(2)
            .offset(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let paged = concat_batches(&paged[0].schema(), &paged).unwrap();
        let expected = full_window.slice(2, 2);
        assert_eq!(paged.num_rows(), 2);
        assert_eq!(
            paged["id"].as_primitive::<Int32Type>().values(),
            expected["id"].as_primitive::<Int32Type>().values()
        );
        assert_eq!(
            paged["_relevance_score"]
                .as_primitive::<Float32Type>()
                .values(),
            expected["_relevance_score"]
                .as_primitive::<Float32Type>()
                .values()
        );

        // `offset >= num_rows` returns an empty batch preserving output schema and
        // custom reranker columns.
        let past_eof = table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .rerank(Arc::new(ExtraColReranker))
            .limit(2)
            .offset(100)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(past_eof.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
        assert!(
            past_eof[0]
                .schema()
                .column_with_name("reranker_tag")
                .is_some()
        );
        assert!(
            past_eof[0]
                .schema()
                .column_with_name("_relevance_score")
                .is_some()
        );

        // Zero-limit baseline preservation on native tables:
        // - `limit(0)` / `limit(0).offset(0)` rejects `k = 0` with "k must be positive".
        // - `limit(0).offset(2)` preserves the baseline empty batch with valid schema.
        let err_zero_no_offset = table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .limit(0)
            .execute()
            .await
            .err()
            .expect("limit(0) without positive offset must reject k = 0");
        assert!(
            matches!(&err_zero_no_offset, Error::InvalidInput { message } if message.contains("k must be positive")),
            "unexpected error for limit(0): {err_zero_no_offset:?}"
        );

        let err_zero_offset_zero = table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .limit(0)
            .offset(0)
            .execute()
            .await
            .err()
            .expect("limit(0).offset(0) must reject k = 0");
        assert!(
            matches!(&err_zero_offset_zero, Error::InvalidInput { message } if message.contains("k must be positive")),
            "unexpected error for limit(0).offset(0): {err_zero_offset_zero:?}"
        );

        let zero_with_offset = table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .limit(0)
            .offset(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            zero_with_offset.iter().map(|b| b.num_rows()).sum::<usize>(),
            0
        );
        assert!(
            zero_with_offset[0]
                .schema()
                .column_with_name("_relevance_score")
                .is_some()
        );

        // Deep-pagination memory footprint regression: slicing a small page from
        // a wide-vector rerank window must not retain the discarded rows' backing
        // buffers (nor may an EOF empty page retain the window).
        let dim = 768usize;
        let wide_rows = 128usize;
        let wide_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dim as i32,
                ),
                true,
            ),
        ]));
        let wide_batch = RecordBatch::try_new(
            wide_schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..wide_rows as i32)),
                Arc::new(StringArray::from(vec!["alpha beta"; wide_rows])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        (0..wide_rows).map(|r| {
                            Some(
                                (0..dim)
                                    .map(|c| Some(if c == 0 { r as f32 } else { 0.0 }))
                                    .collect::<Vec<_>>(),
                            )
                        }),
                        dim as i32,
                    ),
                ),
            ],
        )
        .unwrap();
        let wide_table = conn
            .create_table("hybrid_offset_memory_test", wide_batch)
            .execute()
            .await
            .unwrap();
        wide_table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let query_vec = vec![0.0_f32; dim];
        let full_window = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .limit(124)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let full_window_bytes: usize = full_window
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum();

        let deep_page = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .limit(4)
            .offset(120)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(deep_page.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
        let deep_page_bytes: usize = deep_page
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum();
        assert!(
            deep_page_bytes * 4 < full_window_bytes,
            "deep page ({deep_page_bytes} B) must not retain full window ({full_window_bytes} B)"
        );

        let eof_wide = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .limit(4)
            .offset(500)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(eof_wide.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
        assert!(eof_wide[0].schema().column_with_name("vector").is_some());
        let eof_wide_bytes: usize = eof_wide
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum();
        assert!(
            eof_wide_bytes < 4096,
            "EOF empty page ({eof_wide_bytes} B) must not retain rerank window buffers"
        );

        // End-to-end custom hybrid reranker returning shared-buffer & edge-layout
        // Arrow columns (`Utf8View`, `ListView<Utf8View>`, ordered
        // `Dictionary<UInt16, Utf8>` with reversed keys, zero-field `Struct<>`,
        // and zero-width `FixedSizeList<Float32, 0>`):
        // deep pagination (and `offset == 0` truncation) must preserve values,
        // ordered dictionary category order, empty-struct/zero-width lengths,
        // and schema while compacting away unreferenced buffers and entries.
        #[derive(Debug)]
        struct WideViewDictReranker;

        #[async_trait::async_trait]
        impl Reranker for WideViewDictReranker {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                use arrow_array::types::Int32Type;
                use arrow_array::{
                    ArrayRef, DictionaryArray, ListViewArray, StringViewArray, StructArray,
                    UInt16Array,
                };
                use arrow_buffer::ScalarBuffer;
                use arrow_schema::Fields;

                let base = RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await?;
                let n = base.num_rows();
                let ids = base["id"].as_primitive::<Int32Type>();
                let pad = "x".repeat(1024);
                let view_vals: Vec<String> = (0..n)
                    .map(|i| format!("view-{:04}-{pad}", ids.value(i)))
                    .collect();
                let lv_vals: Vec<String> = (0..n)
                    .map(|i| format!("lv-{:04}-{pad}", ids.value(i)))
                    .collect();
                // Ordered dictionary of 128 tiers (`tier-0000` < `tier-0001` < ...),
                // referenced in REVERSED key order (`127 - i`) so page rows reference
                // higher category indices before lower ones.
                let dict_vals: Vec<String> = (0..128usize)
                    .map(|k| format!("tier-{k:04}-{pad}"))
                    .collect();
                let view_col: ArrayRef = Arc::new(StringViewArray::from_iter_values(
                    view_vals.iter().map(String::as_str),
                ));
                let lv_field = Arc::new(ArrowField::new("item", DataType::Utf8View, false));
                let lv_child: ArrayRef = Arc::new(StringViewArray::from_iter_values(
                    lv_vals.iter().map(String::as_str),
                ));
                let lv_offsets = ScalarBuffer::from_iter(0..n as i32);
                let lv_sizes = ScalarBuffer::from(vec![1i32; n]);
                let lv_col: ArrayRef = Arc::new(
                    ListViewArray::try_new(lv_field.clone(), lv_offsets, lv_sizes, lv_child, None)
                        .expect("valid ListView<Utf8View>"),
                );
                let dict_keys = UInt16Array::from_iter_values((0..n).map(|i| (127 - i) as u16));
                let dict_values: ArrayRef = Arc::new(StringArray::from(dict_vals));
                let dict_col: ArrayRef = Arc::new(
                    DictionaryArray::try_new(dict_keys, dict_values)
                        .expect("valid dictionary array"),
                );
                let empty_struct_col: ArrayRef = Arc::new(
                    StructArray::try_new_with_length(Fields::empty(), vec![], None, n)
                        .expect("valid empty struct array"),
                );
                let zero_fsl_field = Arc::new(ArrowField::new("item", DataType::Float32, true));
                let zero_fsl_col: ArrayRef = Arc::new(
                    FixedSizeListArray::try_new_with_length(
                        zero_fsl_field.clone(),
                        0,
                        Arc::new(Float32Array::from(Vec::<f32>::new())),
                        None,
                        n,
                    )
                    .expect("valid zero-width FixedSizeListArray"),
                );

                let batch = base.try_with_column(
                    ArrowField::new("summary_view", DataType::Utf8View, false),
                    view_col,
                )?;
                let batch = batch.try_with_column(
                    ArrowField::new("tags_list_view", DataType::ListView(lv_field), false),
                    lv_col,
                )?;
                let batch = batch.try_with_column(
                    ArrowField::new(
                        "category_dict",
                        DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
                        false,
                    )
                    .with_dict_is_ordered(true),
                    dict_col,
                )?;
                let batch = batch.try_with_column(
                    ArrowField::new("empty_meta", DataType::Struct(Fields::empty()), false),
                    empty_struct_col,
                )?;
                Ok(batch.try_with_column(
                    ArrowField::new(
                        "empty_fsl",
                        DataType::FixedSizeList(zero_fsl_field, 0),
                        false,
                    ),
                    zero_fsl_col,
                )?)
            }
        }

        let vd_full = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .rerank(Arc::new(WideViewDictReranker))
            .limit(122)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let vd_full_batch = concat_batches(&vd_full[0].schema(), &vd_full).unwrap();
        let vd_full_bytes: usize = vd_full.iter().map(RecordBatch::get_array_memory_size).sum();

        // Also check `offset == 0` truncation with empty struct & zero-width FSL.
        let vd_head = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .rerank(Arc::new(WideViewDictReranker))
            .limit(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let vd_head_batch = concat_batches(&vd_head[0].schema(), &vd_head).unwrap();
        assert_eq!(vd_head_batch.num_rows(), 2);
        assert_eq!(vd_head_batch["empty_meta"].len(), 2);
        assert_eq!(vd_head_batch["empty_fsl"].len(), 2);

        let vd_page = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .rerank(Arc::new(WideViewDictReranker))
            .limit(2)
            .offset(120)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let vd_page_batch = concat_batches(&vd_page[0].schema(), &vd_page).unwrap();
        assert_eq!(vd_page_batch.num_rows(), 2);
        assert_eq!(vd_page_batch.schema(), vd_full_batch.schema());
        assert_eq!(
            vd_page_batch
                .schema()
                .field_with_name("category_dict")
                .unwrap()
                .dict_is_ordered(),
            Some(true)
        );
        assert_eq!(vd_page_batch["empty_meta"].len(), 2);
        assert_eq!(vd_page_batch["empty_fsl"].len(), 2);

        let expected_ids: Vec<i32> = vd_full_batch["id"]
            .as_primitive::<arrow_array::types::Int32Type>()
            .values()[120..122]
            .to_vec();
        let actual_ids: Vec<i32> = vd_page_batch["id"]
            .as_primitive::<arrow_array::types::Int32Type>()
            .values()
            .to_vec();
        assert_eq!(actual_ids, expected_ids);

        let view_col = vd_page_batch["summary_view"]
            .as_any()
            .downcast_ref::<arrow_array::StringViewArray>()
            .expect("summary_view must stay Utf8View");
        let lv_col = vd_page_batch["tags_list_view"]
            .as_any()
            .downcast_ref::<arrow_array::ListViewArray>()
            .expect("tags_list_view must stay ListView<Utf8View>");
        let lv_child = lv_col
            .values()
            .as_any()
            .downcast_ref::<arrow_array::StringViewArray>()
            .expect("tags_list_view child must stay Utf8View");
        let dict_col = vd_page_batch["category_dict"]
            .as_any()
            .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::UInt16Type>>()
            .expect("category_dict must stay Dictionary<UInt16, Utf8>");
        let dict_strs = dict_col
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("dictionary values must be Utf8");
        let pad = "x".repeat(1024);
        for (row, id) in expected_ids.iter().enumerate() {
            assert_eq!(view_col.value(row), format!("view-{id:04}-{pad}"));
            let lv_item = lv_col.value(row);
            let lv_item_view = lv_item
                .as_any()
                .downcast_ref::<arrow_array::StringViewArray>()
                .unwrap();
            assert_eq!(lv_item_view.len(), 1);
            assert_eq!(lv_item_view.value(0), format!("lv-{id:04}-{pad}"));
            let key = dict_col.keys().value(row) as usize;
            let expected_tier = 127 - (120 + row);
            assert_eq!(
                dict_strs.value(key),
                format!("tier-{expected_tier:04}-{pad}")
            );
        }
        // Ordered dictionary must keep ascending category order (`tier-0006` < `tier-0007`),
        // so row 0 (tier 7) maps to key 1 and row 1 (tier 6) maps to key 0.
        assert_eq!(dict_strs.len(), 2);
        assert!(
            dict_strs.value(0) < dict_strs.value(1),
            "ordered dictionary values must preserve ascending category order"
        );
        assert_eq!(dict_col.keys().values().as_ref(), &[1u16, 0u16]);

        let vd_page_bytes: usize = vd_page.iter().map(RecordBatch::get_array_memory_size).sum();
        assert!(
            vd_page_bytes * 4 < vd_full_bytes,
            "Utf8View/ListView/Dictionary deep page ({vd_page_bytes} B) must not retain full window ({vd_full_bytes} B)"
        );
        assert!(
            view_col.get_array_memory_size() < 8 * 1024,
            "compacted 2-row Utf8View ({} B) must not retain 122 KiB of discarded strings",
            view_col.get_array_memory_size()
        );
        assert!(
            lv_child.get_array_memory_size() < 8 * 1024,
            "compacted 2-row ListView<Utf8View> child ({} B) must not retain 122 KiB of discarded strings",
            lv_child.get_array_memory_size()
        );
        assert!(
            dict_col.get_array_memory_size() < 8 * 1024,
            "compacted 2-row Dictionary ({} B) must not retain 122 KiB of discarded entries",
            dict_col.get_array_memory_size()
        );

        // Regression tests for Gate 2 R4 compaction edge cases:
        // 1. Shared `ListView<Binary>` spans (2,048 rows referencing the SAME
        //    1 MiB payload must NOT expand to 2 GiB / OffsetOverflowError).
        // 2. Nested `ListView<FixedSizeList<Float32, 0>>` single-row slice must
        //    retain length 1 without hitting Arrow's zero-width `take` bug.
        // 3. 64-bit `Dictionary<UInt64, Null>` with key `1u64 << 32` into
        //    `NullArray::new((1usize << 32) + 1)` must compact without u32 narrowing panic.
        #[derive(Debug)]
        struct EdgeCompactionReranker;

        #[async_trait::async_trait]
        impl Reranker for EdgeCompactionReranker {
            async fn rerank_hybrid(
                &self,
                query: &str,
                vector_results: RecordBatch,
                fts_results: RecordBatch,
            ) -> Result<RecordBatch> {
                use arrow_array::{
                    ArrayRef, BinaryArray, DictionaryArray, ListViewArray, NullArray,
                };
                use arrow_buffer::ScalarBuffer;

                let base = RRFReranker::default()
                    .rerank_hybrid(query, vector_results, fts_results)
                    .await?;
                let n = base.num_rows();

                // 1. Shared ListView<Binary>: every row shares index 0 (16 KiB),
                //    while index 1 holds an unreferenced 16 KiB payload.
                let bin_field = Arc::new(ArrowField::new("item", DataType::Binary, false));
                let shared_payload = vec![0xABu8; 16 * 1024];
                let unused_payload = vec![0xCDu8; 16 * 1024];
                let bin_child: ArrayRef = Arc::new(BinaryArray::from_iter_values([
                    shared_payload.as_slice(),
                    unused_payload.as_slice(),
                ]));
                let shared_lv: ArrayRef = Arc::new(
                    ListViewArray::try_new(
                        bin_field.clone(),
                        ScalarBuffer::from(vec![0i32; n]),
                        ScalarBuffer::from(vec![1i32; n]),
                        bin_child,
                        None,
                    )
                    .expect("valid shared ListView<Binary>"),
                );

                // 2. Nested ListView<FixedSizeList<Float32, 0>>: each row holds
                //    one valid empty vector.
                let fsl0_item = Arc::new(ArrowField::new("item", DataType::Float32, true));
                let fsl0_type = DataType::FixedSizeList(fsl0_item.clone(), 0);
                let fsl0_child: ArrayRef = Arc::new(
                    FixedSizeListArray::try_new_with_length(
                        fsl0_item,
                        0,
                        Arc::new(Float32Array::from(Vec::<f32>::new())),
                        None,
                        n,
                    )
                    .expect("valid child zero-width FixedSizeList"),
                );
                let lv_fsl0_field = Arc::new(ArrowField::new("item", fsl0_type, false));
                let lv_fsl0: ArrayRef = Arc::new(
                    ListViewArray::try_new(
                        lv_fsl0_field.clone(),
                        ScalarBuffer::from_iter(0..n as i32),
                        ScalarBuffer::from(vec![1i32; n]),
                        fsl0_child,
                        None,
                    )
                    .expect("valid ListView<FixedSizeList<Float32, 0>>"),
                );

                // 3. 64-bit Dictionary<UInt64, Null> with key `1u64 << 32` (on 64-bit platforms).
                let big_key = if usize::BITS >= 64 { 1u64 << 32 } else { 1u64 };
                let big_nulls: ArrayRef = Arc::new(NullArray::new((big_key as usize) + 1));
                let big_dict: ArrayRef = Arc::new(
                    DictionaryArray::try_new(UInt64Array::from(vec![big_key; n]), big_nulls)
                        .expect("valid 64-bit Dictionary<UInt64, Null>"),
                );

                let batch = base.try_with_column(
                    ArrowField::new("shared_lv_bin", DataType::ListView(bin_field), false),
                    shared_lv,
                )?;
                let batch = batch.try_with_column(
                    ArrowField::new("nested_lv_fsl0", DataType::ListView(lv_fsl0_field), false),
                    lv_fsl0,
                )?;
                Ok(batch.try_with_column(
                    ArrowField::new(
                        "big_u64_dict",
                        DataType::Dictionary(Box::new(DataType::UInt64), Box::new(DataType::Null)),
                        false,
                    ),
                    big_dict,
                )?)
            }
        }

        // Single-row deep page exercises all three edge cases end-to-end.
        let edge_one = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .rerank(Arc::new(EdgeCompactionReranker))
            .limit(1)
            .offset(120)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let edge_one_batch = concat_batches(&edge_one[0].schema(), &edge_one).unwrap();
        assert_eq!(edge_one_batch.num_rows(), 1);
        let shared_lv_one = edge_one_batch["shared_lv_bin"]
            .as_any()
            .downcast_ref::<arrow_array::ListViewArray>()
            .unwrap();
        assert_eq!(shared_lv_one.values().len(), 1);
        let nested_lv_one = edge_one_batch["nested_lv_fsl0"]
            .as_any()
            .downcast_ref::<arrow_array::ListViewArray>()
            .unwrap();
        assert_eq!(nested_lv_one.len(), 1);
        assert_eq!(nested_lv_one.value(0).len(), 1);
        let big_dict_one = edge_one_batch["big_u64_dict"]
            .as_any()
            .downcast_ref::<arrow_array::DictionaryArray<arrow_array::types::UInt64Type>>()
            .unwrap();
        assert_eq!(big_dict_one.values().len(), 1);
        assert_eq!(big_dict_one.keys().value(0), 0);

        // Multi-row shared ListView<Binary> page preserves span sharing (values.len() == 1).
        let edge_many = wide_table
            .query()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(query_vec.as_slice())
            .unwrap()
            .rerank(Arc::new(EdgeCompactionReranker))
            .limit(64)
            .offset(60)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let edge_many_batch = concat_batches(&edge_many[0].schema(), &edge_many).unwrap();
        assert_eq!(edge_many_batch.num_rows(), 64);
        let shared_lv_many = edge_many_batch["shared_lv_bin"]
            .as_any()
            .downcast_ref::<arrow_array::ListViewArray>()
            .unwrap();
        assert_eq!(
            shared_lv_many.values().len(),
            1,
            "64 rows sharing one ListView<Binary> element must preserve span sharing"
        );
        assert!(
            shared_lv_many.values().get_array_memory_size() < 24 * 1024,
            "shared 16 KiB child must not be duplicated per row (got {} B)",
            shared_lv_many.values().get_array_memory_size()
        );

        // Direct 2,048-row × 1 MiB shared ListView<Binary> compaction must not
        // overflow i32 Binary offsets (would be 2 GiB if expanded per row).
        {
            use arrow_array::{ArrayRef, BinaryArray, ListViewArray};
            use arrow_buffer::ScalarBuffer;

            let one_mib = vec![0x55u8; 1024 * 1024];
            let bin_child: ArrayRef = Arc::new(BinaryArray::from_iter_values([one_mib.as_slice()]));
            let bin_field = Arc::new(ArrowField::new("item", DataType::Binary, false));
            let shared_2048 = ListViewArray::try_new(
                bin_field,
                ScalarBuffer::from(vec![0i32; 2048]),
                ScalarBuffer::from(vec![1i32; 2048]),
                bin_child,
                None,
            )
            .unwrap();
            let compacted =
                crate::dataloader::permutation::sort::compact_array_sliced(&shared_2048).unwrap();
            let compacted_lv = compacted.as_any().downcast_ref::<ListViewArray>().unwrap();
            assert_eq!(compacted_lv.len(), 2048);
            assert_eq!(compacted_lv.values().len(), 1);
        }

        // Documented growing-window caveat: across DIFFERENT candidate windows
        // (window 1 vs window 2), RRF scores can shift when a row enters both legs
        // at rank 2 (vec=[1,2], fts=[3,2]).
        let id_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            ROW_ID,
            DataType::UInt64,
            false,
        )]));
        let vec_w1 = RecordBatch::try_new(
            id_schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![1]))],
        )
        .unwrap();
        let fts_w1 = RecordBatch::try_new(
            id_schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![3]))],
        )
        .unwrap();
        let vec_w2 = RecordBatch::try_new(
            id_schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let fts_w2 =
            RecordBatch::try_new(id_schema, vec![Arc::new(UInt64Array::from(vec![3, 2]))]).unwrap();
        let rrf = RRFReranker::default();
        let p1 = rrf
            .rerank_hybrid("", vec_w1, fts_w1)
            .await
            .unwrap()
            .slice(0, 1);
        let p2 = rrf
            .rerank_hybrid("", vec_w2, fts_w2)
            .await
            .unwrap()
            .slice(1, 1);
        assert_eq!(p1[ROW_ID].as_primitive::<UInt64Type>().value(0), 1);
        assert_eq!(p2[ROW_ID].as_primitive::<UInt64Type>().value(0), 1);
    }

    #[tokio::test]
    async fn test_hybrid_search_empty_table() {
        let tmp_dir = tempdir().unwrap();
        let dataset_path = tmp_dir.path();
        let conn = connect(dataset_path.to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let dims = 2;

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));

        // ensure hybrid search is also supported on a fully empty table
        let vectors: Vec<Option<Vec<Option<f32>>>> = Vec::new();
        let record_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(vectors, dims),
                ),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("my_table", record_batch)
            .mode(CreateTableMode::Overwrite)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .replace(true)
            .execute()
            .await
            .unwrap();
        let fts_query = FullTextSearchQuery::new("b".to_string());
        let results = table
            .query()
            .full_text_search(fts_query)
            .limit(2)
            .nearest_to(&[-10.0, -10.0])
            .unwrap()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = &results[0];
        assert_eq!(0, batch.num_rows());
        let columns = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            columns,
            ["text", "vector", "_distance", "_score", "_relevance_score"]
        );
    }

    #[tokio::test]
    async fn test_hybrid_search_both_legs_empty_preserves_projection() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("grp", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["alpha", "beta"])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(0.0), Some(0.0)]),
                            Some(vec![Some(10.0), Some(10.0)]),
                        ],
                        dims,
                    ),
                ),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("my_table", batch)
            .mode(CreateTableMode::Overwrite)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .replace(true)
            .execute()
            .await
            .unwrap();

        for with_row_id in [false, true] {
            let mut query = table
                .query()
                .nearest_to(&[0.0, 0.0])
                .unwrap()
                .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
                .only_if("grp = 999")
                .select(Select::columns(&["id"]))
                .limit(1);
            if with_row_id {
                query = query.with_row_id();
            }

            let planned = query.output_schema().await.unwrap();
            let results = query
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(results.len(), 1);
            let result = &results[0];
            assert_eq!(result.num_rows(), 0);
            assert_eq!(result.schema().fields(), planned.fields());

            let result_schema = result.schema();
            let columns: Vec<&str> = result_schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect();
            let expected: Vec<&str> = if with_row_id {
                vec!["id", "_distance", "_rowid", "_score", "_relevance_score"]
            } else {
                vec!["id", "_distance", "_score", "_relevance_score"]
            };
            assert_eq!(columns, expected);
        }

        // Also cover postfilter dropping both legs' pre-filter top-1 candidate.
        let query = table
            .query()
            .nearest_to(&[0.0, 0.0])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .only_if("grp = 2")
            .postfilter()
            .rerank(Arc::new(
                crate::rerankers::linear_combination::LinearCombinationReranker::default(),
            ))
            .select(Select::columns(&["id"]))
            .with_row_id()
            .limit(1);
        let planned = query.output_schema().await.unwrap();
        let results = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 0);
        assert_eq!(results[0].schema().fields(), planned.fields());
        assert!(results[0].schema().field_with_name("id").is_ok());
    }

    #[tokio::test]
    async fn test_hybrid_query_output_schema_matches_execute() {
        let conn = connect("memory://").execute().await.unwrap();
        let dims = 2;
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    dims,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["hello world", "goodbye world"])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(1.0), Some(0.0)]),
                            Some(vec![Some(0.0), Some(1.0)]),
                        ],
                        dims,
                    ),
                ),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("my_table", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        // 1. Default hybrid query: includes _relevance_score and excludes _rowid.
        let q = table
            .query()
            .nearest_to(&[1.0_f32, 0.0])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("hello".to_string()))
            .limit(2);
        let planned = q.output_schema().await.unwrap();
        let executed = q
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(planned.fields(), executed[0].schema().fields());
        assert!(planned.field_with_name("_relevance_score").is_ok());
        assert!(planned.field_with_name(ROW_ID).is_err());

        // 2. Hybrid query with explicit with_row_id() and column projection.
        let q_proj = table
            .query()
            .nearest_to(&[1.0_f32, 0.0])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("hello".to_string()))
            .select(Select::columns(&["id"]))
            .with_row_id()
            .limit(2);
        let planned_proj = q_proj.output_schema().await.unwrap();
        let executed_proj = q_proj
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(planned_proj.fields(), executed_proj[0].schema().fields());
        assert!(planned_proj.field_with_name("_relevance_score").is_ok());
        assert!(planned_proj.field_with_name(ROW_ID).is_ok());

        // 3. Hybrid query selecting `_rowid` explicitly via Select (without `.with_row_id()`)
        // preserves `_rowid` in both output_schema() and execute().
        for selection in [
            Select::columns(&["id", ROW_ID]),
            Select::dynamic(&[("id", "id"), (ROW_ID, ROW_ID)]),
            Select::expr_projection(&[
                ("id", crate::expr::col("id")),
                (ROW_ID, crate::expr::col(ROW_ID)),
            ]),
        ] {
            let q_sel = table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .full_text_search(FullTextSearchQuery::new("hello".to_string()))
                .select(selection)
                .limit(2);
            let planned_sel = q_sel.output_schema().await.unwrap();
            let executed_sel = q_sel
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(planned_sel.fields(), executed_sel[0].schema().fields());
            assert!(planned_sel.field_with_name("_relevance_score").is_ok());
            assert!(planned_sel.field_with_name(ROW_ID).is_ok());
            assert!(executed_sel[0].column_by_name(ROW_ID).is_some());
        }

        // 4. Non-identity expressions aliased to `_rowid` are not treated as system
        // `_rowid` requests, do not collapse distinct rows during RRF fusion, and
        // preserve the aliased expression values in output.
        for (selection, label) in [
            (
                Select::expr_projection(&[
                    ("id", crate::expr::col("id")),
                    (ROW_ID, crate::expr::lit(0_i64)),
                ]),
                "expr",
            ),
            (
                Select::dynamic(&[("id", "id"), (ROW_ID, "CAST(0 AS BIGINT)")]),
                "dynamic",
            ),
        ] {
            let req = QueryRequest {
                select: selection.clone(),
                ..Default::default()
            };
            assert!(
                !req.requests_row_id(),
                "{label} alias should not be classified as a system _rowid request"
            );

            let q_alias = table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .full_text_search(FullTextSearchQuery::new("hello".to_string()))
                .select(selection)
                .limit(2);
            let planned_alias = q_alias.output_schema().await.unwrap();
            let executed_alias = q_alias
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(planned_alias.fields(), executed_alias[0].schema().fields());
            let total_rows: usize = executed_alias.iter().map(|b| b.num_rows()).sum();
            assert_eq!(
                total_rows, 2,
                "{label} alias must not collapse distinct rows"
            );
            let row_ids = executed_alias[0]
                .column_by_name(ROW_ID)
                .unwrap()
                .as_primitive::<arrow_array::types::Int64Type>();
            assert_eq!(row_ids.values(), &[0_i64, 0_i64]);
        }

        // 5. Temporary `_rowid` alias avoids colliding with reserved RTE fusion-key names.
        let mut colliding_select =
            Select::dynamic(&[("text", "text"), (ROW_ID, "CAST(0 AS BIGINT)")]);
        let reserved_pk = vec!["__lancedb_hybrid_row_id".to_string()];
        let chosen = alias_non_identity_row_id_projection(&mut colliding_select, &reserved_pk);
        assert_eq!(chosen.as_deref(), Some("__lancedb_hybrid_row_id_"));
    }

    // TODO: Implement a good FTS test data generator in lance_datagen.
    fn fts_test_data(nrows: usize) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new("id", DataType::Int32, false),
        ]));

        let ids: Int32Array = (1..=nrows as i32).collect();

        // Sample 1 - 3 tokens for each string value
        let tokens = ["a", "b", "c", "d", "e"];
        use rand::{Rng, rng};

        let mut rng = rng();
        let text: StringArray = (0..nrows)
            .map(|_| {
                let num_tokens = rng.random_range(1..=3); // 1 to 3 tokens
                let selected_tokens: Vec<&str> = tokens
                    .choose_multiple(&mut rng, num_tokens)
                    .cloned()
                    .collect();
                Some(selected_tokens.join(" "))
            })
            .collect();

        RecordBatch::try_new(schema, vec![Arc::new(text), Arc::new(ids)]).unwrap()
    }

    async fn run_query_request(table: &dyn BaseTable, query: AnyQuery) -> RecordBatch {
        use lance::io::RecordBatchStream;
        let stream = table.query(&query, Default::default()).await.unwrap();
        let schema = stream.schema();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        arrow::compute::concat_batches(&schema, &batches).unwrap()
    }

    async fn test_pagination(table: &dyn BaseTable, full_query: AnyQuery, page_size: usize) {
        // Get full results
        let full_results = run_query_request(table, full_query.clone()).await;

        // Then use limit & offset to do paginated queries, assert each
        // is the same as a slice of the full results
        let mut offset = 0;
        while offset < full_results.num_rows() {
            let mut paginated_query = full_query.clone();
            let limit = page_size.min(full_results.num_rows() - offset);
            match &mut paginated_query {
                AnyQuery::Query(query)
                | AnyQuery::VectorQuery(VectorQueryRequest { base: query, .. }) => {
                    query.limit = Some(limit);
                    query.offset = Some(offset);
                }
            }
            let paginated_results = run_query_request(table, paginated_query).await;
            let expected_slice = full_results.slice(offset, limit);
            assert_eq!(
                paginated_results, expected_slice,
                "Paginated results do not match expected slice at offset {}, for page size {}",
                offset, page_size
            );
            offset += page_size;
        }
    }

    #[tokio::test]
    async fn test_pagination_with_scan() {
        let db = connect("memory://test").execute().await.unwrap();
        let table = db
            .create_table("test_table", make_non_empty_batches())
            .execute()
            .await
            .unwrap();
        let query = AnyQuery::Query(table.query().into_request());
        test_pagination(table.base_table().as_ref(), query.clone(), 3).await;
        test_pagination(table.base_table().as_ref(), query, 10).await;
    }

    #[tokio::test]
    async fn test_pagination_with_fts() {
        let db = connect("memory://test").execute().await.unwrap();
        let data = fts_test_data(400);
        let table = db.create_table("test_table", data).execute().await.unwrap();

        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        let query = table
            .query()
            .full_text_search(FullTextSearchQuery::new("test".into()))
            .into_request();
        let query = AnyQuery::Query(query);
        test_pagination(table.base_table().as_ref(), query.clone(), 3).await;
        test_pagination(table.base_table().as_ref(), query, 10).await;
    }

    #[tokio::test]
    async fn test_pagination_with_vector_query() {
        let db = connect("memory://test").execute().await.unwrap();
        let table = db
            .create_table("test_table", make_non_empty_batches())
            .execute()
            .await
            .unwrap();
        let query_vector = vec![0.1_f32, 0.2, 0.3, 0.4];
        let query = table
            .query()
            .nearest_to(query_vector.as_slice())
            .unwrap()
            .limit(50)
            .into_request();
        let query = AnyQuery::VectorQuery(query);
        test_pagination(table.base_table().as_ref(), query.clone(), 3).await;
        test_pagination(table.base_table().as_ref(), query, 10).await;
    }

    #[tokio::test]
    async fn test_take_offsets() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let results = table
            .take_offsets(vec![5, 1, 17])
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 3);
        assert_eq!(results[0].num_columns(), 2);

        let mut ids = results[0]
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        ids.sort();

        assert_eq!(ids, vec![1, 5, 17]);

        // Select specific columns
        let results = table
            .take_offsets(vec![5, 1, 17])
            .select(Select::Columns(vec!["vector".to_string()]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 3);
        assert_eq!(results[0].num_columns(), 1);
    }

    #[rstest::rstest]
    #[case::single_row(1)]
    #[case::two_rows(2)]
    #[case::three_rows(3)]
    #[tokio::test]
    async fn test_take_offsets_preserves_duplicate_multiplicity(#[case] max_batch_length: u32) {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let results = table
            .take_offsets(vec![5, 1, 5, 17])
            .select(Select::Columns(vec!["id".to_string()]))
            .execute_with_options(QueryExecutionOptions {
                max_batch_length,
                ..Default::default()
            })
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert!(
            results
                .iter()
                .all(|batch| batch.num_rows() <= max_batch_length as usize)
        );
        assert!(results.iter().all(|batch| batch.num_columns() == 1));
        let mut ids = results
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 5, 5, 17]);
    }

    #[tokio::test]
    async fn test_take_offsets_plan_is_incremental() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let plan = table
            .take_offsets(vec![5, 1, 17])
            .create_plan(QueryExecutionOptions {
                max_batch_length: 1,
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(plan.properties().emission_type, EmissionType::Incremental);
        let displayed = DisplayableExecutionPlan::new(plan.as_ref())
            .indent(false)
            .to_string();
        assert!(displayed.contains("DirectTakeOffsetsExec"));
        assert!(!displayed.contains("CoalescePartitionsExec"));

        // Scan memory bounds fall back to Scanner + TakeRestoreExec.
        let fallback_plan = table
            .take_offsets(vec![5, 1, 17])
            .create_plan(QueryExecutionOptions {
                max_batch_length: 1,
                batch_readahead: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            fallback_plan.properties().emission_type,
            EmissionType::Incremental
        );
        let fallback_displayed = DisplayableExecutionPlan::new(fallback_plan.as_ref())
            .indent(false)
            .to_string();
        assert!(fallback_displayed.contains("TakeRestoreExec"));
        assert!(!fallback_displayed.contains("CoalescePartitionsExec"));
    }

    #[tokio::test]
    async fn test_take_into_request_preserves_duplicate_multiplicity() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let request = table.take_offsets(vec![5, 5]).into_request();
        assert_eq!(request.take_offsets, Some(vec![5, 5]));

        let batches = table
            .base_table()
            .query(&AnyQuery::Query(request), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }

    #[test]
    fn test_restore_take_batch_only_reorders_when_requested() {
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![17, 5, 1])) as Arc<dyn Array>,
            ),
            (
                "_rowoffset",
                Arc::new(UInt64Array::from(vec![17, 5, 1])) as Arc<dyn Array>,
            ),
        ])
        .unwrap();

        let restored =
            restore_take_batch(batch.clone(), &[5, 1, 5, 17], "_rowoffset", true, false).unwrap();
        assert_eq!(
            restored
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values(),
            &[17, 5, 5, 1]
        );

        let ordered = restore_take_batch(batch, &[5, 1, 5, 17], "_rowoffset", true, true).unwrap();
        assert_eq!(
            ordered
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values(),
            &[5, 1, 5, 17]
        );
    }

    async fn make_preserve_order_test_table(tmp_dir: &tempfile::TempDir) -> Table {
        let dataset_path = tmp_dir.path().join("preserve_order.lance");
        let conn = connect(dataset_path.to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = conn
            .create_table(
                "my_table",
                RecordBatch::try_from_iter([(
                    "idx",
                    Arc::new(Int32Array::from(vec![0, 1, 2, 3])) as Arc<dyn Array>,
                )])
                .unwrap(),
            )
            .execute()
            .await
            .unwrap();
        table
            .add(
                RecordBatch::try_from_iter([(
                    "idx",
                    Arc::new(Int32Array::from(vec![4, 5, 6, 7])) as Arc<dyn Array>,
                )])
                .unwrap(),
            )
            .execute()
            .await
            .unwrap();
        table.delete("idx IN (1, 6)").await.unwrap();
        table
    }

    fn collect_ids(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("idx")
                    .unwrap()
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[tokio::test]
    async fn test_take_offsets_applies_pagination_after_restoration() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let limited = table
            .take_offsets(vec![0, 1, 0, 2])
            .select(Select::Columns(vec!["id".to_string()]))
            .limit(3)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let limited = concat_batches(&limited[0].schema(), &limited).unwrap();
        assert_eq!(limited.num_rows(), 3);
        assert!(
            limited
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .all(|id| [0, 1, 2].contains(id))
        );

        let offset = table
            .take_offsets(vec![5, 1, 5, 17])
            .select(Select::Columns(vec!["id".to_string()]))
            .offset(1)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let offset = concat_batches(&offset[0].schema(), &offset).unwrap();
        assert_eq!(offset.num_rows(), 3);
        assert!(
            offset
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .all(|id| [1, 5, 17].contains(id))
        );
    }

    #[tokio::test]
    async fn test_ordered_take_bounds_gather_before_output_slicing() {
        let tmp_dir = tempdir().unwrap();
        let table = make_preserve_order_test_table(&tmp_dir).await;
        let plan = table
            .take_offsets(vec![5, 0, 5, 2, 99, 4, 0, 5])
            .preserve_order()
            .select(Select::Columns(vec!["idx".to_string()]))
            .create_plan(QueryExecutionOptions {
                max_batch_length: 3,
                ..Default::default()
            })
            .await
            .unwrap();

        // Test the physical operator, not execute_with_options' outer slicer.
        let batches = execute_plan(plan, Default::default())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![3, 3, 1]
        );
        assert_eq!(collect_ids(&batches), vec![7, 0, 7, 3, 5, 0, 7]);
    }

    #[tokio::test]
    async fn test_take_offsets_preserve_order_across_fragments_deletes_and_batches() {
        let tmp_dir = tempdir().unwrap();
        let table = make_preserve_order_test_table(&tmp_dir).await;
        let offsets = vec![5, 0, 5, 2, 99, 4, 0];
        let expected = vec![7, 0, 7, 3, 5, 0];

        let batches = table
            .take_offsets(offsets.clone())
            .preserve_order()
            .select(Select::Columns(vec!["idx".to_string()]))
            .execute_with_options(QueryExecutionOptions {
                max_batch_length: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert!(batches.iter().all(|batch| batch.num_rows() <= 1));
        assert_eq!(collect_ids(&batches), expected);

        let converted = table
            .take_offsets(offsets)
            .preserve_order()
            .select(Select::Columns(vec!["idx".to_string()]))
            .into_request();
        let batches = table
            .base_table()
            .query(
                &AnyQuery::Query(converted),
                QueryExecutionOptions::default(),
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_ids(&batches), expected);

        let batches = table
            .take_offsets(vec![])
            .preserve_order()
            .select(Select::Columns(vec!["idx".to_string()]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    }

    #[tokio::test]
    async fn test_take_offsets_preserve_order_paginates_after_restoration() {
        let tmp_dir = tempdir().unwrap();
        let table = make_preserve_order_test_table(&tmp_dir).await;

        let batches = table
            .take_offsets(vec![5, 0, 5, 2, 4, 0])
            .preserve_order()
            .select(Select::Columns(vec!["idx".to_string()]))
            .offset(2)
            .limit(4)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_ids(&batches), vec![7, 3, 5, 0]);
    }

    #[tokio::test]
    async fn test_take_offsets_preserve_order_rejects_order_by() {
        let tmp_dir = tempdir().unwrap();
        let table = make_preserve_order_test_table(&tmp_dir).await;

        let error = table
            .take_offsets(vec![0, 2])
            .preserve_order()
            .order_by(Some(vec![ColumnOrdering::asc_nulls_first(
                "idx".to_string(),
            )]))
            .execute()
            .await
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("preserve_order cannot be combined with an explicit order_by"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn test_take_offsets_create_plan_restores_occurrences() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let take = table
            .take_offsets(vec![5, 1, 5, 17])
            .select(Select::Columns(vec!["id".to_string()]));

        let plan = take
            .create_plan(QueryExecutionOptions::default())
            .await
            .unwrap();
        assert_eq!(plan.schema().fields().len(), 1);
        assert_eq!(plan.schema().field(0).name(), "id");
        let planned = execute_plan(plan, Default::default())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let planned = concat_batches(&planned[0].schema(), &planned).unwrap();
        let mut ids = planned
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 5, 5, 17]);
    }

    #[tokio::test]
    async fn test_take_offsets_plan_introspection_shows_restoration() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let take = table
            .take_offsets(vec![0, 1, 0, 2])
            .select(Select::Columns(vec!["id".to_string()]))
            .limit(3);

        let explained = take.explain_plan(false).await.unwrap();
        assert!(explained.contains("GlobalLimitExec"));
        assert!(explained.contains("DirectTakeOffsetsExec"));
        assert!(!explained.contains("CoalescePartitionsExec"));

        let analyzed = take.analyze_plan().await.unwrap();
        assert!(analyzed.contains("GlobalLimitExec"));
        assert!(analyzed.contains("DirectTakeOffsetsExec"));
        assert!(!analyzed.contains("CoalescePartitionsExec"));

        let fallback_explained = take
            .explain_plan_with_options(
                false,
                QueryExecutionOptions {
                    batch_readahead: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(fallback_explained.contains("GlobalLimitExec"));
        assert!(fallback_explained.contains("TakeRestoreExec"));
        assert!(!fallback_explained.contains("CoalescePartitionsExec"));
    }

    #[tokio::test]
    async fn test_take_scan_in_order_is_rejected_before_lookup() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let mut offsets = table
            .take_offsets(vec![5, 1, 17])
            .select(Select::Columns(vec!["id".to_string()]))
            .limit(2)
            .offset(1);
        offsets.mut_query().scan_in_order = Some(true);

        let plan_err = offsets
            .create_plan(QueryExecutionOptions::default())
            .await
            .expect_err("take planning must reject scan_in_order(true)");
        assert!(
            matches!(&plan_err, Error::InvalidInput { message }
                if message.contains("take by row id or offset")),
            "unexpected error: {plan_err}"
        );

        let execution_err = offsets
            .execute()
            .await
            .err()
            .expect("take execution must reject scan_in_order(true)");
        assert!(
            matches!(&execution_err, Error::InvalidInput { message }
                if message.contains("take by row id or offset")),
            "unexpected error: {execution_err}"
        );

        let explain_err = offsets
            .explain_plan(false)
            .await
            .expect_err("take explain must reject scan_in_order(true)");
        assert!(
            matches!(&explain_err, Error::InvalidInput { message }
                if message.contains("take by row id or offset")),
            "unexpected error: {explain_err}"
        );

        let mut row_ids = table.take_row_ids(vec![5, 1]);
        row_ids.mut_query().scan_in_order = Some(true);
        let row_id_err = row_ids
            .execute()
            .await
            .err()
            .expect("take by row id must reject scan_in_order(true)");
        assert!(
            matches!(&row_id_err, Error::InvalidInput { message }
                if message.contains("take by row id or offset")),
            "unexpected error: {row_id_err}"
        );

        // Allowing unordered scans leaves an ordinary take unchanged.
        let mut allowed = table.take_offsets(vec![5, 1]);
        allowed.mut_query().scan_in_order = Some(false);
        let batches = allowed
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            2
        );
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_strong_take_checks_for_a_new_version_once(
        #[values(false, true)] by_row_id: bool,
        #[values(false, true)] stable_row_ids: bool,
        // Sorting rules out the direct take.
        #[values(false, true)] sorted: bool,
    ) {
        let io_stats = IOTracker::default();
        let batch = arrow_array::record_batch!(("id", Int32, [0, 1, 2])).unwrap();
        let table = connect("memory://")
            .read_consistency_interval(Duration::ZERO)
            .execute()
            .await
            .unwrap()
            .create_table("t", batch)
            .write_options(WriteOptions {
                lance_write_params: Some(WriteParams {
                    enable_stable_row_ids: stable_row_ids,
                    store_params: Some(StorageParams {
                        backend_wrappers: vec![Arc::new(io_stats.clone())],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();

        let mut take = if by_row_id {
            table.take_row_ids(vec![1])
        } else {
            table.take_offsets(vec![1])
        };
        if sorted {
            take = take.order_by(Some(vec![ColumnOrdering::asc_nulls_first("id".into())]));
        }
        io_stats.incremental_stats(); // reset
        let batches: Vec<_> = take.execute().await.unwrap().try_collect().await.unwrap();
        let checks = io_stats
            .incremental_stats()
            .requests
            .iter()
            .filter(|request| {
                request.method.starts_with("list") && request.path.as_ref().contains("_versions")
            })
            .count();

        assert_eq!(batches[0]["id"].as_primitive::<Int32Type>().values(), &[1]);
        assert_eq!(checks, 1);

        let invalid = table
            .take_offsets(vec![1])
            .preserve_order()
            .order_by(Some(vec![ColumnOrdering::asc_nulls_first("id".into())]));
        assert!(invalid.execute().await.is_err());
        assert_io_eq!(io_stats.incremental_stats(), read_iops, 0);
    }

    #[rstest::rstest]
    #[case::unsorted(vec![5, 1, 17], vec![5, 1, 17])]
    #[case::duplicate_and_missing(vec![17, 5, 17, u64::MAX, 1], vec![17, 5, 17, 1])]
    #[case::empty(vec![], vec![])]
    #[tokio::test]
    async fn test_take_row_ids(#[case] requested: Vec<u64>, #[case] expected: Vec<i32>) {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;

        let results = table
            .take_row_ids(requested)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), expected.len());
        assert_eq!(results[0].num_columns(), 2);

        let ids = results[0]
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();

        assert_eq!(ids, expected);
    }

    #[rstest::rstest]
    #[case::stable(true)]
    #[case::physical(false)]
    #[tokio::test]
    async fn test_take_row_ids_deleted_and_pagination(#[case] stable: bool) {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let batch = arrow_array::record_batch!(
            ("id", Int32, [0, 1, 2, 3]),
            ("label", Utf8, ["a", "b", "c", "d"])
        )
        .unwrap();
        let table = conn
            .create_table("rows", vec![batch])
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(lance::dataset::WriteParams {
                    max_rows_per_file: 2,
                    max_rows_per_group: 2,
                    enable_stable_row_ids: stable,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let batches = table
            .query()
            .select(Select::columns(&["id"]))
            .with_row_id()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
        let row_ids: HashMap<_, _> = batch["id"]
            .as_primitive::<Int32Type>()
            .values()
            .iter()
            .copied()
            .zip(
                batch[ROW_ID]
                    .as_primitive::<UInt64Type>()
                    .values()
                    .iter()
                    .copied(),
            )
            .collect();
        table.delete("id = 1").await.unwrap();
        let take = table
            .take_row_ids(vec![
                row_ids[&3],
                row_ids[&1],
                row_ids[&3],
                u64::MAX,
                row_ids[&0],
            ])
            .select(Select::columns(&["label"]))
            .with_row_id()
            .offset(1)
            .limit(2);
        let batches = take
            .execute_with_options(QueryExecutionOptions {
                max_batch_length: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(batches.iter().all(|batch| batch.num_rows() <= 1));
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            actual["label"]
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("d"), Some("a")]
        );
        assert_eq!(
            actual[ROW_ID]
                .as_primitive::<UInt64Type>()
                .values()
                .as_ref(),
            &[row_ids[&3], row_ids[&0]]
        );
        let request = take.clone().into_request();
        let direct = table
            .base_table()
            .query(&AnyQuery::Query(request), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            concat_batches(&direct[0].schema(), &direct).unwrap(),
            actual
        );
        let plan = take
            .create_plan(QueryExecutionOptions::default())
            .await
            .unwrap();
        let planned = execute_plan(plan, Default::default())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            concat_batches(&planned[0].schema(), &planned).unwrap(),
            actual
        );
    }

    #[rstest::rstest]
    #[case::empty(Select::Columns(vec![]), vec![], vec![])]
    #[case::explicit_row_id(Select::columns(&[ROW_ID, "id"]), vec![ROW_ID, "id"], vec![5, 1, 17])]
    #[case::dynamic_alias(Select::dynamic(&[(ROW_ID, "20 - id"), ("__lancedb_take_row_id", "id")]), vec![ROW_ID, "__lancedb_take_row_id"], vec![15, 19, 3])]
    #[case::expr_alias(Select::expr_projection(&[(ROW_ID, lit(20) - col("id"))]), vec![ROW_ID], vec![15, 19, 3])]
    #[tokio::test]
    async fn test_take_row_ids_projection(
        #[case] selection: Select,
        #[case] names: Vec<&str>,
        #[case] values: Vec<i32>,
        #[values(false, true)] with_row_id: bool,
        #[values(false, true)] order_by: bool,
    ) {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let mut take = table.take_row_ids(vec![5, 1, 17]).select(selection);
        if with_row_id {
            take = take.with_row_id();
        }
        if order_by {
            take = take.order_by(Some(vec![ColumnOrdering::asc_nulls_first(
                "id".to_string(),
            )]));
        }
        let batches = take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(actual.num_rows(), 3);
        let mut expected_names = names.clone();
        if with_row_id {
            expected_names.retain(|name| *name != ROW_ID);
            expected_names.push(ROW_ID);
        }
        assert_eq!(
            actual
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            expected_names
        );
        if !values.is_empty() {
            let row_ids = actual.column_by_name(ROW_ID).unwrap();
            if row_ids.data_type() == &DataType::UInt64 {
                assert_eq!(
                    row_ids.as_primitive::<UInt64Type>().values().as_ref(),
                    if order_by { &[1, 5, 17] } else { &[5, 1, 17] }
                );
            } else {
                let mut expected = values;
                if order_by {
                    expected.swap(0, 1);
                }
                assert_eq!(
                    row_ids.as_primitive::<Int32Type>().values().as_ref(),
                    expected.as_slice()
                );
            }
        }
    }

    #[tokio::test]
    async fn test_take_row_ids_ignores_offset_preserve_flag_with_explicit_sort() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let mut request = table
            .take_row_ids(vec![17, 5, 1, 5])
            .order_by(Some(vec![ColumnOrdering::asc_nulls_first(
                "id".to_string(),
            )]))
            .offset(1)
            .limit(2)
            .into_request();
        request.preserve_order = true;

        let batches = table
            .base_table()
            .query(&AnyQuery::Query(request), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            actual["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[5, 5]
        );
    }

    #[tokio::test]
    async fn test_take_row_ids_explicit_order_by() {
        let tmp_dir = tempdir().unwrap();
        let table = make_test_table(&tmp_dir).await;
        let batches = table
            .take_row_ids(vec![17, 5, 1, 5])
            .order_by(Some(vec![ColumnOrdering::asc_nulls_first(
                "id".to_string(),
            )]))
            .offset(1)
            .limit(2)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            actual["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[5, 5]
        );
    }

    #[derive(Debug, Default)]
    struct ReverseOrderReranker {
        seen_rows: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Reranker for ReverseOrderReranker {
        async fn rerank_vector(
            &self,
            _query: &str,
            vector_results: RecordBatch,
        ) -> Result<RecordBatch> {
            let n = vector_results.num_rows();
            self.seen_rows
                .store(n, std::sync::atomic::Ordering::Relaxed);
            let indices = arrow_array::UInt32Array::from_iter_values((0..n as u32).rev());
            let mut batch = arrow::compute::take_record_batch(&vector_results, &indices)?;
            let scores = Float32Array::from_iter_values((0..n).map(|i| (n - i) as f32));
            batch = batch.try_with_column(relevance_score_field(), Arc::new(scores))?;
            Ok(batch)
        }

        async fn rerank_fts(&self, _query: &str, fts_results: RecordBatch) -> Result<RecordBatch> {
            let n = fts_results.num_rows();
            self.seen_rows
                .store(n, std::sync::atomic::Ordering::Relaxed);
            let indices = arrow_array::UInt32Array::from_iter_values((0..n as u32).rev());
            let mut batch = arrow::compute::take_record_batch(&fts_results, &indices)?;
            let scores = Float32Array::from_iter_values((0..n).map(|i| (n - i) as f32));
            batch = batch.try_with_column(relevance_score_field(), Arc::new(scores))?;
            Ok(batch)
        }

        async fn rerank_hybrid(
            &self,
            _query: &str,
            _vector_results: RecordBatch,
            _fts_results: RecordBatch,
        ) -> Result<RecordBatch> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_single_search_rerank_applies_offset_after_rerank() {
        let tmp_dir = tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
            ArrowField::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", DataType::Float32, true)),
                    2,
                ),
                false,
            ),
        ]));
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            vec![
                Some(vec![Some(0.0), Some(0.0)]),
                Some(vec![Some(1.0), Some(0.0)]),
                Some(vec![Some(2.0), Some(0.0)]),
                Some(vec![Some(3.0), Some(0.0)]),
            ],
            2,
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    "apple apple apple apple",
                    "apple apple apple",
                    "apple apple",
                    "apple",
                ])),
                Arc::new(vectors),
            ],
        )
        .unwrap();
        let table = conn.create_table("t", batch).execute().await.unwrap();
        table
            .create_index(&["text"], crate::index::Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let reverse = Arc::new(ReverseOrderReranker::default());
        let reranker: Arc<dyn Reranker> = reverse.clone();

        // Vector search: top 3 candidates are [0, 1, 2], reversed to [2, 1, 0], then offset(1).limit(2) -> [1, 0].
        let vec_batches = table
            .query()
            .nearest_to(&[0.0f32, 0.0])
            .unwrap()
            .limit(2)
            .offset(1)
            .rerank(reranker.clone())
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let vec_res = concat_batches(&vec_batches[0].schema(), &vec_batches).unwrap();
        assert_eq!(
            reverse.seen_rows.load(std::sync::atomic::Ordering::Relaxed),
            3
        );
        assert_eq!(
            vec_res["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[1, 0]
        );

        // FTS search: top 3 candidates are [0, 1, 2], reversed to [2, 1, 0], then offset(1).limit(2) -> [1, 0].
        let fts_batches = table
            .query()
            .full_text_search(FullTextSearchQuery::new("apple".to_string()))
            .limit(2)
            .offset(1)
            .rerank(reranker)
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let fts_res = concat_batches(&fts_batches[0].schema(), &fts_batches).unwrap();
        assert_eq!(
            reverse.seen_rows.load(std::sync::atomic::Ordering::Relaxed),
            3
        );
        assert_eq!(
            fts_res["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[1, 0]
        );
    }
}

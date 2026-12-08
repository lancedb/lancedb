// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{collections::BTreeSet, str::FromStr};

use arrow::{
    array::downcast_array,
    compute::{concat_batches, filter_record_batch},
};
use arrow_array::{BooleanArray, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, SchemaRef};
use async_trait::async_trait;
use lance::dataset::ROW_ID;

use crate::error::{Error, Result};

pub mod rrf;

/// column name for reranker relevance score
pub(crate) const RELEVANCE_SCORE: &str = "_relevance_score";

pub(crate) fn relevance_score_field() -> Field {
    Field::new(RELEVANCE_SCORE, DataType::Float32, false)
}

#[derive(Debug, Clone, PartialEq)]
pub enum NormalizeMethod {
    Score,
    Rank,
}

impl FromStr for NormalizeMethod {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_lowercase().as_str() {
            "score" => Ok(Self::Score),
            "rank" => Ok(Self::Rank),
            _ => Err(Error::InvalidInput {
                message: format!("invalid normalize method: {}", s),
            }),
        }
    }
}

impl std::fmt::Display for NormalizeMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Score => write!(f, "score"),
            Self::Rank => write!(f, "rank"),
        }
    }
}

/// Reranks the results of vector, full-text, or hybrid search.
///
/// Implement [`Self::rerank_hybrid`] to combine vector and full-text results.
/// Override [`Self::rerank_vector`] and [`Self::rerank_fts`] to support
/// single-mode searches. Their default implementations return
/// [`Error::NotSupported`].
#[async_trait]
pub trait Reranker: std::fmt::Debug + Sync + Send {
    /// Declare the output fields of a single-mode rerank without scoring any rows.
    ///
    /// Returning `None` keeps the input fields and appends a non-nullable
    /// Float32 `_relevance_score` field. Return a schema if your vector or
    /// full-text callback changes the fields in a different way.
    async fn output_schema(&self, _input: &SchemaRef) -> Result<Option<SchemaRef>> {
        Ok(None)
    }

    /// Rerank vector search results, including empty results.
    ///
    /// The query builder passes an empty query string because it only has the
    /// query vector. The result must match the fields from [`Self::output_schema`].
    async fn rerank_vector(
        &self,
        _query: &str,
        _vector_results: RecordBatch,
    ) -> Result<RecordBatch> {
        Err(Error::NotSupported {
            message: format!("{:?} does not implement vector-only reranking", self),
        })
    }

    /// Rerank full-text search results, including empty results.
    ///
    /// The query builder passes the full-text query string. The result must
    /// match the fields from [`Self::output_schema`].
    async fn rerank_fts(&self, _query: &str, _fts_results: RecordBatch) -> Result<RecordBatch> {
        Err(Error::NotSupported {
            message: format!("{:?} does not implement FTS-only reranking", self),
        })
    }

    /// Rerank function receives the individual results from the vector and FTS search
    /// results. You can choose to use any of the results to generate the final results,
    /// allowing maximum flexibility.
    async fn rerank_hybrid(
        &self,
        query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch>;

    fn merge_results(
        &self,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch> {
        let combined = concat_batches(&fts_results.schema(), [vector_results, fts_results].iter())?;

        let mut mask = BooleanArray::builder(combined.num_rows());
        let mut unique_ids = BTreeSet::new();
        let row_ids = combined.column_by_name(ROW_ID).ok_or(Error::InvalidInput {
            message: format!(
                "could not find expected column {} while merging results. found columns {:?}",
                ROW_ID,
                combined
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name())
                    .collect::<Vec<_>>()
            ),
        })?;
        let row_ids: UInt64Array = downcast_array(row_ids);
        row_ids.values().iter().for_each(|id| {
            mask.append_value(unique_ids.insert(id));
        });

        let combined = filter_record_batch(&combined, &mask.finish())?;

        Ok(combined)
    }
}

pub fn check_reranker_result(result: &RecordBatch) -> Result<()> {
    if result.schema().column_with_name(RELEVANCE_SCORE).is_none() {
        return Err(Error::Schema {
            message: format!(
                "rerank_hybrid must return a RecordBatch with a column named {}",
                RELEVANCE_SCORE
            ),
        });
    }

    Ok(())
}

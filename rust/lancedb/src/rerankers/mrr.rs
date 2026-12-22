// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{collections::HashMap, fmt, sync::Arc};

use arrow::compute::{SortColumn, lexsort_to_indices, take};
use arrow_array::{ArrayRef, Float32Array, RecordBatch, new_null_array};
use arrow_schema::{Schema, SortOptions};
use arrow_select::interleave::interleave_record_batch;
use async_trait::async_trait;
use lance::dataset::ROW_ID;
use lance_arrow::RecordBatchExt;
use lance_index::{scalar::inverted::SCORE_COL, vector::DIST_COL};

use crate::error::{Error, Result};
pub use crate::rerankers::ReturnScore;
use crate::rerankers::{
    RELEVANCE_SCORE, Reranker, extract_row_ids, first_positions, relevance_score_field,
};

const WEIGHT_SUM_TOLERANCE: f64 = 1e-6;

fn validate_weights(weight_vector: f64, weight_fts: f64) -> Result<(f64, f64)> {
    if !weight_vector.is_finite() || !(0.0..=1.0).contains(&weight_vector) {
        return Err(Error::InvalidInput {
            message: format!("weight_vector must be between 0.0 and 1.0, got {weight_vector}"),
        });
    }
    if !weight_fts.is_finite() || !(0.0..=1.0).contains(&weight_fts) {
        return Err(Error::InvalidInput {
            message: format!("weight_fts must be between 0.0 and 1.0, got {weight_fts}"),
        });
    }
    if (weight_vector + weight_fts - 1.0).abs() > WEIGHT_SUM_TOLERANCE {
        return Err(Error::InvalidInput {
            message: format!(
                "weight_vector + weight_fts must equal 1.0, got {weight_vector} + {weight_fts}"
            ),
        });
    }
    let wv = if weight_vector == 0.0 {
        0.0
    } else {
        weight_vector
    };
    let wf = if weight_fts == 0.0 { 0.0 } else { weight_fts };
    Ok((wv, wf))
}

/// Reranks hybrid and multi-vector search results using Mean Reciprocal Rank (MRR).
///
/// For hybrid search, each row contributes `weight / rank` at its first
/// one-based position in each result list (`vector_results` with `weight_vector`
/// and `fts_results` with `weight_fts`). Scores are accumulated in `f64`, cast
/// to `f32`, and sorted by descending `_relevance_score`, then ascending
/// `_rowid`. Existing `_relevance_score` columns are replaced.
///
/// Works with both Embedded and Enterprise tables because fusion runs
/// client-side after retrieval.
///
/// # Example
///
/// Run a hybrid query against a table with a vector column and a full-text index:
///
/// ```rust
/// use std::sync::Arc;
///
/// use arrow_array::RecordBatch;
/// use futures::TryStreamExt;
/// use lance_index::scalar::FullTextSearchQuery;
/// use lancedb::query::{ExecutableQuery, QueryBase};
/// use lancedb::rerankers::mrr::{MRRReranker, ReturnScore};
///
/// async fn rerank(table: &lancedb::Table, vector: &[f32]) -> lancedb::Result<Vec<RecordBatch>> {
///     let reranker = MRRReranker::try_new(0.7, 0.3, ReturnScore::All)?;
///     table
///         .query()
///         .nearest_to(vector)?
///         .full_text_search(FullTextSearchQuery::new("puppy".into()))
///         .rerank(Arc::new(reranker))
///         .limit(10)
///         .execute()
///         .await?
///         .try_collect()
///         .await
/// }
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct MRRReranker {
    weight_vector: f64,
    weight_fts: f64,
    return_score: ReturnScore,
}

impl Default for MRRReranker {
    fn default() -> Self {
        Self {
            weight_vector: 0.5,
            weight_fts: 0.5,
            return_score: ReturnScore::Relevance,
        }
    }
}

impl fmt::Display for MRRReranker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MRRReranker(weight_vector={}, weight_fts={})",
            self.weight_vector, self.weight_fts
        )
    }
}

impl MRRReranker {
    /// Create a new [`MRRReranker`].
    ///
    /// - `weight_vector`: weight applied to vector results (must be finite and in `0.0..=1.0`, default `0.5`).
    /// - `weight_fts`: weight applied to full-text results (must be finite and in `0.0..=1.0`, default `0.5`).
    /// - `return_score`: whether to return only `_relevance_score` or also keep `_distance` and `_score`.
    ///
    /// `weight_vector + weight_fts` must equal `1.0` within `1e-6`.
    pub fn try_new(weight_vector: f64, weight_fts: f64, return_score: ReturnScore) -> Result<Self> {
        let (weight_vector, weight_fts) = validate_weights(weight_vector, weight_fts)?;
        Ok(Self {
            weight_vector,
            weight_fts,
            return_score,
        })
    }

    /// Update both `weight_vector` and `weight_fts` atomically.
    ///
    /// Both weights must be finite, in `0.0..=1.0`, and sum to `1.0` within `1e-6`.
    pub fn with_weights(mut self, weight_vector: f64, weight_fts: f64) -> Result<Self> {
        let (wv, wf) = validate_weights(weight_vector, weight_fts)?;
        self.weight_vector = wv;
        self.weight_fts = wf;
        Ok(self)
    }

    /// Set which score columns are included in the output.
    pub fn with_return_score(mut self, return_score: ReturnScore) -> Self {
        self.return_score = return_score;
        self
    }

    /// The weight assigned to vector search results.
    pub fn weight_vector(&self) -> f64 {
        self.weight_vector
    }

    /// The weight assigned to full-text search results.
    pub fn weight_fts(&self) -> f64 {
        self.weight_fts
    }

    /// Which score columns are included in the output.
    pub fn return_score(&self) -> ReturnScore {
        self.return_score
    }

    /// Fuse independent vector rankings from the same table snapshot using MRR.
    ///
    /// Pass one batch per search, in retrieval order, with matching fields and
    /// a non-null UInt64 `_rowid` column. Only the first occurrence of a row in
    /// each list contributes `1 / rank`, starting at rank 1. Scores are summed
    /// in `f64`, divided by `results.len()` (not the number of lists containing
    /// the row), and cast to `f32`. Results are sorted by descending
    /// `_relevance_score`, then ascending `_rowid`.
    ///
    /// Existing `_relevance_score` columns are replaced. With
    /// `deduplicate`, the first occurrence supplies the output columns.
    /// Otherwise each occurrence is returned with the same fused score. When
    /// `return_score` is [`ReturnScore::Relevance`], `_distance` and `_score`
    /// are dropped.
    ///
    /// Collect each search into one ordered batch so ranks continue across
    /// stream batches and restart only for the next search.
    ///
    /// ```
    /// use arrow::compute::concat_batches;
    /// use futures::TryStreamExt;
    /// use lancedb::query::{ExecutableQuery, QueryBase};
    /// use lancedb::rerankers::mrr::MRRReranker;
    ///
    /// # async fn example(table: &lancedb::Table, vectors: Vec<Vec<f32>>) -> lancedb::Result<()> {
    /// let mut lists = Vec::new();
    /// for vector in vectors {
    ///     let stream = table
    ///         .vector_search(vector)?
    ///         .with_row_id()
    ///         .limit(10)
    ///         .execute()
    ///         .await?;
    ///     let schema = stream.schema();
    ///     let batches = stream.try_collect::<Vec<_>>().await?;
    ///     lists.push(concat_batches(&schema, &batches)?);
    /// }
    /// let fused = MRRReranker::default().rerank_multivector(&lists, true)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn rerank_multivector(
        &self,
        results: &[RecordBatch],
        deduplicate: bool,
    ) -> Result<RecordBatch> {
        let cleaned;
        let results = if results
            .iter()
            .any(|b| b.column_by_name(RELEVANCE_SCORE).is_some())
        {
            cleaned = results
                .iter()
                .map(|batch| batch.drop_column(RELEVANCE_SCORE))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            cleaned.as_slice()
        } else {
            results
        };
        let first = results.first().ok_or_else(|| Error::InvalidInput {
            message: "expected at least one vector result list".into(),
        })?;
        let schema = first.schema();

        // Track the last contributing list alongside each score so repeated
        // hits cannot vote twice or change the rank of later candidates.
        let mut scores: HashMap<u64, (f64, Option<usize>)> = HashMap::new();
        let mut rows = Vec::new();
        for (list, batch) in results.iter().enumerate() {
            if batch.schema().fields() != schema.fields() {
                return Err(Error::InvalidInput {
                    message: format!("vector result list {list} has different fields"),
                });
            }
            let ids = extract_row_ids(batch, "vector_results")?;
            for (position, &id) in ids.values().iter().enumerate() {
                let (score, last_list) = scores.entry(id).or_insert((0.0_f64, None));
                if last_list.is_none() || !deduplicate {
                    rows.push((id, (list, position)));
                }
                if *last_list != Some(list) {
                    *score += 1.0 / ((position + 1) as f64);
                    *last_list = Some(list);
                }
            }
        }

        let keep_indices: Vec<usize> = match self.return_score {
            ReturnScore::All => (0..schema.fields().len()).collect(),
            ReturnScore::Relevance => schema
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(idx, field)| {
                    let name = field.name().as_str();
                    (name != DIST_COL && name != SCORE_COL).then_some(idx)
                })
                .collect(),
        };

        if rows.is_empty() {
            let mut fields: Vec<_> = keep_indices
                .iter()
                .map(|&idx| schema.fields()[idx].clone())
                .collect();
            fields.push(Arc::new(relevance_score_field()));
            let out_schema = Schema::new_with_metadata(fields, schema.metadata().clone());
            return Ok(RecordBatch::new_empty(Arc::new(out_schema)));
        }

        // Average reciprocal ranks across all systems, treating absent rows as
        // 0.0, then sort on the returned Float32 scores and `_rowid ASC`.
        let num_systems = results.len() as f64;
        let mut ranked = rows
            .into_iter()
            .map(|(id, index)| ((scores[&id].0 / num_systems) as f32, id, index))
            .collect::<Vec<_>>();
        ranked.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        let relevance = Float32Array::from_iter_values(ranked.iter().map(|row| row.0));
        let indices = ranked.into_iter().map(|row| row.2).collect::<Vec<_>>();

        let projected: Option<Vec<RecordBatch>> = match self.return_score {
            ReturnScore::All => None,
            ReturnScore::Relevance => Some(
                results
                    .iter()
                    .map(|batch| batch.project(&keep_indices))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            ),
        };
        let batch_refs: Vec<&RecordBatch> = match &projected {
            Some(batches) => batches.iter().collect(),
            None => results.iter().collect(),
        };
        let fused = interleave_record_batch(&batch_refs, &indices)?;
        Ok(fused.try_with_column(relevance_score_field(), Arc::new(relevance))?)
    }
}

#[async_trait]
impl Reranker for MRRReranker {
    fn restore_original_scores(&self) -> bool {
        true
    }

    async fn rerank_hybrid(
        &self,
        _query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch> {
        let vector_results = vector_results.drop_column(RELEVANCE_SCORE)?;
        let fts_results = fts_results.drop_column(RELEVANCE_SCORE)?;

        let vector_ids = extract_row_ids(&vector_results, "vector_results")?;
        let fts_ids = extract_row_ids(&fts_results, "fts_results")?;

        // Track the last contributing list alongside each score so duplicate
        // `_rowid`s within a single list cannot vote twice or alter later ranks.
        let mut mrr_scores: HashMap<u64, (f64, u8)> = HashMap::new();
        for (list_id, ids, weight) in [
            (0_u8, vector_ids, self.weight_vector),
            (1_u8, fts_ids, self.weight_fts),
        ] {
            for (position, &row_id) in ids.values().iter().enumerate() {
                let entry = mrr_scores.entry(row_id).or_insert((0.0_f64, u8::MAX));
                if entry.1 != list_id {
                    entry.0 += weight / ((position + 1) as f64);
                    entry.1 = list_id;
                }
            }
        }

        let vec_has_dist = vector_results.column_by_name(DIST_COL).is_some();
        let fts_has_dist = fts_results.column_by_name(DIST_COL).is_some();
        let vec_has_score = vector_results.column_by_name(SCORE_COL).is_some();
        let fts_has_score = fts_results.column_by_name(SCORE_COL).is_some();

        // Only keep side-specific sources when both legs carry the score column
        // so opposite-side columns on direct calls cannot contaminate results.
        let (vec_dist_array, vec_positions_source) =
            if self.return_score == ReturnScore::All && vec_has_dist && fts_has_dist {
                (
                    vector_results.column_by_name(DIST_COL).cloned(),
                    Some(vector_results.slice(0, vector_results.num_rows())),
                )
            } else {
                (None, None)
            };
        let (fts_score_array, fts_positions_source) =
            if self.return_score == ReturnScore::All && vec_has_score && fts_has_score {
                (
                    fts_results.column_by_name(SCORE_COL).cloned(),
                    Some(fts_results.slice(0, fts_results.num_rows())),
                )
            } else {
                (None, None)
            };

        let combined_results = self.merge_results(vector_results, fts_results)?;
        let combined_row_ids = extract_row_ids(&combined_results, "combined_results")?;

        let relevance_values = combined_row_ids
            .values()
            .iter()
            .map(|row_id| {
                mrr_scores
                    .get(row_id)
                    .map(|(score, _)| *score as f32)
                    .ok_or_else(|| Error::Runtime {
                        message: format!("missing MRR score for {ROW_ID} {row_id}"),
                    })
            })
            .collect::<Result<Vec<f32>>>()?;
        let relevance_array: ArrayRef = Arc::new(Float32Array::from(relevance_values));

        let vec_positions = vec_positions_source
            .as_ref()
            .map(|src| first_positions(src, combined_row_ids))
            .transpose()?;
        let fts_positions = fts_positions_source
            .as_ref()
            .map(|src| first_positions(src, combined_row_ids))
            .transpose()?;

        let combined_schema = combined_results.schema();
        let mut fields = Vec::with_capacity(combined_schema.fields().len() + 1);
        let mut columns = Vec::with_capacity(combined_results.num_columns() + 1);

        for (field, col) in combined_schema
            .fields()
            .iter()
            .zip(combined_results.columns().iter())
        {
            let name = field.name().as_str();
            match self.return_score {
                ReturnScore::Relevance if name == DIST_COL || name == SCORE_COL => continue,
                ReturnScore::All if name == DIST_COL => {
                    if vec_has_dist && !fts_has_dist {
                        fields.push(field.clone());
                        columns.push(col.clone());
                    } else {
                        fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                        let replacement = match (&vec_dist_array, &vec_positions) {
                            (Some(arr), Some(pos)) => take(arr, pos, None)?,
                            _ => new_null_array(field.data_type(), combined_results.num_rows()),
                        };
                        columns.push(replacement);
                    }
                }
                ReturnScore::All if name == SCORE_COL => {
                    if fts_has_score && !vec_has_score {
                        fields.push(field.clone());
                        columns.push(col.clone());
                    } else {
                        fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                        let replacement = match (&fts_score_array, &fts_positions) {
                            (Some(arr), Some(pos)) => take(arr, pos, None)?,
                            _ => new_null_array(field.data_type(), combined_results.num_rows()),
                        };
                        columns.push(replacement);
                    }
                }
                _ => {
                    fields.push(field.clone());
                    columns.push(col.clone());
                }
            }
        }

        let combined_row_id_col = combined_results
            .column_by_name(ROW_ID)
            .cloned()
            .ok_or_else(|| Error::Runtime {
                message: format!("missing {ROW_ID} column in merged results"),
            })?;

        fields.push(Arc::new(relevance_score_field()));
        columns.push(relevance_array.clone());

        if combined_results.num_rows() > 1 {
            let sort_indices = lexsort_to_indices(
                &[
                    SortColumn {
                        values: relevance_array,
                        options: Some(SortOptions {
                            descending: true,
                            nulls_first: false,
                        }),
                    },
                    SortColumn {
                        values: combined_row_id_col,
                        options: Some(SortOptions {
                            descending: false,
                            nulls_first: false,
                        }),
                    },
                ],
                None,
            )?;
            columns = columns
                .iter()
                .map(|c| take(c, &sort_indices, None))
                .collect::<std::result::Result<Vec<_>, _>>()?;
        }

        let schema = Schema::new_with_metadata(fields, combined_schema.metadata().clone());
        Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
    }
}

#[cfg(test)]
#[path = "mrr_test.rs"]
mod tests;

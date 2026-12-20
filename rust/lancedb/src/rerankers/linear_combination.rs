// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{collections::HashMap, str::FromStr, sync::Arc};

use arrow::compute::{SortColumn, lexsort_to_indices, take};
use arrow_array::{
    Array, ArrayRef, Float32Array, Float64Array, RecordBatch, UInt32Array, UInt64Array,
    new_null_array,
};
use arrow_schema::{DataType, Field, Schema, SortOptions};
use async_trait::async_trait;
use lance::dataset::ROW_ID;
use lance_index::{scalar::inverted::SCORE_COL, vector::DIST_COL};

use crate::error::{Error, Result};
use crate::rerankers::{RELEVANCE_SCORE, Reranker, extract_row_ids};

/// Which score columns [`LinearCombinationReranker`] includes in its output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReturnScore {
    /// Keep only `_relevance_score` and drop `_distance` and `_score`.
    #[default]
    Relevance,
    /// Keep `_distance`, `_score`, and `_relevance_score`.
    All,
}

impl FromStr for ReturnScore {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "relevance" => Ok(Self::Relevance),
            "all" => Ok(Self::All),
            _ => Err(Error::InvalidInput {
                message: format!("return_score must be either 'relevance' or 'all', got '{s}'"),
            }),
        }
    }
}

impl std::fmt::Display for ReturnScore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Relevance => write!(f, "relevance"),
            Self::All => write!(f, "all"),
        }
    }
}

/// Reranks hybrid search results using a weighted linear combination of
/// inverted vector distances and full-text search scores.
///
/// Vector distances are converted to relevance space via `1 - _distance`, and
/// FTS scores are used directly (`_score`). For each unique `_rowid` (keeping
/// the first occurrence on each side), the combined score is:
/// `weight * (1 - _distance) + (1 - weight) * _score`.
///
/// Rows missing from the vector leg receive `fill` as their distance
/// (`1 - fill` after inversion). Rows missing from the FTS leg receive
/// `1 - fill` as their FTS score. Rows with an explicit null `_distance` or
/// `_score` receive a null `_relevance_score` and sort after scored rows.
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
/// use lancedb::rerankers::linear_combination::{LinearCombinationReranker, ReturnScore};
///
/// async fn rerank(table: &lancedb::Table, vector: &[f32]) -> lancedb::Result<Vec<RecordBatch>> {
///     let reranker = LinearCombinationReranker::try_new(0.7, 1.0, ReturnScore::All)?;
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
pub struct LinearCombinationReranker {
    weight: f32,
    fill: f32,
    return_score: ReturnScore,
}

impl Default for LinearCombinationReranker {
    fn default() -> Self {
        Self {
            weight: 0.7,
            fill: 1.0,
            return_score: ReturnScore::Relevance,
        }
    }
}

impl LinearCombinationReranker {
    /// Create a new [`LinearCombinationReranker`].
    ///
    /// - `weight`: weight applied to the vector score (must be finite and in `0.0..=1.0`, default `0.7`).
    /// - `fill`: penalty distance for results missing from one leg (must be finite, default `1.0`).
    /// - `return_score`: whether to return only `_relevance_score` or also keep `_distance` and `_score`.
    pub fn try_new(weight: f32, fill: f32, return_score: ReturnScore) -> Result<Self> {
        Ok(Self {
            weight: validate_weight(weight)?,
            fill: validate_fill(fill)?,
            return_score,
        })
    }

    /// Set the weight given to the vector score (must be finite and in `0.0..=1.0`).
    pub fn with_weight(mut self, weight: f32) -> Result<Self> {
        self.weight = validate_weight(weight)?;
        Ok(self)
    }

    /// Set the penalty score for results missing from one leg (must be finite).
    pub fn with_fill(mut self, fill: f32) -> Result<Self> {
        self.fill = validate_fill(fill)?;
        Ok(self)
    }

    /// Set which score columns are included in the output.
    pub fn with_return_score(mut self, return_score: ReturnScore) -> Self {
        self.return_score = return_score;
        self
    }

    /// The weight assigned to the vector score.
    pub fn weight(&self) -> f32 {
        self.weight
    }

    /// The penalty score assigned when a result is missing from one leg.
    pub fn fill(&self) -> f32 {
        self.fill
    }

    /// Which score columns are included in the output.
    pub fn return_score(&self) -> ReturnScore {
        self.return_score
    }
}

fn validate_weight(weight: f32) -> Result<f32> {
    if !weight.is_finite() || !(0.0..=1.0).contains(&weight) {
        return Err(Error::InvalidInput {
            message: format!("weight must be between 0 and 1, got {weight}"),
        });
    }
    Ok(weight)
}

fn validate_fill(fill: f32) -> Result<f32> {
    if !fill.is_finite() {
        return Err(Error::InvalidInput {
            message: format!("fill must be finite, got {fill}"),
        });
    }
    Ok(fill)
}

/// Read an optional numeric score column as `Option<f64>` values per row.
fn extract_optional_scores(
    batch: &RecordBatch,
    column_name: &str,
    context: &str,
) -> Result<Option<Vec<Option<f64>>>> {
    let Some(column) = batch.column_by_name(column_name) else {
        return Ok(None);
    };
    if let Some(arr) = column.as_any().downcast_ref::<Float32Array>() {
        return Ok(Some(
            (0..arr.len())
                .map(|i| (!arr.is_null(i)).then(|| f64::from(arr.value(i))))
                .collect(),
        ));
    }
    if let Some(arr) = column.as_any().downcast_ref::<Float64Array>() {
        return Ok(Some(
            (0..arr.len())
                .map(|i| (!arr.is_null(i)).then(|| arr.value(i)))
                .collect(),
        ));
    }
    Err(Error::InvalidInput {
        message: format!(
            "expected Float32 or Float64 column {column_name} in {context}, found {}",
            column.data_type()
        ),
    })
}

/// Map each unique `_rowid` (keeping its first occurrence) to its score on one side.
fn side_scores_by_row_id(
    row_ids: &UInt64Array,
    scores: Option<Vec<Option<f64>>>,
    fallback_when_column_absent: f64,
) -> HashMap<u64, Option<f64>> {
    let mut map = HashMap::with_capacity(row_ids.len());
    match scores {
        Some(values) => {
            for (&row_id, score) in row_ids.values().iter().zip(values) {
                map.entry(row_id).or_insert(score);
            }
        }
        None => {
            for &row_id in row_ids.values().iter() {
                map.entry(row_id)
                    .or_insert(Some(fallback_when_column_absent));
            }
        }
    }
    map
}

/// For each combined `_rowid`, find its first position in `source`, or `None` if absent.
fn first_positions_in_side(
    source: &RecordBatch,
    combined_row_ids: &UInt64Array,
) -> Result<UInt32Array> {
    let mut positions = HashMap::with_capacity(source.num_rows());
    for (pos, &row_id) in extract_row_ids(source, "rerank input")?
        .values()
        .iter()
        .enumerate()
    {
        positions.entry(row_id).or_insert(pos as u32);
    }
    Ok(combined_row_ids
        .values()
        .iter()
        .map(|row_id| positions.get(row_id).copied())
        .collect())
}

#[async_trait]
impl Reranker for LinearCombinationReranker {
    fn restore_original_scores(&self) -> bool {
        true
    }

    async fn rerank_hybrid(
        &self,
        _query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch> {
        if vector_results
            .schema()
            .column_with_name(RELEVANCE_SCORE)
            .is_some()
            || fts_results
                .schema()
                .column_with_name(RELEVANCE_SCORE)
                .is_some()
        {
            return Err(Error::InvalidInput {
                message: format!("input already contains {RELEVANCE_SCORE}"),
            });
        }

        let vector_ids = extract_row_ids(&vector_results, "vector_results")?;
        let fts_ids = extract_row_ids(&fts_results, "fts_results")?;

        let fill = f64::from(self.fill);
        let missing_fts_score = 1.0 - fill;

        let vector_dist_col = extract_optional_scores(&vector_results, DIST_COL, "vector_results")?;
        let fts_score_col = extract_optional_scores(&fts_results, SCORE_COL, "fts_results")?;

        let vector_scores = side_scores_by_row_id(vector_ids, vector_dist_col, fill);
        let fts_scores = side_scores_by_row_id(fts_ids, fts_score_col, missing_fts_score);

        // Take side-only score ownership before moving batches into `merge_results`.
        let vec_dist_array = vector_results.column_by_name(DIST_COL).cloned();
        let fts_score_array = fts_results.column_by_name(SCORE_COL).cloned();
        let vec_positions_source = match self.return_score {
            ReturnScore::All if vec_dist_array.is_some() => {
                Some(vector_results.slice(0, vector_results.num_rows()))
            }
            _ => None,
        };
        let fts_positions_source = match self.return_score {
            ReturnScore::All if fts_score_array.is_some() => {
                Some(fts_results.slice(0, fts_results.num_rows()))
            }
            _ => None,
        };

        let combined_results = self.merge_results(vector_results, fts_results)?;
        let combined_row_ids = extract_row_ids(&combined_results, "combined_results")?;
        let weight = f64::from(self.weight);

        let relevance_values: Vec<Option<f32>> = combined_row_ids
            .values()
            .iter()
            .map(|row_id| {
                let distance = match vector_scores.get(row_id) {
                    Some(&score) => score,
                    None => Some(fill),
                };
                let fts_score = match fts_scores.get(row_id) {
                    Some(&score) => score,
                    None => Some(missing_fts_score),
                };
                match (distance, fts_score) {
                    (Some(dist), Some(fts)) => {
                        let vec_score = 1.0 - dist;
                        Some((weight * vec_score + (1.0 - weight) * fts) as f32)
                    }
                    _ => None,
                }
            })
            .collect();
        let relevance_array: ArrayRef = Arc::new(Float32Array::from(relevance_values));
        let relevance_nullable = relevance_array.null_count() > 0;

        let combined_schema = combined_results.schema();
        let mut fields = Vec::with_capacity(combined_schema.fields().len() + 1);
        let mut columns = Vec::with_capacity(combined_results.num_columns() + 1);

        let vec_positions = match &vec_positions_source {
            Some(src) => Some(first_positions_in_side(src, combined_row_ids)?),
            None => None,
        };
        let fts_positions = match &fts_positions_source {
            Some(src) => Some(first_positions_in_side(src, combined_row_ids)?),
            None => None,
        };

        for (field, col) in combined_schema
            .fields()
            .iter()
            .zip(combined_results.columns().iter())
        {
            let name = field.name().as_str();
            match self.return_score {
                ReturnScore::Relevance if name == DIST_COL || name == SCORE_COL => continue,
                ReturnScore::All if name == DIST_COL => {
                    fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                    let replacement = match (&vec_dist_array, &vec_positions) {
                        (Some(arr), Some(pos)) => take(arr, pos, None)?,
                        _ => new_null_array(field.data_type(), combined_results.num_rows()),
                    };
                    columns.push(replacement);
                }
                ReturnScore::All if name == SCORE_COL => {
                    fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                    let replacement = match (&fts_score_array, &fts_positions) {
                        (Some(arr), Some(pos)) => take(arr, pos, None)?,
                        _ => new_null_array(field.data_type(), combined_results.num_rows()),
                    };
                    columns.push(replacement);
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

        fields.push(Arc::new(Field::new(
            RELEVANCE_SCORE,
            DataType::Float32,
            relevance_nullable,
        )));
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
mod tests {
    use super::*;
    use arrow::array::downcast_array;
    use arrow_array::StringArray;

    #[test]
    fn test_validation_and_builders() {
        let default = LinearCombinationReranker::default();
        assert_eq!(default.weight(), 0.7);
        assert_eq!(default.fill(), 1.0);
        assert_eq!(default.return_score(), ReturnScore::Relevance);

        for bad_weight in [-0.1, 1.1, f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let err = LinearCombinationReranker::default()
                .with_weight(bad_weight)
                .unwrap_err();
            assert!(err.to_string().contains("weight"), "{err}");
        }
        for bad_fill in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let err = LinearCombinationReranker::default()
                .with_fill(bad_fill)
                .unwrap_err();
            assert!(err.to_string().contains("fill"), "{err}");
        }

        assert_eq!(
            "relevance".parse::<ReturnScore>().unwrap(),
            ReturnScore::Relevance
        );
        assert_eq!("all".parse::<ReturnScore>().unwrap(), ReturnScore::All);
        assert!("invalid".parse::<ReturnScore>().is_err());

        let configured = LinearCombinationReranker::try_new(0.25, 0.4, ReturnScore::All).unwrap();
        assert_eq!(configured.weight(), 0.25);
        assert_eq!(configured.fill(), 0.4);
        assert_eq!(configured.return_score(), ReturnScore::All);
    }

    #[tokio::test]
    async fn test_linear_combination_scores_and_order() {
        let vec_results = RecordBatch::try_from_iter([
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
            ),
            (ROW_ID, Arc::new(UInt64Array::from(vec![1, 2, 3]))),
            (DIST_COL, Arc::new(Float32Array::from(vec![0.0, 0.5, 0.9]))),
        ])
        .unwrap();
        let fts_results = RecordBatch::try_from_iter([
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "d"])) as ArrayRef,
            ),
            (ROW_ID, Arc::new(UInt64Array::from(vec![1, 4]))),
            (SCORE_COL, Arc::new(Float32Array::from(vec![1.0, 0.8]))),
        ])
        .unwrap();

        let reranker = LinearCombinationReranker::default();
        let result = reranker
            .rerank_hybrid("query", vec_results.clone(), fts_results.clone())
            .await
            .unwrap();

        assert!(result.schema().column_with_name(DIST_COL).is_none());
        assert!(result.schema().column_with_name(SCORE_COL).is_none());
        assert_eq!(
            downcast_array::<UInt64Array>(result.column_by_name(ROW_ID).unwrap())
                .values()
                .as_ref(),
            &[1, 2, 4, 3]
        );
        let scores: Float32Array = downcast_array(result.column_by_name(RELEVANCE_SCORE).unwrap());
        assert!((scores.value(0) - 1.0).abs() < 1e-6);
        assert!((scores.value(1) - 0.35).abs() < 1e-6);
        assert!((scores.value(2) - 0.24).abs() < 1e-6);
        assert!((scores.value(3) - 0.07).abs() < 1e-6);

        let all = reranker
            .with_return_score(ReturnScore::All)
            .rerank_hybrid("query", vec_results, fts_results)
            .await
            .unwrap();
        let distances: Float32Array = downcast_array(all.column_by_name(DIST_COL).unwrap());
        let fts_scores: Float32Array = downcast_array(all.column_by_name(SCORE_COL).unwrap());
        assert_eq!(
            distances.iter().collect::<Vec<_>>(),
            vec![Some(0.0), Some(0.5), None, Some(0.9)]
        );
        assert_eq!(
            fts_scores.iter().collect::<Vec<_>>(),
            vec![Some(1.0), None, Some(0.8), None]
        );
    }

    #[tokio::test]
    async fn test_linear_combination_dedup_nulls_and_opposite_side_columns() {
        let vec_results = RecordBatch::try_from_iter([
            (
                ROW_ID,
                Arc::new(UInt64Array::from(vec![10, 10, 20, 30])) as ArrayRef,
            ),
            (
                DIST_COL,
                Arc::new(Float32Array::from(vec![
                    Some(0.25),
                    Some(0.75),
                    Some(0.5),
                    None,
                ])),
            ),
            (
                SCORE_COL,
                Arc::new(Float32Array::from(vec![
                    Some(99.0),
                    Some(88.0),
                    Some(77.0),
                    Some(66.0),
                ])),
            ),
            (
                "payload",
                Arc::new(StringArray::from(vec![
                    "vec10-first",
                    "vec10-second",
                    "vec20",
                    "vec30",
                ])),
            ),
        ])
        .unwrap();
        let fts_results = RecordBatch::try_from_iter([
            (
                ROW_ID,
                Arc::new(UInt64Array::from(vec![10, 10, 40, 50])) as ArrayRef,
            ),
            (
                DIST_COL,
                Arc::new(Float32Array::from(vec![
                    Some(55.0),
                    Some(44.0),
                    Some(33.0),
                    Some(22.0),
                ])),
            ),
            (
                SCORE_COL,
                Arc::new(Float32Array::from(vec![
                    Some(0.75),
                    Some(0.25),
                    Some(0.5),
                    None,
                ])),
            ),
            (
                "payload",
                Arc::new(StringArray::from(vec![
                    "fts10-first",
                    "fts10-second",
                    "fts40",
                    "fts50",
                ])),
            ),
        ])
        .unwrap();

        let reranker = LinearCombinationReranker::try_new(0.5, 1.0, ReturnScore::All).unwrap();
        let result = reranker
            .rerank_hybrid("query", vec_results, fts_results)
            .await
            .unwrap();

        assert_eq!(
            downcast_array::<UInt64Array>(result.column_by_name(ROW_ID).unwrap())
                .values()
                .as_ref(),
            &[10, 20, 40, 30, 50]
        );
        let payloads: StringArray = downcast_array(result.column_by_name("payload").unwrap());
        assert_eq!(
            payloads,
            StringArray::from(vec!["vec10-first", "vec20", "fts40", "vec30", "fts50"])
        );
        let distances: Float32Array = downcast_array(result.column_by_name(DIST_COL).unwrap());
        assert_eq!(
            distances.iter().collect::<Vec<_>>(),
            vec![Some(0.25), Some(0.5), None, None, None]
        );
        let scores: Float32Array = downcast_array(result.column_by_name(SCORE_COL).unwrap());
        assert_eq!(
            scores.iter().collect::<Vec<_>>(),
            vec![Some(0.75), None, Some(0.5), None, None]
        );
        let relevance: Float32Array =
            downcast_array(result.column_by_name(RELEVANCE_SCORE).unwrap());
        assert_eq!(
            relevance.iter().collect::<Vec<_>>(),
            vec![Some(0.75), Some(0.25), Some(0.25), None, None]
        );
    }

    #[tokio::test]
    async fn test_linear_combination_single_sided_empty() {
        let reranker = LinearCombinationReranker::try_new(0.25, 0.4, ReturnScore::All).unwrap();
        let vec_results = RecordBatch::try_from_iter([
            (ROW_ID, Arc::new(UInt64Array::from(vec![1])) as ArrayRef),
            (DIST_COL, Arc::new(Float32Array::from(vec![0.2]))),
        ])
        .unwrap();
        let empty_fts = RecordBatch::try_from_iter([
            (
                ROW_ID,
                Arc::new(UInt64Array::from(Vec::<u64>::new())) as ArrayRef,
            ),
            (SCORE_COL, Arc::new(Float32Array::from(Vec::<f32>::new()))),
        ])
        .unwrap();

        let vec_only = reranker
            .rerank_hybrid("query", vec_results, empty_fts)
            .await
            .unwrap();
        let relevance: Float32Array =
            downcast_array(vec_only.column_by_name(RELEVANCE_SCORE).unwrap());
        assert!((relevance.value(0) - 0.65).abs() < 1e-6);
        let fts_col: Float32Array = downcast_array(vec_only.column_by_name(SCORE_COL).unwrap());
        assert!(fts_col.is_null(0));

        let empty_vec = RecordBatch::try_from_iter([
            (
                ROW_ID,
                Arc::new(UInt64Array::from(Vec::<u64>::new())) as ArrayRef,
            ),
            (DIST_COL, Arc::new(Float32Array::from(Vec::<f32>::new()))),
        ])
        .unwrap();
        let fts_results = RecordBatch::try_from_iter([
            (ROW_ID, Arc::new(UInt64Array::from(vec![2])) as ArrayRef),
            (SCORE_COL, Arc::new(Float32Array::from(vec![0.9]))),
        ])
        .unwrap();
        let fts_only = reranker
            .rerank_hybrid("query", empty_vec, fts_results)
            .await
            .unwrap();
        let relevance: Float32Array =
            downcast_array(fts_only.column_by_name(RELEVANCE_SCORE).unwrap());
        assert!((relevance.value(0) - 0.825).abs() < 1e-6);
        let dist_col: Float32Array = downcast_array(fts_only.column_by_name(DIST_COL).unwrap());
        assert!(dist_col.is_null(0));
    }

    #[tokio::test]
    async fn test_linear_combination_rejects_duplicate_relevance_score_or_null_row_id() {
        let reranker = LinearCombinationReranker::default();
        let valid = RecordBatch::try_from_iter([
            (ROW_ID, Arc::new(UInt64Array::from(vec![1])) as ArrayRef),
            (DIST_COL, Arc::new(Float32Array::from(vec![0.1]))),
        ])
        .unwrap();
        let null_id = RecordBatch::try_from_iter([
            (
                ROW_ID,
                Arc::new(UInt64Array::from(vec![Some(1), None])) as ArrayRef,
            ),
            (SCORE_COL, Arc::new(Float32Array::from(vec![0.5, 0.2]))),
        ])
        .unwrap();
        let err = reranker
            .rerank_hybrid("", valid.clone(), null_id)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(ROW_ID), "{err}");

        let fts_valid = RecordBatch::try_from_iter([
            (ROW_ID, Arc::new(UInt64Array::from(vec![2])) as ArrayRef),
            (SCORE_COL, Arc::new(Float32Array::from(vec![0.5]))),
        ])
        .unwrap();
        let already_scored = reranker
            .rerank_hybrid("", valid.clone(), fts_valid)
            .await
            .unwrap();
        let err = reranker
            .rerank_hybrid("", already_scored, valid)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(RELEVANCE_SCORE), "{err}");
    }

    #[tokio::test]
    async fn test_linear_combination_hybrid_query_end_to_end() {
        use arrow::compute::concat_batches;
        use arrow_array::{FixedSizeListArray, Int32Array, cast::AsArray, types::Float32Type};
        use futures::TryStreamExt;

        use lance_index::scalar::FullTextSearchQuery;

        use crate::connect;
        use crate::index::Index;
        use crate::query::{ExecutableQuery, QueryBase};

        let conn = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["dog", "cat"])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(0.1), Some(0.1)]),
                            Some(vec![Some(0.5), Some(0.5)]),
                        ],
                        2,
                    ),
                ),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("hybrid_lc", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        let rel_stream = table
            .query()
            .nearest_to(&[0.1_f32, 0.1])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("dog".to_string()))
            .rerank(Arc::new(LinearCombinationReranker::default()))
            .execute()
            .await
            .unwrap();
        let rel_schema = rel_stream.schema();
        let rel_batches = rel_stream.try_collect::<Vec<_>>().await.unwrap();
        let rel = concat_batches(&rel_schema, &rel_batches).unwrap();
        assert!(rel.schema().column_with_name(DIST_COL).is_none());
        assert!(rel.schema().column_with_name(SCORE_COL).is_none());
        assert!(rel.schema().column_with_name(RELEVANCE_SCORE).is_some());
        assert_eq!(
            downcast_array::<Int32Array>(rel.column_by_name("id").unwrap())
                .values()
                .as_ref(),
            &[1, 2]
        );

        let all_stream = table
            .query()
            .nearest_to(&[0.1_f32, 0.1])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("dog".to_string()))
            .rerank(Arc::new(
                LinearCombinationReranker::default().with_return_score(ReturnScore::All),
            ))
            .execute()
            .await
            .unwrap();
        let all_schema = all_stream.schema();
        let all_batches = all_stream.try_collect::<Vec<_>>().await.unwrap();
        let all = concat_batches(&all_schema, &all_batches).unwrap();

        let orig_vec_stream = table
            .query()
            .nearest_to(&[0.1_f32, 0.1])
            .unwrap()
            .execute()
            .await
            .unwrap();
        let orig_vec_schema = orig_vec_stream.schema();
        let orig_vec = concat_batches(
            &orig_vec_schema,
            &orig_vec_stream.try_collect::<Vec<_>>().await.unwrap(),
        )
        .unwrap();

        let orig_fts_stream = table
            .query()
            .full_text_search(FullTextSearchQuery::new("dog".to_string()))
            .execute()
            .await
            .unwrap();
        let orig_fts_schema = orig_fts_stream.schema();
        let orig_fts = concat_batches(
            &orig_fts_schema,
            &orig_fts_stream.try_collect::<Vec<_>>().await.unwrap(),
        )
        .unwrap();
        let expected_dog_score = orig_fts[SCORE_COL].as_primitive::<Float32Type>().value(0);

        let distances = all[DIST_COL].as_primitive::<Float32Type>();
        assert_eq!(
            distances.value(0),
            orig_vec[DIST_COL].as_primitive::<Float32Type>().value(0)
        );
        assert_eq!(
            distances.value(1),
            orig_vec[DIST_COL].as_primitive::<Float32Type>().value(1)
        );

        let fts_scores = all[SCORE_COL].as_primitive::<Float32Type>();
        assert_eq!(fts_scores.value(0), expected_dog_score);
        assert!(fts_scores.is_null(1));
    }
}

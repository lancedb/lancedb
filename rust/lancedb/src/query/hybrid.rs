// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow::compute::{
    kernels::numeric::{div, sub},
    max, min,
};
use arrow_array::{
    Array, Float32Array, Int32Array, RecordBatch,
    cast::{AsArray, downcast_array},
    types::{Float32Type, Int32Type, UInt64Type},
};
use arrow_schema::{DataType, Field, Schema, SortOptions};
use lance::dataset::ROW_ID;
use lance_index::{scalar::inverted::SCORE_COL, vector::DIST_COL};
use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{Error, Result};

/// Column a vector search adds when it runs more than one query vector.
const QUERY_INDEX: &str = "query_index";

/// The `_distance` and `_score` of each row before and after normalization.
///
/// Rerankers receive normalized scores, but the hybrid result reports the values the
/// vector and FTS searches returned, with null where a search did not return the row.
/// Only columns the reranker passed through unchanged are restored; a reranker that
/// writes its own `_distance` or `_score` keeps its values. With several query vectors
/// the same row can come back once per query vector with different distances, so
/// distances are then keyed by `(_rowid, query_index)`.
#[derive(Debug, Default)]
pub struct OriginalScores {
    batched: bool,
    distances: HashMap<ScoreKey, ScorePair>,
    scores: HashMap<ScoreKey, ScorePair>,
}

type ScoreKey = (u64, Option<i32>);

#[derive(Debug, Clone, Copy)]
struct ScorePair {
    original: Option<f32>,
    normalized: Option<f32>,
}

impl OriginalScores {
    /// Record the scores before normalization. `batched` says whether the vector
    /// search ran more than one query vector, which is when it adds a `query_index`
    /// column.
    pub fn capture(vec_results: &RecordBatch, fts_results: &RecordBatch, batched: bool) -> Self {
        let pairs = |scores: HashMap<ScoreKey, Option<f32>>| {
            scores
                .into_iter()
                .map(|(key, original)| {
                    let normalized = None;
                    (
                        key,
                        ScorePair {
                            original,
                            normalized,
                        },
                    )
                })
                .collect()
        };
        Self {
            batched,
            distances: pairs(scores_by_key(vec_results, DIST_COL, batched)),
            scores: pairs(scores_by_key(fts_results, SCORE_COL, false)),
        }
    }

    /// Record the normalized scores handed to the reranker.
    pub fn with_normalized(mut self, vec_results: &RecordBatch, fts_results: &RecordBatch) -> Self {
        let normalized = [
            (
                &mut self.distances,
                scores_by_key(vec_results, DIST_COL, self.batched),
            ),
            (
                &mut self.scores,
                scores_by_key(fts_results, SCORE_COL, false),
            ),
        ];
        for (pairs, values) in normalized {
            for (key, value) in values {
                if let Some(pair) = pairs.get_mut(&key) {
                    pair.normalized = value;
                }
            }
        }
        self
    }

    /// Put the original values back into the `_distance` and `_score` columns of the
    /// reranked `results` that still hold the normalized values handed to the reranker.
    pub fn restore(&self, results: RecordBatch) -> Result<RecordBatch> {
        let Some(row_ids) = results
            .column_by_name(ROW_ID)
            .and_then(|column| column.as_primitive_opt::<UInt64Type>())
        else {
            return Ok(results);
        };
        let query_indices = query_indices(&results, self.batched);
        let schema = results.schema();
        let mut fields = schema.fields().to_vec();
        let mut columns = results.columns().to_vec();
        for (name, pairs, query_indices) in [
            (DIST_COL, &self.distances, query_indices),
            (SCORE_COL, &self.scores, None),
        ] {
            let Some((idx, field)) = schema.column_with_name(name) else {
                continue;
            };
            let Some(current) = columns[idx].as_primitive_opt::<Float32Type>() else {
                continue;
            };
            let pair_at = |i: usize| {
                let row_id = row_ids.is_valid(i).then(|| row_ids.value(i))?;
                let query_index = query_indices
                    .filter(|indices| indices.is_valid(i))
                    .map(|indices| indices.value(i));
                pairs.get(&(row_id, query_index)).copied()
            };
            let passed_through = (0..results.num_rows()).all(|i| {
                let current = current.is_valid(i).then(|| current.value(i));
                let normalized = pair_at(i).and_then(|pair| pair.normalized);
                current.map(f32::to_bits) == normalized.map(f32::to_bits)
            });
            if !passed_through {
                continue;
            }
            let values = (0..results.num_rows())
                .map(|i| pair_at(i).and_then(|pair| pair.original))
                .collect::<Float32Array>();
            if values.null_count() > 0 && !field.is_nullable() {
                fields[idx] = Arc::new(field.clone().with_nullable(true));
            }
            columns[idx] = Arc::new(values);
        }
        let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
        Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
    }
}

fn query_indices(results: &RecordBatch, batched: bool) -> Option<&Int32Array> {
    if !batched {
        return None;
    }
    results
        .column_by_name(QUERY_INDEX)
        .and_then(|column| column.as_primitive_opt::<Int32Type>())
}

/// The first value of `column` for each `_rowid` (and `query_index` when `batched`),
/// matching the occurrence that `Reranker::merge_results` keeps.
fn scores_by_key(
    results: &RecordBatch,
    column: &str,
    batched: bool,
) -> HashMap<(u64, Option<i32>), Option<f32>> {
    let mut values = HashMap::new();
    let (Some(row_ids), Some(scores)) = (
        results
            .column_by_name(ROW_ID)
            .and_then(|column| column.as_primitive_opt::<UInt64Type>()),
        results
            .column_by_name(column)
            .and_then(|column| column.as_primitive_opt::<Float32Type>()),
    ) else {
        return values;
    };
    let query_indices = query_indices(results, batched);
    for i in 0..results.num_rows() {
        if row_ids.is_null(i) {
            continue;
        }
        let query_index = query_indices
            .filter(|indices| indices.is_valid(i))
            .map(|indices| indices.value(i));
        let score = scores.is_valid(i).then(|| scores.value(i));
        values
            .entry((row_ids.value(i), query_index))
            .or_insert(score);
    }
    values
}

/// Converts results's score column to a rank.
///
/// Expects the `column` argument to be type Float32 and will panic if it's not
pub fn rank(results: RecordBatch, column: &str, ascending: Option<bool>) -> Result<RecordBatch> {
    let scores = results.column_by_name(column).ok_or(Error::InvalidInput {
        message: format!(
            "expected column {} not found in rank. found columns {:?}",
            column,
            results
                .schema()
                .fields()
                .iter()
                .map(|f| f.name())
                .collect::<Vec<_>>(),
        ),
    })?;

    if results.num_rows() == 0 {
        return Ok(results);
    }

    let scores: Float32Array = downcast_array(scores);
    let ranks = Float32Array::from_iter_values(
        arrow::compute::kernels::rank::rank(
            &scores,
            Some(SortOptions {
                descending: !ascending.unwrap_or(true),
                ..Default::default()
            }),
        )?
        .iter()
        .map(|i| *i as f32),
    );

    let schema = results.schema();
    let (column_idx, _) = schema.column_with_name(column).unwrap();
    let mut columns = results.columns().to_vec();
    columns[column_idx] = Arc::new(ranks);

    let results = RecordBatch::try_new(results.schema(), columns)?;

    Ok(results)
}

/// Get the query schemas needed when combining the search results.
///
/// If either of the record batches are empty, then we create a schema from the
/// other record batch, and replace the score/distance column. If both record
/// batches are empty, create empty schemas.
pub fn query_schemas(
    fts_results: &[RecordBatch],
    vec_results: &[RecordBatch],
) -> (Arc<Schema>, Arc<Schema>) {
    let (fts_schema, vec_schema) = match (
        fts_results.first().map(|r| r.schema()),
        vec_results.first().map(|r| r.schema()),
    ) {
        (Some(fts_schema), Some(vec_schema)) => (fts_schema, vec_schema),
        (None, Some(vec_schema)) => {
            let fts_schema = with_field_name_replaced(&vec_schema, DIST_COL, SCORE_COL);
            (Arc::new(fts_schema), vec_schema)
        }
        (Some(fts_schema), None) => {
            let vec_schema = with_field_name_replaced(&fts_schema, SCORE_COL, DIST_COL);
            (fts_schema, Arc::new(vec_schema))
        }
        (None, None) => (Arc::new(empty_fts_schema()), Arc::new(empty_vec_schema())),
    };

    (fts_schema, vec_schema)
}

pub fn empty_fts_schema() -> Schema {
    Schema::new(vec![
        Arc::new(Field::new(SCORE_COL, DataType::Float32, false)),
        Arc::new(Field::new(ROW_ID, DataType::UInt64, false)),
    ])
}

pub fn empty_vec_schema() -> Schema {
    Schema::new(vec![
        Arc::new(Field::new(DIST_COL, DataType::Float32, false)),
        Arc::new(Field::new(ROW_ID, DataType::UInt64, false)),
    ])
}

pub fn with_field_name_replaced(schema: &Schema, target: &str, replacement: &str) -> Schema {
    let field_idx = schema.fields().iter().enumerate().find_map(|(i, field)| {
        if field.name() == target {
            Some(i)
        } else {
            None
        }
    });

    let mut fields = schema.fields().to_vec();
    if let Some(idx) = field_idx {
        let new_field = (*fields[idx]).clone().with_name(replacement);
        fields[idx] = Arc::new(new_field);
    }

    Schema::new(fields)
}

/// Normalize the scores column to have values between 0 and 1.
///
/// Expects the `column` argument to be type Float32 and will panic if it's not
pub fn normalize_scores(
    results: RecordBatch,
    column: &str,
    invert: Option<bool>,
) -> Result<RecordBatch> {
    let scores = results.column_by_name(column).ok_or(Error::InvalidInput {
        message: format!(
            "expected column {} not found in rank. found columns {:?}",
            column,
            results
                .schema()
                .fields()
                .iter()
                .map(|f| f.name())
                .collect::<Vec<_>>(),
        ),
    })?;

    if results.num_rows() == 0 {
        return Ok(results);
    }
    let mut scores: Float32Array = downcast_array(scores);

    let max = max(&scores).unwrap_or(0.0);
    let min = min(&scores).unwrap_or(0.0);

    // this is equivalent to np.isclose which is used in python
    let rng = if max - min < 10e-5 { max } else { max - min };

    // if rng is 0, then min and max are both 0 so we just leave the scores as is
    if rng != 0.0 {
        let tmp = div(
            &sub(&scores, &Float32Array::new_scalar(min))?,
            &Float32Array::new_scalar(rng),
        )?;
        scores = downcast_array(&tmp);
    }

    if invert.unwrap_or(false) {
        let tmp = sub(&Float32Array::new_scalar(1.0), &scores)?;
        scores = downcast_array(&tmp);
    }

    let schema = results.schema();
    let (column_idx, _) = schema.column_with_name(column).unwrap();
    let mut columns = results.columns().to_vec();
    columns[column_idx] = Arc::new(scores);

    let results = RecordBatch::try_new(results.schema(), columns).unwrap();

    Ok(results)
}

#[cfg(test)]
mod test {
    use super::*;
    use arrow_array::{ArrayRef, StringArray, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};

    fn vector_hits(query_indices: Vec<i32>, distances: Vec<f32>) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                ROW_ID,
                Arc::new(UInt64Array::from(vec![7; distances.len()])) as ArrayRef,
            ),
            (QUERY_INDEX, Arc::new(Int32Array::from(query_indices))),
            (DIST_COL, Arc::new(Float32Array::from(distances))),
        ])
        .unwrap()
    }

    fn restored_distance(originals: &OriginalScores, results: RecordBatch) -> f32 {
        originals.restore(results).unwrap()[DIST_COL]
            .as_primitive::<Float32Type>()
            .value(0)
    }

    #[test]
    fn distance_restoration_tracks_query_index() {
        let vector = vector_hits(vec![0, 1], vec![0.0, 4.0]);
        let fts = RecordBatch::new_empty(Arc::new(empty_fts_schema()));
        let normalized = vector_hits(vec![0, 1], vec![0.0, 1.0]);
        let originals =
            OriginalScores::capture(&vector, &fts, true).with_normalized(&normalized, &fts);

        // A custom reranker can keep the hit produced by the second query vector.
        assert_eq!(restored_distance(&originals, normalized.slice(1, 1)), 4.0);
        assert_eq!(restored_distance(&originals, normalized.slice(0, 1)), 0.0);
    }

    #[test]
    fn distance_restoration_ignores_query_index_column_for_single_vector() {
        // A user column that happens to be named `query_index` is not a query id.
        let vector = vector_hits(vec![5, 6], vec![2.0, 2.0]);
        let normalized = vector_hits(vec![5, 6], vec![0.5, 0.5]);
        let fts = RecordBatch::new_empty(Arc::new(empty_fts_schema()));
        let originals =
            OriginalScores::capture(&vector, &fts, false).with_normalized(&normalized, &fts);

        let reranked = vector_hits(vec![9], vec![0.5]);
        assert_eq!(restored_distance(&originals, reranked), 2.0);
    }

    #[test]
    fn restoration_keeps_scores_written_by_the_reranker() {
        let vector = vector_hits(vec![0], vec![2.0]);
        let normalized = vector_hits(vec![0], vec![0.0]);
        let fts = RecordBatch::new_empty(Arc::new(empty_fts_schema()));
        let originals =
            OriginalScores::capture(&vector, &fts, false).with_normalized(&normalized, &fts);

        // A reranker that writes its own distance keeps it.
        let rewritten = vector_hits(vec![0], vec![0.75]);
        assert_eq!(restored_distance(&originals, rewritten), 0.75);
    }

    #[test]
    fn test_rank() {
        let schema = Arc::new(Schema::new(vec![
            Arc::new(Field::new("name", DataType::Utf8, false)),
            Arc::new(Field::new("score", DataType::Float32, false)),
        ]));

        let names = StringArray::from(vec!["foo", "bar", "baz", "bean", "dog"]);
        let scores = Float32Array::from(vec![0.2, 0.4, 0.1, 0.6, 0.45]);

        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(names), Arc::new(scores)]).unwrap();

        let result = rank(batch.clone(), "score", Some(false)).unwrap();
        assert_eq!(2, result.schema().fields().len());
        assert_eq!("name", result.schema().field(0).name());
        assert_eq!("score", result.schema().field(1).name());

        let names: StringArray = downcast_array(result.column(0));
        assert_eq!(
            names.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec!["foo", "bar", "baz", "bean", "dog"]
        );
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![4.0, 3.0, 5.0, 1.0, 2.0]
        );

        // check sort ascending
        let result = rank(batch.clone(), "score", Some(true)).unwrap();
        let names: StringArray = downcast_array(result.column(0));
        assert_eq!(
            names.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec!["foo", "bar", "baz", "bean", "dog"]
        );
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![2.0, 3.0, 1.0, 5.0, 4.0]
        );

        // ensure default sort is ascending
        let result = rank(batch.clone(), "score", None).unwrap();
        let names: StringArray = downcast_array(result.column(0));
        assert_eq!(
            names.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec!["foo", "bar", "baz", "bean", "dog"]
        );
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![2.0, 3.0, 1.0, 5.0, 4.0]
        );

        // check it can handle an empty batch
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(Float32Array::from(Vec::<f32>::new())),
            ],
        )
        .unwrap();
        let result = rank(batch.clone(), "score", None).unwrap();
        assert_eq!(0, result.num_rows());
        assert_eq!(2, result.schema().fields().len());
        assert_eq!("name", result.schema().field(0).name());
        assert_eq!("score", result.schema().field(1).name());

        // check it returns the expected error when there's no column
        let result = rank(batch.clone(), "bad_col", None);
        match result {
            Err(Error::InvalidInput { message }) => {
                assert_eq!(
                    "expected column bad_col not found in rank. found columns [\"name\", \"score\"]",
                    message
                );
            }
            _ => {
                panic!("expected invalid input error, received {:?}", result)
            }
        }
    }

    #[test]
    fn test_normalize_scores() {
        let schema = Arc::new(Schema::new(vec![
            Arc::new(Field::new("name", DataType::Utf8, false)),
            Arc::new(Field::new("score", DataType::Float32, false)),
        ]));

        let names = Arc::new(StringArray::from(vec!["foo", "bar", "baz", "bean", "dog"]));
        let scores = Arc::new(Float32Array::from(vec![-4.0, 2.0, 0.0, 3.0, 6.0]));

        let batch =
            RecordBatch::try_new(schema.clone(), vec![names.clone(), scores.clone()]).unwrap();

        let result = normalize_scores(batch.clone(), "score", Some(false)).unwrap();
        let names: StringArray = downcast_array(result.column(0));
        assert_eq!(
            names.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec!["foo", "bar", "baz", "bean", "dog"]
        );
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![0.0, 0.6, 0.4, 0.7, 1.0]
        );

        // check it can invert the normalization
        let result = normalize_scores(batch.clone(), "score", Some(true)).unwrap();
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![1.0, 1.0 - 0.6, 0.6, 0.3, 0.0]
        );

        // check that the default is not inverted
        let result = normalize_scores(batch.clone(), "score", None).unwrap();
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![0.0, 0.6, 0.4, 0.7, 1.0]
        );

        // check that it will function correctly if all the values are the same
        let names = Arc::new(StringArray::from(vec!["foo", "bar", "baz", "bean", "dog"]));
        let scores = Arc::new(Float32Array::from(vec![2.1, 2.1, 2.1, 2.1, 2.1]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![names.clone(), scores.clone()]).unwrap();
        let result = normalize_scores(batch.clone(), "score", None).unwrap();
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![0.0, 0.0, 0.0, 0.0, 0.0]
        );

        // check it keeps floating point rounding errors for same score normalized the same
        // e.g., the behaviour is consistent with python
        let scores = Arc::new(Float32Array::from(vec![1.0, 1.0, 1.0, 1.0, 0.9999999]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![names.clone(), scores.clone()]).unwrap();
        let result = normalize_scores(batch.clone(), "score", None).unwrap();
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![
                1.0 - 0.9999999,
                1.0 - 0.9999999,
                1.0 - 0.9999999,
                1.0 - 0.9999999,
                0.0
            ]
        );

        // check that it can handle if all the scores are 0
        let scores = Arc::new(Float32Array::from(vec![0.0, 0.0, 0.0, 0.0, 0.0]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![names.clone(), scores.clone()]).unwrap();
        let result = normalize_scores(batch.clone(), "score", None).unwrap();
        let scores: Float32Array = downcast_array(result.column(1));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![0.0, 0.0, 0.0, 0.0, 0.0]
        );
    }

    #[test]
    fn test_query_schemas() {
        let fts_schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new(SCORE_COL, DataType::Float32, false),
            Field::new(ROW_ID, DataType::UInt64, false),
        ]));
        let vec_schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new(DIST_COL, DataType::Float32, false),
            Field::new(ROW_ID, DataType::UInt64, false),
        ]));

        let fts_batch = RecordBatch::new_empty(fts_schema.clone());
        let vec_batch = RecordBatch::new_empty(vec_schema.clone());

        // Both legs present
        let (fts_out, vec_out) = query_schemas(
            std::slice::from_ref(&fts_batch),
            std::slice::from_ref(&vec_batch),
        );
        assert_eq!(fts_out, fts_schema);
        assert_eq!(vec_out, vec_schema);

        // Only vector leg present -> synthesize FTS schema with SCORE_COL
        let (fts_out, vec_out) = query_schemas(&[], std::slice::from_ref(&vec_batch));
        assert_eq!(vec_out, vec_schema);
        assert!(fts_out.column_with_name(SCORE_COL).is_some());
        assert!(fts_out.column_with_name(DIST_COL).is_none());

        // Only FTS leg present -> synthesize vector schema with DIST_COL
        let (fts_out, vec_out) = query_schemas(std::slice::from_ref(&fts_batch), &[]);
        assert_eq!(fts_out, fts_schema);
        assert!(vec_out.column_with_name(DIST_COL).is_some());
        assert!(vec_out.column_with_name(SCORE_COL).is_none());

        // Both legs empty
        let (fts_out, vec_out) = query_schemas(&[], &[]);
        assert!(fts_out.column_with_name(SCORE_COL).is_some());
        assert!(vec_out.column_with_name(DIST_COL).is_some());
    }
}

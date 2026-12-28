// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow::compute::{concat_batches, filter_record_batch, kernels::numeric::sub, max, min};
use arrow_array::{
    Array, BooleanArray, Float32Array, Int32Array, RecordBatch,
    cast::{AsArray, downcast_array},
    types::{Float32Type, Int32Type, UInt64Type},
};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef, SortOptions};
use lance::dataset::ROW_ID;
use lance_index::{scalar::inverted::SCORE_COL, vector::DIST_COL};
use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{Error, Result};

/// Column a vector search adds when it runs more than one query vector.
pub const QUERY_INDEX: &str = "query_index";

/// The `_distance` and `_score` of each row before normalization.
///
/// Rerankers receive normalized scores. For a reranker that opts in with
/// `Reranker::restore_original_scores`, the hybrid result reports the values the
/// vector and FTS searches returned instead, with null where a search did not return
/// the row. With several query vectors the same row can come back once per query
/// vector with different distances, so distances are then keyed by
/// `(_rowid, query_index)`.
#[derive(Debug, Default)]
pub struct OriginalScores {
    batched: bool,
    distances: HashMap<(u64, Option<i32>), Option<f32>>,
    scores: HashMap<(u64, Option<i32>), Option<f32>>,
}

impl OriginalScores {
    /// `batched` says whether the vector search ran more than one query vector, which
    /// is when it adds a `query_index` column.
    pub fn capture(vec_results: &RecordBatch, fts_results: &RecordBatch, batched: bool) -> Self {
        Self {
            batched,
            distances: scores_by_key(vec_results, DIST_COL, batched),
            scores: scores_by_key(fts_results, SCORE_COL, false),
        }
    }

    /// Replace the Float32 `_distance` and `_score` columns of the reranked `results`,
    /// when present, with the captured values.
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
        for (name, originals, query_indices) in [
            (DIST_COL, &self.distances, query_indices),
            (SCORE_COL, &self.scores, None),
        ] {
            let Some((idx, field)) = schema.column_with_name(name) else {
                continue;
            };
            if field.data_type() != &DataType::Float32 {
                continue;
            }
            let values = (0..results.num_rows())
                .map(|i| {
                    let row_id = row_ids.is_valid(i).then(|| row_ids.value(i))?;
                    let query_index = query_indices
                        .filter(|indices| indices.is_valid(i))
                        .map(|indices| indices.value(i));
                    originals.get(&(row_id, query_index)).copied().flatten()
                })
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

pub fn query_indices(results: &RecordBatch, batched: bool) -> Option<&Int32Array> {
    if !batched {
        return None;
    }
    results
        .column_by_name(QUERY_INDEX)
        .and_then(|column| column.as_primitive_opt::<Int32Type>())
}

/// The first value of `column` for each `_rowid` (and `query_index` when `batched`),
/// matching the occurrence that `Reranker::merge_results` keeps.
pub fn scores_by_key(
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

/// The `query_index` field of results that hold the rows of several independent
/// query vectors, if `results` has one.
pub fn query_index_field(results: &RecordBatch) -> Option<FieldRef> {
    query_index_field_of(&results.schema())
}

/// The `query_index` field of `schema`, if it has one.
pub fn query_index_field_of(schema: &Schema) -> Option<FieldRef> {
    schema
        .field_with_name(QUERY_INDEX)
        .ok()
        .filter(|field| field.data_type() == &DataType::Int32)
        .map(|field| Arc::new(field.clone()))
}

/// The `query_index` field when `vec_results` holds the rows of several query
/// vectors, which a hybrid search fuses with the full-text results one query
/// vector at a time. The full-text search never runs several queries, but when
/// it returns no batches its schema is built from the vector search's and can
/// carry `query_index`; the returned full-text results drop that column.
pub fn batched_query_index(
    num_query_vectors: usize,
    vec_results: &RecordBatch,
    mut fts_results: RecordBatch,
) -> (Option<FieldRef>, RecordBatch) {
    let field = (num_query_vectors > 1)
        .then(|| query_index_field(vec_results))
        .flatten();
    if field.is_some()
        && let Ok(index) = fts_results.schema().index_of(QUERY_INDEX)
    {
        fts_results.remove_column(index);
    }
    (field, fts_results)
}

/// Prepend `query_index` to `schema` when it lacks it. A vector search that returns
/// no batches has its schema rebuilt from the other leg, which loses the column.
pub fn with_query_index_field(schema: SchemaRef, query_index: Option<FieldRef>) -> SchemaRef {
    match query_index {
        Some(field) if schema.field_with_name(QUERY_INDEX).is_err() => {
            let fields = std::iter::once(field)
                .chain(schema.fields().iter().cloned())
                .collect::<Vec<_>>();
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
        }
        _ => schema,
    }
}

/// The rows of `results` that belong to `query_index`, without the `query_index`
/// column.
pub fn rows_of_query(results: &RecordBatch, query_index: i32) -> Result<RecordBatch> {
    let indices = results
        .column_by_name(QUERY_INDEX)
        .and_then(|column| column.as_primitive_opt::<Int32Type>())
        .ok_or_else(|| Error::Runtime {
            message: format!("expected an Int32 {QUERY_INDEX} column"),
        })?;
    let mask = indices
        .iter()
        .map(|value| Some(value == Some(query_index)))
        .collect::<BooleanArray>();
    let mut rows = filter_record_batch(results, &mask)?;
    rows.remove_column(rows.schema().index_of(QUERY_INDEX)?);
    Ok(rows)
}

/// Prepend a `query_index` column, holding `query_index` in every row, to `results`.
pub fn with_query_index(
    results: RecordBatch,
    field: &FieldRef,
    query_index: i32,
) -> Result<RecordBatch> {
    let schema = results.schema();
    let fields = std::iter::once(field.clone())
        .chain(schema.fields().iter().cloned())
        .collect::<Vec<_>>();
    let columns =
        std::iter::once(Arc::new(Int32Array::from(vec![query_index; results.num_rows()])) as _)
            .chain(results.columns().iter().cloned())
            .collect::<Vec<_>>();
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

/// Concatenate the per-query pages of a batched hybrid search.
///
/// Every page must have the same columns, with the same names, types and order.
/// `output_schema()` runs the reranker once, on empty inputs, so a reranker that
/// returns different columns for different query vectors (for example the
/// vector leg's `_distance` for one and the full-text leg's `_score` for
/// another) would return a schema it did not report; such pages are rejected.
/// A column is nullable in the result if it is nullable on any page, since
/// restoring original scores makes a column nullable only on the pages where a
/// search missed a row.
pub fn concat_query_pages(pages: &[RecordBatch]) -> Result<RecordBatch> {
    let Some(first) = pages.first() else {
        return Err(Error::Runtime {
            message: "a batched hybrid search needs at least one query vector".to_string(),
        });
    };
    let first_schema = first.schema();
    let columns_of = |schema: &Schema| {
        schema
            .fields()
            .iter()
            .map(|field| format!("{}: {}", field.name(), field.data_type()))
            .collect::<Vec<_>>()
    };
    let first_columns = columns_of(&first_schema);
    for page in &pages[1..] {
        let columns = columns_of(&page.schema());
        if columns != first_columns {
            return Err(Error::Runtime {
                message: format!(
                    "the reranker returned different columns for different query vectors \
                     in a batched hybrid search: [{}] and [{}]",
                    first_columns.join(", "),
                    columns.join(", ")
                ),
            });
        }
    }
    let fields = first_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let nullable = pages
                .iter()
                .any(|page| page.schema().field(i).is_nullable());
            Arc::new(field.as_ref().clone().with_nullable(nullable))
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        first_schema.metadata().clone(),
    ));
    let pages = pages
        .iter()
        .map(|page| RecordBatch::try_new(schema.clone(), page.columns().to_vec()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(concat_batches(&schema, &pages)?)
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

    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Scale scores between 0 and 1 when their range is not finite, and return their
/// new minimum and maximum.
///
/// Distances between large vectors can overflow to infinity. Those scores are placed
/// just outside the range of the finite ones, so they keep their order.
pub fn bound_infinite_scores(scores: &Float32Array) -> (Float32Array, f32, f32) {
    let bounds = |scores: &Float32Array, keep: fn(f32) -> bool| {
        scores
            .iter()
            .flatten()
            .filter(|score| keep(*score))
            .map(|score| (score, score))
            .reduce(|a, b| (a.0.min(b.0), a.1.max(b.1)))
            .unwrap_or_default()
    };
    let (low, high) = bounds(scores, f32::is_finite);
    let (low, high) = (f64::from(low), f64::from(high));
    let step = if high > low {
        high - low
    } else {
        high.abs().max(1.0)
    };
    let (low, high) = (low - step, high + step);
    let scores: Float32Array =
        scores.unary(|score| ((f64::from(score).clamp(low, high) - low) / (high - low)) as f32);
    let (min, max) = bounds(&scores, |score| !score.is_nan());
    (scores, min, max)
}

/// Normalize the scores column to have values between 0 and 1, using 0 for ties.
///
/// Expects the `column` argument to be type Float32 and will panic if it's not
pub fn normalize_scores(
    results: RecordBatch,
    column: &str,
    invert: Option<bool>,
) -> Result<RecordBatch> {
    normalize_scores_with_tie(results, column, invert, 0.0)
}

/// Normalize the scores column to have values between 0 and 1.
///
/// When all non-null scores are equal, replaces them with `tie_value`. Nearly equal
/// scores keep their order and end up close to `tie_value`. Nulls remain null.
/// Inversion, when requested, is applied after normalization.
///
/// Expects the `column` argument to be type Float32 and will panic if it's not
pub fn normalize_scores_with_tie(
    results: RecordBatch,
    column: &str,
    invert: Option<bool>,
    tie_value: f32,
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

    let mut max = max(&scores).unwrap_or(0.0);
    let mut min = min(&scores).unwrap_or(0.0);
    if !(max - min).is_finite() {
        (scores, min, max) = bound_infinite_scores(&scores);
    }

    // Scale nearly equal scores by their magnitude to avoid amplifying rounding
    // errors. The denominator must cover the full span when scores cross zero.
    let span = max - min;
    if max == min {
        scores = scores.unary(|score| score - min + tie_value);
    } else {
        let (denominator, offset) = if span < 10e-5 {
            let denominator = span.max(min.abs()).max(max.abs());
            // The scaled scores cover only `span / denominator` of the range from
            // 0 to 1. Place that part next to `tie_value`, not always next to 0.
            (denominator, tie_value * (1.0 - span / denominator))
        } else {
            (span, 0.0)
        };
        scores = scores.unary(|score| (score - min) / denominator + offset);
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
        let originals = OriginalScores::capture(&vector, &fts, true);
        let normalized = vector_hits(vec![0, 1], vec![0.0, 1.0]);

        // A custom reranker can keep the hit produced by the second query vector.
        assert_eq!(restored_distance(&originals, normalized.slice(1, 1)), 4.0);
        assert_eq!(restored_distance(&originals, normalized.slice(0, 1)), 0.0);
    }

    #[test]
    fn distance_restoration_ignores_query_index_column_for_single_vector() {
        // A user column that happens to be named `query_index` is not a query id.
        let vector = vector_hits(vec![5, 6], vec![2.0, 3.0]);
        let fts = RecordBatch::new_empty(Arc::new(empty_fts_schema()));
        let originals = OriginalScores::capture(&vector, &fts, false);

        let reranked = vector_hits(vec![6], vec![0.5]);
        assert_eq!(restored_distance(&originals, reranked), 2.0);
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
    fn test_normalize_scores_close_distances() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            DIST_COL,
            DataType::Float32,
            false,
        )]));
        let cases = [
            ([-5.0, -4.99995], (5.0 - 4.99995) / 5.0),
            ([-5e-5, 0.0], 1.0),
            ([-2e-8, -1e-8], 0.5),
            ([-2e-8, 1e-8], 1.0),
            ([-5.0, -5.0], 0.0),
        ];

        for (input, normalized_max) in cases {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Float32Array::from_iter_values(input))],
            )
            .unwrap();

            let result = normalize_scores(batch.clone(), DIST_COL, None).unwrap();
            let scores: Float32Array = downcast_array(result.column(0));
            assert_eq!(
                scores.values().as_ref(),
                &[0.0, normalized_max],
                "{input:?}"
            );

            let result = normalize_scores(batch, DIST_COL, Some(true)).unwrap();
            let scores: Float32Array = downcast_array(result.column(0));
            assert_eq!(
                scores.values().as_ref(),
                &[1.0, 1.0 - normalized_max],
                "{input:?}"
            );
        }
    }

    #[test]
    fn test_normalize_scores_with_tie_value() {
        for input in [
            vec![Some(2.1)],
            vec![Some(2.1), Some(2.1), Some(2.1)],
            vec![Some(0.0), Some(0.0), Some(0.0)],
            vec![Some(2.1), None, Some(2.1)],
        ] {
            let batch = RecordBatch::try_from_iter([(
                "score",
                Arc::new(Float32Array::from(input.clone())) as ArrayRef,
            )])
            .unwrap();
            let result = normalize_scores_with_tie(batch, "score", None, 1.0).unwrap();
            let scores: Float32Array = downcast_array(result.column(0));
            let expected = input
                .iter()
                .map(|score| score.map(|_| 1.0))
                .collect::<Vec<_>>();
            assert_eq!(scores.iter().collect::<Vec<_>>(), expected, "{input:?}");
        }

        let batch = RecordBatch::try_from_iter([(
            "score",
            Arc::new(Float32Array::from(vec![2.1, 2.1])) as ArrayRef,
        )])
        .unwrap();
        let result = normalize_scores_with_tie(batch, "score", None, 0.0).unwrap();
        let scores: Float32Array = downcast_array(result.column(0));
        assert_eq!(scores.values().as_ref(), &[0.0, 0.0]);
    }

    #[test]
    fn test_normalize_scores_with_tie_value_close_scores() {
        for (input, expected) in [
            // The gap keeps its size, but starts from the tie value.
            (
                vec![Some(5.0), None, Some(4.99995)],
                vec![Some(1.0), None, Some(1.0 - (5.0 - 4.99995) / 5.0)],
            ),
            (
                vec![Some(-5.0), Some(-4.99995)],
                vec![Some(1.0 - (5.0 - 4.99995) / 5.0), Some(1.0)],
            ),
            // These gaps already fill the whole range.
            (vec![Some(-2e-8), Some(1e-8)], vec![Some(0.0), Some(1.0)]),
            (vec![Some(1.0), Some(1.5)], vec![Some(0.0), Some(1.0)]),
        ] {
            let batch = RecordBatch::try_from_iter([(
                "score",
                Arc::new(Float32Array::from(input.clone())) as ArrayRef,
            )])
            .unwrap();
            let result = normalize_scores_with_tie(batch, "score", None, 1.0).unwrap();
            let scores: Float32Array = downcast_array(result.column(0));
            assert_eq!(scores.iter().collect::<Vec<_>>(), expected, "{input:?}");
        }
    }

    #[test]
    fn test_normalize_infinite_scores() {
        const INF: f32 = f32::INFINITY;
        const NAN: f32 = f32::NAN;
        for (scores, tie_value, expected) in [
            (vec![0.0, 0.25, 1.0, INF], 0.0, vec![0.0, 0.125, 0.5, 1.0]),
            (vec![-INF, 0.0, 1.0], 0.0, vec![0.0, 0.5, 1.0]),
            (vec![-INF, 1e20, INF], 0.0, vec![0.0, 0.5, 1.0]),
            (vec![INF, INF], 0.0, vec![0.0, 0.0]),
            (vec![-INF, -INF], 1.0, vec![1.0, 1.0]),
            (vec![NAN, 0.0, INF], 0.0, vec![NAN, 0.0, 1.0]),
            (vec![NAN, INF, INF], 0.0, vec![NAN, 0.0, 0.0]),
            // The range of these finite scores overflows
            (vec![-2.56e38, 0.0, 2.56e38], 0.0, vec![0.0, 0.5, 1.0]),
        ] {
            let batch = RecordBatch::try_from_iter([(
                "score",
                Arc::new(Float32Array::from(scores.clone())) as ArrayRef,
            )])
            .unwrap();
            let result = normalize_scores_with_tie(batch, "score", None, tie_value).unwrap();
            let result: Float32Array = downcast_array(result.column(0));
            for (actual, expected) in result.values().iter().zip(expected) {
                assert!(
                    (actual - expected).abs() < 1e-6 || (actual.is_nan() && expected.is_nan()),
                    "{scores:?} gave {result:?}"
                );
            }
        }
    }

    #[test]
    fn concat_query_pages_rejects_pages_with_different_columns() {
        // A custom reranker can return the vector leg for one query vector and
        // the full-text leg for another.
        let vector_page = RecordBatch::try_from_iter([
            (QUERY_INDEX, Arc::new(Int32Array::from(vec![0])) as ArrayRef),
            (DIST_COL, Arc::new(Float32Array::from(vec![0.25]))),
        ])
        .unwrap();
        let fts_page = RecordBatch::try_from_iter([
            (QUERY_INDEX, Arc::new(Int32Array::from(vec![1])) as ArrayRef),
            (SCORE_COL, Arc::new(Float32Array::from(vec![0.75]))),
        ])
        .unwrap();
        let err = concat_query_pages(&[vector_page, fts_page]).unwrap_err();
        assert!(err.to_string().contains("different columns"), "{err}");
    }

    #[test]
    fn concat_query_pages_rejects_a_column_with_two_types() {
        let page = |scores: ArrayRef| {
            RecordBatch::try_from_iter([
                (QUERY_INDEX, Arc::new(Int32Array::from(vec![0])) as ArrayRef),
                (SCORE_COL, scores),
            ])
            .unwrap()
        };
        let pages = [
            page(Arc::new(Float32Array::from(vec![0.5]))),
            page(Arc::new(StringArray::from(vec!["0.5"]))),
        ];
        assert!(concat_query_pages(&pages).is_err());
    }

    #[test]
    fn concat_query_pages_merges_nullability() {
        let page = |nullable: bool| {
            let schema = Schema::new(vec![Field::new(DIST_COL, DataType::Float32, nullable)]);
            RecordBatch::try_new(
                Arc::new(schema),
                vec![Arc::new(Float32Array::from(vec![0.5])) as ArrayRef],
            )
            .unwrap()
        };
        let combined = concat_query_pages(&[page(false), page(true)]).unwrap();
        assert!(combined.schema().field(0).is_nullable());
        assert_eq!(combined.num_rows(), 2);
    }

    #[test]
    fn batched_query_index_drops_query_index_from_an_empty_fts_leg() {
        let vec_results = vector_hits(vec![0, 1], vec![0.1, 0.2]);
        // An FTS leg with no batches gets its schema from the vector leg.
        let fts_schema = with_field_name_replaced(&vec_results.schema(), DIST_COL, SCORE_COL);
        let fts_results = RecordBatch::new_empty(Arc::new(fts_schema));

        let (field, fts) = batched_query_index(2, &vec_results, fts_results.clone());
        assert_eq!(field.unwrap().name(), QUERY_INDEX);
        assert!(fts.schema().field_with_name(QUERY_INDEX).is_err());

        // A single query vector is fused as before.
        let (field, fts) = batched_query_index(1, &vec_results, fts_results);
        assert!(field.is_none());
        assert!(fts.schema().field_with_name(QUERY_INDEX).is_ok());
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

    #[test]
    fn test_query_schemas_preserves_schema_metadata() {
        let meta = std::collections::HashMap::from([("owner".to_string(), "search".to_string())]);
        let vec_schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("text", DataType::Utf8, false),
                Field::new(DIST_COL, DataType::Float32, false),
                Field::new(ROW_ID, DataType::UInt64, false),
            ],
            meta.clone(),
        ));
        let fts_schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("text", DataType::Utf8, false),
                Field::new(SCORE_COL, DataType::Float32, false),
                Field::new(ROW_ID, DataType::UInt64, false),
            ],
            meta.clone(),
        ));

        let vec_batch = RecordBatch::new_empty(vec_schema);
        let fts_batch = RecordBatch::new_empty(fts_schema);

        let (synth_fts, _) = query_schemas(&[], std::slice::from_ref(&vec_batch));
        assert_eq!(synth_fts.metadata(), &meta);

        let (_, synth_vec) = query_schemas(std::slice::from_ref(&fts_batch), &[]);
        assert_eq!(synth_vec.metadata(), &meta);
    }
}

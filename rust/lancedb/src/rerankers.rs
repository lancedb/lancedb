// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{
    collections::{HashMap, hash_map::Entry},
    str::FromStr,
    sync::Arc,
};

use arrow::compute::{concat, filter, take};
use arrow_array::{Array, BooleanArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::interleave::interleave;
use async_trait::async_trait;
use lance::dataset::ROW_ID;

use crate::error::{Error, Result};
use crate::index::scalar::FtsQuery;

pub mod cohere;
pub mod linear_combination;
pub mod mrr;
pub mod rrf;

/// Which score columns a reranker includes in its output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReturnScore {
    /// Keep `_relevance_score` and drop the active search mode's score column
    /// (`_distance` for vector or multivector search, `_score` for full-text
    /// search, and both for hybrid search).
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

/// The text of a full-text query, as rerankers receive it.
///
/// [`FtsQuery::query`] is empty for a Boolean query. This joins the text of its
/// MUST clauses, then of its SHOULD clauses, with spaces. MUST_NOT clauses
/// describe what to exclude and are left out.
#[doc(hidden)]
pub fn fts_query_reranker_text(query: &FtsQuery) -> String {
    match query {
        FtsQuery::Match(q) => q.terms.clone(),
        FtsQuery::Phrase(q) => format!("\"{}\"", q.terms),
        FtsQuery::Boost(q) => fts_query_reranker_text(&q.positive),
        FtsQuery::MultiMatch(q) => q
            .match_queries
            .first()
            .map(|m| m.terms.clone())
            .unwrap_or_default(),
        FtsQuery::CombinedFields(q) => q.terms().to_string(),
        FtsQuery::Boolean(q) => q
            .must
            .iter()
            .chain(q.should.iter())
            .map(fts_query_reranker_text)
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join(" "),
    }
}

/// column name for reranker relevance score
pub(crate) const RELEVANCE_SCORE: &str = "_relevance_score";

pub(crate) fn relevance_score_field() -> Field {
    Field::new(RELEVANCE_SCORE, DataType::Float32, false)
}

pub(crate) fn extract_row_ids<'a>(
    batch: &'a RecordBatch,
    context: &str,
) -> Result<&'a UInt64Array> {
    let column = batch
        .column_by_name(ROW_ID)
        .ok_or_else(|| Error::InvalidInput {
            message: format!(
                "expected column {} not found in {}. found columns {:?}",
                ROW_ID,
                context,
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name())
                    .collect::<Vec<_>>()
            ),
        })?;
    let row_ids = column
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| Error::InvalidInput {
            message: format!(
                "expected UInt64 column {} in {}, found {}",
                ROW_ID,
                context,
                column.data_type()
            ),
        })?;
    if row_ids.null_count() != 0 {
        return Err(Error::InvalidInput {
            message: format!("{ROW_ID} in {context} must not contain nulls"),
        });
    }
    Ok(row_ids)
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
    /// full-text callback changes the fields in a different way. Override
    /// [`Self::vector_output_schema`] or [`Self::fts_output_schema`] if vector
    /// and full-text reranking produce different schemas.
    async fn output_schema(&self, _input: &SchemaRef) -> Result<Option<SchemaRef>> {
        Ok(None)
    }

    /// Declare the output fields of a vector-only rerank without scoring any rows.
    ///
    /// Defaults to [`Self::output_schema`]. Override this when
    /// [`Self::rerank_vector`] changes fields differently from
    /// [`Self::rerank_fts`].
    async fn vector_output_schema(&self, input: &SchemaRef) -> Result<Option<SchemaRef>> {
        self.output_schema(input).await
    }

    /// Declare the output fields of a full-text-only rerank without scoring any rows.
    ///
    /// Defaults to [`Self::output_schema`]. Override this when
    /// [`Self::rerank_fts`] changes fields differently from
    /// [`Self::rerank_vector`].
    async fn fts_output_schema(&self, input: &SchemaRef) -> Result<Option<SchemaRef>> {
        self.output_schema(input).await
    }

    /// Rerank vector search results, including empty results.
    ///
    /// The query builder passes an empty query string because it only has the
    /// query vector. The result must match the fields from
    /// [`Self::vector_output_schema`].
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
    /// The query builder passes the full-text query string. For a Boolean query
    /// that is the text of its MUST clauses, then of its SHOULD clauses. The
    /// result must match the fields from [`Self::fts_output_schema`].
    async fn rerank_fts(&self, _query: &str, _fts_results: RecordBatch) -> Result<RecordBatch> {
        Err(Error::NotSupported {
            message: format!("{:?} does not implement FTS-only reranking", self),
        })
    }

    /// Rerank function receives the individual results from the vector and FTS search
    /// results. You can choose to use any of the results to generate the final results,
    /// allowing maximum flexibility.
    ///
    /// `_distance` and `_score` arrive normalized to the range 0 to 1, where a
    /// `_distance` of 0 and a `_score` of 1 are best. Equal full-text scores all
    /// become 1. Scores that differ by 1e-4 or more cover the whole range, so the
    /// lowest one becomes 0. For a smaller spread, the best score becomes 1 and the
    /// differences are divided by the largest absolute score or the spread,
    /// whichever is greater, so typical scores all stay close to 1. With
    /// [`NormalizeMethod::Rank`], unequal scores always cover the whole range.
    /// Distances follow the same rules, with the best one at 0.
    ///
    /// A low `_score` marks the worst text match in the list, not a missing one, so
    /// a fixed cutoff can treat similar queries differently.
    async fn rerank_hybrid(
        &self,
        query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch>;

    /// Whether a hybrid query puts the original `_distance` and `_score` back into
    /// this reranker's output.
    ///
    /// Rerankers receive normalized `_distance` and `_score` values. When this returns
    /// `true`, the hybrid query replaces those columns of the reranked output with the
    /// values the vector and full-text searches returned, matched by `_rowid` (and by
    /// `query_index` when there are several query vectors), with null where a search
    /// did not return the row. The default, `false`, returns the reranker's output
    /// unchanged, so a reranker that writes its own `_score` keeps it.
    fn restore_original_scores(&self) -> bool {
        false
    }

    /// Whether a hybrid query using this reranker fetches the default candidate
    /// window from each search before reranking.
    ///
    /// Rank fusion needs more candidates than the page it returns: with only
    /// `limit + offset` rows per search, a smaller limit can change the top
    /// result. When this returns `true`, each search fetches at least 50 rows
    /// (fewer only if an explicit `ef` requires it). The default, `false`,
    /// gives each search `limit + offset` rows, since a reranker such as a
    /// model scores every row it receives. [`RRFReranker`](rrf::RRFReranker)
    /// returns `true`, as does a hybrid query with no reranker set.
    fn use_default_hybrid_rank_window(&self) -> bool {
        false
    }

    fn merge_results(
        &self,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch> {
        let vector_ids = extract_row_ids(&vector_results, "vector_results")?;
        let fts_ids = extract_row_ids(&fts_results, "fts_results")?;

        let schema = merged_schema(&vector_results.schema(), &fts_results.schema())?;
        let mut positions = HashMap::with_capacity(vector_ids.len().max(fts_ids.len()));
        let mut shared_rows = Vec::with_capacity(positions.capacity());
        for (position, &id) in vector_ids.values().iter().enumerate() {
            if let Entry::Vacant(entry) = positions.entry(id) {
                entry.insert(shared_rows.len());
                shared_rows.push((0, position));
            }
        }

        // A shared hit uses the vector payload, but FTS-only fields still use
        // the first FTS occurrence of that hit.
        let mut fts_rows = vec![None; shared_rows.len()];
        for (position, &id) in fts_ids.values().iter().enumerate() {
            let output_position = *positions.entry(id).or_insert_with(|| {
                let output_position = shared_rows.len();
                shared_rows.push((1, position));
                fts_rows.push(None);
                output_position
            });
            fts_rows[output_position].get_or_insert(position as u32);
        }
        let mut vector_rows = None;
        let fts_rows: UInt32Array = fts_rows.into_iter().collect();
        let mut keep_mask = None;
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let column = match (
                vector_results.column_by_name(field.name()),
                fts_results.column_by_name(field.name()),
            ) {
                (Some(vector), Some(fts)) => {
                    let arrays = [vector.as_ref(), fts.as_ref()];
                    if can_interleave_shared(vector.as_ref(), fts.as_ref()) {
                        interleave(&arrays, &shared_rows)?
                    } else {
                        let mask = keep_mask.get_or_insert_with(|| {
                            let mut keep = vec![false; vector_ids.len() + fts_ids.len()];
                            for &(leg, position) in &shared_rows {
                                keep[leg * vector_ids.len() + position] = true;
                            }
                            BooleanArray::from(keep)
                        });
                        filter(concat(&arrays)?.as_ref(), mask)?
                    }
                }
                (Some(vector), None) => {
                    let indices = vector_rows.get_or_insert_with(|| {
                        shared_rows
                            .iter()
                            .map(|&(leg, position)| (leg == 0).then_some(position as u32))
                            .collect::<UInt32Array>()
                    });
                    take(vector, indices, None)?
                }
                (None, Some(fts)) => take(fts, &fts_rows, None)?,
                (None, None) => unreachable!("merged fields come from an input schema"),
            };
            columns.push(column);
        }

        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// For each of `row_ids`, the position of its first row in `batch`, or null.
pub(crate) fn first_positions(batch: &RecordBatch, row_ids: &UInt64Array) -> Result<UInt32Array> {
    let mut positions = HashMap::new();
    for (position, row_id) in extract_row_ids(batch, "rerank input")?
        .values()
        .iter()
        .enumerate()
    {
        positions.entry(*row_id).or_insert(position as u32);
    }
    Ok(row_ids
        .values()
        .iter()
        .map(|row_id| positions.get(row_id).copied())
        .collect())
}

/// The vector fields followed by the FTS-only fields. A field missing from one
/// side becomes nullable.
fn merged_schema(vector: &Schema, fts: &Schema) -> Result<SchemaRef> {
    let mut fields = Vec::with_capacity(vector.fields().len() + 1);
    for field in vector.fields() {
        match fts.field_with_name(field.name()) {
            Ok(other) if other.data_type() != field.data_type() => {
                return Err(Error::Schema {
                    message: format!(
                        "column {} has type {} in the vector results but {} in the FTS results",
                        field.name(),
                        field.data_type(),
                        other.data_type()
                    ),
                });
            }
            Ok(other) => fields.push(
                field
                    .as_ref()
                    .clone()
                    .with_nullable(field.is_nullable() || other.is_nullable()),
            ),
            Err(_) => fields.push(field.as_ref().clone().with_nullable(true)),
        }
    }
    for field in fts.fields() {
        if vector.field_with_name(field.name()).is_err() {
            fields.push(field.as_ref().clone().with_nullable(true));
        }
    }
    let mut metadata = vector.metadata().clone();
    metadata.extend(fts.metadata().clone());
    Ok(Arc::new(Schema::new_with_metadata(fields, metadata)))
}

fn can_interleave_shared(vector: &dyn Array, fts: &dyn Array) -> bool {
    // Keep the existing Arrow kernels for complex encodings, whose output can
    // depend on rows that are later discarded (for example, dictionary keys).
    match vector.data_type() {
        DataType::Utf8 | DataType::Binary => {
            // Concat checks the offset limit against both legs before filtering.
            vector
                .get_buffer_memory_size()
                .saturating_add(fts.get_buffer_memory_size())
                <= i32::MAX as usize
        }
        DataType::FixedSizeList(field, _) => field.data_type().is_primitive(),
        data_type => {
            data_type.is_primitive()
                || matches!(
                    data_type,
                    DataType::Boolean
                        | DataType::Null
                        | DataType::LargeUtf8
                        | DataType::LargeBinary
                        | DataType::FixedSizeBinary(_)
                        | DataType::Utf8View
                        | DataType::BinaryView
                )
        }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        BinaryArray, DictionaryArray, FixedSizeListArray, Float32Array, Int8Array, StringArray,
        cast::AsArray,
        types::{Float32Type, Int8Type, UInt64Type},
    };
    use arrow_schema::{Fields, Schema};

    use super::*;
    use crate::index::scalar::{
        BooleanQuery, BoostQuery, CombinedFieldsQuery, MatchQuery, MultiMatchQuery, Occur,
        PhraseQuery,
    };
    use crate::rerankers::rrf::RRFReranker;

    fn wide_hybrid_inputs() -> (RecordBatch, RecordBatch) {
        let batch = |leg: &str, ids: Vec<u64>, score_name, scores: Vec<Option<f32>>| {
            let values: Vec<_> = (0..ids.len())
                .map(|i| format!("{leg}-{i}-{}", "x".repeat(2048)))
                .collect();
            let text = StringArray::from_iter(
                values
                    .iter()
                    .enumerate()
                    .map(|(i, value)| (i != 1).then_some(value.as_str())),
            );
            let binary = BinaryArray::from_iter_values(values.iter().map(String::as_bytes));
            let embedding = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                (0..ids.len()).map(|i| Some([Some(i as f32), None])),
                2,
            );
            let schema = Schema::new_with_metadata(
                vec![
                    Field::new(ROW_ID, DataType::UInt64, false),
                    Field::new("text", DataType::Utf8, true)
                        .with_metadata(HashMap::from([("source".into(), leg.into())])),
                    Field::new("binary", DataType::Binary, false),
                    Field::new("embedding", embedding.data_type().clone(), false),
                    Field::new(score_name, DataType::Float32, true),
                ],
                HashMap::from([
                    (leg.into(), "present".into()),
                    ("source".into(), leg.into()),
                ]),
            );
            RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    Arc::new(UInt64Array::from(ids)),
                    Arc::new(text),
                    Arc::new(binary),
                    Arc::new(embedding),
                    Arc::new(Float32Array::from(scores)),
                ],
            )
            .unwrap()
        };
        (
            batch(
                "vector",
                vec![20, 10, 20, 40, 50],
                "_distance",
                vec![None, Some(0.2), Some(0.3), Some(0.4), Some(0.5)],
            ),
            batch(
                "fts",
                vec![10, 20, 30, 10, 60, 30],
                "_score",
                vec![None, Some(2.0), Some(3.0), Some(4.0), Some(5.0), Some(6.0)],
            )
            .project(&[4, 2, 0, 3, 1])
            .unwrap(),
        )
    }

    #[test]
    fn test_merge_results_keeps_first_hits_with_wide_payloads() {
        let (vector, fts) = wide_hybrid_inputs();
        let merged = RRFReranker::default()
            .merge_results(vector.clone(), fts.clone())
            .unwrap();

        let schema = merged.schema();
        assert_eq!(
            schema.fields(),
            &Fields::from(
                vector
                    .schema()
                    .fields()
                    .iter()
                    .cloned()
                    .chain(std::iter::once(fts.schema().fields()[0].clone()))
                    .collect::<Vec<_>>()
            )
        );
        assert_eq!(
            schema.metadata(),
            &HashMap::from([
                ("vector".into(), "present".into()),
                ("fts".into(), "present".into()),
                ("source".into(), "fts".into()),
            ])
        );
        let row_ids = merged[ROW_ID].as_primitive::<UInt64Type>();
        assert_eq!(row_ids.values().as_ref(), &[20, 10, 40, 50, 30, 60]);
        for (output, (input, row)) in [
            (&vector, 0),
            (&vector, 1),
            (&vector, 3),
            (&vector, 4),
            (&fts, 2),
            (&fts, 4),
        ]
        .into_iter()
        .enumerate()
        {
            for name in ["text", "binary", "embedding"] {
                assert_eq!(
                    merged[name].slice(output, 1).as_ref(),
                    input[name].slice(row, 1).as_ref(),
                    "{name} at output row {output}"
                );
            }
        }
        assert_eq!(
            merged["_distance"].as_primitive::<Float32Type>(),
            &Float32Array::from(vec![None, Some(0.2), Some(0.4), Some(0.5), None, None])
        );
        assert_eq!(
            merged["_score"].as_primitive::<Float32Type>(),
            &Float32Array::from(vec![Some(2.0), None, None, None, Some(3.0), Some(5.0)])
        );
    }

    #[test]
    fn test_merge_results_with_empty_wide_legs() {
        let (vector, fts) = wide_hybrid_inputs();
        let empty_vector = RecordBatch::new_empty(vector.schema());
        let empty_fts = RecordBatch::new_empty(fts.schema());
        let reranker = RRFReranker::default();
        let empty = reranker
            .merge_results(empty_vector.clone(), empty_fts.clone())
            .unwrap();
        assert_eq!(empty.num_rows(), 0);
        for (vector, fts, ids, missing) in [
            (vector, empty_fts, [20, 10, 40, 50], "_score"),
            (empty_vector, fts, [10, 20, 30, 60], "_distance"),
        ] {
            let merged = reranker.merge_results(vector, fts).unwrap();
            assert_eq!(merged.schema(), empty.schema());
            assert_eq!(
                merged[ROW_ID]
                    .as_primitive::<UInt64Type>()
                    .values()
                    .as_ref(),
                &ids
            );
            assert_eq!(merged[missing].null_count(), ids.len());
        }
    }

    #[test]
    fn test_merge_results_preserves_shared_dictionary_encoding() {
        let batch = |ids: Vec<u64>, labels: Vec<&str>| {
            let dictionary = DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(vec![0, 1, 2]),
                Arc::new(StringArray::from(labels)),
            )
            .unwrap();
            RecordBatch::try_from_iter([
                (
                    ROW_ID,
                    Arc::new(UInt64Array::from(ids)) as arrow_array::ArrayRef,
                ),
                ("label", Arc::new(dictionary)),
            ])
            .unwrap()
        };
        let vector = batch(vec![1, 1, 2], vec!["one", "duplicate", "two"]);
        let fts = batch(vec![2, 3, 3], vec!["other two", "three", "other three"]);
        let labels = concat(&[vector["label"].as_ref(), fts["label"].as_ref()]).unwrap();
        let keep = BooleanArray::from(vec![true, false, true, false, true, false]);
        let expected = filter(labels.as_ref(), &keep).unwrap();
        let merged = RRFReranker::default().merge_results(vector, fts).unwrap();
        let actual = merged["label"].as_dictionary::<Int8Type>();
        let expected = expected.as_dictionary::<Int8Type>();
        assert_eq!(actual.keys(), expected.keys());
        assert_eq!(actual.values().as_ref(), expected.values().as_ref());
    }

    #[tokio::test]
    async fn test_rrf_ranks_wide_hybrid_results() {
        let (vector, fts) = wide_hybrid_inputs();
        let reranker = RRFReranker::default();
        let merged = reranker.merge_results(vector.clone(), fts.clone()).unwrap();
        let ranked = reranker.rerank_hybrid("", vector, fts).await.unwrap();

        // The first two ranks are reversed across the two legs, so they tie.
        // Duplicate hits do not contribute, and later hits keep their original ranks.
        let score = |rank: f32| 1.0 / (60.0 + rank);
        let tied = score(1.0) + score(2.0);
        let expected_scores = [tied, tied, score(3.0), score(4.0), score(5.0), score(5.0)];
        assert_eq!(
            ranked[RELEVANCE_SCORE]
                .as_primitive::<Float32Type>()
                .values()
                .as_ref(),
            &expected_scores
        );
        assert_eq!(ranked.schema().metadata(), merged.schema().metadata());
        let mut expected_fields = merged.schema().fields().to_vec();
        expected_fields.push(Arc::new(relevance_score_field()));
        assert_eq!(ranked.schema().fields(), &Fields::from(expected_fields));
        let order = UInt32Array::from(vec![1, 0, 4, 2, 3, 5]);
        for (actual, merged_column) in ranked.columns().iter().zip(merged.columns()) {
            let expected = take(merged_column, &order, None).unwrap();
            assert_eq!(actual.as_ref(), expected.as_ref());
        }
    }

    #[test]
    fn test_merge_results_aligns_columns_by_name() {
        let reranker = RRFReranker::default();
        let vector = RecordBatch::try_from_iter([
            (
                "_distance",
                Arc::new(Float32Array::from(vec![0.5, 2.0])) as arrow_array::ArrayRef,
            ),
            (ROW_ID, Arc::new(UInt64Array::from(vec![1, 2]))),
        ])
        .unwrap();
        let fts = RecordBatch::try_from_iter([
            (
                "_score",
                Arc::new(Float32Array::from(vec![7.0, 9.0])) as arrow_array::ArrayRef,
            ),
            (ROW_ID, Arc::new(UInt64Array::from(vec![2, 3]))),
        ])
        .unwrap();

        let merged = reranker.merge_results(vector, fts).unwrap();

        let names = merged
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, ["_distance", ROW_ID, "_score"]);
        let row_ids = merged[ROW_ID].as_primitive::<UInt64Type>();
        assert_eq!(row_ids.values().as_ref(), &[1, 2, 3]);
        let distances = merged["_distance"].as_primitive::<Float32Type>();
        assert_eq!(
            distances.iter().collect::<Vec<_>>(),
            [Some(0.5), Some(2.0), None]
        );
        let scores = merged["_score"].as_primitive::<Float32Type>();
        assert_eq!(
            scores.iter().collect::<Vec<_>>(),
            [None, Some(7.0), Some(9.0)]
        );

        let mismatched = RecordBatch::try_from_iter([
            (
                "_distance",
                Arc::new(StringArray::from(vec!["a"])) as arrow_array::ArrayRef,
            ),
            (ROW_ID, Arc::new(UInt64Array::from(vec![4]))),
        ])
        .unwrap();
        let fts_with_distance = RecordBatch::try_from_iter([
            (
                "_distance",
                Arc::new(Float32Array::from(vec![1.0])) as arrow_array::ArrayRef,
            ),
            (ROW_ID, Arc::new(UInt64Array::from(vec![5]))),
        ])
        .unwrap();
        for (vector, fts) in [
            (mismatched.clone(), fts_with_distance.clone()),
            (
                RecordBatch::new_empty(mismatched.schema()),
                RecordBatch::new_empty(fts_with_distance.schema()),
            ),
        ] {
            let err = reranker.merge_results(vector, fts).unwrap_err();
            assert!(
                matches!(err, Error::Schema { ref message }
                    if message == "column _distance has type Utf8 in the vector results but Float32 in the FTS results"),
                "{err}"
            );
        }
    }

    #[test]
    fn test_merge_results_validates_row_id() {
        let reranker = RRFReranker::default();

        let wrong_type = RecordBatch::try_from_iter([(
            ROW_ID,
            Arc::new(StringArray::from(vec!["1"])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let err = reranker
            .merge_results(wrong_type.clone(), wrong_type)
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("UInt64") && message.contains(ROW_ID)),
            "unexpected error for non-UInt64 _rowid: {err}"
        );

        let null_ids = RecordBatch::try_from_iter([(
            ROW_ID,
            Arc::new(UInt64Array::from(vec![Some(1), None])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let valid_nullable = RecordBatch::try_from_iter([(
            ROW_ID,
            Arc::new(UInt64Array::from(vec![Some(2)])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let err = reranker
            .merge_results(null_ids, valid_nullable)
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("null") && message.contains(ROW_ID)),
            "unexpected error for null _rowid: {err}"
        );

        let nullable_schema = Arc::new(Schema::new(vec![Field::new(
            ROW_ID,
            DataType::UInt64,
            true,
        )]));
        let empty = RecordBatch::new_empty(nullable_schema);
        let merged = reranker.merge_results(empty.clone(), empty).unwrap();
        assert_eq!(merged.num_rows(), 0);
    }

    #[test]
    fn test_fts_query_reranker_text_variants() {
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::Match(MatchQuery::new("hello world".to_string()))),
            "hello world"
        );
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::Phrase(PhraseQuery::new(
                "exact phrase".to_string()
            ))),
            "\"exact phrase\""
        );

        let boost = FtsQuery::Boost(BoostQuery::new(
            MatchQuery::new("positive terms".to_string()).into(),
            MatchQuery::new("negative terms".to_string()).into(),
            Some(0.5),
        ));
        assert_eq!(fts_query_reranker_text(&boost), "positive terms");

        let multi_match =
            MultiMatchQuery::try_new("multi terms".to_string(), vec!["text".into()]).unwrap();
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::MultiMatch(multi_match)),
            "multi terms"
        );

        let mut empty_mm = MultiMatchQuery::try_new("hello".into(), vec!["text".into()]).unwrap();
        empty_mm.match_queries.clear();
        assert_eq!(fts_query_reranker_text(&FtsQuery::MultiMatch(empty_mm)), "");

        let combined = CombinedFieldsQuery::try_new(
            "combined terms".to_string(),
            vec!["title".into(), "body".into()],
        )
        .unwrap();
        assert_eq!(
            fts_query_reranker_text(&FtsQuery::CombinedFields(combined)),
            "combined terms"
        );

        let nested_boolean = FtsQuery::Boolean(BooleanQuery::new(vec![
            (
                Occur::Should,
                PhraseQuery::new("should phrase".to_string()).into(),
            ),
            (Occur::Must, MatchQuery::new("must one".to_string()).into()),
            (
                Occur::MustNot,
                MatchQuery::new("excluded".to_string()).into(),
            ),
            (Occur::Must, MatchQuery::new(String::new()).into()),
            (
                Occur::Should,
                BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        MatchQuery::new("nested must".to_string()).into(),
                    ),
                    (
                        Occur::Should,
                        MatchQuery::new("nested should".to_string()).into(),
                    ),
                    (
                        Occur::MustNot,
                        MatchQuery::new("nested excluded".to_string()).into(),
                    ),
                ])
                .into(),
            ),
        ]));
        assert_eq!(
            fts_query_reranker_text(&nested_boolean),
            "must one \"should phrase\" nested must nested should"
        );
    }
}

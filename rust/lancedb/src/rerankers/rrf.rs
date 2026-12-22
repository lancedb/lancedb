// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow::compute::{SortColumn, lexsort_to_indices, take};
use arrow_array::{Array, Float32Array, RecordBatch, UInt64Array};
use arrow_schema::{Schema, SortOptions};
use arrow_select::interleave::interleave_record_batch;
use async_trait::async_trait;
use lance::dataset::ROW_ID;
use lance_arrow::RecordBatchExt;

use crate::error::{Error, Result};
use crate::rerankers::{RELEVANCE_SCORE, Reranker, extract_row_ids, relevance_score_field};

/// Reranks search results using Reciprocal Rank Fusion (RRF).
///
/// For a single ranked list, each row keeps its position and receives
/// `1 / (k + rank)` as its relevance score, with ranks starting at 1.
/// For hybrid search, RRF sums the contributions from both ranked lists
/// for each row and sorts by the combined score.
#[derive(Debug)]
pub struct RRFReranker {
    k: f32,
}

impl RRFReranker {
    /// Create a new RRFReranker without validating `k`.
    ///
    /// The parameter k is a constant used in the RRF formula (default is 60).
    /// Each result contributes `1 / (k + rank)`, with ranks starting at 1.
    /// Experiments indicate that k = 60 was near-optimal, but that the choice
    /// is not critical. See paper:
    /// https://plg.uwaterloo.ca/~gvcormac/cormacksigir09-rrf.pdf
    ///
    /// Vector, full-text, hybrid, and multivector reranking return
    /// [`Error::InvalidInput`] if `k` is not finite or is less than or equal
    /// to zero. Use [`Self::try_new`] to validate `k` when constructing the
    /// reranker.
    pub fn new(k: f32) -> Self {
        Self { k }
    }

    /// Create a new RRFReranker after validating `k`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] if `k` is not finite or is less than or
    /// equal to zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use lancedb::{Error, rerankers::rrf::RRFReranker};
    ///
    /// assert!(RRFReranker::try_new(60.0).is_ok());
    /// let error = RRFReranker::try_new(0.0).unwrap_err();
    /// assert!(matches!(error, Error::InvalidInput { .. }));
    /// ```
    pub fn try_new(k: f32) -> Result<Self> {
        let reranker = Self::new(k);
        reranker.validate_k()?;
        Ok(reranker)
    }

    fn validate_k(&self) -> Result<()> {
        if !self.k.is_finite() || self.k <= 0.0 {
            return Err(Error::InvalidInput {
                message: format!(
                    "RRF Reranker k must be a finite number greater than 0, got {}",
                    self.k
                ),
            });
        }
        Ok(())
    }

    /// Fuse independent vector rankings from the same table snapshot.
    ///
    /// Pass one batch per search, in retrieval order, with matching fields
    /// and a non-null UInt64 `_rowid` column. Only the first occurrence of a
    /// row in each list contributes `1 / (k + rank)`, starting at rank 1.
    /// Results are sorted by descending fused score, then ascending row ID.
    /// With `deduplicate`, the first occurrence supplies the output columns.
    /// Otherwise each occurrence is returned with the same fused score.
    ///
    /// Collect each search into one ordered batch so ranks continue across
    /// stream batches and restart only for the next search.
    ///
    /// ```
    /// use arrow::compute::concat_batches;
    /// use futures::TryStreamExt;
    /// use lancedb::query::{ExecutableQuery, QueryBase};
    /// use lancedb::rerankers::rrf::RRFReranker;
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
    /// let fused = RRFReranker::default().rerank_multivector(&lists, true)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn rerank_multivector(
        &self,
        results: &[RecordBatch],
        deduplicate: bool,
    ) -> Result<RecordBatch> {
        self.validate_k()?;
        let first = results.first().ok_or_else(|| Error::InvalidInput {
            message: "expected at least one vector result list".into(),
        })?;
        let schema = first.schema();
        if schema.column_with_name(RELEVANCE_SCORE).is_some() {
            return Err(Error::InvalidInput {
                message: format!("input already contains {RELEVANCE_SCORE}"),
            });
        }

        // Track the last contributing list alongside each score, so repeated
        // hits cannot vote twice or change the rank of later candidates.
        let mut scores = HashMap::new();
        let mut rows = Vec::new();
        for (list, batch) in results.iter().enumerate() {
            if batch.schema().fields() != schema.fields() {
                return Err(Error::InvalidInput {
                    message: format!("vector result list {list} has different fields"),
                });
            }
            let ids = batch
                .column_by_name(ROW_ID)
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| Error::InvalidInput {
                    message: format!("vector results require a UInt64 {ROW_ID} column"),
                })?;
            if ids.null_count() != 0 {
                return Err(Error::InvalidInput {
                    message: format!("{ROW_ID} must not contain nulls for rank fusion"),
                });
            }
            for (position, &id) in ids.values().iter().enumerate() {
                let (score, last_list) = scores.entry(id).or_insert((0.0_f64, None));
                if last_list.is_none() || !deduplicate {
                    rows.push((id, (list, position)));
                }
                if *last_list != Some(list) {
                    *score += 1.0 / (f64::from(self.k) + (position + 1) as f64);
                    *last_list = Some(list);
                }
            }
        }

        // Match Python's accumulation precision and sort on the returned
        // Float32 scores. Gather the payload only after ranking.
        let mut ranked = rows
            .into_iter()
            .map(|(id, index)| (scores[&id].0 as f32, id, index))
            .collect::<Vec<_>>();
        ranked.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        let relevance = Float32Array::from_iter_values(ranked.iter().map(|row| row.0));
        let indices = ranked.into_iter().map(|row| row.2).collect::<Vec<_>>();
        let batches = results.iter().collect::<Vec<_>>();
        let fused = interleave_record_batch(&batches, &indices)?;
        Ok(fused.try_with_column(relevance_score_field(), Arc::new(relevance))?)
    }

    fn rerank_list(&self, results: RecordBatch) -> Result<RecordBatch> {
        let scores = Float32Array::from_iter_values(
            (0..results.num_rows()).map(|index| 1.0 / ((index + 1) as f32 + self.k)),
        );
        Ok(results.try_with_column(relevance_score_field(), Arc::new(scores))?)
    }
}

impl Default for RRFReranker {
    fn default() -> Self {
        Self { k: 60.0 }
    }
}

#[async_trait]
impl Reranker for RRFReranker {
    async fn rerank_vector(
        &self,
        _query: &str,
        vector_results: RecordBatch,
    ) -> Result<RecordBatch> {
        self.validate_k()?;
        self.rerank_list(vector_results)
    }

    async fn rerank_fts(&self, _query: &str, fts_results: RecordBatch) -> Result<RecordBatch> {
        self.validate_k()?;
        self.rerank_list(fts_results)
    }

    fn restore_original_scores(&self) -> bool {
        true
    }

    fn use_default_hybrid_rank_window(&self) -> bool {
        true
    }

    async fn rerank_hybrid(
        &self,
        _query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> Result<RecordBatch> {
        self.validate_k()?;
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

        // Track the last contributing list alongside each score so duplicate
        // `_rowid`s within a single list cannot vote twice or alter later ranks.
        let mut rrf_score_map: HashMap<u64, (f32, u8)> = HashMap::new();
        for (list_id, ids) in [(0_u8, vector_ids), (1_u8, fts_ids)] {
            for (i, &result_id) in ids.values().iter().enumerate() {
                let entry = rrf_score_map.entry(result_id).or_insert((0.0, u8::MAX));
                if entry.1 != list_id {
                    entry.0 += 1.0 / ((i + 1) as f32 + self.k);
                    entry.1 = list_id;
                }
            }
        }

        let combined_results = self.merge_results(vector_results, fts_results)?;

        let combined_row_ids = extract_row_ids(&combined_results, "combined_results")?;
        let relevance_scores = combined_row_ids
            .values()
            .iter()
            .map(|row_id| {
                rrf_score_map
                    .get(row_id)
                    .map(|(score, _)| *score)
                    .ok_or_else(|| Error::Runtime {
                        message: format!("missing RRF score for {ROW_ID} {row_id}"),
                    })
            })
            .collect::<Result<Vec<f32>>>()?;
        let relevance_scores = Float32Array::from(relevance_scores);
        let combined_row_id_col = combined_results
            .column_by_name(ROW_ID)
            .cloned()
            .ok_or_else(|| Error::Runtime {
                message: format!("missing {ROW_ID} column in merged results"),
            })?;

        // Sort by `_relevance_score DESC`, breaking ties deterministically by `_rowid ASC`.
        let relevance_scores_ref: Arc<dyn arrow_array::Array> = Arc::new(relevance_scores);
        let sort_indices = lexsort_to_indices(
            &[
                SortColumn {
                    values: relevance_scores_ref.clone(),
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

        // add relevance scores to columns
        let mut columns = combined_results.columns().to_vec();
        columns.push(relevance_scores_ref);

        // sort by the relevance scores
        let columns = columns
            .iter()
            .map(|c| take(c, &sort_indices, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;

        // add relevance score to schema
        let mut fields = combined_results.schema().fields().to_vec();
        fields.push(Arc::new(relevance_score_field()));
        let schema =
            Schema::new_with_metadata(fields, combined_results.schema().metadata().clone());

        let combined_results = RecordBatch::try_new(Arc::new(schema), columns)?;

        Ok(combined_results)
    }
}

#[cfg(test)]
pub mod test {
    use super::*;
    use arrow::array::downcast_array;
    use arrow_array::StringArray;
    use arrow_schema::{DataType, Field};

    #[test]
    fn test_multivector_fusion() {
        let ranking = |ids: Vec<u64>, names: Vec<&str>| {
            RecordBatch::try_from_iter([
                (
                    ROW_ID,
                    Arc::new(UInt64Array::from(ids)) as arrow_array::ArrayRef,
                ),
                ("name", Arc::new(StringArray::from(names))),
            ])
            .unwrap()
        };
        let lists = [
            ranking(vec![40, 40, 20], vec!["first", "repeat", "shared"]),
            ranking(vec![10, 20], vec!["other", "second"]),
            ranking(vec![], vec![]),
        ];
        let rrf = RRFReranker::new(1.0);
        let fused = rrf.rerank_multivector(&lists, true).unwrap();
        let names: StringArray = downcast_array(fused.column(1));
        assert_eq!(names, StringArray::from(vec!["shared", "other", "first"]));
        let scores: Float32Array = downcast_array(fused.column(2));
        let shared = (1.0 / 4.0 + 1.0 / 3.0) as f32;
        assert_eq!(scores.values().as_ref(), &[shared, 0.5, 0.5]);

        let all = rrf.rerank_multivector(&lists, false).unwrap();
        let names: StringArray = downcast_array(all.column(1));
        assert_eq!(
            names,
            StringArray::from(vec!["shared", "second", "other", "first", "repeat"])
        );
        let scores: Float32Array = downcast_array(all.column(2));
        assert_eq!(scores.values().as_ref(), &[shared, shared, 0.5, 0.5, 0.5]);
    }

    #[test]
    fn test_multivector_validates_inputs() {
        let rrf = RRFReranker::default();
        let batch =
            |name, ids: arrow_array::ArrayRef| RecordBatch::try_from_iter([(name, ids)]).unwrap();
        let ids = Arc::new(UInt64Array::from(vec![42]));
        let valid = batch(ROW_ID, ids.clone());
        let missing = batch("id", ids);
        let wrong_type = batch(ROW_ID, Arc::new(StringArray::from(vec!["42"])));
        let null = batch(ROW_ID, Arc::new(UInt64Array::from(vec![None])));
        let scored = rrf
            .rerank_multivector(std::slice::from_ref(&valid), true)
            .unwrap();
        for (inputs, reason) in [
            (vec![], "at least one"),
            (vec![wrong_type], "UInt64"),
            (vec![missing.clone()], ROW_ID),
            (vec![null], "nulls"),
            (vec![valid, missing], "different fields"),
            (vec![scored], RELEVANCE_SCORE),
        ] {
            let err = rrf.rerank_multivector(&inputs, false).unwrap_err();
            assert!(err.to_string().contains(reason), "{err}");
        }
    }

    #[tokio::test]
    async fn test_rrf_reranker() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new(ROW_ID, DataType::UInt64, false),
        ]));

        let vec_results = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["foo", "bar", "baz", "bean", "dog"])),
                Arc::new(UInt64Array::from(vec![1, 4, 2, 5, 3])),
            ],
        )
        .unwrap();

        let fts_results = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["bar", "bean", "dog"])),
                Arc::new(UInt64Array::from(vec![4, 5, 3])),
            ],
        )
        .unwrap();

        // scores should be calculated as:
        // With k = 1 and ranks starting at 1:
        // - foo = 1/2
        // - bar = 1/3 + 1/2
        // - baz = 1/4
        // - bean = 1/5 + 1/3
        // - dog = 1/6 + 1/4
        // then we should get the result ranked in descending order

        let reranker = RRFReranker::new(1.0);

        let result = reranker
            .rerank_hybrid("", vec_results, fts_results)
            .await
            .unwrap();

        assert_eq!(3, result.schema().fields().len());
        assert_eq!("name", result.schema().fields().first().unwrap().name());
        assert_eq!(ROW_ID, result.schema().fields().get(1).unwrap().name());
        assert_eq!(
            RELEVANCE_SCORE,
            result.schema().fields().get(2).unwrap().name()
        );

        let names: StringArray = downcast_array(result.column(0));
        assert_eq!(
            names.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec!["bar", "bean", "foo", "dog", "baz"]
        );

        let ids: UInt64Array = downcast_array(result.column(1));
        assert_eq!(
            ids.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![4, 5, 1, 3, 2]
        );

        let scores: Float32Array = downcast_array(result.column(2));
        assert_eq!(
            scores.iter().map(|e| e.unwrap()).collect::<Vec<_>>(),
            vec![
                1.0 / 3.0 + 1.0 / 2.0,
                1.0 / 5.0 + 1.0 / 3.0,
                1.0 / 2.0,
                1.0 / 6.0 + 1.0 / 4.0,
                1.0 / 4.0,
            ]
        );
    }

    #[tokio::test]
    async fn test_rrf_default_rank_order() {
        // Only rows 0 and 1 occur in both lists. Their ranks are (9, 6)
        // and (2, 14), respectively. Zero-based ranks reverse their order
        // even with the default k = 60.
        let vector_ids = vec![2, 1, 3, 4, 5, 6, 7, 8, 0];
        let fts_ids = vec![9, 10, 11, 12, 13, 0, 14, 15, 16, 17, 18, 19, 20, 1];
        let schema = Arc::new(Schema::new(vec![Field::new(
            ROW_ID,
            DataType::UInt64,
            false,
        )]));
        let vector_results = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from(vector_ids))],
        )
        .unwrap();
        let fts_results =
            RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(fts_ids))]).unwrap();

        let result = RRFReranker::default()
            .rerank_hybrid("", vector_results, fts_results)
            .await
            .unwrap();
        let ids: UInt64Array = downcast_array(result.column_by_name(ROW_ID).unwrap());
        let scores: Float32Array = downcast_array(result.column_by_name(RELEVANCE_SCORE).unwrap());

        assert_eq!(result.num_rows(), 21);
        assert_eq!(&ids.values()[..2], &[0, 1]);
        assert_eq!(scores.value(0), 1.0 / 69.0 + 1.0 / 66.0);
        assert_eq!(scores.value(1), 1.0 / 62.0 + 1.0 / 74.0);
    }

    #[tokio::test]
    async fn test_rrf_tie_break_is_deterministic_by_row_id() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new(ROW_ID, DataType::UInt64, false),
        ]));

        // Rows 40 and 10 both rank 1st in one list (tied at 1 / 61),
        // and rows 30 and 20 both rank 2nd in one list (tied at 1 / 62).
        let vec_a = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["r40", "r30"])),
                Arc::new(UInt64Array::from(vec![40, 30])),
            ],
        )
        .unwrap();
        let fts_a = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["r10", "r20"])),
                Arc::new(UInt64Array::from(vec![10, 20])),
            ],
        )
        .unwrap();

        // Swap the legs so the tied rows arrive in reversed order.
        let reranker = RRFReranker::default();
        let res_a = reranker
            .rerank_hybrid("", vec_a.clone(), fts_a.clone())
            .await
            .unwrap();
        let res_b = reranker.rerank_hybrid("", fts_a, vec_a).await.unwrap();

        let ids_a: UInt64Array = downcast_array(res_a.column_by_name(ROW_ID).unwrap());
        let ids_b: UInt64Array = downcast_array(res_b.column_by_name(ROW_ID).unwrap());
        assert_eq!(ids_a.values().as_ref(), &[10, 40, 20, 30]);
        assert_eq!(ids_b.values().as_ref(), &[10, 40, 20, 30]);
    }

    #[tokio::test]
    async fn test_rrf_hybrid_rejects_invalid_row_id_and_duplicate_relevance_score() {
        let rrf = RRFReranker::default();
        let valid_schema = Arc::new(Schema::new(vec![Field::new(
            ROW_ID,
            DataType::UInt64,
            false,
        )]));
        let valid = RecordBatch::try_new(
            valid_schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![1]))],
        )
        .unwrap();

        let wrong_type = RecordBatch::try_from_iter([(
            ROW_ID,
            Arc::new(StringArray::from(vec!["1"])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let err = rrf
            .rerank_hybrid("", wrong_type.clone(), valid.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("UInt64") && message.contains(ROW_ID)),
            "unexpected error for non-UInt64 vector_results: {err}"
        );
        let err = rrf
            .rerank_hybrid("", valid.clone(), wrong_type)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("UInt64") && message.contains(ROW_ID)),
            "unexpected error for non-UInt64 fts_results: {err}"
        );

        let null_ids = RecordBatch::try_from_iter([(
            ROW_ID,
            Arc::new(UInt64Array::from(vec![Some(1), None])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let err = rrf
            .rerank_hybrid("", null_ids.clone(), valid.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("null") && message.contains(ROW_ID)),
            "unexpected error for null _rowid in vector_results: {err}"
        );
        let err = rrf
            .rerank_hybrid("", valid.clone(), null_ids)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains("null") && message.contains(ROW_ID)),
            "unexpected error for null _rowid in fts_results: {err}"
        );

        let scored = rrf
            .rerank_hybrid("", valid.clone(), valid.clone())
            .await
            .unwrap();
        let err = rrf
            .rerank_hybrid("", scored.clone(), scored)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { ref message } if message.contains(RELEVANCE_SCORE)),
            "unexpected error for duplicate {RELEVANCE_SCORE}: {err}"
        );

        // Empty batches with a nullable `_rowid` field have zero nulls and must remain valid.
        let nullable_schema = Arc::new(Schema::new(vec![Field::new(
            ROW_ID,
            DataType::UInt64,
            true,
        )]));
        let empty = RecordBatch::new_empty(nullable_schema);
        let res = rrf.rerank_hybrid("", empty.clone(), empty).await.unwrap();
        assert_eq!(res.num_rows(), 0);
        assert!(res.schema().column_with_name(RELEVANCE_SCORE).is_some());
    }

    #[tokio::test]
    async fn test_rrf_hybrid_does_not_double_count_duplicate_row_ids_in_single_list() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let vector_results = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![40, 40, 20])),
                Arc::new(StringArray::from(vec!["first", "repeat", "shared"])),
            ],
        )
        .unwrap();
        let fts_results = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![10, 10, 20])),
                Arc::new(StringArray::from(vec!["other", "other_repeat", "second"])),
            ],
        )
        .unwrap();

        // With k = 1.0 and 1-based ranks (duplicates do not vote twice or shift later ranks):
        // - row 40: 1 / (1 + 1) = 0.5 (second occurrence at rank 2 ignored)
        // - row 10: 1 / (1 + 1) = 0.5 (second occurrence at rank 2 ignored)
        // - row 20: 1 / (3 + 1) + 1 / (3 + 1) = 0.25 + 0.25 = 0.5
        let rrf = RRFReranker::new(1.0);
        let result = rrf
            .rerank_hybrid("", vector_results.clone(), fts_results)
            .await
            .unwrap();
        let ids: UInt64Array = downcast_array(result.column_by_name(ROW_ID).unwrap());
        let names: StringArray = downcast_array(result.column_by_name("name").unwrap());
        let scores: Float32Array = downcast_array(result.column_by_name(RELEVANCE_SCORE).unwrap());
        // All three tie at 0.5, ordered by `_rowid ASC`: 10, 20, 40.
        assert_eq!(ids.values().as_ref(), &[10, 20, 40]);
        assert_eq!(names, StringArray::from(vec!["other", "shared", "first"]));
        assert_eq!(scores.values().as_ref(), &[0.5, 0.5, 0.5]);

        // Now with fts_results = [10, 20], row 20 scores 1/4 + 1/3 and beats duplicated row 40 (1/2).
        let fts_no_dup = RecordBatch::try_from_iter([
            (
                ROW_ID,
                Arc::new(UInt64Array::from(vec![10, 20])) as arrow_array::ArrayRef,
            ),
            ("name", Arc::new(StringArray::from(vec!["other", "second"]))),
        ])
        .unwrap();
        let result = rrf
            .rerank_hybrid("", vector_results, fts_no_dup)
            .await
            .unwrap();
        let ids: UInt64Array = downcast_array(result.column_by_name(ROW_ID).unwrap());
        let names: StringArray = downcast_array(result.column_by_name("name").unwrap());
        let scores: Float32Array = downcast_array(result.column_by_name(RELEVANCE_SCORE).unwrap());
        assert_eq!(ids.values().as_ref(), &[20, 10, 40]);
        assert_eq!(names, StringArray::from(vec!["shared", "other", "first"]));
        assert_eq!(scores.values().as_ref(), &[1.0 / 4.0 + 1.0 / 3.0, 0.5, 0.5]);
    }

    #[test]
    fn test_try_new_validates_k() {
        for k in [0.0, -1.0, f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let err = RRFReranker::try_new(k).unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }));
        }

        assert!(RRFReranker::try_new(60.0).is_ok());
        assert!(RRFReranker::try_new(f32::MIN_POSITIVE).is_ok());
    }

    #[tokio::test]
    async fn test_rerank_rejects_invalid_k() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            ROW_ID,
            DataType::UInt64,
            false,
        )]));
        let results =
            RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![1, 2]))]).unwrap();

        for k in [0.0, -1.0, f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let reranker = RRFReranker::new(k);
            let vector_err = reranker
                .rerank_vector("", results.clone())
                .await
                .unwrap_err();
            assert!(matches!(vector_err, Error::InvalidInput { .. }));

            let fts_err = reranker.rerank_fts("", results.clone()).await.unwrap_err();
            assert!(matches!(fts_err, Error::InvalidInput { .. }));

            let hybrid_err = reranker
                .rerank_hybrid("", results.clone(), results.clone())
                .await
                .unwrap_err();
            assert!(matches!(hybrid_err, Error::InvalidInput { .. }));

            let multivector_err = reranker
                .rerank_multivector(std::slice::from_ref(&results), true)
                .unwrap_err();
            assert!(matches!(multivector_err, Error::InvalidInput { .. }));
        }

        let reranker = RRFReranker::new(60.0);
        assert!(reranker.rerank_vector("", results.clone()).await.is_ok());
        assert!(reranker.rerank_fts("", results.clone()).await.is_ok());
        assert!(
            reranker
                .rerank_multivector(std::slice::from_ref(&results), true)
                .is_ok()
        );
        assert!(
            reranker
                .rerank_hybrid("", results.clone(), results)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn test_rrf_rerank_hybrid_preserves_schema_metadata() {
        let meta = HashMap::from([("owner".to_string(), "search".to_string())]);
        let vec_schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new(ROW_ID, DataType::UInt64, false),
                Field::new("name", DataType::Utf8, false),
            ],
            meta.clone(),
        ));
        let fts_schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new(ROW_ID, DataType::UInt64, false),
                Field::new("name", DataType::Utf8, false),
            ],
            meta.clone(),
        ));
        let vec_batch = RecordBatch::try_new(
            vec_schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["a"])),
            ],
        )
        .unwrap();
        let fts_batch = RecordBatch::try_new(
            fts_schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![2])),
                Arc::new(StringArray::from(vec!["b"])),
            ],
        )
        .unwrap();

        let rrf = RRFReranker::default();
        let result = rrf
            .rerank_hybrid("", vec_batch.clone(), fts_batch)
            .await
            .unwrap();
        assert_eq!(result.schema().metadata(), &meta);

        // Empty legs also preserve metadata.
        let empty = rrf
            .rerank_hybrid(
                "",
                RecordBatch::new_empty(vec_schema),
                RecordBatch::new_empty(fts_schema),
            )
            .await
            .unwrap();
        assert_eq!(empty.schema().metadata(), &meta);

        // Vector-only metadata survives even when FTS leg has empty metadata.
        let bare_fts_schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let result = rrf
            .rerank_hybrid("", vec_batch, RecordBatch::new_empty(bare_fts_schema))
            .await
            .unwrap();
        assert_eq!(result.schema().metadata(), &meta);
    }

    #[tokio::test]
    async fn test_native_hybrid_empty_streams_preserve_schema_metadata() {
        use crate::index::Index;
        use crate::index::scalar::FullTextSearchQuery;
        use crate::query::QueryBase;
        use arrow_array::{FixedSizeListArray, Int32Array};
        use futures::TryStreamExt;

        let tmp = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let meta = HashMap::from([("owner".to_string(), "search".to_string())]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, false),
                Field::new(
                    "vector",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        2,
                    ),
                    false,
                ),
            ],
            meta.clone(),
        ));
        let vec_values = Float32Array::from(vec![1.0, 0.0]);
        let vectors = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(vec_values),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["alpha"])),
                Arc::new(vectors),
            ],
        )
        .unwrap();
        let table = db
            .create_table("hybrid_meta", batch)
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();

        // Filter out all rows so both native FTS and vector streams yield 0 batches.
        let stream = table
            .query()
            .only_if("id < 0")
            .full_text_search(FullTextSearchQuery::new("alpha".to_string()))
            .nearest_to(&[1.0_f32, 0.0])
            .unwrap()
            .execute_hybrid(Default::default())
            .await
            .unwrap();
        assert_eq!(stream.schema().metadata().get("owner"), meta.get("owner"));
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        for b in &batches {
            assert_eq!(b.schema().metadata().get("owner"), meta.get("owner"));
        }
    }
}

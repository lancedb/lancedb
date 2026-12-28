// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::downcast_array;
use arrow::compute::concat_batches;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Int32Array, RecordBatch, StringArray,
    UInt64Array,
    cast::AsArray,
    types::{Float32Type, Int32Type},
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::dataset::ROW_ID;
use lance_index::scalar::FullTextSearchQuery;
use lance_index::{scalar::inverted::SCORE_COL, vector::DIST_COL};

use super::{MRRReranker, ReturnScore};
use crate::connect;
use crate::error::Error;
use crate::index::Index;
use crate::query::{ExecutableQuery, QueryBase};
use crate::rerankers::{RELEVANCE_SCORE, Reranker, linear_combination};

#[test]
pub fn test_validation_and_builders() {
    let default = MRRReranker::default();
    assert_eq!(default.weight_vector(), 0.5);
    assert_eq!(default.weight_fts(), 0.5);
    assert_eq!(default.return_score(), ReturnScore::Relevance);
    assert_eq!(
        default.to_string(),
        "MRRReranker(weight_vector=0.5, weight_fts=0.5)"
    );

    for bad in [-0.1, 1.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let err = MRRReranker::try_new(bad, 0.5, ReturnScore::Relevance).unwrap_err();
        assert!(err.to_string().contains("weight_vector"), "{err}");
        let err = MRRReranker::try_new(0.5, bad, ReturnScore::Relevance).unwrap_err();
        assert!(err.to_string().contains("weight_fts"), "{err}");
    }

    for (wv, wf) in [(0.6, 0.5), (0.5 + 2e-6, 0.5), (0.0, 0.0)] {
        let err = MRRReranker::try_new(wv, wf, ReturnScore::Relevance).unwrap_err();
        assert!(err.to_string().contains("equal 1.0"), "{err}");
    }

    for (wv, wf) in [
        (0.0, 1.0),
        (1.0, 0.0),
        (1.0 / 3.0, 2.0 / 3.0),
        (-0.0, 1.0),
        (0.5 + 5e-7, 0.5),
    ] {
        let reranker = MRRReranker::try_new(wv, wf, ReturnScore::All).unwrap();
        assert!(!reranker.weight_vector().is_sign_negative());
        assert!(!reranker.weight_fts().is_sign_negative());
    }

    let chained = MRRReranker::default()
        .with_weights(0.7, 0.3)
        .unwrap()
        .with_return_score(ReturnScore::All);
    assert_eq!(chained.weight_vector(), 0.7);
    assert_eq!(chained.weight_fts(), 0.3);
    assert_eq!(chained.return_score(), ReturnScore::All);

    // ReturnScore is shared with LinearCombinationReranker.
    let shared: linear_combination::ReturnScore = chained.return_score();
    assert_eq!(shared, ReturnScore::All);
}

#[tokio::test]
async fn test_mrr_hybrid_scores_weights_and_return_score() {
    let vec_results = RecordBatch::try_from_iter([
        (
            "name",
            Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
        ),
        (ROW_ID, Arc::new(UInt64Array::from(vec![1, 2, 3]))),
        (DIST_COL, Arc::new(Float32Array::from(vec![0.1, 0.4, 0.9]))),
    ])
    .unwrap();
    let fts_results = RecordBatch::try_from_iter([
        (
            "name",
            Arc::new(StringArray::from(vec!["b", "d"])) as ArrayRef,
        ),
        (ROW_ID, Arc::new(UInt64Array::from(vec![2, 4]))),
        (SCORE_COL, Arc::new(Float32Array::from(vec![5.0, 2.0]))),
    ])
    .unwrap();

    // Default 0.5 / 0.5:
    // row 2: 0.5/2 + 0.5/1 = 0.75
    // row 1: 0.5/1 = 0.5
    // row 4: 0.5/2 = 0.25
    // row 3: 0.5/3 = 1/6
    let rel = MRRReranker::default()
        .rerank_hybrid("query", vec_results.clone(), fts_results.clone())
        .await
        .unwrap();
    assert!(rel.schema().column_with_name(DIST_COL).is_none());
    assert!(rel.schema().column_with_name(SCORE_COL).is_none());
    assert_eq!(
        downcast_array::<UInt64Array>(rel.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[2, 1, 4, 3]
    );
    let scores: Float32Array = downcast_array(rel.column_by_name(RELEVANCE_SCORE).unwrap());
    assert_eq!(
        scores.values().as_ref(),
        &[
            (0.5_f64 / 2.0 + 0.5_f64 / 1.0) as f32,
            0.5_f32,
            0.25_f32,
            (0.5_f64 / 3.0) as f32,
        ]
    );

    // Custom 0.7 / 0.3 with ReturnScore::All:
    // row 1: 0.7/1 = 0.7
    // row 2: 0.7/2 + 0.3/1 = 0.65
    // row 3: 0.7/3
    // row 4: 0.3/2 = 0.15
    let all = MRRReranker::try_new(0.7, 0.3, ReturnScore::All)
        .unwrap()
        .rerank_hybrid("query", vec_results.clone(), fts_results.clone())
        .await
        .unwrap();
    assert_eq!(
        downcast_array::<UInt64Array>(all.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[1, 2, 3, 4]
    );
    let all_scores: Float32Array = downcast_array(all.column_by_name(RELEVANCE_SCORE).unwrap());
    assert_eq!(
        all_scores.values().as_ref(),
        &[
            0.7_f32,
            (0.7_f64 / 2.0 + 0.3_f64 / 1.0) as f32,
            (0.7_f64 / 3.0) as f32,
            0.15_f32,
        ]
    );
    let distances: Float32Array = downcast_array(all.column_by_name(DIST_COL).unwrap());
    assert_eq!(
        distances.iter().collect::<Vec<_>>(),
        vec![Some(0.1), Some(0.4), Some(0.9), None]
    );
    let fts_scores: Float32Array = downcast_array(all.column_by_name(SCORE_COL).unwrap());
    assert_eq!(
        fts_scores.iter().collect::<Vec<_>>(),
        vec![None, Some(5.0), None, Some(2.0)]
    );

    // Extreme 1.0 / 0.0 still keeps FTS-only row 4 with score 0.0.
    let vec_only_weight = MRRReranker::try_new(1.0, 0.0, ReturnScore::Relevance)
        .unwrap()
        .rerank_hybrid("query", vec_results, fts_results)
        .await
        .unwrap();
    assert_eq!(
        downcast_array::<UInt64Array>(vec_only_weight.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[1, 2, 3, 4]
    );
    let zero_scores: Float32Array =
        downcast_array(vec_only_weight.column_by_name(RELEVANCE_SCORE).unwrap());
    assert_eq!(
        zero_scores.values().as_ref(),
        &[1.0_f32, 0.5_f32, (1.0_f64 / 3.0) as f32, 0.0_f32]
    );
}

#[tokio::test]
async fn test_mrr_hybrid_dedup_first_rank_and_opposite_side_columns() {
    let vec_results = RecordBatch::try_from_iter([
        (
            ROW_ID,
            Arc::new(UInt64Array::from(vec![10, 10, 20])) as ArrayRef,
        ),
        (DIST_COL, Arc::new(Float32Array::from(vec![0.2, 0.8, 0.5]))),
        (
            SCORE_COL,
            Arc::new(Float32Array::from(vec![99.0, 88.0, 77.0])),
        ),
        (
            "payload",
            Arc::new(StringArray::from(vec!["vec10-first", "vec10-dup", "vec20"])),
        ),
    ])
    .unwrap();
    let fts_results = RecordBatch::try_from_iter([
        (
            ROW_ID,
            Arc::new(UInt64Array::from(vec![10, 30])) as ArrayRef,
        ),
        (DIST_COL, Arc::new(Float32Array::from(vec![55.0, 44.0]))),
        (SCORE_COL, Arc::new(Float32Array::from(vec![3.0, 1.0]))),
        (
            "payload",
            Arc::new(StringArray::from(vec!["fts10", "fts30"])),
        ),
    ])
    .unwrap();

    // Row 10: 0.5/1 + 0.5/1 = 1.0 (duplicate at rank 2 ignored).
    // Row 30: 0.5/2 = 0.25.
    // Row 20: 0.5/3 = 1/6 (duplicate does not shift position 3).
    let result = MRRReranker::default()
        .with_return_score(ReturnScore::All)
        .rerank_hybrid("query", vec_results, fts_results)
        .await
        .unwrap();
    assert_eq!(
        downcast_array::<UInt64Array>(result.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[10, 30, 20]
    );
    let payloads: StringArray = downcast_array(result.column_by_name("payload").unwrap());
    assert_eq!(
        payloads,
        StringArray::from(vec!["vec10-first", "fts30", "vec20"])
    );
    let distances: Float32Array = downcast_array(result.column_by_name(DIST_COL).unwrap());
    assert_eq!(
        distances.iter().collect::<Vec<_>>(),
        vec![Some(0.2), None, Some(0.5)]
    );
    let scores: Float32Array = downcast_array(result.column_by_name(SCORE_COL).unwrap());
    assert_eq!(
        scores.iter().collect::<Vec<_>>(),
        vec![Some(3.0), Some(1.0), None]
    );
    let relevance: Float32Array = downcast_array(result.column_by_name(RELEVANCE_SCORE).unwrap());
    assert_eq!(
        relevance.values().as_ref(),
        &[1.0_f32, 0.25_f32, (0.5_f64 / 3.0) as f32]
    );
}

#[tokio::test]
async fn test_mrr_hybrid_asymmetric_opposite_side_score_isolation() {
    // Vector leg carries only the wrong-side `_score` column (`!vec_has_dist && fts_has_dist`),
    // and FTS leg carries only the wrong-side `_distance` column (`vec_has_score && !fts_has_score`).
    let vec_results = RecordBatch::try_from_iter([
        (ROW_ID, Arc::new(UInt64Array::from(vec![1, 2])) as ArrayRef),
        (SCORE_COL, Arc::new(Float32Array::from(vec![99.0, 88.0]))),
    ])
    .unwrap();
    let fts_results = RecordBatch::try_from_iter([
        (ROW_ID, Arc::new(UInt64Array::from(vec![2, 3])) as ArrayRef),
        (DIST_COL, Arc::new(Float32Array::from(vec![0.1, 0.2]))),
    ])
    .unwrap();

    let result = MRRReranker::default()
        .with_return_score(ReturnScore::All)
        .rerank_hybrid("query", vec_results, fts_results)
        .await
        .unwrap();

    assert_eq!(
        downcast_array::<UInt64Array>(result.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[2, 1, 3]
    );
    let relevance: Float32Array = downcast_array(result.column_by_name(RELEVANCE_SCORE).unwrap());
    assert_eq!(relevance.values().as_ref(), &[0.75_f32, 0.5_f32, 0.25_f32]);

    for col_name in [DIST_COL, SCORE_COL] {
        let field = result.schema().field_with_name(col_name).unwrap().clone();
        assert!(field.is_nullable(), "{col_name} must be nullable");
        let col = result.column_by_name(col_name).unwrap();
        assert_eq!(
            col.null_count(),
            result.num_rows(),
            "{col_name} must be all null"
        );
    }
}

#[tokio::test]
async fn test_mrr_hybrid_tie_break_is_deterministic_by_row_id() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new(ROW_ID, DataType::UInt64, false),
    ]));
    let leg_a = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["r40", "r30"])),
            Arc::new(UInt64Array::from(vec![40, 30])),
        ],
    )
    .unwrap();
    let leg_b = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["r10", "r20"])),
            Arc::new(UInt64Array::from(vec![10, 20])),
        ],
    )
    .unwrap();

    let reranker = MRRReranker::default();
    let res_a = reranker
        .rerank_hybrid("", leg_a.clone(), leg_b.clone())
        .await
        .unwrap();
    let res_b = reranker.rerank_hybrid("", leg_b, leg_a).await.unwrap();
    assert_eq!(
        downcast_array::<UInt64Array>(res_a.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[10, 40, 20, 30]
    );
    assert_eq!(
        downcast_array::<UInt64Array>(res_b.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[10, 40, 20, 30]
    );
}

#[tokio::test]
async fn test_mrr_hybrid_empty_legs_and_input_validation() {
    let mut metadata = HashMap::new();
    metadata.insert("k".to_string(), "v".to_string());
    let vec_schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new(ROW_ID, DataType::UInt64, true),
            Field::new(DIST_COL, DataType::Float32, true),
        ],
        metadata.clone(),
    ));
    let fts_schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new(ROW_ID, DataType::UInt64, true),
            Field::new(SCORE_COL, DataType::Float32, true),
        ],
        metadata.clone(),
    ));
    let empty_vec = RecordBatch::new_empty(vec_schema.clone());
    let empty_fts = RecordBatch::new_empty(fts_schema.clone());
    let non_empty_vec = RecordBatch::try_new(
        vec_schema,
        vec![
            Arc::new(UInt64Array::from(vec![Some(1)])),
            Arc::new(Float32Array::from(vec![Some(0.2)])),
        ],
    )
    .unwrap();
    let non_empty_fts = RecordBatch::try_new(
        fts_schema,
        vec![
            Arc::new(UInt64Array::from(vec![Some(2)])),
            Arc::new(Float32Array::from(vec![Some(1.5)])),
        ],
    )
    .unwrap();

    let rel_reranker = MRRReranker::default();
    let all_reranker = MRRReranker::default().with_return_score(ReturnScore::All);

    let both_empty_rel = rel_reranker
        .rerank_hybrid("", empty_vec.clone(), empty_fts.clone())
        .await
        .unwrap();
    assert_eq!(both_empty_rel.num_rows(), 0);
    assert!(both_empty_rel.schema().column_with_name(DIST_COL).is_none());
    assert!(
        both_empty_rel
            .schema()
            .column_with_name(SCORE_COL)
            .is_none()
    );
    let rel_field = both_empty_rel
        .schema()
        .field_with_name(RELEVANCE_SCORE)
        .unwrap()
        .clone();
    assert_eq!(rel_field.data_type(), &DataType::Float32);
    assert!(!rel_field.is_nullable());
    assert_eq!(both_empty_rel.schema().metadata(), &metadata);

    let both_empty_all = all_reranker
        .rerank_hybrid("", empty_vec.clone(), empty_fts.clone())
        .await
        .unwrap();
    assert_eq!(both_empty_all.num_rows(), 0);
    assert!(both_empty_all.schema().column_with_name(DIST_COL).is_some());
    assert!(
        both_empty_all
            .schema()
            .column_with_name(SCORE_COL)
            .is_some()
    );
    assert_eq!(both_empty_all.schema().metadata(), &metadata);

    let vec_only = all_reranker
        .rerank_hybrid("", non_empty_vec.clone(), empty_fts)
        .await
        .unwrap();
    assert_eq!(
        downcast_array::<Float32Array>(vec_only.column_by_name(RELEVANCE_SCORE).unwrap())
            .values()
            .as_ref(),
        &[0.5_f32]
    );
    assert!(downcast_array::<Float32Array>(vec_only.column_by_name(SCORE_COL).unwrap()).is_null(0));

    let fts_only = all_reranker
        .rerank_hybrid("", empty_vec, non_empty_fts.clone())
        .await
        .unwrap();
    assert_eq!(
        downcast_array::<Float32Array>(fts_only.column_by_name(RELEVANCE_SCORE).unwrap())
            .values()
            .as_ref(),
        &[0.5_f32]
    );
    assert!(downcast_array::<Float32Array>(fts_only.column_by_name(DIST_COL).unwrap()).is_null(0));

    let missing_id =
        RecordBatch::try_from_iter([("id", Arc::new(UInt64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    assert!(matches!(
        rel_reranker
            .rerank_hybrid("", missing_id, non_empty_fts.clone())
            .await
            .unwrap_err(),
        Error::InvalidInput { .. }
    ));

    let wrong_type =
        RecordBatch::try_from_iter([(ROW_ID, Arc::new(StringArray::from(vec!["1"])) as ArrayRef)])
            .unwrap();
    assert!(matches!(
        rel_reranker
            .rerank_hybrid("", non_empty_vec.clone(), wrong_type)
            .await
            .unwrap_err(),
        Error::InvalidInput { .. }
    ));

    let null_id = RecordBatch::try_from_iter([(
        ROW_ID,
        Arc::new(UInt64Array::from(vec![Some(1), None])) as ArrayRef,
    )])
    .unwrap();
    assert!(matches!(
        rel_reranker
            .rerank_hybrid("", null_id.clone(), non_empty_fts)
            .await
            .unwrap_err(),
        Error::InvalidInput { .. }
    ));
    assert!(matches!(
        rel_reranker
            .rerank_hybrid("", non_empty_vec.clone(), null_id)
            .await
            .unwrap_err(),
        Error::InvalidInput { .. }
    ));

    let mismatch_vec = RecordBatch::try_from_iter([
        (ROW_ID, Arc::new(UInt64Array::from(vec![1])) as ArrayRef),
        ("x", Arc::new(Int32Array::from(vec![1]))),
    ])
    .unwrap();
    let mismatch_fts = RecordBatch::try_from_iter([
        (ROW_ID, Arc::new(UInt64Array::from(vec![2])) as ArrayRef),
        ("x", Arc::new(StringArray::from(vec!["two"]))),
    ])
    .unwrap();
    assert!(matches!(
        rel_reranker
            .rerank_hybrid("", mismatch_vec, mismatch_fts)
            .await
            .unwrap_err(),
        Error::Schema { .. }
    ));

    let rescored = rel_reranker
        .rerank_hybrid("", vec_only, non_empty_vec)
        .await
        .unwrap();
    assert_eq!(
        rescored
            .schema()
            .fields()
            .iter()
            .filter(|f| f.name() == RELEVANCE_SCORE)
            .count(),
        1
    );
    assert_eq!(
        downcast_array::<Float32Array>(rescored.column_by_name(RELEVANCE_SCORE).unwrap()).value(0),
        1.0
    );
}

#[tokio::test]
async fn test_mrr_single_mode_not_supported() {
    let batch =
        RecordBatch::try_from_iter([(ROW_ID, Arc::new(UInt64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    let reranker = MRRReranker::default();
    assert!(matches!(
        reranker.rerank_vector("", batch.clone()).await.unwrap_err(),
        Error::NotSupported { .. }
    ));
    assert!(matches!(
        reranker.rerank_fts("q", batch).await.unwrap_err(),
        Error::NotSupported { .. }
    ));
}

#[test]
pub fn test_mrr_multivector_consensus_dedup_and_return_score() {
    let ranking = |ids: Vec<u64>, names: Vec<&str>, dists: Vec<f32>| {
        RecordBatch::try_from_iter([
            (ROW_ID, Arc::new(UInt64Array::from(ids)) as ArrayRef),
            ("name", Arc::new(StringArray::from(names))),
            (DIST_COL, Arc::new(Float32Array::from(dists))),
        ])
        .unwrap()
    };

    // Row 2 appears at ranks (2, 1, 1): (0.5 + 1.0 + 1.0) / 3.
    // Row 1 appears at rank 1 in list 0 only: 1.0 / 3.
    // Row 3 appears at ranks (3, 2): (1/3 + 1/2) / 3.
    // Row 5 appears at rank 2 in list 2 only: 0.5 / 3.
    // Row 4 appears at rank 3 in list 1 only: (1/3) / 3.
    // Row 6 appears at rank 3 in list 2 only: (1/3) / 3.
    let lists = [
        ranking(vec![1, 2, 3], vec!["a", "b1", "c1"], vec![0.1, 0.2, 0.3]),
        ranking(vec![2, 3, 4], vec!["b2", "c2", "d"], vec![0.05, 0.15, 0.25]),
        ranking(vec![2, 5, 6], vec!["b3", "e", "f"], vec![0.01, 0.11, 0.21]),
    ];

    // Weights are ignored by multivector consensus.
    let rel = MRRReranker::try_new(1.0, 0.0, ReturnScore::Relevance)
        .unwrap()
        .rerank_multivector(&lists, true)
        .unwrap();
    assert!(rel.schema().column_with_name(DIST_COL).is_none());
    assert_eq!(
        downcast_array::<UInt64Array>(rel.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[2, 1, 3, 5, 4, 6]
    );
    let expected = [
        ((0.5_f64 + 1.0 + 1.0) / 3.0) as f32,
        (1.0_f64 / 3.0) as f32,
        ((1.0_f64 / 3.0 + 0.5) / 3.0) as f32,
        (0.5_f64 / 3.0) as f32,
        ((1.0_f64 / 3.0) / 3.0) as f32,
        ((1.0_f64 / 3.0) / 3.0) as f32,
    ];
    let scores: Float32Array = downcast_array(rel.column_by_name(RELEVANCE_SCORE).unwrap());
    assert_eq!(scores.values().as_ref(), &expected);
    let names: StringArray = downcast_array(rel.column_by_name("name").unwrap());
    assert_eq!(
        names,
        StringArray::from(vec!["b1", "a", "c1", "e", "d", "f"])
    );

    let all = MRRReranker::default()
        .with_return_score(ReturnScore::All)
        .rerank_multivector(&lists, false)
        .unwrap();
    assert!(all.schema().column_with_name(DIST_COL).is_some());
    assert_eq!(all.num_rows(), 9);
    assert_eq!(
        downcast_array::<UInt64Array>(all.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[2, 2, 2, 1, 3, 3, 5, 4, 6]
    );

    // Duplicate _rowid within a single list counts only its first rank.
    let dup_lists = [
        ranking(
            vec![40, 40, 20],
            vec!["first", "dup", "shared"],
            vec![0.1, 0.2, 0.3],
        ),
        ranking(vec![10, 20], vec!["other", "shared2"], vec![0.1, 0.2]),
    ];
    let dedup = MRRReranker::default()
        .rerank_multivector(&dup_lists, true)
        .unwrap();
    assert_eq!(
        downcast_array::<UInt64Array>(dedup.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[10, 40, 20]
    );
    let dup_scores: Float32Array = downcast_array(dedup.column_by_name(RELEVANCE_SCORE).unwrap());
    assert_eq!(
        dup_scores.values().as_ref(),
        &[0.5_f32, 0.5_f32, ((1.0_f64 / 3.0 + 0.5) / 2.0) as f32,]
    );

    // All-empty lists preserve schema and return zero rows.
    let empty_schema = Arc::new(Schema::new(vec![
        Field::new(ROW_ID, DataType::UInt64, true),
        Field::new(DIST_COL, DataType::Float32, true),
    ]));
    let empty = RecordBatch::new_empty(empty_schema);
    let empty_rel = MRRReranker::default()
        .rerank_multivector(&[empty.clone(), empty.clone()], true)
        .unwrap();
    assert_eq!(empty_rel.num_rows(), 0);
    assert!(empty_rel.schema().column_with_name(DIST_COL).is_none());
    assert!(
        empty_rel
            .schema()
            .column_with_name(RELEVANCE_SCORE)
            .is_some()
    );

    let empty_all = MRRReranker::default()
        .with_return_score(ReturnScore::All)
        .rerank_multivector(&[empty.clone(), empty], true)
        .unwrap();
    assert_eq!(empty_all.num_rows(), 0);
    assert!(empty_all.schema().column_with_name(DIST_COL).is_some());

    // Input validation for both deduplicate modes.
    let valid = ranking(vec![1], vec!["ok"], vec![0.1]);
    let missing =
        RecordBatch::try_from_iter([("id", Arc::new(UInt64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    let wrong_type =
        RecordBatch::try_from_iter([(ROW_ID, Arc::new(StringArray::from(vec!["1"])) as ArrayRef)])
            .unwrap();
    let null_id =
        RecordBatch::try_from_iter([(ROW_ID, Arc::new(UInt64Array::from(vec![None])) as ArrayRef)])
            .unwrap();
    let already_scored = MRRReranker::default()
        .rerank_multivector(std::slice::from_ref(&valid), true)
        .unwrap();

    for deduplicate in [true, false] {
        let refreshed = MRRReranker::default()
            .rerank_multivector(
                &[already_scored.clone(), already_scored.slice(0, 0)],
                deduplicate,
            )
            .unwrap();
        assert_eq!(
            downcast_array::<Float32Array>(refreshed.column_by_name(RELEVANCE_SCORE).unwrap())
                .value(0),
            0.5
        );
        for (inputs, needle) in [
            (vec![], "at least one"),
            (vec![missing.clone()], ROW_ID),
            (vec![wrong_type.clone()], "UInt64"),
            (vec![null_id.clone()], "null"),
            (vec![valid.clone(), missing.clone()], "different fields"),
        ] {
            let err = MRRReranker::default()
                .rerank_multivector(&inputs, deduplicate)
                .unwrap_err();
            assert!(err.to_string().contains(needle), "{err}");
        }
    }
}

#[test]
pub fn test_mrr_multivector_preserves_user_score_column() {
    let ranking = |ids: Vec<u64>, scores: Vec<i32>, dists: Vec<f32>| {
        RecordBatch::try_from_iter([
            (ROW_ID, Arc::new(UInt64Array::from(ids)) as ArrayRef),
            (SCORE_COL, Arc::new(Int32Array::from(scores))),
            (DIST_COL, Arc::new(Float32Array::from(dists))),
        ])
        .unwrap()
    };

    let lists = [
        ranking(vec![1, 2], vec![95, 80], vec![0.1, 0.2]),
        ranking(vec![2, 3], vec![80, 70], vec![0.05, 0.3]),
    ];

    let rel = MRRReranker::default()
        .rerank_multivector(&lists, true)
        .unwrap();
    assert!(rel.schema().column_with_name(DIST_COL).is_none());
    assert!(rel.schema().column_with_name(SCORE_COL).is_some());
    assert!(rel.schema().column_with_name(RELEVANCE_SCORE).is_some());
    assert_eq!(
        downcast_array::<UInt64Array>(rel.column_by_name(ROW_ID).unwrap())
            .values()
            .as_ref(),
        &[2, 1, 3]
    );
    assert_eq!(
        downcast_array::<Int32Array>(rel.column_by_name(SCORE_COL).unwrap())
            .values()
            .as_ref(),
        &[80, 95, 70]
    );

    let empty = lists.each_ref().map(|list| list.slice(0, 0));
    let empty = MRRReranker::default()
        .rerank_multivector(&empty, true)
        .unwrap();
    assert_eq!(empty.num_rows(), 0);
    assert_eq!(empty.schema(), rel.schema());
}

#[tokio::test]
async fn test_mrr_hybrid_query_embedded_batched_and_output_schema() {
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
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["dog", "cat", "bird"])),
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                    vec![
                        Some(vec![Some(1.0), Some(0.0)]),
                        Some(vec![Some(0.0), Some(1.0)]),
                        Some(vec![Some(0.5), Some(0.5)]),
                    ],
                    2,
                ),
            ),
        ],
    )
    .unwrap();
    let table = conn
        .create_table("hybrid_mrr", batch)
        .execute()
        .await
        .unwrap();
    table
        .create_index(&["text"], Index::FTS(Default::default()))
        .execute()
        .await
        .unwrap();

    for return_score in [ReturnScore::Relevance, ReturnScore::All] {
        let reranker = Arc::new(MRRReranker::default().with_return_score(return_score));
        let query = table
            .query()
            .nearest_to(&[1.0_f32, 0.0])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("dog".to_string()))
            .rerank(reranker)
            .limit(2);
        let expected_schema = query.output_schema().await.unwrap();
        let stream = query.execute().await.unwrap();
        let exec_schema = stream.schema();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let result = concat_batches(&exec_schema, &batches).unwrap();
        assert_eq!(result.schema().fields(), expected_schema.fields());
        assert_eq!(result.num_rows(), 2);

        if return_score == ReturnScore::Relevance {
            assert!(result.schema().column_with_name(DIST_COL).is_none());
            assert!(result.schema().column_with_name(SCORE_COL).is_none());
        } else {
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
            let orig_fts_score = orig_fts[SCORE_COL].as_primitive::<Float32Type>().value(0);
            let orig_vec_stream = table
                .query()
                .nearest_to(&[1.0_f32, 0.0])
                .unwrap()
                .limit(2)
                .execute()
                .await
                .unwrap();
            let orig_vec_schema = orig_vec_stream.schema();
            let orig_vec = concat_batches(
                &orig_vec_schema,
                &orig_vec_stream.try_collect::<Vec<_>>().await.unwrap(),
            )
            .unwrap();
            let mut orig_dists = HashMap::new();
            for i in 0..orig_vec.num_rows() {
                orig_dists.insert(
                    orig_vec["id"].as_primitive::<Int32Type>().value(i),
                    orig_vec[DIST_COL].as_primitive::<Float32Type>().value(i),
                );
            }
            let ids = result["id"].as_primitive::<Int32Type>();
            let dists = result[DIST_COL].as_primitive::<Float32Type>();
            let fts_scores = result[SCORE_COL].as_primitive::<Float32Type>();
            assert_eq!(ids.value(0), 1);
            assert_eq!(dists.value(0), orig_dists[&1]);
            assert_eq!(fts_scores.value(0), orig_fts_score);
            assert_eq!(dists.value(1), orig_dists[&ids.value(1)]);
        }
    }

    // Limit + offset pagination.
    let page_stream = table
        .query()
        .nearest_to(&[1.0_f32, 0.0])
        .unwrap()
        .full_text_search(FullTextSearchQuery::new("dog".to_string()))
        .rerank(Arc::new(MRRReranker::default()))
        .limit(1)
        .offset(1)
        .execute()
        .await
        .unwrap();
    let page_schema = page_stream.schema();
    let page = concat_batches(
        &page_schema,
        &page_stream.try_collect::<Vec<_>>().await.unwrap(),
    )
    .unwrap();
    assert_eq!(page.num_rows(), 1);
    assert_eq!(page["id"].as_primitive::<Int32Type>().value(0), 3);

    // Batched add_query_vector hybrid query restores distances per (id, query_index)
    // and leaves `_distance` NULL for FTS-only rows excluded from a vector leg's limit.
    let expected_batched = {
        let stream = table
            .query()
            .nearest_to(&[1.0_f32, 0.0])
            .unwrap()
            .add_query_vector(&[0.0_f32, 1.0])
            .unwrap()
            .limit(2)
            .execute()
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let mut map = HashMap::new();
        for b in batches {
            let ids = b["id"].as_primitive::<Int32Type>();
            let qi = b["query_index"].as_primitive::<Int32Type>();
            let dists = b[DIST_COL].as_primitive::<Float32Type>();
            for i in 0..b.num_rows() {
                map.insert((ids.value(i), qi.value(i)), dists.value(i));
            }
        }
        map
    };
    let batched_query = table
        .query()
        .nearest_to(&[1.0_f32, 0.0])
        .unwrap()
        .add_query_vector(&[0.0_f32, 1.0])
        .unwrap()
        .full_text_search(FullTextSearchQuery::new("dog".to_string()))
        .rerank(Arc::new(
            MRRReranker::default().with_return_score(ReturnScore::All),
        ))
        .limit(2);
    let batched_output_schema = batched_query.output_schema().await.unwrap();
    let batched_stream = batched_query.execute().await.unwrap();
    let batched_schema = batched_stream.schema();
    let batched = concat_batches(
        &batched_schema,
        &batched_stream.try_collect::<Vec<_>>().await.unwrap(),
    )
    .unwrap();
    assert_eq!(batched.schema().fields(), batched_output_schema.fields());
    let ids = batched["id"].as_primitive::<Int32Type>();
    let qi = batched["query_index"].as_primitive::<Int32Type>();
    let dists = batched[DIST_COL].as_primitive::<Float32Type>();
    let mut saw_fts_only_null = false;
    for i in 0..batched.num_rows() {
        let key = (ids.value(i), qi.value(i));
        assert_eq!(
            dists.is_valid(i).then(|| dists.value(i)),
            expected_batched.get(&key).copied()
        );
        if key == (1, 1) {
            assert!(dists.is_null(i));
            saw_fts_only_null = true;
        }
    }
    assert!(
        saw_fts_only_null,
        "expected FTS-only row (id=1, query_index=1) with NULL _distance"
    );
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn test_mrr_hybrid_query_enterprise_mock() {
    let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = bodies.clone();
    let table = crate::Table::new_with_handler("my_table", move |request| {
        let bytes = request
            .body()
            .expect("request body")
            .as_bytes()
            .expect("in-memory body");
        let body: serde_json::Value = serde_json::from_slice(bytes).expect("valid json");
        let is_fts = body.get("full_text_query").is_some_and(|v| !v.is_null());
        recorded.lock().unwrap().push(body);
        let batch = if is_fts {
            RecordBatch::try_from_iter([
                (ROW_ID, Arc::new(UInt64Array::from(vec![2, 1])) as ArrayRef),
                ("text", Arc::new(StringArray::from(vec!["b", "a"]))),
                (SCORE_COL, Arc::new(Float32Array::from(vec![4.5, 1.5]))),
            ])
            .unwrap()
        } else {
            RecordBatch::try_from_iter([
                (ROW_ID, Arc::new(UInt64Array::from(vec![1, 2])) as ArrayRef),
                ("text", Arc::new(StringArray::from(vec!["a", "b"]))),
                (DIST_COL, Arc::new(Float32Array::from(vec![0.2, 0.8]))),
            ])
            .unwrap()
        };
        let ipc = crate::ipc::batches_to_ipc_file(&[batch]).unwrap();
        http::Response::builder().status(200).body(ipc).unwrap()
    });

    // MRRReranker must not widen legs to the 50-row default rank window.
    let all_reranker = Arc::new(MRRReranker::default().with_return_score(ReturnScore::All));
    let query = table
        .query()
        .full_text_search(FullTextSearchQuery::new("a".to_string()))
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .rerank(all_reranker)
        .limit(2)
        .offset(0);
    let expected_schema = query.output_schema().await.unwrap();
    bodies.lock().unwrap().clear();

    let stream = query.execute().await.unwrap();
    let exec_schema = stream.schema();
    let result =
        concat_batches(&exec_schema, &stream.try_collect::<Vec<_>>().await.unwrap()).unwrap();
    assert_eq!(result.schema().fields(), expected_schema.fields());
    {
        let recorded = bodies.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        for body in recorded.iter() {
            assert_eq!(body["k"], serde_json::json!(2), "{body}");
        }
    }
    let dists = result[DIST_COL].as_primitive::<Float32Type>();
    let scores = result[SCORE_COL].as_primitive::<Float32Type>();
    assert_eq!(dists.values().as_ref(), &[0.2, 0.8]);
    assert_eq!(scores.values().as_ref(), &[1.5, 4.5]);

    let rel_stream = table
        .query()
        .full_text_search(FullTextSearchQuery::new("a".to_string()))
        .nearest_to(&[0.0_f32, 0.0])
        .unwrap()
        .rerank(Arc::new(MRRReranker::default()))
        .limit(1)
        .offset(1)
        .execute()
        .await
        .unwrap();
    let rel_schema = rel_stream.schema();
    let rel = concat_batches(
        &rel_schema,
        &rel_stream.try_collect::<Vec<_>>().await.unwrap(),
    )
    .unwrap();
    assert!(rel.schema().column_with_name(DIST_COL).is_none());
    assert!(rel.schema().column_with_name(SCORE_COL).is_none());
    let recorded = bodies.lock().unwrap();
    assert_eq!(recorded.len(), 4);
    for body in &recorded[2..] {
        assert_eq!(body["k"], serde_json::json!(2), "{body}");
    }
}

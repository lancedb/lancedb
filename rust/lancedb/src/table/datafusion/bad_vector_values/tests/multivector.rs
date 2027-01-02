// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Tests for multivector columns: lists of fixed-size float vectors.

use arrow_buffer::OffsetBuffer;

use super::*;

#[test]
fn test_is_multivector_field() {
    let vector = |value_type| {
        Arc::new(Field::new(
            "item",
            DataType::FixedSizeList(Arc::new(Field::new("item", value_type, true)), 4),
            true,
        ))
    };
    for multivector in [
        DataType::List(vector(DataType::Float32)),
        DataType::LargeList(vector(DataType::Float16)),
    ] {
        let field = Field::new("v", multivector, true);
        assert!(is_vector_or_multivector_field(&field));
        // Keep bad_vector_dimensions isolated to single fixed-size vectors.
        assert!(!is_vector_field(&field));
    }
    for not_vector in [
        DataType::List(vector(DataType::Int32)),
        DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
    ] {
        let field = Field::new("v", not_vector, true);
        assert!(!is_vector_or_multivector_field(&field));
        assert!(!is_vector_field(&field));
    }
}

fn make_multivectors<O: OffsetSizeTrait>(
    vectors: FixedSizeListArray,
    offsets: Vec<O>,
    nulls: Option<NullBuffer>,
) -> GenericListArray<O> {
    let field = Arc::new(Field::new("item", vectors.data_type().clone(), true));
    GenericListArray::try_new(
        field,
        OffsetBuffer::new(offsets.into()),
        Arc::new(vectors),
        nulls,
    )
    .unwrap()
}

fn check_multivectors<O: OffsetSizeTrait>(offset: impl Fn(usize) -> O) {
    let offsets = |ends: &[usize]| ends.iter().map(|&end| offset(end)).collect::<Vec<_>>();
    // Rows: [[1, 2]], [[NaN, 4]], [[5, 6]], [[null, 8]], []
    let vectors = make_fsl(
        2,
        Float32Array::from(vec![
            Some(1.0),
            Some(2.0),
            Some(f32::NAN),
            Some(4.0),
            Some(5.0),
            Some(6.0),
            None,
            Some(8.0),
        ]),
        None,
    );
    let rows = offsets(&[0, 1, 2, 3, 4, 4]);
    let check = |nulls: Option<Vec<bool>>| {
        check_no_nans(&make_multivectors(
            vectors.clone(),
            rows.clone(),
            nulls.map(Into::into),
        ))
    };
    assert_bad_vector(check(None));
    // Garbage under null rows is skipped; empty rows are valid.
    check(Some(vec![true, false, true, false, true])).unwrap();
    assert_bad_vector(check(Some(vec![true, true, true, false, true])));
    assert_bad_vector(check(Some(vec![true, false, true, true, true])));

    // Only the sliced rows are checked.
    let list = make_multivectors(vectors.clone(), rows.clone(), None);
    check_no_nans(&list.slice(2, 1)).unwrap();
    check_no_nans(&list.slice(4, 1)).unwrap();
    assert_bad_vector(check_no_nans(&list.slice(1, 2)));

    // A null vector inside a valid or null row is allowed, even with bad values
    // in its underlying child buffer.
    let with_null_vector = make_fsl(
        2,
        Float32Array::from(vec![Some(1.0), Some(2.0), Some(f32::NAN), None]),
        Some(vec![true, false].into()),
    );
    let rows = offsets(&[0, 2]);
    check_no_nans(&make_multivectors(
        with_null_vector.clone(),
        rows.clone(),
        None,
    ))
    .unwrap();
    check_no_nans(&make_multivectors(
        with_null_vector,
        rows,
        Some(vec![false].into()),
    ))
    .unwrap();
}

#[test]
fn test_multivectors() {
    check_multivectors::<i32>(|end| end as i32);
    check_multivectors::<i64>(|end| end as i64);
}

fn input_plan(batch: RecordBatch) -> Arc<dyn ExecutionPlan> {
    Arc::new(ScannableExec::new(Box::new(batch), None))
}

async fn run_multivector_handling<O: OffsetSizeTrait>(offset: impl Fn(usize) -> O) {
    use arrow_schema::Schema;

    let ctx = Arc::new(TaskContext::default());
    let offsets = |ends: &[usize]| ends.iter().map(|&end| offset(end)).collect::<Vec<_>>();

    // Row 0: [[1, 2]] (valid)
    // Row 1: [[NaN, 4]] (bad float)
    // Row 2: [null] (null inner vector with masked bad backing values, valid)
    // Row 3: [[5, null]] (null float component)
    // Row 4: [] (empty, valid)
    // Row 5: null (outer null, valid)
    // Row 6: [[NaN, 8], null] (mixed bad vector and null inner vector)
    let vectors = make_fsl(
        2,
        Float32Array::from(vec![
            Some(1.0),
            Some(2.0),
            Some(f32::NAN),
            Some(4.0),
            Some(f32::NAN),
            None,
            Some(5.0),
            None,
            Some(f32::NAN),
            None,
            Some(f32::NAN),
            Some(8.0),
            Some(99.0),
            None,
        ]),
        Some(vec![true, true, false, true, true, true, false].into()),
    );
    let rows = make_multivectors(
        vectors,
        offsets(&[0, 1, 2, 3, 4, 4, 5, 7]),
        Some(vec![true, true, true, true, true, false, true].into()),
    );
    let mv_field = Arc::new(Field::new("mv", rows.data_type().clone(), true));
    let schema = Arc::new(Schema::new(vec![
        Arc::new(Field::new("id", DataType::Int32, false)),
        mv_field.clone(),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5, 6])),
            Arc::new(rows),
        ],
    )
    .unwrap();

    // Error
    let plan =
        handle_bad_vector_values(input_plan(batch.clone()), BadVectorValueHandling::Error).unwrap();
    assert!(collect(plan, ctx.clone()).await.is_err());

    // Drop: keeps rows 0, 2, 4, 5
    let plan =
        handle_bad_vector_values(input_plan(batch.clone()), BadVectorValueHandling::Drop).unwrap();
    let out = collect(plan, ctx.clone()).await.unwrap();
    let ids = out[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(ids.values(), &[0, 2, 4, 5]);

    // Null: marks rows 1, 3, 6 null; keeps 0, 2, 4 valid and 5 null
    let plan =
        handle_bad_vector_values(input_plan(batch.clone()), BadVectorValueHandling::Null).unwrap();
    let out = collect(plan, ctx.clone()).await.unwrap();
    let mv = out[0].column(1).as_list::<O>();
    assert!(mv.is_valid(0));
    assert!(mv.is_null(1));
    assert!(mv.is_valid(2));
    assert!(mv.is_null(3));
    assert!(mv.is_valid(4));
    assert!(mv.is_null(5));
    assert!(mv.is_null(6));

    // Fill(-1.0): repairs NaN and null components in non-null vectors while
    // keeping outer null, empty row, and null inner vectors null.
    let plan = handle_bad_vector_values(
        input_plan(batch.clone()),
        BadVectorValueHandling::Fill(-1.0),
    )
    .unwrap();
    let out = collect(plan, ctx.clone()).await.unwrap();
    let mv = out[0].column(1).as_list::<O>();
    assert!(mv.is_valid(0));
    assert!(mv.is_valid(1));
    assert!(mv.is_valid(2));
    assert!(mv.is_valid(3));
    assert!(mv.is_valid(4));
    assert!(mv.is_null(5));
    assert!(mv.is_valid(6));
    let inner = mv.values().as_fixed_size_list();
    assert!(inner.is_valid(0));
    assert!(inner.is_valid(1));
    assert!(inner.is_null(2));
    assert!(inner.is_valid(3));
    assert!(inner.is_valid(5));
    assert!(inner.is_null(6));
    let vals = inner
        .values()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    assert_eq!(&vals.values()[0..4], &[1.0, 2.0, -1.0, 4.0]);
    assert_eq!(&vals.values()[6..8], &[5.0, -1.0]);
    assert_eq!(&vals.values()[10..12], &[-1.0, 8.0]);

    // Sliced list covering only null inner vector row 2 should succeed under Error.
    let null_inner_slice = batch.slice(2, 1);
    let plan =
        handle_bad_vector_values(input_plan(null_inner_slice), BadVectorValueHandling::Error)
            .unwrap();
    let out = collect(plan, ctx.clone()).await.unwrap();
    assert_eq!(out[0].num_rows(), 1);

    // Sliced list covering only empty row 4 and outer null row 5 should succeed under Error.
    let sliced = batch.slice(4, 2);
    let plan = handle_bad_vector_values(input_plan(sliced), BadVectorValueHandling::Error).unwrap();
    let out = collect(plan, ctx.clone()).await.unwrap();
    assert_eq!(out[0].num_rows(), 2);

    // Null on non-nullable multivector column returns InvalidArgumentError
    let non_null_schema = Arc::new(Schema::new(vec![Arc::new(Field::new(
        "mv",
        mv_field.data_type().clone(),
        false,
    ))]));
    let bad_vectors = make_fsl(2, Float32Array::from(vec![f32::NAN, 1.0]), None);
    let bad_rows = make_multivectors(bad_vectors, offsets(&[0, 1]), None);
    let non_null_batch = RecordBatch::try_new(non_null_schema, vec![Arc::new(bad_rows)]).unwrap();
    let plan =
        handle_bad_vector_values(input_plan(non_null_batch), BadVectorValueHandling::Null).unwrap();
    assert!(collect(plan, ctx).await.is_err());
}

#[tokio::test]
async fn test_handle_bad_multivector_values_list_and_large_list() {
    run_multivector_handling::<i32>(|end| end as i32).await;
    run_multivector_handling::<i64>(|end| end as i64).await;
}

#[tokio::test]
async fn test_fill_bad_multivector_values_f16_and_f64() {
    use arrow_schema::Schema;

    let ctx = Arc::new(TaskContext::default());
    let f16_vec = FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::Float16, true)),
        2,
        Arc::new(Float16Array::from(vec![
            Some(f16::NAN),
            Some(f16::from_f32(2.0)),
            None,
            Some(f16::from_f32(4.0)),
        ])),
        Some(vec![true, false].into()),
    )
    .unwrap();
    let f64_vec = FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::Float64, true)),
        2,
        Arc::new(Float64Array::from(vec![
            Some(1.0),
            None,
            Some(f64::NAN),
            Some(3.0),
        ])),
        None,
    )
    .unwrap();
    let f16_mv = make_multivectors(f16_vec, vec![0i32, 2], None);
    let f64_mv = make_multivectors(f64_vec, vec![0i64, 2], None);
    let schema = Arc::new(Schema::new(vec![
        Arc::new(Field::new("v16", f16_mv.data_type().clone(), true)),
        Arc::new(Field::new("v64", f64_mv.data_type().clone(), true)),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(f16_mv), Arc::new(f64_mv)]).unwrap();
    let plan =
        handle_bad_vector_values(input_plan(batch), BadVectorValueHandling::Fill(-2.0)).unwrap();
    let out = collect(plan, ctx).await.unwrap();

    let out16_fsl = out[0]
        .column(0)
        .as_list::<i32>()
        .values()
        .as_fixed_size_list();
    assert!(out16_fsl.is_valid(0));
    assert!(out16_fsl.is_null(1));
    let out16 = out16_fsl
        .values()
        .as_any()
        .downcast_ref::<Float16Array>()
        .unwrap();
    assert_eq!(
        &out16.values()[0..2],
        &[f16::from_f32(-2.0), f16::from_f32(2.0)]
    );
    let out64 = out[0]
        .column(1)
        .as_list::<i64>()
        .values()
        .as_fixed_size_list()
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(out64.values(), &[1.0, -2.0, -2.0, 3.0]);
}

#[tokio::test]
async fn test_handle_bad_multivector_values_scannable_rejects_nan() {
    use arrow_schema::Schema;
    use futures::TryStreamExt;

    let vectors = make_fsl(2, Float32Array::from(vec![f32::NAN, 1.0]), None);
    let mv = make_multivectors(vectors, vec![0i32, 1], None);
    let schema = Arc::new(Schema::new(vec![Arc::new(Field::new(
        "mv",
        mv.data_type().clone(),
        true,
    ))]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(mv)]).unwrap();
    let mut wrapped =
        handle_bad_vector_values_scannable(Box::new(batch), BadVectorValueHandling::Error);
    let err = wrapped
        .scan_as_stream()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("NaN or null"));
}

#[tokio::test]
async fn test_add_multivector_null_uses_table_schema_nullability() {
    use crate::query::ExecutableQuery;
    use arrow_schema::Schema;
    use futures::TryStreamExt;

    let db = crate::connect("memory://").execute().await.unwrap();
    let bad_vectors = make_fsl(2, Float32Array::from(vec![f32::NAN, 1.0, 2.0, 3.0]), None);
    let bad_mv = Arc::new(make_multivectors(bad_vectors, vec![0i32, 1, 2], None));
    let mv_type = bad_mv.data_type().clone();

    // 1. Nullable table column + non-nullable input batch replaces bad row with null.
    let nullable_schema = Arc::new(Schema::new(vec![Field::new("mv", mv_type.clone(), true)]));
    let nullable_table = db
        .create_empty_table("nullable_mv", nullable_schema)
        .execute()
        .await
        .unwrap();
    let non_nullable_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("mv", mv_type.clone(), false)])),
        vec![bad_mv.clone()],
    )
    .unwrap();
    nullable_table
        .add(non_nullable_batch)
        .on_bad_vector_values(BadVectorValueHandling::Null)
        .execute()
        .await
        .expect("nullable multivector column should accept Null replacement");
    let out: Vec<RecordBatch> = nullable_table
        .query()
        .execute()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let nulls: usize = out
        .iter()
        .map(|b| b.column_by_name("mv").unwrap().null_count())
        .sum();
    assert_eq!(nulls, 1);
    assert_eq!(nullable_table.count_rows(None).await.unwrap(), 2);

    // 2. Non-nullable table column + nullable input batch rejects Null replacement.
    let non_nullable_schema = Arc::new(Schema::new(vec![Field::new("mv", mv_type.clone(), false)]));
    let non_nullable_table = db
        .create_empty_table("non_nullable_mv", non_nullable_schema)
        .execute()
        .await
        .unwrap();
    let nullable_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("mv", mv_type, true)])),
        vec![bad_mv],
    )
    .unwrap();
    let err = non_nullable_table
        .add(nullable_batch)
        .on_bad_vector_values(BadVectorValueHandling::Null)
        .execute()
        .await
        .expect_err("non-nullable multivector column must reject Null replacement");
    assert!(
        err.to_string().contains("non-nullable"),
        "expected non-nullable error, got: {err}"
    );
}

#[tokio::test]
async fn test_fill_bad_multivectors_zero_width_null_inner_vector() {
    use arrow_schema::Schema;

    let ctx = Arc::new(TaskContext::default());
    let vectors = FixedSizeListArray::try_new_with_length(
        Arc::new(Field::new("item", DataType::Float32, true)),
        0,
        Arc::new(Float32Array::from(Vec::<f32>::new())),
        Some(NullBuffer::from(vec![false])),
        1,
    )
    .unwrap();
    let mv = make_multivectors(vectors, vec![0i32, 1], None);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "mv",
        mv.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(mv)]).unwrap();
    for handling in [
        BadVectorValueHandling::Error,
        BadVectorValueHandling::Fill(0.0),
    ] {
        let plan = handle_bad_vector_values(input_plan(batch.clone()), handling).unwrap();
        let out = collect(plan, ctx.clone()).await.unwrap();
        let out_mv = out[0].column(0).as_list::<i32>();
        assert_eq!(out_mv.len(), 1);
        assert_eq!(out_mv.offsets().as_ref(), &[0, 1]);
        let inner = out_mv.values().as_fixed_size_list();
        assert_eq!(inner.len(), 1);
        assert_eq!(inner.value_length(), 0);
        assert!(inner.is_null(0));
    }
}

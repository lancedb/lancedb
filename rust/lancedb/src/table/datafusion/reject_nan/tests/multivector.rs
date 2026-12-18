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
        assert!(is_vector_field(&Field::new("v", multivector, true)));
    }
    for not_vector in [
        DataType::List(vector(DataType::Int32)),
        DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
    ] {
        assert!(!is_vector_field(&Field::new("v", not_vector, true)));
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

    // A null vector inside a valid row is bad, but not inside a null row.
    let with_null_vector = make_fsl(
        2,
        Float32Array::from(vec![1.0, 2.0, 3.0, 4.0]),
        Some(vec![true, false].into()),
    );
    let rows = offsets(&[0, 2]);
    assert_bad_vector(check_no_nans(&make_multivectors(
        with_null_vector.clone(),
        rows.clone(),
        None,
    )));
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

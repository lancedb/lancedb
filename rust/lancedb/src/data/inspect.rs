// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;

use arrow::compute::kernels::{aggregate::bool_and, length::length};
use arrow_array::{
    Array, GenericListArray, OffsetSizeTrait, PrimitiveArray, RecordBatchReader,
    cast::AsArray,
    types::{ArrowPrimitiveType, Int32Type, Int64Type},
};
use arrow_ord::cmp::eq;
use arrow_schema::DataType;
use num_traits::{ToPrimitive, Zero};

use crate::error::{Error, Result};

pub(crate) fn infer_dimension<T: ArrowPrimitiveType>(
    list_arr: &GenericListArray<T::Native>,
) -> Result<Option<T::Native>>
where
    T::Native: OffsetSizeTrait + ToPrimitive,
{
    let len_arr = length(list_arr)?;
    if len_arr.is_empty() {
        return Ok(Some(Zero::zero()));
    }

    let prim = len_arr.as_primitive::<T>();
    let Some(first_valid) = (0..prim.len()).find(|&i| prim.is_valid(i)) else {
        return Ok(None);
    };
    let dim = prim.value(first_valid);
    let datum = PrimitiveArray::<T>::new_scalar(dim);
    if bool_and(&eq(prim, &datum)?) != Some(true) {
        Ok(None)
    } else {
        Ok(Some(dim))
    }
}

/// Infer the vector columns from a dataset.
///
/// Parameters
/// ----------
/// - reader: RecordBatchReader
/// - strict: if set true, only `fixed_size_list<float>` is considered as vector column. If set to false,
///   a `list<float>` column with same length is also considered as vector column.
///   Such a `list<float>` column is returned only if at least one non-null row provides its length.
pub fn infer_vector_columns(
    reader: impl RecordBatchReader + Send,
    strict: bool,
) -> Result<Vec<String>> {
    let mut columns = vec![];

    let mut columns_to_infer: HashMap<String, Option<i64>> = HashMap::new();
    for field in reader.schema().fields() {
        match field.data_type() {
            DataType::FixedSizeList(sub_field, _) if sub_field.data_type().is_floating() => {
                columns.push(field.name().clone());
            }
            DataType::List(sub_field) if sub_field.data_type().is_floating() && !strict => {
                columns_to_infer.insert(field.name().clone(), None);
            }
            DataType::LargeList(sub_field) if sub_field.data_type().is_floating() && !strict => {
                columns_to_infer.insert(field.name().clone(), None);
            }
            _ => {}
        }
    }
    for batch in reader {
        let batch = batch?;
        let col_names = columns_to_infer.keys().cloned().collect::<Vec<_>>();
        for col_name in col_names {
            let col = batch.column_by_name(&col_name).ok_or(Error::Schema {
                message: format!("Column {} not found", col_name),
            })?;
            if let Some(dim) = match *col.data_type() {
                DataType::List(_) => {
                    if col.null_count() == col.len() {
                        continue;
                    }
                    infer_dimension::<Int32Type>(col.as_list::<i32>())?.map(|d| d as i64)
                }
                DataType::LargeList(_) => {
                    if col.null_count() == col.len() {
                        continue;
                    }
                    infer_dimension::<Int64Type>(col.as_list::<i64>())?
                }
                _ => {
                    return Err(Error::Schema {
                        message: format!("Column {} is not a list", col_name),
                    });
                }
            } {
                if let Some(Some(prev_dim)) = columns_to_infer.get(&col_name) {
                    if prev_dim != &dim {
                        columns_to_infer.remove(&col_name);
                    }
                } else {
                    columns_to_infer.insert(col_name, Some(dim));
                }
            } else {
                columns_to_infer.remove(&col_name);
            }
        }
    }
    columns.extend(
        columns_to_infer
            .into_iter()
            .filter_map(|(name, dim)| dim.map(|_| name)),
    );
    Ok(columns)
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_array::{
        FixedSizeListArray, Float32Array, LargeListArray, ListArray, RecordBatch,
        RecordBatchIterator, StringArray,
        types::{Float32Type, Float64Type},
    };
    use arrow_schema::{DataType, Field, Schema};
    use std::{sync::Arc, vec};

    #[test]
    fn test_infer_vector_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("f", DataType::Float32, false),
            Field::new("s", DataType::Utf8, false),
            Field::new(
                "l1",
                DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
                false,
            ),
            Field::new(
                "l2",
                DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
                false,
            ),
            Field::new(
                "fl",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 32),
                true,
            ),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
                    (0..3).map(|_| Some(vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)])),
                )),
                // Var-length list
                Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
                    Some(vec![Some(1.0_f64)]),
                    Some(vec![Some(2.0_f64), Some(3.0_f64)]),
                    Some(vec![Some(4.0_f64), Some(5.0_f64), Some(6.0_f64)]),
                ])),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        vec![
                            Some(vec![Some(1.0); 32]),
                            Some(vec![Some(2.0); 32]),
                            Some(vec![Some(3.0); 32]),
                        ],
                        32,
                    ),
                ),
            ],
        )
        .unwrap();
        let reader =
            RecordBatchIterator::new(vec![batch.clone()].into_iter().map(Ok), schema.clone());

        let cols = infer_vector_columns(reader, false).unwrap();
        assert_eq!(cols, vec!["fl", "l1"]);

        let reader = RecordBatchIterator::new(vec![batch].into_iter().map(Ok), schema);
        let cols = infer_vector_columns(reader, true).unwrap();
        assert_eq!(cols, vec!["fl"]);
    }

    fn list_batch(dim: usize) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "vector",
            Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
                (0..1).map(|_| Some(vec![Some(1.0); dim])),
            )) as Arc<dyn Array>,
        )])
        .unwrap()
    }

    #[test]
    fn test_infer_vector_columns_zero_row_reader() {
        let schema = list_batch(4).schema();
        let reader = RecordBatchIterator::new(
            std::iter::empty::<std::result::Result<RecordBatch, arrow_schema::ArrowError>>(),
            schema,
        );

        let cols = infer_vector_columns(reader, false).unwrap();
        assert!(cols.is_empty());
    }

    #[test]
    fn test_infer_large_vector_columns_zero_row_reader() {
        let batch = RecordBatch::try_from_iter([(
            "vector",
            Arc::new(LargeListArray::from_iter_primitive::<Float32Type, _, _>([
                Some(vec![Some(1.0); 4]),
            ])) as Arc<dyn Array>,
        )])
        .unwrap();
        let reader = RecordBatchIterator::new(
            std::iter::empty::<std::result::Result<RecordBatch, arrow_schema::ArrowError>>(),
            batch.schema(),
        );

        let cols = infer_vector_columns(reader, false).unwrap();
        assert!(cols.is_empty());
    }

    #[test]
    fn test_infer_vector_columns_only_all_null_batches() {
        let all_null = RecordBatch::try_from_iter([(
            "vector",
            Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
                None::<Vec<Option<f32>>>,
                None,
            ])) as Arc<dyn Array>,
        )])
        .unwrap();
        let reader = RecordBatchIterator::new(
            vec![Ok(all_null.clone()), Ok(all_null.clone())],
            all_null.schema(),
        );

        let cols = infer_vector_columns(reader, false).unwrap();
        assert!(cols.is_empty());
    }

    #[test]
    fn test_infer_vector_columns_ignores_empty_batches() {
        let dim4 = list_batch(4);
        let dim3 = list_batch(3);
        let empty = RecordBatch::new_empty(dim4.schema());

        for batches in [
            vec![empty.clone(), dim4.clone()],
            vec![dim4.clone(), empty.clone()],
        ] {
            let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), dim4.schema());
            let mut cols = infer_vector_columns(reader, false).unwrap();
            cols.sort();
            assert_eq!(cols, vec!["vector"]);
        }

        let reader = RecordBatchIterator::new(
            vec![empty, dim4.clone(), dim3].into_iter().map(Ok),
            dim4.schema(),
        );
        let mut cols = infer_vector_columns(reader, false).unwrap();
        cols.sort();
        assert!(cols.is_empty());
    }

    #[test]
    fn test_infer_large_vector_columns_ignores_empty_batch() {
        let full = RecordBatch::try_from_iter([(
            "vector",
            Arc::new(LargeListArray::from_iter_primitive::<Float32Type, _, _>(
                (0..1).map(|_| Some(vec![Some(1.0); 4])),
            )) as Arc<dyn Array>,
        )])
        .unwrap();
        let empty = RecordBatch::new_empty(full.schema());
        let reader =
            RecordBatchIterator::new(vec![empty, full.clone()].into_iter().map(Ok), full.schema());

        let mut cols = infer_vector_columns(reader, false).unwrap();
        cols.sort();
        assert_eq!(cols, vec!["vector"]);
    }

    #[test]
    fn test_infer_vector_columns_ignores_all_null_batch() {
        let all_null = RecordBatch::try_from_iter([(
            "vector",
            Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
                None::<Vec<Option<f32>>>,
                None,
            ])) as Arc<dyn Array>,
        )])
        .unwrap();
        let full = list_batch(4);
        let reader = RecordBatchIterator::new(
            vec![all_null, full.clone()].into_iter().map(Ok),
            full.schema(),
        );

        let mut cols = infer_vector_columns(reader, false).unwrap();
        cols.sort();
        assert_eq!(cols, vec!["vector"]);
    }

    #[test]
    fn test_infer_vector_columns_empty_batch_missing_column_errors() {
        let vector = list_batch(4);
        let empty_other = RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Float32,
            true,
        )])));
        let reader = RecordBatchIterator::new(vec![Ok(empty_other)].into_iter(), vector.schema());

        let err = infer_vector_columns(reader, false).unwrap_err();
        assert!(err.to_string().contains("Column vector not found"));
    }

    #[test]
    fn test_infer_dimension_skips_leading_nulls() {
        use arrow_buffer::{NullBuffer, OffsetBuffer};

        // Leading null followed by uniform vectors (List and LargeList).
        let list = ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
            None,
            Some(vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)]),
            None,
            Some(vec![Some(5.0), Some(6.0), Some(7.0), Some(8.0)]),
        ]);
        assert_eq!(infer_dimension::<Int32Type>(&list).unwrap(), Some(4));

        let large_list = LargeListArray::from_iter_primitive::<Float32Type, _, _>(vec![
            None,
            Some(vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)]),
            None,
            Some(vec![Some(5.0), Some(6.0), Some(7.0), Some(8.0)]),
        ]);
        assert_eq!(infer_dimension::<Int64Type>(&large_list).unwrap(), Some(4));

        // Leading null with non-empty masked backing slice (offsets [0, 2, 6]).
        let masked_leading_null = ListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            OffsetBuffer::from_lengths([2, 4]),
            Arc::new(Float32Array::from(vec![0.0; 6])),
            Some(NullBuffer::from(vec![false, true])),
        );
        assert_eq!(
            infer_dimension::<Int32Type>(&masked_leading_null).unwrap(),
            Some(4)
        );

        // Leading null followed by mismatched vector lengths still returns None.
        let mismatched = ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
            None,
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(4.0), Some(5.0)]),
        ]);
        assert_eq!(infer_dimension::<Int32Type>(&mismatched).unwrap(), None);

        // All-null list returns None.
        let all_null = ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
            None::<Vec<Option<f32>>>,
            None,
        ]);
        assert_eq!(infer_dimension::<Int32Type>(&all_null).unwrap(), None);

        // End-to-end infer_vector_columns on batches with leading nulls.
        let batch = RecordBatch::try_from_iter([
            ("list_vec", Arc::new(list) as Arc<dyn Array>),
            ("large_vec", Arc::new(large_list) as Arc<dyn Array>),
        ])
        .unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
        let mut cols = infer_vector_columns(reader, false).unwrap();
        cols.sort();
        assert_eq!(cols, vec!["large_vec", "list_vec"]);
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Apply Blob v2 struct validity before DataFusion extracts descriptor fields.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, RecordBatch, StructArray,
    cast::AsArray, make_array,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, FieldRef, Schema};
use datafusion_common::{
    Result,
    tree_node::{TreeNode, TreeNodeRecursion},
};
use datafusion_expr::{ColumnarValue, Expr};
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::{PhysicalExpr, expressions::Column};
use datafusion_physical_plan::{ExecutionPlan, projection::ProjectionExec};
use lance_arrow::FieldExt;
use lance_core::datatypes::BlobV2Layout;

pub(super) fn is_descriptor(field: &Field) -> bool {
    field.is_blob()
        && matches!(field.data_type(), DataType::Struct(fields)
            if BlobV2Layout::classify(fields) == Some(BlobV2Layout::Descriptor))
}

pub(super) fn has_descriptor(field: &Field) -> bool {
    if is_descriptor(field) {
        return true;
    }
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().any(|field| has_descriptor(field)),
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            has_descriptor(item)
        }
        _ => false,
    }
}

/// Resolve static struct accesses without confusing a scalar sibling with the
/// entire root column. Track descriptor ancestors too: `blob.size` is scalar,
/// but still requires the descriptor validity mask before evaluation.
fn referenced_field<'a>(expr: &Expr, schema: &'a Schema) -> Option<(&'a Field, bool)> {
    match expr {
        Expr::Column(column) => Some((schema.field_with_name(&column.name).ok()?, false)),
        Expr::ScalarFunction(call)
            if call.func.inner().downcast_ref::<GetFieldFunc>().is_some() =>
        {
            let (base, path) = call.args.split_first()?;
            let (mut field, mut within_descriptor) = referenced_field(base, schema)?;
            for name in path {
                let Expr::Literal(name, _) = name else {
                    return None;
                };
                within_descriptor |= is_descriptor(field);
                let DataType::Struct(fields) = field.data_type() else {
                    return None;
                };
                field = fields.find(name.try_as_str().flatten()?)?.1;
            }
            Some((field, within_descriptor))
        }
        _ => None,
    }
}

pub(super) fn references_descriptor(expr: &Expr, schema: &Schema) -> Result<bool> {
    let mut found = false;
    expr.apply(|expr| {
        if let Some((field, within_descriptor)) = referenced_field(expr, schema) {
            if within_descriptor || has_descriptor(field) {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            // The complete path is safe. Do not revisit its root as a whole
            // struct, which could contain an unrelated blob sibling.
            return Ok(TreeNodeRecursion::Jump);
        }
        // Unknown/computed paths conservatively visit their arguments.
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

fn nullable_descriptor_fields(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(fields) if is_descriptor(field) => DataType::Struct(
            fields
                .iter()
                .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
                .collect(),
        ),
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(nullable_descriptor_fields).collect())
        }
        DataType::List(item) => DataType::List(nullable_descriptor_fields(item)),
        DataType::LargeList(item) => DataType::LargeList(nullable_descriptor_fields(item)),
        DataType::FixedSizeList(item, size) => {
            DataType::FixedSizeList(nullable_descriptor_fields(item), *size)
        }
        _ => return field.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

pub(super) fn read_schema(schema: &Schema) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(nullable_descriptor_fields)
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

/// Preserve value buffers, offsets, metadata, and existing child nulls. Only
/// validity buffers are combined; this never materializes blob payloads.
fn mask_array(array: &ArrayRef, field: &Field, ancestors: Option<&NullBuffer>) -> Result<ArrayRef> {
    if !has_descriptor(field) {
        return Ok(array.clone());
    }
    match field.data_type() {
        DataType::Struct(fields) => {
            let values = array.as_struct();
            let nulls = NullBuffer::union(values.nulls(), ancestors);
            let columns = if is_descriptor(field) {
                values
                    .columns()
                    .iter()
                    .map(|column| {
                        let nulls = NullBuffer::union(column.nulls(), nulls.as_ref());
                        Ok(make_array(
                            column.to_data().into_builder().nulls(nulls).build()?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?
            } else {
                values
                    .columns()
                    .iter()
                    .zip(fields)
                    .map(|(column, field)| mask_array(column, field, nulls.as_ref()))
                    .collect::<Result<Vec<_>>>()?
            };
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns,
                nulls,
                values.len(),
            )?))
        }
        DataType::List(item) => {
            let list = array.as_list::<i32>();
            Ok(Arc::new(ListArray::try_new(
                item.clone(),
                list.offsets().clone(),
                mask_array(list.values(), item, None)?,
                NullBuffer::union(list.nulls(), ancestors),
            )?))
        }
        DataType::LargeList(item) => {
            let list = array.as_list::<i64>();
            Ok(Arc::new(LargeListArray::try_new(
                item.clone(),
                list.offsets().clone(),
                mask_array(list.values(), item, None)?,
                NullBuffer::union(list.nulls(), ancestors),
            )?))
        }
        DataType::FixedSizeList(item, size) => {
            let list = array.as_fixed_size_list();
            let stride = *size as usize;
            let sliced_values = list
                .values()
                .slice(list.offset() * stride, list.len() * stride);
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                item.clone(),
                *size,
                mask_array(&sliced_values, item, None)?,
                NullBuffer::union(list.nulls(), ancestors),
                list.len(),
            )?))
        }
        _ => Ok(array.clone()),
    }
}

#[derive(Debug)]
struct MaskBlobNulls {
    source: Arc<dyn PhysicalExpr>,
    field: FieldRef,
}

impl fmt::Display for MaskBlobNulls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "mask_blob_nulls({})", self.source)
    }
}

impl PartialEq for MaskBlobNulls {
    fn eq(&self, other: &Self) -> bool {
        self.source.eq(&other.source) && self.field == other.field
    }
}

impl Eq for MaskBlobNulls {}

impl Hash for MaskBlobNulls {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.source.hash(state);
        self.field.hash(state);
    }
}

impl PhysicalExpr for MaskBlobNulls {
    fn return_field(&self, _input_schema: &Schema) -> Result<FieldRef> {
        Ok(self.field.clone())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let source = self.source.evaluate(batch)?.into_array(batch.num_rows())?;
        Ok(ColumnarValue::Array(mask_array(
            &source,
            &self.field,
            None,
        )?))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.source]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(Self {
            source: children[0].clone(),
            field: self.field.clone(),
        }))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

pub(super) fn mask_plan(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    if !schema.fields().iter().any(|field| has_descriptor(field)) {
        return Ok(input);
    }
    let expressions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let source: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            let expression: Arc<dyn PhysicalExpr> = if has_descriptor(field) {
                Arc::new(MaskBlobNulls {
                    source,
                    field: nullable_descriptor_fields(field),
                })
            } else {
                source
            };
            (expression, field.name().clone())
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{StringArray, UInt8Array, UInt32Array, UInt64Array};
    use arrow_buffer::OffsetBuffer;
    use lance_core::datatypes::BLOB_V2_DESC_FIELD;

    fn descriptor() -> (FieldRef, ArrayRef) {
        let field = Arc::new(BLOB_V2_DESC_FIELD.clone().with_nullable(true));
        let field = nullable_descriptor_fields(&field);
        let DataType::Struct(fields) = field.data_type() else {
            unreachable!()
        };
        let array = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(UInt8Array::from(vec![0; 5])),
                Arc::new(UInt64Array::from(vec![10; 5])),
                Arc::new(UInt64Array::from(vec![
                    Some(9),
                    Some(5),
                    Some(0),
                    Some(0),
                    None,
                ])),
                Arc::new(UInt32Array::from(vec![0; 5])),
                Arc::new(StringArray::from(vec![""; 5])),
            ],
            Some(NullBuffer::from(vec![true, true, true, false, true])),
        );
        (field, Arc::new(array))
    }

    #[test]
    fn test_sliced_descriptor_preserves_child_nulls_and_buffers() {
        let (field, array) = descriptor();
        let array = array.slice(1, 4);
        let masked = mask_array(&array, &field, None).unwrap();
        let masked = masked.as_struct();
        let size = masked
            .column_by_name("size")
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        assert_eq!(size, &UInt64Array::from(vec![Some(5), Some(0), None, None]));
        assert_eq!(masked.nulls(), array.nulls());
        for (input, output) in array.as_struct().columns().iter().zip(masked.columns()) {
            assert_eq!(input.to_data().buffers(), output.to_data().buffers());
            assert!(output.is_null(2));
        }

        let empty = mask_array(&array.slice(0, 0), &field, None).unwrap();
        assert_eq!(empty.len(), 0);
    }

    #[test]
    fn test_nested_descriptor_inherits_struct_nulls() {
        let (blob_field, array) = descriptor();
        let parent = Arc::new(Field::new(
            "parent",
            DataType::Struct(vec![blob_field.clone()].into()),
            true,
        ));
        let array: ArrayRef = Arc::new(StructArray::new(
            vec![blob_field].into(),
            vec![array],
            Some(NullBuffer::from(vec![true, false, true, true, true])),
        ));
        let array = array.slice(1, 3);
        let masked = mask_array(&array, &parent, None).unwrap();
        let blob = masked.as_struct().column(0).as_struct();
        assert_eq!(
            blob.nulls().unwrap(),
            &NullBuffer::from(vec![false, true, false])
        );
        for column in blob.columns() {
            assert!(column.is_null(0));
            assert!(!column.is_null(1));
            assert!(column.is_null(2));
        }
    }

    #[test]
    fn test_list_descriptor_masks_preserve_offsets_and_validity() {
        let (item, values) = descriptor();
        let nulls = Some(NullBuffer::from(vec![true, false, true]));
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(ListArray::new(
                item.clone(),
                OffsetBuffer::new(vec![0, 1, 3, 5].into()),
                values.clone(),
                nulls.clone(),
            )),
            Arc::new(LargeListArray::new(
                item.clone(),
                OffsetBuffer::new(vec![0_i64, 1, 3, 5].into()),
                values.clone(),
                nulls,
            )),
            Arc::new(FixedSizeListArray::new(item.clone(), 1, values, None)),
        ];
        for array in arrays {
            let field = Field::new("blobs", array.data_type().clone(), true);
            let masked = mask_array(&array, &field, None).unwrap();
            assert_eq!(masked.nulls(), array.nulls());
            assert_eq!(masked.to_data().buffers(), array.to_data().buffers());
            let values = match masked.data_type() {
                DataType::List(_) => masked.as_list::<i32>().values(),
                DataType::LargeList(_) => masked.as_list::<i64>().values(),
                DataType::FixedSizeList(_, _) => masked.as_fixed_size_list().values(),
                _ => unreachable!(),
            };
            for column in values.as_struct().columns() {
                assert!(column.is_null(3));
            }
            assert_eq!(
                mask_array(&array.slice(1, 1), &field, None).unwrap().len(),
                1
            );
        }
    }

    #[test]
    fn test_sliced_fixed_size_list_descriptor_masks() {
        let (item, values) = descriptor();
        for nulls in [
            None,
            Some(NullBuffer::from(vec![true, false, true, true, false])),
        ] {
            let full = FixedSizeListArray::new(item.clone(), 1, values.clone(), nulls.clone());
            let sliced: ArrayRef = Arc::new(full.slice(1, 3));
            let field = Field::new("blobs", sliced.data_type().clone(), true);
            let masked = mask_array(&sliced, &field, None).unwrap();
            let masked_list = masked.as_fixed_size_list();
            assert_eq!(masked_list.len(), 3);
            assert_eq!(masked_list.nulls(), sliced.nulls());
            let size = masked_list
                .values()
                .as_struct()
                .column_by_name("size")
                .unwrap()
                .as_primitive::<arrow_array::types::UInt64Type>();
            assert_eq!(size, &UInt64Array::from(vec![Some(5), Some(0), None]));
        }
    }

    #[test]
    fn test_zero_width_fixed_size_list_preserves_length() {
        let (item, values) = descriptor();
        let empty_values = values.slice(0, 0);
        let list: ArrayRef = Arc::new(
            FixedSizeListArray::try_new_with_length(item.clone(), 0, empty_values, None, 3)
                .unwrap(),
        );
        let field = Field::new("blobs", list.data_type().clone(), true);
        let masked = mask_array(&list, &field, None).unwrap();
        let masked_list = masked.as_fixed_size_list();
        assert_eq!(masked_list.len(), 3);
        assert_eq!(masked_list.values().len(), 0);
        assert!(masked_list.nulls().is_none());
    }

    #[test]
    fn test_list_descriptors_inherit_ancestor_struct_nulls() {
        let (item, values) = descriptor();
        let row_values = values.slice(0, 3);
        let list_nulls = NullBuffer::from(vec![true, true, false]);
        let struct_nulls = NullBuffer::from(vec![true, false, true, true, true]);
        for (name, nullable_child, list_array, expected_nulls) in [
            (
                "list",
                true,
                Arc::new(ListArray::new(
                    item.clone(),
                    OffsetBuffer::new(vec![0, 1, 2, 3].into()),
                    row_values.clone(),
                    Some(list_nulls.clone()),
                )) as ArrayRef,
                vec![true, false, false],
            ),
            (
                "large_list",
                true,
                Arc::new(LargeListArray::new(
                    item.clone(),
                    OffsetBuffer::new(vec![0_i64, 1, 2, 3].into()),
                    row_values.clone(),
                    Some(list_nulls.clone()),
                )),
                vec![true, false, false],
            ),
            (
                "fixed_list",
                true,
                Arc::new(FixedSizeListArray::new(
                    item.clone(),
                    1,
                    row_values.clone(),
                    Some(list_nulls),
                )),
                vec![true, false, false],
            ),
            (
                "non_null_fixed_list",
                false,
                Arc::new(FixedSizeListArray::new(
                    item.clone(),
                    1,
                    row_values.clone(),
                    None,
                )),
                vec![true, false, true],
            ),
            (
                "non_null_list",
                false,
                Arc::new(ListArray::new(
                    item.clone(),
                    OffsetBuffer::new(vec![0, 1, 2, 3].into()),
                    row_values.clone(),
                    None,
                )),
                vec![true, false, true],
            ),
            (
                "non_null_large_list",
                false,
                Arc::new(LargeListArray::new(
                    item.clone(),
                    OffsetBuffer::new(vec![0_i64, 1, 2, 3].into()),
                    row_values,
                    None,
                )),
                vec![true, false, true],
            ),
        ] {
            let child_field = Arc::new(Field::new(
                name,
                list_array.data_type().clone(),
                nullable_child,
            ));
            let parent_field = Arc::new(Field::new(
                "parent",
                DataType::Struct(vec![child_field.clone()].into()),
                true,
            ));
            let parent_array: ArrayRef = Arc::new(StructArray::new(
                vec![child_field].into(),
                vec![list_array],
                Some(struct_nulls.slice(0, 3)),
            ));
            let masked = mask_array(&parent_array, &parent_field, None).unwrap();
            let extracted = masked.as_struct().column(0);
            assert_eq!(
                extracted.nulls().unwrap(),
                &NullBuffer::from(expected_nulls.clone()),
                "{name}"
            );

            let sliced = parent_array.slice(1, 2);
            let masked_sliced = mask_array(&sliced, &parent_field, None).unwrap();
            let extracted_sliced = masked_sliced.as_struct().column(0);
            assert_eq!(extracted_sliced.len(), 2, "{name}");
            assert_eq!(extracted_sliced.is_null(0), !expected_nulls[1], "{name}");
            assert_eq!(extracted_sliced.is_null(1), !expected_nulls[2], "{name}");
        }
    }

    #[tokio::test]
    async fn test_datafusion_get_field_non_nullable_child_under_nullable_struct() {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::functions::core::get_field;
        use datafusion::prelude::SessionContext;
        use datafusion_common::ScalarValue;
        use datafusion_physical_expr::{ScalarFunctionExpr, expressions::Literal};

        let raw_blob_field = Arc::new(
            BLOB_V2_DESC_FIELD
                .clone()
                .with_name("blob")
                .with_nullable(false),
        );
        let DataType::Struct(raw_desc_fields) = raw_blob_field.data_type().clone() else {
            unreachable!()
        };
        let raw_desc_columns: Vec<ArrayRef> = vec![
            Arc::new(UInt8Array::from(vec![0; 3])),
            Arc::new(UInt64Array::from(vec![10; 3])),
            Arc::new(UInt64Array::from(vec![9, 5, 0])),
            Arc::new(UInt32Array::from(vec![0; 3])),
            Arc::new(StringArray::from(vec![""; 3])),
        ];
        let raw_desc: ArrayRef =
            Arc::new(StructArray::new(raw_desc_fields, raw_desc_columns, None));

        let list_array: ArrayRef = Arc::new(ListArray::new(
            raw_blob_field.clone(),
            OffsetBuffer::new(vec![0, 1, 2, 3].into()),
            raw_desc.clone(),
            None,
        ));
        let large_list_array: ArrayRef = Arc::new(LargeListArray::new(
            raw_blob_field.clone(),
            OffsetBuffer::new(vec![0_i64, 1, 2, 3].into()),
            raw_desc.clone(),
            None,
        ));
        let fixed_list_array: ArrayRef = Arc::new(FixedSizeListArray::new(
            raw_blob_field.clone(),
            1,
            raw_desc.clone(),
            None,
        ));
        let nested_blobs_field = Arc::new(Field::new(
            "nested_blobs",
            list_array.data_type().clone(),
            false,
        ));
        let nested_struct_field = Arc::new(Field::new(
            "nested",
            DataType::Struct(vec![raw_blob_field.clone(), nested_blobs_field.clone()].into()),
            false,
        ));
        let nested_struct: ArrayRef = Arc::new(StructArray::new(
            vec![raw_blob_field, nested_blobs_field].into(),
            vec![raw_desc, list_array.clone()],
            None,
        ));

        let parent_fields: arrow_schema::Fields = vec![
            Arc::new(Field::new("blobs", list_array.data_type().clone(), false)),
            Arc::new(Field::new(
                "large_blobs",
                large_list_array.data_type().clone(),
                false,
            )),
            Arc::new(Field::new(
                "fixed_blobs",
                fixed_list_array.data_type().clone(),
                false,
            )),
            nested_struct_field,
        ]
        .into();
        let parent_nulls = NullBuffer::from(vec![true, false, true]);
        let parent_array: ArrayRef = Arc::new(StructArray::new(
            parent_fields.clone(),
            vec![
                list_array,
                large_list_array,
                fixed_list_array,
                nested_struct,
            ],
            Some(parent_nulls),
        ));
        let parent_field = Field::new("parent", DataType::Struct(parent_fields), true);
        let schema = Arc::new(Schema::new(vec![parent_field]));
        let batch = RecordBatch::try_new(schema.clone(), vec![parent_array]).unwrap();

        let ctx = SessionContext::new();
        let col_parent: Arc<dyn PhysicalExpr> = Arc::new(Column::new("parent", 0));
        let config = ctx.state().config_options().clone();

        for (input_batch, expected_nulls) in [
            (batch.clone(), vec![false, true, false]),
            (batch.slice(1, 2), vec![true, false]),
        ] {
            let source =
                MemorySourceConfig::try_new_exec(&[vec![input_batch]], schema.clone(), None)
                    .unwrap();
            let masked = mask_plan(source).unwrap();
            let masked_schema = masked.schema();

            let make_get_field = |path: &[&str]| -> Arc<dyn PhysicalExpr> {
                let mut args = vec![col_parent.clone()];
                args.extend(
                    path.iter()
                        .map(|name| Arc::new(Literal::new(ScalarValue::from(*name))) as _),
                );
                Arc::new(
                    ScalarFunctionExpr::try_new(get_field(), args, &masked_schema, config.clone())
                        .unwrap(),
                )
            };

            let projection = Arc::new(
                ProjectionExec::try_new(
                    vec![
                        (make_get_field(&["blobs"]), "blobs".to_string()),
                        (make_get_field(&["large_blobs"]), "large_blobs".to_string()),
                        (make_get_field(&["fixed_blobs"]), "fixed_blobs".to_string()),
                        (make_get_field(&["nested"]), "nested".to_string()),
                        (
                            make_get_field(&["nested", "blob"]),
                            "nested_blob".to_string(),
                        ),
                        (
                            make_get_field(&["nested", "blob", "size"]),
                            "nested_size".to_string(),
                        ),
                        (
                            make_get_field(&["nested", "nested_blobs"]),
                            "nested_blobs".to_string(),
                        ),
                    ],
                    masked,
                )
                .unwrap(),
            );
            let batches = datafusion_physical_plan::collect(projection, ctx.task_ctx())
                .await
                .unwrap();
            assert_eq!(batches.len(), 1);
            let out = &batches[0];
            for index in 0..out.num_columns() {
                let col = out.column(index);
                assert_eq!(col.len(), expected_nulls.len(), "col {index}");
                for (row, &is_null) in expected_nulls.iter().enumerate() {
                    assert_eq!(col.is_null(row), is_null, "col {index} row {row}");
                }
            }
        }
    }

    #[test]
    fn sliced_fixed_size_list_preserves_offset() {
        let item_field = Arc::new(
            BLOB_V2_DESC_FIELD
                .clone()
                .with_name("item")
                .with_nullable(false),
        );
        let DataType::Struct(desc_fields) = item_field.data_type().clone() else {
            unreachable!()
        };
        let desc_columns: Vec<ArrayRef> = vec![
            Arc::new(UInt8Array::from(vec![0; 3])),
            Arc::new(UInt64Array::from(vec![10, 20, 30])),
            Arc::new(UInt64Array::from(vec![1, 5, 9])),
            Arc::new(UInt32Array::from(vec![0; 3])),
            Arc::new(StringArray::from(vec![""; 3])),
        ];
        let desc: ArrayRef = Arc::new(StructArray::new(desc_fields, desc_columns, None));
        let fixed_list = FixedSizeListArray::new(item_field.clone(), 1, desc, None);
        let sliced: ArrayRef = Arc::new(fixed_list.slice(1, 2));
        let field = Field::new("fixed_blobs", fixed_list.data_type().clone(), true);

        let masked =
            mask_array(&sliced, &field, Some(&NullBuffer::from(vec![true, false]))).unwrap();
        let masked_fsl = masked.as_fixed_size_list();
        assert_eq!(masked_fsl.len(), 2);
        assert!(!masked_fsl.is_null(0));
        assert!(masked_fsl.is_null(1));

        let masked_desc = masked_fsl.values().as_struct();
        let positions = masked_desc
            .column_by_name("position")
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        let sizes = masked_desc
            .column_by_name("size")
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        assert_eq!(positions.value(0), 20);
        assert_eq!(sizes.value(0), 5);
    }
}

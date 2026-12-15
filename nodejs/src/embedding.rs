// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::io::Cursor;

use arrow_array::RecordBatch;
use arrow_cast::{CastOptions, cast_with_options};
use arrow_ipc::{reader::FileReader, writer::FileWriter};
use arrow_schema::{ArrowError, DataType};
use napi::bindgen_prelude::Buffer;
use napi_derive::napi;

/// Cast the supplied part of a mixed embedding column before filling its nulls.
#[napi]
pub fn cast_embedding_column(source: Buffer, target: Buffer) -> napi::Result<Buffer> {
    cast_column(source.as_ref(), target.as_ref())
        .map(Buffer::from)
        .map_err(|error| {
            napi::Error::from_reason(format!("Failed to cast supplied vectors: {error}"))
        })
}

fn cast_column(source: &[u8], target: &[u8]) -> Result<Vec<u8>, ArrowError> {
    let source = FileReader::try_new(Cursor::new(source), None)?;
    let target = FileReader::try_new(Cursor::new(target), None)?.schema();
    if source.schema().fields().len() != 1 || target.fields().len() != 1 {
        return Err(ArrowError::SchemaError(
            "Expected one embedding column".to_string(),
        ));
    }
    let target_type = target.field(0).data_type();
    if !matches!(target_type, DataType::FixedSizeList(_, _)) {
        return Err(ArrowError::SchemaError(
            "Expected a fixed-size embedding vector type".to_string(),
        ));
    }

    // Match the strict cast used by the native write path. The IPC input
    // contains offset-normalized lists, including slices of incoming batches.
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let mut writer = FileWriter::try_new(Vec::new(), &target)?;
    for batch in source {
        let batch = batch?;
        let values = cast_with_options(batch.column(0).as_ref(), target_type, &options)?;
        writer.write(&RecordBatch::try_new(target.clone(), vec![values])?)?;
    }
    writer.into_inner()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        Array, ArrayRef, ListArray,
        cast::AsArray,
        types::{Float32Type, Int32Type, Int64Type},
    };
    use arrow_schema::{Field, Schema};

    use super::*;

    fn input(vectors: ListArray) -> Buffer {
        let batch =
            RecordBatch::try_from_iter([("vector", Arc::new(vectors) as ArrayRef)]).unwrap();
        let mut writer = FileWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap().into()
    }

    fn target(element_type: DataType) -> Buffer {
        let schema = Schema::new(vec![Field::new(
            "vector",
            DataType::FixedSizeList(Arc::new(Field::new_list_field(element_type, true)), 2),
            true,
        )]);
        FileWriter::try_new(Vec::new(), &schema)
            .unwrap()
            .into_inner()
            .unwrap()
            .into()
    }

    #[test]
    fn casts_sliced_int64_vectors_and_preserves_null_rows() {
        let vectors = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some([Some(9), Some(8)]),
            Some([Some(4), Some(1)]),
            None,
        ])
        .slice(1, 2);
        let bytes = cast_embedding_column(input(vectors), target(DataType::Float32)).unwrap();
        let batch = FileReader::try_new(Cursor::new(bytes), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let vectors = batch.column(0).as_fixed_size_list();
        let first = vectors.value(0);
        assert_eq!(
            first.as_primitive::<Float32Type>().values().as_ref(),
            &[4.0, 1.0]
        );
        assert!(vectors.is_null(1));
    }

    #[test]
    fn rejects_out_of_range_uint8_vectors() {
        let vectors =
            ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(256), Some(-1)]), None]);
        let Err(error) = cast_embedding_column(input(vectors), target(DataType::UInt8)) else {
            panic!("out-of-range input must fail the strict cast");
        };
        assert!(error.reason.contains("Failed to cast supplied vectors"));
    }
}

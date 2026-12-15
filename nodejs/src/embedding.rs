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

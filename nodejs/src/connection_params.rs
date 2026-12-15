// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;

use lancedb::connection::OpenTableBuilder;
use napi_derive::*;

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Write parameters controlling file and row-group sizing during table creation.
#[napi(object)]
pub struct LanceWriteParams {
    pub max_rows_per_file: Option<f64>,
    pub max_rows_per_group: Option<f64>,
    pub max_bytes_per_file: Option<f64>,
}

/// Read parameters controlling table-level index and metadata caches.
#[napi(object)]
pub struct LanceReadParams {
    pub index_cache_size_bytes: Option<f64>,
    pub metadata_cache_size_bytes: Option<f64>,
}

fn invalid_input(message: String) -> napi::Error {
    crate::error::convert_error(&lancedb::Error::InvalidInput { message })
}

fn parse_safe_usize(value: f64, name: &str, max: u64, allow_zero: bool) -> napi::Result<usize> {
    let max_value = max.min(MAX_SAFE_INTEGER).min(usize::MAX as u64);
    let min_value: u64 = if allow_zero { 0 } else { 1 };
    if !value.is_finite()
        || value.fract() != 0.0
        || value < min_value as f64
        || value > max_value as f64
    {
        let qualifier = if allow_zero {
            "non-negative"
        } else {
            "positive"
        };
        return Err(invalid_input(format!(
            "{name} must be a {qualifier} safe integer between {min_value} and {max_value}"
        )));
    }
    Ok(value as usize)
}

/// Converts NodeJS write parameters into LanceDB `WriteOptions`, returning `None`
/// when every field is unset so default calls stay no-ops on LanceDB Enterprise.
pub fn parse_write_options(
    write_params: LanceWriteParams,
) -> napi::Result<Option<lancedb::table::WriteOptions>> {
    if write_params.max_rows_per_file.is_none()
        && write_params.max_rows_per_group.is_none()
        && write_params.max_bytes_per_file.is_none()
    {
        return Ok(None);
    }

    let mut write_options = lancedb::table::WriteOptions::default();
    let lance_params = write_options
        .lance_write_params
        .get_or_insert_with(Default::default);
    if let Some(max_rows_per_file) = write_params.max_rows_per_file {
        lance_params.max_rows_per_file = parse_safe_usize(
            max_rows_per_file,
            "writeParams.maxRowsPerFile",
            u32::MAX as u64,
            false,
        )?;
    }
    if let Some(max_rows_per_group) = write_params.max_rows_per_group {
        lance_params.max_rows_per_group = parse_safe_usize(
            max_rows_per_group,
            "writeParams.maxRowsPerGroup",
            MAX_SAFE_INTEGER,
            false,
        )?;
    }
    if let Some(max_bytes_per_file) = write_params.max_bytes_per_file {
        lance_params.max_bytes_per_file = parse_safe_usize(
            max_bytes_per_file,
            "writeParams.maxBytesPerFile",
            MAX_SAFE_INTEGER,
            false,
        )?;
    }
    Ok(Some(write_options))
}

fn parse_read_params(
    read_params: LanceReadParams,
    index_cache_size: Option<u32>,
) -> napi::Result<Option<lancedb::table::ReadParams>> {
    if read_params.index_cache_size_bytes.is_none()
        && read_params.metadata_cache_size_bytes.is_none()
    {
        return Ok(None);
    }

    let mut lance_params = lancedb::table::ReadParams::default();
    if let Some(index_cache_size) = index_cache_size {
        #[allow(deprecated)]
        lance_params.index_cache_size(index_cache_size as usize);
    }
    if let Some(index_cache_size_bytes) = read_params.index_cache_size_bytes {
        lance_params.index_cache_size_bytes(parse_safe_usize(
            index_cache_size_bytes,
            "readParams.indexCacheSizeBytes",
            MAX_SAFE_INTEGER,
            true,
        )?);
    }
    if let Some(metadata_cache_size_bytes) = read_params.metadata_cache_size_bytes {
        lance_params.metadata_cache_size_bytes(parse_safe_usize(
            metadata_cache_size_bytes,
            "readParams.metadataCacheSizeBytes",
            MAX_SAFE_INTEGER,
            true,
        )?);
    }
    Ok(Some(lance_params))
}

/// Applies `read_params`, `index_cache_size`, `storage_options`, `base_store_params`,
/// and `allow_external_blob_outside_bases` to an `OpenTableBuilder` in an order
/// that preserves store options and blob policy when `lance_read_params` is set.
pub fn apply_open_table_params(
    mut builder: OpenTableBuilder,
    read_params: Option<LanceReadParams>,
    index_cache_size: Option<u32>,
    storage_options: Option<HashMap<String, String>>,
    base_store_params: Option<HashMap<String, HashMap<String, String>>>,
    allow_external_blob_outside_bases: Option<bool>,
) -> napi::Result<OpenTableBuilder> {
    if let Some(parsed_read_params) = read_params
        .map(|params| parse_read_params(params, index_cache_size))
        .transpose()?
        .flatten()
    {
        builder = builder.lance_read_params(parsed_read_params);
    } else if let Some(index_cache_size) = index_cache_size {
        builder = builder.index_cache_size(index_cache_size);
    }

    if let Some(storage_options) = storage_options {
        for (key, value) in storage_options {
            builder = builder.storage_option(key, value);
        }
    }
    if let Some(base_store_params) = base_store_params {
        for (base_path, options) in base_store_params {
            builder = builder.with_base_storage_options(base_path, options);
        }
    }
    if allow_external_blob_outside_bases == Some(true) {
        builder = builder.allow_external_blob_outside_bases(true);
    }
    Ok(builder)
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{sync::Arc, time::Duration};

use lancedb::{
    ipc::ipc_file_to_batches,
    table::{
        BaseTable,
        merge::{MergeInsertBuilder, MergeInsertWriteMode},
    },
};
use napi::bindgen_prelude::*;
use napi_derive::napi;

use crate::{error::convert_error, table::MergeResult, util::schema_to_buffer};

#[napi]
#[derive(Clone)]
/// A builder used to create and run a merge insert operation
pub struct NativeMergeInsertBuilder {
    inner: MergeInsertBuilder,
    table: Arc<dyn BaseTable>,
}

impl NativeMergeInsertBuilder {
    pub(crate) fn new(inner: MergeInsertBuilder, table: Arc<dyn BaseTable>) -> Self {
        Self { inner, table }
    }
}

#[napi]
impl NativeMergeInsertBuilder {
    #[napi]
    pub fn when_matched_update_all(&self, condition: Option<String>) -> Self {
        let mut this = self.clone();
        this.inner.when_matched_update_all(condition);
        this
    }

    #[napi]
    pub fn when_not_matched_insert_all(&self) -> Self {
        let mut this = self.clone();
        this.inner.when_not_matched_insert_all();
        this
    }
    #[napi]
    pub fn when_not_matched_by_source_delete(&self, filter: Option<String>) -> Self {
        let mut this = self.clone();
        this.inner.when_not_matched_by_source_delete(filter);
        this
    }

    #[napi]
    pub fn use_index(&self, use_index: bool) -> Self {
        let mut this = self.clone();
        this.inner.use_index(use_index);
        this
    }

    #[napi]
    pub fn write_mode(&self, mode: String) -> napi::Result<Self> {
        let mut this = self.clone();
        this.inner.write_mode(
            mode.parse::<MergeInsertWriteMode>()
                .map_err(|e| convert_error(&e))?,
        );
        Ok(this)
    }

    #[napi(js_name = "useRTE")]
    pub fn use_rte(&self, enable: bool) -> Self {
        let mut this = self.clone();
        this.inner.use_rte(enable);
        this
    }

    #[napi]
    pub fn validate_single_shard(&self, validate_single_shard: bool) -> Self {
        let mut this = self.clone();
        this.inner.validate_single_shard(validate_single_shard);
        this
    }

    /// Return the current schema of the table as an empty Arrow IPC file.
    #[napi(catch_unwind)]
    pub async fn schema(&self) -> napi::Result<Buffer> {
        let schema = self.table.schema().await.map_err(|e| convert_error(&e))?;
        schema_to_buffer(&schema)
    }

    #[napi(catch_unwind)]
    pub async fn execute(
        &self,
        buf: Buffer,
        retries: Option<u32>,
        timeout_ms: Option<u32>,
        allow_external_blob_outside_bases: Option<bool>,
    ) -> napi::Result<MergeResult> {
        let data = ipc_file_to_batches(buf.to_vec()).map_err(|e| convert_error(&e))?;

        let mut this = self.clone();
        if let Some(timeout_ms) = timeout_ms {
            this.inner.timeout(Duration::from_millis(timeout_ms as u64));
        }
        if let Some(retries) = retries {
            let retries = u8::try_from(retries)
                .map_err(|_| napi::Error::from_reason("retries must be between 0 and 255"))?;
            this.inner.retries(retries);
        }
        if let Some(allow) = allow_external_blob_outside_bases {
            this.inner.allow_external_blob_outside_bases(allow);
        }

        let res = this
            .inner
            .execute(data)
            .await
            .map_err(|e| convert_error(&e))?;
        Ok(res.into())
    }
}

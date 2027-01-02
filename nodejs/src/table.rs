// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use chrono::{DateTime, TimeDelta, Utc};

use lancedb::ipc::{ipc_file_to_batches, ipc_file_to_schema};
use lancedb::table::OptimizeOptions as IndexOptimizeOptions;
use lancedb::table::{
    AddDataMode, ColumnAlteration as LanceColumnAlteration, DeltaRef as LanceDbDeltaRef,
    DeltaScanOptions, FieldMetadataUpdate as LanceFieldMetadataUpdate, FtsToken as LanceDbFtsToken,
    FunctionRefreshPlanningConfig as LanceFunctionRefreshPlanningConfig,
    FunctionRefreshPodResources as LanceFunctionRefreshPodResources, NewColumnTransform, Ref,
    StagedWrite as LanceDbStagedWrite, Table as LanceDbTable, TableDelta as LanceDbTableDelta,
    Transaction as LanceDbTransaction,
};
use napi::Env;
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;

use crate::blob::{
    BlobDescriptorInput, BlobFile, BlobRangeRequest, copy_blob_buffers, parse_row_ids,
    spawn_abortable,
};
use crate::error::{NapiErrorExt, convert_error};
use crate::index::{Index, IndexProgressFn, JsIndexBuildProgress};
use crate::iterator::RecordBatchIterator;
use crate::job::JobFailureInfo;
use crate::merge::NativeMergeInsertBuilder;
use crate::query::{Query, TakeQuery, VectorQuery};
use crate::snippet::NativeSnippetGenerator;
use crate::util::schema_to_buffer;

fn parse_offsets(offsets: Vec<i64>) -> napi::Result<Vec<u64>> {
    offsets
        .into_iter()
        .map(|o| {
            u64::try_from(o).map_err(|e| {
                napi::Error::from_reason(format!("Failed to convert offset to u64: {}", e))
            })
        })
        .collect()
}

/// Settings for durable data-cache prewarm submission.
#[napi(object)]
pub struct PrewarmDataOptions {
    pub columns: Option<Vec<String>>,
    pub filter: Option<String>,
    pub concurrency: Option<f64>,
    pub parameters: Option<Buffer>,
}

impl PrewarmDataOptions {
    fn into_options(self) -> napi::Result<lancedb::table::PrewarmDataOptions> {
        let mut options =
            lancedb::table::PrewarmDataOptions::new().columns(self.columns.unwrap_or_default());
        options.filter = self.filter;
        if let Some(parameters) = self.parameters {
            let mut batches = ipc_file_to_batches(parameters.to_vec())
                .and_then(|reader| {
                    reader
                        .collect::<std::result::Result<Vec<_>, _>>()
                        .map_err(Into::into)
                })
                .map_err(|error| napi::Error::from_reason(error.to_string()))?;
            if batches.len() != 1 || batches[0].num_rows() != 1 {
                return Err(napi::Error::from_reason(
                    "prewarm parameters must contain one row in one batch",
                ));
            }
            options.parameters = Some(batches.remove(0));
        }
        if let Some(value) = self.concurrency {
            if !value.is_finite() || value.fract() != 0.0 || value < 1.0 || value > u32::MAX as f64
            {
                return Err(napi::Error::from_reason(
                    "concurrency must be an integer between 1 and 4294967295",
                ));
            }
            options.concurrency = Some(value as u32);
        }
        Ok(options)
    }
}

/// How `countRows` evaluates its filter.
#[napi(object)]
#[derive(Default)]
pub struct CountRowsOptions {
    pub use_scalar_index: Option<bool>,
    pub ignored_scalar_indices: Option<Vec<String>>,
}

/// Index settings shared by optimize and optimizeIndices.
#[napi(object)]
#[derive(Default)]
pub struct OptimizeIndicesOptions {
    pub num_indices_to_merge: Option<f64>,
    pub enable_partition_rebalancing: Option<bool>,
    pub index_names: Option<Vec<String>>,
    pub retrain: Option<bool>,
    pub max_rows_per_task: Option<f64>,
    pub max_rows_per_segment: Option<f64>,
    pub max_rows_to_consolidate: Option<f64>,
    pub num_threads: Option<f64>,
}

impl OptimizeIndicesOptions {
    fn into_options(self) -> napi::Result<IndexOptimizeOptions> {
        let mut options = IndexOptimizeOptions::default();
        if let Some(value) = self.num_indices_to_merge {
            if value.fract() != 0.0 || !(0.0..=f64::from(u32::MAX)).contains(&value) {
                return Err(napi::Error::from_reason(
                    "numIndicesToMerge must be a safe integer between 0 and 4294967295",
                ));
            }
            options.num_indices_to_merge = Some(value as usize);
        }
        if let Some(enable_partition_rebalancing) = self.enable_partition_rebalancing {
            options.enable_partition_rebalancing = enable_partition_rebalancing;
        }
        options.index_names = self.index_names;
        if let Some(retrain) = self.retrain {
            options.retrain = retrain;
        }
        options.max_rows_per_task = self
            .max_rows_per_task
            .map(|value| positive_safe_integer(value, "maxRowsPerTask"))
            .transpose()?;
        options.max_rows_per_segment = self
            .max_rows_per_segment
            .map(|value| positive_safe_integer(value, "maxRowsPerSegment"))
            .transpose()?;
        options.max_rows_to_consolidate = self
            .max_rows_to_consolidate
            .map(|value| positive_safe_integer(value, "maxRowsToConsolidate"))
            .transpose()?;
        options.num_threads = self
            .num_threads
            .map(|value| positive_safe_integer(value, "numThreads").map(|n| n as usize))
            .transpose()?;

        // Lance checks these combinations when planning the index step. Fail
        // before optimize() can commit compaction or prune any versions.
        if options.enable_partition_rebalancing
            && (options.max_rows_per_task.is_some() || options.max_rows_per_segment.is_some())
        {
            return Err(napi::Error::from_reason(
                "enablePartitionRebalancing cannot be combined with maxRowsPerTask or maxRowsPerSegment",
            ));
        }
        if options.max_rows_to_consolidate.is_some()
            && (options.retrain
                || options.enable_partition_rebalancing
                || options.num_indices_to_merge.is_some()
                || options.max_rows_per_segment.is_some())
        {
            return Err(napi::Error::from_reason(
                "maxRowsToConsolidate cannot be combined with retrain, enablePartitionRebalancing, numIndicesToMerge or maxRowsPerSegment",
            ));
        }
        Ok(options)
    }
}

/// Per-invocation file-compaction settings. All numbers must be safe integers.
#[napi(object)]
pub struct CompactionOptions {
    pub target_rows_per_fragment: Option<f64>,
    pub max_source_rows: Option<f64>,
    pub io_buffer_size: Option<f64>,
    pub batch_size: Option<f64>,
}

impl CompactionOptions {
    fn into_overrides(self) -> napi::Result<lancedb::table::optimize::CompactionOverrides> {
        const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
        fn integer(
            value: Option<f64>,
            name: &str,
            max: u64,
            allow_zero: bool,
        ) -> napi::Result<Option<u64>> {
            let Some(value) = value else {
                return Ok(None);
            };
            let min = if allow_zero { 0 } else { 1 };
            let max = max.min(MAX_SAFE_INTEGER);
            if !value.is_finite()
                || value.fract() != 0.0
                || value < min as f64
                || value > max as f64
            {
                return Err(napi::Error::from_reason(format!(
                    "{name} must be a safe integer between {min} and {max}"
                )));
            }
            Ok(Some(value as u64))
        }
        let mut options = lancedb::table::optimize::CompactionOverrides::default();
        if let Some(target) = integer(
            self.target_rows_per_fragment,
            "targetRowsPerFragment",
            u32::MAX as u64,
            false,
        )? {
            options.target_rows_per_fragment = Some(target as usize);
        }
        options.max_source_rows = integer(
            self.max_source_rows,
            "maxSourceRows",
            usize::MAX as u64,
            false,
        )?
        .map(|v| v as usize);
        options.io_buffer_size = integer(self.io_buffer_size, "ioBufferSize", u64::MAX, true)?;
        options.batch_size =
            integer(self.batch_size, "batchSize", u32::MAX as u64, false)?.map(|v| v as usize);
        Ok(options)
    }
}

/// One endpoint of a table delta: a positive version or a same-branch tag.
#[napi(object)]
pub struct DeltaRef {
    /// A persisted version, expressed as a positive lossless u64 bigint.
    pub version: Option<BigInt>,
    /// A tag on the table handle's current branch.
    pub tag: Option<String>,
}

impl DeltaRef {
    fn into_delta_ref(self) -> napi::Result<LanceDbDeltaRef> {
        match (self.version, self.tag) {
            (Some(version), None) => {
                let (negative, value, lossless) = version.get_u64();
                if negative || !lossless {
                    return Err(napi::Error::from_reason(
                        "delta version must be a positive lossless u64 bigint",
                    ));
                }
                if value == 0 {
                    return Err(napi::Error::from_reason(
                        "delta version must be greater than zero",
                    ));
                }
                Ok(LanceDbDeltaRef::Version(value))
            }
            (None, Some(tag)) => {
                if tag.is_empty() {
                    return Err(napi::Error::from_reason(
                        "delta tag must be a non-empty string",
                    ));
                }
                Ok(LanceDbDeltaRef::Tag(tag))
            }
            _ => Err(napi::Error::from_reason(
                "delta reference must contain exactly one of version or tag",
            )),
        }
    }
}

/// A committed transaction in a table delta range.
#[napi(object)]
pub struct TableDeltaTransaction {
    pub read_version: BigInt,
    pub uuid: String,
    pub operation: String,
    pub tag: Option<String>,
    pub transaction_properties: Option<HashMap<String, String>>,
}

impl From<LanceDbTransaction> for TableDeltaTransaction {
    fn from(transaction: LanceDbTransaction) -> Self {
        Self {
            read_version: BigInt::from(transaction.read_version),
            uuid: transaction.uuid,
            operation: transaction.operation.name().to_string(),
            tag: transaction.tag,
            transaction_properties: transaction
                .transaction_properties
                .as_ref()
                .map(|properties| (**properties).clone()),
        }
    }
}

/// The transaction behind one table version.
#[napi(object)]
pub struct VersionTransaction {
    pub version: i64,
    /// The commit time in microseconds, as `list_versions` reports it.
    pub timestamp: i64,
    pub transaction: Option<TableDeltaTransaction>,
}

fn parse_add_mode(mode: &str) -> napi::Result<AddDataMode> {
    match mode {
        "append" => Ok(AddDataMode::Append),
        "overwrite" => Ok(AddDataMode::Overwrite),
        _ => Err(napi::Error::from_reason(format!("Invalid mode: {mode}"))),
    }
}

#[napi]
pub struct StagedWrite {
    inner: LanceDbStagedWrite,
}

#[napi]
impl StagedWrite {
    #[napi(getter)]
    pub fn id(&self) -> String {
        self.inner.id().to_owned()
    }

    #[napi(getter, ts_return_type = "'append' | 'overwrite'")]
    pub fn mode(&self) -> &'static str {
        match self.inner.mode() {
            AddDataMode::Append => "append",
            AddDataMode::Overwrite => "overwrite",
        }
    }

    #[napi(catch_unwind)]
    pub async fn input_schema(&self) -> napi::Result<Buffer> {
        let schema = self.inner.input_schema().await.default_error()?;
        schema_to_buffer(&schema)
    }

    #[napi(catch_unwind)]
    pub async fn add(&self, buf: Buffer, idempotency_key: Option<String>) -> napi::Result<()> {
        let reader = ipc_file_to_batches(buf.to_vec()).default_error()?;
        let mut add = self.inner.add(reader);
        if let Some(key) = idempotency_key {
            add = add.idempotency_key(key);
        }
        add.execute().await.default_error()
    }

    #[napi(catch_unwind)]
    pub async fn commit(&self) -> napi::Result<AddResult> {
        self.inner
            .commit()
            .await
            .map(AddResult::from)
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn abort(&self) -> napi::Result<()> {
        self.inner.abort().await.default_error()
    }
}

/// Result of inspecting a pagination token's cursor kind via Lance's canonical
/// `decode_page_token` decoder.
///
/// Internal helper consumed by `nodejs/lancedb/query.ts` (not re-exported from
/// the public `@lancedb/lancedb` package entrypoint).
#[napi(object)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageTokenCursorInspection {
    #[napi(ts_type = "'vector_frontier' | 'fts_search_after' | 'incompatible' | 'invalid'")]
    pub kind: String,
    pub error_message: Option<String>,
}

/// Classify a pagination token's cursor kind using Lance's canonical
/// `decode_page_token` SSOT decoder.
///
/// Internal helper consumed by `nodejs/lancedb/query.ts` (not re-exported from
/// the public `@lancedb/lancedb` package entrypoint).
#[napi(catch_unwind)]
pub fn inspect_page_token_cursor_kind(page_token: String) -> PageTokenCursorInspection {
    match lance::dataset::scanner::decode_page_token(&page_token) {
        Ok(Some(tok)) => {
            let kind = match tok.cursor {
                lance::dataset::scanner::CursorState::VectorFrontier(_) => "vector_frontier",
                lance::dataset::scanner::CursorState::FtsSearchAfter { .. } => "fts_search_after",
                lance::dataset::scanner::CursorState::ScanKeyset(_)
                | lance::dataset::scanner::CursorState::OrderKeyset { .. }
                | lance::dataset::scanner::CursorState::RankedWindowHandle { .. } => "incompatible",
                // CursorState is #[non_exhaustive]; conservatively classify unknown
                // future variants as incompatible so callers fail closed with query_mismatch.
                _ => "incompatible",
            };
            PageTokenCursorInspection {
                kind: kind.to_string(),
                error_message: None,
            }
        }
        Ok(None) => PageTokenCursorInspection {
            kind: "invalid".to_string(),
            error_message: Some(
                lancedb::query::PaginationError::InvalidPageToken {
                    message: "page_token must not be empty".to_string(),
                }
                .to_string(),
            ),
        },
        Err(err) => PageTokenCursorInspection {
            kind: "invalid".to_string(),
            error_message: Some(lancedb::query::PaginationError::from(err).to_string()),
        },
    }
}

#[napi]
pub struct Table {
    // We keep a duplicate of the table name so we can use it for error
    // messages even if the table has been closed
    pub name: String,
    pub(crate) inner: Option<LanceDbTable>,
}

impl Table {
    pub(crate) fn inner_ref(&self) -> napi::Result<&LanceDbTable> {
        self.inner
            .as_ref()
            .ok_or_else(|| napi::Error::from_reason(format!("Table {} is closed", self.name)))
    }
}

#[napi]
impl Table {
    pub(crate) fn new(table: LanceDbTable) -> Self {
        Self {
            name: table.name().to_string(),
            inner: Some(table),
        }
    }

    #[napi]
    pub fn display(&self) -> String {
        match &self.inner {
            None => format!("ClosedTable({})", self.name),
            Some(inner) => inner.to_string(),
        }
    }

    #[napi]
    pub fn is_open(&self) -> bool {
        self.inner.is_some()
    }

    /// Close this handle. napi-rs refuses the call while an async method of the
    /// same handle is running, so TypeScript waits for those to settle first.
    #[napi]
    pub fn close(&mut self) {
        self.inner.take();
    }

    /// A closed handle to the same table, used in place of one that is still
    /// waiting for its last calls.
    #[napi]
    pub fn closed_handle(&self) -> Self {
        Self {
            name: self.name.clone(),
            inner: None,
        }
    }

    #[napi(catch_unwind)]
    pub async fn begin_write(&self, mode: String) -> napi::Result<StagedWrite> {
        let mode = parse_add_mode(&mode)?;
        let inner = self.inner_ref()?.begin_write(mode).await.default_error()?;
        Ok(StagedWrite { inner })
    }

    #[napi(catch_unwind)]
    pub async fn open_write(&self, write_id: String) -> napi::Result<StagedWrite> {
        let inner = self
            .inner_ref()?
            .open_write(write_id)
            .await
            .default_error()?;
        Ok(StagedWrite { inner })
    }

    /// Return Schema as empty Arrow IPC file.
    #[napi(catch_unwind)]
    pub async fn schema(&self) -> napi::Result<Buffer> {
        let schema = self.inner_ref()?.schema().await.default_error()?;
        schema_to_buffer(&schema)
    }

    /// Resolve and return the Arrow schema of the exact dataset snapshot pinned
    /// by `page_token` after verifying both `snapshot_version` and `snapshot_id`.
    ///
    /// Fails closed with `PaginationError::Unsupported` on Enterprise (remote)
    /// tables where `/describe` does not provide snapshot identity verification.
    #[napi(catch_unwind)]
    pub async fn schema_for_page_token(&self, page_token: String) -> napi::Result<Buffer> {
        let table = self.inner_ref()?;
        let decoded = lance::dataset::scanner::decode_page_token(&page_token)
            .map_err(|err| lancedb::Error::External {
                source: Box::new(lancedb::query::PaginationError::from(err)),
            })
            .default_error()?;
        let Some(tok) = decoded else {
            return Err(lancedb::Error::External {
                source: Box::new(lancedb::query::PaginationError::InvalidPageToken {
                    message: "page_token must not be empty".to_string(),
                }),
            })
            .default_error();
        };
        let Some(ds_wrapper) = table.dataset() else {
            return Err(lancedb::Error::External {
                source: Box::new(lancedb::query::PaginationError::Unsupported {
                    reason: "client-side embedding cursor pagination is not supported on Enterprise tables; pass an explicit query vector".to_string(),
                }),
            })
            .default_error();
        };
        let mut dataset = ds_wrapper.get().await.default_error()?;
        let token_version = tok.snapshot_version;
        if ds_wrapper.time_travel_version().is_none() && dataset.manifest().version != token_version
        {
            let target_ref = lance::dataset::refs::Ref::Version(
                ds_wrapper.current_branch(),
                Some(token_version),
            );
            dataset = std::sync::Arc::new(
                dataset
                    .checkout_version(target_ref)
                    .await
                    .map_err(|err| match err {
                        lance_core::Error::DatasetNotFound { .. } => lancedb::Error::External {
                            source: Box::new(lancedb::query::PaginationError::SnapshotExpired {
                                version: token_version,
                                message: err.to_string(),
                            }),
                        },
                        other => lancedb::Error::from(other),
                    })
                    .default_error()?,
            );
        }
        let snapshot_version = dataset.manifest().version;
        let snapshot_id = dataset
            .snapshot_identity()
            .ok_or_else(|| lancedb::Error::External {
                source: Box::new(lancedb::query::PaginationError::Unsupported {
                    reason: "cursor pagination requires a manifest with a stable snapshot identity"
                        .to_string(),
                }),
            })
            .default_error()?;
        if tok.snapshot_version != snapshot_version || tok.snapshot_id != snapshot_id.as_str() {
            return Err(lancedb::Error::External {
                source: Box::new(lancedb::query::PaginationError::SnapshotMismatch {
                    message: format!(
                        "token snapshot (version={}, id={}) does not match opened dataset (version={}, id={})",
                        tok.snapshot_version,
                        tok.snapshot_id,
                        snapshot_version,
                        snapshot_id.as_str()
                    ),
                }),
            })
            .default_error();
        }
        let arrow_schema = std::sync::Arc::new(arrow_schema::Schema::from(dataset.schema()));
        schema_to_buffer(&arrow_schema)
    }

    #[napi(
        catch_unwind,
        ts_args_type = "buf: Buffer, mode: string, progressCallback?: (progress: WriteProgressInfo) => void, allowExternalBlobOutsideBases?: boolean, retries?: number"
    )]
    pub async fn add(
        &self,
        buf: Buffer,
        mode: String,
        progress_callback: Option<ProgressFn>,
        allow_external_blob_outside_bases: Option<bool>,
        retries: Option<u32>,
    ) -> napi::Result<AddResult> {
        let reader = ipc_file_to_batches(buf.to_vec())
            .map_err(|e| napi::Error::from_reason(format!("Failed to read IPC file: {}", e)))?;
        let schema = reader.schema();
        let mut batches = reader
            .into_iter()
            .map(|batch| {
                batch.map_err(|e| {
                    napi::Error::from_reason(format!(
                        "Failed to read record batch from IPC file: {}",
                        e
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // Input without rows has no batches, and an empty Vec would lose its schema.
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(schema));
        }
        let mut op = self.inner_ref()?.add(batches);
        if let Some(retries) = retries {
            let retries = u8::try_from(retries)
                .map_err(|_| napi::Error::from_reason("retries must be between 0 and 255"))?;
            op = op.retries(retries);
        }

        op = op.mode(parse_add_mode(&mode)?);

        op = op
            .allow_external_blob_outside_bases(allow_external_blob_outside_bases.unwrap_or(false));

        if let Some(tsfn) = progress_callback {
            op = op.progress(move |p| {
                // NonBlocking: dispatch onto the JS event loop without
                // blocking the writer thread.  With napi-rs's default
                // unbounded queue, events are not dropped — a slow JS
                // callback will just queue them.
                tsfn.call(
                    WriteProgressInfo::from(p),
                    ThreadsafeFunctionCallMode::NonBlocking,
                );
            });
        }

        let res = op.execute().await.default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn count_rows(
        &self,
        filter: Option<String>,
        options: Option<CountRowsOptions>,
    ) -> napi::Result<i64> {
        let options = options.unwrap_or_default();
        let mut count_options = lancedb::table::CountRowsOptions::new()
            .ignored_scalar_indices(options.ignored_scalar_indices.unwrap_or_default());
        count_options.use_scalar_index = options.use_scalar_index;
        self.inner_ref()?
            .count_rows_with_options(filter, count_options)
            .await
            .map(|val| val as i64)
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn delete(&self, predicate: String) -> napi::Result<DeleteResult> {
        let res = self.inner_ref()?.delete(&predicate).await.default_error()?;
        Ok(res.into())
    }

    #[allow(clippy::too_many_arguments)]
    #[napi(
        catch_unwind,
        ts_args_type = "index: Index | undefined | null, column: string, replace?: boolean | undefined | null, waitTimeoutS?: number | undefined | null, name?: string | undefined | null, train?: boolean | undefined | null, existOk?: boolean | undefined | null, progress?: (event: IndexBuildProgressInfo) => void"
    )]
    pub async fn create_index(
        &self,
        index: Option<&Index>,
        column: String,
        replace: Option<bool>,
        wait_timeout_s: Option<i64>,
        name: Option<String>,
        train: Option<bool>,
        exist_ok: Option<bool>,
        progress: Option<IndexProgressFn>,
    ) -> napi::Result<()> {
        let lancedb_index = if let Some(index) = index {
            index.consume()?
        } else {
            lancedb::index::Index::Auto
        };
        let mut builder = self.inner_ref()?.create_index(&[column], lancedb_index);
        if let Some(replace) = replace {
            builder = builder.replace(replace);
        }
        if let Some(timeout) = wait_timeout_s {
            let timeout = u64::try_from(timeout).map_err(|_| {
                convert_error(&lancedb::Error::InvalidInput {
                    message: "waitTimeoutSeconds must be a non-negative integer".into(),
                })
            })?;
            builder = builder.wait_timeout(std::time::Duration::from_secs(timeout));
        }
        if let Some(name) = name {
            builder = builder.name(name);
        }
        if let Some(train) = train {
            builder = builder.train(train);
        }
        if let Some(exist_ok) = exist_ok {
            builder = builder.exist_ok(exist_ok);
        }
        if let Some(progress) = progress {
            builder = builder.progress(Arc::new(JsIndexBuildProgress::new(progress)));
        }
        builder.execute().await.default_error()
    }

    #[allow(clippy::too_many_arguments)]
    #[napi(
        catch_unwind,
        ts_args_type = "index: Index | undefined | null, column: string, replace?: boolean | undefined | null, waitTimeoutS?: number | undefined | null, name?: string | undefined | null, train?: boolean | undefined | null, existOk?: boolean | undefined | null, progress?: (event: IndexBuildProgressInfo) => void"
    )]
    pub async fn create_index_async(
        &self,
        index: Option<&Index>,
        column: String,
        replace: Option<bool>,
        wait_timeout_s: Option<i64>,
        name: Option<String>,
        train: Option<bool>,
        exist_ok: Option<bool>,
        progress: Option<IndexProgressFn>,
    ) -> napi::Result<crate::job::Job> {
        let lancedb_index = if let Some(index) = index {
            index.consume()?
        } else {
            lancedb::index::Index::Auto
        };
        let mut builder = self.inner_ref()?.create_index(&[column], lancedb_index);
        if let Some(replace) = replace {
            builder = builder.replace(replace);
        }
        if let Some(timeout) = wait_timeout_s {
            let timeout = u64::try_from(timeout).map_err(|_| {
                convert_error(&lancedb::Error::InvalidInput {
                    message: "waitTimeoutSeconds must be a non-negative integer".into(),
                })
            })?;
            builder = builder.wait_timeout(std::time::Duration::from_secs(timeout));
        }
        if let Some(name) = name {
            builder = builder.name(name);
        }
        if let Some(train) = train {
            builder = builder.train(train);
        }
        if let Some(exist_ok) = exist_ok {
            builder = builder.exist_ok(exist_ok);
        }
        if let Some(progress) = progress {
            builder = builder.progress(Arc::new(JsIndexBuildProgress::new(progress)));
        }
        let job = builder.execute_async().await.default_error()?;
        Ok(crate::job::Job::new(job))
    }

    #[napi(catch_unwind)]
    pub async fn drop_index(&self, index_name: String) -> napi::Result<()> {
        self.inner_ref()?
            .drop_index(&index_name)
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn prewarm_index(&self, index_name: String) -> napi::Result<()> {
        self.inner_ref()?
            .prewarm_index(&index_name)
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn prewarm_data(&self, columns: Option<Vec<String>>) -> napi::Result<()> {
        self.inner_ref()?
            .prewarm_data(columns)
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn prewarm_data_async(
        &self,
        options: Option<PrewarmDataOptions>,
    ) -> napi::Result<crate::job::Job> {
        let options = options
            .map(PrewarmDataOptions::into_options)
            .transpose()?
            .unwrap_or_default();
        let job = self
            .inner_ref()?
            .prewarm_data_async(options)
            .await
            .default_error()?;
        Ok(crate::job::Job::new_typed(job))
    }

    #[napi(catch_unwind)]
    pub async fn explain_prewarm_data(
        &self,
        options: Option<PrewarmDataOptions>,
    ) -> napi::Result<serde_json::Value> {
        let options = options
            .map(PrewarmDataOptions::into_options)
            .transpose()?
            .unwrap_or_default();
        let plan = self
            .inner_ref()?
            .explain_prewarm_data(options)
            .await
            .default_error()?;
        serde_json::to_value(plan).map_err(|error| napi::Error::from_reason(error.to_string()))
    }

    #[napi(catch_unwind)]
    pub async fn wait_for_index(&self, index_names: Vec<String>, timeout_s: i64) -> Result<()> {
        let timeout = u64::try_from(timeout_s)
            .map(std::time::Duration::from_secs)
            .map_err(|_| {
                convert_error(&lancedb::Error::InvalidInput {
                    message: "timeoutSeconds must be a non-negative integer".into(),
                })
            })?;
        let index_names: Vec<&str> = index_names.iter().map(|s| s.as_str()).collect();
        let slice: &[&str] = &index_names;

        self.inner_ref()?
            .wait_for_index(slice, timeout)
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn stats(&self) -> Result<TableStatistics> {
        let stats = self.inner_ref()?.stats().await.default_error()?;
        Ok(stats.into())
    }

    #[napi(catch_unwind)]
    pub async fn initial_storage_options(&self) -> napi::Result<Option<HashMap<String, String>>> {
        Ok(self.inner_ref()?.initial_storage_options().await)
    }

    #[napi(catch_unwind)]
    pub async fn latest_storage_options(&self) -> napi::Result<Option<HashMap<String, String>>> {
        self.inner_ref()?
            .latest_storage_options()
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn update(
        &self,
        only_if: Option<String>,
        columns: Vec<(String, String)>,
    ) -> napi::Result<UpdateResult> {
        let mut op = self.inner_ref()?.update();
        if let Some(only_if) = only_if {
            op = op.only_if(only_if);
        }
        for (column_name, value) in columns {
            op = op.column(column_name, value);
        }
        let res = op.execute().await.default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub fn query(&self) -> napi::Result<Query> {
        Ok(Query::new(self.inner_ref()?.query()))
    }

    /// Whether this handle reads an in-process dataset.
    #[napi]
    pub fn is_native(&self) -> napi::Result<bool> {
        Ok(self.inner_ref()?.as_native().is_some())
    }

    /// Constrain deferred blob reads by the producing query response.
    #[napi(catch_unwind)]
    pub async fn query_snapshot_with_identity(
        &self,
        version: String,
        identity: String,
    ) -> napi::Result<Self> {
        // Keep u64 query versions exact across the JavaScript boundary.
        let version = version
            .parse::<u64>()
            .map_err(|_| napi::Error::from_reason("Invalid query snapshot version"))?;
        let snapshot = self
            .inner_ref()?
            .query_snapshot_with_identity(version, &identity)
            .await
            .default_error()?;
        Ok(Self::new(snapshot))
    }

    /// Return a read-only table handle pinned to the current query revision.
    #[napi(catch_unwind)]
    pub async fn query_snapshot(&self) -> napi::Result<Self> {
        let snapshot = self.inner_ref()?.query_snapshot().await.default_error()?;
        Ok(Self::new(snapshot))
    }

    #[napi(catch_unwind)]
    pub fn take_offsets(
        &self,
        offsets: Vec<i64>,
        preserve_order: Option<bool>,
    ) -> napi::Result<TakeQuery> {
        let query = self.inner_ref()?.take_offsets(parse_offsets(offsets)?);
        let query = if preserve_order.unwrap_or(false) {
            query.preserve_order()
        } else {
            query
        };
        Ok(TakeQuery::new(query))
    }

    #[napi(catch_unwind)]
    pub fn take_row_ids(&self, row_ids: Vec<BigInt>) -> napi::Result<TakeQuery> {
        Ok(TakeQuery::new(
            self.inner_ref()?.take_row_ids(
                row_ids
                    .into_iter()
                    .map(|id| {
                        let (negative, value, lossless) = id.get_u64();
                        if negative {
                            Err(napi::Error::from_reason(
                                "Row id cannot be negative".to_string(),
                            ))
                        } else if !lossless {
                            Err(napi::Error::from_reason(
                                "Row id is too large to fit in u64".to_string(),
                            ))
                        } else {
                            Ok(value)
                        }
                    })
                    .collect::<Result<Vec<_>>>()?,
            ),
        ))
    }

    #[napi(catch_unwind)]
    pub async fn blob_columns(&self) -> napi::Result<Vec<String>> {
        self.inner_ref()?.blob_columns().await.default_error()
    }

    #[napi(catch_unwind)]
    pub async fn add_bases(&self, bases: Vec<BasePath>) -> napi::Result<()> {
        let bases = bases
            .into_iter()
            .map(|base| {
                let id = validate_base_id(base.id)?;
                Ok(lancedb::BasePath::new(
                    id.unwrap_or_default(),
                    base.path,
                    base.name,
                    base.is_dataset_root.unwrap_or_default(),
                ))
            })
            .collect::<napi::Result<Vec<_>>>()?;
        self.inner_ref()?.add_bases(bases).await.default_error()
    }

    #[napi(catch_unwind)]
    pub async fn list_bases(&self) -> napi::Result<Vec<BasePath>> {
        let bases = self.inner_ref()?.list_bases().await.default_error()?;
        Ok(bases
            .into_iter()
            .map(|base| BasePath {
                path: base.path,
                name: base.name,
                is_dataset_root: Some(base.is_dataset_root),
                id: Some(f64::from(base.id)),
            })
            .collect())
    }

    #[napi(catch_unwind)]
    pub fn fetch_blobs<'env>(
        &self,
        env: &'env Env,
        column: String,
        row_ids: Vec<BigInt>,
        signal: Option<AbortSignal>,
    ) -> napi::Result<PromiseRaw<'env, Vec<Option<Buffer>>>> {
        let row_ids = parse_row_ids(row_ids)?;
        let table = self.inner_ref()?.clone();
        spawn_abortable(env, signal, async move {
            let array = table
                .fetch_blobs(column.as_str(), &row_ids)
                .await
                .default_error()?;
            copy_blob_buffers(array)
        })
    }

    #[napi(catch_unwind)]
    pub fn fetch_blob_ranges<'env>(
        &self,
        env: &'env Env,
        column: String,
        requests: Vec<BlobRangeRequest>,
        signal: Option<AbortSignal>,
    ) -> napi::Result<PromiseRaw<'env, Vec<Option<Buffer>>>> {
        let mut ranges = Vec::new();
        ranges.try_reserve_exact(requests.len()).map_err(|error| {
            napi::Error::from_reason(format!("cannot allocate blob range requests: {error}"))
        })?;
        for request in requests {
            ranges.push(request.parse()?);
        }
        let table = self.inner_ref()?.clone();
        spawn_abortable(env, signal, async move {
            let array = table
                .fetch_blob_ranges(column.as_str(), ranges)
                .await
                .default_error()?;
            copy_blob_buffers(array)
        })
    }

    #[napi(catch_unwind)]
    pub fn fetch_blob_files<'env>(
        &self,
        env: &'env Env,
        column: String,
        row_ids: Vec<BigInt>,
        signal: Option<AbortSignal>,
    ) -> napi::Result<PromiseRaw<'env, Vec<Option<BlobFile>>>> {
        let row_ids = parse_row_ids(row_ids)?;
        let table = self.inner_ref()?.clone();
        spawn_abortable(env, signal, async move {
            let files = table
                .fetch_blob_files(column.as_str(), &row_ids)
                .await
                .default_error()?;
            Ok(files
                .into_iter()
                .map(|file| file.map(BlobFile::new))
                .collect())
        })
    }

    #[napi(catch_unwind)]
    pub fn take_blob_files<'env>(
        &self,
        env: &'env Env,
        column: String,
        offsets: Vec<i64>,
        signal: Option<AbortSignal>,
    ) -> napi::Result<PromiseRaw<'env, Vec<Option<BlobFile>>>> {
        let offsets = parse_offsets(offsets)?;
        let table = self.inner_ref()?.clone();
        spawn_abortable(env, signal, async move {
            let files = table
                .take_blob_files(column.as_str(), &offsets)
                .await
                .default_error()?;
            Ok(files
                .into_iter()
                .map(|file| file.map(BlobFile::new))
                .collect())
        })
    }

    #[napi(catch_unwind)]
    pub fn open_blob_file<'env>(
        &self,
        env: &'env Env,
        descriptor: BlobDescriptorInput,
        signal: Option<AbortSignal>,
    ) -> napi::Result<PromiseRaw<'env, BlobFile>> {
        let descriptor = descriptor.into_descriptor()?;
        let table = self.inner_ref()?.clone();
        spawn_abortable(env, signal, async move {
            let file = table.open_blob_file(&descriptor).await.default_error()?;
            Ok(BlobFile::new(file))
        })
    }

    #[napi(catch_unwind)]
    pub fn vector_search(&self, vector: Float32Array) -> napi::Result<VectorQuery> {
        self.query()?.nearest_to(vector)
    }

    #[napi(catch_unwind)]
    pub async fn add_columns(
        &self,
        transforms: Vec<AddColumnsSql>,
    ) -> napi::Result<AddColumnsResult> {
        let transforms = transforms
            .into_iter()
            .map(|sql| (sql.name, sql.value_sql))
            .collect::<Vec<_>>();
        let transforms = NewColumnTransform::SqlExpressions(transforms);
        let res = self
            .inner_ref()?
            .add_columns()
            .transform(transforms)
            .execute()
            .await
            .default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn add_computed_columns(
        &self,
        columns: Vec<AddColumnsSql>,
        output_group: Option<bool>,
    ) -> napi::Result<AddColumnsResult> {
        let table = self.inner_ref()?;
        let mut builder = table.add_columns();
        for column in columns {
            builder = builder.computed(column.name, column.value_sql);
        }
        if output_group.unwrap_or(false) {
            builder = builder.output_group();
        }
        let res = builder.execute().await.default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn refresh_column(
        &self,
        column: String,
        options: Option<RefreshColumnOptions>,
    ) -> napi::Result<RefreshColumnResult> {
        let options = options.unwrap_or_default().try_into()?;
        let res = self
            .inner_ref()?
            .refresh_column_with_options(column, options)
            .await
            .default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn refresh_column_async(
        &self,
        column: String,
        options: Option<RefreshColumnOptions>,
        recovery: Option<FunctionRecoveryOptions>,
    ) -> napi::Result<crate::job::Job> {
        let mut options: lancedb::table::RefreshColumnOptions =
            options.unwrap_or_default().try_into()?;
        let typed_result = recovery.is_some();
        if let Some(recovery) = recovery {
            recovery.apply(&mut options)?;
        }
        let job = self
            .inner_ref()?
            .refresh_column_async_with_options(column, options)
            .await
            .default_error()?;
        Ok(if typed_result {
            crate::job::Job::new_typed(job)
        } else {
            crate::job::Job::new(job)
        })
    }

    #[napi(catch_unwind)]
    pub async fn resume_refresh(&self, job_id: String) -> napi::Result<crate::job::Job> {
        let job = self
            .inner_ref()?
            .resume_refresh(job_id)
            .await
            .default_error()?;
        Ok(crate::job::Job::new_typed(job))
    }

    #[napi(catch_unwind)]
    pub async fn function_errors(
        &self,
        options: Option<FunctionErrorsOptions>,
    ) -> napi::Result<FunctionErrors> {
        let options = options.unwrap_or_default();
        let request = lancedb::function::FunctionErrorsRequest {
            history: options.history.unwrap_or_default(),
            job_id: options.job_id,
            column: options.column,
            limit: function_listing_limit(options.limit)?,
            page_token: options.page_token,
        };
        let errors = self
            .inner_ref()?
            .function_errors(request)
            .await
            .default_error()?;
        Ok(errors.into())
    }

    #[napi(catch_unwind)]
    pub async fn quarantine_function_errors(
        &self,
        column: String,
        options: Option<FunctionQuarantineOptions>,
    ) -> napi::Result<f64> {
        let options = options.unwrap_or_default();
        let options = lancedb::function::FunctionQuarantineOptions {
            quarantined: options.quarantined.unwrap_or(true),
            job_id: options.job_id,
            error_type: options.error_type,
            after_attempts: positive_u32(options.after_attempts, "afterAttempts")?,
        };
        let affected = self
            .inner_ref()?
            .quarantine_function_errors(&column, options)
            .await
            .default_error()?;
        Ok(affected as f64)
    }

    #[napi(catch_unwind)]
    pub async fn function_provenance(
        &self,
        column: String,
        options: Option<FunctionProvenanceOptions>,
    ) -> napi::Result<FunctionProvenance> {
        let options = options.unwrap_or_default();
        let version = match options.version {
            None => None,
            Some(Either::A(number)) => Some(positive_safe_integer(number, "version")?),
            Some(Either::B(bigint)) => {
                let (negative, value, lossless) = bigint.get_u64();
                if negative || !lossless || value == 0 {
                    return Err(napi::Error::from_reason(
                        "version must be a positive lossless u64 bigint",
                    ));
                }
                Some(value)
            }
        };
        let options = lancedb::function::FunctionProvenanceOptions {
            version,
            row_ids: options.row_ids.map(parse_row_ids).transpose()?,
        };
        let provenance = self
            .inner_ref()?
            .function_provenance(&column, options)
            .await
            .default_error()?;
        Ok(FunctionProvenance {
            records: provenance.records.into_iter().map(Into::into).collect(),
        })
    }

    #[napi(catch_unwind)]
    pub async fn function_column_statuses(
        &self,
        column: Option<String>,
    ) -> napi::Result<Vec<FunctionColumnStatus>> {
        let statuses = self
            .inner_ref()?
            .function_column_statuses(column.as_deref())
            .await
            .default_error()?;
        Ok(statuses.into_iter().map(Into::into).collect())
    }

    #[napi(catch_unwind)]
    pub async fn function_column_status(
        &self,
        column: String,
    ) -> napi::Result<FunctionColumnStatus> {
        let status = self
            .inner_ref()?
            .function_column_status(&column)
            .await
            .default_error()?;
        Ok(status.into())
    }

    #[napi(catch_unwind)]
    pub async fn wait_for_function_column(
        &self,
        column: String,
        timeout_seconds: Option<i64>,
    ) -> napi::Result<FunctionColumnStatus> {
        let timeout = timeout_seconds
            .map(|seconds| {
                u64::try_from(seconds)
                    .map(std::time::Duration::from_secs)
                    .map_err(|_| {
                        napi::Error::from_reason("timeoutSeconds must be a non-negative integer")
                    })
            })
            .transpose()?;
        let status = self
            .inner_ref()?
            .wait_for_function_column(&column, timeout)
            .await
            .default_error()?;
        Ok(status.into())
    }

    #[napi(catch_unwind)]
    #[allow(clippy::too_many_arguments)]
    pub async fn refresh_materialized_view(
        &self,
        source_version: Option<i64>,
        full: Option<bool>,
        total_cpu_millis: Option<f64>,
        total_memory_bytes: Option<f64>,
        total_gpu_count: Option<f64>,
        gpu_class: Option<String>,
        gpu_count: Option<f64>,
    ) -> napi::Result<RefreshMaterializedViewResult> {
        let view = lancedb::MaterializedView::from_table(self.inner_ref()?.clone())
            .await
            .default_error()?;
        let mut builder = view.refresh().full(full.unwrap_or(false));
        if let Some(version) = source_version {
            let version = u64::try_from(version).map_err(|_| {
                napi::Error::from_reason("sourceVersion must be a non-negative integer")
            })?;
            builder = builder.source_version(version);
        }
        let resources: lancedb::table::RefreshColumnOptions = RefreshColumnOptions {
            total_cpu_millis,
            total_memory_bytes,
            total_gpu_count,
            gpu_class,
            gpu_count,
            ..Default::default()
        }
        .try_into()?;
        if let Some(value) = resources.total_cpu_millis {
            builder = builder.total_cpu_millis(value);
        }
        if let Some(value) = resources.total_memory_bytes {
            builder = builder.total_memory_bytes(value);
        }
        if let Some(value) = resources.total_gpu_count {
            builder = builder.total_gpu_count(value);
        }
        if let Some(value) = resources.gpu_class {
            builder = builder.gpu_class(value);
        }
        if let Some(value) = resources.gpu_count {
            builder = builder.gpu_count(value);
        }
        let result = builder.execute().await.default_error()?;
        Ok(result.into())
    }

    #[napi(catch_unwind)]
    pub async fn materialized_view_definition(&self) -> napi::Result<String> {
        let inner = self.inner_ref()?.clone();
        let view = lancedb::MaterializedView::from_table(inner)
            .await
            .default_error()?;
        Ok(lancedb::materialized_view::definition_metadata_from_sql(
            view.definition_sql(),
        ))
    }

    /// Attach precomputed Arrow columns in the storage scan order of the live rows.
    #[napi(catch_unwind)]
    pub async fn add_columns_from_data(&self, buf: Buffer) -> napi::Result<AddColumnsResult> {
        let reader = ipc_file_to_batches(buf.to_vec()).default_error()?;
        let schema = reader.schema();
        // A trailing empty batch adds no rows, but the transform treats it as surplus input.
        let reader = arrow_array::RecordBatchIterator::new(
            reader.filter(|batch| !batch.as_ref().is_ok_and(|batch| batch.num_rows() == 0)),
            schema,
        );
        let result = self
            .inner_ref()?
            .add_columns()
            .transform(NewColumnTransform::Reader(Box::new(reader)))
            .execute()
            .await
            .default_error()?;
        Ok(result.into())
    }

    #[napi(catch_unwind)]
    pub async fn add_columns_with_schema(
        &self,
        schema_buf: Buffer,
    ) -> napi::Result<AddColumnsResult> {
        let schema = ipc_file_to_schema(schema_buf.to_vec())
            .map_err(|e| napi::Error::from_reason(format!("Failed to read IPC schema: {}", e)))?;

        let transforms = NewColumnTransform::AllNulls(schema);
        let res = self
            .inner_ref()?
            .add_columns()
            .transform(transforms)
            .execute()
            .await
            .default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn alter_columns(
        &self,
        alterations: Vec<ColumnAlteration>,
    ) -> napi::Result<AlterColumnsResult> {
        for alteration in &alterations {
            if alteration.rename.is_none()
                && alteration.nullable.is_none()
                && alteration.data_type.is_none()
            {
                return Err(napi::Error::from_reason(
                    "Alteration must have a 'rename', 'dataType', or 'nullable' field.",
                ));
            }
        }
        let alterations = alterations
            .into_iter()
            .map(LanceColumnAlteration::try_from)
            .collect::<std::result::Result<Vec<_>, String>>()
            .map_err(napi::Error::from_reason)?;

        let res = self
            .inner_ref()?
            .alter_columns(&alterations)
            .await
            .default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn update_field_metadata(
        &self,
        updates: Vec<FieldMetadataUpdate>,
    ) -> napi::Result<UpdateFieldMetadataResult> {
        let updates = updates
            .into_iter()
            .map(LanceFieldMetadataUpdate::from)
            .collect::<Vec<_>>();
        let res = self
            .inner_ref()?
            .update_field_metadata(&updates)
            .await
            .default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn drop_columns(&self, columns: Vec<String>) -> napi::Result<DropColumnsResult> {
        let col_refs = columns.iter().map(String::as_str).collect::<Vec<_>>();
        let res = self
            .inner_ref()?
            .drop_columns(&col_refs)
            .await
            .default_error()?;
        Ok(res.into())
    }

    #[napi(catch_unwind)]
    pub async fn set_unenforced_primary_key(&self, columns: Vec<String>) -> napi::Result<()> {
        self.inner_ref()?
            .set_unenforced_primary_key(columns)
            .await
            .default_error()
    }

    #[napi(catch_unwind, js_name = "enableRTE")]
    pub async fn enable_rte(&self, spec: RTEWriteSpec) -> napi::Result<()> {
        let native_spec = lancedb::table::RTEWriteSpec::try_from(spec)?;
        self.inner_ref()?
            .enable_rte(native_spec)
            .await
            .default_error()
    }

    #[napi(catch_unwind, js_name = "disableRTE")]
    pub async fn disable_rte(&self) -> napi::Result<()> {
        self.inner_ref()?.disable_rte().await.default_error()
    }

    #[napi(catch_unwind, js_name = "getRTESpec")]
    pub async fn get_rte_spec(&self) -> napi::Result<Option<RTEWriteSpec>> {
        let spec = self.inner_ref()?.get_rte_spec().await.default_error()?;
        Ok(spec.map(RTEWriteSpec::from))
    }

    #[napi(catch_unwind, ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn get_table_overrides(&self) -> napi::Result<serde_json::Value> {
        self.inner_ref()?
            .get_table_overrides()
            .await
            .default_error()
    }

    #[napi(
        catch_unwind,
        ts_args_type = "overrides: Record<string, unknown>",
        ts_return_type = "Promise<Record<string, unknown>>"
    )]
    pub async fn update_table_overrides(
        &self,
        overrides: serde_json::Value,
    ) -> napi::Result<serde_json::Value> {
        self.inner_ref()?
            .update_table_overrides(overrides)
            .await
            .default_error()
    }

    #[napi(catch_unwind, ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn reset_table_overrides(&self) -> napi::Result<serde_json::Value> {
        self.inner_ref()?
            .reset_table_overrides()
            .await
            .default_error()
    }

    #[napi(catch_unwind, js_name = "closeRTEWriters")]
    pub async fn close_rte_writers(&self) -> napi::Result<()> {
        self.inner_ref()?.close_rte_writers().await.default_error()
    }

    #[napi(catch_unwind, js_name = "flushRTE")]
    pub async fn flush_rte(&self) -> napi::Result<()> {
        self.inner_ref()?.flush_rte().await.default_error()
    }

    #[napi(catch_unwind, js_name = "compactRTE")]
    pub async fn compact_rte(&self) -> napi::Result<()> {
        self.inner_ref()?.compact_rte().await.default_error()
    }

    #[napi(catch_unwind, js_name = "checkpointRTE")]
    pub async fn checkpoint_rte(&self) -> napi::Result<()> {
        self.inner_ref()?.checkpoint_rte().await.default_error()
    }

    #[napi(catch_unwind, js_name = "getRTEStats")]
    pub async fn get_rte_stats(
        &self,
        include_sstable_rows: bool,
    ) -> napi::Result<Option<RTEStats>> {
        let stats = self
            .inner_ref()?
            .get_rte_stats(include_sstable_rows)
            .await
            .default_error()?;
        Ok(stats.map(RTEStats::from))
    }

    #[napi(catch_unwind)]
    pub async fn version(&self) -> napi::Result<i64> {
        self.inner_ref()?
            .version()
            .await
            .map(|val| val as i64)
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn checkout_current(&self) -> napi::Result<Self> {
        let table = self.inner_ref()?.checkout_current().await.default_error()?;
        Ok(Self::new(table))
    }

    #[napi(catch_unwind)]
    pub async fn checkout(&self, version: i64) -> napi::Result<()> {
        self.inner_ref()?
            .checkout(version as u64)
            .await
            .default_error()
    }

    /// Check out the table as of a JavaScript `Date`, given in milliseconds.
    #[napi(catch_unwind)]
    pub async fn checkout_as_of(&self, timestamp_ms: i64) -> napi::Result<()> {
        // Version timestamps are finer than milliseconds and a `Date` drops the
        // rest, so include the whole millisecond. Without this, a version's own
        // reported timestamp would select the version before it.
        let cutoff = DateTime::from_timestamp_millis(timestamp_ms)
            .and_then(|start| start.checked_add_signed(TimeDelta::nanoseconds(999_999)))
            .ok_or_else(|| {
                napi::Error::from_reason(format!(
                    "checkout timestamp is out of range: {timestamp_ms}"
                ))
            })?;
        self.inner_ref()?
            .checkout_as_of(cutoff)
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn checkout_tag(&self, tag: String) -> napi::Result<()> {
        self.inner_ref()?
            .checkout_tag(tag.as_str())
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn checkout_latest(&self) -> napi::Result<()> {
        self.inner_ref()?.checkout_latest().await.default_error()
    }

    /// Compare two persisted versions or same-branch tags.
    #[napi(catch_unwind)]
    pub async fn delta(
        &self,
        from_version: DeltaRef,
        to_version: Option<DeltaRef>,
    ) -> napi::Result<TableDelta> {
        let from = from_version.into_delta_ref()?;
        let to = to_version.map(DeltaRef::into_delta_ref).transpose()?;
        let delta = self.inner_ref()?.delta(from, to).await.default_error()?;
        Ok(TableDelta::new(delta))
    }

    /// Read the transaction that produced one persisted version.
    #[napi(catch_unwind)]
    pub async fn version_transaction(&self, version: BigInt) -> napi::Result<VersionTransaction> {
        let (negative, version, lossless) = version.get_u64();
        if negative || !lossless {
            return Err(napi::Error::from_reason(
                "version must be a non-negative lossless u64",
            ));
        }
        let record = self
            .inner_ref()?
            .version_transaction(version)
            .await
            .default_error()?;
        Ok(VersionTransaction {
            version: record.version as i64,
            timestamp: record.timestamp.timestamp_micros(),
            transaction: record.transaction.map(TableDeltaTransaction::from),
        })
    }

    #[napi(catch_unwind)]
    pub async fn list_versions(&self) -> napi::Result<Vec<Version>> {
        self.inner_ref()?
            .list_versions()
            .await
            .map(|versions| {
                versions
                    .iter()
                    .map(|version| Version {
                        version: version.version as i64,
                        timestamp: version.timestamp.timestamp_micros(),
                        metadata: version
                            .metadata
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                    })
                    .collect()
            })
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn restore(&self) -> napi::Result<()> {
        self.inner_ref()?.restore().await.default_error()
    }

    #[napi(catch_unwind)]
    pub async fn tags(&self) -> napi::Result<Tags> {
        Ok(Tags {
            inner: self.inner_ref()?.clone(),
        })
    }

    #[napi(catch_unwind)]
    pub async fn branches(&self) -> napi::Result<Branches> {
        Ok(Branches {
            inner: self.inner_ref()?.clone(),
        })
    }

    /// The branch this handle is scoped to, or `null` for the main branch.
    #[napi]
    pub fn current_branch(&self) -> napi::Result<Option<String>> {
        Ok(self.inner_ref()?.current_branch())
    }

    #[napi(catch_unwind)]
    pub async fn explain_cleanup(
        &self,
        min_age_seconds: Option<f64>,
    ) -> napi::Result<serde_json::Value> {
        let plan = self
            .inner_ref()?
            .explain_cleanup(parse_cleanup_options(min_age_seconds)?)
            .await
            .default_error()?;
        serde_json::to_value(plan).map_err(|error| napi::Error::from_reason(error.to_string()))
    }

    #[napi(catch_unwind)]
    pub async fn cleanup_async(
        &self,
        min_age_seconds: Option<f64>,
    ) -> napi::Result<crate::job::Job> {
        let options = parse_cleanup_options(min_age_seconds)?;
        let job = self
            .inner_ref()?
            .cleanup_async(options)
            .await
            .default_error()?;
        Ok(crate::job::Job::new_typed(job))
    }

    #[napi(catch_unwind)]
    pub async fn compact_async(
        &self,
        options: Option<CompactionOptions>,
    ) -> napi::Result<crate::job::Job> {
        let options = options
            .map(CompactionOptions::into_overrides)
            .transpose()?
            .unwrap_or_default();
        let job = self
            .inner_ref()?
            .compact_async(options)
            .await
            .default_error()?;
        Ok(crate::job::Job::new_typed(job))
    }

    #[napi(catch_unwind)]
    pub async fn optimize(
        &self,
        before_timestamp_ms: Option<i64>,
        delete_unverified: Option<bool>,
        compaction_options: Option<CompactionOptions>,
        index_options: Option<OptimizeIndicesOptions>,
    ) -> napi::Result<OptimizeStats> {
        let inner = self.inner_ref()?;

        let before_timestamp = before_timestamp_ms
            .map(|ms| {
                DateTime::from_timestamp_millis(ms).ok_or_else(|| {
                    napi::Error::from_reason(format!(
                        "cleanupOlderThan timestamp is out of range: {ms}"
                    ))
                })
            })
            .transpose()?;

        let stats = inner
            .optimize_with_options(
                compaction_options
                    .map(CompactionOptions::into_overrides)
                    .transpose()?
                    .unwrap_or_default(),
                None,
                before_timestamp,
                delete_unverified,
                index_options
                    .map(OptimizeIndicesOptions::into_options)
                    .transpose()?,
            )
            .await
            .default_error()?;
        let compaction_stats = stats.compaction.unwrap();
        let prune_stats = stats.prune.unwrap();
        Ok(OptimizeStats {
            compaction: CompactionStats {
                files_added: compaction_stats.files_added as i64,
                files_removed: compaction_stats.files_removed as i64,
                fragments_added: compaction_stats.fragments_added as i64,
                fragments_removed: compaction_stats.fragments_removed as i64,
            },
            prune: RemovalStats {
                bytes_removed: prune_stats.bytes_removed as i64,
                old_versions_removed: prune_stats.old_versions as i64,
            },
        })
    }

    #[napi(catch_unwind)]
    pub async fn optimize_indices(
        &self,
        options: Option<OptimizeIndicesOptions>,
    ) -> napi::Result<()> {
        self.inner_ref()?
            .optimize_indices(options.unwrap_or_default().into_options()?)
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn list_indices(&self) -> napi::Result<Vec<IndexConfig>> {
        Ok(self
            .inner_ref()?
            .list_indices()
            .await
            .default_error()?
            .into_iter()
            .map(IndexConfig::from)
            .collect::<Vec<_>>())
    }

    #[napi(catch_unwind)]
    pub async fn tokenize(
        &self,
        query: String,
        column: Option<String>,
        index_name: Option<String>,
    ) -> napi::Result<Vec<FtsToken>> {
        let table = self.inner_ref()?;
        let tokens = match (column.as_deref(), index_name.as_deref()) {
            (Some(_), Some(_)) | (None, None) => {
                return Err(napi::Error::from_reason(
                    "Specify exactly one of 'column' or 'indexName'",
                ));
            }
            (Some(column), None) => table.tokenize_with_column(&query, column).await,
            (None, Some(index_name)) => table.tokenize(&query, index_name).await,
        }
        .default_error()?;
        Ok(tokens.into_iter().map(FtsToken::from).collect())
    }

    #[napi(catch_unwind)]
    pub async fn snippet_generator(
        &self,
        index_name: String,
        query: String,
        phrase: Option<bool>,
        max_chars: Option<u32>,
    ) -> napi::Result<NativeSnippetGenerator> {
        let table = self.inner_ref()?;
        let mut generator = table
            .snippet_generator(&index_name, &query)
            .await
            .default_error()?;
        if let Some(phrase) = phrase {
            generator = generator.phrase(phrase);
        }
        if let Some(max_chars) = max_chars {
            let max_chars = usize::try_from(max_chars).map_err(|_| {
                napi::Error::from_reason(format!(
                    "maxChars value {max_chars} does not fit in platform usize"
                ))
            })?;
            generator = generator.max_chars(max_chars);
        }
        Ok(NativeSnippetGenerator::new(generator))
    }

    #[napi(catch_unwind)]
    pub async fn index_stats(&self, index_name: String) -> napi::Result<Option<IndexStatistics>> {
        let tbl = self.inner_ref()?;
        let stats = tbl.index_stats(&index_name).await.default_error()?;
        Ok(stats.map(IndexStatistics::from))
    }

    #[napi(catch_unwind)]
    pub fn merge_insert(&self, on: Vec<String>) -> napi::Result<NativeMergeInsertBuilder> {
        let on: Vec<_> = on.iter().map(String::as_str).collect();
        let table = self.inner_ref()?;
        Ok(NativeMergeInsertBuilder::new(
            table.merge_insert(on.as_slice()),
            table.base_table().clone(),
        ))
    }

    #[napi(catch_unwind)]
    pub async fn uses_v2_manifest_paths(&self) -> napi::Result<bool> {
        self.inner_ref()?
            .as_native()
            .ok_or_else(|| lancedb::Error::NotSupported {
                message: "uses_v2_manifest_paths is not supported in LanceDB Enterprise.".into(),
            })
            .default_error()?
            .uses_v2_manifest_paths()
            .await
            .default_error()
    }

    #[napi(catch_unwind)]
    pub async fn migrate_manifest_paths_v2(&self) -> napi::Result<()> {
        self.inner_ref()?
            .as_native()
            .ok_or_else(|| lancedb::Error::NotSupported {
                message: "migrate_manifest_paths_v2 is not supported in LanceDB Enterprise.".into(),
            })
            .default_error()?
            .migrate_manifest_paths_v2()
            .await
            .default_error()
    }
}

/// A storage base registered on a table.
#[napi(object)]
pub struct BasePath {
    /// Full URI of the base.
    pub path: String,
    /// Optional alias.
    pub name: Option<String>,
    /// Whether the URI points to a dataset root. Defaults to false.
    pub is_dataset_root: Option<bool>,
    /// The base ID. Omit it when registering a base to let Lance assign one.
    pub id: Option<f64>,
}

#[napi(object)]
/// A description of an index currently configured on a column
pub struct IndexConfig {
    /// The name of the index
    pub name: String,
    /// The type of the index
    pub index_type: String,
    /// The columns in the index
    ///
    /// Currently this is always an array of size 1. In the future there may
    /// be more columns to represent composite indices.
    pub columns: Vec<String>,
    /// The UUID of the first segment of the index.
    ///
    /// `undefined` in LanceDB Enterprise, which does not yet surface this.
    pub index_uuid: Option<String>,
    /// The protobuf type URL, a precise type identifier for the index.
    ///
    /// `undefined` in LanceDB Enterprise.
    pub type_url: Option<String>,
    /// When the index was created.
    ///
    /// `undefined` in LanceDB Enterprise or indices created before timestamps were tracked.
    pub created_at: Option<DateTime<Utc>>,
    /// The number of rows indexed, across all segments.
    ///
    /// May be `undefined` in LanceDB Enterprise if the server does not report it.
    pub num_indexed_rows: Option<i64>,
    /// The number of rows not yet covered by this index.
    ///
    /// May be `undefined` in LanceDB Enterprise if the server does not report it.
    pub num_unindexed_rows: Option<i64>,
    /// The total size in bytes of all index files across all segments.
    ///
    /// `undefined` in LanceDB Enterprise or indices without size tracking.
    pub size_bytes: Option<i64>,
    /// The number of segments that make up the index.
    ///
    /// `undefined` in LanceDB Enterprise.
    pub num_segments: Option<i32>,
    /// The on-disk index format version.
    ///
    /// `undefined` in LanceDB Enterprise.
    pub index_version: Option<i32>,
    /// Index-type-specific details parsed as a JavaScript object.
    ///
    /// Falls back to a raw string if JSON parsing fails. `undefined` in
    /// LanceDB Enterprise or when details are unavailable.
    pub index_details: Option<serde_json::Value>,
}

impl From<lancedb::index::IndexConfig> for IndexConfig {
    fn from(value: lancedb::index::IndexConfig) -> Self {
        // A registered plugin's type is its display name, such as "MinHashLsh",
        // which `Debug` would render as `Custom("MinHashLsh")`.
        let index_type = match value.index_type {
            lancedb::index::IndexType::Custom(name) => name,
            index_type => format!("{index_type:?}"),
        };
        Self {
            index_type,
            columns: value.columns,
            name: value.name,
            index_uuid: value.index_uuid,
            type_url: value.type_url,
            created_at: value.created_at,
            num_indexed_rows: value.num_indexed_rows.map(|n| n as i64),
            num_unindexed_rows: value.num_unindexed_rows.map(|n| n as i64),
            size_bytes: value.size_bytes.map(|n| n as i64),
            num_segments: value.num_segments.map(|n| n as i32),
            index_version: value.index_version,
            index_details: value
                .index_details
                .map(|s| serde_json::from_str(&s).unwrap_or(serde_json::Value::String(s))),
        }
    }
}

#[napi(object)]
/// A token produced by the tokenizer configured on a full-text search index.
pub struct FtsToken {
    /// The token text after the index tokenizer has applied its filters.
    pub text: String,
    /// The token position used by full-text query matching.
    pub position: u32,
}

impl From<LanceDbFtsToken> for FtsToken {
    fn from(token: LanceDbFtsToken) -> Self {
        Self {
            text: token.text,
            position: token.position,
        }
    }
}

/// Specification enabling the realtime engine (RTE), which routes
/// `mergeInsert` through Lance's MemWAL LSM-style write path.
///
/// `specType` must be `"bucket"`, `"identity"`, or `"unsharded"`. For
/// `"bucket"`, `column` and `numBuckets` are required; for `"identity"`,
/// `column` is required.
#[napi(object, js_name = "RTEWriteSpec")]
#[derive(Clone, Debug)]
pub struct RTEWriteSpec {
    /// One of `"bucket"`, `"identity"`, or `"unsharded"`.
    pub spec_type: String,
    /// Bucket and identity variants: the sharding column.
    pub column: Option<String>,
    /// Bucket variant: the number of buckets, in `[1, 1024]`.
    pub num_buckets: Option<u32>,
    /// Indexes the RTE keeps up to date. Omitted resolves every
    /// maintainable index on install; an empty array means none.
    pub maintained_indexes: Option<Vec<String>>,
    /// Default `ShardWriter` configuration recorded in the MemWAL index.
    pub writer_config_defaults: Option<HashMap<String, String>>,
}

impl TryFrom<RTEWriteSpec> for lancedb::table::RTEWriteSpec {
    type Error = napi::Error;

    fn try_from(value: RTEWriteSpec) -> napi::Result<Self> {
        let writer_config_defaults = value.writer_config_defaults.unwrap_or_default();
        let spec = match value.spec_type.as_str() {
            "bucket" => {
                let column = value.column.ok_or_else(|| {
                    napi::Error::from_reason("RTEWriteSpec bucket requires `column`")
                })?;
                let num_buckets = value.num_buckets.ok_or_else(|| {
                    napi::Error::from_reason("RTEWriteSpec bucket requires `numBuckets`")
                })?;
                Self::bucket(column, num_buckets)
            }
            "identity" => {
                let column = value.column.ok_or_else(|| {
                    napi::Error::from_reason("RTEWriteSpec identity requires `column`")
                })?;
                Self::identity(column)
            }
            "unsharded" => Self::unsharded(),
            other => {
                return Err(napi::Error::from_reason(format!(
                    "RTEWriteSpec `specType` must be 'bucket', 'identity', or 'unsharded', got '{}'",
                    other
                )));
            }
        };
        Ok(spec
            .with_maintained_indexes(value.maintained_indexes)
            .with_writer_config_defaults(writer_config_defaults))
    }
}

impl From<lancedb::table::RTEWriteSpec> for RTEWriteSpec {
    fn from(spec: lancedb::table::RTEWriteSpec) -> Self {
        use lancedb::table::RTEWriteSpec as Native;
        match spec {
            Native::Bucket {
                column,
                num_buckets,
                maintained_indexes,
                writer_config_defaults,
            } => Self {
                spec_type: "bucket".to_string(),
                column: Some(column),
                num_buckets: Some(num_buckets),
                maintained_indexes,
                writer_config_defaults: Some(writer_config_defaults),
            },
            Native::Identity {
                column,
                maintained_indexes,
                writer_config_defaults,
            } => Self {
                spec_type: "identity".to_string(),
                column: Some(column),
                num_buckets: None,
                maintained_indexes,
                writer_config_defaults: Some(writer_config_defaults),
            },
            Native::Unsharded {
                maintained_indexes,
                writer_config_defaults,
            } => Self {
                spec_type: "unsharded".to_string(),
                column: None,
                num_buckets: None,
                maintained_indexes,
                writer_config_defaults: Some(writer_config_defaults),
            },
        }
    }
}

/// One SSTable.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct SsTableStats {
    /// The generation number. Increases as memtables are frozen into SSTables.
    pub generation: i64,
    /// On-disk size of the SSTable.
    pub bytes: i64,
    /// Present only when `includeSstableRows` was requested. Off by default
    /// because each count opens an uncached Lance dataset.
    pub rows: Option<i64>,
}

impl From<lancedb::table::SsTableStats> for SsTableStats {
    fn from(g: lancedb::table::SsTableStats) -> Self {
        Self {
            generation: g.generation as i64,
            bytes: g.bytes as i64,
            rows: g.rows.map(|r| r as i64),
        }
    }
}

/// One in-memory memtable.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct MemtableStats {
    /// The generation this memtable will become once frozen.
    pub generation: i64,
    /// Rows currently buffered.
    pub rows: i64,
    /// Estimated in-memory size.
    pub bytes: i64,
    /// Record batches currently buffered.
    pub batches: i64,
    /// Names of the indexes this memtable carries. An absent name is the whole
    /// answer to "why is my fresh-tier search on that column brute-force".
    pub indexes: Vec<String>,
}

impl From<lancedb::table::MemtableStats> for MemtableStats {
    fn from(m: lancedb::table::MemtableStats) -> Self {
        Self {
            generation: m.generation as i64,
            rows: m.rows as i64,
            bytes: m.bytes as i64,
            batches: m.batches as i64,
            indexes: m.indexes,
        }
    }
}

/// Live state of one table shard. A table is N table shards on one node; flattening to a
/// single number hides the one hot table shard that is usually why someone opened
/// this endpoint.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct TableShardStats {
    /// The id of this table shard.
    pub shard_id: String,
    /// `"Active"` or `"Sealed"` (drop-table 2PC in flight).
    pub status: String,
    /// Epoch of the writer that currently owns the shard.
    pub writer_epoch: i64,
    /// Version of the shard manifest these numbers were read from.
    pub manifest_version: i64,
    /// The generation the active memtable will become.
    pub current_generation: i64,
    /// WAL position replay resumes from.
    pub replay_after_wal_entry_position: i64,
    /// Highest WAL position the writer has seen. The difference against
    /// `replayAfterWalEntryPosition` is the WAL lag.
    pub wal_entry_position_last_seen: i64,
    /// SSTables not yet merged into the base table.
    pub sstables: Vec<SsTableStats>,
    /// Whether a pass owns this table shard's compaction latch right now. Says *a*
    /// driver is running, not *whose*, and the latch is held from dispatch —
    /// including while the pass queues for a pod-wide compactor permit. Read it
    /// as "do not pile on", never as "mine is progressing".
    pub compacting: bool,
    /// Oldest first, active last. Absent for a `"Sealed"` table shard, whose
    /// in-memory state is torn down.
    pub memtables: Option<Vec<MemtableStats>>,
}

impl From<lancedb::table::TableShardStats> for TableShardStats {
    fn from(b: lancedb::table::TableShardStats) -> Self {
        Self {
            shard_id: b.shard_id,
            status: b.status,
            writer_epoch: b.writer_epoch as i64,
            manifest_version: b.manifest_version as i64,
            current_generation: b.current_generation as i64,
            replay_after_wal_entry_position: b.replay_after_wal_entry_position as i64,
            wal_entry_position_last_seen: b.wal_entry_position_last_seen as i64,
            sstables: b.sstables.into_iter().map(Into::into).collect(),
            compacting: b.compacting,
            memtables: b
                .memtables
                .map(|ms| ms.into_iter().map(Into::into).collect()),
        }
    }
}

/// Live per-table-shard RTE state, as returned by `Table#getRTEStats`.
///
/// Nothing here is derived: sums and differences (total SSTable bytes, WAL lag) are
/// the caller's to compute.
#[napi(object, js_name = "RTEStats")]
#[derive(Clone, Debug)]
pub struct RTEStats {
    /// One entry per table shard backing this table.
    pub table_shards: Vec<TableShardStats>,
}

impl From<lancedb::table::RTEStats> for RTEStats {
    fn from(stats: lancedb::table::RTEStats) -> Self {
        Self {
            table_shards: stats.table_shards.into_iter().map(Into::into).collect(),
        }
    }
}

/// Statistics about a compaction operation.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct CompactionStats {
    /// The number of fragments removed
    pub fragments_removed: i64,
    /// The number of new, compacted fragments added
    pub fragments_added: i64,
    /// The number of data files removed
    pub files_removed: i64,
    /// The number of new, compacted data files added
    pub files_added: i64,
}

/// Statistics about a cleanup operation
#[napi(object)]
#[derive(Clone, Debug)]
pub struct RemovalStats {
    /// The number of bytes removed
    pub bytes_removed: i64,
    /// The number of old versions removed
    pub old_versions_removed: i64,
}

/// Statistics about an optimize operation
#[napi(object)]
#[derive(Clone, Debug)]
pub struct OptimizeStats {
    /// Statistics about the compaction operation
    pub compaction: CompactionStats,
    /// Statistics about the removal operation
    pub prune: RemovalStats,
}

/// Progress snapshot for a write operation, delivered to the JS callback
/// passed to `Table.add`.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct WriteProgressInfo {
    /// Number of rows written so far.
    pub output_rows: i64,
    /// Number of bytes written so far.
    pub output_bytes: i64,
    /// Total rows expected, if the input source reports it.
    /// Always set on the final callback (where `done` is `true`).
    pub total_rows: Option<i64>,
    /// Wall-clock seconds since monitoring started.
    pub elapsed_seconds: f64,
    /// Number of parallel write tasks currently in flight.
    pub active_tasks: i64,
    /// Total number of parallel write tasks (the write parallelism).
    pub total_tasks: i64,
    /// `true` for the final callback; `false` otherwise.
    pub done: bool,
}

impl From<&lancedb::table::write_progress::WriteProgress> for WriteProgressInfo {
    fn from(p: &lancedb::table::write_progress::WriteProgress) -> Self {
        Self {
            output_rows: p.output_rows() as i64,
            output_bytes: p.output_bytes() as i64,
            total_rows: p.total_rows().map(|n| n as i64),
            elapsed_seconds: p.elapsed().as_secs_f64(),
            active_tasks: p.active_tasks() as i64,
            total_tasks: p.total_tasks() as i64,
            done: p.done(),
        }
    }
}

type ProgressFn = ThreadsafeFunction<WriteProgressInfo, (), WriteProgressInfo, Status, false>;

///  A definition of a column alteration. The alteration changes the column at
/// `path` to have the new name `name`, to be nullable if `nullable` is true,
/// and to have the data type `data_type`. At least one of `rename` or `nullable`
/// must be provided.
#[napi(object)]
pub struct ColumnAlteration {
    /// The path to the column to alter. This is a dot-separated path to the column.
    /// If it is a top-level column then it is just the name of the column. If it is
    /// a nested column then it is the path to the column, e.g. "a.b.c" for a column
    /// `c` nested inside a column `b` nested inside a column `a`.
    pub path: String,
    /// The new name of the column. If not provided then the name will not be changed.
    /// This must be distinct from the names of all other columns in the table.
    pub rename: Option<String>,
    /// A new data type for the column. If not provided then the data type will not be changed.
    /// Changing data types is limited to casting to the same general type. For example, these
    /// changes are valid:
    /// * `int32` -> `int64` (integers)
    /// * `double` -> `float` (floats)
    /// * `string` -> `large_string` (strings)
    /// But these changes are not:
    /// * `int32` -> `double` (mix integers and floats)
    /// * `string` -> `int32` (mix strings and integers)
    pub data_type: Option<String>,
    /// Set the new nullability. Note that a nullable column cannot be made non-nullable.
    pub nullable: Option<bool>,
}

/// A per-field metadata update, addressed by dot-path. Merges into the field's
/// existing metadata by default; a `null` value deletes a key, and `replace`
/// swaps the field's entire metadata map.
#[napi(object)]
pub struct FieldMetadataUpdate {
    /// Dot-separated path to the field (e.g. "embedding" or "a.b.c").
    pub path: String,
    /// Metadata keys to set; a `null` value deletes that key.
    pub metadata: HashMap<String, Option<String>>,
    /// If true, replace the field's entire metadata map instead of merging.
    pub replace: Option<bool>,
}

impl From<FieldMetadataUpdate> for LanceFieldMetadataUpdate {
    fn from(js: FieldMetadataUpdate) -> Self {
        Self {
            path: js.path,
            metadata: js.metadata,
            replace: js.replace.unwrap_or(false),
        }
    }
}

impl TryFrom<ColumnAlteration> for LanceColumnAlteration {
    type Error = String;
    fn try_from(js: ColumnAlteration) -> std::result::Result<Self, Self::Error> {
        let ColumnAlteration {
            path,
            rename,
            nullable,
            data_type,
        } = js;
        let data_type = if let Some(data_type) = data_type {
            Some(
                lancedb::utils::string_to_datatype(&data_type)
                    .ok_or_else(|| format!("Invalid data type: {}", data_type))?,
            )
        } else {
            None
        };
        Ok(Self {
            path,
            rename,
            nullable,
            data_type,
        })
    }
}

/// A definition of a new column to add to a table.
#[napi(object)]
pub struct AddColumnsSql {
    /// The name of the new column.
    pub name: String,
    /// The values to populate the new column with, as a SQL expression.
    /// The expression can reference other columns in the table.
    pub value_sql: String,
}

#[napi(object)]
pub struct IndexStatistics {
    /// The number of rows indexed by the index
    pub num_indexed_rows: f64,
    /// The number of rows not indexed
    pub num_unindexed_rows: f64,
    /// The type of the index
    pub index_type: String,
    /// The type of the distance function used by the index. This is only
    /// present for vector indices. Scalar and full text search indices do
    /// not have a distance function.
    pub distance_type: Option<String>,
    /// The number of parts this index is split into.
    pub num_indices: Option<u32>,
}
impl From<lancedb::index::IndexStatistics> for IndexStatistics {
    fn from(value: lancedb::index::IndexStatistics) -> Self {
        Self {
            num_indexed_rows: value.num_indexed_rows as f64,
            num_unindexed_rows: value.num_unindexed_rows as f64,
            index_type: value.index_type.to_string(),
            distance_type: value.distance_type.map(|d| d.to_string()),
            num_indices: value.num_indices,
        }
    }
}

#[napi(object)]
pub struct TableStatistics {
    /// The total size, in bytes, of the table's data files, index files, and
    /// overlay files
    ///
    /// Read from the manifest, so this excludes deletion files and manifests.
    pub total_bytes: i64,

    /// The number of rows in the table
    pub num_rows: i64,

    /// The number of rows marked as deleted across all fragments of the table
    ///
    /// These rows are not included in `numRows`, but still occupy space on disk
    /// until the table is compacted, so a large value here indicates that the
    /// table should be optimized. Fragments in which every row was deleted are
    /// dropped outright, so their rows are not counted here.
    ///
    /// Absent (`undefined`) when the backend does not report deletion counts.
    pub num_deleted_rows: Option<i64>,

    /// The number of indices in the table
    pub num_indices: i64,

    /// Statistics on table fragments
    pub fragment_stats: FragmentStatistics,
}

#[napi(object)]
pub struct FragmentStatistics {
    /// The number of fragments in the table
    pub num_fragments: i64,

    /// The number of uncompacted fragments in the table
    pub num_small_fragments: i64,

    /// Statistics on the number of rows in the table fragments
    pub lengths: FragmentSummaryStats,
}

#[napi(object)]
pub struct FragmentSummaryStats {
    /// The number of rows in the fragment with the fewest rows
    pub min: i64,

    /// The number of rows in the fragment with the most rows
    pub max: i64,

    /// The mean number of rows in the fragments
    pub mean: i64,

    /// The 25th percentile of number of rows in the fragments
    pub p25: i64,

    /// The 50th percentile of number of rows in the fragments
    pub p50: i64,

    /// The 75th percentile of number of rows in the fragments
    pub p75: i64,

    /// The 99th percentile of number of rows in the fragments
    pub p99: i64,
}

impl From<lancedb::table::TableStatistics> for TableStatistics {
    fn from(v: lancedb::table::TableStatistics) -> Self {
        Self {
            total_bytes: v.total_bytes as i64,
            num_rows: v.num_rows as i64,
            num_deleted_rows: v.num_deleted_rows.map(|n| n as i64),
            num_indices: v.num_indices as i64,
            fragment_stats: FragmentStatistics {
                num_fragments: v.fragment_stats.num_fragments as i64,
                num_small_fragments: v.fragment_stats.num_small_fragments as i64,
                lengths: FragmentSummaryStats {
                    min: v.fragment_stats.lengths.min as i64,
                    max: v.fragment_stats.lengths.max as i64,
                    mean: v.fragment_stats.lengths.mean as i64,
                    p25: v.fragment_stats.lengths.p25 as i64,
                    p50: v.fragment_stats.lengths.p50 as i64,
                    p75: v.fragment_stats.lengths.p75 as i64,
                    p99: v.fragment_stats.lengths.p99 as i64,
                },
            },
        }
    }
}

#[napi(object)]
pub struct Version {
    pub version: i64,
    pub timestamp: i64,
    pub metadata: HashMap<String, String>,
}

#[napi(object)]
pub struct UpdateResult {
    pub rows_updated: i64,
    pub version: i64,
}

impl From<lancedb::table::UpdateResult> for UpdateResult {
    fn from(value: lancedb::table::UpdateResult) -> Self {
        Self {
            rows_updated: value.rows_updated as i64,
            version: value.version as i64,
        }
    }
}

#[napi(object)]
pub struct AddResult {
    pub version: i64,
}

impl From<lancedb::table::AddResult> for AddResult {
    fn from(value: lancedb::table::AddResult) -> Self {
        Self {
            version: value.version as i64,
        }
    }
}

#[napi(object)]
pub struct DeleteResult {
    pub num_deleted_rows: i64,
    pub version: i64,
}

impl From<lancedb::table::DeleteResult> for DeleteResult {
    fn from(value: lancedb::table::DeleteResult) -> Self {
        Self {
            num_deleted_rows: value.num_deleted_rows as i64,
            version: value.version as i64,
        }
    }
}

#[napi(object)]
pub struct MergeResult {
    pub version: i64,
    pub num_inserted_rows: i64,
    pub num_updated_rows: i64,
    pub num_deleted_rows: i64,
    pub num_attempts: i64,
    pub num_rows: i64,
}

impl From<lancedb::table::MergeResult> for MergeResult {
    fn from(value: lancedb::table::MergeResult) -> Self {
        Self {
            version: value.version as i64,
            num_inserted_rows: value.num_inserted_rows as i64,
            num_updated_rows: value.num_updated_rows as i64,
            num_deleted_rows: value.num_deleted_rows as i64,
            num_attempts: value.num_attempts as i64,
            num_rows: value.num_rows as i64,
        }
    }
}

#[napi(object)]
pub struct AddColumnsResult {
    pub version: i64,
}

#[napi(object)]
pub struct RefreshColumnResult {
    pub rows_filled: i64,
    pub version: i64,
}

/// Which per-row Function errors to list; every filter is optional.
#[napi(object)]
#[derive(Clone, Debug, Default)]
pub struct FunctionErrorsOptions {
    /// Only errors recorded by this job.
    pub job_id: Option<String>,
    /// Only errors on this column.
    pub column: Option<String>,
    /// At most this many records (server default 10000, cap 100000).
    pub limit: Option<i64>,
    /// Include retained historical attempts, including repaired rows. Requires workflow version 1 or later.
    pub history: Option<bool>,
    /// Empty starts retained history, including repaired rows, for an exact jobId; otherwise continue that page.
    pub page_token: Option<String>,
}

fn function_listing_limit(limit: Option<i64>) -> napi::Result<Option<usize>> {
    limit
        .map(|limit| {
            usize::try_from(limit)
                .map_err(|_| napi::Error::from_reason("limit must be a non-negative integer"))
        })
        .transpose()
}

/// Select current failures to quarantine or release.
#[napi(object)]
#[derive(Default)]
pub struct FunctionQuarantineOptions {
    /// Quarantine by default. Set false to release failures for later refreshes.
    pub quarantined: Option<bool>,
    /// Only failures recorded by this job.
    pub job_id: Option<String>,
    /// Only failures with this exception class.
    pub error_type: Option<String>,
    /// Only failures with at least this many attempts. Defaults to 1.
    pub after_attempts: Option<f64>,
}

/// Table snapshot and stable row IDs to look up.
#[napi(object)]
#[derive(Default)]
pub struct FunctionProvenanceOptions {
    /// An exact table version. Defaults to the table handle's read version.
    pub version: Option<Either<f64, BigInt>>,
    /// Stable IDs in request order. Omit for all live rows on a small table.
    pub row_ids: Option<Vec<BigInt>>,
}

#[napi(object)]
pub struct FunctionRecoveryOptions {
    pub retry_errors: Option<bool>,
    pub retry_job_id: Option<String>,
    pub retry_error_type: Option<String>,
    pub include_quarantined: Option<bool>,
    pub function_version: Option<String>,
    pub recompute: Option<String>,
}

impl FunctionRecoveryOptions {
    fn apply(self, options: &mut lancedb::table::RefreshColumnOptions) -> napi::Result<()> {
        use lancedb::function::FunctionRecompute;
        options.retry_errors = self.retry_errors;
        options.retry_job_id = self.retry_job_id;
        options.retry_error_type = self.retry_error_type;
        options.include_quarantined = self.include_quarantined;
        options.function_version = self.function_version;
        options.recompute = match self.recompute.as_deref() {
            None => None,
            Some("failed") => Some(FunctionRecompute::Failed),
            Some("all") => Some(FunctionRecompute::All),
            Some("none") => Some(FunctionRecompute::None),
            Some(_) => {
                return Err(napi::Error::from_reason(
                    "recompute must be 'failed', 'all', or 'none'",
                ));
            }
        };
        Ok(())
    }
}

/// CPU, memory, and ephemeral-storage limits for one Function refresh
/// control-plane pod.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionRefreshPodResources {
    /// CPU limit in millicores; 1000 is one CPU.
    pub cpu_millis: f64,
    /// Memory limit in bytes.
    pub memory_bytes: f64,
    /// Ephemeral storage limit in bytes.
    pub ephemeral_storage_bytes: f64,
}

/// Resources and sizing policy for the planning fleet of one registered
/// Function refresh.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionRefreshPlanningConfig {
    /// CPU, memory, and ephemeral-storage limits for one planning worker.
    pub resources: FunctionRefreshPodResources,
    /// Maximum number of planning workers.
    pub max_workers: f64,
    /// Maximum rows assigned to one planning worker.
    pub rows_per_worker: f64,
    /// Maximum fragments assigned to one planning worker.
    pub fragments_per_worker: f64,
}

/// Overrides retries of failed user-code calls for one refresh. Omitted
/// fields use the Function refresh defaults.
#[napi(object)]
#[derive(Clone, Debug, Default)]
pub struct FunctionRetryPolicy {
    /// Total calls, including the first; 1 disables retries, maximum 100.
    pub max_attempts: Option<f64>,
    /// Initial exponential-backoff ceiling, in seconds.
    pub initial_backoff_seconds: Option<f64>,
    /// Maximum backoff, in seconds.
    pub max_backoff_seconds: Option<f64>,
    /// Exception class names, preferably qualified.
    pub exception_types: Option<Vec<String>>,
    /// Regular expression matched against the exception class and message.
    pub message_pattern: Option<String>,
    /// Structured provider error codes or HTTP status codes.
    pub error_codes: Option<Vec<String>>,
    /// Match connection/timeouts, HTTP 429/503, SlowDown and
    /// ServiceUnavailable.
    pub transient: Option<bool>,
    /// Honor Retry-After within the configured maximum.
    pub honor_retry_after: Option<bool>,
}

fn nonnegative_safe_integer(value: f64, name: &str) -> napi::Result<u64> {
    const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
    if !value.is_finite() || value.fract() != 0.0 || !(0.0..=MAX_SAFE_INTEGER).contains(&value) {
        return Err(napi::Error::from_reason(format!(
            "{name} must be a non-negative safe integer"
        )));
    }
    Ok(value as u64)
}

fn positive_safe_integer(value: f64, name: &str) -> napi::Result<u64> {
    const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
    if !value.is_finite() || value.fract() != 0.0 || !(1.0..=MAX_SAFE_INTEGER).contains(&value) {
        return Err(napi::Error::from_reason(format!(
            "{name} must be a positive safe integer"
        )));
    }
    Ok(value as u64)
}

fn nonnegative_u32(value: Option<f64>, name: &str) -> napi::Result<Option<u32>> {
    value
        .map(|value| {
            if !value.is_finite()
                || value.fract() != 0.0
                || !(0.0..=u32::MAX as f64).contains(&value)
            {
                return Err(napi::Error::from_reason(format!(
                    "{name} must be an integer between 0 and 4294967295"
                )));
            }
            Ok(value as u32)
        })
        .transpose()
}

fn positive_u32(value: Option<f64>, name: &str) -> napi::Result<Option<u32>> {
    value
        .map(|value| {
            if !value.is_finite()
                || value.fract() != 0.0
                || !(1.0..=u32::MAX as f64).contains(&value)
            {
                return Err(napi::Error::from_reason(format!(
                    "{name} must be an integer between 1 and 4294967295"
                )));
            }
            Ok(value as u32)
        })
        .transpose()
}

fn validate_base_id(id: Option<f64>) -> napi::Result<Option<u32>> {
    id.map(|id| {
        if id == 0.0 {
            return Err(napi::Error::new(
                napi::Status::InvalidArg,
                "Base ID zero is reserved. Omit id to let Lance assign one.",
            ));
        }
        if !id.is_finite() || id.fract() != 0.0 || !(1.0..=u32::MAX as f64).contains(&id) {
            return Err(napi::Error::new(
                napi::Status::InvalidArg,
                "Base ID must be an integer between 1 and 4294967295",
            ));
        }
        Ok(id as u32)
    })
    .transpose()
}

/// Options for `Table.refreshColumn` and `Table.refreshColumnAsync`. Every
/// option is LanceDB Enterprise only; a LanceDB Embedded refresh ignores
/// `batchSize`, `gpuClass` and `totalGpuCount` and rejects the rest.
#[napi(object)]
#[derive(Clone, Debug, Default)]
pub struct RefreshColumnOptions {
    /// Only refresh the rows matching this SQL filter.
    #[napi(js_name = "where")]
    pub where_clause: Option<String>,
    /// Maximum rows per Function call; must be greater than zero.
    pub batch_size: Option<f64>,
    /// Row-count threshold for publishing completed Function split ranges.
    /// Must be a positive safe integer. Omit for whole-fragment publication.
    /// Actual publications can be larger; remaining rows publish at completion.
    /// Requires LanceDB Enterprise with non-Blob Function outputs.
    pub publication_interval_rows: Option<f64>,
    /// Override the registered Function's maximum concurrent user-code calls
    /// for this logical execution.
    pub max_concurrency: Option<f64>,
    /// GPU class for Function workers.
    pub gpu_class: Option<String>,
    /// Positive GPU count allocated to each Function worker.
    pub gpu_count: Option<f64>,
    /// Override the total CPU budget in millicores for this refresh.
    pub total_cpu_millis: Option<f64>,
    /// Override the total memory budget in bytes for this refresh.
    pub total_memory_bytes: Option<f64>,
    /// CPU, memory, and ephemeral-storage limits for the refresh supervisor.
    pub supervisor_resources: Option<FunctionRefreshPodResources>,
    /// Resources and sizing for the refresh planning fleet.
    pub planning_workers: Option<FunctionRefreshPlanningConfig>,
    /// Nonnegative total GPU budget for Function workers.
    pub total_gpu_count: Option<f64>,
    /// Override retries of failed user-code calls for this refresh.
    pub retry_policy: Option<FunctionRetryPolicy>,
    /// Replace the Function's error classification with platform-managed rules.
    #[napi(
        ts_type = "{ retryable?: Array<{ exceptionType?: string; messageContains?: string }>; nonRetryable?: Array<{ exceptionType?: string; messageContains?: string }> }"
    )]
    pub error_classification: Option<serde_json::Value>,
    /// `"fail"` stops on a row error; `"skip"` records it and continues,
    /// subject to the failure limits. The default is server-dependent.
    pub error_policy: Option<String>,
    /// Under a skip policy, fail the job once more than this share of rows
    /// (0 to 1) has failed.
    pub max_failed_fraction: Option<f64>,
    /// Under a skip policy, fail the job once more than this many rows have
    /// failed.
    pub max_failed_rows: Option<f64>,
    /// Deadline for one Function call, in seconds.
    pub row_timeout_seconds: Option<f64>,
    /// Deadline for Function initialization, in seconds.
    pub init_timeout_seconds: Option<f64>,
    /// Worker count for an expression column; Function columns reject it.
    pub num_workers: Option<f64>,
    /// Cap on executor processes per Function worker.
    pub max_executor_processes_per_worker: Option<f64>,
}

impl TryFrom<RefreshColumnOptions> for lancedb::table::RefreshColumnOptions {
    type Error = napi::Error;

    fn try_from(value: RefreshColumnOptions) -> napi::Result<Self> {
        let mut options = Self::default();
        options.where_clause = value.where_clause;
        options.batch_size = positive_u32(value.batch_size, "batchSize")?.map(|size| size as usize);
        options.publication_interval_rows = value
            .publication_interval_rows
            .map(|rows| positive_safe_integer(rows, "publicationIntervalRows"))
            .transpose()?;
        options.max_concurrency = positive_u32(value.max_concurrency, "maxConcurrency")?;
        options.gpu_class = value.gpu_class;
        options.gpu_count = positive_u32(value.gpu_count, "gpuCount")?;
        options.total_cpu_millis = value
            .total_cpu_millis
            .map(|value| positive_safe_integer(value, "totalCpuMillis"))
            .transpose()?;
        options.total_memory_bytes = value
            .total_memory_bytes
            .map(|value| positive_safe_integer(value, "totalMemoryBytes"))
            .transpose()?;
        options.supervisor_resources = value
            .supervisor_resources
            .map(|resources| {
                Ok::<_, napi::Error>(LanceFunctionRefreshPodResources::new(
                    positive_safe_integer(resources.cpu_millis, "supervisorResources.cpuMillis")?,
                    positive_safe_integer(
                        resources.memory_bytes,
                        "supervisorResources.memoryBytes",
                    )?,
                    positive_safe_integer(
                        resources.ephemeral_storage_bytes,
                        "supervisorResources.ephemeralStorageBytes",
                    )?,
                ))
            })
            .transpose()?;
        options.planning_workers = value
            .planning_workers
            .map(|planning| {
                let resources = LanceFunctionRefreshPodResources::new(
                    positive_safe_integer(
                        planning.resources.cpu_millis,
                        "planningWorkers.resources.cpuMillis",
                    )?,
                    positive_safe_integer(
                        planning.resources.memory_bytes,
                        "planningWorkers.resources.memoryBytes",
                    )?,
                    positive_safe_integer(
                        planning.resources.ephemeral_storage_bytes,
                        "planningWorkers.resources.ephemeralStorageBytes",
                    )?,
                );
                let max_workers = usize::try_from(positive_safe_integer(
                    planning.max_workers,
                    "planningWorkers.maxWorkers",
                )?)
                .map_err(|_| napi::Error::from_reason("planningWorkers.maxWorkers is too large"))?;
                Ok::<_, napi::Error>(LanceFunctionRefreshPlanningConfig::new(
                    resources,
                    max_workers,
                    positive_safe_integer(
                        planning.rows_per_worker,
                        "planningWorkers.rowsPerWorker",
                    )?,
                    positive_safe_integer(
                        planning.fragments_per_worker,
                        "planningWorkers.fragmentsPerWorker",
                    )?,
                ))
            })
            .transpose()?;
        options.total_gpu_count = nonnegative_u32(value.total_gpu_count, "totalGpuCount")?;
        options.retry_policy = value
            .retry_policy
            .map(|policy| {
                let mut converted = lancedb::function::FunctionRetryPolicy::default();
                if let Some(max_attempts) =
                    nonnegative_u32(policy.max_attempts, "retryPolicy.maxAttempts")?
                {
                    converted.max_attempts = max_attempts;
                }
                if let Some(seconds) = policy.initial_backoff_seconds {
                    converted.initial_backoff_seconds = seconds;
                }
                if let Some(seconds) = policy.max_backoff_seconds {
                    converted.max_backoff_seconds = seconds;
                }
                if let Some(exception_types) = policy.exception_types {
                    converted.exception_types = exception_types;
                }
                if let Some(pattern) = policy.message_pattern {
                    converted.message_pattern = Some(pattern);
                }
                if let Some(error_codes) = policy.error_codes {
                    converted.error_codes = error_codes;
                }
                if let Some(transient) = policy.transient {
                    converted.transient = transient;
                }
                if let Some(honor_retry_after) = policy.honor_retry_after {
                    converted.honor_retry_after = honor_retry_after;
                }
                Ok::<_, napi::Error>(converted)
            })
            .transpose()?;
        options.error_classification = value
            .error_classification
            .map(node_error_classification)
            .transpose()?;
        options.error_policy = match value.error_policy.as_deref() {
            None => None,
            Some("fail") => Some(lancedb::function::FunctionErrorPolicy::Fail),
            Some("skip") => Some(lancedb::function::FunctionErrorPolicy::Skip),
            Some(other) => {
                return Err(napi::Error::from_reason(format!(
                    "errorPolicy must be \"fail\" or \"skip\", got \"{other}\""
                )));
            }
        };
        options.max_failed_fraction = value.max_failed_fraction;
        options.max_failed_rows = value
            .max_failed_rows
            .map(|rows| nonnegative_safe_integer(rows, "maxFailedRows"))
            .transpose()?;
        options.row_timeout_seconds = value.row_timeout_seconds;
        options.init_timeout_seconds = value.init_timeout_seconds;
        options.num_workers =
            nonnegative_u32(value.num_workers, "numWorkers")?.map(|workers| workers as usize);
        options.max_executor_processes_per_worker = positive_u32(
            value.max_executor_processes_per_worker,
            "maxExecutorProcessesPerWorker",
        )?;
        Ok(options)
    }
}

fn node_error_classification(
    value: serde_json::Value,
) -> napi::Result<lancedb::function::FunctionErrorClassification> {
    use lancedb::function::{FunctionErrorClassification, FunctionErrorRule};

    #[derive(serde::Deserialize)]
    #[serde(untagged, rename_all_fields = "camelCase", deny_unknown_fields)]
    enum Classification {
        Object {
            #[serde(default)]
            retryable: Vec<Rule>,
            #[serde(default)]
            non_retryable: Vec<Rule>,
        },
    }

    #[derive(serde::Deserialize)]
    #[serde(untagged, rename_all_fields = "camelCase", deny_unknown_fields)]
    enum Rule {
        Object {
            exception_type: Option<String>,
            message_contains: Option<String>,
        },
    }

    fn convert(
        Rule::Object {
            exception_type,
            message_contains,
        }: Rule,
    ) -> FunctionErrorRule {
        let mut converted = FunctionErrorRule::default();
        converted.exception_type = exception_type;
        converted.message_contains = message_contains;
        converted
    }

    let Classification::Object {
        retryable,
        non_retryable,
    } = serde_json::from_value(value).map_err(|error| {
        napi::Error::from_reason(format!("invalid error_classification: {error}"))
    })?;
    let mut classification = FunctionErrorClassification::default();
    classification.retryable = retryable.into_iter().map(convert).collect();
    classification.non_retryable = non_retryable.into_iter().map(convert).collect();
    Ok(classification)
}

/// One row a Function refresh skipped, as the server recorded it.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionErrorRecord {
    pub job_id: String,
    pub fragment_id: i64,
    /// The row's offset within the fragment; absent when the fragment's
    /// detail was capped.
    pub row_offset: Option<i64>,
    /// Stable row identity when recorded. It survives compaction and rewrite.
    pub row_id: Option<BigInt>,
    /// Physical row address at the recorded version. A rewrite can change it.
    pub row_address: Option<BigInt>,
    pub column: String,
    pub function: String,
    pub function_version: String,
    pub table_version: i64,
    pub error_type: String,
    pub error_message: String,
    /// Number of failed invocation attempts, when recorded.
    pub attempts: Option<u32>,
    /// User-code traceback, possibly truncated by the server.
    pub traceback: Option<String>,
    pub created_at_millis: i64,
    /// First failure time for this row, when recorded.
    pub first_seen_at_millis: Option<i64>,
    /// Latest failure time for this row, when recorded.
    pub last_seen_at_millis: Option<i64>,
    /// Whether the failure is quarantined. Absent on older listings.
    pub quarantined: Option<bool>,
    /// Source identities for a materialized-view Function invocation.
    #[napi(ts_type = "unknown")]
    pub input: Option<serde_json::Value>,
}

impl FunctionErrorRecord {
    fn from_record(record: lancedb::function::FunctionErrorRecord, has_workflow: bool) -> Self {
        Self {
            job_id: record.job_id,
            fragment_id: record.fragment_id as i64,
            row_offset: record.row_offset.map(i64::from),
            row_id: record.row_id.map(BigInt::from),
            row_address: record.row_address.map(BigInt::from),
            column: record.column,
            function: record.function,
            function_version: record.function_version,
            table_version: record.table_version as i64,
            error_type: record.error_type,
            error_message: record.error_message,
            attempts: record.attempts,
            traceback: record.traceback,
            created_at_millis: record.created_at_millis,
            first_seen_at_millis: record.first_seen_at_millis,
            last_seen_at_millis: record.last_seen_at_millis,
            quarantined: has_workflow.then_some(record.quarantined),
            input: record.input,
        }
    }
}

/// One cause among the returned Function errors.
#[napi(object)]
pub struct FunctionErrorGroup {
    pub column: String,
    pub error_type: String,
    pub error_message: String,
    pub rows_failed: BigInt,
}

impl From<lancedb::function::FunctionErrorGroup> for FunctionErrorGroup {
    fn from(group: lancedb::function::FunctionErrorGroup) -> Self {
        Self {
            column: group.column,
            error_type: group.error_type,
            error_message: group.error_message,
            rows_failed: BigInt::from(group.rows_failed),
        }
    }
}

/// One stable ID with producer details only when its status is known.
#[napi(object)]
pub struct FunctionValueProvenance {
    pub row_id: BigInt,
    #[napi(ts_type = "'known' | 'unknown' | 'row_not_found'")]
    pub status: String,
    pub object_id: Option<String>,
    pub manifest_digest: Option<String>,
    pub version: Option<String>,
    pub job_id: Option<String>,
    pub source_version: Option<BigInt>,
    pub published_version: Option<BigInt>,
}

impl From<lancedb::function::FunctionValueProvenance> for FunctionValueProvenance {
    fn from(record: lancedb::function::FunctionValueProvenance) -> Self {
        use lancedb::function::Attribution;
        let (status, producer) = match record.attribution {
            Attribution::Known(producer) => ("known", Some(producer)),
            Attribution::Unknown => ("unknown", None),
            Attribution::RowNotFound => ("row_not_found", None),
        };
        Self {
            row_id: record.row_id.into(),
            status: status.into(),
            object_id: producer.as_ref().map(|p| p.object_id.clone()),
            manifest_digest: producer.as_ref().map(|p| p.manifest_digest.clone()),
            version: producer.as_ref().map(|p| p.version.clone()),
            source_version: producer.as_ref().map(|p| p.source_version.into()),
            published_version: producer.as_ref().map(|p| p.published_version.into()),
            job_id: producer.map(|p| p.job_id),
        }
    }
}

/// Complete answers for the selected rows at a table snapshot.
#[napi(object)]
pub struct FunctionProvenance {
    pub records: Vec<FunctionValueProvenance>,
}

/// A fragment whose per-row error detail was capped: `rowsSkipped` rows
/// failed, of which only `rowsRecorded` have a record of their own.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionErrorFragment {
    pub job_id: String,
    pub fragment_id: i64,
    pub rows_skipped: i64,
    pub rows_recorded: i64,
}

impl From<lancedb::function::FunctionErrorFragment> for FunctionErrorFragment {
    fn from(fragment: lancedb::function::FunctionErrorFragment) -> Self {
        Self {
            job_id: fragment.job_id,
            fragment_id: fragment.fragment_id as i64,
            rows_skipped: fragment.rows_skipped as i64,
            rows_recorded: fragment.rows_recorded as i64,
        }
    }
}

/// A table's per-row Function errors.
#[napi(object)]
pub struct FunctionErrors {
    /// Version of the Enterprise row-failure workflow, if advertised by the server.
    pub workflow_version: Option<u16>,
    /// Grouped causes over the returned records, if the server supports the workflow.
    /// Counts can be incomplete. Check `truncated` and `fragments` before using them as totals.
    pub error_groups: Option<Vec<FunctionErrorGroup>>,
    /// The recorded rows, newest job first.
    pub records: Vec<FunctionErrorRecord>,
    /// Fragments whose detail was capped.
    pub fragments: Vec<FunctionErrorFragment>,
    /// Whether the listing stopped at its limit.
    pub truncated: bool,
    /// Continue the same job/filter. Absent for complete pages and older servers.
    pub page_token: Option<String>,
}

/// One exact immutable Function revision attached to a table output.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionColumnVersionStatus {
    pub name: String,
    pub namespace_path: Vec<String>,
    pub object_id: String,
    pub location: String,
    pub version: String,
    pub manifest_digest: String,
}

/// Latest matching refresh Job projected for a Function output.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionColumnLastRefreshJob {
    pub job_id: String,
    pub state: String,
    pub automatic: Option<bool>,
    pub completed_at_millis: Option<BigInt>,
    pub failure: Option<JobFailureInfo>,
}

impl From<lancedb::table::FunctionColumnLastRefreshJob> for FunctionColumnLastRefreshJob {
    fn from(job: lancedb::table::FunctionColumnLastRefreshJob) -> Self {
        Self {
            job_id: job.job_id,
            state: job.state,
            automatic: job.automatic,
            completed_at_millis: job.completed_at_millis.map(BigInt::from),
            failure: job.failure.map(Into::into),
        }
    }
}

/// Automatic-refresh projection for a Function output.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionColumnAutoRefreshStatus {
    pub enabled: bool,
    pub interval_seconds: Option<BigInt>,
    pub active_job_id: Option<String>,
    pub state: String,
    pub failure_streak: u32,
    pub effective_cooldown_millis: Option<BigInt>,
    pub blocked_reason: Option<String>,
    pub next_run_at_millis: Option<BigInt>,
    pub next_run_at_reason: Option<String>,
}

/// Exact four-way status of one Function output at one table version.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct FunctionColumnStatus {
    pub column: String,
    pub binding_id: String,
    pub function: FunctionColumnVersionStatus,
    pub table_version: BigInt,
    pub rows: BigInt,
    pub fresh: BigInt,
    pub stale: BigInt,
    pub never_computed: BigInt,
    pub failed: BigInt,
    pub last_refresh_job: Option<FunctionColumnLastRefreshJob>,
    pub last_failure_job: Option<FunctionColumnLastRefreshJob>,
    pub auto_refresh: FunctionColumnAutoRefreshStatus,
}

impl From<lancedb::table::FunctionColumnStatus> for FunctionColumnStatus {
    fn from(status: lancedb::table::FunctionColumnStatus) -> Self {
        Self {
            column: status.column,
            binding_id: status.binding_id,
            function: FunctionColumnVersionStatus {
                name: status.function.name,
                namespace_path: status.function.namespace_path,
                object_id: status.function.object_id,
                location: status.function.location,
                version: status.function.version,
                manifest_digest: status.function.manifest_digest,
            },
            table_version: BigInt::from(status.table_version),
            rows: BigInt::from(status.rows),
            fresh: BigInt::from(status.fresh),
            stale: BigInt::from(status.stale),
            never_computed: BigInt::from(status.never_computed),
            failed: BigInt::from(status.failed),
            last_refresh_job: status.last_refresh_job.map(Into::into),
            last_failure_job: status.last_failure_job.map(Into::into),
            auto_refresh: FunctionColumnAutoRefreshStatus {
                enabled: status.auto_refresh.enabled,
                interval_seconds: status.auto_refresh.interval_seconds.map(BigInt::from),
                active_job_id: status.auto_refresh.active_job_id,
                state: status.auto_refresh.state.as_str().to_string(),
                failure_streak: status.auto_refresh.failure_streak,
                effective_cooldown_millis: status
                    .auto_refresh
                    .effective_cooldown_millis
                    .map(BigInt::from),
                blocked_reason: status
                    .auto_refresh
                    .blocked_reason
                    .map(|reason| reason.as_str().to_string()),
                next_run_at_millis: status.auto_refresh.next_run_at_millis.map(BigInt::from),
                next_run_at_reason: status.auto_refresh.next_run_at_reason,
            },
        }
    }
}

impl From<lancedb::function::FunctionErrors> for FunctionErrors {
    fn from(errors: lancedb::function::FunctionErrors) -> Self {
        let has_workflow = errors.workflow_version.is_some_and(|version| version >= 1);
        Self {
            workflow_version: errors.workflow_version,
            error_groups: has_workflow
                .then(|| errors.error_groups.into_iter().map(Into::into).collect()),
            records: errors
                .records
                .into_iter()
                .map(|record| FunctionErrorRecord::from_record(record, has_workflow))
                .collect(),
            fragments: errors.fragments.into_iter().map(Into::into).collect(),
            truncated: errors.truncated,
            page_token: errors.page_token,
        }
    }
}

#[napi(object)]
pub struct RefreshMaterializedViewResult {
    /// How the view was brought up to date: "rebuild", or absent for LanceDB Enterprise SQL refreshes.
    pub mode: Option<String>,
    /// Rows written by this refresh, or absent for LanceDB Enterprise SQL refreshes.
    pub rows_written: Option<i64>,
    /// Source version refreshed to, or absent for LanceDB Enterprise SQL refreshes.
    pub source_version: Option<i64>,
    pub version: i64,
}

impl From<lancedb::RefreshMaterializedViewResult> for RefreshMaterializedViewResult {
    fn from(value: lancedb::RefreshMaterializedViewResult) -> Self {
        let mode = value.mode.map(|mode| match mode {
            lancedb::RefreshMode::Rebuild => "rebuild",
        });
        Self {
            mode: mode.map(str::to_string),
            rows_written: value.rows_written.map(|rows| rows as i64),
            source_version: value.source_version.map(|version| version as i64),
            version: value.version as i64,
        }
    }
}

impl From<lancedb::table::RefreshColumnResult> for RefreshColumnResult {
    fn from(value: lancedb::table::RefreshColumnResult) -> Self {
        Self {
            rows_filled: value.rows_filled as i64,
            version: value.version as i64,
        }
    }
}

impl From<lancedb::table::AddColumnsResult> for AddColumnsResult {
    fn from(value: lancedb::table::AddColumnsResult) -> Self {
        Self {
            version: value.version as i64,
        }
    }
}

#[napi(object)]
pub struct AlterColumnsResult {
    pub version: i64,
}

impl From<lancedb::table::AlterColumnsResult> for AlterColumnsResult {
    fn from(value: lancedb::table::AlterColumnsResult) -> Self {
        Self {
            version: value.version as i64,
        }
    }
}

#[napi(object)]
pub struct UpdateFieldMetadataResult {
    pub version: i64,
}

impl From<lancedb::table::UpdateFieldMetadataResult> for UpdateFieldMetadataResult {
    fn from(value: lancedb::table::UpdateFieldMetadataResult) -> Self {
        Self {
            version: value.version as i64,
        }
    }
}

#[napi(object)]
pub struct DropColumnsResult {
    pub version: i64,
}

impl From<lancedb::table::DropColumnsResult> for DropColumnsResult {
    fn from(value: lancedb::table::DropColumnsResult) -> Self {
        Self {
            version: value.version as i64,
        }
    }
}

#[napi]
pub struct TagContents {
    pub version: i64,
    pub manifest_size: i64,
}

#[napi]
pub struct BranchContents {
    pub parent_branch: Option<String>,
    pub parent_version: i64,
    /// Branch creation time in Unix seconds.
    pub create_at: i64,
    pub manifest_size: i64,
    metadata: HashMap<String, String>,
}

#[napi]
impl BranchContents {
    /// Application-defined string metadata stored with the branch.
    ///
    /// Every key is preserved, including keys like `__proto__` that ordinary
    /// object assignment would route to the prototype setter.
    #[napi(getter, ts_return_type = "Record<string, string>")]
    pub fn metadata(&self, env: Env) -> napi::Result<Object<'static>> {
        let raw_env = env.raw();
        let mut raw_obj = std::ptr::null_mut();
        unsafe {
            napi::check_status!(
                napi::sys::napi_create_object(raw_env, &mut raw_obj),
                "Failed to create metadata object"
            )?;
        }
        for (key, value) in &self.metadata {
            define_own_data_property(raw_env, raw_obj, key, value)?;
        }
        Ok(Object::from_raw(raw_env, raw_obj))
    }

    #[napi(setter)]
    pub fn set_metadata(&mut self, metadata: HashMap<String, String>) {
        self.metadata = metadata;
    }
}

/// Defines `key` as an own enumerable data property holding `value`.
///
/// napi-rs converts maps with `napi_set_property`, whose `[[Set]]` semantics
/// send a `__proto__` key to the prototype setter and drop it from the
/// object's own keys. `napi_define_properties` uses `[[DefineOwnProperty]]`,
/// which keeps every key.
fn define_own_data_property(
    raw_env: napi::sys::napi_env,
    raw_obj: napi::sys::napi_value,
    key: &str,
    value: &str,
) -> napi::Result<()> {
    use napi::sys;
    use std::ffi::CString;
    use std::ptr;

    let key_c =
        CString::new(key).map_err(|e| napi::Error::new(napi::Status::InvalidArg, e.to_string()))?;
    unsafe {
        let mut raw_value = ptr::null_mut();
        napi::check_status!(
            sys::napi_create_string_utf8(
                raw_env,
                value.as_ptr().cast(),
                value.len() as isize,
                &mut raw_value
            ),
            "Failed to create metadata value"
        )?;
        let descriptor = sys::napi_property_descriptor {
            utf8name: key_c.as_ptr(),
            name: ptr::null_mut(),
            method: None,
            getter: None,
            setter: None,
            value: raw_value,
            attributes: sys::PropertyAttributes::enumerable
                | sys::PropertyAttributes::writable
                | sys::PropertyAttributes::configurable,
            data: ptr::null_mut(),
        };
        napi::check_status!(
            sys::napi_define_properties(raw_env, raw_obj, 1, &descriptor),
            "Failed to define metadata property"
        )?;
    }
    Ok(())
}

fn from_tag_hint(name: &str, tag: &str) -> String {
    let name_literal = serde_json::Value::String(name.to_string()).to_string();
    let tag_literal = serde_json::Value::String(tag.to_string()).to_string();
    format!(
        "If {tag_literal} is a tag, use branches.create({name_literal}, {{ fromTag: {tag_literal} }}) instead of fromRef."
    )
}

/// A pinned version range with streaming row changes.
#[napi]
pub struct TableDelta {
    inner: Arc<LanceDbTableDelta>,
}

impl TableDelta {
    fn new(inner: LanceDbTableDelta) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

#[napi]
impl TableDelta {
    #[napi]
    pub fn begin_version(&self) -> BigInt {
        BigInt::from(self.inner.begin_version())
    }

    #[napi]
    pub fn end_version(&self) -> BigInt {
        BigInt::from(self.inner.end_version())
    }

    #[napi(catch_unwind)]
    pub async fn inserted_rows(&self) -> napi::Result<RecordBatchIterator> {
        let stream = self.inner.inserted_rows().await.default_error()?;
        Ok(RecordBatchIterator::new(stream.into()))
    }

    #[napi(catch_unwind)]
    pub async fn updated_rows(&self) -> napi::Result<RecordBatchIterator> {
        let stream = self.inner.updated_rows().await.default_error()?;
        Ok(RecordBatchIterator::new(stream.into()))
    }

    #[napi(catch_unwind)]
    pub async fn upserted_rows(&self) -> napi::Result<RecordBatchIterator> {
        let stream = self.inner.upserted_rows().await.default_error()?;
        Ok(RecordBatchIterator::new(stream.into()))
    }

    #[napi(catch_unwind)]
    pub async fn deleted_rows(
        &self,
        columns: Option<Vec<String>>,
    ) -> napi::Result<RecordBatchIterator> {
        let options = DeltaScanOptions::default();
        let options = match columns {
            Some(columns) => options.with_columns(columns),
            None => options,
        };
        let stream = self
            .inner
            .deleted_rows_with_options(&options)
            .await
            .default_error()?;
        Ok(RecordBatchIterator::new(stream.into()))
    }

    #[napi(catch_unwind)]
    pub async fn deleted_row_ids(&self) -> napi::Result<RecordBatchIterator> {
        let stream = self.inner.deleted_row_ids().await.default_error()?;
        Ok(RecordBatchIterator::new(stream.into()))
    }

    #[napi(catch_unwind)]
    pub async fn list_transactions(&self) -> napi::Result<Vec<TableDeltaTransaction>> {
        let transactions = self.inner.list_transactions().await.default_error()?;
        Ok(transactions
            .into_iter()
            .map(TableDeltaTransaction::from)
            .collect())
    }
}

/// Tags label table versions with human-readable names.
#[napi]
pub struct Tags {
    inner: LanceDbTable,
}

#[napi]
impl Tags {
    #[napi]
    pub async fn list(&self) -> napi::Result<HashMap<String, TagContents>> {
        let rust_tags = self.inner.tags().await.default_error()?;
        let tag_list = rust_tags.as_ref().list().await.default_error()?;
        let tag_contents = tag_list
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    TagContents {
                        version: v.version as i64,
                        manifest_size: v.manifest_size as i64,
                    },
                )
            })
            .collect();

        Ok(tag_contents)
    }

    #[napi]
    pub async fn get_version(&self, tag: String) -> napi::Result<i64> {
        let rust_tags = self.inner.tags().await.default_error()?;
        rust_tags
            .as_ref()
            .get_version(tag.as_str())
            .await
            .map(|v| v as i64)
            .default_error()
    }

    /// Create a tag for a table version.
    ///
    /// Omit `version` to tag the version this handle currently shows,
    /// including a checked-out version.
    #[napi]
    pub async fn create(&self, tag: String, version: Option<i64>) -> napi::Result<()> {
        let version = match version {
            Some(version) => version as u64,
            None => self.inner.version().await.default_error()?,
        };
        let mut rust_tags = self.inner.tags().await.default_error()?;
        rust_tags
            .as_mut()
            .create(tag.as_str(), version)
            .await
            .default_error()
    }

    #[napi]
    pub async fn delete(&self, tag: String) -> napi::Result<()> {
        let mut rust_tags = self.inner.tags().await.default_error()?;
        rust_tags
            .as_mut()
            .delete(tag.as_str())
            .await
            .default_error()
    }

    #[napi]
    pub async fn update(&self, tag: String, version: i64) -> napi::Result<()> {
        let mut rust_tags = self.inner.tags().await.default_error()?;
        rust_tags
            .as_mut()
            .update(tag.as_str(), version as u64)
            .await
            .default_error()
    }
}

#[napi]
pub struct Branches {
    inner: LanceDbTable,
}

#[napi]
impl Branches {
    #[napi]
    pub async fn list(&self) -> napi::Result<HashMap<String, BranchContents>> {
        let branches = self.inner.list_branches().await.default_error()?;
        let result = branches
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    BranchContents {
                        parent_branch: v.parent_branch,
                        parent_version: v.parent_version as i64,
                        create_at: v.create_at as i64,
                        manifest_size: v.manifest_size as i64,
                        metadata: v.metadata,
                    },
                )
            })
            .collect();
        Ok(result)
    }

    #[napi]
    pub async fn create(
        &self,
        name: String,
        from_ref: Option<String>,
        from_version: Option<i64>,
        from_tag: Option<String>,
    ) -> napi::Result<Table> {
        if from_tag.is_some() && (from_ref.is_some() || from_version.is_some()) {
            return Err(napi::Error::from_reason(
                "fromTag cannot be combined with fromRef or fromVersion; pass only one source",
            ));
        }
        let from_branch = if from_tag.is_none() {
            from_ref.clone()
        } else {
            None
        };
        let from_ref = from_ref.filter(|b| b != "main");
        let from_version = from_version
            .map(|v| {
                u64::try_from(v).map_err(|_| {
                    napi::Error::from_reason("from_version must be a non-negative integer")
                })
            })
            .transpose()?;
        let from = match from_tag {
            Some(tag) => Ref::Tag(tag),
            None => Ref::Version(from_ref, from_version),
        };
        match self.inner.create_branch(&name, from).await {
            Ok(table) => Ok(Table::new(table)),
            Err(error) => {
                // Only a missing Embedded branch gets a hint. A missing version
                // is VersionNotFound, and an Enterprise 404 is ambiguous.
                let missing_branch = matches!(
                    &error,
                    lancedb::Error::Lance { source }
                        if matches!(source, lance_core::Error::RefNotFound { .. }) || source.is_not_found()
                );
                let mut error = convert_error(&error);
                if missing_branch && let Some(branch) = from_branch.as_deref() {
                    error.reason = format!("{}\n{}", error.reason, from_tag_hint(&name, branch));
                }
                Err(error)
            }
        }
    }

    #[napi]
    pub async fn checkout(&self, name: String, version: Option<i64>) -> napi::Result<Table> {
        let version = version
            .map(|v| {
                u64::try_from(v)
                    .map_err(|_| napi::Error::from_reason("version must be a non-negative integer"))
            })
            .transpose()?;
        let table = self
            .inner
            .checkout_branch(&name, version)
            .await
            .default_error()?;
        Ok(Table::new(table))
    }

    #[napi]
    pub async fn delete(&self, name: String) -> napi::Result<()> {
        self.inner.delete_branch(&name).await.default_error()
    }

    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn diff(&self, from_branch: String) -> napi::Result<serde_json::Value> {
        let diff = self.inner.diff_branch(&from_branch).await.default_error()?;
        serde_json::to_value(diff).map_err(|err| {
            napi::Error::from_reason(format!("failed to serialize branch diff: {err}"))
        })
    }

    #[napi(ts_return_type = "Promise<Record<string, unknown>>")]
    pub async fn cherry_pick(
        &self,
        from_branch: String,
        dry_run: Option<bool>,
    ) -> napi::Result<serde_json::Value> {
        let result = self
            .inner
            .cherry_pick(&from_branch, dry_run.unwrap_or(false))
            .await
            .default_error()?;
        serde_json::to_value(result).map_err(|err| {
            napi::Error::from_reason(format!("failed to serialize cherry-pick result: {err}"))
        })
    }
}

fn parse_cleanup_options(
    min_age_seconds: Option<f64>,
) -> napi::Result<lancedb::table::CleanupOptions> {
    let mut options = lancedb::table::CleanupOptions::new();
    if let Some(age) = min_age_seconds {
        if !age.is_finite() || age.fract() != 0.0 || !(0.0..=9_007_199_254_740_991.0).contains(&age)
        {
            return Err(napi::Error::from_reason(
                "minAgeSeconds must be a nonnegative safe integer",
            ));
        }
        options.min_age_seconds = Some(age as u64);
    }
    Ok(options)
}

#[cfg(test)]
mod tests {
    use super::{IndexConfig, from_tag_hint, inspect_page_token_cursor_kind};

    #[test]
    fn from_tag_hint_uses_escaped_javascript_string_literals() {
        assert_eq!(
            from_tag_hint("exp", "baseline"),
            r#"If "baseline" is a tag, use branches.create("exp", { fromTag: "baseline" }) instead of fromRef."#
        );
        assert_eq!(
            from_tag_hint("branch\"name\\path", "tag\"name\\path"),
            r#"If "tag\"name\\path" is a tag, use branches.create("branch\"name\\path", { fromTag: "tag\"name\\path" }) instead of fromRef."#
        );
    }

    #[test]
    fn index_config_index_details_falls_back_to_raw_string_on_invalid_json() {
        let make = |details: Option<&str>| {
            IndexConfig::from(lancedb::index::IndexConfig {
                index_type: lancedb::index::IndexType::BTree,
                columns: vec!["id".to_string()],
                name: "id_idx".to_string(),
                index_uuid: None,
                type_url: None,
                created_at: None,
                num_indexed_rows: None,
                num_unindexed_rows: None,
                size_bytes: None,
                num_segments: None,
                index_version: None,
                index_details: details.map(str::to_string),
            })
        };

        assert_eq!(
            make(Some(r#"{"num_partitions":4}"#)).index_details,
            Some(serde_json::json!({"num_partitions": 4}))
        );
        assert_eq!(
            make(Some("non-json-details")).index_details,
            Some(serde_json::Value::String("non-json-details".to_string()))
        );
        assert_eq!(make(None).index_details, None);
    }

    #[test]
    fn refresh_options_and_base_id_reject_wrapped_or_fractional_numbers() {
        use super::{FunctionRetryPolicy, RefreshColumnOptions, validate_base_id};

        for bad in [
            -1.0,
            1.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            4_294_967_296.0,
        ] {
            assert!(
                lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                    batch_size: Some(bad),
                    ..Default::default()
                })
                .is_err()
            );
            assert!(
                lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                    num_workers: Some(bad),
                    ..Default::default()
                })
                .is_err()
            );
            assert!(
                lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                    max_executor_processes_per_worker: Some(bad),
                    ..Default::default()
                })
                .is_err()
            );
            assert!(
                lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                    retry_policy: Some(FunctionRetryPolicy {
                        max_attempts: Some(bad),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .is_err()
            );
            assert!(validate_base_id(Some(bad)).is_err());
        }

        assert!(
            lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                batch_size: Some(0.0),
                ..Default::default()
            })
            .is_err()
        );
        assert!(
            lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                max_executor_processes_per_worker: Some(0.0),
                ..Default::default()
            })
            .is_err()
        );
        assert_eq!(
            validate_base_id(Some(0.0)).unwrap_err().reason,
            "Base ID zero is reserved. Omit id to let Lance assign one."
        );
        assert_eq!(validate_base_id(Some(42.0)).unwrap(), Some(42));

        for bad in [
            -1.0,
            1.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            9_007_199_254_740_992.0,
        ] {
            assert!(
                lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                    max_failed_rows: Some(bad),
                    ..Default::default()
                })
                .is_err()
            );
        }
        assert_eq!(
            lancedb::table::RefreshColumnOptions::try_from(RefreshColumnOptions {
                max_failed_rows: Some(0.0),
                ..Default::default()
            })
            .unwrap()
            .max_failed_rows,
            Some(0)
        );
    }

    fn make_raw_lpt1_token(json: &serde_json::Value) -> String {
        use base64::Engine as _;

        format!(
            "lpt1.{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(serde_json::to_vec(json).unwrap())
        )
    }

    #[test]
    fn test_inspect_page_token_cursor_kind_valid_variants() {
        use lance::dataset::SnapshotIdentity;
        use lance::dataset::scanner::{
            CursorState, EncodedSortKey, PageTokenV1, ScanResumePoint,
            VECTOR_COMPUTE_PROFILE_CANONICAL_F32_X8_NO_FMA, VectorFrontierCursor,
            VectorPaginationMode, encode_page_token,
        };

        let snap = SnapshotIdentity::parse(&format!("v1:{}", "a".repeat(64))).unwrap();
        let query_fp = "b".repeat(64);
        let cases = [
            (
                CursorState::VectorFrontier(Box::new(VectorFrontierCursor {
                    compute_profile: VECTOR_COMPUTE_PROFILE_CANONICAL_F32_X8_NO_FMA,
                    mode: VectorPaginationMode::ProgressiveRelaxed.as_wire_u8(),
                    active_start: 0,
                    active_end: 1,
                    main_score_key: 0,
                    main_row_id: 1,
                    catchup_start: None,
                    catchup_score_key: None,
                    catchup_row_id: None,
                    flat_exhausted: false,
                    frontier_emitted: 1,
                    band_start_emitted: None,
                    band_size: None,
                    band_last_exact_key: None,
                    band_last_exact_row_id: None,
                    exhausted_b64: String::new(),
                    prefetch_chunk_id: None,
                    prefetch_offset: None,
                })),
                "vector_frontier",
            ),
            (
                CursorState::FtsSearchAfter {
                    score_bits: 1.5_f32.to_bits(),
                    row_addr: 42,
                },
                "fts_search_after",
            ),
            (
                CursorState::ScanKeyset(ScanResumePoint {
                    frag_ord: 0,
                    frag_id: 1,
                    row_off: 2,
                }),
                "incompatible",
            ),
            (
                CursorState::OrderKeyset {
                    keys: vec![EncodedSortKey::Int64("7".to_string())],
                    row_addr: 9,
                },
                "incompatible",
            ),
            (
                CursorState::RankedWindowHandle {
                    handle_id: "h1".to_string(),
                    next_pos: 10,
                },
                "incompatible",
            ),
        ];

        for (cursor, expected_kind) in cases {
            let token = encode_page_token(&PageTokenV1::new(1, &snap, query_fp.clone(), 1, cursor))
                .unwrap();
            let inspected = inspect_page_token_cursor_kind(token);
            assert_eq!(inspected.kind, expected_kind);
            assert_eq!(inspected.error_message, None);
        }
    }

    #[test]
    fn test_inspect_page_token_cursor_kind_invalid_tokens() {
        let valid_snap = format!("v1:{}", "a".repeat(64));
        let valid_fp = "b".repeat(64);
        let base_fts_payload = serde_json::json!({
            "v": 1,
            "snapshot_version": 1,
            "snapshot_id": valid_snap,
            "query_fp": valid_fp,
            "emitted": 1,
            "cursor": {
                "kind": "fts_search_after",
                "score_bits": 1.0_f32.to_bits(),
                "row_addr": 1
            }
        });
        let mutated_token = |mutate: fn(&mut serde_json::Value)| {
            let mut payload = base_fts_payload.clone();
            mutate(&mut payload);
            make_raw_lpt1_token(&payload)
        };
        let invalid_cases = [
            ("empty", String::new(), "page_token must not be empty"),
            (
                "bad_prefix",
                "not-a-token".to_string(),
                "unsupported or missing page token prefix",
            ),
            (
                "oversized",
                format!(
                    "lpt1.{}",
                    "a".repeat(lance::dataset::scanner::MAX_PAGE_TOKEN_BYTES)
                ),
                "exceeds maximum allowed size",
            ),
            (
                "missing_fields_vector_kind",
                make_raw_lpt1_token(&serde_json::json!({
                    "v": 1,
                    "cursor": { "kind": "vector_frontier" }
                })),
                "malformed page token payload",
            ),
            (
                "invalid_snapshot_id",
                mutated_token(|p| p["snapshot_id"] = serde_json::json!("bad-snap")),
                "invalid snapshot identity",
            ),
            (
                "invalid_query_fp",
                mutated_token(|p| p["query_fp"] = serde_json::json!("not-64-hex")),
                "invalid query fingerprint",
            ),
            (
                "unknown_json_field",
                mutated_token(|p| p["extra_field"] = serde_json::json!(true)),
                "malformed page token payload",
            ),
            (
                "fts_neg_zero_score_bits",
                mutated_token(|p| {
                    p["cursor"]["score_bits"] = serde_json::json!((-0.0_f32).to_bits())
                }),
                "invalid FTS score_bits",
            ),
            (
                "fts_nan_score_bits",
                mutated_token(|p| {
                    p["cursor"]["score_bits"] = serde_json::json!(f32::NAN.to_bits())
                }),
                "invalid FTS score_bits",
            ),
        ];

        for (label, token, expected_substr) in invalid_cases {
            let inspected = inspect_page_token_cursor_kind(token);
            assert_eq!(inspected.kind, "invalid", "case={label}");
            let msg = inspected
                .error_message
                .unwrap_or_else(|| panic!("case={label}: expected error_message"));
            assert!(
                msg.starts_with("Invalid page token: "),
                "case={label}: unexpected message prefix: {msg}"
            );
            assert!(
                msg.contains(expected_substr),
                "case={label}: expected {expected_substr:?} in {msg:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_napi_optimize_recovers_after_deferred_compaction_t2() {
        use std::sync::Arc;

        use arrow_array::{Int32Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use lancedb::database::listing::OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS;
        use lancedb::index::{
            Index,
            scalar::{BTreeIndexBuilder, FtsIndexBuilder},
        };
        use lancedb::table::{CompactionOptions as RustCompactionOptions, OptimizeAction};

        use super::{OptimizeIndicesOptions, Table};

        let make_batch = |start: i32, count: i32| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, false),
            ]));
            let ids: Vec<i32> = (start..start + count).collect();
            let texts: Vec<String> = ids.iter().map(|i| format!("doc tok{i}")).collect();
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(texts)),
                ],
            )
            .unwrap()
        };

        let fri_versions = |dir: &tempfile::TempDir| {
            let table_uri = dir.path().join("t2.lance").to_string_lossy().into_owned();
            async move {
                let ds = lance::Dataset::open(&table_uri).await.unwrap();
                ds.frag_reuse_index()
                    .await
                    .unwrap()
                    .map(|fri| fri.details.versions.len())
                    .unwrap_or(0)
            }
        };

        let setup = || async {
            let dir = tempfile::tempdir().unwrap();
            let db = lancedb::connect(dir.path().to_str().unwrap())
                .storage_option(OPT_NEW_TABLE_ENABLE_STABLE_ROW_IDS, "true")
                .execute()
                .await
                .unwrap();
            let tbl = db
                .create_table("t2", make_batch(0, 60))
                .execute()
                .await
                .unwrap();
            tbl.add(make_batch(60, 60)).execute().await.unwrap();
            tbl.create_index(&["id"], Index::BTree(BTreeIndexBuilder::default()))
                .execute()
                .await
                .unwrap();
            tbl.create_index(&["text"], Index::FTS(FtsIndexBuilder::default()))
                .execute()
                .await
                .unwrap();

            let deferred = tbl
                .optimize(OptimizeAction::Compact {
                    options: RustCompactionOptions {
                        target_rows_per_fragment: 1000,
                        defer_index_remap: true,
                        ..Default::default()
                    },
                    remap_options: None,
                })
                .await
                .unwrap();
            assert!(deferred.compaction.unwrap().fragments_removed > 0);
            assert!(
                fri_versions(&dir).await > 0,
                "expected pending FRI after deferred compaction"
            );

            for s in 0..3 {
                tbl.add(make_batch(2000 + s * 50, 50))
                    .execute()
                    .await
                    .unwrap();
            }
            (dir, tbl)
        };

        // Repro t2.mjs path 1: direct Node.js Table::optimize() over pending FRI.
        let (dir1, rust_tbl1) = setup().await;
        let napi_tbl1 = Table {
            name: rust_tbl1.name().to_string(),
            inner: Some(rust_tbl1.clone()),
        };
        let stats1 = napi_tbl1.optimize(None, None, None, None).await.unwrap();
        assert!(stats1.compaction.fragments_removed > 0);
        assert_eq!(fri_versions(&dir1).await, 0);
        assert_eq!(
            rust_tbl1
                .count_rows(Some("id = 2010".into()))
                .await
                .unwrap(),
            1
        );

        // Repro t2.mjs path 2: Node.js Table::optimize_indices({ retrain: true }) -> Table::optimize().
        let (dir2, rust_tbl2) = setup().await;
        let napi_tbl2 = Table {
            name: rust_tbl2.name().to_string(),
            inner: Some(rust_tbl2.clone()),
        };
        napi_tbl2
            .optimize_indices(Some(OptimizeIndicesOptions {
                retrain: Some(true),
                ..Default::default()
            }))
            .await
            .unwrap();
        assert_eq!(
            fri_versions(&dir2).await,
            0,
            "optimizeIndices({{ retrain: true }}) must drain pending FRI"
        );
        let stats2 = napi_tbl2.optimize(None, None, None, None).await.unwrap();
        assert!(stats2.compaction.fragments_removed > 0);
        assert_eq!(
            rust_tbl2
                .count_rows(Some("id = 2010".into()))
                .await
                .unwrap(),
            1
        );
    }
}

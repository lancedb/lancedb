// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef};
use futures::StreamExt;
use lancedb::arrow::SendableRecordBatchStream;
use lancedb::dataloader::permutation::builder::{SPLIT_NAMES_CONFIG_KEY, SRC_ROW_ID_COL};
use lancedb::dataloader::permutation::reader::PermutationReader as CoreReader;
use lancedb::dataloader::permutation::split::SPLIT_ID_COLUMN;
use lancedb::dataloader::permutation::window::{WINDOW_ANCHOR_COL, WINDOW_START_COL};
use lancedb::ipc::batches_to_ipc_file;
use lancedb::query::{QueryExecutionOptions, Select};
use lancedb::table::{BaseTable, Filter};
use napi::Env;
use napi::bindgen_prelude::{BigInt, Buffer, Either, PromiseRaw};
use napi_derive::napi;

use crate::error::{NapiErrorExt, convert_error};
use crate::table::Table;
use crate::util::schema_to_buffer;

const DEFAULT_BATCH_SIZE: u32 = 1024;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

#[napi(object)]
pub struct NativePermutationOptions {
    pub split: Either<String, f64>,
    pub columns: Option<Vec<String>>,
    pub offset: Option<f64>,
    pub limit: Option<f64>,
    pub batch_size: Option<f64>,
}

/// Native handle for reading rows from a pinned permutation plan.
#[napi]
pub struct NativePermutationReader {
    inner: CoreReader,
    selection: Select,
    schema: SchemaRef,
    batch_size: u32,
}

/// Safe, pull-driven stream over Arrow IPC batches produced by a permutation reader.
#[napi]
pub struct NativePermutationStream {
    inner: futures::lock::Mutex<Option<SendableRecordBatchStream>>,
}

impl NativePermutationStream {
    fn open(stream: SendableRecordBatchStream) -> Self {
        Self {
            inner: futures::lock::Mutex::new(Some(stream)),
        }
    }

    fn closed() -> Self {
        Self {
            inner: futures::lock::Mutex::new(None),
        }
    }
}

#[napi]
impl NativePermutationStream {
    /// Pull the next batch encoded as an Arrow IPC file, or `None` at end of stream.
    #[napi(catch_unwind)]
    pub async fn next_batch(&self) -> napi::Result<Option<Buffer>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(None);
        };
        let Some(next) = stream.next().await else {
            *guard = None;
            return Ok(None);
        };
        let batch = match next {
            Ok(batch) => batch,
            Err(err) => {
                *guard = None;
                return Err(convert_error(&err));
            }
        };
        match encode_batch(&batch) {
            Ok(buf) => Ok(Some(buf)),
            Err(err) => {
                *guard = None;
                Err(err)
            }
        }
    }

    /// Release the underlying stream. Idempotent.
    #[napi(catch_unwind)]
    pub async fn close(&self) -> napi::Result<()> {
        let mut guard = self.inner.lock().await;
        guard.take();
        Ok(())
    }
}

#[napi]
impl NativePermutationReader {
    /// Exact number of rows in the configured split and window.
    #[napi]
    pub fn count_rows(&self) -> BigInt {
        BigInt::from(self.inner.count_rows())
    }

    /// Projected output schema encoded as a zero-batch Arrow IPC file.
    #[napi]
    pub fn schema(&self) -> napi::Result<Buffer> {
        schema_to_buffer(self.schema.as_ref())
    }

    /// Start a new scan stream over the configured window.
    #[napi(catch_unwind)]
    pub async fn read(&self) -> napi::Result<NativePermutationStream> {
        if self.inner.count_rows() == 0 {
            return Ok(NativePermutationStream::closed());
        }
        let options =
            QueryExecutionOptions::default().with_optional_max_batch_length(Some(self.batch_size));
        let stream = self
            .inner
            .read(self.selection.clone(), options)
            .await
            .default_error()?;
        Ok(NativePermutationStream::open(stream))
    }

    /// Gather rows at the given zero-based window offsets, preserving order and duplicates.
    #[napi(catch_unwind)]
    pub async fn take_offsets(&self, offsets: Vec<f64>) -> napi::Result<Buffer> {
        let count = self.inner.count_rows();
        let mut indices = Vec::with_capacity(offsets.len());
        for raw in offsets {
            let index = parse_non_negative_safe_u64(raw, "offsets").default_error()?;
            if index >= count {
                return Err(convert_error(&lancedb::Error::InvalidInput {
                    message: format!(
                        "Offset {index} is outside the permutation window of length {count}"
                    ),
                }));
            }
            indices.push(index);
        }
        let batch = self
            .inner
            .take_offsets(&indices, self.selection.clone())
            .await
            .default_error()?;
        encode_batch(&batch)
    }
}

/// Open a pinned reader over an Embedded permutation plan and an Embedded or Enterprise base table.
#[napi(catch_unwind)]
pub fn open_permutation_reader<'env>(
    env: &'env Env,
    base: &Table,
    plan: &Table,
    options: NativePermutationOptions,
) -> napi::Result<PromiseRaw<'env, NativePermutationReader>> {
    let base = base.inner_ref()?.base_table().clone();
    let plan = plan.inner_ref()?;
    plan.as_native()
        .ok_or_else(|| lancedb::Error::NotSupported {
            message:
                "Use an Embedded permutation plan. The base table can be Embedded or Enterprise."
                    .to_owned(),
        })
        .default_error()?;
    let plan = plan.base_table().clone();
    env.spawn_future(async move { open(base, plan, options).await.default_error() })
}

async fn open(
    base: Arc<dyn BaseTable>,
    plan: Arc<dyn BaseTable>,
    options: NativePermutationOptions,
) -> lancedb::Result<NativePermutationReader> {
    let batch_size = parse_batch_size(options.batch_size)?;
    let offset = options
        .offset
        .map(|value| parse_window_value(value, "offset"))
        .transpose()?;
    let limit = options
        .limit
        .map(|value| parse_window_value(value, "limit"))
        .transpose()?;
    let selection = build_selection(options.columns)?;

    // Pin the plan snapshot before reading metadata or constructing the core reader.
    let plan = plan.checkout_current().await?;
    let plan_schema = plan.schema().await?;
    let has_column = |name| plan_schema.column_with_name(name).is_some();
    if has_column(WINDOW_START_COL) || has_column(WINDOW_ANCHOR_COL) {
        return Err(lancedb::Error::InvalidInput {
            message: "This permutation plan is made of windows of rows, which Node.js cannot \
                      read yet. Read it from Python or Rust."
                .to_owned(),
        });
    }
    let split = resolve_split(plan_schema.as_ref(), options.split)?;
    validate_plan_row_ids(&plan, plan_schema.as_ref(), split).await?;

    let mut inner = CoreReader::try_from_tables(base, plan, split).await?;
    if let Some(offset) = offset {
        inner = inner.with_offset(offset).await?;
    }
    if let Some(limit) = limit {
        inner = inner.with_limit(limit).await?;
    }
    let schema = inner.output_schema(selection.clone()).await?;

    Ok(NativePermutationReader {
        inner,
        selection,
        schema,
        batch_size,
    })
}

fn encode_batch(batch: &RecordBatch) -> napi::Result<Buffer> {
    let bytes = batches_to_ipc_file(std::slice::from_ref(batch)).default_error()?;
    Ok(Buffer::from(bytes))
}

fn parse_non_negative_safe_u64(value: f64, name: &str) -> lancedb::Result<u64> {
    if !value.is_finite() || value < 0.0 || value.fract() != 0.0 || value > MAX_SAFE_INTEGER {
        return Err(lancedb::Error::InvalidInput {
            message: format!("{name} must be a non-negative safe integer, got {value}"),
        });
    }
    Ok(value as u64)
}

fn parse_window_value(value: f64, name: &str) -> lancedb::Result<u64> {
    let parsed = parse_non_negative_safe_u64(value, name)?;
    usize::try_from(parsed).map_err(|_| lancedb::Error::InvalidInput {
        message: format!("{name} exceeds the maximum supported size on this platform: {parsed}"),
    })?;
    Ok(parsed)
}

fn parse_batch_size(value: Option<f64>) -> lancedb::Result<u32> {
    let Some(value) = value else {
        return Ok(DEFAULT_BATCH_SIZE);
    };
    let parsed = parse_non_negative_safe_u64(value, "batchSize")?;
    let batch_size = u32::try_from(parsed).map_err(|_| lancedb::Error::InvalidInput {
        message: format!("batchSize must be between 1 and {}, got {parsed}", u32::MAX),
    })?;
    if batch_size == 0 {
        return Err(lancedb::Error::InvalidInput {
            message: format!("batchSize must be between 1 and {}, got 0", u32::MAX),
        });
    }
    Ok(batch_size)
}

fn build_selection(columns: Option<Vec<String>>) -> lancedb::Result<Select> {
    let Some(columns) = columns else {
        return Ok(Select::All);
    };
    if columns.is_empty() {
        return Err(lancedb::Error::InvalidInput {
            message: "columns must not be empty".to_owned(),
        });
    }
    let mut seen = HashSet::with_capacity(columns.len());
    for name in &columns {
        if name.is_empty() {
            return Err(lancedb::Error::InvalidInput {
                message: "columns entries must not be empty strings".to_owned(),
            });
        }
        if !seen.insert(name.as_str()) {
            return Err(lancedb::Error::InvalidInput {
                message: format!("columns must not contain duplicate names: {name}"),
            });
        }
    }
    drop(seen);
    Ok(Select::Columns(columns))
}

fn resolve_split(schema: &Schema, split: Either<String, f64>) -> lancedb::Result<u64> {
    match split {
        Either::B(index) => parse_non_negative_safe_u64(index, "split"),
        Either::A(name) => {
            let Some(raw) = schema.metadata().get(SPLIT_NAMES_CONFIG_KEY) else {
                return Err(lancedb::Error::InvalidInput {
                    message: "Cannot select a split by name because the permutation plan has no split_names metadata"
                        .to_owned(),
                });
            };
            let split_names: Vec<String> =
                serde_json::from_str(raw).map_err(|_| lancedb::Error::InvalidInput {
                    message: "Cannot select a split by name because split_names metadata is not a valid JSON array of strings"
                        .to_owned(),
                })?;
            let mut matches = split_names
                .iter()
                .enumerate()
                .filter(|(_, candidate)| *candidate == &name);
            let Some((index, _)) = matches.next() else {
                return Err(lancedb::Error::InvalidInput {
                    message: format!("Split '{name}' is not defined in the permutation plan"),
                });
            };
            if matches.next().is_some() {
                return Err(lancedb::Error::InvalidInput {
                    message: format!("Split name '{name}' is ambiguous. Use a split index."),
                });
            }
            Ok(index as u64)
        }
    }
}

async fn validate_plan_row_ids(
    plan: &Arc<dyn BaseTable>,
    schema: &Schema,
    split: u64,
) -> lancedb::Result<()> {
    let Some((_, row_id_field)) = schema.column_with_name(SRC_ROW_ID_COL) else {
        return Err(lancedb::Error::InvalidInput {
            message: "Permutation table must contain a column named row_id".to_owned(),
        });
    };
    if row_id_field.data_type() != &DataType::UInt64 {
        return Err(lancedb::Error::InvalidInput {
            message: format!(
                "Permutation table column row_id must have type UInt64, got {}",
                row_id_field.data_type()
            ),
        });
    }
    if schema.column_with_name(SPLIT_ID_COLUMN).is_none() {
        return Err(lancedb::Error::InvalidInput {
            message: "Permutation table must contain a column named split_id".to_owned(),
        });
    }
    if row_id_field.is_nullable() {
        let filter = Filter::Sql(format!(
            "{SPLIT_ID_COLUMN} = {split} AND {SRC_ROW_ID_COL} IS NULL"
        ));
        let null_count = plan.count_rows(Some(filter)).await?;
        if null_count > 0 {
            return Err(lancedb::Error::InvalidInput {
                message: format!(
                    "Permutation table contains {null_count} null row_id value(s) in split {split}"
                ),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_schema::Schema;
    use lancedb::arrow::SimpleRecordBatchStream;

    use super::{NativePermutationStream, SPLIT_NAMES_CONFIG_KEY, resolve_split};
    use napi::bindgen_prelude::Either;

    #[test]
    fn resolve_split_rejects_ambiguous_names_only() {
        let schema = Schema::empty().with_metadata(std::collections::HashMap::from([(
            SPLIT_NAMES_CONFIG_KEY.to_owned(),
            r#"["train", "train", "test"]"#.to_owned(),
        )]));
        let err = resolve_split(&schema, Either::A("train".into())).unwrap_err();
        assert!(err.to_string().contains("is ambiguous"));
        assert_eq!(resolve_split(&schema, Either::A("test".into())).unwrap(), 2);
        assert_eq!(resolve_split(&schema, Either::B(1.0)).unwrap(), 1);
    }

    struct DropSentinel(Arc<AtomicUsize>);

    impl Drop for DropSentinel {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn close_drops_unpolled_stream_once_before_wrapper_drops() {
        let drops = Arc::new(AtomicUsize::new(0));
        let sentinel = DropSentinel(Arc::clone(&drops));
        let inner = futures::stream::unfold(sentinel, |sentinel| async move {
            let _ = sentinel;
            None::<(lancedb::Result<arrow_array::RecordBatch>, DropSentinel)>
        });
        let stream = NativePermutationStream::open(Box::pin(SimpleRecordBatchStream::new(
            inner,
            Arc::new(Schema::empty()),
        )));

        assert_eq!(drops.load(Ordering::SeqCst), 0);
        stream.close().await.unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        stream.close().await.unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        drop(stream);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}

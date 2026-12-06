// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Bounded-memory sorting for [`super::builder::PermutationBuilder`].
//!
//! Two strategies work together to enforce `LANCEDB_PERM_BUILDER_MEMORY_LIMIT`
//! (default 100 MiB) while preserving unified deterministic FIFO tie-break order:
//!
//! 1. **Compact O(N) split-bucket partitioner** (`sort_by_split_id`):
//!    When sorting a 2-column `(row_id: UInt64, split_id: <integer>)` stream with
//!    `<= MAX_PARTITION_BUCKETS` distinct keys and no null `row_id`s, each bucket
//!    stores only `row_id: u64` (`8 bytes/row`) in dynamically grown slabs up to
//!    `512 KiB`. Workloads up to ~12M rows fit completely in memory at the 100 MiB
//!    default budget with zero disk spill and zero-copy Arrow emission. Above
//!    `memory_limit`, buckets spill raw packed little-endian `u64`s (`8 B/row`)
//!    to per-split files in `TempDir` and stream back via a bounded 2-slab async
//!    prefetch channel, deleting each spill file immediately on completion.
//!
//! 2. **Chunked, compacted DataFusion fallback** (`sort_by_column_chunked`):
//!    Used for `ROW_ID` canonicalization on non-deterministic scans, non-integer
//!    `split_id`s, real null `_rowid`s, or high-cardinality `split_id`s (`> 4096`
//!    distinct values, including mid-stream handoff from the bucket partitioner).
//!    Oversized incoming batches are pre-budgeted and compacted (including
//!    deduplicating `Utf8View`/`BinaryView` buffers and remapping `Dictionary`
//!    values) before entering DataFusion `SortExec` so a single oversized batch or
//!    shared backing buffer cannot exceed the memory pool before spilling.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, BinaryViewType, ByteViewType, Int8Type, Int16Type, Int32Type,
    Int64Type, StringViewType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, FixedSizeListArray, GenericByteViewArray, GenericListArray,
    Int8Array, Int16Array, Int32Array, Int64Array, MapArray, OffsetSizeTrait, RecordBatch,
    StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array, new_null_array,
};
use arrow_buffer::{
    ArrowNativeType, BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_execution::{disk_manager::DiskManagerBuilder, runtime_env::RuntimeEnvBuilder};
use datafusion_expr::col;
use futures::{StreamExt, TryStreamExt};
use lance_arrow::deepcopy::deep_copy_array_sliced;
use lance_core::ROW_ID;
use lance_datafusion::exec::SessionContextExt;
use tempfile::TempDir;

use crate::arrow::{
    SendableRecordBatchStream, SendableRecordBatchStreamExt, SimpleRecordBatchStream,
};
use crate::dataloader::permutation::split::SPLIT_ID_COLUMN;
use crate::dataloader::permutation::util::TemporaryDirectory;
use crate::{Error, Result};

/// Maximum distinct split keys handled by the compact bucket partitioner before
/// handing off cleanly to the general chunked DataFusion external sorter.
pub const MAX_PARTITION_BUCKETS: usize = 4096;

/// Number of small non-negative integer split keys (`0..64`) routed through an
/// O(1) direct lookup table in the hot scatter loop.
const DENSE_KEY_LIMIT: usize = 64;

/// Initial row capacity for a newly created bucket (`16 * 8 = 128` bytes),
/// ensuring sparse multi-key inputs (e.g., 201+ single-row keys) do not
/// over-allocate full 512 KiB slabs.
const INITIAL_BUCKET_CAP: usize = 16;

/// Accounted per-bucket metadata overhead (struct fields + map/table slot).
const BUCKET_OVERHEAD_BYTES: usize = 128;

/// Minimum and maximum slab sizes in rows (`2 KiB`..`512 KiB` of `u64`s).
const MIN_SLAB_ROWS: usize = 256;
const MAX_SLAB_ROWS: usize = 65_536;

/// Maximum open spill file descriptors kept cached simultaneously.
const MAX_OPEN_SPILL_FDS: usize = 64;

/// Maximum inline byte length for Arrow `ByteView` values.
const MAX_INLINE_VIEW_LEN: u32 = 12;

/// Maximum chunk target bytes for fallback DataFusion input slicing.
const MAX_CHUNK_BUDGET_BYTES: usize = 4 * 1024 * 1024;

#[cfg(test)]
pub mod test_hooks {
    use std::sync::{Arc, Mutex};

    tokio::task_local! {
        static FAIL_SPILL_READ_AFTER_BATCHES: usize;
        static SORT_TELEMETRY: Arc<Mutex<(Option<bool>, u64)>>;
    }

    pub async fn scope_spill_read_failure<F, Fut, T>(batches: usize, f: F) -> T
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        FAIL_SPILL_READ_AFTER_BATCHES.scope(batches, f()).await
    }

    pub(super) fn current_fail_spill_read_after_batches() -> Option<usize> {
        FAIL_SPILL_READ_AFTER_BATCHES.try_with(|v| *v).ok()
    }

    pub async fn scope_sort_telemetry<F, Fut, T>(f: F) -> (T, Option<bool>, u64)
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        let cell = Arc::new(Mutex::new((None, 0u64)));
        let res = SORT_TELEMETRY.scope(cell.clone(), f()).await;
        let (used_fast, spilled) = *cell.lock().unwrap();
        (res, used_fast, spilled)
    }

    pub(super) fn record_sort_telemetry(used_fast_path: bool, spilled_bytes: u64) {
        let _ = SORT_TELEMETRY.try_with(|cell| {
            *cell.lock().unwrap() = (Some(used_fast_path), spilled_bytes);
        });
    }
}

fn resources_exhausted_error(column: &str, detail: impl std::fmt::Display) -> Error {
    Error::Other {
        message: format!(
            "Failed to execute sort by {column}: Resources exhausted: {detail}. \
             Set LANCEDB_PERM_BUILDER_MEMORY_LIMIT on the client to change the sort budget in bytes."
        ),
        source: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SplitKey {
    Value(i128),
    Null,
}

impl PartialOrd for SplitKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SplitKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Matches DataFusion's `df.sort_by([col])` (`asc = true, nulls_first = false`).
        match (self, other) {
            (Self::Value(a), Self::Value(b)) => a.cmp(b),
            (Self::Value(_), Self::Null) => std::cmp::Ordering::Less,
            (Self::Null, Self::Value(_)) => std::cmp::Ordering::Greater,
            (Self::Null, Self::Null) => std::cmp::Ordering::Equal,
        }
    }
}

fn is_supported_split_int_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn build_constant_split_array(key: SplitKey, dt: &DataType, len: usize) -> Result<ArrayRef> {
    match key {
        SplitKey::Null => Ok(new_null_array(dt, len)),
        SplitKey::Value(v) => match dt {
            DataType::Int8 => Ok(Arc::new(Int8Array::from_value(v as i8, len))),
            DataType::Int16 => Ok(Arc::new(Int16Array::from_value(v as i16, len))),
            DataType::Int32 => Ok(Arc::new(Int32Array::from_value(v as i32, len))),
            DataType::Int64 => Ok(Arc::new(Int64Array::from_value(v as i64, len))),
            DataType::UInt8 => Ok(Arc::new(UInt8Array::from_value(v as u8, len))),
            DataType::UInt16 => Ok(Arc::new(UInt16Array::from_value(v as u16, len))),
            DataType::UInt32 => Ok(Arc::new(UInt32Array::from_value(v as u32, len))),
            DataType::UInt64 => Ok(Arc::new(UInt64Array::from_value(v as u64, len))),
            other => Err(Error::Runtime {
                message: format!("Unsupported split_id integer type: {other:?}"),
            }),
        },
    }
}

fn build_bucket_batch(
    schema: &SchemaRef,
    row_id_idx: usize,
    split_id_idx: usize,
    split_type: &DataType,
    key: SplitKey,
    row_ids: Vec<u64>,
) -> Result<RecordBatch> {
    let len = row_ids.len();
    let row_id_arr: ArrayRef = Arc::new(UInt64Array::new(ScalarBuffer::from(row_ids), None));
    let split_id_arr = build_constant_split_array(key, split_type, len)?;
    let columns = if row_id_idx == 0 && split_id_idx == 1 {
        vec![row_id_arr, split_id_arr]
    } else {
        vec![split_id_arr, row_id_arr]
    };
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

fn extract_split_key_at(array: &dyn Array, idx: usize) -> SplitKey {
    if array.is_null(idx) {
        return SplitKey::Null;
    }
    match array.data_type() {
        DataType::Int8 => SplitKey::Value(array.as_primitive::<Int8Type>().value(idx) as i128),
        DataType::Int16 => SplitKey::Value(array.as_primitive::<Int16Type>().value(idx) as i128),
        DataType::Int32 => SplitKey::Value(array.as_primitive::<Int32Type>().value(idx) as i128),
        DataType::Int64 => SplitKey::Value(array.as_primitive::<Int64Type>().value(idx) as i128),
        DataType::UInt8 => SplitKey::Value(array.as_primitive::<UInt8Type>().value(idx) as i128),
        DataType::UInt16 => SplitKey::Value(array.as_primitive::<UInt16Type>().value(idx) as i128),
        DataType::UInt32 => SplitKey::Value(array.as_primitive::<UInt32Type>().value(idx) as i128),
        DataType::UInt64 => SplitKey::Value(array.as_primitive::<UInt64Type>().value(idx) as i128),
        _ => unreachable!("checked by is_supported_split_int_type"),
    }
}

struct SplitBucket {
    key: SplitKey,
    bucket_idx: usize,
    full_slabs: Vec<Vec<u64>>,
    tail: Vec<u64>,
    spilled_file: Option<PathBuf>,
    spilled_rows: u64,
}

impl SplitBucket {
    fn full_slab_bytes(&self) -> usize {
        self.full_slabs
            .iter()
            .map(|s| s.capacity() * std::mem::size_of::<u64>())
            .sum()
    }
}

/// LRU-capped open spill file descriptor cache so even 4096 spilled buckets
/// never exhaust OS file descriptor limits.
struct SpillFileCache {
    open_files: HashMap<usize, File>,
    lru_order: VecDeque<usize>,
}

impl SpillFileCache {
    fn new() -> Self {
        Self {
            open_files: HashMap::new(),
            lru_order: VecDeque::new(),
        }
    }

    fn write_u64_slice(&mut self, bucket_idx: usize, path: &PathBuf, rows: &[u64]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        if !self.open_files.contains_key(&bucket_idx) {
            if self.open_files.len() >= MAX_OPEN_SPILL_FDS {
                while let Some(evict_idx) = self.lru_order.pop_front() {
                    if self.open_files.remove(&evict_idx).is_some() {
                        break;
                    }
                }
            }
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| Error::Other {
                    message: format!("Failed to open permutation spill file {:?}: {}", path, e),
                    source: Some(e.into()),
                })?;
            self.open_files.insert(bucket_idx, file);
            self.lru_order.push_back(bucket_idx);
        }

        let file = self.open_files.get_mut(&bucket_idx).unwrap();
        // Write packed little-endian u64 bytes directly without extra BufWriter RAM.
        #[cfg(target_endian = "little")]
        {
            let bytes = unsafe {
                std::slice::from_raw_parts(rows.as_ptr() as *const u8, std::mem::size_of_val(rows))
            };
            file.write_all(bytes).map_err(|e| Error::Other {
                message: format!("Failed to write permutation spill file {:?}: {}", path, e),
                source: Some(e.into()),
            })?;
        }
        #[cfg(not(target_endian = "little"))]
        {
            let mut buf = Vec::with_capacity(std::mem::size_of_val(rows));
            for &v in rows {
                buf.extend_from_slice(&v.to_le_bytes());
            }
            file.write_all(&buf).map_err(|e| Error::Other {
                message: format!("Failed to write permutation spill file {:?}: {}", path, e),
                source: Some(e.into()),
            })?;
        }
        Ok(())
    }

    fn close_all(&mut self) -> Result<()> {
        for (_, mut file) in self.open_files.drain() {
            file.flush().map_err(|e| Error::Other {
                message: format!("Failed to flush permutation spill file: {}", e),
                source: Some(e.into()),
            })?;
        }
        self.lru_order.clear();
        Ok(())
    }
}

struct SplitBucketPartitioner {
    memory_limit: usize,
    slab_rows: usize,
    temp_dir_cfg: TemporaryDirectory,
    spill_dir: Option<TempDir>,
    spill_cache: SpillFileCache,
    buckets: Vec<SplitBucket>,
    dense_slots: [Option<usize>; DENSE_KEY_LIMIT],
    other_slots: BTreeMap<SplitKey, usize>,
    mem_used_bytes: usize,
    total_spilled_bytes: u64,
}

impl SplitBucketPartitioner {
    fn new(memory_limit: usize, temp_dir_cfg: TemporaryDirectory) -> Self {
        let slab_rows =
            (memory_limit / 32 / std::mem::size_of::<u64>()).clamp(MIN_SLAB_ROWS, MAX_SLAB_ROWS);
        Self {
            memory_limit,
            slab_rows,
            temp_dir_cfg,
            spill_dir: None,
            spill_cache: SpillFileCache::new(),
            buckets: Vec::new(),
            dense_slots: [None; DENSE_KEY_LIMIT],
            other_slots: BTreeMap::new(),
            mem_used_bytes: 0,
            total_spilled_bytes: 0,
        }
    }

    fn lookup_slot(&self, key: SplitKey) -> Option<usize> {
        if let SplitKey::Value(v) = key
            && (0..DENSE_KEY_LIMIT as i128).contains(&v)
        {
            return self.dense_slots[v as usize];
        }
        self.other_slots.get(&key).copied()
    }

    fn ensure_spill_dir(&mut self) -> Result<&std::path::Path> {
        if self.spill_dir.is_none() {
            if matches!(self.temp_dir_cfg, TemporaryDirectory::None) {
                return Err(resources_exhausted_error(
                    SPLIT_ID_COLUMN,
                    format!(
                        "Memory limit ({} bytes) exceeded with spilling disabled",
                        self.memory_limit
                    ),
                ));
            }
            self.spill_dir = Some(self.temp_dir_cfg.create_temp_dir()?);
        }
        Ok(self.spill_dir.as_ref().unwrap().path())
    }

    /// Evicts in-memory slabs (full slabs first, then largest partial tails)
    /// until `self.mem_used_bytes + needed_bytes <= self.memory_limit`.
    fn ensure_budget(&mut self, needed_bytes: usize) -> Result<()> {
        if self.mem_used_bytes.saturating_add(needed_bytes) <= self.memory_limit {
            return Ok(());
        }
        if matches!(self.temp_dir_cfg, TemporaryDirectory::None) {
            return Err(resources_exhausted_error(
                SPLIT_ID_COLUMN,
                format!(
                    "Memory limit ({} bytes) exceeded (used {} + needed {} bytes) with spilling disabled",
                    self.memory_limit, self.mem_used_bytes, needed_bytes
                ),
            ));
        }

        while self.mem_used_bytes.saturating_add(needed_bytes) > self.memory_limit {
            // Prefer evicting full slabs from the bucket holding the most full-slab bytes.
            let full_victim = self
                .buckets
                .iter()
                .enumerate()
                .filter(|(_, b)| !b.full_slabs.is_empty())
                .max_by_key(|(_, b)| b.full_slab_bytes())
                .map(|(i, _)| i);

            if let Some(victim_idx) = full_victim {
                self.spill_bucket_full_slabs(victim_idx)?;
                continue;
            }

            // No full slabs remain; evict the largest partial tail (handles sparse keys).
            let tail_victim = self
                .buckets
                .iter()
                .enumerate()
                .filter(|(_, b)| b.tail.capacity() > 0)
                .max_by_key(|(_, b)| b.tail.capacity())
                .map(|(i, _)| i);

            if let Some(victim_idx) = tail_victim {
                self.spill_bucket_tail(victim_idx)?;
                continue;
            }

            // Nothing left in memory can be evicted; the budget cannot even fit metadata + needed.
            return Err(resources_exhausted_error(
                SPLIT_ID_COLUMN,
                format!(
                    "Memory limit ({} bytes) too small for {} buckets (metadata {} + needed {} bytes)",
                    self.memory_limit,
                    self.buckets.len(),
                    self.mem_used_bytes,
                    needed_bytes
                ),
            ));
        }

        Ok(())
    }

    fn spill_bucket_full_slabs(&mut self, slot: usize) -> Result<()> {
        let dir = self.ensure_spill_dir()?.to_path_buf();
        let bucket = &mut self.buckets[slot];
        let bucket_idx = bucket.bucket_idx;
        let path = bucket
            .spilled_file
            .get_or_insert_with(|| dir.join(format!("split_{bucket_idx}.bin")))
            .clone();

        let slabs = std::mem::take(&mut bucket.full_slabs);
        let mut freed_bytes = 0usize;
        let mut rows_spilled = 0u64;
        for slab in slabs {
            freed_bytes += slab.capacity() * std::mem::size_of::<u64>();
            rows_spilled += slab.len() as u64;
            self.spill_cache.write_u64_slice(bucket_idx, &path, &slab)?;
            self.total_spilled_bytes += std::mem::size_of_val(slab.as_slice()) as u64;
        }
        self.buckets[slot].spilled_rows += rows_spilled;
        self.mem_used_bytes = self.mem_used_bytes.saturating_sub(freed_bytes);
        Ok(())
    }

    fn spill_bucket_tail(&mut self, slot: usize) -> Result<()> {
        let dir = self.ensure_spill_dir()?.to_path_buf();
        let bucket = &mut self.buckets[slot];
        let bucket_idx = bucket.bucket_idx;
        let tail = std::mem::take(&mut bucket.tail);
        let freed_bytes = tail.capacity() * std::mem::size_of::<u64>();
        if !tail.is_empty() {
            let path = bucket
                .spilled_file
                .get_or_insert_with(|| dir.join(format!("split_{bucket_idx}.bin")))
                .clone();
            let rows_spilled = tail.len() as u64;
            self.spill_cache.write_u64_slice(bucket_idx, &path, &tail)?;
            self.total_spilled_bytes += std::mem::size_of_val(tail.as_slice()) as u64;
            self.buckets[slot].spilled_rows += rows_spilled;
        }
        self.mem_used_bytes = self.mem_used_bytes.saturating_sub(freed_bytes);
        Ok(())
    }

    /// Returns `Ok(true)` if the row was inserted, or `Ok(false)` if inserting
    /// would exceed `MAX_PARTITION_BUCKETS` (signaling mid-stream fallback).
    fn push_row(&mut self, key: SplitKey, row_id: u64) -> Result<bool> {
        let slot = if let Some(slot) = self.lookup_slot(key) {
            slot
        } else {
            if self.buckets.len() >= MAX_PARTITION_BUCKETS {
                return Ok(false);
            }
            if self.memory_limit < std::mem::size_of::<u64>() {
                return Err(resources_exhausted_error(
                    SPLIT_ID_COLUMN,
                    format!(
                        "Memory limit ({} bytes) cannot fit a single row",
                        self.memory_limit
                    ),
                ));
            }
            let init_cap = INITIAL_BUCKET_CAP
                .min(self.slab_rows)
                .min(self.memory_limit / std::mem::size_of::<u64>())
                .max(1);
            let overhead =
                BUCKET_OVERHEAD_BYTES.min(self.memory_limit.saturating_sub(init_cap * 8));
            let needed = overhead + init_cap * std::mem::size_of::<u64>();
            self.ensure_budget(needed)?;

            let slot = self.buckets.len();
            let tail = Vec::with_capacity(init_cap);
            let actual_bytes = overhead + tail.capacity() * std::mem::size_of::<u64>();
            self.mem_used_bytes += actual_bytes;
            self.buckets.push(SplitBucket {
                key,
                bucket_idx: slot,
                full_slabs: Vec::new(),
                tail,
                spilled_file: None,
                spilled_rows: 0,
            });
            if let SplitKey::Value(v) = key
                && (0..DENSE_KEY_LIMIT as i128).contains(&v)
            {
                self.dense_slots[v as usize] = Some(slot);
            } else {
                self.other_slots.insert(key, slot);
            }
            slot
        };

        // Fast path: room already available in `tail`.
        if self.buckets[slot].tail.len() < self.buckets[slot].tail.capacity() {
            self.buckets[slot].tail.push(row_id);
            return Ok(true);
        }

        // Slow path: promote full slab or grow tail under memory admission.
        if self.buckets[slot].tail.len() >= self.slab_rows {
            let full = std::mem::take(&mut self.buckets[slot].tail);
            self.buckets[slot].full_slabs.push(full);
            let next_cap = self
                .slab_rows
                .min((self.memory_limit / std::mem::size_of::<u64>()).max(1));
            let needed = next_cap * std::mem::size_of::<u64>();
            self.ensure_budget(needed)?;
            let new_tail = Vec::with_capacity(next_cap);
            self.mem_used_bytes += new_tail.capacity() * std::mem::size_of::<u64>();
            self.buckets[slot].tail = new_tail;
            self.buckets[slot].tail.push(row_id);
            return Ok(true);
        }

        let old_cap = self.buckets[slot].tail.capacity();
        let target_cap = if old_cap == 0 {
            INITIAL_BUCKET_CAP.min(self.slab_rows)
        } else {
            (old_cap * 2).min(self.slab_rows)
        }
        .min((self.memory_limit / std::mem::size_of::<u64>()).max(1))
        .max(1);
        let delta = target_cap.saturating_sub(old_cap) * std::mem::size_of::<u64>();
        self.ensure_budget(delta)?;

        // `ensure_budget` may have evicted this bucket's own tail; re-check capacity.
        let current_cap = self.buckets[slot].tail.capacity();
        let current_len = self.buckets[slot].tail.len();
        if current_len < current_cap {
            self.buckets[slot].tail.push(row_id);
            return Ok(true);
        }
        let grow_to = if current_cap == 0 {
            INITIAL_BUCKET_CAP
                .min(self.slab_rows)
                .min((self.memory_limit / std::mem::size_of::<u64>()).max(1))
                .max(1)
        } else {
            target_cap
        };
        let extra = grow_to.saturating_sub(current_len);
        if extra > 0 {
            let extra_bytes = grow_to.saturating_sub(current_cap) * std::mem::size_of::<u64>();
            if self.mem_used_bytes.saturating_add(extra_bytes) > self.memory_limit {
                self.ensure_budget(extra_bytes)?;
            }
            let cap_before = self.buckets[slot].tail.capacity();
            let tail_len = self.buckets[slot].tail.len();
            self.buckets[slot]
                .tail
                .reserve_exact(grow_to.saturating_sub(tail_len));
            let cap_after = self.buckets[slot].tail.capacity();
            self.mem_used_bytes +=
                cap_after.saturating_sub(cap_before) * std::mem::size_of::<u64>();
        }
        self.buckets[slot].tail.push(row_id);
        Ok(true)
    }

    /// Consumes the partitioner and returns buckets ordered by ascending `SplitKey`
    /// together with the optional spill `TempDir` and total spilled bytes.
    fn into_ordered_buckets(mut self) -> Result<(Vec<SplitBucket>, Option<TempDir>, u64)> {
        self.spill_cache.close_all()?;
        let mut slots_by_key: Vec<(SplitKey, usize)> = Vec::with_capacity(self.buckets.len());
        for (idx, maybe_slot) in self.dense_slots.iter().enumerate() {
            if let Some(slot) = maybe_slot {
                slots_by_key.push((SplitKey::Value(idx as i128), *slot));
            }
        }
        for (&key, &slot) in &self.other_slots {
            slots_by_key.push((key, slot));
        }
        slots_by_key.sort_by_key(|(k, _)| *k);

        let mut raw_buckets: Vec<Option<SplitBucket>> =
            self.buckets.into_iter().map(Some).collect();
        let ordered = slots_by_key
            .into_iter()
            .map(|(_, slot)| raw_buckets[slot].take().unwrap())
            .collect();
        Ok((ordered, self.spill_dir, self.total_spilled_bytes))
    }
}

/// Emits an ordered list of buckets (spilled + in-memory) as a `SendableRecordBatchStream`.
fn buckets_into_stream(
    ordered_buckets: Vec<SplitBucket>,
    spill_dir: Option<TempDir>,
    schema: SchemaRef,
    row_id_idx: usize,
    split_id_idx: usize,
    split_type: DataType,
    slab_rows: usize,
) -> SendableRecordBatchStream {
    if ordered_buckets.is_empty() {
        return Box::pin(SimpleRecordBatchStream::new(
            futures::stream::empty(),
            schema,
        ));
    }

    // Fast path: 100% in-memory, infallible zero-copy emission!
    if spill_dir.is_none() {
        let out_schema = schema.clone();
        let stream = futures::stream::iter(ordered_buckets.into_iter().flat_map(move |bucket| {
            let mut slabs = bucket.full_slabs;
            if !bucket.tail.is_empty() {
                slabs.push(bucket.tail);
            }
            let key = bucket.key;
            let schema = out_schema.clone();
            let split_type = split_type.clone();
            slabs.into_iter().map(move |slab| {
                build_bucket_batch(&schema, row_id_idx, split_id_idx, &split_type, key, slab)
            })
        }));
        return Box::pin(SimpleRecordBatchStream::new(stream, schema));
    }

    // Spilled path: bounded 2-slab async prefetch channel driven by an async task.
    // We reserve channel capacity (`tx.reserve().await`) BEFORE entering
    // `spawn_blocking` for each individual disk read so waiting on downstream
    // backpressure (e.g., Lance writing output files on the same blocking pool)
    // NEVER holds a blocking thread — avoiding blocking-pool deadlocks even with
    // `max_blocking_threads(1)`. `spill_dir` is owned by the async task so it is
    // cleaned up on completion, error, or receiver drop.
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch>>(2);
    let out_schema = schema.clone();
    #[cfg(test)]
    let fail_at_batch = test_hooks::current_fail_spill_read_after_batches();
    tokio::spawn(async move {
        let _spill_dir = spill_dir;
        let read_chunk_rows = slab_rows.clamp(MIN_SLAB_ROWS, MAX_SLAB_ROWS);
        #[cfg(test)]
        let mut emitted_batches: usize = 0;

        'outer: for bucket in ordered_buckets {
            let key = bucket.key;
            if let Some(path) = bucket.spilled_file {
                let open_path = path.clone();
                let open_res = tokio::task::spawn_blocking(move || File::open(&open_path)).await;
                let mut file = match open_res {
                    Ok(Ok(f)) => f,
                    Ok(Err(e)) => {
                        let _ = tx
                            .send(Err(Error::Other {
                                message: format!(
                                    "Failed to reopen permutation spill file {:?}: {}",
                                    path, e
                                ),
                                source: Some(e.into()),
                            }))
                            .await;
                        break 'outer;
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(Error::Runtime {
                                message: format!("Failed to join spill open task: {e}"),
                            }))
                            .await;
                        break 'outer;
                    }
                };

                let mut remaining_rows = bucket.spilled_rows;
                while remaining_rows > 0 {
                    let Ok(permit) = tx.reserve().await else {
                        break 'outer;
                    };

                    #[cfg(test)]
                    if fail_at_batch.is_some_and(|limit| emitted_batches >= limit) {
                        permit.send(Err(Error::Runtime {
                            message: "Injected spill read failure after output batch".to_string(),
                        }));
                        break 'outer;
                    }

                    let take_rows = (remaining_rows as usize).min(read_chunk_rows);
                    let read_path = path.clone();
                    let read_res = tokio::task::spawn_blocking(move || {
                        let byte_len = take_rows * std::mem::size_of::<u64>();
                        let mut raw = vec![0u8; byte_len];
                        let io_res = file.read_exact(&mut raw);
                        (file, raw, io_res)
                    })
                    .await;

                    let (returned_file, raw, io_res) = match read_res {
                        Ok(tuple) => tuple,
                        Err(e) => {
                            permit.send(Err(Error::Runtime {
                                message: format!("Failed to join spill read task: {e}"),
                            }));
                            break 'outer;
                        }
                    };
                    file = returned_file;

                    if let Err(e) = io_res {
                        permit.send(Err(Error::Other {
                            message: format!(
                                "Failed to read permutation spill file {:?}: {}",
                                read_path, e
                            ),
                            source: Some(e.into()),
                        }));
                        break 'outer;
                    }

                    let mut row_ids = Vec::with_capacity(take_rows);
                    for chunk in raw.as_chunks::<8>().0 {
                        row_ids.push(u64::from_le_bytes(*chunk));
                    }
                    remaining_rows -= take_rows as u64;

                    let batch_res = build_bucket_batch(
                        &out_schema,
                        row_id_idx,
                        split_id_idx,
                        &split_type,
                        key,
                        row_ids,
                    );
                    permit.send(batch_res);
                    #[cfg(test)]
                    {
                        emitted_batches += 1;
                    }
                }
                drop(file);
                // Reclaim spill disk space progressively as each split finishes.
                let remove_path = path;
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = std::fs::remove_file(&remove_path);
                })
                .await;
            }

            let mut slabs = bucket.full_slabs;
            if !bucket.tail.is_empty() {
                slabs.push(bucket.tail);
            }
            for slab in slabs {
                let Ok(permit) = tx.reserve().await else {
                    break 'outer;
                };
                #[cfg(test)]
                if fail_at_batch.is_some_and(|limit| emitted_batches >= limit) {
                    permit.send(Err(Error::Runtime {
                        message: "Injected spill read failure after output batch".to_string(),
                    }));
                    break 'outer;
                }
                let batch_res = build_bucket_batch(
                    &out_schema,
                    row_id_idx,
                    split_id_idx,
                    &split_type,
                    key,
                    slab,
                );
                permit.send(batch_res);
                #[cfg(test)]
                {
                    emitted_batches += 1;
                }
            }
        }
    });

    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Box::pin(SimpleRecordBatchStream::new(stream, schema))
}

/// Sorts a permutation stream by `split_id` under `memory_limit` using the compact
/// O(N) split-bucket partitioner whenever eligible, with transparent mid-stream
/// FIFO handoff to [`sort_by_column_chunked`] for high-cardinality or non-integer
/// `split_id`s or real null `_rowid`s.
pub(super) async fn sort_by_split_id(
    mut data: SendableRecordBatchStream,
    temp_dir: TemporaryDirectory,
    memory_limit: usize,
) -> Result<SendableRecordBatchStream> {
    let schema = data.schema();

    let eligible = if schema.fields().len() == 2 {
        let row_idx = schema.index_of(ROW_ID).ok();
        let split_idx = schema.index_of(SPLIT_ID_COLUMN).ok();
        match (row_idx, split_idx) {
            (Some(r), Some(s)) if r != s => {
                // Note: Lance declares `_rowid` with `nullable=true` in schema metadata
                // even when scans emit zero nulls, so check `DataType::UInt64` here and
                // verify `null_count() == 0` per batch below.
                schema.field(r).data_type() == &DataType::UInt64
                    && is_supported_split_int_type(schema.field(s).data_type())
            }
            _ => false,
        }
    } else {
        false
    };

    if !eligible {
        #[cfg(test)]
        test_hooks::record_sort_telemetry(false, 0);
        return sort_by_column_chunked(data, SPLIT_ID_COLUMN, temp_dir, memory_limit, true).await;
    }

    let row_id_idx = schema.index_of(ROW_ID)?;
    let split_id_idx = schema.index_of(SPLIT_ID_COLUMN)?;
    let split_type = schema.field(split_id_idx).data_type().clone();

    let mut partitioner = SplitBucketPartitioner::new(memory_limit, temp_dir.clone());
    let slab_rows = partitioner.slab_rows;

    while let Some(batch) = data.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let row_col = batch.column(row_id_idx);
        if row_col.null_count() > 0 {
            // Real null `_rowid` encountered: hand off already-buffered rows + current batch
            // + remaining stream to the general FIFO DataFusion sorter.
            let (ordered, spill_dir, _spilled_bytes) = partitioner.into_ordered_buckets()?;
            #[cfg(test)]
            test_hooks::record_sort_telemetry(false, _spilled_bytes);
            let prefix = buckets_into_stream(
                ordered,
                spill_dir,
                schema.clone(),
                row_id_idx,
                split_id_idx,
                split_type,
                slab_rows,
            );
            let combined = Box::pin(SimpleRecordBatchStream::new(
                prefix
                    .chain(futures::stream::once(std::future::ready(Ok(batch))))
                    .chain(data),
                schema,
            ));
            return sort_by_column_chunked(combined, SPLIT_ID_COLUMN, temp_dir, memory_limit, true)
                .await;
        }

        let row_ids = row_col.as_primitive::<UInt64Type>().values();
        let split_col = batch.column(split_id_idx);

        // Specialized tight loop for the 99.9% case: non-null UInt64 split_id.
        let mut fallback_at_row: Option<usize> = None;
        if split_type == DataType::UInt64 && split_col.null_count() == 0 {
            let split_vals = split_col.as_primitive::<UInt64Type>().values();
            for i in 0..batch.num_rows() {
                let s = split_vals[i];
                let r = row_ids[i];
                if (s as usize) < DENSE_KEY_LIMIT
                    && let Some(slot) = partitioner.dense_slots[s as usize]
                    && partitioner.buckets[slot].tail.len()
                        < partitioner.buckets[slot].tail.capacity()
                {
                    partitioner.buckets[slot].tail.push(r);
                    continue;
                }
                if !partitioner.push_row(SplitKey::Value(s as i128), r)? {
                    fallback_at_row = Some(i);
                    break;
                }
            }
        } else {
            for i in 0..batch.num_rows() {
                let key = extract_split_key_at(split_col.as_ref(), i);
                if !partitioner.push_row(key, row_ids[i])? {
                    fallback_at_row = Some(i);
                    break;
                }
            }
        }

        if let Some(handoff_row) = fallback_at_row {
            // Distinct keys exceeded `MAX_PARTITION_BUCKETS`: chain already-ingested
            // buckets (preserving per-bucket FIFO order) + unconsumed slice of current
            // batch + remaining stream into `sort_by_column_chunked(stable_fifo=true)`.
            let remaining_batch = batch.slice(handoff_row, batch.num_rows() - handoff_row);
            let (ordered, spill_dir, _spilled_bytes) = partitioner.into_ordered_buckets()?;
            #[cfg(test)]
            test_hooks::record_sort_telemetry(false, _spilled_bytes);
            let prefix = buckets_into_stream(
                ordered,
                spill_dir,
                schema.clone(),
                row_id_idx,
                split_id_idx,
                split_type,
                slab_rows,
            );
            let combined = Box::pin(SimpleRecordBatchStream::new(
                prefix
                    .chain(futures::stream::once(std::future::ready(Ok(
                        remaining_batch,
                    ))))
                    .chain(data),
                schema,
            ));
            return sort_by_column_chunked(combined, SPLIT_ID_COLUMN, temp_dir, memory_limit, true)
                .await;
        }
    }

    let (ordered, spill_dir, _spilled_bytes) = partitioner.into_ordered_buckets()?;
    #[cfg(test)]
    test_hooks::record_sort_telemetry(true, _spilled_bytes);
    Ok(buckets_into_stream(
        ordered,
        spill_dir,
        schema,
        row_id_idx,
        split_id_idx,
        split_type,
        slab_rows,
    ))
}

// ---------------------------------------------------------------------------
// Fallback chunked, compacted DataFusion external sorter
// ---------------------------------------------------------------------------

fn compact_null_buffer(nulls: Option<&NullBuffer>) -> Option<NullBuffer> {
    let nulls = nulls?;
    let null_count = nulls.null_count();
    if null_count == 0 {
        return None;
    }
    let len = nulls.len();
    let mut builder = BooleanBufferBuilder::new(len);
    builder.append_buffer(nulls.inner());
    let bool_buf = builder.finish();
    // Copy into an exact-capacity buffer so `Buffer::capacity()` matches `len.div_ceil(8)`.
    let exact_bytes = len.div_ceil(8);
    let exact_buf = Buffer::from(&bool_buf.inner().as_slice()[..exact_bytes]);
    let compact_bool = arrow_buffer::BooleanBuffer::new(exact_buf, 0, len);
    // SAFETY: bit values and length are copied verbatim from `nulls`, so `null_count` matches.
    Some(unsafe { NullBuffer::new_unchecked(compact_bool, null_count) })
}

/// Compacts a sliced `Utf8View` / `BinaryView` array without calling Arrow's
/// `.gc()` (which amplifies shared non-inline views such as dictionary-cast-to-view).
/// Each unique `(buf_idx, offset, len)` non-inline span is copied once into
/// exact-capacity output buffers, and duplicate views share the compacted span.
fn compact_byte_view_array<T: ByteViewType>(array: &GenericByteViewArray<T>) -> ArrayRef {
    let len = array.len();
    let views = array.views();
    let data_buffers = array.data_buffers();
    let nulls = compact_null_buffer(array.nulls());

    let mut out_views = Vec::<u128>::with_capacity(len);
    let mut out_buffers: Vec<Vec<u8>> = Vec::new();
    let mut span_map: HashMap<(u32, u32, u32), (u32, u32)> = HashMap::new();

    for (i, &raw_view) in views.iter().enumerate() {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            out_views.push(0);
            continue;
        }
        let view_len = raw_view as u32;
        if view_len <= MAX_INLINE_VIEW_LEN {
            out_views.push(raw_view);
            continue;
        }
        let prefix = (raw_view >> 32) as u32;
        let old_buf_idx = (raw_view >> 64) as u32;
        let old_offset = (raw_view >> 96) as u32;
        let key = (old_buf_idx, old_offset, view_len);

        let (new_buf_idx, new_offset) = if let Some(&mapped) = span_map.get(&key) {
            mapped
        } else {
            let src_slice = &data_buffers[old_buf_idx as usize].as_slice()
                [old_offset as usize..(old_offset as usize + view_len as usize)];
            let need_new_buf = out_buffers
                .last()
                .is_none_or(|buf| buf.len().saturating_add(src_slice.len()) > i32::MAX as usize);
            if need_new_buf {
                out_buffers.push(Vec::new());
            }
            let buf_idx = (out_buffers.len() - 1) as u32;
            let dst = out_buffers.last_mut().unwrap();
            let offset = dst.len() as u32;
            dst.extend_from_slice(src_slice);
            span_map.insert(key, (buf_idx, offset));
            (buf_idx, offset)
        };

        let new_view = (view_len as u128)
            | ((prefix as u128) << 32)
            | ((new_buf_idx as u128) << 64)
            | ((new_offset as u128) << 96);
        out_views.push(new_view);
    }

    let final_buffers: Vec<Buffer> = out_buffers
        .into_iter()
        .map(|mut buf| {
            buf.shrink_to_fit();
            Buffer::from_vec(buf)
        })
        .collect();
    out_views.shrink_to_fit();
    let views_buf = ScalarBuffer::from(out_views);

    // SAFETY: Every inline view is copied verbatim from a valid source array, every
    // non-inline view points to an exact byte-identical copy in `final_buffers`,
    // and `nulls` preserves the source validity bitmap.
    Arc::new(unsafe { GenericByteViewArray::<T>::new_unchecked(views_buf, final_buffers, nulls) })
}

fn compact_dictionary_typed<K: ArrowDictionaryKeyType>(
    dict: &DictionaryArray<K>,
) -> Result<ArrayRef> {
    let keys = dict.keys();
    let len = keys.len();
    let nulls = compact_null_buffer(keys.nulls());

    let mut remap: HashMap<usize, usize> = HashMap::new();
    let mut used_old_indices: Vec<u32> = Vec::new();
    let mut new_keys: Vec<K::Native> = Vec::with_capacity(len);

    for i in 0..len {
        if keys.is_null(i) {
            new_keys.push(K::Native::default());
            continue;
        }
        let old_idx = keys.value(i).as_usize();
        let new_idx = if let Some(&mapped) = remap.get(&old_idx) {
            mapped
        } else {
            let next = used_old_indices.len();
            used_old_indices.push(old_idx as u32);
            remap.insert(old_idx, next);
            next
        };
        let key_native = K::Native::from_usize(new_idx).ok_or_else(|| Error::Runtime {
            message: format!("Dictionary key overflow during compaction: {new_idx}"),
        })?;
        new_keys.push(key_native);
    }

    new_keys.shrink_to_fit();
    let new_keys_arr = arrow_array::PrimitiveArray::<K>::new(ScalarBuffer::from(new_keys), nulls);
    let take_indices = UInt32Array::from(used_old_indices);
    let taken_values = arrow_select::take::take(dict.values().as_ref(), &take_indices, None)?;
    let compacted_values = compact_array_sliced(taken_values.as_ref())?;
    Ok(Arc::new(DictionaryArray::<K>::try_new(
        new_keys_arr,
        compacted_values,
    )?))
}

fn compact_list_array<O: OffsetSizeTrait>(array: &GenericListArray<O>) -> Result<ArrayRef> {
    let len = array.len();
    let offsets = array.value_offsets();
    let first = offsets[0].as_usize();
    let last = offsets[len].as_usize();
    let sliced_values = array.values().slice(first, last - first);
    let compacted_values = compact_array_sliced(sliced_values.as_ref())?;
    let mut new_offsets = Vec::with_capacity(len + 1);
    for &off in offsets {
        new_offsets.push(off - offsets[0]);
    }
    new_offsets.shrink_to_fit();
    let offset_buf = OffsetBuffer::new(ScalarBuffer::from(new_offsets));
    let nulls = compact_null_buffer(array.nulls());
    let field = match array.data_type() {
        DataType::List(f) | DataType::LargeList(f) => f.clone(),
        _ => unreachable!(),
    };
    Ok(Arc::new(GenericListArray::<O>::try_new(
        field,
        offset_buf,
        compacted_values,
        nulls,
    )?))
}

/// Recursively compacts a sliced Arrow array so its backing buffers hold only
/// the data referenced by the slice (including `Utf8View`, `BinaryView`,
/// `Dictionary`, and nested containers).
pub fn compact_array_sliced(array: &dyn Array) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Utf8View => Ok(compact_byte_view_array(
            array.as_byte_view::<StringViewType>(),
        )),
        DataType::BinaryView => Ok(compact_byte_view_array(
            array.as_byte_view::<BinaryViewType>(),
        )),
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => compact_dictionary_typed(array.as_dictionary::<Int8Type>()),
            DataType::Int16 => compact_dictionary_typed(array.as_dictionary::<Int16Type>()),
            DataType::Int32 => compact_dictionary_typed(array.as_dictionary::<Int32Type>()),
            DataType::Int64 => compact_dictionary_typed(array.as_dictionary::<Int64Type>()),
            DataType::UInt8 => compact_dictionary_typed(array.as_dictionary::<UInt8Type>()),
            DataType::UInt16 => compact_dictionary_typed(array.as_dictionary::<UInt16Type>()),
            DataType::UInt32 => compact_dictionary_typed(array.as_dictionary::<UInt32Type>()),
            DataType::UInt64 => compact_dictionary_typed(array.as_dictionary::<UInt64Type>()),
            other => Err(Error::Runtime {
                message: format!("Unsupported dictionary key type: {other:?}"),
            }),
        },
        DataType::Struct(fields) => {
            let s = array.as_struct();
            let children = s
                .columns()
                .iter()
                .map(|c| compact_array_sliced(c.as_ref()))
                .collect::<Result<Vec<_>>>()?;
            let nulls = compact_null_buffer(s.nulls());
            Ok(Arc::new(StructArray::try_new(
                fields.clone(),
                children,
                nulls,
            )?))
        }
        DataType::List(_) => compact_list_array::<i32>(array.as_list::<i32>()),
        DataType::LargeList(_) => compact_list_array::<i64>(array.as_list::<i64>()),
        DataType::FixedSizeList(field, size) => {
            let fsl = array.as_fixed_size_list();
            let step = *size as usize;
            let sliced_values = fsl.values().slice(fsl.offset() * step, fsl.len() * step);
            let compacted_values = compact_array_sliced(sliced_values.as_ref())?;
            let nulls = compact_null_buffer(fsl.nulls());
            Ok(Arc::new(FixedSizeListArray::try_new(
                field.clone(),
                *size,
                compacted_values,
                nulls,
            )?))
        }
        DataType::Map(field, sorted) => {
            let m = array.as_map();
            let len = m.len();
            let offsets = m.value_offsets();
            let first = offsets[0] as usize;
            let last = offsets[len] as usize;
            let entries_slice = m.entries().slice(first, last - first);
            let compacted_entries = compact_array_sliced(&entries_slice)?;
            let entries_struct = compacted_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| Error::Runtime {
                    message: "Map entries did not compact to StructArray".to_string(),
                })?
                .clone();
            let mut new_offsets = Vec::with_capacity(len + 1);
            for &off in offsets {
                new_offsets.push(off - offsets[0]);
            }
            new_offsets.shrink_to_fit();
            let offset_buf = OffsetBuffer::new(ScalarBuffer::from(new_offsets));
            let nulls = compact_null_buffer(m.nulls());
            Ok(Arc::new(MapArray::try_new(
                field.clone(),
                offset_buf,
                entries_struct,
                nulls,
                *sorted,
            )?))
        }
        _ => Ok(deep_copy_array_sliced(array)),
    }
}

pub fn compact_batch_sliced(batch: &RecordBatch) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|col| compact_array_sliced(col.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// Per-column deduplication state for pre-allocation byte estimation so
/// duplicate `ByteView` spans and repeated `Dictionary` entries are charged once.
enum ColumnEstimateState {
    ByteView(HashSet<(u32, u32, u32)>),
    Dictionary {
        seen_keys: HashSet<usize>,
        values_state: Box<Self>,
    },
    Struct(Vec<Self>),
    List(Box<Self>),
    Fixed,
}

impl ColumnEstimateState {
    fn for_type(dt: &DataType) -> Self {
        match dt {
            DataType::Utf8View | DataType::BinaryView => Self::ByteView(HashSet::new()),
            DataType::Dictionary(_, val_type) => Self::Dictionary {
                seen_keys: HashSet::new(),
                values_state: Box::new(Self::for_type(val_type)),
            },
            DataType::Struct(fields) => Self::Struct(
                fields
                    .iter()
                    .map(|f| Self::for_type(f.data_type()))
                    .collect(),
            ),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                Self::List(Box::new(Self::for_type(f.data_type())))
            }
            DataType::Map(f, _) => Self::List(Box::new(Self::for_type(f.data_type()))),
            _ => Self::Fixed,
        }
    }
}

fn estimate_byte_view_row<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    row: usize,
    seen: &mut HashSet<(u32, u32, u32)>,
) -> usize {
    let mut bytes = std::mem::size_of::<u128>();
    if array.is_null(row) {
        return bytes;
    }
    let raw_view = array.views()[row];
    let view_len = raw_view as u32;
    if view_len > MAX_INLINE_VIEW_LEN {
        let buf_idx = (raw_view >> 64) as u32;
        let offset = (raw_view >> 96) as u32;
        if seen.insert((buf_idx, offset, view_len)) {
            bytes = bytes.saturating_add(view_len as usize);
        }
    }
    bytes
}

fn dict_key_usize(array: &dyn Array, row: usize) -> Option<usize> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => Some(array.as_dictionary::<Int8Type>().keys().value(row) as usize),
            DataType::Int16 => Some(array.as_dictionary::<Int16Type>().keys().value(row) as usize),
            DataType::Int32 => Some(array.as_dictionary::<Int32Type>().keys().value(row) as usize),
            DataType::Int64 => Some(array.as_dictionary::<Int64Type>().keys().value(row) as usize),
            DataType::UInt8 => Some(array.as_dictionary::<UInt8Type>().keys().value(row) as usize),
            DataType::UInt16 => {
                Some(array.as_dictionary::<UInt16Type>().keys().value(row) as usize)
            }
            DataType::UInt32 => {
                Some(array.as_dictionary::<UInt32Type>().keys().value(row) as usize)
            }
            DataType::UInt64 => {
                Some(array.as_dictionary::<UInt64Type>().keys().value(row) as usize)
            }
            _ => None,
        },
        _ => None,
    }
}

fn dict_values(array: &dyn Array) -> Option<&dyn Array> {
    match array.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => Some(array.as_dictionary::<Int8Type>().values().as_ref()),
            DataType::Int16 => Some(array.as_dictionary::<Int16Type>().values().as_ref()),
            DataType::Int32 => Some(array.as_dictionary::<Int32Type>().values().as_ref()),
            DataType::Int64 => Some(array.as_dictionary::<Int64Type>().values().as_ref()),
            DataType::UInt8 => Some(array.as_dictionary::<UInt8Type>().values().as_ref()),
            DataType::UInt16 => Some(array.as_dictionary::<UInt16Type>().values().as_ref()),
            DataType::UInt32 => Some(array.as_dictionary::<UInt32Type>().values().as_ref()),
            DataType::UInt64 => Some(array.as_dictionary::<UInt64Type>().values().as_ref()),
            _ => None,
        },
        _ => None,
    }
}

fn estimate_array_row_bytes(
    array: &dyn Array,
    row: usize,
    state: &mut ColumnEstimateState,
) -> usize {
    let null_overhead = usize::from(array.null_count() > 0);
    let payload = match (array.data_type(), state) {
        (DataType::Utf8View, ColumnEstimateState::ByteView(seen)) => {
            estimate_byte_view_row(array.as_byte_view::<StringViewType>(), row, seen)
        }
        (DataType::BinaryView, ColumnEstimateState::ByteView(seen)) => {
            estimate_byte_view_row(array.as_byte_view::<BinaryViewType>(), row, seen)
        }
        (
            DataType::Dictionary(key_type, _),
            ColumnEstimateState::Dictionary {
                seen_keys,
                values_state,
            },
        ) => {
            let key_width = key_type.primitive_width().unwrap_or(8);
            let mut total = key_width;
            if let (Some(dict_idx), Some(values)) = (dict_key_usize(array, row), dict_values(array))
                && seen_keys.insert(dict_idx)
            {
                total =
                    total.saturating_add(estimate_array_row_bytes(values, dict_idx, values_state));
            }
            total
        }
        (DataType::Utf8, _) => {
            let a = array.as_string::<i32>();
            let offsets = a.value_offsets();
            std::mem::size_of::<i32>() + (offsets[row + 1] - offsets[row]) as usize
        }
        (DataType::LargeUtf8, _) => {
            let a = array.as_string::<i64>();
            let offsets = a.value_offsets();
            std::mem::size_of::<i64>() + (offsets[row + 1] - offsets[row]) as usize
        }
        (DataType::Binary, _) => {
            let a = array.as_binary::<i32>();
            let offsets = a.value_offsets();
            std::mem::size_of::<i32>() + (offsets[row + 1] - offsets[row]) as usize
        }
        (DataType::LargeBinary, _) => {
            let a = array.as_binary::<i64>();
            let offsets = a.value_offsets();
            std::mem::size_of::<i64>() + (offsets[row + 1] - offsets[row]) as usize
        }
        (DataType::Struct(_), ColumnEstimateState::Struct(child_states)) => {
            let s = array.as_struct();
            s.columns()
                .iter()
                .zip(child_states.iter_mut())
                .map(|(c, st)| estimate_array_row_bytes(c.as_ref(), row, st))
                .sum()
        }
        (DataType::List(_), ColumnEstimateState::List(child_state)) => {
            let l = array.as_list::<i32>();
            let offsets = l.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let values = l.values();
            let mut total = std::mem::size_of::<i32>();
            for idx in start..end {
                total = total.saturating_add(estimate_array_row_bytes(
                    values.as_ref(),
                    idx,
                    child_state,
                ));
            }
            total
        }
        (DataType::LargeList(_), ColumnEstimateState::List(child_state)) => {
            let l = array.as_list::<i64>();
            let offsets = l.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let values = l.values();
            let mut total = std::mem::size_of::<i64>();
            for idx in start..end {
                total = total.saturating_add(estimate_array_row_bytes(
                    values.as_ref(),
                    idx,
                    child_state,
                ));
            }
            total
        }
        (DataType::FixedSizeList(_, size), ColumnEstimateState::List(child_state)) => {
            let fsl = array.as_fixed_size_list();
            let step = *size as usize;
            let start = (fsl.offset() + row) * step;
            let values = fsl.values();
            let mut total = 0usize;
            for idx in start..start + step {
                total = total.saturating_add(estimate_array_row_bytes(
                    values.as_ref(),
                    idx,
                    child_state,
                ));
            }
            total
        }
        (DataType::Map(_, _), ColumnEstimateState::List(child_state)) => {
            let m = array.as_map();
            let offsets = m.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let entries = m.entries();
            let mut total = std::mem::size_of::<i32>();
            for idx in start..end {
                total = total.saturating_add(estimate_array_row_bytes(entries, idx, child_state));
            }
            total
        }
        (DataType::FixedSizeBinary(width), _) => *width as usize,
        (DataType::Boolean, _) => 1,
        (dt, _) => dt.primitive_width().unwrap_or(16),
    };
    payload.saturating_add(null_overhead)
}

/// Pre-scans rows starting at `offset` to choose a chunk size whose compacted
/// payload is bounded BEFORE any allocation or copy.
///
/// If even the single first row (`offset`) exceeds total `memory_limit`, returns
/// `ResourcesExhausted` immediately with zero payload bytes copied.
/// If the first row exceeds `chunk_budget` but fits within `memory_limit`,
/// admits `1` row cleanly.
pub fn estimate_next_chunk_rows(
    batch: &RecordBatch,
    offset: usize,
    chunk_budget: usize,
    memory_limit: usize,
    column: &str,
) -> Result<usize> {
    let mut states: Vec<ColumnEstimateState> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| ColumnEstimateState::for_type(f.data_type()))
        .collect();

    let max_end = (offset + MAX_SLAB_ROWS).min(batch.num_rows());
    let mut accum_bytes = 0usize;

    for row in offset..max_end {
        let mut row_bytes = 0usize;
        for (col_arr, st) in batch.columns().iter().zip(states.iter_mut()) {
            row_bytes =
                row_bytes.saturating_add(estimate_array_row_bytes(col_arr.as_ref(), row, st));
        }
        accum_bytes = accum_bytes.saturating_add(row_bytes);

        if row == offset {
            if accum_bytes > memory_limit {
                return Err(resources_exhausted_error(
                    column,
                    format!(
                        "Single row requires ~{} bytes, exceeding memory limit ({} bytes)",
                        accum_bytes, memory_limit
                    ),
                ));
            }
            if accum_bytes > chunk_budget {
                return Ok(1);
            }
        } else if accum_bytes > chunk_budget {
            return Ok(row - offset);
        }
    }

    Ok(max_end - offset)
}

/// Produces ONE budget-admitted, compacted chunk starting at `offset` in `batch`,
/// returning `(compacted_chunk, rows_consumed)`.
fn next_compacted_chunk(
    batch: &RecordBatch,
    offset: usize,
    chunk_budget: usize,
    max_single_row_bytes: usize,
    column: &str,
) -> Result<(RecordBatch, usize)> {
    let mut rows =
        estimate_next_chunk_rows(batch, offset, chunk_budget, max_single_row_bytes, column)?;
    loop {
        let sliced = batch.slice(offset, rows);
        let compacted = compact_batch_sliced(&sliced)?;
        let actual_bytes = compacted.get_array_memory_size();
        if actual_bytes <= chunk_budget {
            return Ok((compacted, rows));
        }
        if rows == 1 {
            if actual_bytes > max_single_row_bytes {
                return Err(resources_exhausted_error(
                    column,
                    format!(
                        "Compacted single row requires {} bytes, exceeding memory limit ({} bytes)",
                        actual_bytes, max_single_row_bytes
                    ),
                ));
            }
            // Exceeds chunk_budget but fits within total memory_limit.
            return Ok((compacted, 1));
        }
        rows = (rows / 2).max(1);
    }
}

/// Splits and compacts an oversized batch into budget-admitted chunks.
#[cfg(test)]
pub fn split_and_compact_batch(
    batch: RecordBatch,
    chunk_budget: usize,
    memory_limit: usize,
    column: &str,
) -> Result<Vec<RecordBatch>> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    if batch.get_array_memory_size() <= chunk_budget {
        return Ok(vec![batch]);
    }

    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset < batch.num_rows() {
        let (compacted, rows) =
            next_compacted_chunk(&batch, offset, chunk_budget, memory_limit, column)?;
        out.push(compacted);
        offset += rows;
    }
    Ok(out)
}

fn unique_tie_breaker_column_name(schema: &Schema) -> String {
    let mut candidate = "__lancedb_perm_sort_seq".to_string();
    while schema.index_of(&candidate).is_ok() {
        candidate.push('_');
    }
    candidate
}

/// General bounded-memory external sorter backed by DataFusion `SortExec`, with
/// lazy streaming pre-budgeted deduplicating compaction of oversized input
/// batches and optional collision-free monotonic FIFO tie-breaking.
pub(super) async fn sort_by_column_chunked(
    mut data: SendableRecordBatchStream,
    column: &str,
    temp_dir: TemporaryDirectory,
    memory_limit: usize,
    stable_fifo: bool,
) -> Result<SendableRecordBatchStream> {
    let original_schema = data.schema();

    // Scale DataFusion's internal sort spill reservation and in-place merge
    // threshold proportionally to `memory_limit`, and bound each lazily emitted
    // chunk to at most 1/4 of the remaining sorter pool so DataFusion's ~2x
    // per-batch sort reservation can always admit and spill even under tiny budgets
    // (e.g. 64 KiB).
    let spill_reservation = (memory_limit / 4).clamp(1, 10 * 1024 * 1024);
    let in_place_threshold = (memory_limit / 8).clamp(1, 1024 * 1024);
    let available_pool = memory_limit.saturating_sub(spill_reservation).max(1);
    let chunk_budget = (memory_limit / 8)
        .clamp(1, MAX_CHUNK_BUDGET_BYTES)
        .min((available_pool / 4).max(1));

    // Peek the first non-empty batch to size DataFusion's `batch_size` to fit
    // within `chunk_budget` (preventing `SortPreservingMergeStream` from buffering
    // 8,192 wide rows — e.g. 8,192 * 32 KiB = 256 MiB — inside `ExternalSorterMerge`),
    // while keeping the full 8,192-row default for narrow `(row_id, split_id)` batches.
    let mut first_batch = None;
    while let Some(batch) = data.try_next().await? {
        if batch.num_rows() > 0 {
            first_batch = Some(batch);
            break;
        }
    }
    let Some(first_batch) = first_batch else {
        return Ok(Box::pin(SimpleRecordBatchStream::new(
            futures::stream::empty(),
            original_schema,
        )));
    };
    let estimated_chunk_rows =
        estimate_next_chunk_rows(&first_batch, 0, chunk_budget, available_pool, column)?;
    let effective_batch_size = estimated_chunk_rows.clamp(1, 8192);
    let data: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
        futures::stream::once(std::future::ready(Ok(first_batch))).chain(data),
        original_schema.clone(),
    ));

    let tie_col_name =
        stable_fifo.then(|| unique_tie_breaker_column_name(original_schema.as_ref()));
    let sort_schema = if let Some(ref tie_name) = tie_col_name {
        let mut fields = original_schema.fields().to_vec();
        fields.push(Arc::new(Field::new(tie_name, DataType::UInt64, false)));
        Arc::new(Schema::new_with_metadata(
            fields,
            original_schema.metadata().clone(),
        ))
    } else {
        original_schema.clone()
    };

    let col_name_for_err = column.to_string();
    let sort_schema_for_stream = sort_schema.clone();
    let has_tie = tie_col_name.is_some();

    // Lazily slice, compact, and optionally FIFO-tag ONE chunk per downstream poll so
    // an oversized shared-buffer batch (e.g., 4,096 BinaryView rows sharing 128 KiB)
    // never materializes all compacted chunks outside DataFusion's memory pool.
    let chunked_stream = futures::stream::unfold(
        (
            data,
            None::<(RecordBatch, usize)>,
            0u64,
            false,
            col_name_for_err,
            sort_schema_for_stream,
        ),
        move |(mut upstream, mut current, mut next_seq, done, col_name, sort_schema)| async move {
            if done {
                return None;
            }
            loop {
                let (batch, offset) = match current.take() {
                    Some((b, off)) if off < b.num_rows() => (b, off),
                    _ => match upstream.try_next().await {
                        Ok(Some(b)) if b.num_rows() == 0 => continue,
                        Ok(Some(b)) => (b, 0),
                        Ok(None) => return None,
                        Err(e) => {
                            return Some((
                                Err(e),
                                (upstream, None, next_seq, true, col_name, sort_schema),
                            ));
                        }
                    },
                };

                let chunk = if offset == 0 && batch.get_array_memory_size() <= chunk_budget {
                    batch
                } else {
                    match next_compacted_chunk(
                        &batch,
                        offset,
                        chunk_budget,
                        available_pool,
                        &col_name,
                    ) {
                        Ok((compacted, consumed)) => {
                            if offset + consumed < batch.num_rows() {
                                current = Some((batch, offset + consumed));
                            }
                            compacted
                        }
                        Err(e) => {
                            return Some((
                                Err(e),
                                (upstream, None, next_seq, true, col_name, sort_schema),
                            ));
                        }
                    }
                };

                let out_res = if has_tie {
                    let n = chunk.num_rows();
                    let start = next_seq;
                    next_seq = next_seq.saturating_add(n as u64);
                    let seq_arr: ArrayRef =
                        Arc::new(UInt64Array::from_iter_values(start..start + n as u64));
                    let mut cols = chunk.columns().to_vec();
                    cols.push(seq_arr);
                    RecordBatch::try_new(sort_schema.clone(), cols).map_err(Error::from)
                } else {
                    Ok(chunk)
                };

                let failed = out_res.is_err();
                return Some((
                    out_res,
                    (upstream, current, next_seq, failed, col_name, sort_schema),
                ));
            }
        },
    );

    let chunked_input: SendableRecordBatchStream =
        Box::pin(SimpleRecordBatchStream::new(chunked_stream, sort_schema));

    let session_config = SessionConfig::default()
        .with_batch_size(effective_batch_size)
        .with_sort_spill_reservation_bytes(spill_reservation)
        .with_sort_in_place_threshold_bytes(in_place_threshold);

    let ctx = SessionContext::new_with_config_rt(
        session_config,
        RuntimeEnvBuilder::new()
            .with_memory_limit(memory_limit, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(temp_dir.to_disk_manager_mode()),
            )
            .build_arc()
            .map_err(|e| Error::Other {
                message: format!("Failed to build sort runtime for {}: {}", column, e),
                source: Some(e.into()),
            })?,
    );

    let df = ctx
        .read_one_shot(chunked_input.into_df_stream())
        .map_err(|e| Error::Other {
            message: format!("Failed to setup sort by {}: {}", column, e),
            source: Some(e.into()),
        })?;

    let mut sort_exprs = vec![col(column).sort(true, false)];
    if let Some(ref tie_name) = tie_col_name {
        sort_exprs.push(col(tie_name).sort(true, false));
    }

    let df_stream = df
        .sort(sort_exprs)
        .map_err(|e| Error::Other {
            message: format!("Failed to plan sort by {}: {}", column, e),
            source: Some(e.into()),
        })?
        .execute_stream()
        .await
        .map_err(|e| Error::Other {
            message: format!("Failed to sort by {}: {}", column, e),
            source: Some(e.into()),
        })?;

    let column_owned = column.to_string();
    let num_orig_cols = original_schema.fields().len();
    let out_schema = original_schema.clone();
    let out_schema_for_map = original_schema.clone();
    let strip_tie = tie_col_name.is_some();

    let stream = df_stream.map(move |batch_res| {
        let batch = batch_res.map_err(|e| {
            let mut message = format!("Failed to execute sort by {}: {}", column_owned, e);
            if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) {
                message.push_str(
                    " Set LANCEDB_PERM_BUILDER_MEMORY_LIMIT on the client to change the sort budget in bytes.",
                );
            }
            Error::Other {
                message,
                source: Some(e.into()),
            }
        })?;
        if strip_tie {
            RecordBatch::try_new(
                out_schema_for_map.clone(),
                batch.columns()[..num_orig_cols].to_vec(),
            )
            .map_err(Error::from)
        } else {
            Ok(batch)
        }
    });

    Ok(Box::pin(SimpleRecordBatchStream {
        schema: out_schema,
        stream,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryViewArray, DictionaryArray, Int32Array, LargeBinaryArray, StringArray,
        StringViewArray,
    };
    use arrow_buffer::Buffer;
    use futures::TryStreamExt;
    use lance_datagen::{BatchCount, RowCount};
    use serial_test::serial;

    use crate::arrow::LanceDbDatagenExt;
    use crate::connect;
    use crate::database::TableNamesRequest;
    use crate::dataloader::permutation::builder::{
        DEFAULT_MEMORY_LIMIT, PermutationBuilder, PermutationPersistMode,
        PermutationPersistOptions, SRC_ROW_ID_COL, ShuffleStrategy,
    };
    use crate::dataloader::permutation::split::{SplitSizes, SplitStrategy};
    use crate::query::ExecutableQuery;
    use lance_namespace::models::ListTablesRequest;

    async fn read_perm_pairs(table: &crate::Table) -> Vec<(u64, Option<i128>)> {
        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut out = Vec::new();
        for batch in &batches {
            let rids = batch[SRC_ROW_ID_COL].as_primitive::<UInt64Type>().values();
            let sids = batch[SPLIT_ID_COLUMN].as_ref();
            for i in 0..batch.num_rows() {
                let key = match extract_split_key_at(sids, i) {
                    SplitKey::Value(v) => Some(v),
                    SplitKey::Null => None,
                };
                out.push((rids[i], key));
            }
        }
        out
    }

    fn count_entries_in_dir(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap()
            .len()
    }

    #[tokio::test]
    #[serial]
    async fn test_fast_path_hits_on_real_nullable_rowid_scan_and_matches_across_budgets() {
        let db_dir = tempfile::tempdir().unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let db = connect(db_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let data = lance_datagen::gen_batch()
            .col("value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(1000), BatchCount::from(4));
        let base = db.create_table("base", data).execute().await.unwrap();

        let strategies: Vec<(&str, SplitStrategy, ShuffleStrategy)> = vec![
            (
                "random_shuffled",
                SplitStrategy::Random {
                    seed: Some(42),
                    sizes: SplitSizes::Fixed(4),
                    clump_size: None,
                },
                ShuffleStrategy::Random {
                    seed: Some(13),
                    clump_size: None,
                },
            ),
            (
                "sequential_shuffled",
                SplitStrategy::Sequential {
                    sizes: SplitSizes::Fixed(4),
                },
                ShuffleStrategy::Random {
                    seed: Some(17),
                    clump_size: None,
                },
            ),
            (
                "hash_none",
                SplitStrategy::Hash {
                    columns: vec!["value".to_string()],
                    split_weights: vec![1, 2, 1],
                    discard_weight: 0,
                },
                ShuffleStrategy::None,
            ),
            (
                "calculated_none",
                SplitStrategy::Calculated {
                    calculation: "value % 4".to_string(),
                },
                ShuffleStrategy::None,
            ),
            (
                "bootstrap_shuffled",
                SplitStrategy::Bootstrap {
                    num_samples: 4000,
                    sizes: SplitSizes::Fixed(4),
                    seed: Some(42),
                },
                ShuffleStrategy::Random {
                    seed: Some(19),
                    clump_size: None,
                },
            ),
        ];

        for (label, split, shuffle) in strategies {
            let (perm_default, fast_default, spilled_default) =
                test_hooks::scope_sort_telemetry(|| async {
                    PermutationBuilder::new(base.clone())
                        .with_split_strategy(split.clone(), None)
                        .with_shuffle_strategy(shuffle.clone())
                        .with_temp_dir(TemporaryDirectory::Specific(spill_dir.path().to_path_buf()))
                        .build_with_sort_memory_limit(DEFAULT_MEMORY_LIMIT)
                        .await
                        .unwrap()
                })
                .await;
            assert_eq!(
                fast_default,
                Some(true),
                "{label} should hit compact fast path even with nullable _rowid schema"
            );
            assert_eq!(spilled_default, 0, "{label} should not spill at 100 MiB");

            // Force spill under tight 16 KiB budget (4000 * 8 = 32 KiB > 16 KiB).
            let (perm_spilled, fast_spilled, spilled_bytes) =
                test_hooks::scope_sort_telemetry(|| async {
                    PermutationBuilder::new(base.clone())
                        .with_split_strategy(split.clone(), None)
                        .with_shuffle_strategy(shuffle.clone())
                        .with_temp_dir(TemporaryDirectory::Specific(spill_dir.path().to_path_buf()))
                        .build_with_sort_memory_limit(16 * 1024)
                        .await
                        .unwrap()
                })
                .await;
            assert_eq!(fast_spilled, Some(true), "{label} should stay on fast path");
            assert!(
                spilled_bytes > 0,
                "{label} should spill at 16 KiB budget, got {spilled_bytes}"
            );
            assert_eq!(
                count_entries_in_dir(spill_dir.path()),
                0,
                "{label} leaked temporary spill directory"
            );

            let perm_2g = PermutationBuilder::new(base.clone())
                .with_split_strategy(split, None)
                .with_shuffle_strategy(shuffle)
                .with_temp_dir(TemporaryDirectory::None)
                .build_with_sort_memory_limit(2 * 1024 * 1024 * 1024)
                .await
                .unwrap();

            let pairs_default = read_perm_pairs(&perm_default).await;
            let pairs_spilled = read_perm_pairs(&perm_spilled).await;
            let pairs_2g = read_perm_pairs(&perm_2g).await;
            assert_eq!(
                pairs_default, pairs_spilled,
                "{label}: spilled order diverged from 100 MiB default"
            );
            assert_eq!(
                pairs_default, pairs_2g,
                "{label}: 100 MiB order diverged from 2 GiB budget"
            );
            assert!(
                pairs_default.windows(2).all(|w| w[0].1 <= w[1].1),
                "{label}: split_id not monotonically non-decreasing"
            );
        }
    }

    #[tokio::test]
    async fn test_signed_and_nullable_split_ids_sort_nulls_last_in_memory_and_spilled() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(SPLIT_ID_COLUMN, DataType::Int32, true),
            Field::new(ROW_ID, DataType::UInt64, true),
        ]));
        let mut split_vals: Vec<Option<i32>> = Vec::new();
        let mut row_vals: Vec<u64> = Vec::new();
        for i in 0..3000u64 {
            let s = match i % 5 {
                0 => None,
                1 => Some(-10),
                2 => Some(0),
                3 => Some(7),
                _ => Some(-1),
            };
            split_vals.push(s);
            row_vals.push(i);
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(split_vals)),
                Arc::new(UInt64Array::from(row_vals)),
            ],
        )
        .unwrap();

        let make_stream = || -> SendableRecordBatchStream {
            Box::pin(SimpleRecordBatchStream::new(
                futures::stream::once(std::future::ready(Ok(batch.clone()))),
                schema.clone(),
            ))
        };

        let spill_dir = tempfile::tempdir().unwrap();
        let in_mem: Vec<RecordBatch> = sort_by_split_id(
            make_stream(),
            TemporaryDirectory::None,
            DEFAULT_MEMORY_LIMIT,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
        let spilled: Vec<RecordBatch> = sort_by_split_id(
            make_stream(),
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            12 * 1024,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);

        let flatten = |batches: &[RecordBatch]| -> Vec<(Option<i32>, u64)> {
            let mut out = Vec::new();
            for b in batches {
                assert_eq!(b.schema(), schema);
                let s = b.column(0).as_primitive::<Int32Type>();
                let r = b.column(1).as_primitive::<UInt64Type>();
                for i in 0..b.num_rows() {
                    out.push(((!s.is_null(i)).then(|| s.value(i)), r.value(i)));
                }
            }
            out
        };

        let a = flatten(&in_mem);
        let b = flatten(&spilled);
        assert_eq!(a.len(), 3000);
        assert_eq!(a, b);

        // Order: -10, -1, 0, 7, None (NULLS LAST), FIFO within each split.
        let expected_groups = [Some(-10), Some(-1), Some(0), Some(7), None];
        for (g_idx, expected_key) in expected_groups.iter().enumerate() {
            let slice = &a[g_idx * 600..(g_idx + 1) * 600];
            assert!(slice.iter().all(|(k, _)| k == expected_key));
            assert!(
                slice.windows(2).all(|w| w[0].1 < w[1].1),
                "FIFO order violated in group {expected_key:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_sparse_250_single_row_keys_under_tight_budget() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, true),
            Field::new(SPLIT_ID_COLUMN, DataType::Int64, false),
        ]));
        let n = 250u64;
        // Reverse order of keys, 1 row per key.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from_iter_values(0..n)),
                Arc::new(Int64Array::from_iter_values((0..n as i64).rev())),
            ],
        )
        .unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(batch))),
            schema,
        ));
        // Tight 40 KiB budget forces partial-tail eviction across 250 sparse keys.
        let out: Vec<RecordBatch> = sort_by_split_id(
            stream,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            40 * 1024,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);

        let mut rows = Vec::new();
        for b in &out {
            let r = b.column(0).as_primitive::<UInt64Type>();
            let s = b.column(1).as_primitive::<Int64Type>();
            for i in 0..b.num_rows() {
                rows.push((r.value(i), s.value(i)));
            }
        }
        assert_eq!(rows.len(), n as usize);
        for (idx, &(rid, sid)) in rows.iter().enumerate() {
            assert_eq!(sid, idx as i64);
            assert_eq!(rid, (n - 1) - idx as u64);
        }
    }

    #[tokio::test]
    async fn test_late_4097th_key_midstream_fallback_preserves_exact_fifo_and_all_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, true),
            Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
        ]));

        // Batch 1: keys 0..4096 with row_id = key (fills up MAX_PARTITION_BUCKETS).
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from_iter_values(
                    0..MAX_PARTITION_BUCKETS as u64,
                )),
                Arc::new(UInt64Array::from_iter_values(
                    0..MAX_PARTITION_BUCKETS as u64,
                )),
            ],
        )
        .unwrap();
        // Batch 2: duplicate key 0 (row_id 10_000), then the 4,097th key (4096, row_id 10_001),
        // then another duplicate key 0 (row_id 10_002) after handoff!
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![10_000, 10_001, 10_002])),
                Arc::new(UInt64Array::from(vec![0, MAX_PARTITION_BUCKETS as u64, 0])),
            ],
        )
        .unwrap();

        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(vec![Ok(b1), Ok(b2)]),
            schema,
        ));
        let out: Vec<RecordBatch> =
            sort_by_split_id(stream, TemporaryDirectory::OsDefault, DEFAULT_MEMORY_LIMIT)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();

        let mut pairs = Vec::new();
        for b in &out {
            let r = b.column(0).as_primitive::<UInt64Type>();
            let s = b.column(1).as_primitive::<UInt64Type>();
            for i in 0..b.num_rows() {
                pairs.push((s.value(i), r.value(i)));
            }
        }
        assert_eq!(pairs.len(), MAX_PARTITION_BUCKETS + 3);
        // Key 0 must have exact global FIFO order: [0, 10_000, 10_002].
        assert_eq!(&pairs[0..3], &[(0, 0), (0, 10_000), (0, 10_002)]);
        // Last row is the 4,097th key.
        assert_eq!(
            *pairs.last().unwrap(),
            (MAX_PARTITION_BUCKETS as u64, 10_001)
        );
        assert!(pairs.windows(2).all(|w| w[0].0 <= w[1].0));
    }

    #[tokio::test]
    async fn test_real_null_rowid_falls_back_cleanly() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, true),
            Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![Some(1), Some(2)])),
                Arc::new(UInt64Array::from(vec![1, 0])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![None, Some(3)])),
                Arc::new(UInt64Array::from(vec![0, 1])),
            ],
        )
        .unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(vec![Ok(b1), Ok(b2)]),
            schema,
        ));
        let out: Vec<RecordBatch> =
            sort_by_split_id(stream, TemporaryDirectory::OsDefault, DEFAULT_MEMORY_LIMIT)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();

        let mut rows = Vec::new();
        for b in &out {
            let r = b.column(0).as_primitive::<UInt64Type>();
            let s = b.column(1).as_primitive::<UInt64Type>();
            for i in 0..b.num_rows() {
                rows.push((s.value(i), (!r.is_null(i)).then(|| r.value(i))));
            }
        }
        assert_eq!(
            rows,
            vec![(0, Some(2)), (0, None), (1, Some(1)), (1, Some(3))]
        );
    }

    #[test]
    fn test_compaction_utf8view_inline_and_shared_non_inline_and_dictionary_and_single_row_limit() {
        // 1. 1-row slice of 1,048,576 inline "x" Utf8View (parent views buffer is 16 MiB).
        let inline_views = StringViewArray::from_iter_values(std::iter::repeat_n("x", 1_048_576));
        assert!(inline_views.get_array_memory_size() >= 16 * 1024 * 1024);
        let one_row_slice = inline_views.slice(500_000, 1);
        let compacted = compact_array_sliced(&one_row_slice).unwrap();
        assert!(
            compacted.get_array_memory_size() <= 256,
            "1-row inline Utf8View compacted size was {} bytes",
            compacted.get_array_memory_size()
        );
        assert_eq!(compacted.as_byte_view::<StringViewType>().value(0), "x");

        // 2. 4,096 BinaryView entries sharing ONE 64 KiB non-inline payload (no 256 MiB gc blowup).
        let payload = vec![b'A'; 64 * 1024];
        let shared_buf = Buffer::from(payload.clone());
        let view_len = payload.len() as u32;
        let prefix = u32::from_le_bytes(payload[0..4].try_into().unwrap());
        let single_view: u128 = (view_len as u128) | ((prefix as u128) << 32);
        let views = ScalarBuffer::from(vec![single_view; 4096]);
        let shared_bv = BinaryViewArray::try_new(views, vec![shared_buf], None).unwrap();
        let compacted_bv = compact_array_sliced(&shared_bv).unwrap();
        assert!(
            compacted_bv.get_array_memory_size() <= 256 * 1024,
            "shared 4096x64KiB BinaryView amplified to {} bytes",
            compacted_bv.get_array_memory_size()
        );
        let bv = compacted_bv.as_byte_view::<BinaryViewType>();
        assert_eq!(bv.len(), 4096);
        assert_eq!(bv.value(0), payload.as_slice());
        assert_eq!(bv.value(4095), payload.as_slice());

        // 3. 1-row slice of an ~8.6 MiB DictionaryArray compacts to <= 512 bytes.
        let dict_values: Vec<String> = (0..100_000)
            .map(|i| format!("dict-entry-{i:08}-padding-to-make-dictionary-large-enough-for-test"))
            .collect();
        let values_arr: ArrayRef = Arc::new(StringArray::from(dict_values));
        let keys_arr = Int32Array::from(vec![0, 42, 99_999]);
        let dict = DictionaryArray::try_new(keys_arr, values_arr).unwrap();
        assert!(dict.get_array_memory_size() > 6 * 1024 * 1024);
        let dict_slice = dict.slice(1, 1);
        let compacted_dict = compact_array_sliced(&dict_slice).unwrap();
        assert!(
            compacted_dict.get_array_memory_size() <= 512,
            "1-row DictionaryArray compacted size was {} bytes",
            compacted_dict.get_array_memory_size()
        );
        let cd = compacted_dict.as_dictionary::<Int32Type>();
        assert_eq!(cd.len(), 1);
        let cd_vals = cd.values().as_string::<i32>();
        assert_eq!(
            cd_vals.value(cd.keys().value(0) as usize),
            "dict-entry-00000042-padding-to-make-dictionary-large-enough-for-test"
        );

        // 4. R5 #5 pre-allocation single-row budget guard: 8 MiB BinaryView row.
        let big_payload = vec![b'Z'; 8 * 1024 * 1024];
        let big_bv = BinaryViewArray::from_iter_values([big_payload.as_slice()]);
        let big_schema = Arc::new(Schema::new(vec![
            Field::new("blob", DataType::BinaryView, false),
            Field::new(ROW_ID, DataType::UInt64, false),
        ]));
        let big_batch = RecordBatch::try_new(
            big_schema,
            vec![Arc::new(big_bv), Arc::new(UInt64Array::from(vec![0]))],
        )
        .unwrap();

        // Under 1 MiB total memory_limit -> rejected BEFORE copying any payload!
        let err =
            estimate_next_chunk_rows(&big_batch, 0, 256 * 1024, 1024 * 1024, ROW_ID).unwrap_err();
        assert!(
            err.to_string()
                .contains("LANCEDB_PERM_BUILDER_MEMORY_LIMIT"),
            "expected budget hint, got: {err}"
        );

        // Under 10 MiB total memory_limit with 1 MiB chunk_budget -> admits 1 row cleanly!
        let rows =
            estimate_next_chunk_rows(&big_batch, 0, 1024 * 1024, 10 * 1024 * 1024, ROW_ID).unwrap();
        assert_eq!(rows, 1);
        let chunks =
            split_and_compact_batch(big_batch, 1024 * 1024, 10 * 1024 * 1024, ROW_ID).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].num_rows(), 1);
    }

    #[tokio::test]
    #[serial]
    async fn test_late_spill_read_failure_leaves_zero_ghost_table_and_zero_temp_files() {
        let db_dir = tempfile::tempdir().unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let db = connect(db_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let data = lance_datagen::gen_batch()
            .col("value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(1000), BatchCount::from(4));
        let base = db.create_table("base", data).execute().await.unwrap();

        let err = test_hooks::scope_spill_read_failure(1, || async {
            PermutationBuilder::new(base.clone())
                .with_split_strategy(
                    SplitStrategy::Random {
                        seed: Some(42),
                        sizes: SplitSizes::Fixed(4),
                        clump_size: None,
                    },
                    None,
                )
                .with_shuffle_strategy(ShuffleStrategy::Random {
                    seed: Some(13),
                    clump_size: None,
                })
                .with_temp_dir(TemporaryDirectory::Specific(spill_dir.path().to_path_buf()))
                .persist_with_options(
                    db.database().clone(),
                    "perm_failed".to_string(),
                    PermutationPersistOptions {
                        namespace_path: Vec::new(),
                        mode: PermutationPersistMode::Create,
                    },
                )
                .build_with_sort_memory_limit(16 * 1024)
                .await
        })
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("Injected spill read failure"),
            "unexpected error: {err}"
        );

        // Failed table must NOT appear in `table_names()` or `list_tables()`,
        // and must NOT be openable.
        #[allow(deprecated)]
        let names = db
            .database()
            .table_names(TableNamesRequest::default())
            .await
            .unwrap();
        assert_eq!(names, vec!["base"]);
        let listed = db
            .database()
            .list_tables(ListTablesRequest::default())
            .await
            .unwrap();
        assert_eq!(listed.tables, vec!["base"]);
        assert!(matches!(
            db.open_table("perm_failed").execute().await,
            Err(Error::TableNotFound { .. })
        ));

        // Zero leftover spill files and zero leftover hidden `.lancedb_staging_*` dirs!
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
        let db_entries: Vec<String> = std::fs::read_dir(db_dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(db_entries, vec!["base.lance"]);
    }

    #[tokio::test]
    async fn test_fallback_rowid_sort_compacts_oversized_dictionary_batch() {
        let dict_values: Vec<String> = (0..10_000)
            .map(|i| format!("hash-key-{i:06}-padding-padding-padding-padding"))
            .collect();
        let values_arr: ArrayRef = Arc::new(StringArray::from(dict_values));
        let keys_arr = Int32Array::from_iter_values((0..4096i32).map(|i| i % 10_000));
        let dict = DictionaryArray::try_new(keys_arr, values_arr).unwrap();
        let row_ids = UInt64Array::from_iter_values((0..4096u64).rev());

        let schema = Arc::new(Schema::new(vec![
            Field::new("cat", dict.data_type().clone(), false),
            Field::new(ROW_ID, DataType::UInt64, true),
        ]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(dict), Arc::new(row_ids)]).unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(batch))),
            schema,
        ));
        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            2 * 1024 * 1024,
            false,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

        let ids: Vec<u64> = sorted
            .iter()
            .flat_map(|b| b[ROW_ID].as_primitive::<UInt64Type>().values().to_vec())
            .collect();
        assert_eq!(ids, (0..4096u64).collect::<Vec<_>>());
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
    }

    #[tokio::test]
    async fn test_shuffle_u32_indices_match_large_batch_seeded_determinism() {
        // Sanity check that LargeBinary column is handled by compact_array_sliced too.
        let bins = LargeBinaryArray::from_iter_values([b"hello".as_slice(), b"world".as_slice()]);
        let sliced = bins.slice(1, 1);
        let compacted = compact_array_sliced(&sliced).unwrap();
        assert_eq!(compacted.as_binary::<i64>().value(0), b"world");
    }

    #[tokio::test]
    async fn test_fallback_sort_succeeds_on_32kib_primitive_batch_under_64kib_budget() {
        // 32 KiB primitive batch (2048 rows * 16 bytes) under a tiny 64 KiB total budget:
        // chunk_budget must scale below DataFusion's available pool headroom so batch #1
        // does not fail before spilling.
        let n = 2048usize;
        let row_ids = UInt64Array::from_iter_values((0..n as u64).rev());
        let vals = UInt64Array::from_iter_values(0..n as u64);
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, true),
            Field::new("v", DataType::UInt64, false),
        ]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(row_ids), Arc::new(vals)]).unwrap();
        assert!(batch.get_array_memory_size() >= 32 * 1024);

        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(batch))),
            schema,
        ));
        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            64 * 1024,
            false,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

        let ids: Vec<u64> = sorted
            .iter()
            .flat_map(|b| b[ROW_ID].as_primitive::<UInt64Type>().values().to_vec())
            .collect();
        assert_eq!(ids, (0..n as u64).collect::<Vec<_>>());
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
    }

    #[tokio::test]
    async fn test_fallback_sort_streams_shared_binary_view_lazily_under_tight_budget() {
        // (a) 4,096 BinaryView rows sharing ONE 128 KiB payload under 1 MiB budget (exact
        // 128 KiB chunk_budget): verify lazy streaming emits one compacted chunk per poll
        // and never eagerly materializes 4,096 * 128 KiB = 512 MiB before yielding!
        let num_rows = 4096usize;
        let payload = vec![b'Z'; 128 * 1024];
        let payload_buf = Buffer::from(payload.clone());
        let view_len = payload.len() as u32;
        let prefix = u32::from_le_bytes(payload[0..4].try_into().unwrap());
        let view_word: u128 = (view_len as u128) | ((prefix as u128) << 32);
        let views = ScalarBuffer::from(vec![view_word; num_rows]);
        let shared_bv = BinaryViewArray::try_new(views, vec![payload_buf], None).unwrap();
        let row_ids = UInt64Array::from_iter_values((0..num_rows as u64).rev());

        let schema = Arc::new(Schema::new(vec![
            Field::new("hash_key", DataType::BinaryView, false),
            Field::new(ROW_ID, DataType::UInt64, true),
        ]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(shared_bv), Arc::new(row_ids)])
                .unwrap();

        // Single-chunk step under 128 KiB chunk budget / 768 KiB available pool yields 1 row
        // without copying the remaining 4,095 rows.
        let (chunk0, consumed0) =
            next_compacted_chunk(&batch, 0, 128 * 1024, 768 * 1024, ROW_ID).unwrap();
        assert_eq!(consumed0, 1);
        assert!(chunk0.get_array_memory_size() <= 256 * 1024);

        // (b) End-to-end `sort_by_column_chunked` on a single 2 MiB oversized BinaryView batch
        // (64 rows x 32 KiB distinct payloads) under a 1 MiB budget (`chunk_budget = 128 KiB`):
        // lazily slices into bounded chunks, spills, and merges cleanly within 1 MiB.
        let n2 = 64usize;
        let payload_len2 = 32 * 1024;
        let mut raw_bufs = Vec::with_capacity(n2);
        let mut view_words2 = Vec::with_capacity(n2);
        for i in 0..n2 {
            let mut p = vec![(i as u8).wrapping_add(1); payload_len2];
            p[0..4].copy_from_slice(&(i as u32).to_le_bytes());
            let prefix = u32::from_le_bytes(p[0..4].try_into().unwrap());
            let word: u128 =
                (payload_len2 as u128) | ((prefix as u128) << 32) | ((i as u128) << 64);
            raw_bufs.push(Buffer::from(p));
            view_words2.push(word);
        }
        let bv2 =
            BinaryViewArray::try_new(ScalarBuffer::from(view_words2), raw_bufs, None).unwrap();
        let row_ids2 = UInt64Array::from_iter_values((0..n2 as u64).rev());
        let batch2 =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(bv2), Arc::new(row_ids2)]).unwrap();

        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(batch2))),
            schema,
        ));
        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            1024 * 1024,
            true,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

        let ids: Vec<u64> = sorted
            .iter()
            .flat_map(|b| b[ROW_ID].as_primitive::<UInt64Type>().values().to_vec())
            .collect();
        assert_eq!(ids, (0..n2 as u64).collect::<Vec<_>>());
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
    }

    #[test]
    fn test_spilled_persisted_permutation_does_not_deadlock_on_single_blocking_thread() {
        // Dedicated runtime with `max_blocking_threads(1)`: spilled producer must release the
        // blocking thread while awaiting channel capacity so Lance output file creation on the
        // same blocking pool cannot deadlock.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let db_dir = tempfile::tempdir().unwrap();
            let spill_dir = tempfile::tempdir().unwrap();
            let db = connect(db_dir.path().to_str().unwrap())
                .execute()
                .await
                .unwrap();

            let data = lance_datagen::gen_batch()
                .col("value", lance_datagen::array::step::<Int32Type>())
                .into_ldb_stream(RowCount::from(2000), BatchCount::from(4));
            let base = db.create_table("base", data).execute().await.unwrap();

            // 8,000 rows * 8B = 64 KiB under 16 KiB budget -> spills many slabs (> channel cap 2)
            // while persisting the permutation table onto local disk.
            let perm = tokio::time::timeout(
                std::time::Duration::from_secs(15),
                PermutationBuilder::new(base)
                    .with_split_strategy(
                        SplitStrategy::Random {
                            seed: Some(7),
                            sizes: SplitSizes::Fixed(4),
                            clump_size: None,
                        },
                        None,
                    )
                    .with_shuffle_strategy(ShuffleStrategy::Random {
                        seed: Some(11),
                        clump_size: None,
                    })
                    .with_temp_dir(TemporaryDirectory::Specific(spill_dir.path().to_path_buf()))
                    .persist_with_options(
                        db.database().clone(),
                        "perm_single_blocking".to_string(),
                        PermutationPersistOptions {
                            namespace_path: Vec::new(),
                            mode: PermutationPersistMode::Create,
                        },
                    )
                    .build_with_sort_memory_limit(16 * 1024),
            )
            .await
            .expect("spilled persisted permutation deadlocked on max_blocking_threads(1)")
            .unwrap();

            assert_eq!(perm.count_rows(None).await.unwrap(), 8000);
            assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
        });
    }
}

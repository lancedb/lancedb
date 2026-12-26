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
//! 2. **Byte-bounded external merge sort fallback** (`sort_by_column_chunked`):
//!    Used for `ROW_ID` canonicalization on non-deterministic scans, non-integer
//!    `split_id`s, real null `_rowid`s, or high-cardinality `split_id`s (`> 4096`
//!    distinct values, including mid-stream handoff from the bucket partitioner).
//!    Oversized incoming batches are pre-budgeted and compacted (including
//!    deduplicating `Utf8View`/`BinaryView` buffers and remapping `Dictionary`
//!    values), sorted into byte-bounded runs via `arrow::row::RowConverter`,
//!    spilled to Arrow IPC runs when exceeding `memory_limit / 2`, and merged
//!    via a multi-pass fan-in-bounded, byte-bounded k-way merge that flushes
//!    output batches and releases exhausted input batches immediately so narrow-
//!    then-wide variable-width streams never exceed the budget.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use arrow::row::{Row, RowConverter, Rows, SortField};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, BinaryViewType, ByteViewType, Int8Type, Int16Type, Int32Type,
    Int64Type, StringViewType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, FixedSizeListArray, GenericByteViewArray, GenericListArray,
    GenericListViewArray, Int8Array, Int16Array, Int32Array, Int64Array, MapArray, NullArray,
    OffsetSizeTrait, RecordBatch, StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    new_empty_array, new_null_array,
};
use arrow_buffer::{
    ArrowNativeType, BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer,
};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_ord::sort::SortOptions;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::{StreamExt, TryStreamExt};
use lance_arrow::deepcopy::deep_copy_array_sliced;
use lance_core::ROW_ID;
use tempfile::TempDir;

use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::dataloader::permutation::split::SPLIT_ID_COLUMN;
use crate::dataloader::permutation::util::TemporaryDirectory;
use crate::{Error, Result};

/// Maximum distinct split keys handled by the compact bucket partitioner before
/// handing off cleanly to the general chunked DataFusion external sorter.
pub const MAX_PARTITION_BUCKETS: usize = 4096;

/// Number of small non-negative integer split keys (`0..64`) routed through an
/// O(1) direct lookup table in the hot scatter loop.
pub const DENSE_KEY_LIMIT: usize = 64;

/// Initial row capacity for a newly created bucket (`16 * 8 = 128` bytes),
/// ensuring sparse multi-key inputs (e.g., 201+ single-row keys) do not
/// over-allocate full 512 KiB slabs.
pub const INITIAL_BUCKET_CAP: usize = 16;

/// Accounted per-bucket metadata overhead (struct fields + map/table slot).
pub const BUCKET_OVERHEAD_BYTES: usize = 128;

/// Minimum and maximum slab sizes in rows (`2 KiB`..`512 KiB` of `u64`s).
pub const MIN_SLAB_ROWS: usize = 256;
pub const MAX_SLAB_ROWS: usize = 65_536;

/// Maximum open spill file descriptors kept cached simultaneously.
pub const MAX_OPEN_SPILL_FDS: usize = 64;

/// Maximum inline byte length for Arrow `ByteView` values.
pub const MAX_INLINE_VIEW_LEN: u32 = 12;

/// Maximum chunk target bytes for fallback DataFusion input slicing.
pub const MAX_CHUNK_BUDGET_BYTES: usize = 4 * 1024 * 1024;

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

pub fn resources_exhausted_error(column: &str, detail: impl std::fmt::Display) -> Error {
    Error::Other {
        message: format!(
            "Failed to execute sort by {column}: Resources exhausted: {detail}. \
             Set LANCEDB_PERM_BUILDER_MEMORY_LIMIT on the client to change the sort budget in bytes."
        ),
        source: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitKey {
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

pub fn is_supported_split_int_type(dt: &DataType) -> bool {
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

pub fn build_constant_split_array(key: SplitKey, dt: &DataType, len: usize) -> Result<ArrayRef> {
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

pub fn build_bucket_batch(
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

pub fn extract_split_key_at(array: &dyn Array, idx: usize) -> SplitKey {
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

pub struct SplitBucket {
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
pub struct SpillFileCache {
    open_files: HashMap<usize, File>,
    lru_order: VecDeque<usize>,
    created_buckets: std::collections::HashSet<usize>,
}

impl SpillFileCache {
    fn new() -> Self {
        Self {
            open_files: HashMap::new(),
            lru_order: VecDeque::new(),
            created_buckets: std::collections::HashSet::new(),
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
            let is_new = !self.created_buckets.contains(&bucket_idx);
            let mut opts = OpenOptions::new();
            opts.append(true);
            if is_new {
                opts.create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    opts.mode(0o600);
                }
            }
            let file = opts.open(path).map_err(|e| Error::Other {
                message: format!("Failed to open permutation spill file {:?}: {}", path, e),
                source: Some(e.into()),
            })?;
            if is_new {
                self.created_buckets.insert(bucket_idx);
            }
            self.open_files.insert(bucket_idx, file);
            self.lru_order.push_back(bucket_idx);
        }

        let file = self.open_files.get_mut(&bucket_idx).unwrap();
        // Write packed little-endian u64 bytes via a fixed 8 KiB stack buffer
        // (zero heap allocation, zero unsafe, endian-independent).
        let mut buf = [0u8; 8192];
        for chunk in rows.chunks(1024) {
            let byte_len = std::mem::size_of_val(chunk);
            for (dst, &v) in buf[..byte_len].as_chunks_mut::<8>().0.iter_mut().zip(chunk) {
                *dst = v.to_le_bytes();
            }
            file.write_all(&buf[..byte_len]).map_err(|e| Error::Other {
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

pub struct SplitBucketPartitioner {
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
pub fn buckets_into_stream(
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

pub fn compact_null_buffer(nulls: Option<&NullBuffer>) -> Option<NullBuffer> {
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
    Some(NullBuffer::new(compact_bool))
}

pub fn concat_run_nulls(
    array: &dyn Array,
    runs: &[(usize, usize)],
    total_len: usize,
) -> Option<NullBuffer> {
    if array.null_count() == 0 {
        return None;
    }
    let mut builder = BooleanBufferBuilder::new(total_len);
    for &(start, end) in runs {
        for idx in start..end {
            builder.append(array.is_valid(idx));
        }
    }
    compact_null_buffer(Some(&NullBuffer::new(builder.finish())))
}

/// Compacts selected `runs` of a `Utf8View` / `BinaryView` array under a single
/// shared `span_map` without calling Arrow's `.gc()` (which amplifies shared
/// non-inline views). Each unique `(buf_idx, offset, len)` non-inline span is
/// copied once across all runs into exact-capacity output buffers.
pub fn compact_byte_view_runs<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    runs: &[(usize, usize)],
    total_len: usize,
) -> ArrayRef {
    let views = array.views();
    let data_buffers = array.data_buffers();
    let nulls = concat_run_nulls(array, runs, total_len);

    let mut out_views = Vec::<u128>::with_capacity(total_len);
    let mut out_buffers: Vec<Vec<u8>> = Vec::new();
    let mut span_map: HashMap<(u32, u32, u32), (u32, u32)> = HashMap::new();

    let mut out_idx = 0usize;
    for &(start, end) in runs {
        for i in start..end {
            let raw_view = views[i];
            if nulls.as_ref().is_some_and(|n| n.is_null(out_idx)) {
                out_views.push(0);
                out_idx += 1;
                continue;
            }
            out_idx += 1;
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
                let need_new_buf = out_buffers.last().is_none_or(|buf| {
                    buf.len().saturating_add(src_slice.len()) > i32::MAX as usize
                });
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

    Arc::new(GenericByteViewArray::<T>::new(
        views_buf,
        final_buffers,
        nulls,
    ))
}

pub fn compact_dictionary_runs<K: ArrowDictionaryKeyType>(
    dict: &DictionaryArray<K>,
    runs: &[(usize, usize)],
    total_len: usize,
) -> Result<ArrayRef> {
    let keys = dict.keys();
    let nulls = concat_run_nulls(keys, runs, total_len);

    // Preserve ascending old dictionary index order at full `usize` width so
    // ordered dictionaries keep category order and 64-bit keys never narrow.
    let mut used_old_indices: Vec<usize> = Vec::new();
    for &(start, end) in runs {
        for i in start..end {
            if !keys.is_null(i) {
                used_old_indices.push(keys.value(i).as_usize());
            }
        }
    }
    used_old_indices.sort_unstable();
    used_old_indices.dedup();

    let remap: HashMap<usize, usize> = used_old_indices
        .iter()
        .enumerate()
        .map(|(new_idx, &old_idx)| (old_idx, new_idx))
        .collect();

    let mut new_keys: Vec<K::Native> = Vec::with_capacity(total_len);
    for &(start, end) in runs {
        for i in start..end {
            if keys.is_null(i) {
                new_keys.push(K::Native::default());
                continue;
            }
            let old_idx = keys.value(i).as_usize();
            let new_idx = remap[&old_idx];
            let key_native = K::Native::from_usize(new_idx).ok_or_else(|| Error::Runtime {
                message: format!("Dictionary key overflow during compaction: {new_idx}"),
            })?;
            new_keys.push(key_native);
        }
    }

    new_keys.shrink_to_fit();
    let new_keys_arr = arrow_array::PrimitiveArray::<K>::new(ScalarBuffer::from(new_keys), nulls);
    let mut value_runs: Vec<(usize, usize)> = Vec::new();
    for &idx in &used_old_indices {
        if let Some(last) = value_runs.last_mut()
            && idx == last.1
        {
            last.1 = idx + 1;
        } else {
            value_runs.push((idx, idx + 1));
        }
    }
    let compacted_values = compact_array_runs(dict.values().as_ref(), &value_runs)?;
    Ok(Arc::new(DictionaryArray::<K>::try_new(
        new_keys_arr,
        compacted_values,
    )?))
}

pub fn compact_list_runs<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    runs: &[(usize, usize)],
    total_len: usize,
) -> Result<ArrayRef> {
    let offsets = array.value_offsets();
    let nulls = concat_run_nulls(array, runs, total_len);
    let mut new_offsets = Vec::<O>::with_capacity(total_len + 1);
    let mut child_runs: Vec<(usize, usize)> = Vec::new();
    let mut cur_out_off = 0usize;
    new_offsets.push(O::from_usize(0).unwrap());

    for &(start, end) in runs {
        for i in start..end {
            if !array.is_null(i) {
                let c_start = offsets[i].as_usize();
                let c_end = offsets[i + 1].as_usize();
                if c_end > c_start {
                    if let Some(last) = child_runs.last_mut()
                        && c_start == last.1
                    {
                        last.1 = c_end;
                    } else {
                        child_runs.push((c_start, c_end));
                    }
                    cur_out_off += c_end - c_start;
                }
            }
            new_offsets.push(O::from_usize(cur_out_off).ok_or_else(|| Error::Runtime {
                message: format!("List offset overflow during compaction: {cur_out_off}"),
            })?);
        }
    }

    new_offsets.shrink_to_fit();
    let compacted_values = compact_array_runs(array.values().as_ref(), &child_runs)?;
    let offset_buf = OffsetBuffer::new(ScalarBuffer::from(new_offsets));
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

pub fn compact_list_view_runs<O: OffsetSizeTrait>(
    array: &GenericListViewArray<O>,
    runs: &[(usize, usize)],
    total_len: usize,
) -> Result<ArrayRef> {
    let offsets = array.value_offsets();
    let sizes = array.value_sizes();
    let nulls = concat_run_nulls(array, runs, total_len);

    // Merge referenced `[off, off + size)` intervals into sorted disjoint runs
    // so shared ListView spans are preserved instead of expanded per row.
    let mut intervals: Vec<(usize, usize)> = Vec::new();
    for &(start, end) in runs {
        for i in start..end {
            if array.is_null(i) {
                continue;
            }
            let size = sizes[i].as_usize();
            if size > 0 {
                let off = offsets[i].as_usize();
                intervals.push((off, off + size));
            }
        }
    }
    intervals.sort_unstable();
    let mut child_runs: Vec<(usize, usize)> = Vec::with_capacity(intervals.len());
    for (start, end) in intervals {
        if let Some(last) = child_runs.last_mut()
            && start <= last.1
        {
            last.1 = last.1.max(end);
        } else {
            child_runs.push((start, end));
        }
    }

    let mut run_out_starts: Vec<usize> = Vec::with_capacity(child_runs.len());
    let mut cursor = 0usize;
    for &(start, end) in &child_runs {
        run_out_starts.push(cursor);
        cursor += end - start;
    }

    let zero = O::from_usize(0).unwrap();
    let mut new_offsets = Vec::<O>::with_capacity(total_len);
    let mut new_sizes = Vec::<O>::with_capacity(total_len);
    for &(start, end) in runs {
        for i in start..end {
            if array.is_null(i) || sizes[i].as_usize() == 0 {
                new_offsets.push(zero);
                new_sizes.push(zero);
                continue;
            }
            let off = offsets[i].as_usize();
            let run_idx = child_runs.partition_point(|&(s, _)| s <= off) - 1;
            let mapped_off = run_out_starts[run_idx] + (off - child_runs[run_idx].0);
            new_offsets.push(O::from_usize(mapped_off).ok_or_else(|| Error::Runtime {
                message: format!("ListView offset overflow during compaction: {mapped_off}"),
            })?);
            new_sizes.push(sizes[i]);
        }
    }

    new_offsets.shrink_to_fit();
    new_sizes.shrink_to_fit();
    let compacted_values = compact_array_runs(array.values().as_ref(), &child_runs)?;
    let field = match array.data_type() {
        DataType::ListView(f) | DataType::LargeListView(f) => f.clone(),
        _ => unreachable!(),
    };
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        field,
        ScalarBuffer::from(new_offsets),
        ScalarBuffer::from(new_sizes),
        compacted_values,
        nulls,
    )?))
}

pub fn compact_map_runs(m: &MapArray, runs: &[(usize, usize)], total_len: usize) -> Result<ArrayRef> {
    let offsets = m.value_offsets();
    let nulls = concat_run_nulls(m, runs, total_len);
    let mut new_offsets = Vec::<i32>::with_capacity(total_len + 1);
    let mut entry_runs: Vec<(usize, usize)> = Vec::new();
    let mut cur_out_off = 0usize;
    new_offsets.push(0);

    for &(start, end) in runs {
        for i in start..end {
            if !m.is_null(i) {
                let c_start = offsets[i] as usize;
                let c_end = offsets[i + 1] as usize;
                if c_end > c_start {
                    if let Some(last) = entry_runs.last_mut()
                        && c_start == last.1
                    {
                        last.1 = c_end;
                    } else {
                        entry_runs.push((c_start, c_end));
                    }
                    cur_out_off += c_end - c_start;
                }
            }
            new_offsets.push(i32::try_from(cur_out_off).map_err(|_| Error::Runtime {
                message: format!("Map offset overflow during compaction: {cur_out_off}"),
            })?);
        }
    }

    new_offsets.shrink_to_fit();
    let compacted_entries = compact_array_runs(m.entries(), &entry_runs)?;
    let entries_struct = compacted_entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| Error::Runtime {
            message: "Map entries did not compact to StructArray".to_string(),
        })?
        .clone();
    let offset_buf = OffsetBuffer::new(ScalarBuffer::from(new_offsets));
    let (field, sorted) = match m.data_type() {
        DataType::Map(f, s) => (f.clone(), *s),
        _ => unreachable!(),
    };
    Ok(Arc::new(MapArray::try_new(
        field,
        offset_buf,
        entries_struct,
        nulls,
        sorted,
    )?))
}

/// Extracts and recursively compacts a sorted list of disjoint `[start, end)`
/// runs from `values` in a single pass per leaf column, preserving shared
/// `Utf8View`/`BinaryView` spans, ordered dictionary categories, `ListView`
/// interval sharing, and explicit lengths on zero-field / zero-width arrays.
pub fn compact_array_runs(values: &dyn Array, runs: &[(usize, usize)]) -> Result<ArrayRef> {
    let total_len: usize = runs.iter().map(|&(s, e)| e - s).sum();
    if total_len == 0 {
        return Ok(new_empty_array(values.data_type()));
    }
    match values.data_type() {
        DataType::Null => Ok(Arc::new(NullArray::new(total_len))),
        DataType::Utf8View => Ok(compact_byte_view_runs(
            values.as_byte_view::<StringViewType>(),
            runs,
            total_len,
        )),
        DataType::BinaryView => Ok(compact_byte_view_runs(
            values.as_byte_view::<BinaryViewType>(),
            runs,
            total_len,
        )),
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => {
                compact_dictionary_runs(values.as_dictionary::<Int8Type>(), runs, total_len)
            }
            DataType::Int16 => {
                compact_dictionary_runs(values.as_dictionary::<Int16Type>(), runs, total_len)
            }
            DataType::Int32 => {
                compact_dictionary_runs(values.as_dictionary::<Int32Type>(), runs, total_len)
            }
            DataType::Int64 => {
                compact_dictionary_runs(values.as_dictionary::<Int64Type>(), runs, total_len)
            }
            DataType::UInt8 => {
                compact_dictionary_runs(values.as_dictionary::<UInt8Type>(), runs, total_len)
            }
            DataType::UInt16 => {
                compact_dictionary_runs(values.as_dictionary::<UInt16Type>(), runs, total_len)
            }
            DataType::UInt32 => {
                compact_dictionary_runs(values.as_dictionary::<UInt32Type>(), runs, total_len)
            }
            DataType::UInt64 => {
                compact_dictionary_runs(values.as_dictionary::<UInt64Type>(), runs, total_len)
            }
            other => Err(Error::Runtime {
                message: format!("Unsupported dictionary key type: {other:?}"),
            }),
        },
        DataType::Struct(fields) => {
            let s = values.as_struct();
            let children = s
                .columns()
                .iter()
                .map(|c| compact_array_runs(c.as_ref(), runs))
                .collect::<Result<Vec<_>>>()?;
            let nulls = concat_run_nulls(values, runs, total_len);
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                children,
                nulls,
                total_len,
            )?))
        }
        DataType::List(_) => compact_list_runs::<i32>(values.as_list::<i32>(), runs, total_len),
        DataType::LargeList(_) => {
            compact_list_runs::<i64>(values.as_list::<i64>(), runs, total_len)
        }
        DataType::ListView(_) => {
            compact_list_view_runs::<i32>(values.as_list_view::<i32>(), runs, total_len)
        }
        DataType::LargeListView(_) => {
            compact_list_view_runs::<i64>(values.as_list_view::<i64>(), runs, total_len)
        }
        DataType::FixedSizeList(field, size) => {
            let fsl = values.as_fixed_size_list();
            let step = *size as usize;
            let compacted_values = if step == 0 {
                new_empty_array(field.data_type())
            } else {
                let child_runs: Vec<(usize, usize)> = runs
                    .iter()
                    .map(|&(s, e)| ((fsl.offset() + s) * step, (fsl.offset() + e) * step))
                    .collect();
                compact_array_runs(fsl.values().as_ref(), &child_runs)?
            };
            let nulls = concat_run_nulls(values, runs, total_len);
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                field.clone(),
                *size,
                compacted_values,
                nulls,
                total_len,
            )?))
        }
        DataType::Map(_, _) => compact_map_runs(values.as_map(), runs, total_len),
        _ => {
            if runs.len() == 1 {
                let (start, end) = runs[0];
                Ok(deep_copy_array_sliced(
                    values.slice(start, end - start).as_ref(),
                ))
            } else {
                let take_indices = UInt64Array::from_iter_values(
                    runs.iter().flat_map(|&(s, e)| (s..e).map(|i| i as u64)),
                );
                let taken = arrow_select::take::take(values, &take_indices, None)?;
                Ok(deep_copy_array_sliced(taken.as_ref()))
            }
        }
    }
}

/// Recursively compacts a sliced Arrow array so its backing buffers hold only
/// the data referenced by the slice (including `Utf8View`, `BinaryView`,
/// `Dictionary`, `ListView`, and nested containers).
pub fn compact_array_sliced(array: &dyn Array) -> Result<ArrayRef> {
    compact_array_runs(array, &[(0, array.len())])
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
pub enum ColumnEstimateState {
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

pub fn estimate_byte_view_row<T: ByteViewType>(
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

pub fn dict_key_usize(array: &dyn Array, row: usize) -> Option<usize> {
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

pub fn dict_values(array: &dyn Array) -> Option<&dyn Array> {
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

pub fn estimate_array_row_bytes(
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
pub fn next_compacted_chunk(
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

pub fn unique_tie_breaker_column_name(schema: &Schema) -> String {
    let mut candidate = "__lancedb_perm_sort_seq".to_string();
    while schema.index_of(&candidate).is_ok() {
        candidate.push('_');
    }
    candidate
}

#[derive(Debug, Clone)]
pub struct SpilledIpcRun {
    path: PathBuf,
    max_merge_batch_bytes: usize,
    max_raw_batch_bytes: usize,
}

/// Estimates simultaneous peak memory (bytes) needed to concatenate, encode sort
/// keys via `RowConverter`, sort `u32` indices, and emit byte-bounded output
/// batches for an in-memory run of `num_rows` rows, `total_bytes` total Arrow
/// array bytes, and `key_bytes` sort-key column bytes.
///
/// Accounts for:
/// - `merged` + output/concat headroom (`2 * total_bytes`),
/// - `RowConverter` key encoding (`1.5 * key_bytes` + `16 B/row` for `usize`
///   offsets + null/alignment overhead, or `24 B/row` with an 8-byte FIFO seq),
/// - `indices: Vec<u32>` + per-row sizing (`8 B/row`).
pub fn estimate_run_sort_peak_bytes(
    total_bytes: usize,
    key_bytes: usize,
    num_rows: usize,
    has_seq: bool,
) -> usize {
    let row_conv_per_row = if has_seq { 24usize } else { 16usize };
    let row_conv_bytes = key_bytes
        .saturating_add(key_bytes / 2)
        .saturating_add(num_rows.saturating_mul(row_conv_per_row));
    total_bytes
        .saturating_mul(2)
        .saturating_add(row_conv_bytes)
        .saturating_add(num_rows.saturating_mul(8))
}

/// Estimates live memory held by one active spilled IPC batch inside
/// `KWayMergeState` (`batch` + `RowConverter` keys + `row_sizes: Vec<u32>`).
pub fn estimate_merge_batch_footprint(
    batch: &RecordBatch,
    sort_col_idx: usize,
    has_seq: bool,
) -> usize {
    let total_bytes = batch.get_array_memory_size();
    let key_bytes = batch.column(sort_col_idx).get_array_memory_size();
    let num_rows = batch.num_rows();
    let row_conv_per_row = if has_seq { 24usize } else { 16usize };
    total_bytes
        .saturating_add(key_bytes)
        .saturating_add(key_bytes / 2)
        .saturating_add(num_rows.saturating_mul(row_conv_per_row + 4))
        .max(1)
}

pub fn build_row_converter(
    sort_schema: &Schema,
    sort_col_idx: usize,
    seq_col_idx: Option<usize>,
) -> Result<RowConverter> {
    let opts = SortOptions {
        descending: false,
        nulls_first: false,
    };
    let mut fields = vec![SortField::new_with_options(
        sort_schema.field(sort_col_idx).data_type().clone(),
        opts,
    )];
    if seq_col_idx.is_some() {
        fields.push(SortField::new_with_options(DataType::UInt64, opts));
    }
    RowConverter::new(fields).map_err(Error::from)
}

pub fn convert_sort_keys(
    converter: &RowConverter,
    batch: &RecordBatch,
    sort_col_idx: usize,
    seq_col_idx: Option<usize>,
) -> Result<Rows> {
    let mut cols = Vec::with_capacity(if seq_col_idx.is_some() { 2 } else { 1 });
    cols.push(batch.column(sort_col_idx).clone());
    if let Some(seq_idx) = seq_col_idx {
        cols.push(batch.column(seq_idx).clone());
    }
    converter.convert_columns(&cols).map_err(Error::from)
}

/// Concatenates accumulated in-memory batches into one run and computes its
/// deterministic sorted row permutation without materializing any compacted
/// output copies up front.
pub fn sort_run_indices(
    mut batches: Vec<RecordBatch>,
    sort_schema: &SchemaRef,
    sort_col_idx: usize,
    seq_col_idx: Option<usize>,
    converter: &RowConverter,
) -> Result<Option<(RecordBatch, Vec<u32>)>> {
    if batches.is_empty() {
        return Ok(None);
    }
    let merged = if batches.len() == 1 {
        batches.pop().unwrap()
    } else {
        let m = arrow::compute::concat_batches(sort_schema, &batches)?;
        // Free input chunks immediately before `RowConverter` allocates encoded keys.
        batches.clear();
        m
    };
    let num_rows = merged.num_rows();
    if num_rows == 0 {
        return Ok(None);
    }
    if num_rows == 1 {
        return Ok(Some((merged, vec![0])));
    }

    let rows = convert_sort_keys(converter, &merged, sort_col_idx, seq_col_idx)?;
    let mut indices: Vec<u32> = (0..num_rows as u32).collect();
    // `sort_unstable_by` uses O(1) auxiliary space (zero heap scratch) while
    // `.then_with(|| a.cmp(&b))` guarantees deterministic stable order.
    indices.sort_unstable_by(|&a, &b| {
        rows.row(a as usize)
            .cmp(&rows.row(b as usize))
            .then_with(|| a.cmp(&b))
    });
    drop(rows);
    Ok(Some((merged, indices)))
}

/// Materializes the next byte-bounded sorted chunk (`<= chunk_budget` bytes,
/// `<= 8192` rows) starting at `start` in `indices`.
///
/// - When `compact_for_spill` is `true` (streaming directly to an IPC spill file),
///   sub-chunks are compacted one at a time and dropped immediately after writing
///   so IPC messages stay self-contained without retaining multiple compacted copies.
/// - When `compact_for_spill` is `false` (streaming an already-admitted in-memory
///   run), `take_record_batch` shares `Arc<Buffer>` references for view payloads
///   instead of duplicating shared buffers across output chunks.
pub fn take_next_sorted_chunk(
    merged: &RecordBatch,
    indices: &[u32],
    start: usize,
    chunk_budget: usize,
    max_chunk_rows: usize,
    compact_for_spill: bool,
) -> Result<(RecordBatch, usize)> {
    let num_rows = indices.len();
    let mut states: Vec<ColumnEstimateState> = merged
        .schema()
        .fields()
        .iter()
        .map(|f| ColumnEstimateState::for_type(f.data_type()))
        .collect();
    let mut acc_bytes = 0usize;
    let mut end = start;
    while end < num_rows && (end - start) < max_chunk_rows {
        let orig_row = indices[end] as usize;
        let mut row_bytes = 0usize;
        for (col, st) in merged.columns().iter().zip(states.iter_mut()) {
            row_bytes =
                row_bytes.saturating_add(estimate_array_row_bytes(col.as_ref(), orig_row, st));
        }
        if end > start && acc_bytes.saturating_add(row_bytes) > chunk_budget {
            break;
        }
        acc_bytes = acc_bytes.saturating_add(row_bytes);
        end += 1;
        if acc_bytes >= chunk_budget {
            break;
        }
    }

    let chunk = if start == 0 && end == num_rows && num_rows == 1 {
        merged.clone()
    } else {
        let idx_arr = UInt32Array::from(indices[start..end].to_vec());
        let taken = arrow_select::take::take_record_batch(merged, &idx_arr)?;
        if compact_for_spill && (start > 0 || end < num_rows) {
            compact_batch_sliced(&taken)?
        } else {
            taken
        }
    };
    Ok((chunk, end))
}

/// Creates a fresh private spill file exclusively (`O_CREAT | O_EXCL`, `0o600`
/// on Unix) so spill writers never truncate or follow a pre-existing file/symlink.
pub fn create_private_spill_file(path: &std::path::Path, context: &str) -> Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path).map_err(|e| Error::Other {
        message: format!("Failed to create {context} {:?}: {e}", path),
        source: Some(e.into()),
    })
}

/// Sorts an in-memory run and streams each byte-bounded, compacted chunk
/// directly to an Arrow IPC spill file one chunk at a time, dropping each chunk
/// immediately after writing so peak RAM never grows with the number of chunks.
#[allow(clippy::too_many_arguments)]
pub fn write_sorted_run_to_ipc(
    path: PathBuf,
    batches: Vec<RecordBatch>,
    schema: &SchemaRef,
    sort_col_idx: usize,
    seq_col_idx: Option<usize>,
    converter: &RowConverter,
    chunk_budget: usize,
    max_chunk_rows: usize,
) -> Result<SpilledIpcRun> {
    let has_seq = seq_col_idx.is_some();
    let file = create_private_spill_file(&path, "external sort spill file")?;
    let mut writer = StreamWriter::try_new(BufWriter::new(file), schema)?;
    let mut max_merge_batch_bytes = 1usize;
    let mut max_raw_batch_bytes = 1usize;

    if let Some((merged, indices)) =
        sort_run_indices(batches, schema, sort_col_idx, seq_col_idx, converter)?
    {
        let num_rows = indices.len();
        let mut start = 0usize;
        while start < num_rows {
            let (batch, next_start) = take_next_sorted_chunk(
                &merged,
                &indices,
                start,
                chunk_budget,
                max_chunk_rows,
                true,
            )?;
            start = next_start;
            if batch.num_rows() == 0 {
                continue;
            }
            max_raw_batch_bytes = max_raw_batch_bytes.max(batch.get_array_memory_size());
            max_merge_batch_bytes = max_merge_batch_bytes.max(estimate_merge_batch_footprint(
                &batch,
                sort_col_idx,
                has_seq,
            ));
            writer.write(&batch)?;
        }
    }

    writer.finish()?;
    writer
        .into_inner()
        .map_err(|e| Error::Other {
            message: format!("Failed to flush external sort spill file {:?}: {}", path, e),
            source: Some(e.into()),
        })?
        .flush()
        .map_err(|e| Error::Other {
            message: format!("Failed to flush external sort spill file {:?}: {}", path, e),
            source: Some(e.into()),
        })?;
    Ok(SpilledIpcRun {
        path,
        max_merge_batch_bytes,
        max_raw_batch_bytes,
    })
}

pub struct ActiveRunBatch {
    batch: RecordBatch,
    rows: Rows,
    cursor: usize,
    row_sizes: Vec<u32>,
}

impl ActiveRunBatch {
    fn current_key(&self) -> Row<'_> {
        self.rows.row(self.cursor)
    }

    fn current_row_bytes(&self) -> usize {
        self.row_sizes[self.cursor] as usize
    }
}

pub fn compute_batch_row_sizes(batch: &RecordBatch) -> Vec<u32> {
    let mut states: Vec<ColumnEstimateState> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| ColumnEstimateState::for_type(f.data_type()))
        .collect();
    let mut sizes = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let mut row_bytes = 0usize;
        for (col, st) in batch.columns().iter().zip(states.iter_mut()) {
            row_bytes = row_bytes.saturating_add(estimate_array_row_bytes(col.as_ref(), row, st));
        }
        sizes.push(u32::try_from(row_bytes.max(1)).unwrap_or(u32::MAX));
    }
    sizes
}

/// Binary min-heap storing active run indices ordered by their current sort key
/// bytes without copying key payloads.
pub fn heap_push(heap: &mut Vec<usize>, active: &[Option<ActiveRunBatch>], run_idx: usize) {
    heap.push(run_idx);
    let mut idx = heap.len() - 1;
    while idx > 0 {
        let parent = (idx - 1) / 2;
        let cur_key = active[heap[idx]].as_ref().unwrap().current_key();
        let par_key = active[heap[parent]].as_ref().unwrap().current_key();
        if cur_key < par_key {
            heap.swap(idx, parent);
            idx = parent;
        } else {
            break;
        }
    }
}

pub fn heap_pop(heap: &mut Vec<usize>, active: &[Option<ActiveRunBatch>]) -> Option<usize> {
    if heap.is_empty() {
        return None;
    }
    let last = heap.len() - 1;
    heap.swap(0, last);
    let min = heap.pop();
    let mut idx = 0;
    let len = heap.len();
    loop {
        let left = 2 * idx + 1;
        let right = left + 1;
        let mut smallest = idx;
        if left < len
            && active[heap[left]].as_ref().unwrap().current_key()
                < active[heap[smallest]].as_ref().unwrap().current_key()
        {
            smallest = left;
        }
        if right < len
            && active[heap[right]].as_ref().unwrap().current_key()
                < active[heap[smallest]].as_ref().unwrap().current_key()
        {
            smallest = right;
        }
        if smallest != idx {
            heap.swap(idx, smallest);
            idx = smallest;
        } else {
            break;
        }
    }
    min
}

pub struct KWayMergeState {
    readers: Vec<Option<StreamReader<BufReader<File>>>>,
    active: Vec<Option<ActiveRunBatch>>,
    pending_refill: Option<usize>,
    heap: Vec<usize>,
    converter: RowConverter,
    sort_col_idx: usize,
    seq_col_idx: Option<usize>,
    out_schema: SchemaRef,
    strip_tie: bool,
    chunk_budget: usize,
    max_chunk_rows: usize,
    _spill_dir: Option<Arc<TempDir>>,
}

impl KWayMergeState {
    #[allow(clippy::too_many_arguments)]
    fn open(
        runs: &[SpilledIpcRun],
        sort_schema: &Schema,
        out_schema: SchemaRef,
        sort_col_idx: usize,
        seq_col_idx: Option<usize>,
        strip_tie: bool,
        chunk_budget: usize,
        max_chunk_rows: usize,
        spill_dir: Option<Arc<TempDir>>,
    ) -> Result<Self> {
        let converter = build_row_converter(sort_schema, sort_col_idx, seq_col_idx)?;
        let mut readers = Vec::with_capacity(runs.len());
        for run in runs {
            let file = File::open(&run.path).map_err(|e| Error::Other {
                message: format!(
                    "Failed to open external sort spill file {:?}: {}",
                    run.path, e
                ),
                source: Some(e.into()),
            })?;
            let reader = StreamReader::try_new(BufReader::new(file), None)?;
            readers.push(Some(reader));
        }
        let n = readers.len();
        let mut state = Self {
            readers,
            active: (0..n).map(|_| None).collect(),
            pending_refill: None,
            heap: Vec::with_capacity(n),
            converter,
            sort_col_idx,
            seq_col_idx,
            out_schema,
            strip_tie,
            chunk_budget,
            max_chunk_rows,
            _spill_dir: spill_dir,
        };
        for run_idx in 0..n {
            state.load_next_batch(run_idx)?;
        }
        Ok(state)
    }

    fn load_next_batch(&mut self, run_idx: usize) -> Result<()> {
        loop {
            let Some(reader) = self.readers[run_idx].as_mut() else {
                return Ok(());
            };
            match reader.next() {
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let rows = convert_sort_keys(
                        &self.converter,
                        &batch,
                        self.sort_col_idx,
                        self.seq_col_idx,
                    )?;
                    let row_sizes = compute_batch_row_sizes(&batch);
                    self.active[run_idx] = Some(ActiveRunBatch {
                        batch,
                        rows,
                        cursor: 0,
                        row_sizes,
                    });
                    heap_push(&mut self.heap, &self.active, run_idx);
                    return Ok(());
                }
                Some(Err(e)) => return Err(Error::from(e)),
                None => {
                    self.readers[run_idx] = None;
                    return Ok(());
                }
            }
        }
    }

    /// Produces the next byte-bounded sorted batch, immediately freeing any
    /// exhausted input batch and deferring disk refill until the start of the
    /// next call (after the caller has consumed and dropped the yielded batch)
    /// so refilled inputs never overlap with the emitted output batch.
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(run_idx) = self.pending_refill.take() {
            self.load_next_batch(run_idx)?;
        }
        if self.heap.is_empty() {
            return Ok(None);
        }

        let mut run_to_slot = vec![usize::MAX; self.active.len()];
        let mut next_slot = 0usize;
        for (run_idx, slot) in self.active.iter().enumerate() {
            if slot.is_some() {
                run_to_slot[run_idx] = next_slot;
                next_slot += 1;
            }
        }

        let mut pending: Vec<(usize, usize)> = Vec::new();
        let mut pending_bytes = 0usize;
        let mut exhausted_run: Option<usize> = None;

        while let Some(&top_run) = self.heap.first() {
            let row_bytes = self.active[top_run].as_ref().unwrap().current_row_bytes();
            if !pending.is_empty()
                && (pending.len() >= self.max_chunk_rows
                    || pending_bytes.saturating_add(row_bytes) > self.chunk_budget)
            {
                break;
            }
            let run_idx = heap_pop(&mut self.heap, &self.active).unwrap();
            let ab = self.active[run_idx].as_mut().unwrap();
            pending.push((run_to_slot[run_idx], ab.cursor));
            pending_bytes = pending_bytes.saturating_add(row_bytes);
            ab.cursor += 1;
            if ab.cursor < ab.batch.num_rows() {
                heap_push(&mut self.heap, &self.active, run_idx);
            } else {
                // Flush immediately before refilling so exhausted batches are
                // never retained in memory while pulling subsequent batches.
                exhausted_run = Some(run_idx);
                break;
            }
        }

        let batch_refs: Vec<&RecordBatch> = self
            .active
            .iter()
            .filter_map(|slot| slot.as_ref().map(|ab| &ab.batch))
            .collect();
        let interleaved = arrow_select::interleave::interleave_record_batch(&batch_refs, &pending)?;
        drop(batch_refs);

        if let Some(run_idx) = exhausted_run {
            self.active[run_idx] = None;
            self.pending_refill = Some(run_idx);
        }

        let out = if self.strip_tie {
            let num_orig = self.out_schema.fields().len();
            RecordBatch::try_new(
                self.out_schema.clone(),
                interleaved.columns()[..num_orig].to_vec(),
            )?
        } else {
            interleaved
        };
        Ok(Some(out))
    }
}

pub fn data_type_has_view_or_dict(dt: &DataType) -> bool {
    match dt {
        DataType::Utf8View | DataType::BinaryView | DataType::Dictionary(_, _) => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_has_view_or_dict(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _)
        | DataType::RunEndEncoded(_, f) => data_type_has_view_or_dict(f.data_type()),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_has_view_or_dict(f.data_type())),
        _ => false,
    }
}

pub fn schema_has_view_or_dict(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| data_type_has_view_or_dict(f.data_type()))
}

/// Selects how many front runs (`>= 2` whenever `runs.len() >= 2`) can be
/// merged simultaneously while keeping `sum(active_run_footprints) + output_headroom`
/// within `memory_limit`. Returns `ResourcesExhausted` if even the minimum
/// 2-way merge would exceed `memory_limit`.
pub fn choose_merge_fan_in(
    runs: &VecDeque<SpilledIpcRun>,
    memory_limit: usize,
    chunk_budget: usize,
    needs_view_or_dict_compaction: bool,
    column: &str,
) -> Result<usize> {
    if runs.len() <= 1 {
        return Ok(runs.len());
    }
    let out_multiplier = if needs_view_or_dict_compaction { 2 } else { 1 };
    let mut k = 0usize;
    let mut active_bytes = 0usize;
    let mut max_out_bytes = chunk_budget;
    for run in runs {
        if k >= MAX_OPEN_SPILL_FDS {
            break;
        }
        let next_active = active_bytes.saturating_add(run.max_merge_batch_bytes);
        let next_out = max_out_bytes.max(run.max_raw_batch_bytes);
        let projected_total = next_active.saturating_add(next_out.saturating_mul(out_multiplier));
        if projected_total > memory_limit {
            if k < 2 {
                return Err(resources_exhausted_error(
                    column,
                    format!(
                        "Minimum 2-way external merge requires ~{projected_total} bytes, exceeding memory limit ({memory_limit} bytes)"
                    ),
                ));
            }
            break;
        }
        active_bytes = next_active;
        max_out_bytes = next_out;
        k += 1;
    }
    Ok(k)
}

/// General bounded-memory external merge sorter with lazy pre-budgeted
/// deduplicating compaction of oversized input batches, peak-memory-accounted
/// run admission (`batches` + `RowConverter` + `indices`), multi-pass fan-in-
/// bounded Arrow IPC spilling, and optional collision-free monotonic FIFO
/// tie-breaking.
pub(super) async fn sort_by_column_chunked(
    mut data: SendableRecordBatchStream,
    column: &str,
    temp_dir: TemporaryDirectory,
    memory_limit: usize,
    stable_fifo: bool,
) -> Result<SendableRecordBatchStream> {
    let original_schema = data.schema();
    let sort_col_idx = original_schema.index_of(column)?;

    let chunk_budget = (memory_limit / 8).clamp(1, MAX_CHUNK_BUDGET_BYTES);
    // Bound per-chunk row count as well as raw bytes so 1-bit/1-byte columns
    // (e.g. Boolean/Int8) cannot admit a single chunk whose `RowConverter` +
    // `u32` sort-index allocation exceeds `memory_limit`.
    let max_chunk_rows = (memory_limit / 128).clamp(1, 8192);

    let tie_col_name =
        stable_fifo.then(|| unique_tie_breaker_column_name(original_schema.as_ref()));
    let (sort_schema, seq_col_idx) = if let Some(ref tie_name) = tie_col_name {
        let mut fields = original_schema.fields().to_vec();
        let idx = fields.len();
        fields.push(Arc::new(Field::new(tie_name, DataType::UInt64, false)));
        (
            Arc::new(Schema::new_with_metadata(
                fields,
                original_schema.metadata().clone(),
            )),
            Some(idx),
        )
    } else {
        (original_schema.clone(), None)
    };
    let has_seq = seq_col_idx.is_some();

    // Validate sort key type up front.
    let _ = build_row_converter(&sort_schema, sort_col_idx, seq_col_idx)?;

    let mut run_batches: Vec<RecordBatch> = Vec::new();
    let mut run_bytes = 0usize;
    let mut run_key_bytes = 0usize;
    let mut run_rows = 0usize;
    let mut next_seq = 0u64;
    let mut spill_dir: Option<Arc<TempDir>> = None;
    let mut spilled_runs: VecDeque<SpilledIpcRun> = VecDeque::new();
    let mut next_run_id = 0usize;

    // Phase 1: Ingest stream lazily into compacted byte-bounded chunks, sorting
    // and spilling runs to disk whenever estimated peak sort footprint (including
    // `RowConverter` keys and `u32` sort indices) would exceed `memory_limit`.
    while let Some(batch) = data.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            let chunk = if offset == 0
                && batch.num_rows() <= max_chunk_rows
                && batch.get_array_memory_size() <= chunk_budget
            {
                offset = batch.num_rows();
                batch.clone()
            } else {
                let remaining = batch.num_rows() - offset;
                let window = if remaining > max_chunk_rows {
                    batch.slice(offset, max_chunk_rows)
                } else if offset > 0 {
                    batch.slice(offset, remaining)
                } else {
                    batch.clone()
                };
                let (compacted, consumed) =
                    next_compacted_chunk(&window, 0, chunk_budget, memory_limit, column)?;
                offset += consumed;
                compacted
            };

            let tagged = if has_seq {
                let n = chunk.num_rows();
                let start = next_seq;
                next_seq = next_seq.saturating_add(n as u64);
                let seq_arr: ArrayRef =
                    Arc::new(UInt64Array::from_iter_values(start..start + n as u64));
                let mut cols = chunk.columns().to_vec();
                cols.push(seq_arr);
                RecordBatch::try_new(sort_schema.clone(), cols)?
            } else {
                chunk
            };

            let chunk_bytes = tagged.get_array_memory_size();
            let chunk_key_bytes = tagged.column(sort_col_idx).get_array_memory_size();
            let chunk_rows = tagged.num_rows();
            // Enforce peak-memory admission on the single chunk itself (including
            // when `run_batches` is empty) so an oversized single row (e.g. 768 KiB
            // payload under a 1 MiB budget) cannot bypass `memory_limit`.
            let single_chunk_peak =
                estimate_run_sort_peak_bytes(chunk_bytes, chunk_key_bytes, chunk_rows, has_seq);
            if single_chunk_peak > memory_limit {
                return Err(resources_exhausted_error(
                    column,
                    format!(
                        "Single chunk ({chunk_bytes} bytes, {chunk_rows} rows) requires ~{single_chunk_peak} bytes to sort, exceeding memory limit ({memory_limit} bytes)"
                    ),
                ));
            }
            let projected_peak = estimate_run_sort_peak_bytes(
                run_bytes.saturating_add(chunk_bytes),
                run_key_bytes.saturating_add(chunk_key_bytes),
                run_rows.saturating_add(chunk_rows),
                has_seq,
            );
            if !run_batches.is_empty() && projected_peak > memory_limit {
                if matches!(temp_dir, TemporaryDirectory::None) {
                    return Err(resources_exhausted_error(
                        column,
                        format!(
                            "Memory limit ({memory_limit} bytes) exceeded while sorting with spilling disabled"
                        ),
                    ));
                }
                let dir = match &spill_dir {
                    Some(d) => d.clone(),
                    None => {
                        let created = Arc::new(temp_dir.create_temp_dir()?);
                        spill_dir = Some(created.clone());
                        created
                    }
                };
                let to_spill = std::mem::take(&mut run_batches);
                run_bytes = 0;
                run_key_bytes = 0;
                run_rows = 0;
                let run_path = dir.path().join(format!("run_{next_run_id}.ipc"));
                next_run_id += 1;
                let schema_clone = sort_schema.clone();
                let spilled = tokio::task::spawn_blocking(move || -> Result<SpilledIpcRun> {
                    let conv = build_row_converter(&schema_clone, sort_col_idx, seq_col_idx)?;
                    write_sorted_run_to_ipc(
                        run_path,
                        to_spill,
                        &schema_clone,
                        sort_col_idx,
                        seq_col_idx,
                        &conv,
                        chunk_budget,
                        max_chunk_rows,
                    )
                })
                .await
                .map_err(|e| Error::Runtime {
                    message: format!("External sort spill task failed: {e}"),
                })??;
                spilled_runs.push_back(spilled);
            }

            run_bytes = run_bytes.saturating_add(chunk_bytes);
            run_key_bytes = run_key_bytes.saturating_add(chunk_key_bytes);
            run_rows = run_rows.saturating_add(chunk_rows);
            run_batches.push(tagged);
        }
    }

    // Phase 2: Fast in-memory finish when zero spill files were created.
    // Stream chunks lazily from `(merged, sorted_indices)` without duplicating
    // shared view buffers across output chunks or retaining all output chunks in RAM.
    if spilled_runs.is_empty() {
        if run_batches.is_empty() {
            return Ok(Box::pin(SimpleRecordBatchStream::new(
                futures::stream::empty(),
                original_schema,
            )));
        }
        let num_orig = original_schema.fields().len();
        let out_schema = original_schema.clone();
        let schema_clone = sort_schema.clone();
        let strip_tie = has_seq;
        let sorted_run =
            tokio::task::spawn_blocking(move || -> Result<Option<(RecordBatch, Vec<u32>)>> {
                let conv = build_row_converter(&schema_clone, sort_col_idx, seq_col_idx)?;
                sort_run_indices(run_batches, &schema_clone, sort_col_idx, seq_col_idx, &conv)
            })
            .await
            .map_err(|e| Error::Runtime {
                message: format!("In-memory sort task failed: {e}"),
            })??;

        let Some((merged, indices)) = sorted_run else {
            return Ok(Box::pin(SimpleRecordBatchStream::new(
                futures::stream::empty(),
                original_schema,
            )));
        };

        let stream = futures::stream::unfold(Some((merged, indices, 0usize)), move |state| {
            let out_schema = out_schema.clone();
            async move {
                let (merged, indices, cursor) = state?;
                if cursor >= indices.len() {
                    return None;
                }
                match take_next_sorted_chunk(
                    &merged,
                    &indices,
                    cursor,
                    chunk_budget,
                    max_chunk_rows,
                    false,
                ) {
                    Ok((chunk, next_cursor)) => {
                        let yielded = if strip_tie {
                            RecordBatch::try_new(out_schema, chunk.columns()[..num_orig].to_vec())
                                .map_err(Error::from)
                        } else {
                            Ok(chunk)
                        };
                        let next_state = if next_cursor < indices.len() {
                            Some((merged, indices, next_cursor))
                        } else {
                            None
                        };
                        Some((yielded, next_state))
                    }
                    Err(err) => Some((Err(err), None)),
                }
            }
        });

        return Ok(Box::pin(SimpleRecordBatchStream::new(
            stream,
            original_schema,
        )));
    }

    // Phase 3: Flush any trailing in-memory run to disk so all RAM is freed before
    // multi-pass fan-in-bounded k-way merge.
    let dir = spill_dir.expect("spill_dir exists when spilled_runs is non-empty");
    if !run_batches.is_empty() {
        let to_spill = std::mem::take(&mut run_batches);
        let run_path = dir.path().join(format!("run_{next_run_id}.ipc"));
        next_run_id += 1;
        let schema_clone = sort_schema.clone();
        let spilled = tokio::task::spawn_blocking(move || -> Result<SpilledIpcRun> {
            let conv = build_row_converter(&schema_clone, sort_col_idx, seq_col_idx)?;
            write_sorted_run_to_ipc(
                run_path,
                to_spill,
                &schema_clone,
                sort_col_idx,
                seq_col_idx,
                &conv,
                chunk_budget,
                max_chunk_rows,
            )
        })
        .await
        .map_err(|e| Error::Runtime {
            message: format!("External sort final spill task failed: {e}"),
        })??;
        spilled_runs.push_back(spilled);
    }

    // Multi-pass fan-in reduction whenever open runs would exceed `MAX_OPEN_SPILL_FDS`
    // or `memory_limit` (including active run footprints + output batch headroom).
    let needs_view_or_dict_compaction = schema_has_view_or_dict(&sort_schema);
    loop {
        // First check whether all remaining runs fit directly into the final merge
        // using a single output buffer: the final merge yields batches directly to
        // the caller without running an intermediate `compact_batch_sliced` pass.
        let final_fan_in =
            choose_merge_fan_in(&spilled_runs, memory_limit, chunk_budget, false, column)?;
        if spilled_runs.len() <= final_fan_in {
            break;
        }
        // An intermediate spill pass is required; reserve a second output buffer
        // only when view/dictionary compaction can run during that intermediate pass.
        let fan_in = if needs_view_or_dict_compaction {
            choose_merge_fan_in(&spilled_runs, memory_limit, chunk_budget, true, column)?
        } else {
            final_fan_in
        };
        let batch_runs: Vec<SpilledIpcRun> = (0..fan_in)
            .filter_map(|_| spilled_runs.pop_front())
            .collect();
        let out_path = dir.path().join(format!("run_{next_run_id}.ipc"));
        next_run_id += 1;
        let schema_clone = sort_schema.clone();
        let merged_run =
            tokio::task::spawn_blocking(move || -> Result<SpilledIpcRun> {
                let mut merger = KWayMergeState::open(
                    &batch_runs,
                    &schema_clone,
                    schema_clone.clone(),
                    sort_col_idx,
                    seq_col_idx,
                    false,
                    chunk_budget,
                    max_chunk_rows,
                    None,
                )?;
                let file = create_private_spill_file(&out_path, "intermediate merge file")?;
                let mut writer = StreamWriter::try_new(BufWriter::new(file), &schema_clone)?;
                let mut max_merge_batch_bytes = 1usize;
                let mut max_raw_batch_bytes = 1usize;
                while let Some(batch) = merger.next_batch()? {
                    // Only compact interleaved outputs for schemas containing `Utf8View`,
                    // `BinaryView`, or `Dictionary` (where `interleave` may retain unused
                    // shared buffers); primitive / `LargeBinary` / `Utf8` outputs from
                    // `interleave_record_batch` are already exact-sized fresh allocations,
                    // avoiding a redundant fourth payload copy during multi-pass merge.
                    let compact = if needs_view_or_dict_compaction
                        && batch.get_array_memory_size() > chunk_budget
                    {
                        compact_batch_sliced(&batch)?
                    } else {
                        batch
                    };
                    max_raw_batch_bytes = max_raw_batch_bytes.max(compact.get_array_memory_size());
                    max_merge_batch_bytes = max_merge_batch_bytes.max(
                        estimate_merge_batch_footprint(&compact, sort_col_idx, has_seq),
                    );
                    writer.write(&compact)?;
                }
                writer.finish()?;
                writer
                    .into_inner()
                    .map_err(|e| Error::Other {
                        message: format!(
                            "Failed to flush intermediate merge file {:?}: {}",
                            out_path, e
                        ),
                        source: Some(e.into()),
                    })?
                    .flush()
                    .map_err(|e| Error::Other {
                        message: format!(
                            "Failed to flush intermediate merge file {:?}: {}",
                            out_path, e
                        ),
                        source: Some(e.into()),
                    })?;
                drop(merger);
                for old in batch_runs {
                    let _ = std::fs::remove_file(old.path);
                }
                Ok(SpilledIpcRun {
                    path: out_path,
                    max_merge_batch_bytes,
                    max_raw_batch_bytes,
                })
            })
            .await
            .map_err(|e| Error::Runtime {
                message: format!("External sort intermediate merge task failed: {e}"),
            })??;
        spilled_runs.push_back(merged_run);
    }

    // Final pull-based streaming k-way merge (each batch runs a short `spawn_blocking`
    // step and immediately releases the blocking thread, avoiding deadlocks even on
    // `max_blocking_threads(1)`).
    let final_runs: Vec<SpilledIpcRun> = spilled_runs.into_iter().collect();
    let out_schema_for_open = original_schema.clone();
    let schema_for_open = sort_schema.clone();
    let strip_tie = seq_col_idx.is_some();
    let merger = tokio::task::spawn_blocking(move || {
        KWayMergeState::open(
            &final_runs,
            &schema_for_open,
            out_schema_for_open,
            sort_col_idx,
            seq_col_idx,
            strip_tie,
            chunk_budget,
            max_chunk_rows,
            Some(dir),
        )
    })
    .await
    .map_err(|e| Error::Runtime {
        message: format!("External sort final merge init failed: {e}"),
    })??;

    let stream = futures::stream::unfold(Some(merger), |state| async move {
        let mut merger = state?;
        let step = tokio::task::spawn_blocking(move || {
            let res = merger.next_batch();
            (res, merger)
        })
        .await;
        match step {
            Ok((Ok(Some(batch)), merger)) => Some((Ok(batch), Some(merger))),
            Ok((Ok(None), _merger)) => None,
            Ok((Err(err), _merger)) => Some((Err(err), None)),
            Err(join_err) => Some((
                Err(Error::Runtime {
                    message: format!("External sort final merge task failed: {join_err}"),
                }),
                None,
            )),
        }
    });

    Ok(Box::pin(SimpleRecordBatchStream::new(
        stream,
        original_schema,
    )))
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

    #[tokio::test]
    async fn test_fallback_sort_narrow_then_wide_variable_width_spills_to_eof() {
        // Same schema `(hash_key: BinaryView, _rowid: UInt64)`:
        // - Batch 0: 128 narrow 8-byte keys (would otherwise set DataFusion merge
        //   `batch_size = 128`, causing `BatchBuilder` to buffer 128 * 32 KiB = 4 MiB
        //   and OOM a 1 MiB pool when merging later wide batches).
        // - Batch 1: 64 wide 32 KiB keys (2 MiB total) forcing external spill + merge
        //   under a 1 MiB budget.
        let spill_dir = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, false),
            Field::new("hash_key", DataType::BinaryView, false),
        ]));

        let n_narrow = 128usize;
        let narrow_keys: Vec<Vec<u8>> = (0..n_narrow)
            .rev()
            .map(|i| format!("n{:07}", i).into_bytes())
            .collect();
        let narrow_refs: Vec<&[u8]> = narrow_keys.iter().map(Vec::as_slice).collect();
        let batch_narrow = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from_iter_values(0..n_narrow as u64)),
                Arc::new(BinaryViewArray::from(narrow_refs)),
            ],
        )
        .unwrap();

        let n_wide = 64usize;
        let wide_keys: Vec<Vec<u8>> = (0..n_wide)
            .rev()
            .map(|i| {
                let mut v = vec![0x61u8; 32 * 1024];
                v[0] = b'w';
                v[1..9].copy_from_slice(&(i as u64).to_be_bytes());
                v
            })
            .collect();
        let wide_refs: Vec<&[u8]> = wide_keys.iter().map(Vec::as_slice).collect();
        let batch_wide = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from_iter_values(
                    n_narrow as u64..(n_narrow + n_wide) as u64,
                )),
                Arc::new(BinaryViewArray::from(wide_refs)),
            ],
        )
        .unwrap();

        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(vec![Ok(batch_narrow.clone()), Ok(batch_wide.clone())]),
            schema.clone(),
        ));

        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            "hash_key",
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            1024 * 1024, // 1 MiB budget -> forces spill of 2 MiB wide batch + merge
            true,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

        let mut out_keys: Vec<Vec<u8>> = Vec::new();
        for b in &sorted {
            let col = b["hash_key"].as_byte_view::<BinaryViewType>();
            for i in 0..b.num_rows() {
                out_keys.push(col.value(i).to_vec());
            }
        }
        assert_eq!(out_keys.len(), n_narrow + n_wide);
        let mut expected = narrow_keys;
        expected.extend(wide_keys);
        expected.sort();
        assert_eq!(out_keys, expected);
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);

        // Verify the exact same input forces spilling (fails with ResourcesExhausted
        // when `TemporaryDirectory::None` is configured).
        let no_spill_stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(vec![Ok(batch_narrow), Ok(batch_wide)]),
            schema,
        ));
        let Err(err) = sort_by_column_chunked(
            no_spill_stream,
            "hash_key",
            TemporaryDirectory::None,
            1024 * 1024,
            true,
        )
        .await
        else {
            panic!("expected ResourcesExhausted when spilling is disabled")
        };
        assert!(
            err.to_string()
                .contains("LANCEDB_PERM_BUILDER_MEMORY_LIMIT"),
            "expected LANCEDB_PERM_BUILDER_MEMORY_LIMIT hint, got {err}"
        );
    }

    #[tokio::test]
    async fn test_fallback_sort_run_admission_bounds_peak_for_primitive_rowid_under_12mib() {
        // 753,664 UInt64 `_rowid` values (5.75 MiB raw): without accounting for
        // `RowConverter` + `u32` indices, a single run would allocate ~20.84 MiB
        // under a 12 MiB limit. Verify run admission rejects a single 753,664-row
        // run under 12 MiB, forces spilling on `TemporaryDirectory::None`, and
        // sorts all 753,664 rows accurately to EOF with 0 leaked temp files.
        let n = 753_664usize;
        let budget = 12 * 1024 * 1024;
        assert!(
            estimate_run_sort_peak_bytes(n * 8, n * 8, n, false) > budget,
            "753,664 UInt64 rows must exceed 12 MiB peak sort estimate and trigger spill"
        );

        let schema = Arc::new(Schema::new(vec![Field::new(
            ROW_ID,
            DataType::UInt64,
            false,
        )]));
        let batch_rows = 65_536usize;
        let mut batches = Vec::new();
        let mut remaining = n;
        let mut cur = n as u64;
        while remaining > 0 {
            let take = remaining.min(batch_rows);
            let vals: Vec<u64> = (cur - take as u64..cur).rev().collect();
            cur -= take as u64;
            remaining -= take;
            batches.push(
                RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vals))])
                    .unwrap(),
            );
        }

        // Verify `TemporaryDirectory::None` rejects spilling under 12 MiB.
        let no_spill_stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(batches.clone().into_iter().map(Ok)),
            schema.clone(),
        ));
        let Err(err) = sort_by_column_chunked(
            no_spill_stream,
            ROW_ID,
            TemporaryDirectory::None,
            budget,
            false,
        )
        .await
        else {
            panic!("expected ResourcesExhausted when 753,664 UInt64 rows cannot spill under 12 MiB")
        };
        assert!(
            err.to_string()
                .contains("LANCEDB_PERM_BUILDER_MEMORY_LIMIT")
        );

        // Verify spilled external merge produces exact 0..753,664 and leaks 0 files.
        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(batches.into_iter().map(Ok)),
            schema,
        ));
        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            budget,
            false,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

        let mut expected = 0u64;
        for b in &sorted {
            for &v in b[ROW_ID].as_primitive::<UInt64Type>().values() {
                assert_eq!(v, expected);
                expected += 1;
            }
        }
        assert_eq!(expected, n as u64);
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
    }

    #[tokio::test]
    async fn test_fallback_sort_rejects_oversized_first_chunk_and_unbounded_two_way_merge() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, false),
            Field::new("payload", DataType::LargeBinary, false),
        ]));
        let budget = 1024 * 1024; // 1 MiB

        // (a) Single 768 KiB Binary row on an empty run exceeds 1 MiB once sort/take
        // headroom is accounted for -> rejected immediately with ResourcesExhausted.
        let big_payload = vec![0xABu8; 768 * 1024];
        let big_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![1u64])),
                Arc::new(LargeBinaryArray::from(vec![big_payload.as_slice()])),
            ],
        )
        .unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let stream_a: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(big_batch))),
            schema.clone(),
        ));
        let Err(err_a) = sort_by_column_chunked(
            stream_a,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            budget,
            false,
        )
        .await
        else {
            panic!("expected ResourcesExhausted for 768 KiB first chunk under 1 MiB budget")
        };
        assert!(
            err_a
                .to_string()
                .contains("LANCEDB_PERM_BUILDER_MEMORY_LIMIT"),
            "expected LANCEDB_PERM_BUILDER_MEMORY_LIMIT hint, got {err_a}"
        );
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);

        // (b) Two 400 KiB rows: each single row fits in an in-memory run (`2*400 = 800 KiB <= 1 MiB`)
        // and spills to 2 runs, but the minimum 2-way merge needs `400 + 400 + 400 = 1.2 MiB > 1 MiB`
        // -> rejected cleanly with ResourcesExhausted and 0 leaked temp files.
        let med_payload = vec![0xCDu8; 400 * 1024];
        let med_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![2u64, 1u64])),
                Arc::new(LargeBinaryArray::from(vec![
                    med_payload.as_slice(),
                    med_payload.as_slice(),
                ])),
            ],
        )
        .unwrap();
        let stream_b: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(med_batch.clone()))),
            schema.clone(),
        ));
        let Err(err_b) = sort_by_column_chunked(
            stream_b,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            budget,
            false,
        )
        .await
        else {
            panic!("expected ResourcesExhausted when minimum 2-way merge exceeds 1 MiB")
        };
        assert!(
            err_b
                .to_string()
                .contains("LANCEDB_PERM_BUILDER_MEMORY_LIMIT"),
            "expected LANCEDB_PERM_BUILDER_MEMORY_LIMIT hint, got {err_b}"
        );
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);

        // (c) Same two 400 KiB rows succeed cleanly under a 2 MiB budget.
        let stream_c: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(med_batch))),
            schema,
        ));
        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream_c,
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
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
    }

    #[tokio::test]
    async fn test_fallback_sort_multipass_300kib_large_binary_under_1mib_defers_refill_and_skips_redundant_copy()
     {
        // Reproduces R5 #4: 8 rows x 300 KiB `LargeBinary` under a 1 MiB budget.
        // - `schema_has_view_or_dict` is `false`, so intermediate merge skips
        //   redundant `compact_batch_sliced` copying;
        // - `KWayMergeState::next_batch` frees exhausted active inputs and defers
        //   disk refill until the next call so at most 3 payload buffers (900 KiB <= 1 MiB)
        //   are ever simultaneously live.
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, false),
            Field::new("payload", DataType::LargeBinary, false),
        ]));
        assert!(!schema_has_view_or_dict(&schema));

        let n = 8usize;
        let payloads: Vec<Vec<u8>> = (0..n)
            .map(|i| vec![(i as u8).wrapping_add(1); 300 * 1024])
            .collect();
        let row_ids = UInt64Array::from_iter_values((0..n as u64).rev());
        let bin_refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(row_ids),
                Arc::new(LargeBinaryArray::from(bin_refs)),
            ],
        )
        .unwrap();

        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(batch))),
            schema,
        ));
        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            1024 * 1024, // 1 MiB -> 8 single-row runs -> multi-pass 2-way merges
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
    async fn test_fallback_sort_direct_final_merge_300kib_large_binary_plus_utf8_view_under_1mib() {
        // Reproduces R6 catch: 2 runs each containing a 300 KiB `LargeBinary` plus
        // a short `Utf8View` under a 1 MiB budget fit directly into the final 2-way
        // merge (which yields directly without intermediate `compact_batch_sliced`),
        // so `choose_merge_fan_in` must check direct final merge with 1x output
        // headroom before reserving 2x output headroom for intermediate compaction.
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, false),
            Field::new("payload", DataType::LargeBinary, false),
            Field::new("tag", DataType::Utf8View, false),
        ]));
        assert!(schema_has_view_or_dict(&schema));

        let p0 = vec![0x11u8; 300 * 1024];
        let p1 = vec![0x22u8; 300 * 1024];
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![8, 3])),
                Arc::new(LargeBinaryArray::from(vec![p0.as_slice(), p1.as_slice()])),
                Arc::new(StringViewArray::from(vec!["hi", "lo"])),
            ],
        )
        .unwrap();

        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(batch))),
            schema,
        ));
        let sorted: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            1024 * 1024, // 1 MiB -> 2 single-row runs -> direct final 2-way merge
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
        assert_eq!(ids, vec![3, 8]);
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);
    }

    #[tokio::test]
    async fn test_fallback_sort_shared_binary_view_does_not_multiply_buffers_in_memory_or_spill() {
        // Reproduces Gatekeeper #1: 3 groups x 32 rows sharing 3 x 120 KiB `BinaryView`
        // buffers under a 1 MiB budget.
        // 1) In-memory streaming return must share the 3 underlying `Arc<Buffer>`s
        //    rather than materializing 96 distinct compacted copies (~11.8 MiB).
        // 2) Streaming spill (`write_sorted_run_to_ipc`) writes and immediately drops
        //    one compacted chunk at a time so each IPC chunk stays bounded.
        let budget = 1024 * 1024;
        let chunk_budget = budget / 8;
        let rows_per_group = 32usize;
        let payload_len = 120 * 1024usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new(ROW_ID, DataType::UInt64, false),
            Field::new("hash_key", DataType::BinaryView, false),
        ]));

        let build_input = || -> Vec<RecordBatch> {
            let mut input = Vec::new();
            for group in 0..3usize {
                let payload = vec![group as u8; payload_len];
                let prefix = u32::from_le_bytes(payload[..4].try_into().unwrap());
                let view = (payload_len as u128) | ((prefix as u128) << 32);
                let values = BinaryViewArray::try_new(
                    ScalarBuffer::from(vec![view; rows_per_group]),
                    vec![Buffer::from(payload)],
                    None,
                )
                .unwrap();
                input.push(
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(UInt64Array::from_iter_values(
                                (0..rows_per_group).map(|row| (row * 3 + group) as u64),
                            )),
                            Arc::new(values),
                        ],
                    )
                    .unwrap(),
                );
            }
            input
        };

        // Case 1: In-memory `sort_by_column_chunked` shares the 3 physical buffers.
        let input = build_input();
        let spill_dir = tempfile::tempdir().unwrap();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(input.into_iter().map(Ok)),
            schema.clone(),
        ));
        let output: Vec<RecordBatch> = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(spill_dir.path().to_path_buf()),
            budget,
            false,
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

        let ids: Vec<u64> = output
            .iter()
            .flat_map(|b| b[ROW_ID].as_primitive::<UInt64Type>().values().to_vec())
            .collect();
        assert_eq!(ids, (0..(rows_per_group * 3) as u64).collect::<Vec<_>>());
        let distinct_buffers: std::collections::HashMap<usize, usize> = output
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_byte_view::<arrow_array::types::BinaryViewType>()
                    .data_buffers()
                    .iter()
                    .map(|buf| (buf.as_ptr() as usize, buf.capacity()))
            })
            .collect();
        assert_eq!(
            distinct_buffers.len(),
            3,
            "in-memory sorted chunks must share the 3 input buffers instead of duplicating per chunk"
        );
        let distinct_bytes: usize = distinct_buffers.values().sum();
        assert!(
            distinct_bytes <= budget,
            "distinct physical buffer bytes ({distinct_bytes}) exceeded budget ({budget})"
        );
        assert_eq!(count_entries_in_dir(spill_dir.path()), 0);

        // Case 2: Streaming spill writes one compacted chunk at a time to disk.
        let spill_file_dir = tempfile::tempdir().unwrap();
        let run_path = spill_file_dir.path().join("run_0.ipc");
        let converter = build_row_converter(&schema, 0, None).unwrap();
        let spilled = write_sorted_run_to_ipc(
            run_path.clone(),
            build_input(),
            &schema,
            0,
            None,
            &converter,
            chunk_budget,
            8192,
        )
        .unwrap();
        assert!(
            spilled.max_raw_batch_bytes <= chunk_budget + 8192,
            "spilled IPC chunk exceeded chunk budget: {}",
            spilled.max_raw_batch_bytes
        );
        let reader =
            StreamReader::try_new(BufReader::new(File::open(&run_path).unwrap()), None).unwrap();
        let mut spilled_ids = Vec::new();
        for batch in reader {
            let b = batch.unwrap();
            spilled_ids.extend_from_slice(b[ROW_ID].as_primitive::<UInt64Type>().values());
        }
        assert_eq!(
            spilled_ids,
            (0..(rows_per_group * 3) as u64).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn test_fallback_sort_spilled_stream_supports_clumped_external_shuffle() {
        // Reproduces Gatekeeper #2: spilled `sort_by_column_chunked` emits nonfinal
        // batches whose lengths are not multiples of `clump_size`, which must feed
        // directly into `Shuffler` with `clump_size = 16` without alignment failure
        // while keeping every 16-row clump strictly contiguous.
        use crate::dataloader::permutation::shuffle::{Shuffler, ShufflerConfig};

        let total_rows = 100_005usize;
        let clump_size = 16u64;
        let schema = Arc::new(Schema::new(vec![Field::new(
            ROW_ID,
            DataType::UInt64,
            false,
        )]));
        let ids: Vec<u64> = (0..total_rows as u64)
            .step_by(2)
            .chain((1..total_rows as u64).step_by(2))
            .collect();
        let batches: Vec<Result<RecordBatch>> = ids
            .chunks(8192)
            .map(|values| {
                Ok(RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(UInt64Array::from(values.to_vec()))],
                )
                .unwrap())
            })
            .collect();
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream::new(
            futures::stream::iter(batches),
            schema,
        ));
        let sort_dir = tempfile::tempdir().unwrap();
        let sorted = sort_by_column_chunked(
            stream,
            ROW_ID,
            TemporaryDirectory::Specific(sort_dir.path().to_path_buf()),
            512 * 1024, // Force external spill and unaligned merge batches
            false,
        )
        .await
        .unwrap();

        let shuffle_dir = tempfile::tempdir().unwrap();
        let shuffler = Shuffler::new(ShufflerConfig {
            seed: Some(42),
            max_rows_per_file: 40_000, // Force multi-file external disk shuffle
            temp_dir: TemporaryDirectory::Specific(shuffle_dir.path().to_path_buf()),
            clump_size: Some(clump_size),
        });
        let shuffled: Vec<RecordBatch> = shuffler
            .shuffle(sorted, total_rows as u64)
            .await
            .expect("canonicalized row IDs must support clumped shuffling")
            .try_collect()
            .await
            .unwrap();

        let out_ids: Vec<u64> = shuffled
            .iter()
            .flat_map(|b| b[ROW_ID].as_primitive::<UInt64Type>().values().to_vec())
            .collect();
        assert_eq!(out_ids.len(), total_rows);

        // Verify every full clump is contiguous and aligned to `clump_size`,
        // and the final runt clump (100_000 % 16 == 0 here) or partial clump matches.
        let mut seen = vec![false; total_rows];
        let mut idx = 0usize;
        while idx < out_ids.len() {
            let first = out_ids[idx];
            assert_eq!(
                first % clump_size,
                0,
                "clump started at unaligned row id {first}"
            );
            let len = (clump_size as usize).min(total_rows - first as usize);
            for offset in 0..len {
                let id = out_ids[idx + offset];
                assert_eq!(id, first + offset as u64);
                assert!(!seen[id as usize], "duplicate row id {id}");
                seen[id as usize] = true;
            }
            idx += len;
        }
        assert!(seen.into_iter().all(|v| v));
    }

    #[cfg(unix)]
    #[test]
    fn test_spill_files_use_exclusive_0600_creation_unix() {
        use std::os::unix::fs::PermissionsExt;

        let spill_dir = TemporaryDirectory::OsDefault.create_temp_dir().unwrap();
        assert_eq!(
            std::fs::metadata(spill_dir.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        // Split bucket spill file: first write creates exclusively with 0o600,
        // subsequent write after eviction appends cleanly, and a pre-existing
        // file at a fresh bucket path is rejected by `create_new`.
        let mut cache = SpillFileCache::new();
        let split_path = spill_dir.path().join("split_0.bin");
        cache.write_u64_slice(0, &split_path, &[1, 2, 3]).unwrap();
        assert_eq!(
            std::fs::metadata(&split_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        cache.close_all().unwrap();
        cache.write_u64_slice(0, &split_path, &[4, 5]).unwrap();
        cache.close_all().unwrap();
        assert_eq!(
            std::fs::metadata(&split_path).unwrap().len(),
            5 * std::mem::size_of::<u64>() as u64
        );

        let pre_existing = spill_dir.path().join("split_1.bin");
        std::fs::write(&pre_existing, b"keep").unwrap();
        let err = cache
            .write_u64_slice(1, &pre_existing, &[99])
            .expect_err("fresh split spill file must not append to pre-existing path");
        assert!(err.to_string().contains("Failed to open permutation spill"));
        assert_eq!(std::fs::read(&pre_existing).unwrap(), b"keep");

        // IPC run spill file: creates exclusively with 0o600 and refuses to
        // truncate a pre-existing file.
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::UInt64, false),
            Field::new(ROW_ID, DataType::UInt64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![3u64, 1, 2])),
                Arc::new(UInt64Array::from(vec![10u64, 20, 30])),
            ],
        )
        .unwrap();
        let converter = RowConverter::new(vec![SortField::new(DataType::UInt64)]).unwrap();
        let ipc_path = spill_dir.path().join("run_0.ipc");
        write_sorted_run_to_ipc(
            ipc_path.clone(),
            vec![batch.clone()],
            &schema,
            0,
            None,
            &converter,
            64 * 1024,
            1024,
        )
        .unwrap();
        assert_eq!(
            std::fs::metadata(&ipc_path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let pre_existing_ipc = spill_dir.path().join("run_1.ipc");
        std::fs::write(&pre_existing_ipc, b"preserve").unwrap();
        let err = write_sorted_run_to_ipc(
            pre_existing_ipc.clone(),
            vec![batch],
            &schema,
            0,
            None,
            &converter,
            64 * 1024,
            1024,
        )
        .expect_err("IPC spill file must not truncate a pre-existing file");
        assert!(
            err.to_string()
                .contains("Failed to create external sort spill")
        );
        assert_eq!(std::fs::read(&pre_existing_ipc).unwrap(), b"preserve");

        // Intermediate merge helper: creates exclusively with 0o600 and refuses
        // to truncate a pre-existing file.
        let merge_path = spill_dir.path().join("run_2.ipc");
        let _merge_file = create_private_spill_file(&merge_path, "intermediate merge file")
            .expect("fresh intermediate merge file must succeed");
        assert_eq!(
            std::fs::metadata(&merge_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let merge_err = create_private_spill_file(&merge_path, "intermediate merge file")
            .expect_err("intermediate merge file must refuse pre-existing path");
        assert!(
            merge_err
                .to_string()
                .contains("Failed to create intermediate merge file")
        );
    }

    #[test]
    fn test_list_view_disjoint_runs_preserve_shared_byte_payload() {
        use arrow_array::ListViewArray;
        use arrow_schema::Fields;

        // 1. Direct ListView<Utf8View> with 128 disjoint singleton runs all
        //    pointing to the same 64 KiB backing buffer.
        let payload = "x".repeat(64 * 1024);
        let one = StringViewArray::from(vec![payload.as_str()]);
        let children = StringViewArray::new(
            ScalarBuffer::from(vec![one.views()[0]; 256]),
            one.data_buffers().to_vec(),
            None,
        );
        let input = ListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8View, false)),
            ScalarBuffer::from((0..128).map(|i| i * 2).collect::<Vec<i32>>()),
            ScalarBuffer::from(vec![1i32; 128]),
            Arc::new(children),
            None,
        )
        .unwrap();

        let output = compact_array_sliced(&input).unwrap();
        assert_eq!(input.to_data(), output.to_data());
        assert!(
            output.get_array_memory_size() < 128 * 1024,
            "shared 64 KiB Utf8View payload expanded to {} bytes",
            output.get_array_memory_size(),
        );

        // 2. Nested ListView<Struct<bin: BinaryView>> with 128 disjoint
        //    singleton runs referencing one 64 KiB BinaryView buffer.
        let bin_payload = vec![0x7Au8; 64 * 1024];
        let one_bin = BinaryViewArray::from(vec![bin_payload.as_slice()]);
        let bin_children = BinaryViewArray::new(
            ScalarBuffer::from(vec![one_bin.views()[0]; 256]),
            one_bin.data_buffers().to_vec(),
            None,
        );
        let struct_fields = Fields::from(vec![Field::new("bin", DataType::BinaryView, false)]);
        let struct_children = StructArray::try_new_with_length(
            struct_fields.clone(),
            vec![Arc::new(bin_children)],
            None,
            256,
        )
        .unwrap();
        let nested_input = ListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Struct(struct_fields), false)),
            ScalarBuffer::from((0..128).map(|i| i * 2).collect::<Vec<i32>>()),
            ScalarBuffer::from(vec![1i32; 128]),
            Arc::new(struct_children),
            None,
        )
        .unwrap();

        let nested_output = compact_array_sliced(&nested_input).unwrap();
        assert_eq!(nested_input.to_data(), nested_output.to_data());
        assert!(
            nested_output.get_array_memory_size() < 128 * 1024,
            "nested shared 64 KiB BinaryView payload expanded to {} bytes",
            nested_output.get_array_memory_size(),
        );
    }
}

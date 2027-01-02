// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! RTE write path for `merge_insert`.
//!
//! [`enable_rte`] installs an [`RTEWriteSpec`] on a table by creating
//! Lance's MemWAL index; [`disable_rte`] removes it. Once a spec is
//! installed, `merge_insert` upsert calls are dispatched through Lance's MemWAL
//! `ShardWriter` (LSM-style append) instead of the standard merge path — see
//! [`lsm_dispatch_decision`] and [`execute_lsm_merge_insert`].
//!
//! Each `merge_insert` call must target a single shard: every row must route
//! to the same shard under the installed sharding spec (bucket / identity /
//! unsharded). [`MergeInsertBuilder::validate_single_shard`] controls whether
//! every row is checked or only the first. A dataset writes to one shard at a
//! time; its writer is cached in the [`ShardWriterCache`] held alongside the
//! dataset, and [`close_rte_writers`] closes it.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch};
use arrow_schema::{DataType, Schema as ArrowSchema, SchemaRef};
use datafusion_physical_plan::SendableRecordBatchStream;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::mem_wal::scanner::InMemoryMemTables;
use lance::dataset::mem_wal::util::{manifest_filename, shard_manifest_path};
use lance::dataset::mem_wal::{
    DatasetMemWalExt, ShardManifestStore, ShardWriter, ShardWriterConfig, WalTailer,
    evaluate_sharding_spec, validate_maintained_indexes_with,
};
use lance::index::DatasetIndexExt;
use lance_arrow::json::{convert_json_columns, has_arrow_json_fields};
use lance_core::FenceReason;
use lance_core::datatypes::{Schema as LanceSchema, SchemaCompareOptions};
use lance_index::mem_wal::{MemWalIndexDetails, ShardManifest, ShardingField, ShardingSpec};
use lance_index::vector::hnsw::builder::HnswBuildParams;
use lance_io::storage::{Path as ObjectPath, Storage};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::error::{Error, Result};
use crate::index::IndexConfig;
use crate::table::dataset::DatasetConsistencyWrapper;
use crate::table::delete::DeleteResult;
use crate::table::merge::{MergeInsertBuilder, MergeResult};
use crate::table::{BaseTable, NativeTable, RTEWriteSpec};

/// Spec id of the sole sharding spec installed by [`enable_rte`].
/// Must match Lance's `InitializeMemWalBuilder` (`SHARDING_SPEC_ID`).
const SHARDING_SPEC_ID: u32 = 1;

/// Transform name recorded by `bucket_sharding`.
const BUCKET_TRANSFORM: &str = "bucket";
/// Transform name recorded by `identity_sharding`.
const IDENTITY_TRANSFORM: &str = "identity";
/// Transform name recorded by `unsharded`.
const UNSHARDED_TRANSFORM: &str = "unsharded";

/// Parameter key holding the bucket count on the bucket transform.
const NUM_BUCKETS_PARAM: &str = "num_buckets";

/// Private Lance marker for validated MemWAL writer defaults.
const WRITER_DEFAULTS_VERSION_KEY: &str = "lance:writer_defaults_version";

/// Fixed namespace UUID for deriving deterministic shard ids. Hardcoded so
/// derivations stay stable across processes.
const SHARD_NAMESPACE: Uuid = Uuid::from_u128(0x4c53_4d57_5249_5445_5f53_4841_5244_3031);

// =============================================================================
// enable_rte
// =============================================================================

#[cfg(test)]
tokio::task_local! {
    /// Test hook fired after `enable_rte` validates its pinned snapshot and
    /// before `InitializeMemWalBuilder::execute` commits `__lance_mem_wal`.
    pub(crate) static BEFORE_ENABLE_RTE_COMMIT_HOOK: (Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>);
}

/// Validate computed / Function columns before installing an [`RTEWriteSpec`].
///
/// Unregistered SQL computed columns (`ComputedColumnKind::Sql`) and unknown
/// future kinds remain refused. Registered Function columns
/// (`ComputedColumnKind::Function`) are admitted only when nullable, outside
/// the unenforced primary key and shard key (resolved through Lance's path /
/// backtick ancestry rules), and backed by strictly valid Function metadata
/// including physical assignment columns and persisted `output_schema`.
fn validate_computed_columns_for_rte(
    dataset: &Dataset,
    schema: &ArrowSchema,
    spec: &RTEWriteSpec,
) -> Result<()> {
    use crate::table::computed_columns::{
        COMPUTED_COLUMN_META_KEY, ComputedColumnKind, FUNCTION_BINDINGS_META_KEY,
        computed_column_from_field, computed_columns, ensure_rte_function_metadata,
    };

    let lance_schema = dataset.schema();
    let declared = computed_columns(schema);
    let has_function_metadata = schema.metadata().contains_key(FUNCTION_BINDINGS_META_KEY)
        || declared
            .iter()
            .any(|col| matches!(col.kind, ComputedColumnKind::Function { .. }));

    // Collect top-level names of all unenforced primary-key fields (including
    // root ancestors if a key path is nested).
    let mut pk_roots = HashSet::<&str>::new();
    for pk_field in lance_schema.unenforced_primary_key() {
        pk_roots.insert(pk_field.name.as_str());
        if let Some(ancestry) = lance_schema.field_ancestry_by_id(pk_field.id)
            && let Some(root) = ancestry.first()
        {
            pk_roots.insert(root.name.as_str());
        }
    }

    for col in &declared {
        match &col.kind {
            ComputedColumnKind::Function { .. } => {
                let field = schema
                    .field_with_name(&col.name)
                    .map_err(|_| Error::InvalidInput {
                        message: format!(
                            "an RTE write spec cannot find Function column '{}' in table schema",
                            col.name
                        ),
                    })?;
                if !field.is_nullable() {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "an RTE write spec requires Function column '{}' to be nullable",
                            col.name
                        ),
                    });
                }
                if pk_roots.contains(col.name.as_str()) {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "an RTE write spec cannot use Function column '{}' in the unenforced primary key",
                            col.name
                        ),
                    });
                }
            }
            ComputedColumnKind::Sql { .. } => {
                return Err(Error::NotSupported {
                    message: "an RTE write spec cannot be installed on a table with computed \
                              columns: rows in un-compacted tiers are invisible to refresh"
                        .into(),
                });
            }
            ComputedColumnKind::Unrecognized { kind } => {
                return Err(Error::NotSupported {
                    message: format!(
                        "an RTE write spec cannot be installed on a table with unsupported \
                         computed column '{}' (kind '{}')",
                        col.name, kind
                    ),
                });
            }
        }
    }

    // Resolve shard column via Lance's exact field resolution (supports
    // backtick-quoted names and nested struct paths) and refuse if the leaf
    // field or any ancestor (including its top-level root) is computed/Function.
    let shard_column = match spec {
        RTEWriteSpec::Bucket { column, .. } | RTEWriteSpec::Identity { column, .. } => {
            Some(column.as_str())
        }
        RTEWriteSpec::Unsharded { .. } => None,
    };
    if let Some(shard_col) = shard_column
        && let Some(shard_field) = lance_schema.field(shard_col)
    {
        let ancestry = lance_schema.field_ancestry_by_id(shard_field.id);
        let root_name = ancestry
            .as_deref()
            .and_then(|chain| chain.first())
            .map(|f| f.name.as_str())
            .unwrap_or(shard_field.name.as_str());
        let root_is_computed = schema
            .field_with_name(root_name)
            .ok()
            .is_some_and(|f| computed_column_from_field(f).is_some());
        let any_ancestor_marked = ancestry
            .as_deref()
            .into_iter()
            .flatten()
            .copied()
            .chain(std::iter::once(shard_field))
            .any(|f| f.metadata.get(COMPUTED_COLUMN_META_KEY).map(String::as_str) == Some("true"));
        if root_is_computed || any_ancestor_marked {
            return Err(Error::InvalidInput {
                message: format!("an RTE write spec cannot shard on Function column '{shard_col}'"),
            });
        }
    }

    if has_function_metadata {
        ensure_rte_function_metadata(schema)?;
    }

    Ok(())
}

/// Install an [`RTEWriteSpec`] on the table.
///
/// The bucket / identity / unsharded sharding spec is constructed and validated
/// by Lance's
/// [`InitializeMemWalBuilder`](lance::dataset::mem_wal::InitializeMemWalBuilder).
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn enable_rte(table: &NativeTable, spec: RTEWriteSpec) -> Result<()> {
    let initial = table.dataset.writable_dataset().await?;
    let expected_branch = initial.manifest().branch.clone();
    if initial.mem_wal_index_details().await?.is_some() {
        return Err(Error::InvalidInput {
            message: "enable_rte: an RTE write spec is already set on this \
                      table and cannot be changed"
                .into(),
        });
    }

    // A named set is checked against the table here, where the caller can still
    // be told which names exist. An unnamed set is not resolved at all: it is an
    // intent lance re-reads whenever it builds a MemTable, so an index created
    // later is maintained without another call.
    let maintained_indexes = match spec.maintained_indexes() {
        Some(requested) => {
            let indices = table.list_indices().await?;
            for name in requested {
                if !indices.iter().any(|index| &index.name == name) {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "maintained index '{}' does not exist on this table; it has {}",
                            name,
                            index_name_list(&indices),
                        ),
                    });
                }
            }
            validate_maintained_indexes_with(&initial, requested, &table.mem_index_registry())
                .await?;
            Some(requested.to_vec())
        }
        None => None,
    };

    table.bump_freshness();
    table.dataset.reload().await?;
    let mut dataset = (*table
        .dataset
        .writable_dataset_on_branch(expected_branch.as_deref())
        .await?)
        .clone();
    let schema = arrow_schema::Schema::from(dataset.schema());
    validate_computed_columns_for_rte(&dataset, &schema, &spec)?;
    if crate::materialized_view::read_definition(&dataset.schema().metadata)?.is_some() {
        return Err(Error::NotSupported {
            message: "an RTE write spec cannot be installed on a materialized view: \
                      rows in un-compacted tiers are invisible to refresh"
                .into(),
        });
    }
    // Every RTE write and read resolves rows by the unenforced primary key,
    // so a spec on a table without one leaves the table unwritable through the
    // RTE path. A key cannot be removed once set, and an overwrite or restore
    // of the table conflicts with the commit below.
    if dataset.schema().unenforced_primary_key().is_empty() {
        return Err(Error::InvalidInput {
            message: "an RTE write spec requires the table to declare an unenforced \
                      primary key; set one with set_unenforced_primary_key first"
                .into(),
        });
    }
    let mut builder = dataset
        .initialize_mem_wal()
        .mem_index_registry(table.mem_index_registry());
    let writer_config_defaults = match spec {
        RTEWriteSpec::Bucket {
            column,
            num_buckets,
            writer_config_defaults,
            ..
        } => {
            builder = builder.bucket_sharding(column, num_buckets);
            writer_config_defaults
        }
        RTEWriteSpec::Identity {
            column,
            writer_config_defaults,
            ..
        } => {
            builder = builder.identity_sharding(column);
            writer_config_defaults
        }
        RTEWriteSpec::Unsharded {
            writer_config_defaults,
            ..
        } => {
            builder = builder.unsharded();
            writer_config_defaults
        }
    };
    if let Some(maintained_indexes) = maintained_indexes {
        builder = builder.maintained_indexes(maintained_indexes);
    }
    for (key, value) in writer_config_defaults {
        builder = builder.add_writer_config_default(key, value);
    }
    #[cfg(test)]
    if let Ok((entered, proceed)) =
        BEFORE_ENABLE_RTE_COMMIT_HOOK.try_with(|(e, p)| (Arc::clone(e), Arc::clone(p)))
    {
        entered.wait().await;
        proceed.wait().await;
    }
    builder.execute().await?;
    table.dataset.update(dataset);
    Ok(())
}

/// Index names for an error message.
fn index_name_list(indices: &[IndexConfig]) -> String {
    if indices.is_empty() {
        return "no indexes".to_string();
    }
    let mut names: Vec<&str> = indices.iter().map(|index| index.name.as_str()).collect();
    names.sort_unstable();
    format!("[{}]", names.join(", "))
}

// =============================================================================
// disable_rte
// =============================================================================

/// Remove the [`RTEWriteSpec`] from the table by dropping the MemWAL index.
///
/// Any cached shard writers are drained and closed first. Errors if no spec is
/// currently set, or if the MemWAL still holds rows that have not been merged
/// into the base table: dropping the index would orphan them, since a MemWAL
/// installed later gets a new directory.
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn disable_rte(table: &NativeTable) -> Result<()> {
    let initial = table.dataset.writable_dataset().await?;
    let expected_branch = initial.manifest().branch.clone();
    if initial.mem_wal_index_details().await?.is_none() {
        return Err(Error::InvalidInput {
            message: "disable_rte: no RTE write spec is set on this table".into(),
        });
    }

    table.dataset.shard_writer().drain_and_close().await?;

    let mut dataset = (*table
        .dataset
        .writable_dataset_on_branch(expected_branch.as_deref())
        .await?)
        .clone();
    if let Some(details) = dataset.mem_wal_index_details().await? {
        ensure_mem_wal_merged(&dataset, &details).await?;
    }
    dataset
        .drop_index(lance_index::mem_wal::MEM_WAL_INDEX_NAME)
        .await?;
    table.dataset.update(dataset);
    Ok(())
}

/// Error if any shard of the MemWAL holds rows the base table does not. See
/// [`unmerged_shards`].
async fn ensure_mem_wal_merged(dataset: &Dataset, details: &MemWalIndexDetails) -> Result<()> {
    let pending = unmerged_shards(dataset, details).await?;
    if pending.is_empty() {
        return Ok(());
    }
    Err(Error::InvalidInput {
        message: format!(
            "disable_rte: the RTE holds rows that have not been merged into the base \
             table and would be lost if it were removed ({}); disable_rte is only \
             allowed before any rows have been written through the RTE",
            pending.join("; ")
        ),
    })
}

/// Error if the RTE holds rows the base table does not, for an `update` that
/// only rewrites the base table: RTE reads prefer the fresh version of a row,
/// so the update would commit without being visible.
///
/// Also checks the writer cached by this process, whose rows may not have
/// reached the WAL yet when `durable_write` is off.
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn ensure_no_unmerged_rows_for_update(
    table: &NativeTable,
    dataset: &Dataset,
) -> Result<()> {
    let Some(details) = dataset.mem_wal_index_details().await? else {
        return Ok(());
    };
    if !table
        .dataset
        .shard_writer()
        .holds_rows(&details.dir_id)
        .await?
        && unmerged_shards(dataset, &details).await?.is_empty()
    {
        return Ok(());
    }
    Err(Error::InvalidInput {
        message: "update: the RTE holds rows that have not been merged into the base \
                  table, and update only rewrites the base table; use merge_insert \
                  with complete rows instead"
            .into(),
    })
}

/// Describe each shard of the MemWAL that holds rows the base table does not: an
/// SSTable past the shard's compaction watermark, or a WAL entry past the
/// position its flushed SSTables cover.
///
/// Reading the WAL tip catches rows a live writer in another process has
/// acknowledged but not flushed. A write that lands after this check is not
/// caught.
async fn unmerged_shards(dataset: &Dataset, details: &MemWalIndexDetails) -> Result<Vec<String>> {
    let shard_ids = dataset.list_mem_wal_latest_shard_ids().await?;
    if shard_ids.is_empty() {
        return Ok(Vec::new());
    }

    let store = dataset.storage(None).await?;
    let base_path = dataset.branch_location().path;
    let scan_batch_size = ShardWriterConfig::default().manifest_scan_batch_size;
    let io_parallelism = store.io_parallelism();

    // First occurrence per shard, as Lance's `compacted_generation_for_shard`.
    let mut compacted_by_shard: HashMap<Uuid, u64> =
        HashMap::with_capacity(details.compacted_sstables.len());
    for entry in &details.compacted_sstables {
        compacted_by_shard
            .entry(entry.shard_id)
            .or_insert(entry.generation);
    }

    // `.buffered` preserves deterministic shard and error ordering while
    // bounding concurrent shard checks to `io_parallelism`.
    let pending = stream::iter(shard_ids)
        .map(|shard_id| {
            let store = store.clone();
            let base_path = base_path.clone();
            let dir_id = details.dir_id.as_str();
            let compacted = compacted_by_shard.get(&shard_id).copied().unwrap_or(0);
            async move {
                let manifest_store = ShardManifestStore::new(
                    store.clone(),
                    &base_path,
                    dir_id,
                    shard_id,
                    scan_batch_size,
                );
                let wal_tailer = WalTailer::new(store, base_path, dir_id, shard_id);
                // The outer stream already uses the store's full I/O budget.
                let manifest = manifest_store.latest().await?;
                let next_position = wal_tailer.next_position().await?;
                let (unmerged, flushed_through) = manifest.map_or((0, 0), |manifest| {
                    let unmerged = manifest
                        .sstables
                        .iter()
                        .filter(|sstable| sstable.generation > compacted)
                        .count();
                    (unmerged, manifest.replay_after_wal_entry_position)
                });
                let wal_tip = next_position.saturating_sub(1);
                let unflushed = wal_tip.saturating_sub(flushed_through);
                Ok::<_, Error>((unmerged > 0 || unflushed > 0).then(|| {
                    format!(
                        "shard {shard_id}: {unmerged} SSTable(s) not merged, {unflushed} WAL entry(ies) not flushed"
                    )
                }))
            }
        })
        .buffered(io_parallelism)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .flatten()
        .collect();
    Ok(pending)
}

// =============================================================================
// get_rte_spec
// =============================================================================

/// Read the [`RTEWriteSpec`] currently installed on the table, if any.
///
/// Reconstructs the spec from the MemWAL index's stored details — the same
/// metadata [`enable_rte`] writes — read directly via
/// [`mem_wal_index_details`](DatasetMemWalExt::mem_wal_index_details) (the raw
/// manifest record, not the `describe_indices` enrichment path, so it is
/// unaffected by system-index filtering there). Returns `Ok(None)` when no
/// MemWAL index is installed.
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn get_rte_spec(table: &NativeTable) -> Result<Option<RTEWriteSpec>> {
    let dataset = table.dataset.get().await?;
    let Some(details) = dataset.mem_wal_index_details().await? else {
        return Ok(None);
    };
    let spec = rte_spec_from_details(&details, dataset.schema())?;
    Ok(Some(spec))
}

/// Reconstruct the public [`RTEWriteSpec`] from stored MemWAL index details.
///
/// The sharding transform and its parameters recover the mode; the routing
/// column is resolved from the sharding field's source id back to its schema
/// name (only bucket / identity carry a column). The public writer defaults
/// omit Lance's internal version marker.
fn rte_spec_from_details(
    details: &MemWalIndexDetails,
    schema: &LanceSchema,
) -> Result<RTEWriteSpec> {
    let spec = details
        .sharding_specs
        .first()
        .ok_or_else(|| Error::Runtime {
            message: "get_rte_spec: MemWAL index has no sharding spec".to_string(),
        })?;
    let field = spec.fields.first().ok_or_else(|| Error::Runtime {
        message: "get_rte_spec: MemWAL index has an empty sharding spec".to_string(),
    })?;

    let base = match field.transform.as_deref() {
        Some(BUCKET_TRANSFORM) => {
            let num_buckets = field
                .parameters
                .get(NUM_BUCKETS_PARAM)
                .and_then(|s| s.parse::<u32>().ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| Error::Runtime {
                    message: "get_rte_spec: RTE bucket spec has a missing or invalid num_buckets parameter".to_string(),
                })?;
            RTEWriteSpec::bucket(sharding_column(field, schema)?, num_buckets)
        }
        Some(IDENTITY_TRANSFORM) => RTEWriteSpec::identity(sharding_column(field, schema)?),
        Some(UNSHARDED_TRANSFORM) => RTEWriteSpec::unsharded(),
        other => {
            return Err(Error::Runtime {
                message: format!(
                    "get_rte_spec: MemWAL index has an unsupported sharding transform {:?}",
                    other
                ),
            });
        }
    };

    let writer_config_defaults = details
        .writer_config_defaults
        .iter()
        .filter(|(key, _)| key.as_str() != WRITER_DEFAULTS_VERSION_KEY)
        .map(|(key, value)| (key.clone(), value.clone()));
    Ok(base
        .with_maintained_indexes(
            (!details.maintain_all_indexes).then(|| details.maintained_indexes.clone()),
        )
        .with_writer_config_defaults(writer_config_defaults))
}

/// Resolve the single routing column name from a sharding field's source id.
///
/// `enable_rte` records the shard column by its Lance field id, so the
/// name is recovered by looking that id up in the current schema.
fn sharding_column(field: &ShardingField, schema: &LanceSchema) -> Result<String> {
    let source_id = *field.source_ids.first().ok_or_else(|| Error::Runtime {
        message: "get_rte_spec: sharding field has no source column".to_string(),
    })?;
    schema
        .field_by_id(source_id)
        .map(|f| f.name.clone())
        .ok_or_else(|| Error::Runtime {
            message: format!(
                "get_rte_spec: sharding source field id {} not found in schema",
                source_id
            ),
        })
}

// =============================================================================
// close_rte_writers
// =============================================================================

/// Drain and close every cached RTE shard writer for the table.
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn close_rte_writers(table: &NativeTable) -> Result<()> {
    table.dataset.shard_writer().drain_and_close().await
}

// =============================================================================
// ShardWriter cache
// =============================================================================

/// An open writer and the shard it writes to.
type CachedShardWriter = (Uuid, Arc<ShardWriterEntry>);

/// Per-table cache holding the single open RTE `ShardWriter`.
///
/// Held by [`DatasetConsistencyWrapper`](crate::table::dataset::DatasetConsistencyWrapper)
/// so the writer lives where the dataset lives — cached for the session and
/// reused across `merge_insert` calls. A dataset writes to one shard at a
/// time; routing a `merge_insert` to a different shard requires closing the
/// current writer first via [`close_rte_writers`]. `ShardWriter::put` takes
/// `&self`, so concurrent puts on the cached writer are safe; `close` consumes
/// the writer, so the entry wraps it in `RwLock<Option<ShardWriter>>`.
#[derive(Default)]
#[allow(clippy::redundant_pub_crate)]
pub(crate) struct ShardWriterCache {
    /// `Some` once a writer has been opened for the session.
    slot: Arc<RwLock<Option<CachedShardWriter>>>,
}

impl std::fmt::Debug for ShardWriterCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardWriterCache").finish_non_exhaustive()
    }
}

/// How long a single-`HEAD` freshness probe on `manifest(v + 1)` may be trusted
/// without falling back to a full `writer.check_fenced()` scan. Matches Lance's
/// `ShardManifestStore` `MAX_POSITION_AGE` (1h), leaving a 23h safety margin
/// before `MIN_PRUNE_AGE` (24h).
const MAX_FRESHNESS_PROBE_AGE: Duration = Duration::from_secs(60 * 60);

/// Outcome of sampling a cached [`ShardWriterEntry`] for an RTE read.
enum EntrySnapshot {
    Live(InMemoryMemTables, Option<Box<ShardManifest>>),
    PeerFenced,
    Closed,
}

/// RAII guard tracking in-flight non-durable memtable writes for Dekker
/// coordination against `peer_fenced` read fallback validation.
struct InFlightWriteGuard<'a>(&'a AtomicUsize);

impl<'a> InFlightWriteGuard<'a> {
    fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(counter)
    }
}

impl Drop for InFlightWriteGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Observe any terminal poison latched on `writer` in O(1) without iterating
/// frozen memtables or scanning pending WAL batches.
///
/// Call 1 acquires and releases `state.read()`, serializing after any active
/// SSTable flush failure publishing under `state.write()`. Call 2's
/// `wal_flusher.check_poisoned()?` is the poison-observation boundary
/// `t_poison_obs`.
async fn observe_terminal_poison(writer: &ShardWriter) -> lance::Result<()> {
    if !writer.config().enable_memtable {
        return Ok(());
    }
    writer.active_memtable_ref().await?;
    writer.active_memtable_ref().await?;
    Ok(())
}

/// Verify that `writer` has no disallowed terminal poison at `t_poison_obs`.
async fn check_terminal_poison(
    writer: &ShardWriter,
    context: &str,
    allow_peer_fenced: bool,
) -> Result<()> {
    match observe_terminal_poison(writer).await {
        Ok(()) => Ok(()),
        Err(e) if allow_peer_fenced && e.fence_reason() == Some(FenceReason::PeerClaimedEpoch) => {
            Ok(())
        }
        Err(e) => Err(Error::Runtime {
            message: format!("{context}: {e}"),
        }),
    }
}

struct ShardWriterEntry {
    /// The `dir_id` of the MemWAL the writer was opened for. Another process
    /// can drop and re-initialize the MemWAL under this one, leaving the cached
    /// writer bound to a directory the index no longer names.
    dir_id: String,
    /// The table's columns, and the version they were read from, when the
    /// writer was opened. A writer keeps writing these columns for its lifetime.
    schema: LanceSchema,
    version: u64,
    /// Object store backing this shard's MemWAL manifest directory (matches
    /// `ShardWriter::open_with_dataset`).
    storage: Arc<Storage>,
    /// Shard manifest directory path (`_mem_wal/{dir_id}/{shard_id}/manifest`).
    manifest_dir: ObjectPath,
    /// Latched to `true` (`SeqCst`) as soon as a peer epoch takeover is
    /// observed. Blocks further write admission; recovery eligibility is
    /// validated separately via [`Self::validate_peer_fallback`].
    peer_fenced: AtomicBool,
    /// Number of admitted non-durable memtable writes currently in flight.
    in_flight_non_durable_writes: AtomicUsize,
    /// Monotonic timestamp at which the writer's manifest version was last
    /// confirmed to be the shard tip (conservative lower bound).
    confirmed_at: StdMutex<Instant>,
    #[cfg(test)]
    force_probe_expired: AtomicBool,
    inner: RwLock<Option<ShardWriter>>,
    /// Coordinates RTE writes against deletes on this shard writer:
    /// - `put` (`merge_insert`) takes a shared read guard so concurrent upserts
    ///   still run in parallel.
    /// - `execute_lsm_delete` takes an exclusive write guard across its
    ///   live-row count and tombstone append so neither another delete nor a
    ///   concurrent `merge_insert` can interleave between them.
    write_lock: RwLock<()>,
}

impl ShardWriterEntry {
    fn new(
        writer: ShardWriter,
        dataset: &Dataset,
        storage: Arc<Storage>,
        manifest_dir: ObjectPath,
        opened_at: Instant,
    ) -> Self {
        Self {
            dir_id: writer.config().dir_id.clone(),
            schema: dataset.schema().clone(),
            version: dataset.version().version,
            storage,
            manifest_dir,
            peer_fenced: AtomicBool::new(false),
            in_flight_non_durable_writes: AtomicUsize::new(0),
            confirmed_at: StdMutex::new(opened_at),
            #[cfg(test)]
            force_probe_expired: AtomicBool::new(false),
            inner: RwLock::new(Some(writer)),
            write_lock: RwLock::new(()),
        }
    }

    fn is_peer_fenced(&self) -> bool {
        self.peer_fenced.load(Ordering::SeqCst)
    }

    fn is_position_fresh(&self, probe_started: Instant) -> bool {
        #[cfg(test)]
        if self.force_probe_expired.load(Ordering::Acquire) {
            return false;
        }
        let confirmed = *self
            .confirmed_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        probe_started.saturating_duration_since(confirmed) <= MAX_FRESHNESS_PROBE_AGE
    }

    fn renew_confirmed_at(&self, probe_started: Instant) {
        let mut confirmed = self
            .confirmed_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if probe_started > *confirmed {
            *confirmed = probe_started;
        }
        #[cfg(test)]
        self.force_probe_expired.store(false, Ordering::Release);
    }

    /// Whether the table's columns changed after this writer was opened.
    ///
    /// Field ids are compared too: a column that was dropped and added again
    /// has a new id, and values written under the old one would read as null.
    /// An older snapshot of the table does not count as a change.
    fn is_outdated(&self, dataset: &Dataset) -> bool {
        fn columns(schema: &LanceSchema) -> impl Iterator<Item = impl PartialEq + '_> {
            schema
                .fields_pre_order()
                .map(|field| (field.id, &field.name, &field.logical_type, field.nullable))
        }
        dataset.version().version > self.version
            && !columns(&self.schema).eq(columns(dataset.schema()))
    }

    async fn reject_fenced_write(&self, writer: &ShardWriter, prefix: &str) -> Error {
        if let Err(err) = check_terminal_poison(writer, prefix, false).await {
            return err;
        }
        match writer.check_fenced().await {
            Err(fence_err) => {
                if let Err(err) = check_terminal_poison(writer, prefix, false).await {
                    return err;
                }
                Error::Runtime {
                    message: format!("{prefix}: {fence_err}"),
                }
            }
            Ok(()) => {
                if let Err(err) = check_terminal_poison(writer, prefix, false).await {
                    return err;
                }
                Error::Runtime {
                    message: format!(
                        "{prefix}: shard {} writer was already fenced by a peer",
                        writer.shard_id()
                    ),
                }
            }
        }
    }

    async fn put(&self, batches: Vec<RecordBatch>) -> Result<()> {
        let _write_guard = self.write_lock.read().await;
        let guard = self.inner.read().await;
        let writer = guard.as_ref().ok_or_else(|| Error::Runtime {
            message: "merge_insert: shard writer was closed before this write".to_string(),
        })?;
        let in_flight = (writer.config().enable_memtable && !writer.config().durable_write)
            .then(|| InFlightWriteGuard::enter(&self.in_flight_non_durable_writes));
        if self.is_peer_fenced() {
            // Preserve the SeqCst increment-then-check Dekker ordering, then release the
            // guard immediately before awaiting storage diagnostics so rejected writes
            // never block concurrent storage-recovery reads.
            drop(in_flight);
            return Err(self
                .reject_fenced_write(writer, "merge_insert: shard writer put failed")
                .await);
        }
        let _in_flight = in_flight;
        writer.put(batches).await.map_err(|e| Error::Runtime {
            message: format!("merge_insert: shard writer put failed: {}", e),
        })?;
        Ok(())
    }

    async fn delete(&self, keys: Vec<RecordBatch>) -> Result<()> {
        let guard = self.inner.read().await;
        let writer = guard.as_ref().ok_or_else(|| Error::Runtime {
            message: "delete: shard writer was closed before this write".to_string(),
        })?;
        let in_flight = (writer.config().enable_memtable && !writer.config().durable_write)
            .then(|| InFlightWriteGuard::enter(&self.in_flight_non_durable_writes));
        if self.is_peer_fenced() {
            drop(in_flight);
            return Err(self
                .reject_fenced_write(writer, "delete: shard writer delete failed")
                .await);
        }
        let _in_flight = in_flight;
        writer.delete(keys).await.map_err(|e| Error::Runtime {
            message: format!("delete: shard writer delete failed: {}", e),
        })?;
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        let writer = { self.inner.write().await.take() };
        if let Some(writer) = writer {
            writer.close().await.map_err(|e| Error::Runtime {
                message: format!("merge_insert: shard writer close failed: {}", e),
            })?;
        }
        Ok(())
    }

    async fn is_closed(&self) -> bool {
        self.inner.read().await.is_none()
    }

    /// See [`ShardWriterCache::holds_rows`].
    async fn holds_rows(&self) -> Result<bool> {
        let wal_only = {
            let guard = self.inner.read().await;
            guard
                .as_ref()
                .is_some_and(|writer| !writer.config().enable_memtable)
        };
        if wal_only {
            return Ok(true);
        }
        Ok(match self.snapshot().await? {
            EntrySnapshot::Live(memtables, _) => {
                memtables.active.row_bytes() > 0
                    || memtables.frozen.iter().any(|frozen| frozen.row_bytes() > 0)
            }
            EntrySnapshot::PeerFenced | EntrySnapshot::Closed => false,
        })
    }

    /// Validate that falling back to read-only storage recovery is safe for an
    /// already-`peer_fenced` writer:
    /// 1. Any non-`PeerClaimedEpoch` terminal failure (notably
    ///    `PersistenceFailure`) takes precedence over peer recovery and
    ///    non-durable write errors.
    /// 2. Under `durable_write = false`, no non-durable write may be in flight
    ///    and every locally buffered batch (across frozen and active memtables,
    ///    both inserts and tombstones) must already be WAL-durable.
    async fn validate_peer_fallback(&self, writer: &ShardWriter) -> Result<()> {
        const CONTEXT: &str = "read: shard writer memtable capture failed";
        check_terminal_poison(writer, CONTEXT, true).await?;
        if writer.config().enable_memtable && !writer.config().durable_write {
            let in_flight = self.in_flight_non_durable_writes.load(Ordering::SeqCst);
            let stats = writer.memtable_stats().await.map_err(|e| Error::Runtime {
                message: format!("read: shard writer stats read failed: {}", e),
            })?;
            // Re-check terminal poison before returning any durability error so
            // a PersistenceFailure published concurrently takes precedence.
            check_terminal_poison(writer, CONTEXT, true).await?;
            if in_flight > 0 {
                return Err(Error::Runtime {
                    message: format!(
                        "read: cached RTE shard writer for shard {} was fenced by a peer \
                         while {} non-durable local write(s) were in flight; retry after \
                         in-flight writes complete or call close_rte_writers",
                        writer.shard_id(),
                        in_flight,
                    ),
                });
            }
            let buffered = stats.global_offset.saturating_add(stats.batch_count);
            if stats.durable_batch_count < buffered {
                return Err(Error::Runtime {
                    message: format!(
                        "read: cached RTE shard writer for shard {} was fenced by a peer \
                         while {} non-durable local batch(es) were not yet WAL-persisted \
                         (durable={}, buffered={}); call close_rte_writers to discard \
                         unpersisted local writes and read from storage",
                        writer.shard_id(),
                        buffered - stats.durable_batch_count,
                        stats.durable_batch_count,
                        buffered,
                    ),
                });
            }
        }
        Ok(())
    }

    /// Verify that no peer writer has claimed a newer epoch for this shard.
    ///
    /// Fast path (1 `HEAD`, 0 manifest `GET`/`LIST`, 0 `wal/` reads): probes
    /// `manifest(v + 1)` via `Storage::stat` while `confirmed_at` is within
    /// `MAX_FRESHNESS_PROBE_AGE` (1h << 24h `MIN_PRUNE_AGE`).
    ///
    /// Slow path (`writer.check_fenced()`): disambiguates `v + 1` existence
    /// (peer takeover vs concurrent own-writer flush), missing manifest, or an
    /// aged `confirmed_at`.
    async fn verify_not_peer_fenced(
        &self,
        writer: &ShardWriter,
        manifest: Option<&ShardManifest>,
    ) -> Result<bool> {
        if let Some(m) = manifest
            && m.writer_epoch > writer.epoch()
        {
            self.peer_fenced.store(true, Ordering::SeqCst);
            self.validate_peer_fallback(writer).await?;
            return Ok(false);
        }

        let probe_started = Instant::now();
        if let Some(m) = manifest
            && let Some(next_version) = m.version.checked_add(1)
            && self.is_position_fresh(probe_started)
        {
            let next_path = self
                .manifest_dir
                .clone()
                .join(manifest_filename(next_version).as_str());
            match self.storage.stat(&next_path).await {
                Err(lance_io::storage::Error::NotFound { .. }) => {
                    self.renew_confirmed_at(probe_started);
                    return Ok(true);
                }
                Ok(_) => {
                    // Version `v + 1` exists: either a peer claimed a newer
                    // epoch or our own writer flushed. Disambiguate below.
                }
                Err(e) => {
                    return Err(Error::Runtime {
                        message: format!(
                            "read: failed to verify RTE shard {} freshness: {}",
                            writer.shard_id(),
                            e
                        ),
                    });
                }
            }
        }

        match writer.check_fenced().await {
            Ok(()) => {
                self.renew_confirmed_at(probe_started);
                Ok(true)
            }
            Err(e) if e.fence_reason() == Some(FenceReason::PeerClaimedEpoch) => {
                self.peer_fenced.store(true, Ordering::SeqCst);
                self.validate_peer_fallback(writer).await?;
                Ok(false)
            }
            Err(e) => Err(Error::Runtime {
                message: format!(
                    "read: failed to verify RTE shard {} epoch: {}",
                    writer.shard_id(),
                    e
                ),
            }),
        }
    }

    /// The writer's memtables (active and frozen but not flushed) and its latest
    /// manifest, verified against peer epoch takeover and terminal poison.
    async fn snapshot(&self) -> Result<EntrySnapshot> {
        let guard = self.inner.read().await;
        let Some(writer) = guard.as_ref() else {
            return Ok(EntrySnapshot::Closed);
        };
        if self.is_peer_fenced() {
            self.validate_peer_fallback(writer).await?;
            return Ok(EntrySnapshot::PeerFenced);
        }
        // Capture memtables before the manifest. If a flush interleaves, dedup
        // tolerates the same rows appearing in both a memtable and a freshly
        // flushed generation, but would drop rows present in neither. Manifest
        // last guarantees any generation flushed mid-capture is still covered.
        let memtables = match writer.in_memory_memtable_refs().await {
            Ok(memtables) => memtables,
            Err(e) if e.fence_reason() == Some(FenceReason::PeerClaimedEpoch) => {
                self.peer_fenced.store(true, Ordering::SeqCst);
                self.validate_peer_fallback(writer).await?;
                return Ok(EntrySnapshot::PeerFenced);
            }
            Err(e) => {
                return Err(Error::Runtime {
                    message: format!("read: shard writer memtable capture failed: {}", e),
                });
            }
        };
        let manifest = writer.manifest().await.map_err(|e| Error::Runtime {
            message: format!("read: shard writer manifest read failed: {}", e),
        })?;

        if !self
            .verify_not_peer_fenced(writer, manifest.as_ref())
            .await?
        {
            return Ok(EntrySnapshot::PeerFenced);
        }

        // Final poison observation on both successful probe paths (`HEAD -> NotFound`
        // and slow-path `check_fenced() -> Ok(())`) before returning `Live`.
        match observe_terminal_poison(writer).await {
            Ok(()) => Ok(EntrySnapshot::Live(memtables, manifest.map(Box::new))),
            Err(e) if e.fence_reason() == Some(FenceReason::PeerClaimedEpoch) => {
                self.peer_fenced.store(true, Ordering::SeqCst);
                self.validate_peer_fallback(writer).await?;
                Ok(EntrySnapshot::PeerFenced)
            }
            Err(e) => Err(Error::Runtime {
                message: format!("read: shard writer memtable capture failed: {}", e),
            }),
        }
    }
}

impl ShardWriterCache {
    /// Whether the cached writer, if it belongs to the MemWAL `dir_id`, may hold
    /// rows in memory. A WAL-only writer cannot be inspected, so it counts.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn holds_rows(&self, dir_id: &str) -> Result<bool> {
        let entry = {
            let guard = self.slot.read().await;
            guard.as_ref().map(|(_, entry)| entry.clone())
        };
        match entry {
            Some(entry) if entry.dir_id == dir_id => entry.holds_rows().await,
            _ => Ok(false),
        }
    }

    /// Return the cached writer, opening one for `shard_id` with `config` if
    /// the slot is empty. Errors if a writer is already open for a *different*
    /// shard — the caller must close it first.
    ///
    /// A cached writer opened for a MemWAL other than `dir_id` is retired and
    /// replaced: the MemWAL it wrote to was dropped by another process, so its
    /// rows are no longer part of the table and its commits would be fenced.
    ///
    /// A cached writer opened before the table's columns changed is closed and
    /// replaced too, because it would keep writing the old columns.
    ///
    /// `handle` is the table handle that owns this cache. A new writer is opened
    /// on its current dataset if that has the same schema and MemWAL as `dataset`.
    async fn writer_for_shard(
        &self,
        handle: &DatasetConsistencyWrapper,
        dataset: &Dataset,
        dir_id: &str,
        shard_id: Uuid,
        config: ShardWriterConfig,
        op: &str,
    ) -> Result<Arc<ShardWriterEntry>> {
        {
            let guard = self.slot.read().await;
            if let Some((cached, entry)) = guard.as_ref()
                && entry.dir_id == dir_id
            {
                check_shard_match(*cached, shard_id, op)?;
                if !entry.is_outdated(dataset) && !entry.is_closed().await {
                    return Ok(entry.clone());
                }
            }
        }
        let mut guard = self.slot.clone().write_owned().await;
        // Re-check: another caller may have opened the writer meanwhile.
        if let Some((cached, entry)) = guard.as_ref()
            && entry.dir_id == dir_id
        {
            check_shard_match(*cached, shard_id, op)?;
            if !entry.is_outdated(dataset) && !entry.is_closed().await {
                return Ok(entry.clone());
            }
            // A caller that times out or is cancelled stops waiting, but the swap
            // has to finish: until a new writer is open, queries can't see rows
            // that only the old one holds. So it runs in a task of its own, which
            // keeps the slot locked.
            let entry = entry.clone();
            let dataset = dataset_to_open(handle, dataset, dir_id).await?;
            let op = op.to_string();
            let swap = tokio::spawn(async move {
                // Close it before opening the next one, which would fence it off
                // from the rows it still holds.
                let closed = entry.close().await;
                // Open the next one even if that failed. It replays the rows that
                // reached the WAL. Until one is open, the closed writer stays in
                // the slot, and reads fail rather than leave out rows.
                let opened = open_shard_writer(&dataset, shard_id, config, &op).await?;
                *guard = Some((shard_id, opened.clone()));
                closed?;
                Ok(opened)
            });
            return swap.await.map_err(|error| Error::Runtime {
                message: format!("replacing the RTE shard writer failed: {error}"),
            })?;
        }
        let dataset = dataset_to_open(handle, dataset, dir_id).await?;
        let retired = guard.take();
        let opened = open_shard_writer(&dataset, shard_id, config, op).await;
        if let Ok(entry) = &opened {
            *guard = Some((shard_id, entry.clone()));
        }
        drop(guard);
        if let Some((retired_shard, retired)) = retired
            && let Err(error) = retired.close().await
        {
            log::warn!(
                "the MemWAL was re-initialized, and the writer this process held for \
                 shard {retired_shard} of the retired MemWAL could not be closed: {error}"
            );
        }
        opened
    }

    /// Install `dataset`'s maintained index set on the cached writer, if one is
    /// open, and wait for the frozen memtable flush to land so indexed reads can
    /// use the new indexes immediately.
    ///
    /// Releases the entry lock before waiting on the flush fence so a
    /// concurrent `close_rte_writers()` can still cancel a retrying flush.
    pub(crate) async fn refresh_maintained_indexes(&self, dataset: &Dataset) {
        let Some(fence) = self.install_maintained_indexes(dataset).await else {
            return;
        };
        if let Err(error) = fence.wait().await {
            log::warn!(
                "the shard writer took the new maintained index set, but the memtable \
                 it froze was not flushed, so an indexed read stays refused until \
                 it is: {error}"
            );
        }
    }

    /// Install `dataset`'s maintained index set on the cached writer without
    /// waiting for the outgoing memtable flush. Used by `drop_index`, where the
    /// frozen memtable still carries every surviving index.
    pub(crate) async fn refresh_maintained_indexes_no_wait(&self, dataset: &Dataset) {
        let _ = self.install_maintained_indexes(dataset).await;
    }

    /// Install `dataset`'s maintained index set while holding the entry's read
    /// lock so a concurrent close waits rather than retiring the writer
    /// mid-freeze. Returns the flush fence after releasing the lock.
    async fn install_maintained_indexes(
        &self,
        dataset: &Dataset,
    ) -> Option<lance::dataset::mem_wal::FreezeFence> {
        let entry = {
            let guard = self.slot.read().await;
            guard.as_ref().map(|(_, entry)| entry.clone())
        };
        let entry = entry?;
        let guard = entry.inner.read().await;
        let writer = guard.as_ref()?;
        // Replacing the configs freezes the active memtable so the next one carries
        // the new indexes. Reported rather than propagated: the index change is
        // already committed durably, and the cached writer may be fenced or
        // poisoned. Any writer opened afterwards reads the committed set.
        match dataset.refresh_mem_wal_index_configs(writer).await {
            Ok(frozen) => frozen,
            Err(error) => {
                log::warn!(
                    "the maintained index set changed but the open shard writer could \
                     not be refreshed, so it keeps the set it opened with: {error}"
                );
                None
            }
        }
    }

    /// Return the shard id of the currently cached open, un-fenced writer for
    /// `dir_id`, or `None` if no writer is cached, the cached writer belongs to
    /// another `dir_id`, the cached entry is already closed, or peer fencing
    /// was already observed.
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn cached_shard_id(&self, dir_id: &str) -> Option<Uuid> {
        let (shard_id, entry) = {
            let guard = self.slot.read().await;
            let (shard_id, entry) = guard.as_ref().filter(|(_, e)| e.dir_id == dir_id)?;
            (*shard_id, entry.clone())
        };
        if entry.is_closed().await || entry.is_peer_fenced() {
            return None;
        }
        Some(shard_id)
    }

    /// Unified multi-shard selection and pre-recovery validation on a single
    /// cached entry observation:
    /// - Returns `Ok(Some(shard_id))` when the open entry has not observed peer
    ///   fencing yet (the caller skips `shard_id` from initial storage recovery
    ///   and relies on [`Self::read_snapshot`] to either serve it live or
    ///   validate fallback eligibility before recovering it).
    /// - When peer fencing was already observed on the entry, validates fallback
    ///   eligibility (poison precedence and non-durable write durability)
    ///   strictly **before** returning `Ok(None)` so the caller may safely
    ///   include `shard_id` in initial storage recovery.
    /// - Returns `Ok(None)` when no open entry is cached for `dir_id` (any
    ///   `check_replaced` error is still surfaced by [`Self::read_snapshot`]).
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn select_live_shard_for_read(&self, dir_id: &str) -> Result<Option<Uuid>> {
        let (shard_id, entry) = {
            let guard = self.slot.read().await;
            let Some((shard_id, entry)) = guard.as_ref().filter(|(_, e)| e.dir_id == dir_id) else {
                return Ok(None);
            };
            (*shard_id, entry.clone())
        };
        let guard = entry.inner.read().await;
        let Some(writer) = guard.as_ref() else {
            return Ok(None);
        };
        if entry.is_peer_fenced() {
            entry.validate_peer_fallback(writer).await?;
            return Ok(None);
        }
        Ok(Some(shard_id))
    }

    /// Post-recovery final poison observation for a peer-fenced cached entry
    /// (zero storage I/O). Ensures any `PersistenceFailure` published during
    /// fallback storage recovery is surfaced before returning recovered rows.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn check_post_recovery_poison(&self, dir_id: &str) -> Result<()> {
        let entry = {
            let guard = self.slot.read().await;
            let Some((_, entry)) = guard.as_ref().filter(|(_, e)| e.dir_id == dir_id) else {
                return Ok(());
            };
            check_replaced(entry, "read").await?;
            entry.clone()
        };
        let guard = entry.inner.read().await;
        let Some(writer) = guard.as_ref() else {
            return Ok(());
        };
        if entry.is_peer_fenced() {
            check_terminal_poison(writer, "read: shard writer memtable capture failed", true)
                .await?;
        }
        Ok(())
    }

    #[cfg(test)]
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn expire_freshness_probe_for_test(&self) {
        let entry = {
            let guard = self.slot.read().await;
            guard.as_ref().map(|(_, entry)| entry.clone())
        };
        if let Some(entry) = entry {
            entry.force_probe_expired.store(true, Ordering::Release);
        }
    }

    #[cfg(test)]
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn force_freeze_active_for_test(&self) {
        let entry = {
            let guard = self.slot.read().await;
            guard.as_ref().map(|(_, entry)| entry.clone())
        };
        if let Some(entry) = entry {
            let guard = entry.inner.read().await;
            if let Some(writer) = guard.as_ref() {
                writer
                    .force_freeze_active()
                    .await
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
            }
        }
    }

    #[cfg(test)]
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn evict_slot_without_closing(&self) -> Option<(Uuid, EvictedShardWriter)> {
        let mut guard = self.slot.write().await;
        guard
            .take()
            .map(|(shard_id, entry)| (shard_id, EvictedShardWriter(entry)))
    }

    /// Snapshot the cached writer's shard for the RTE read path: its shard id,
    /// authoritative in-memory manifest, and active + frozen memtable refs.
    /// Returns `None` when no writer is currently cached (e.g. nothing has been
    /// written this session, or the writer was closed), when the cached writer
    /// belongs to a MemWAL other than `dir_id`, or when a peer has fenced the
    /// cached writer and fallback to read-only storage recovery is validated.
    /// Errors if replacing an outdated writer failed, if a non-peer terminal
    /// poison (`PersistenceFailure`) was latched, or if non-durable local writes
    /// are not yet WAL-persisted.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn read_snapshot(
        &self,
        dir_id: &str,
    ) -> Result<Option<(Uuid, Option<ShardManifest>, Option<InMemoryMemTables>)>> {
        loop {
            let (shard_id, entry) = {
                let guard = self.slot.read().await;
                // A writer for a retired MemWAL holds no rows of the current one.
                let Some((shard_id, entry)) = guard.as_ref().filter(|(_, e)| e.dir_id == dir_id)
                else {
                    return Ok(None);
                };
                check_replaced(entry, "read").await?;
                (*shard_id, entry.clone())
            };
            match entry.snapshot().await? {
                EntrySnapshot::Live(memtables, manifest) => {
                    return Ok(Some((shard_id, manifest.map(|m| *m), Some(memtables))));
                }
                EntrySnapshot::PeerFenced => return Ok(None),
                EntrySnapshot::Closed => {
                    // It was closed in the meantime. If it is being replaced, the slot is
                    // locked until that is done, so look again.
                }
            }
        }
    }

    /// Close the cached writer, if any, and clear the slot.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) async fn drain_and_close(&self) -> Result<()> {
        let cached = {
            let mut guard = self.slot.write().await;
            if let Some((_, entry)) = guard.as_ref() {
                check_replaced(entry, "close").await?;
            }
            guard.take()
        };
        if let Some((_, entry)) = cached {
            entry.close().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub struct EvictedShardWriter(Arc<ShardWriterEntry>);

#[cfg(test)]
impl EvictedShardWriter {
    pub(crate) async fn close(self) -> Result<()> {
        self.0.close().await
    }
}

/// The dataset to open a writer on for a write that was planned on `dataset`.
///
/// Reading the input can take long, and `drop_index` finds no writer to refresh
/// before the first write opens one. So use the handle's current dataset, unless
/// its schema or its MemWAL are no longer the ones the write was planned for.
/// Field metadata counts too: the writer refuses rows whose nested fields differ
/// from its schema in metadata only. Dictionary values do not: the handle that
/// created a table keeps them in memory, and a manifest read from disk has none.
///
/// Call this with the cache slot locked. `drop_index` updates the handle before
/// it looks in the slot, so it either is seen here or finds the new writer.
async fn dataset_to_open(
    handle: &DatasetConsistencyWrapper,
    dataset: &Dataset,
    dir_id: &str,
) -> Result<Arc<Dataset>> {
    let current = handle.cached()?;
    let same_schema = SchemaCompareOptions {
        compare_metadata: true,
        compare_field_ids: true,
        ..Default::default()
    };
    if current.version().version > dataset.version().version
        && current.manifest().branch == dataset.manifest().branch
        && current
            .schema()
            .compare_with_options(dataset.schema(), &same_schema)
        && let Some(details) = current.mem_wal_index_details().await?
        && details.dir_id == dir_id
    {
        return Ok(current);
    }
    Ok(Arc::new(dataset.clone()))
}

async fn open_shard_writer(
    dataset: &Dataset,
    shard_id: Uuid,
    config: ShardWriterConfig,
    op: &str,
) -> Result<Arc<ShardWriterEntry>> {
    let opened_at = Instant::now();
    let storage = dataset.storage(None).await?;
    let writer = dataset
        .mem_wal_writer_builder(shard_id)
        .with_shard_spec_id(config.shard_spec_id)
        .with_mem_index_registry(config.mem_index_registry.clone())
        .with_options(config.into())
        .open()
        .await
        .map_err(|e| Error::Runtime {
            message: format!("{op}: failed to open RTE shard writer for shard {shard_id}: {e}"),
        })?;
    let manifest_dir = shard_manifest_path(
        &dataset.branch_location().path,
        &writer.config().dir_id,
        &writer.shard_id(),
    );
    Ok(Arc::new(ShardWriterEntry::new(
        writer,
        dataset,
        storage,
        manifest_dir,
        opened_at,
    )))
}

/// Error if a cached writer is closed.
///
/// While a writer is replaced, the slot is locked. So a closed one in the slot
/// means that no new writer could be opened, and rows may be only in the WAL.
async fn check_replaced(entry: &ShardWriterEntry, op: &str) -> Result<()> {
    if entry.is_closed().await {
        return Err(Error::Runtime {
            message: format!(
                "{op}: the RTE shard writer could not be reopened after a schema change, so \
                 some rows may be only in the WAL; the next merge_insert or delete tries again"
            ),
        });
    }
    Ok(())
}

/// Error if a cached writer is open for a shard other than the one needed.
fn check_shard_match(cached: Uuid, wanted: Uuid, op: &str) -> Result<()> {
    if cached == wanted {
        return Ok(());
    }
    Err(Error::InvalidInput {
        message: format!(
            "{op}: a shard writer is already open for shard {cached} but this input routes to shard {wanted}; call close_rte_writers before writing to a different shard"
        ),
    })
}

// =============================================================================
// merge_insert LSM dispatch
// =============================================================================

/// How the installed sharding spec routes rows to shards.
#[derive(Debug, Clone)]
enum LsmMode {
    /// Hash-bucket the routing column into `num_buckets` shards.
    Bucket { spec: ShardingSpec },
    /// Shard by the raw value of the routing column.
    Identity { spec: ShardingSpec },
    /// Route every row to a single shard.
    Unsharded,
}

/// Resolved plan for routing a `merge_insert` through the RTE write path.
#[derive(Debug)]
#[allow(clippy::redundant_pub_crate)]
pub(crate) struct LsmPlan {
    mode: LsmMode,
    /// The `dir_id` of the MemWAL the write targets.
    dir_id: String,
    writer_config_defaults: HashMap<String, String>,
}

/// Outcome of [`lsm_dispatch_decision`].
#[allow(clippy::redundant_pub_crate)]
pub(crate) enum LsmDispatch {
    /// No RTE write spec applies; use the standard `merge_insert` path.
    Standard,
    /// Route the `merge_insert` through the RTE shard writer.
    Lsm(LsmPlan),
}

/// Decide whether a `merge_insert` should be routed through the RTE write
/// path, validating the builder against the installed spec.
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn lsm_dispatch_decision(
    dataset: &Dataset,
    params: &MergeInsertBuilder,
) -> Result<LsmDispatch> {
    // Explicit opt-out: use the standard path regardless of any installed spec.
    if params.use_rte == Some(false) {
        return Ok(LsmDispatch::Standard);
    }

    let Some(details) = dataset.mem_wal_index_details().await? else {
        // No write spec installed. `use_rte(true)` demanded RTE routing, so
        // that is an error; otherwise fall back to the standard path.
        if params.use_rte == Some(true) {
            return Err(Error::InvalidInput {
                message: "use_rte(true) was set but the table has no RTE write spec; \
                    install one with enable_rte or leave use_rte unset"
                    .to_string(),
            });
        }
        return Ok(LsmDispatch::Standard);
    };

    let pk_cols: Vec<String> = dataset
        .schema()
        .unenforced_primary_key()
        .iter()
        .map(|f| f.name.clone())
        .collect();
    if pk_cols.is_empty() {
        return Err(Error::Runtime {
            message: "merge_insert: table has a MemWAL index but no unenforced primary key"
                .to_string(),
        });
    }
    if !params.on.is_empty() && params.on != pk_cols {
        return Err(Error::InvalidInput {
            message: format!(
                "merge_insert: `on` columns {:?} must match the table's unenforced primary key {:?} when an RTE write spec is set; pass an empty `on` to default to the primary key",
                params.on, pk_cols
            ),
        });
    }

    if !is_upsert_only(params) {
        return Err(Error::InvalidInput {
            message: "merge_insert: when an RTE write spec is set, only the upsert form (when_matched_update_all without a filter + when_not_matched_insert_all, no by-source delete) is supported; call use_rte(false) to use the standard merge_insert path".to_string(),
        });
    }

    let mode = resolve_lsm_mode(&details)?;
    Ok(LsmDispatch::Lsm(LsmPlan {
        mode,
        dir_id: details.dir_id,
        writer_config_defaults: details.writer_config_defaults,
    }))
}

/// Returns true if the builder requests the upsert-only shape the LSM write
/// path can honor.
fn is_upsert_only(params: &MergeInsertBuilder) -> bool {
    params.when_matched_update_all
        && params.when_matched_update_all_filt.is_none()
        && params.when_not_matched_insert_all
        && !params.when_not_matched_by_source_delete
        && params.when_not_matched_by_source_delete_filt.is_none()
}

/// Read the sharding mode from the MemWAL index details.
fn resolve_lsm_mode(details: &MemWalIndexDetails) -> Result<LsmMode> {
    let spec = details
        .sharding_specs
        .first()
        .cloned()
        .ok_or_else(|| Error::Runtime {
            message: "merge_insert: MemWAL index has no sharding spec".to_string(),
        })?;
    let field = spec.fields.first().ok_or_else(|| Error::Runtime {
        message: "merge_insert: MemWAL index has an empty sharding spec".to_string(),
    })?;
    match field.transform.as_deref() {
        Some(BUCKET_TRANSFORM) => {
            field
                .parameters
                .get(NUM_BUCKETS_PARAM)
                .and_then(|s| s.parse::<u32>().ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| Error::Runtime {
                    message: "merge_insert: RTE bucket spec has a missing or invalid num_buckets parameter".to_string(),
                })?;
            Ok(LsmMode::Bucket { spec })
        }
        Some(IDENTITY_TRANSFORM) => Ok(LsmMode::Identity { spec }),
        Some(UNSHARDED_TRANSFORM) => Ok(LsmMode::Unsharded),
        other => Err(Error::Runtime {
            message: format!(
                "merge_insert: MemWAL index has an unsupported sharding transform {:?}",
                other
            ),
        }),
    }
}

// =============================================================================
// LSM merge_insert execution
// =============================================================================

/// Execute a `merge_insert` through the RTE shard writer cache.
///
/// The entire input is collected, schema-aligned, and shard-validated before
/// anything is written, then issued as a single atomic `ShardWriter::put` — so
/// a validation failure (e.g. input spanning shards) never leaves a partial
/// write behind. When `validate_single_shard` is set, every row is checked to
/// route to one shard; when disabled, only the first row of the whole input is.
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn execute_lsm_merge_insert(
    table: &NativeTable,
    dataset: &Dataset,
    plan: LsmPlan,
    validate_single_shard: bool,
    mut new_data: SendableRecordBatchStream,
) -> Result<MergeResult> {
    let target_schema: SchemaRef = Arc::new(ArrowSchema::from(dataset.schema()));
    let stream_schema = new_data.schema();
    let encode_json = stream_schema
        .fields()
        .iter()
        .any(|field| has_arrow_json_fields(field));
    // Validate the source schema upfront (after converting Arrow JSON fields to
    // their physical JSONB storage type) so empty inputs with missing, unknown,
    // duplicate, or mistyped columns are rejected too.
    let empty_batch = RecordBatch::new_empty(stream_schema);
    let empty_batch = if encode_json {
        convert_json_columns(&empty_batch).map_err(|source| Error::Arrow { source })?
    } else {
        empty_batch
    };
    align_batch_schema(empty_batch, &target_schema)?;

    // Build shard writer config upfront so pre-allocation NULL synthesis
    // budgeting uses the exact `max_memtable_size` before any batch allocates
    // synthesized Function NULL arrays.
    let mut config = shard_writer_config_from_defaults(&plan.writer_config_defaults);
    config.mem_index_registry = table.mem_index_registry();

    // Collect, align and shard-validate the whole input before writing
    // anything. `ShardWriter::put` is atomic over the batch vector, so any
    // failure raised here leaves the RTE untouched.
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut total_rows: u64 = 0;
    let mut cumulative_aligned_bytes: usize = 0;
    let mut cumulative_synth_bytes: usize = 0;

    while let Some(batch) = new_data.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        // The shard writer expects physical storage types, including JSONB.
        let batch = if encode_json {
            convert_json_columns(&batch).map_err(|source| Error::Arrow { source })?
        } else {
            batch
        };
        validate_batch_present_columns_for_lsm(&batch, &target_schema)?;
        let batch_synth_bytes = estimate_omitted_function_null_bytes(&batch, &target_schema);
        cumulative_synth_bytes = cumulative_synth_bytes.saturating_add(batch_synth_bytes);
        cumulative_aligned_bytes = cumulative_aligned_bytes
            .saturating_add(batch.get_array_memory_size())
            .saturating_add(batch_synth_bytes);
        if batch_synth_bytes > 0 && cumulative_aligned_bytes > config.max_memtable_size {
            return Err(Error::InvalidInput {
                message: format!(
                    "merge_insert: aligned RTE write would allocate ~{cumulative_aligned_bytes} bytes \
                     (including ~{cumulative_synth_bytes} bytes of synthesized Function NULL columns), \
                     exceeding max_memtable_size ({} bytes); split the write into smaller batches",
                    config.max_memtable_size
                ),
            });
        }
        let batch = align_batch_schema(batch, &target_schema)?;
        total_rows += batch.num_rows() as u64;
        batches.push(batch);
    }

    // Empty input (or only empty batches): nothing to write.
    let Some(shard_id) = resolve_input_shard(
        &plan.mode,
        dataset.schema(),
        &batches,
        validate_single_shard,
    )?
    else {
        return Ok(lsm_merge_result(0));
    };

    let writer = table
        .dataset
        .shard_writer()
        .writer_for_shard(
            &table.dataset,
            dataset,
            &plan.dir_id,
            shard_id,
            config,
            "merge_insert",
        )
        .await?;
    writer.put(batches).await?;

    Ok(lsm_merge_result(total_rows))
}

// =============================================================================
// LSM delete execution
// =============================================================================

/// Execute a primary-key delete through the RTE shard writer cache.
///
/// Validates sharding and shard routing up front, opens (or reuses) the shard
/// writer so any durable WAL entries are replayed into memory, counts how many
/// of the targeted primary keys are currently live across base ∪ SSTables ∪
/// in-memory memtables, and appends tombstones via `ShardWriter::delete`.
#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn execute_lsm_delete(
    table: &NativeTable,
    dataset: &Dataset,
    details: MemWalIndexDetails,
    pk_columns: &[String],
    key_batch: RecordBatch,
    pk_filter: datafusion_expr::Expr,
) -> Result<DeleteResult> {
    let mode = resolve_lsm_mode(&details)?;
    match &mode {
        LsmMode::Unsharded => {}
        LsmMode::Bucket { spec } | LsmMode::Identity { spec } => {
            if let Some(field) = spec.fields.first() {
                let col_name = sharding_column(field, dataset.schema())?;
                if !pk_columns.iter().any(|pk| pk == &col_name) {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "delete: RTE sharding column '{col_name}' is not part of the primary key {pk_columns:?}; cannot route by-key delete without the sharding column"
                        ),
                    });
                }
            }
        }
    }

    let shard_id = resolve_batch_shard(&mode, dataset.schema(), &key_batch, true, "delete")?;

    let mut config = shard_writer_config_from_defaults(&details.writer_config_defaults);
    config.mem_index_registry = table.mem_index_registry();
    let writer = table
        .dataset
        .shard_writer()
        .writer_for_shard(
            &table.dataset,
            dataset,
            &details.dir_id,
            shard_id,
            config,
            "delete",
        )
        .await?;

    let _write_guard = writer.write_lock.write().await;
    let num_deleted_rows = crate::table::query::lsm::count_lsm_rows(
        table,
        dataset,
        &details,
        Some(crate::query::QueryFilter::Datafusion(pk_filter)),
    )
    .await?;

    writer.delete(vec![key_batch]).await?;

    Ok(DeleteResult {
        num_deleted_rows,
        version: 0,
    })
}

/// Resolve the target shard for a collected input.
fn resolve_input_shard(
    mode: &LsmMode,
    schema: &LanceSchema,
    batches: &[RecordBatch],
    validate_single_shard: bool,
) -> Result<Option<Uuid>> {
    let mut shard_id: Option<Uuid> = None;
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        if !validate_single_shard && shard_id.is_some() {
            continue;
        }
        let batch_shard =
            resolve_batch_shard(mode, schema, batch, validate_single_shard, "merge_insert")?;
        match shard_id {
            Some(seen) if seen != batch_shard => {
                return Err(Error::InvalidInput {
                    message: "merge_insert: input batches route to multiple shards; each merge_insert call must target a single shard".to_string(),
                });
            }
            _ => shard_id = Some(batch_shard),
        }
    }
    Ok(shard_id)
}

/// Compute the target shard id for a non-empty batch. When
/// `validate_single_shard` is set, every row is checked to route to the same
/// shard; otherwise only the first row is inspected.
fn resolve_batch_shard(
    mode: &LsmMode,
    schema: &LanceSchema,
    batch: &RecordBatch,
    validate_single_shard: bool,
    op: &str,
) -> Result<Uuid> {
    let routing_batch = if validate_single_shard {
        batch.clone()
    } else {
        batch.slice(0, 1)
    };
    match mode {
        LsmMode::Unsharded => Ok(unsharded_shard_id()),
        LsmMode::Bucket { spec } => {
            let values = evaluate_lsm_shard_values(&routing_batch, spec, schema)?;
            let buckets = values
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| Error::Runtime {
                    message: format!(
                        "{op}: RTE bucket evaluator returned {:?}; expected Int32",
                        values.data_type()
                    ),
                })?;
            let first = buckets.value(0);
            if validate_single_shard {
                for row in 1..routing_batch.num_rows() {
                    let bucket = buckets.value(row);
                    if bucket != first {
                        let hint = if op == "merge_insert" {
                            " (pre-shard the input, or set validate_single_shard(false) to route by the first row only)"
                        } else {
                            ""
                        };
                        return Err(Error::InvalidInput {
                            message: format!(
                                "{op}: input row 0 hashes to bucket {first} but row {row} hashes to bucket {bucket}; each {op} call must target a single bucket{hint}"
                            ),
                        });
                    }
                }
            }
            Ok(bucket_shard_id(u32::try_from(first).map_err(|_| {
                Error::Runtime {
                    message: format!("{op}: RTE bucket evaluator returned negative bucket {first}"),
                }
            })?))
        }
        LsmMode::Identity { spec } => {
            let values = evaluate_lsm_shard_values(&routing_batch, spec, schema)?;
            let first = encode_scalar(values.as_ref(), 0)?;
            if validate_single_shard {
                for row in 1..routing_batch.num_rows() {
                    if encode_scalar(values.as_ref(), row)? != first {
                        let hint = if op == "merge_insert" {
                            " (pre-shard the input, or set validate_single_shard(false) to route by the first row only)"
                        } else {
                            ""
                        };
                        return Err(Error::InvalidInput {
                            message: format!(
                                "{op}: input rows have differing values for identity-sharding column; each {op} call must target a single shard{hint}"
                            ),
                        });
                    }
                }
            }
            Ok(identity_shard_id(&first))
        }
    }
}

fn evaluate_lsm_shard_values(
    batch: &RecordBatch,
    spec: &ShardingSpec,
    schema: &LanceSchema,
) -> Result<ArrayRef> {
    let values = evaluate_sharding_spec(batch, spec, schema)?;
    if values.num_columns() != 1 {
        return Err(Error::Runtime {
            message: format!(
                "merge_insert: RTE sharding spec evaluated to {} fields; expected exactly one",
                values.num_columns()
            ),
        });
    }
    Ok(values.column(0).clone())
}

/// Encode one cell of an identity-sharding column to comparable bytes.
fn encode_scalar(array: &dyn Array, row: usize) -> Result<Vec<u8>> {
    if array.is_null(row) {
        return Err(Error::InvalidInput {
            message: "merge_insert: identity sharding does not support null routing values"
                .to_string(),
        });
    }
    Ok(match array.data_type() {
        DataType::Int8 => array
            .as_primitive::<Int8Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::Int16 => array
            .as_primitive::<Int16Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::Int32 => array
            .as_primitive::<Int32Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::Int64 => array
            .as_primitive::<Int64Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::UInt8 => array
            .as_primitive::<UInt8Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::UInt16 => array
            .as_primitive::<UInt16Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::UInt32 => array
            .as_primitive::<UInt32Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::UInt64 => array
            .as_primitive::<UInt64Type>()
            .value(row)
            .to_le_bytes()
            .to_vec(),
        DataType::Utf8 => array.as_string::<i32>().value(row).as_bytes().to_vec(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).as_bytes().to_vec(),
        DataType::Boolean => vec![u8::from(array.as_boolean().value(row))],
        other => {
            return Err(Error::InvalidInput {
                message: format!(
                    "merge_insert: identity sharding does not support column dtype {:?}",
                    other
                ),
            });
        }
    })
}

/// Deterministic shard id for a bucket index.
pub fn bucket_shard_id(bucket: u32) -> Uuid {
    Uuid::new_v5(&SHARD_NAMESPACE, format!("bucket-{}", bucket).as_bytes())
}

/// Deterministic shard id for an identity value.
fn identity_shard_id(value: &[u8]) -> Uuid {
    let mut name = b"identity-".to_vec();
    name.extend_from_slice(value);
    Uuid::new_v5(&SHARD_NAMESPACE, &name)
}

/// Deterministic shard id for the single unsharded shard.
fn unsharded_shard_id() -> Uuid {
    Uuid::new_v5(&SHARD_NAMESPACE, b"unsharded")
}

/// Default HNSW build parameters for a MemWAL in-memory vector index,
/// matching Lance's `mem_wal_hnsw_default` (`m = 16`, `ef_construction = 100`).
fn default_mem_wal_hnsw_params() -> HnswBuildParams {
    HnswBuildParams::default()
        .num_edges(16)
        .ef_construction(100)
}

/// Build a [`ShardWriterConfig`] from the persisted `writer_config_defaults`.
///
/// Unknown or unparsable keys are ignored; absent keys keep the
/// [`ShardWriterConfig`] default. The shard id is set by `mem_wal_writer_builder`.
pub fn shard_writer_config_from_defaults(defaults: &HashMap<String, String>) -> ShardWriterConfig {
    let mut config = ShardWriterConfig::default().with_shard_spec_id(SHARDING_SPEC_ID);
    let bool_of = |key: &str| defaults.get(key).and_then(|s| s.parse::<bool>().ok());
    let usize_of = |key: &str| defaults.get(key).and_then(|s| s.parse::<usize>().ok());
    let millis_of = |key: &str| {
        defaults
            .get(key)
            .and_then(|s| s.parse::<u64>().ok())
            .map(Duration::from_millis)
    };

    if let Some(v) = bool_of("durable_write") {
        config = config.with_durable_write(v);
    }
    if let Some(v) = usize_of("max_wal_buffer_size") {
        config = config.with_max_wal_buffer_size(v);
    }
    if let Some(v) = usize_of("max_wal_persist_retries") {
        config = config.with_max_wal_persist_retries(v);
    }
    if let Some(v) = millis_of("wal_persist_retry_base_delay_ms") {
        config = config.with_wal_persist_retry_base_delay(v);
    }
    if let Some(v) = usize_of("max_memtable_size") {
        config = config.with_max_memtable_size(v);
    }
    if let Some(v) = usize_of("max_memtable_rows") {
        config = config.with_max_memtable_rows(v);
    }
    if let Some(v) = usize_of("max_memtable_batches") {
        config = config.with_max_memtable_batches(v);
    }
    if let Some(v) = usize_of("manifest_scan_batch_size") {
        config = config.with_manifest_scan_batch_size(v);
    }
    if let Some(v) = usize_of("max_unflushed_memtable_bytes") {
        config = config.with_max_unflushed_memtable_bytes(v);
    }
    if let Some(v) = millis_of("backpressure_log_interval_ms") {
        config = config.with_backpressure_log_interval(v);
    }
    if let Some(v) = bool_of("enable_memtable") {
        config = config.with_enable_memtable(v);
    }
    if let Some(v) = millis_of("max_wal_flush_interval_ms") {
        config = config.with_max_wal_flush_interval(v);
    }
    if let Some(v) = millis_of("stats_log_interval_ms") {
        config = config.with_stats_log_interval(Some(v));
    }

    // Per-index HNSW overrides are persisted under `hnsw.<index>.<field>`.
    // Use `rsplit_once('.')` so index names containing dots remain intact, and
    // only create an entry when at least one known field parses cleanly.
    let mut hnsw_params: HashMap<&str, HnswBuildParams> = HashMap::new();
    for (key, value) in defaults {
        let Some(rest) = key.strip_prefix("hnsw.") else {
            continue;
        };
        let Some((index_name, field)) = rest.rsplit_once('.') else {
            continue;
        };
        if index_name.is_empty() {
            continue;
        }
        match field {
            "num_edges" => {
                if let Ok(v) = value.parse::<usize>() {
                    hnsw_params
                        .entry(index_name)
                        .or_insert_with(default_mem_wal_hnsw_params)
                        .m = v;
                }
            }
            "ef_construction" => {
                if let Ok(v) = value.parse::<usize>() {
                    hnsw_params
                        .entry(index_name)
                        .or_insert_with(default_mem_wal_hnsw_params)
                        .ef_construction = v;
                }
            }
            "max_level" => {
                if let Ok(v) = value.parse::<u16>() {
                    hnsw_params
                        .entry(index_name)
                        .or_insert_with(default_mem_wal_hnsw_params)
                        .max_level = v;
                }
            }
            _ => {}
        }
    }
    for (index_name, params) in hnsw_params {
        config = config.with_hnsw_params(index_name, params);
    }

    config
}

/// Re-attach the dataset's Arrow schema (including field metadata) to a
/// user-supplied input batch. The RTE `ShardWriter` checks batch schemas
/// against the dataset schema by exact equality, so input readers built
/// without the primary-key metadata must be rewrapped before being put.
///
/// Columns are matched by name; column order in the input is irrelevant.
/// Unknown and duplicate source fields are rejected rather than silently
/// dropped.
/// Arrow buffers are 64-byte aligned; non-empty buffers reserve at least one
/// 64-byte slab.
const ARROW_BUFFER_ALIGNMENT: usize = 64;

/// Conservative per-array overhead covering the `Array` wrapper, `ArrayData`,
/// `Vec<Buffer>` / `Vec<ArrayData>` headers, and `NullBuffer` struct so small
/// batches with many omitted Function outputs cannot undercount retained Arrow
/// memory relative to `Array::get_array_memory_size()`.
const ARROW_ARRAY_OVERHEAD_BYTES: usize = 320;

fn aligned_arrow_buffer(bytes: usize) -> usize {
    if bytes == 0 {
        0
    } else {
        bytes.next_multiple_of(ARROW_BUFFER_ALIGNMENT)
    }
}

/// Conservative pre-allocation byte footprint of `arrow_array::new_null_array(dt, rows)`,
/// including Arrow 64-byte buffer alignment and recursive per-array object overhead.
fn estimate_null_array_bytes(dt: &DataType, rows: usize) -> usize {
    if rows == 0 {
        return 0;
    }
    estimate_null_array_bytes_recursive(dt, rows)
}

fn estimate_null_array_bytes_recursive(dt: &DataType, rows: usize) -> usize {
    let bitmap = aligned_arrow_buffer(rows.div_ceil(8));
    let buf_bytes = match dt {
        DataType::Null => 0,
        DataType::Boolean => bitmap.saturating_mul(2),
        DataType::Int8 | DataType::UInt8 => aligned_arrow_buffer(rows).saturating_add(bitmap),
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => {
            aligned_arrow_buffer(rows.saturating_mul(2)).saturating_add(bitmap)
        }
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Interval(arrow_schema::IntervalUnit::YearMonth)
        | DataType::Decimal32(_, _) => {
            aligned_arrow_buffer(rows.saturating_mul(4)).saturating_add(bitmap)
        }
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(arrow_schema::IntervalUnit::DayTime)
        | DataType::Decimal64(_, _) => {
            aligned_arrow_buffer(rows.saturating_mul(8)).saturating_add(bitmap)
        }
        DataType::Decimal128(_, _)
        | DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano) => {
            aligned_arrow_buffer(rows.saturating_mul(16)).saturating_add(bitmap)
        }
        DataType::Decimal256(_, _) => {
            aligned_arrow_buffer(rows.saturating_mul(32)).saturating_add(bitmap)
        }
        DataType::FixedSizeBinary(w) => {
            aligned_arrow_buffer(rows.saturating_mul((*w).max(0) as usize)).saturating_add(bitmap)
        }
        DataType::Utf8 | DataType::Binary => {
            aligned_arrow_buffer(rows.saturating_add(1).saturating_mul(4)).saturating_add(bitmap)
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            aligned_arrow_buffer(rows.saturating_add(1).saturating_mul(8)).saturating_add(bitmap)
        }
        DataType::Utf8View | DataType::BinaryView => {
            aligned_arrow_buffer(rows.saturating_mul(16)).saturating_add(bitmap)
        }
        DataType::List(child) | DataType::Map(child, _) => {
            aligned_arrow_buffer(rows.saturating_add(1).saturating_mul(4))
                .saturating_add(bitmap)
                .saturating_add(estimate_null_array_bytes_recursive(child.data_type(), 0))
        }
        DataType::LargeList(child) => {
            aligned_arrow_buffer(rows.saturating_add(1).saturating_mul(8))
                .saturating_add(bitmap)
                .saturating_add(estimate_null_array_bytes_recursive(child.data_type(), 0))
        }
        DataType::ListView(child) => aligned_arrow_buffer(rows.saturating_mul(4))
            .saturating_mul(2)
            .saturating_add(bitmap)
            .saturating_add(estimate_null_array_bytes_recursive(child.data_type(), 0)),
        DataType::LargeListView(child) => aligned_arrow_buffer(rows.saturating_mul(8))
            .saturating_mul(2)
            .saturating_add(bitmap)
            .saturating_add(estimate_null_array_bytes_recursive(child.data_type(), 0)),
        DataType::FixedSizeList(child, len) => {
            let child_rows = rows.saturating_mul((*len).max(0) as usize);
            bitmap.saturating_add(estimate_null_array_bytes_recursive(
                child.data_type(),
                child_rows,
            ))
        }
        DataType::Struct(fields) => {
            let mut sum = bitmap;
            for f in fields {
                sum = sum.saturating_add(estimate_null_array_bytes_recursive(f.data_type(), rows));
            }
            sum
        }
        DataType::Dictionary(k, v) => estimate_null_array_bytes_recursive(k, rows)
            .saturating_add(estimate_null_array_bytes_recursive(v, 0)),
        DataType::RunEndEncoded(r, v) => {
            let ree_rows = usize::from(rows > 0);
            estimate_null_array_bytes_recursive(r.data_type(), ree_rows)
                .saturating_add(estimate_null_array_bytes_recursive(v.data_type(), ree_rows))
        }
        DataType::Union(fields, mode) => {
            let offsets = match mode {
                arrow_schema::UnionMode::Dense => aligned_arrow_buffer(rows.saturating_mul(4)),
                arrow_schema::UnionMode::Sparse => 0,
            };
            let mut sum = aligned_arrow_buffer(rows).saturating_add(offsets);
            let child_rows = match mode {
                arrow_schema::UnionMode::Dense => usize::from(rows > 0),
                arrow_schema::UnionMode::Sparse => rows,
            };
            for (_, f) in fields.iter() {
                sum = sum.saturating_add(estimate_null_array_bytes_recursive(
                    f.data_type(),
                    child_rows,
                ));
            }
            sum
        }
    };
    ARROW_ARRAY_OVERHEAD_BYTES.saturating_add(buf_bytes)
}

/// Zero-copy validation of caller-supplied columns before pricing or allocating
/// synthesized Function NULL arrays.
fn validate_batch_present_columns_for_lsm(batch: &RecordBatch, target: &SchemaRef) -> Result<()> {
    use crate::table::computed_columns::{ComputedColumnKind, computed_column_from_field};

    crate::table::merge::validate_merge_source_fields(
        batch.schema().fields(),
        target.fields(),
        "",
    )?;
    for field in target.fields() {
        let computed = computed_column_from_field(field);
        match batch.column_by_name(field.name()) {
            Some(column) => {
                if computed.is_some() {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "merge_insert: computed column '{}' cannot be written directly; omit it so the server computes it on refresh",
                            field.name()
                        ),
                    });
                }
                if column.data_type() != field.data_type() {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "merge_insert: input column '{}' has dtype {:?}, expected {:?}",
                            field.name(),
                            column.data_type(),
                            field.data_type()
                        ),
                    });
                }
            }
            None => match computed.map(|c| c.kind) {
                Some(ComputedColumnKind::Function { .. }) => {
                    if !field.is_nullable() {
                        return Err(Error::InvalidInput {
                            message: format!(
                                "merge_insert: Function column '{}' must be nullable for RTE writes",
                                field.name()
                            ),
                        });
                    }
                }
                _ => {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "merge_insert: input is missing column '{}' required by the table schema",
                            field.name()
                        ),
                    });
                }
            },
        }
    }
    Ok(())
}

/// Pre-allocation byte estimate for all omitted nullable Function columns in `batch`.
fn estimate_omitted_function_null_bytes(batch: &RecordBatch, target: &SchemaRef) -> usize {
    use crate::table::computed_columns::{ComputedColumnKind, computed_column_from_field};

    let rows = batch.num_rows();
    if rows == 0 {
        return 0;
    }
    let mut total = 0usize;
    for field in target.fields() {
        if batch.column_by_name(field.name()).is_none()
            && matches!(
                computed_column_from_field(field).map(|c| c.kind),
                Some(ComputedColumnKind::Function { .. })
            )
        {
            total = total.saturating_add(estimate_null_array_bytes(field.data_type(), rows));
        }
    }
    total
}

fn align_batch_schema(batch: RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    use crate::table::computed_columns::{ComputedColumnKind, computed_column_from_field};

    // Always reject caller-supplied computed/Function columns even if the
    // caller's schema matches `target` identically.
    let target_has_computed = target
        .fields()
        .iter()
        .any(|field| computed_column_from_field(field).is_some());
    if !target_has_computed && batch.schema() == *target {
        return Ok(batch);
    }
    validate_batch_present_columns_for_lsm(&batch, target)?;
    let mut columns = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        let column = match batch.column_by_name(field.name()) {
            Some(column) => column.clone(),
            None => {
                debug_assert!(matches!(
                    computed_column_from_field(field).map(|c| c.kind),
                    Some(ComputedColumnKind::Function { .. })
                ));
                arrow_array::new_null_array(field.data_type(), batch.num_rows())
            }
        };
        columns.push(column);
    }
    RecordBatch::try_new(target.clone(), columns).map_err(|e| Error::Arrow { source: e })
}

/// Build the [`MergeResult`] for an LSM-path `merge_insert`.
///
/// The insert/update breakdown is not known until LSM compaction, so only the
/// total row count is reported.
fn lsm_merge_result(num_rows: u64) -> MergeResult {
    MergeResult {
        version: 0,
        num_inserted_rows: 0,
        num_updated_rows: 0,
        num_deleted_rows: 0,
        num_attempts: 0,
        num_rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, BooleanArray, Int32Array, Int64Array, StringArray, UInt64Array};
    use arrow_array::{RecordBatchIterator, record_batch};
    use arrow_schema::Field;
    use lance_index::mem_wal::ShardingField;

    use crate::Table;
    use crate::query::ExecutableQuery;
    use crate::table::NewColumnTransform;
    use crate::table::lsm_manifest_io_test_utils::{ManifestIoTracker, open_table_with_tracker};

    fn lance_schema(batch: &RecordBatch) -> LanceSchema {
        LanceSchema::try_from(batch.schema().as_ref()).unwrap()
    }

    fn single_field_spec(field: ShardingField) -> ShardingSpec {
        ShardingSpec {
            spec_id: SHARDING_SPEC_ID,
            fields: vec![field],
        }
    }

    fn bucket_mode(source_id: i32, num_buckets: u32) -> LsmMode {
        LsmMode::Bucket {
            spec: single_field_spec(ShardingField {
                field_id: "bucket".to_string(),
                source_ids: vec![source_id],
                transform: Some(BUCKET_TRANSFORM.to_string()),
                expression: None,
                result_type: "int32".to_string(),
                parameters: HashMap::from([(
                    NUM_BUCKETS_PARAM.to_string(),
                    num_buckets.to_string(),
                )]),
            }),
        }
    }

    fn identity_mode(source_id: i32) -> LsmMode {
        LsmMode::Identity {
            spec: single_field_spec(ShardingField {
                field_id: "identity".to_string(),
                source_ids: vec![source_id],
                transform: Some(IDENTITY_TRANSFORM.to_string()),
                expression: None,
                result_type: "utf8".to_string(),
                parameters: HashMap::new(),
            }),
        }
    }

    #[test]
    fn test_get_rte_spec_reconstructs_legacy_and_versioned_writer_defaults() {
        let batch = RecordBatch::new_empty(Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )])));
        let LsmMode::Bucket { spec } = bucket_mode(0, 4) else {
            unreachable!();
        };
        let defaults = [
            ("durable_write", "false"),
            ("compaction_mode", "by_reference"),
            ("custom_option", "keep"),
            ("lance:custom_option", "keep"),
        ];
        let expected = RTEWriteSpec::bucket("id", 4)
            .with_maintained_indexes(vec!["id_idx".into()])
            .with_writer_config_defaults(defaults);
        let mut details = MemWalIndexDetails {
            sharding_specs: vec![spec],
            maintained_indexes: vec!["id_idx".into()],
            writer_config_defaults: expected.writer_config_defaults().clone(),
            ..Default::default()
        };
        let schema = lance_schema(&batch);
        assert_eq!(rte_spec_from_details(&details, &schema).unwrap(), expected);

        details
            .writer_config_defaults
            .insert("lance:writer_defaults_version".into(), "1".into());
        assert_eq!(rte_spec_from_details(&details, &schema).unwrap(), expected);
    }

    fn bucket_values(batch: &RecordBatch, num_buckets: u32) -> Vec<i32> {
        let LsmMode::Bucket { spec } = bucket_mode(0, num_buckets) else {
            unreachable!();
        };
        let values = evaluate_lsm_shard_values(batch, &spec, &lance_schema(batch)).unwrap();
        values.as_primitive::<Int32Type>().values().to_vec()
    }

    #[test]
    fn bucket_assignments_are_pinned() {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])) as ArrayRef,
        )])
        .unwrap();
        assert_eq!(bucket_values(&batch, 8), vec![1, 5, 0]);
    }

    #[test]
    fn bucket_int32_uses_lance_evaluator() {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(3)])) as ArrayRef,
        )])
        .unwrap();
        assert_eq!(bucket_values(&batch, 8), vec![2, 7, 0, 1]);
    }

    #[test]
    fn bucket_accepts_lance_supported_scalar_types() {
        let bool_batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
        )])
        .unwrap();
        assert!(
            resolve_batch_shard(
                &bucket_mode(0, 8),
                &lance_schema(&bool_batch),
                &bool_batch,
                true,
                "merge_insert",
            )
            .is_ok()
        );

        let u64_batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(UInt64Array::from(vec![1_u64])) as ArrayRef,
        )])
        .unwrap();
        assert!(
            resolve_batch_shard(
                &bucket_mode(0, 8),
                &lance_schema(&u64_batch),
                &u64_batch,
                true,
                "merge_insert",
            )
            .is_ok()
        );
    }

    #[test]
    fn shard_ids_are_deterministic_and_distinct() {
        assert_eq!(bucket_shard_id(3), bucket_shard_id(3));
        assert_ne!(bucket_shard_id(3), bucket_shard_id(4));
        assert_ne!(bucket_shard_id(0), unsharded_shard_id());
        assert_eq!(
            identity_shard_id(b"tenant-a"),
            identity_shard_id(b"tenant-a")
        );
        assert_ne!(
            identity_shard_id(b"tenant-a"),
            identity_shard_id(b"tenant-b")
        );
    }

    #[test]
    fn encode_scalar_distinguishes_values() {
        let ints = Int64Array::from(vec![1, 2]);
        assert_ne!(
            encode_scalar(&ints, 0).unwrap(),
            encode_scalar(&ints, 1).unwrap()
        );
        let strs = StringArray::from(vec!["x", "y"]);
        assert_ne!(
            encode_scalar(&strs, 0).unwrap(),
            encode_scalar(&strs, 1).unwrap()
        );
    }

    #[test]
    fn writer_config_from_defaults_parses_known_keys() {
        let defaults = HashMap::from([
            ("durable_write".to_string(), "false".to_string()),
            ("max_memtable_rows".to_string(), "4096".to_string()),
            ("unknown_key".to_string(), "ignored".to_string()),
        ]);
        let config = shard_writer_config_from_defaults(&defaults);
        assert!(!config.durable_write);
        assert_eq!(config.max_memtable_rows, 4096);
        assert_eq!(config.shard_spec_id, SHARDING_SPEC_ID);
    }

    #[test]
    fn writer_config_from_defaults_parses_wal_retry_and_hnsw_keys() {
        let defaults = HashMap::from([
            ("max_wal_persist_retries".to_string(), "7".to_string()),
            (
                "wal_persist_retry_base_delay_ms".to_string(),
                "125".to_string(),
            ),
            ("hnsw.vec_idx.num_edges".to_string(), "8".to_string()),
            ("hnsw.vec_idx.ef_construction".to_string(), "64".to_string()),
            ("hnsw.vec_idx.max_level".to_string(), "4".to_string()),
            ("hnsw.meta.vec_idx.num_edges".to_string(), "12".to_string()),
            ("hnsw.bad_idx.num_edges".to_string(), "nope".to_string()),
            ("hnsw.bad_idx.unknown".to_string(), "10".to_string()),
            ("hnsw..num_edges".to_string(), "10".to_string()),
        ]);
        let config = shard_writer_config_from_defaults(&defaults);
        assert_eq!(config.max_wal_persist_retries, 7);
        assert_eq!(
            config.wal_persist_retry_base_delay,
            Duration::from_millis(125)
        );

        let vec_hnsw = config
            .hnsw_params
            .get("vec_idx")
            .expect("vec_idx HNSW params must be parsed");
        assert_eq!(vec_hnsw.m, 8);
        assert_eq!(vec_hnsw.ef_construction, 64);
        assert_eq!(vec_hnsw.max_level, 4);

        let dotted_hnsw = config
            .hnsw_params
            .get("meta.vec_idx")
            .expect("dotted index names must be preserved");
        assert_eq!(dotted_hnsw.m, 12);
        assert_eq!(
            dotted_hnsw.ef_construction,
            default_mem_wal_hnsw_params().ef_construction
        );
        assert_eq!(
            dotted_hnsw.max_level,
            default_mem_wal_hnsw_params().max_level
        );

        assert!(
            !config.hnsw_params.contains_key("bad_idx"),
            "unparsable or unknown HNSW keys must not insert an entry"
        );
        assert!(
            !config.hnsw_params.contains_key(""),
            "empty index names must be ignored"
        );
    }

    #[test]
    fn align_batch_schema_reorders_columns() {
        let target: SchemaRef = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let source = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("v", DataType::Int64, false),
                Field::new("id", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        let aligned = align_batch_schema(source, &target).unwrap();
        assert_eq!(aligned.schema(), target);
        assert_eq!(
            aligned.column(0).as_primitive::<Int64Type>().values(),
            &[1, 2]
        );
    }

    #[test]
    fn align_batch_schema_rejects_missing_column() {
        let target: SchemaRef = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let source = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "id",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        assert!(matches!(
            align_batch_schema(source, &target),
            Err(Error::InvalidInput { .. })
        ));
    }

    #[test]
    fn align_batch_schema_rejects_unknown_column() {
        let target: SchemaRef = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let source = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("extra", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int64Array::from(vec![99, 100])),
            ],
        )
        .unwrap();
        let error = align_batch_schema(source, &target)
            .expect_err("align_batch_schema must reject unknown source columns");
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains("not present")),
            "{error}"
        );
    }

    #[test]
    fn align_batch_schema_rejects_duplicate_column() {
        let target: SchemaRef = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let source = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int64Array::from(vec![30, 40])),
            ],
        )
        .unwrap();
        let error = align_batch_schema(source, &target)
            .expect_err("align_batch_schema must reject duplicate source columns");
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains("more than once")),
            "{error}"
        );
    }

    fn utf8_batch(col: &str, values: Vec<&str>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                col,
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(values))],
        )
        .unwrap()
    }

    #[test]
    fn resolve_batch_shard_bucket_same_bucket() {
        let mode = bucket_mode(0, 8);
        let batch = utf8_batch("id", vec!["a", "a"]);
        assert_eq!(
            resolve_batch_shard(&mode, &lance_schema(&batch), &batch, true, "merge_insert")
                .unwrap(),
            bucket_shard_id(1)
        );
    }

    #[test]
    fn resolve_batch_shard_bucket_rejects_mixed() {
        let mode = bucket_mode(0, 8);
        let batch = utf8_batch("id", vec!["a", "b"]);
        // validate_single_shard rejects a batch that spans buckets.
        assert!(matches!(
            resolve_batch_shard(&mode, &lance_schema(&batch), &batch, true, "merge_insert"),
            Err(Error::InvalidInput { .. })
        ));
        // With validation off, only row 0 is inspected, so it is accepted.
        assert_eq!(
            resolve_batch_shard(&mode, &lance_schema(&batch), &batch, false, "merge_insert")
                .unwrap(),
            bucket_shard_id(1)
        );
    }

    #[test]
    fn resolve_batch_shard_bucket_routes_nulls_to_zero() {
        let mode = bucket_mode(0, 8);
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "id",
                DataType::Int64,
                true,
            )])),
            vec![Arc::new(Int64Array::from(vec![None, None]))],
        )
        .unwrap();
        assert_eq!(
            resolve_batch_shard(&mode, &lance_schema(&batch), &batch, true, "merge_insert")
                .unwrap(),
            bucket_shard_id(0)
        );
    }

    #[test]
    fn resolve_batch_shard_rejects_missing_routing_column() {
        let mode = bucket_mode(0, 8);
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Utf8,
            true,
        )]))
        .unwrap();
        let batch = utf8_batch("other", vec!["a"]);
        assert!(resolve_batch_shard(&mode, &schema, &batch, true, "merge_insert").is_err());
    }

    #[test]
    fn resolve_batch_shard_identity_groups_by_value() {
        let mode = identity_mode(0);
        let same = utf8_batch("region", vec!["us", "us"]);
        let mixed = utf8_batch("region", vec!["us", "eu"]);
        assert!(
            resolve_batch_shard(&mode, &lance_schema(&same), &same, true, "merge_insert").is_ok()
        );
        assert!(matches!(
            resolve_batch_shard(&mode, &lance_schema(&mixed), &mixed, true, "merge_insert"),
            Err(Error::InvalidInput { .. })
        ));
        // With validation off, the mixed batch is accepted (row 0 only).
        assert!(
            resolve_batch_shard(&mode, &lance_schema(&mixed), &mixed, false, "merge_insert")
                .is_ok()
        );
    }

    #[test]
    fn resolve_input_shard_validation_off_only_uses_first_input_row() {
        let mode = bucket_mode(0, 8);
        let first = utf8_batch("id", vec!["a"]);
        let second = utf8_batch("id", vec!["b"]);
        let schema = lance_schema(&first);
        assert_eq!(
            resolve_input_shard(&mode, &schema, &[first.clone(), second.clone()], false).unwrap(),
            Some(bucket_shard_id(1))
        );
        assert!(matches!(
            resolve_input_shard(&mode, &schema, &[first, second], true),
            Err(Error::InvalidInput { .. })
        ));
    }

    #[test]
    fn resolve_batch_shard_unsharded_is_constant() {
        let batch = utf8_batch("anything", vec!["a", "b", "c"]);
        assert_eq!(
            resolve_batch_shard(
                &LsmMode::Unsharded,
                &lance_schema(&batch),
                &batch,
                true,
                "merge_insert"
            )
            .unwrap(),
            unsharded_shard_id()
        );
    }

    /// `ids`, all with the same `tag`. The primary key must not be nullable.
    fn tagged(ids: &[i32], tag: &str) -> RecordBatch {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("tag", DataType::Utf8, true),
        ]);
        let tags = vec![tag; ids.len()];
        let ids: ArrayRef = Arc::new(Int32Array::from(ids.to_vec()));
        let tags: ArrayRef = Arc::new(StringArray::from(tags));
        RecordBatch::try_new(Arc::new(schema), vec![ids, tags]).unwrap()
    }

    async fn tagged_rte_table(uri: &str, spec: RTEWriteSpec) -> Table {
        let db = crate::connect(uri).execute().await.unwrap();
        let batch = tagged(&[1, 2], "old");
        let table = db.create_table("items", batch).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(spec).await.unwrap();
        table
    }

    async fn upsert(table: &Table, batch: RecordBatch, timeout: Option<Duration>) -> Result<()> {
        let schema = batch.schema();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        if let Some(timeout) = timeout {
            merge.timeout(timeout);
        }
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        merge.execute(Box::new(reader)).await.map(|_| ())
    }

    /// The sorted rows of a table, with a null `tag` if it has no such column.
    async fn rows(table: &Table) -> Vec<(i32, Option<String>)> {
        let batches = table.query().execute().await.unwrap();
        let mut rows = Vec::new();
        for batch in batches.try_collect::<Vec<_>>().await.unwrap() {
            let ids = batch["id"].as_any().downcast_ref::<Int32Array>().unwrap();
            let tags = batch.column_by_name("tag").map(|tags| {
                let tags = tags.as_any().downcast_ref::<StringArray>().unwrap();
                tags.iter().map(|tag| tag.map(str::to_string)).collect()
            });
            let tags: Vec<_> = tags.unwrap_or_else(|| vec![None; ids.len()]);
            rows.extend(ids.values().iter().copied().zip(tags));
        }
        rows.sort();
        rows
    }

    /// A column that is dropped and added again looks the same to the writer
    /// that was opened before, but has a new field id.
    #[tokio::test]
    async fn upserts_follow_schema_changes_made_while_a_writer_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let table = tagged_rte_table(dir.path().to_str().unwrap(), RTEWriteSpec::unsharded()).await;
        upsert(&table, tagged(&[3], "old"), None).await.unwrap();

        table.drop_columns(&["tag"]).await.unwrap();
        let batch = record_batch!(("id", Int32, [4])).unwrap();
        upsert(&table, batch, None).await.unwrap();

        let tag = Field::new("tag", DataType::Utf8, true);
        let schema = Arc::new(ArrowSchema::new(vec![tag]));
        table
            .add_columns()
            .transform(NewColumnTransform::AllNulls(schema))
            .execute()
            .await
            .unwrap();
        upsert(&table, tagged(&[2, 5], "new"), None).await.unwrap();
        let new = || Some("new".to_string());
        let expected = vec![(1, None), (2, new()), (3, None), (4, None), (5, new())];
        assert_eq!(rows(&table).await, expected);
        table.close_rte_writers().await.unwrap();
        assert_eq!(rows(&table).await, expected);
    }

    /// Replacing an outdated writer waits for the writes that still run on it.
    /// If the upsert that needs the new writer gives up while it waits, the rows
    /// that only the old writer holds must stay visible.
    #[tokio::test]
    async fn timed_out_writer_replacement_keeps_acknowledged_rows_visible() {
        let dir = tempfile::tempdir().unwrap();
        let table = tagged_rte_table(dir.path().to_str().unwrap(), RTEWriteSpec::unsharded()).await;
        upsert(&table, tagged(&[3], "old"), None).await.unwrap();

        // A running upsert holds this lock until its rows are written.
        let cache = table.as_native().unwrap().dataset.shard_writer().clone();
        let (_, entry) = cache.slot.read().await.clone().unwrap();
        let running = entry.inner.read().await;

        table.drop_columns(&["tag"]).await.unwrap();
        let batch = record_batch!(("id", Int32, [5])).unwrap();
        let timeout = Duration::from_millis(200);
        let error = upsert(&table, batch.clone(), Some(timeout)).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("timed out"), "{error}");

        let writer = running.as_ref().unwrap();
        writer.put(vec![tagged(&[4], "old")]).await.unwrap();
        drop(running);
        let expected = vec![(1, None), (2, None), (3, None), (4, None)];
        assert_eq!(rows(&table).await, expected);

        // The table still takes upserts.
        upsert(&table, batch, None).await.unwrap();
        let expected = [expected, vec![(5, None)]].concat();
        assert_eq!(rows(&table).await, expected);
    }

    /// If the outdated writer fails to close, a new one still opens, and rows of
    /// the old one stay visible.
    #[tokio::test]
    async fn failed_close_of_an_outdated_writer_keeps_its_rows_visible() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let table = tagged_rte_table(uri, RTEWriteSpec::unsharded()).await;
        upsert(&table, tagged(&[3], "old"), None).await.unwrap();

        // Another process that opens a writer fences off the first one, which
        // then can't flush its rows.
        let db = crate::connect(uri).execute().await.unwrap();
        let other = db.open_table("items").execute().await.unwrap();
        upsert(&other, tagged(&[4], "old"), None).await.unwrap();

        table.drop_columns(&["tag"]).await.unwrap();
        let batch = record_batch!(("id", Int32, [5])).unwrap();
        upsert(&table, batch.clone(), None).await.unwrap_err();
        let expected = vec![(1, None), (2, None), (3, None), (4, None)];
        assert_eq!(rows(&table).await, expected);

        upsert(&table, batch, None).await.unwrap();
        let expected = [expected, vec![(5, None)]].concat();
        assert_eq!(rows(&table).await, expected);
    }

    /// If no new writer opens either, rows can be only in the WAL. Reads must fail
    /// until a writer has recovered them.
    #[tokio::test]
    async fn failed_writer_replacement_fails_reads_until_a_writer_opens() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        tagged_rte_table(uri, RTEWriteSpec::unsharded()).await;
        let db = crate::connect(uri).execute().await.unwrap();
        let storage = ManifestIoTracker::new(String::new(), Duration::ZERO);
        let table = open_table_with_tracker(&db, storage.clone(), None).await;
        upsert(&table, tagged(&[3], "old"), None).await.unwrap();
        table.drop_columns(&["tag"]).await.unwrap();

        storage.fail_writes(true);
        let batch = record_batch!(("id", Int32, [4])).unwrap();
        for _ in 0..2 {
            upsert(&table, batch.clone(), None).await.unwrap_err();
            let error = table.query().execute().await.err().unwrap().to_string();
            assert!(error.contains("only in the WAL"), "{error}");
            table.close_rte_writers().await.unwrap_err();
        }

        storage.fail_writes(false);
        upsert(&table, batch, None).await.unwrap();
        let expected = vec![(1, None), (2, None), (3, None), (4, None)];
        assert_eq!(rows(&table).await, expected);
    }

    /// On a table with several shards, a query reads the manifests from storage
    /// before it looks at the open writer. If the writer is flushed and replaced
    /// in between, the query must not miss the flushed rows.
    #[tokio::test]
    async fn queries_see_rows_flushed_by_a_writer_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let spec = RTEWriteSpec::bucket("id", 2);
        let table = tagged_rte_table(dir.path().to_str().unwrap(), spec).await;
        // 5 is in another shard than 4.
        upsert(&table, tagged(&[5], "old"), None).await.unwrap();
        table.close_rte_writers().await.unwrap();
        upsert(&table, tagged(&[4], "old"), None).await.unwrap();
        let native = table.as_native().unwrap();
        let shards = native.dataset.get().await.unwrap();
        let shards = shards.list_mem_wal_latest_shard_ids().await.unwrap();
        assert_eq!(shards.len(), 2);
        table.drop_columns(&["tag"]).await.unwrap();

        // The query stops at this lock, after it has read the manifests.
        let cache = native.dataset.shard_writer().clone();
        let (_, entry) = cache.slot.read().await.clone().unwrap();
        let writer = entry.inner.write().await;
        let query = tokio::spawn({
            let table = table.clone();
            async move { rows(&table).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;

        let flushed = writer.as_ref().unwrap().force_freeze_active().await;
        flushed.unwrap().wait().await.unwrap();
        let replacement = tokio::spawn({
            let table = table.clone();
            let batch = record_batch!(("id", Int32, [4])).unwrap();
            async move { upsert(&table, batch, None).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(writer);

        let expected = vec![(1, None), (2, None), (4, None), (5, None)];
        assert_eq!(query.await.unwrap(), expected);
        replacement.await.unwrap().unwrap();
        assert_eq!(rows(&table).await, expected);
    }

    fn test_function_binding(
        binding_id: &str,
        input_name: &str,
        input_type: &str,
        output_name: &str,
        output_type: &str,
        output_nullable: bool,
        assignment_name: Option<&str>,
    ) -> crate::function::FunctionBinding {
        let mut output_fields = vec![serde_json::json!({
            "name": output_name,
            "nullable": true,
            "type": parse_simple_json_type(output_type),
        })];
        let mut raw = serde_json::json!({
            "binding_id": binding_id,
            "function": {
                "name": "test_fn",
                "version": "1",
                "object_id": "fixture",
                "location": "memory:///fixture",
                "manifest_digest": "sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"
            },
            "inputs": [{
                "parameter": input_name,
                "field_id": 1,
                "field_path": input_name,
                "arrow_type": input_type,
                "nullable": true
            }],
            "outputs": [{
                "result_field": "$value",
                "output_name": output_name,
                "output_field_id": 10,
                "output_ordinal": 0,
                "arrow_type": output_type,
                "nullable": output_nullable
            }],
            "input_schema": {
                "fields": [{
                    "name": input_name,
                    "nullable": true,
                    "type": parse_simple_json_type(input_type)
                }]
            }
        });
        if let Some(assign) = assignment_name {
            raw["assignment"] = serde_json::json!({
                "output_name": assign,
                "output_field_id": -1
            });
            output_fields.push(serde_json::json!({
                "name": assign,
                "nullable": true,
                "type": {"type": "bool"}
            }));
        }
        raw["output_schema"] = serde_json::json!({ "fields": output_fields });
        serde_json::from_value(raw).unwrap()
    }

    fn parse_simple_json_type(raw: &str) -> serde_json::Value {
        if raw.starts_with('{') {
            serde_json::from_str(raw).unwrap()
        } else if let Some(inner) = raw
            .strip_prefix("fixed_size_list<")
            .and_then(|s| s.strip_suffix('>'))
        {
            let (elem, len) = inner.split_once(',').unwrap();
            serde_json::json!({
                "type": "fixed_size_list",
                "length": len.trim().parse::<i64>().unwrap(),
                "fields": [{
                    "name": "item",
                    "nullable": false,
                    "type": {"type": elem.trim()}
                }]
            })
        } else {
            serde_json::json!({"type": raw})
        }
    }

    #[tokio::test]
    async fn enable_rte_and_embedded_upsert_on_function_table() {
        use crate::table::computed_columns::{
            FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL, FUNCTION_BINDINGS_META_KEY,
            function_bindings_metadata, function_computed_column_metadata,
        };

        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let assign_col = "__function_assignment_fb_oci";
        let oci_binding = test_function_binding(
            "fb_oci",
            "text",
            "utf8",
            "fn_summary",
            "utf8",
            true,
            Some(assign_col),
        );
        let sql_binding =
            test_function_binding("fb_sql", "text", "utf8", "sql_score", "int64", false, None);

        let schema = Arc::new(ArrowSchema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, true),
                Field::new("fn_summary", DataType::Utf8, true).with_metadata(
                    function_computed_column_metadata("fb_oci", 0, &["text".into()]),
                ),
                Field::new(assign_col, DataType::Boolean, true).with_metadata(
                    function_computed_column_metadata(
                        "fb_oci",
                        FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                        &["text".into()],
                    ),
                ),
                Field::new("sql_score", DataType::Int64, true).with_metadata(
                    function_computed_column_metadata("fb_sql", 0, &["text".into()]),
                ),
            ],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(&[oci_binding, sql_binding]).unwrap(),
            )]),
        ));

        let initial = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("alpha"), Some("beta")])),
                Arc::new(StringArray::from(vec![Some("sum_a"), Some("sum_b")])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(true)])),
                Arc::new(Int64Array::from(vec![Some(10), Some(20)])),
            ],
        )
        .unwrap();
        let table_uri = dir.path().join("fn_rte.lance");
        Dataset::write(
            RecordBatchIterator::new([Ok(initial)], schema.clone()),
            table_uri.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let table = db.open_table("fn_rte").execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();

        // Reverse order: enable RTE on a table that already carries registered Function columns.
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Embedded WAL upsert omitting Function columns succeeds and synthesizes typed NULLs.
        let caller_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(StringArray::from(vec![Some("beta_v2"), Some("gamma")])),
            ],
        )
        .unwrap();
        let caller_schema = caller_batch.schema();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        merge
            .execute(Box::new(RecordBatchIterator::new(
                [Ok(caller_batch)],
                caller_schema,
            )))
            .await
            .unwrap();

        // Supplying a Function output column or assignment column is rejected.
        for bad_col in ["fn_summary", assign_col, "sql_score"] {
            let bad_field = schema.field_with_name(bad_col).unwrap().clone();
            let bad_array = arrow_array::new_null_array(bad_field.data_type(), 1);
            let bad_batch = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("text", DataType::Utf8, true),
                    bad_field,
                ])),
                vec![
                    Arc::new(Int32Array::from(vec![4])),
                    Arc::new(StringArray::from(vec![Some("delta")])),
                    bad_array,
                ],
            )
            .unwrap();
            let bad_schema = bad_batch.schema();
            let mut merge = table.merge_insert(&["id"]);
            merge
                .when_matched_update_all(None)
                .when_not_matched_insert_all()
                .use_rte(true);
            let err = merge
                .execute(Box::new(RecordBatchIterator::new(
                    [Ok(bad_batch)],
                    bad_schema,
                )))
                .await
                .unwrap_err();
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains(bad_col)),
                "{bad_col}: {err:?}"
            );
        }

        // Verify untouched base row 1 retains its Function values while WAL rows 2 and 3 hold NULL.
        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut seen = Vec::new();
        for b in batches {
            let ids = b["id"].as_primitive::<Int32Type>();
            let summaries = b["fn_summary"].as_string::<i32>();
            let assigns = b[assign_col].as_boolean();
            let scores = b["sql_score"].as_primitive::<Int64Type>();
            for i in 0..b.num_rows() {
                seen.push((
                    ids.value(i),
                    summaries
                        .is_valid(i)
                        .then(|| summaries.value(i).to_string()),
                    assigns.is_valid(i).then(|| assigns.value(i)),
                    scores.is_valid(i).then(|| scores.value(i)),
                ));
            }
        }
        seen.sort_by_key(|r| r.0);
        assert_eq!(
            seen,
            vec![
                (1, Some("sum_a".to_string()), Some(true), Some(10)),
                (2, None, None, None),
                (3, None, None, None),
            ]
        );
    }

    #[tokio::test]
    async fn enable_rte_refuses_invalid_computed_and_function_columns() {
        use crate::table::computed_columns::{
            COMPUTED_COLUMN_META_KEY, FUNCTION_BINDINGS_META_KEY, KIND_META_KEY,
            function_bindings_metadata, function_computed_column_metadata,
        };

        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let write_raw_table = |name: &str, s: SchemaRef| {
            let path = dir.path().join(format!("{name}.lance"));
            async move {
                Dataset::write(
                    RecordBatchIterator::new([Ok(RecordBatch::new_empty(s.clone()))], s),
                    path.to_str().unwrap(),
                    None,
                )
                .await
                .unwrap();
            }
        };

        // 1. Unrecognized computed kind -> NotSupported.
        let unrecognized_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("future_col", DataType::Int64, true).with_metadata(HashMap::from([
                (COMPUTED_COLUMN_META_KEY.into(), "true".into()),
                (KIND_META_KEY.into(), "future_kind".into()),
            ])),
        ]));
        write_raw_table("t_unrecognized", unrecognized_schema).await;
        let t1 = db.open_table("t_unrecognized").execute().await.unwrap();
        t1.set_unenforced_primary_key(["id"]).await.unwrap();
        let err = t1.enable_rte(RTEWriteSpec::unsharded()).await.unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");

        // 2. Non-nullable Function column -> InvalidInput.
        let score_binding =
            test_function_binding("fb_nn", "text", "utf8", "score", "int64", false, None);
        let non_null_schema = Arc::new(ArrowSchema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, true),
                Field::new("score", DataType::Int64, false).with_metadata(
                    function_computed_column_metadata("fb_nn", 0, &["text".into()]),
                ),
            ],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&score_binding)).unwrap(),
            )]),
        ));
        write_raw_table("t_non_null", non_null_schema).await;
        let t2 = db.open_table("t_non_null").execute().await.unwrap();
        t2.set_unenforced_primary_key(["id"]).await.unwrap();
        let err = t2.enable_rte(RTEWriteSpec::unsharded()).await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("nullable")),
            "{err:?}"
        );

        // 3. Function column in unenforced primary key -> InvalidInput.
        let pk_schema = Arc::new(ArrowSchema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, true),
                Field::new("score", DataType::Int64, false).with_metadata({
                    let mut m = function_computed_column_metadata("fb_nn", 0, &["text".into()]);
                    m.insert("lance-schema:unenforced-primary-key".into(), "true".into());
                    m
                }),
            ],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&score_binding)).unwrap(),
            )]),
        ));
        write_raw_table("t_pk", pk_schema).await;
        let t3 = db.open_table("t_pk").execute().await.unwrap();
        let err = t3.enable_rte(RTEWriteSpec::unsharded()).await.unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

        // 4. Function column as shard key: bare, backtick-quoted, and nested struct path.
        let struct_type = serde_json::json!({
            "type": "struct",
            "fields": [{"name": "child", "nullable": false, "type": {"type": "int64"}}]
        })
        .to_string();
        let struct_binding = test_function_binding(
            "fb_struct",
            "text",
            "utf8",
            "fn_struct",
            &struct_type,
            false,
            None,
        );
        let shard_schema = Arc::new(ArrowSchema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("text", DataType::Utf8, true),
                Field::new("score", DataType::Int64, true).with_metadata(
                    function_computed_column_metadata("fb_nn", 0, &["text".into()]),
                ),
                Field::new(
                    "fn_struct",
                    DataType::Struct(vec![Field::new("child", DataType::Int64, false)].into()),
                    true,
                )
                .with_metadata(function_computed_column_metadata(
                    "fb_struct",
                    0,
                    &["text".into()],
                )),
            ],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(&[score_binding, struct_binding]).unwrap(),
            )]),
        ));
        let t4 = db
            .create_empty_table("t_shard", shard_schema)
            .execute()
            .await
            .unwrap();
        t4.set_unenforced_primary_key(["id"]).await.unwrap();
        for bad_spec in [
            RTEWriteSpec::bucket("score", 4),
            RTEWriteSpec::identity("score"),
            RTEWriteSpec::bucket("`score`", 4),
            RTEWriteSpec::identity("`score`"),
            RTEWriteSpec::bucket("fn_struct.child", 4),
            RTEWriteSpec::identity("fn_struct.child"),
        ] {
            let err = t4.enable_rte(bad_spec.clone()).await.unwrap_err();
            assert!(
                matches!(&err, Error::InvalidInput { message } if message.contains("shard on Function column")),
                "{bad_spec:?}: {err:?}"
            );
        }
    }

    #[test]
    fn estimate_null_array_bytes_accounts_for_wide_and_nested_types() {
        use arrow_schema::TimeUnit;

        assert_eq!(estimate_null_array_bytes(&DataType::Int64, 0), 0);

        let fsl =
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 1536);
        let one_m = estimate_null_array_bytes(&fsl, 1_000_000);
        assert!(
            one_m >= 1_000_000 * 1536 * 4,
            "1M rows of 1536-dim f32 must exceed 6 GiB, got {one_m}"
        );

        let struct_dt = DataType::Struct(
            vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Float32, true),
            ]
            .into(),
        );
        let list_dt = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let large_list_dt = DataType::LargeList(Arc::new(Field::new("item", DataType::Utf8, true)));
        let map_dt = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Int64, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        let dict_dt = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));

        // Verify estimator never undercounts Arrow's actual `get_array_memory_size()`
        // across small and medium batches for scalar, binary, temporal, and nested types.
        let types = [
            DataType::Null,
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal128(10, 2),
            DataType::Decimal256(38, 4),
            DataType::FixedSizeBinary(32),
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            DataType::Duration(TimeUnit::Second),
            fsl,
            struct_dt,
            list_dt,
            large_list_dt,
            map_dt,
            dict_dt,
        ];
        for dt in &types {
            for rows in [1usize, 8, 1000] {
                let actual = arrow_array::new_null_array(dt, rows).get_array_memory_size();
                let est = estimate_null_array_bytes(dt, rows);
                assert!(
                    est >= actual,
                    "estimator undercounted {dt:?} ({rows} rows): est={est} < actual={actual}"
                );
            }
        }
    }

    #[tokio::test]
    async fn embedded_lsm_merge_insert_enforces_pre_allocation_null_budget() {
        use crate::table::computed_columns::{
            FUNCTION_BINDINGS_META_KEY, function_bindings_metadata,
            function_computed_column_metadata,
        };

        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let emb_binding = test_function_binding(
            "fb_emb",
            "text",
            "utf8",
            "emb",
            "fixed_size_list<float32, 1536>",
            false,
            None,
        );
        let fsl_type =
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 1536);
        let schema =
            Arc::new(ArrowSchema::new_with_metadata(
                vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("text", DataType::Utf8, true),
                    Field::new("emb", fsl_type, true).with_metadata(
                        function_computed_column_metadata("fb_emb", 0, &["text".into()]),
                    ),
                ],
                HashMap::from([(
                    FUNCTION_BINDINGS_META_KEY.to_string(),
                    function_bindings_metadata(&[emb_binding]).unwrap(),
                )]),
            ));
        let table = db
            .create_empty_table("fn_budget", schema)
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        // 64 KiB budget: each synthesized 1536-dim f32 NULL row costs ~6.14 KiB + bitmap.
        table
            .enable_rte(
                RTEWriteSpec::unsharded()
                    .with_writer_config_defaults([("max_memtable_size", "65536")]),
            )
            .await
            .unwrap();

        let make_caller = |ids: Vec<i32>| {
            let texts: Vec<Option<&str>> = vec![Some("row"); ids.len()];
            RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("text", DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(texts)),
                ],
            )
            .unwrap()
        };

        let live_row_count = || async {
            table
                .query()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>()
        };

        // 1. Small batch (4 rows -> ~25 KiB) succeeds.
        let small = make_caller(vec![1, 2, 3, 4]);
        let small_schema = small.schema();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        merge
            .execute(Box::new(RecordBatchIterator::new(
                [Ok(small)],
                small_schema,
            )))
            .await
            .unwrap();
        assert_eq!(live_row_count().await, 4);

        // 2. Single over-budget batch (16 rows -> ~98 KiB > 64 KiB) rejected before allocation.
        let big = make_caller((10..26).collect());
        let big_schema = big.schema();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        let err = merge
            .execute(Box::new(RecordBatchIterator::new([Ok(big)], big_schema)))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("max_memtable_size")),
            "{err:?}"
        );
        assert_eq!(live_row_count().await, 4);

        // 3. Multi-batch cumulative over-budget (6 + 6 rows -> ~37 KiB each, ~74 KiB total)
        //    rejected before `writer.put`, leaving zero partial writes.
        let b1 = make_caller((30..36).collect());
        let b2 = make_caller((36..42).collect());
        let multi_schema = b1.schema();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        let err = merge
            .execute(Box::new(RecordBatchIterator::new(
                [Ok(b1), Ok(b2)],
                multi_schema,
            )))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("max_memtable_size")),
            "{err:?}"
        );
        assert_eq!(live_row_count().await, 4);

        // 4. Many tiny batches (128 x 1-row) with 16 omitted Int64 Function outputs:
        //    per-array Arrow object + 64-byte buffer alignment overhead exceeds 64 KiB
        //    and MUST reject cumulatively before `writer.put` leaves any rows.
        let mut tiny_fields = vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, true),
        ];
        let mut tiny_bindings = Vec::with_capacity(16);
        for i in 0..16 {
            let bid = format!("fb_i64_{i}");
            let col = format!("score_{i}");
            tiny_bindings.push(test_function_binding(
                &bid, "text", "utf8", &col, "int64", false, None,
            ));
            tiny_fields.push(
                Field::new(&col, DataType::Int64, true)
                    .with_metadata(function_computed_column_metadata(&bid, 0, &["text".into()])),
            );
        }
        let tiny_schema = Arc::new(ArrowSchema::new_with_metadata(
            tiny_fields,
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(&tiny_bindings).unwrap(),
            )]),
        ));
        let tiny_table = db
            .create_empty_table("fn_tiny_budget", tiny_schema)
            .execute()
            .await
            .unwrap();
        tiny_table.set_unenforced_primary_key(["id"]).await.unwrap();
        tiny_table
            .enable_rte(
                RTEWriteSpec::unsharded()
                    .with_writer_config_defaults([("max_memtable_size", "65536")]),
            )
            .await
            .unwrap();
        let tiny_batches: Vec<std::result::Result<RecordBatch, arrow_schema::ArrowError>> =
            (0..128).map(|id| Ok(make_caller(vec![id]))).collect();
        let caller_schema = make_caller(vec![0]).schema();
        let mut merge = tiny_table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        let err = merge
            .execute(Box::new(RecordBatchIterator::new(
                tiny_batches,
                caller_schema,
            )))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("max_memtable_size")),
            "{err:?}"
        );
        let tiny_rows: usize = tiny_table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(tiny_rows, 0);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn concurrent_enable_rte_and_sql_declare_mutually_exclude_in_both_orders() {
        use tokio::sync::Barrier;

        for enable_wins in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let db = crate::connect(dir.path().to_str().unwrap())
                .execute()
                .await
                .unwrap();
            let table = db
                .create_table("race", tagged(&[1, 2], "init"))
                .execute()
                .await
                .unwrap();
            table.set_unenforced_primary_key(["id"]).await.unwrap();

            let t_enable = db.open_table("race").execute().await.unwrap();
            let t_declare = db.open_table("race").execute().await.unwrap();

            let enable_entered = Arc::new(Barrier::new(2));
            let enable_proceed = Arc::new(Barrier::new(2));
            let declare_entered = Arc::new(Barrier::new(2));
            let declare_proceed = Arc::new(Barrier::new(2));

            let enable_task = tokio::spawn({
                let entered = Arc::clone(&enable_entered);
                let proceed = Arc::clone(&enable_proceed);
                async move {
                    BEFORE_ENABLE_RTE_COMMIT_HOOK
                        .scope((entered, proceed), async move {
                            t_enable.enable_rte(RTEWriteSpec::unsharded()).await
                        })
                        .await
                }
            });
            let declare_task = tokio::spawn({
                let entered = Arc::clone(&declare_entered);
                let proceed = Arc::clone(&declare_proceed);
                async move {
                    crate::table::schema_evolution::BEFORE_DECLARE_COMMIT_HOOK
                        .scope((entered, proceed), async move {
                            t_declare
                                .add_columns()
                                .computed("doubled", "id * 2")
                                .execute()
                                .await
                        })
                        .await
                }
            });

            // Both operations finish snapshot validation concurrently before either commits.
            tokio::join!(enable_entered.wait(), declare_entered.wait());

            if enable_wins {
                enable_proceed.wait().await;
                enable_task.await.unwrap().unwrap();
                declare_proceed.wait().await;
                let err = declare_task.await.unwrap().unwrap_err();
                let reopened = db.open_table("race").execute().await.unwrap();
                assert!(
                    reopened.get_rte_spec().await.unwrap().is_some(),
                    "enable_rte won so RTE must be enabled"
                );
                assert!(
                    reopened
                        .schema()
                        .await
                        .unwrap()
                        .field_with_name("doubled")
                        .is_err(),
                    "losing SQL declare must not commit alongside RTE; err was {err:?}"
                );
            } else {
                declare_proceed.wait().await;
                declare_task.await.unwrap().unwrap();
                enable_proceed.wait().await;
                let err = enable_task.await.unwrap().unwrap_err();
                let reopened = db.open_table("race").execute().await.unwrap();
                assert!(
                    reopened.get_rte_spec().await.unwrap().is_none(),
                    "losing enable_rte must not commit alongside SQL computed column; err was {err:?}"
                );
                assert!(
                    reopened
                        .schema()
                        .await
                        .unwrap()
                        .field_with_name("doubled")
                        .is_ok(),
                    "SQL declare won so doubled column must exist"
                );
            }
        }
    }
}

#[cfg(test)]
mod manifest_io_tests;

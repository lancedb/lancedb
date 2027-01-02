// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! RTE read path.
//!
//! When a table has an RTE write spec installed (see [`enable_rte`]),
//! reads are routed through Lance's [`LsmScanner`] instead of the plain
//! base-table scan unless the query sets
//! [`use_rte(false)`](crate::query::QueryBase::use_rte). This makes data
//! written via the LSM `merge_insert` path — which lives in the active/frozen
//! in-memory memtables and the SSTables until an external
//! compaction merges it into the base table — visible to queries, deduplicated by
//! primary key (newest generation wins).
//!
//! Three query shapes are supported, mirroring the standard scan: a plain scan
//! (filter / projection / limit), full-text search, and vector (ANN) search. All
//! three run through a single [`LsmScanner`], so a `where` filter is honored as a
//! prefilter uniformly — including for vector search, where `LsmScanner` threads
//! it into the vector planner's prefilter. Shapes the LSM path cannot honor are
//! rejected with [`Error::NotSupported`]; the caller must set `use_rte(false)` to
//! run those against the base table.
//!
//! [`enable_rte`]: crate::Table::enable_rte

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::{DataType, Schema as ArrowSchema};
use datafusion::common::{DataFusionError, ToDFSchema};
use datafusion::prelude::SessionContext;
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::{ExecutionPlan, PhysicalExpr};
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::mem_wal::scanner::{InMemoryMemTableRef, InMemoryMemTables};
use lance::dataset::mem_wal::{
    DatasetMemWalExt, LsmScanner, ReadOnlyRecoveryOptions, ShardManifestStore, ShardSnapshot,
    ShardWriterConfig,
};
use lance_index::mem_wal::{MemWalIndexDetails, ShardManifest};
use uuid::Uuid;

use super::{NativeTable, selects_top_level};
use crate::DistanceType;
use crate::error::{Error, Result};
use crate::expr::resolve_filter_expr;
use crate::query::{DEFAULT_TOP_K, QueryFilter, QueryRequest, Select, VectorQueryRequest};
use crate::table::merge::lsm::shard_writer_config_from_defaults;
use crate::utils::default_vector_column;

/// Over-fetch factor for the LSM vector/FTS arms. With the default of `1.0` a
/// source blocked by cross-generation PK dedup fetches exactly `k` and can return
/// fewer than `k` live rows; upserts routinely create such blocked candidates, so
/// widen the per-source fetch to keep result pages filled.
const LSM_OVERFETCH_FACTOR: f64 = 2.0;

/// Build the LSM read plan for an RTE-routed query.
///
/// The caller guarantees `ds_ref` carries an RTE write spec (routing is decided
/// in [`create_plan`](super::create_plan)). Errors with [`Error::NotSupported`]
/// for query shapes the LSM scanner cannot honor — the caller must set
/// `use_rte(false)` to run those against the base table.
pub(super) async fn create_lsm_plan(
    table: &NativeTable,
    ds_ref: Arc<Dataset>,
    query: VectorQueryRequest,
) -> Result<Arc<dyn ExecutionPlan>> {
    reject_unsupported(&query)?;

    // A time-traveled (checked-out) handle pins an older dataset version, but the
    // WAL manifests and cached writer expose current live state — mixing them would
    // surface WAL rows written after the requested version. `use_rte(false)` reads
    // the base table at the pinned version.
    if table.dataset.time_travel_version().is_some() {
        return Err(Error::NotSupported {
            message: "the MemWAL LSM scanner cannot read from a time-traveled dataset version; set use_rte(false) to read the base table at this version".to_string(),
        });
    }

    // Routing guarantees a write spec is installed (see `create_plan`).
    let details = ds_ref
        .mem_wal_index_details()
        .await?
        .ok_or_else(|| Error::Runtime {
            message: "the RTE write spec disappeared during read planning".to_string(),
        })?;

    let pk_columns = pk_columns(&ds_ref)?;
    // The base index an indexed arm relies on may lag compaction; resolve it so the
    // snapshot retains SSTables the index has not yet caught up to.
    let arm_indexes = arm_maintained_index_names(&ds_ref, &query, &details).await?;
    let (snapshots, in_memory) = build_read_context(table, &ds_ref, &details, &arm_indexes).await?;

    let limit = query.base.limit;
    let offset = query.base.offset;

    let plan = if !query.query_vector.is_empty() {
        vector_plan(
            &ds_ref,
            &query,
            &details,
            pk_columns.clone(),
            snapshots,
            in_memory,
            limit,
            offset,
        )
        .await?
    } else if let Some(fts) = &query.base.full_text_search {
        fts_plan(
            &ds_ref,
            fts.clone(),
            &query,
            &details,
            pk_columns.clone(),
            snapshots,
            in_memory,
            limit,
            offset,
        )
        .await?
    } else {
        plain_plan(
            &ds_ref,
            &details,
            &query,
            pk_columns.clone(),
            snapshots,
            in_memory,
        )
        .await?
    };

    // Lance appends the primary-key columns internally for dedup and keeps them in
    // the output; drop the ones the user did not request (and auto-projected score
    // columns when `disable_scoring_autoprojection` is set) so the projection matches.
    restore_projection(plan, &query, &pk_columns, ds_ref.schema())
}

/// Count currently live rows across base ∪ SSTables ∪ in-memory memtables,
/// restricted to those matching `filter` if one is given.
///
/// Used by `count_rows` on RTE tables, and by Embedded RTE deletes to report an
/// exact `num_deleted_rows` count before writing tombstones. For single-column
/// primary-key equality / `IN` filters, `LsmScanner::count_rows` automatically
/// takes the direct `LsmPointLookupPlanner` path.
pub async fn count_lsm_rows(
    table: &NativeTable,
    dataset: &Dataset,
    details: &MemWalIndexDetails,
    filter: Option<QueryFilter>,
) -> Result<u64> {
    let query = VectorQueryRequest::from_plain_query(QueryRequest {
        filter,
        ..Default::default()
    });
    reject_unsupported(&query)?;
    let pk_columns = pk_columns(dataset)?;
    let (snapshots, in_memory) = build_read_context(table, dataset, details, &[]).await?;
    let scanner = base_scanner(
        dataset,
        &details.dir_id,
        &query,
        pk_columns,
        snapshots,
        in_memory,
    )?;
    Ok(scanner.count_rows().await?)
}

/// Reject query shapes the RTE read path does not implement. On an RTE table
/// reads route through the LSM scanner by default, so an unsupported shape is a
/// hard error rather than a silent fallback to the base-only scan — which would
/// exclude un-compacted RTE data. The caller must set `use_rte(false)` to
/// run these against the base table, accepting that the results omit un-compacted
/// RTE data.
///
/// A `where` filter is intentionally *not* rejected: every arm routes through
/// [`LsmScanner`], which applies it as a prefilter (see [`base_scanner`]).
fn reject_unsupported(query: &VectorQueryRequest) -> Result<()> {
    let unsupported = |what: &str| {
        Err(Error::NotSupported {
            message: format!(
                "the MemWAL LSM scanner does not support {what}; set use_rte(false) to read the base table only (results will exclude un-compacted RTE data)"
            ),
        })
    };
    if query.query_vector.len() > 1 {
        return unsupported("multiple query vectors");
    }
    if !query.query_vector.is_empty() && query.base.full_text_search.is_some() {
        return unsupported("hybrid (vector + full-text) search");
    }
    // Take lookups add with_row_id internally to restore requested order. Report
    // the unsupported take before that implementation detail. Neither _rowid nor
    // _rowoffset is exposed by the LSM scanner, which only exposes _rowaddr.
    if let Some(QueryFilter::Datafusion(expr)) = &query.base.filter
        && expr
            .column_refs()
            .iter()
            .any(|c| c.name == "_rowid" || c.name == "_rowoffset")
    {
        return unsupported(
            "take by row id or row offset (the LSM scanner has no stable _rowid / _rowoffset)",
        );
    }
    if query.base.with_row_id {
        return unsupported("with_row_id (the LSM scanner exposes _rowaddr, not a stable _rowid)");
    }
    if query.base.reranker.is_some() {
        return unsupported("reranking / hybrid search");
    }
    if query.base.order_by.is_some() {
        return unsupported("order_by");
    }
    if query.base.scan_in_order == Some(true) {
        return unsupported(
            "scan_in_order(true) (the LSM scanner does not preserve base manifest order)",
        );
    }
    // Vector-only knobs the LSM scanner cannot honor. Both change results rather
    // than just recall, so error instead of silently ignoring them: distance_range
    // would return rows outside the bound, and use_index(false) asks for a
    // brute-force search the index-only base arm can't do. (ef / approx_mode are
    // recall/speed knobs and are left to no-op.)
    if !query.query_vector.is_empty() {
        if query.query_parallelism.is_some() {
            return unsupported("query_parallelism on vector search");
        }
        if query.search_effort.is_some() {
            return unsupported("search_effort on vector search");
        }
        if query.lower_bound.is_some() || query.upper_bound.is_some() {
            return unsupported("distance_range on vector search");
        }
        if !query.use_index {
            return unsupported(
                "use_index(false) / brute-force vector search (the LSM base arm is index-only)",
            );
        }
    }
    // Postfilter changes result semantics for both vector and full-text search, and
    // the LSM scanner always prefilters — reject a requested postfilter for either.
    if (!query.query_vector.is_empty() || query.base.full_text_search.is_some())
        && !query.base.prefilter
    {
        return unsupported(
            "postfilter on vector or full-text search (the LSM scanner always prefilters)",
        );
    }
    match &query.base.select {
        Select::All | Select::Columns(_) => {}
        Select::Dynamic(_) | Select::Expr(_) => return unsupported("dynamic column projection"),
    }
    if let Some(QueryFilter::Substrait(_)) = &query.base.filter {
        return unsupported("Substrait filters");
    }
    Ok(())
}

/// Primary-key column names from the dataset's unenforced primary key.
fn pk_columns(dataset: &Dataset) -> Result<Vec<String>> {
    let pk: Vec<String> = dataset
        .schema()
        .unenforced_primary_key()
        .iter()
        .map(|f| f.name.clone())
        .collect();
    if pk.is_empty() {
        return Err(Error::InvalidInput {
            message:
                "the MemWAL LSM scanner requires an unenforced primary key, but the table has none"
                    .to_string(),
        });
    }
    Ok(pk)
}

/// Per-shard SSTable exclusion watermark: the generation at or below which
/// SSTables are safe to drop for this query.
///
/// A generation is droppable only once it is compacted into the base table AND
/// covered by the catch-up of every index the query relies on, so the watermark
/// is the minimum across `index_names`. Gating on fewer than all of them would
/// drop SSTables holding rows an uncounted index has not yet indexed, and that
/// arm would silently return fewer rows.
///
/// See [`arm_maintained_index_names`] for which indexes are collected today: a
/// vector search with a scalar prefilter is not yet among them.
///
/// An empty `index_names` (a plain scan) uses the compaction watermark alone.
/// First occurrence per shard mirrors Lance's `compacted_generation_for_shard`.
fn exclusion_watermarks(
    details: &MemWalIndexDetails,
    index_names: &[String],
) -> HashMap<Uuid, u64> {
    let mut catchup_by_name: HashMap<&str, _> = HashMap::new();
    if !index_names.is_empty() && !details.compacted_sstables.is_empty() {
        catchup_by_name.reserve(details.index_catchup.len());
        // Preserve first-match semantics when duplicate index names exist.
        for icp in &details.index_catchup {
            catchup_by_name
                .entry(icp.index_name.as_str())
                .or_insert(icp);
        }
    }

    let mut exclude: HashMap<Uuid, u64> = HashMap::new();
    for entry in &details.compacted_sstables {
        let mut watermark = entry.generation;
        for name in index_names {
            match catchup_by_name
                .get(name.as_str())
                .and_then(|icp| icp.caught_up_generation_for_shard(&entry.shard_id))
            {
                Some(caught_up) => watermark = watermark.min(caught_up),
                // No entry means the index is *not* known to hold these rows,
                // and the base arm is index-only -- so every generation stays
                // readable from its SSTable.
                None => watermark = 0,
            }
        }
        exclude.entry(entry.shard_id).or_insert(watermark);
    }
    exclude
}

/// Assemble the per-shard snapshots (SSTables) and the
/// in-memory memtables (active + frozen) for the table.
///
/// For a single shard, a live writer can supply the entire read context.
/// Otherwise load manifests concurrently before sampling the writer, so a
/// freeze during storage I/O cannot leave us holding only the old memtable.
async fn build_read_context(
    table: &NativeTable,
    dataset: &Dataset,
    details: &MemWalIndexDetails,
    index_names: &[String],
) -> Result<(Vec<ShardSnapshot>, HashMap<Uuid, InMemoryMemTables>)> {
    let exclude = exclusion_watermarks(details, index_names);

    let shard_ids = dataset.list_mem_wal_latest_shard_ids().await?;

    // WAL-only writers (enable_memtable=false) keep no in-memory memtable, and
    // `in_memory_memtable_refs` errors in that mode; on-disk manifests cover
    // their flushed SSTables, so skip the live-writer snapshot. (Lance forbids
    // maintained indexes in WAL-only mode, so only plain scans reach here.)
    let wal_only = details
        .writer_config_defaults
        .get("enable_memtable")
        .map(|v| v == "false")
        .unwrap_or(false);

    let mut in_memory = HashMap::new();
    let writer = table.dataset.shard_writer();
    if !wal_only
        && let [only] = shard_ids.as_slice()
        && let Some((id, Some(manifest), memtables)) = writer.read_snapshot(&details.dir_id).await?
        && id == *only
    {
        if let Some(memtables) = memtables {
            in_memory.insert(id, memtables);
        }
        return Ok((
            vec![snapshot_from_manifest(id, &manifest, &exclude)],
            in_memory,
        ));
    }

    if wal_only {
        let snapshots: Vec<ShardSnapshot> = if shard_ids.is_empty() {
            Vec::new()
        } else {
            // Use the dataset's own object store (not `ObjectStore::from_uri`, which
            // builds a fresh registry and would miss `memory://` and custom-registered
            // stores). The base path matches `list_mem_wal_latest_shard_ids`.
            let store = dataset.storage(None).await?;
            let base_path = dataset.branch_location().path;
            let scan_batch_size = ShardWriterConfig::default().manifest_scan_batch_size;
            let io_parallelism = store.io_parallelism();

            // `.buffered` keeps snapshot order and first-error order aligned with
            // the sorted shard ID list while bounding concurrent shard fetches.
            stream::iter(shard_ids)
                .map(|shard_id| {
                    let store = store.clone();
                    let base_path = &base_path;
                    let dir_id = &details.dir_id;
                    let exclude = &exclude;
                    async move {
                        let manifest_store = ShardManifestStore::new(
                            store,
                            base_path,
                            dir_id,
                            shard_id,
                            scan_batch_size,
                        );
                        let manifest = manifest_store.latest().await?;
                        Ok::<_, Error>(
                            manifest.map(|m| snapshot_from_manifest(shard_id, &m, exclude)),
                        )
                    }
                })
                .buffered(io_parallelism)
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .flatten()
                .collect()
        };
        return Ok((snapshots, in_memory));
    }

    let writer_config = shard_writer_config_from_defaults(&details.writer_config_defaults);
    let table_budget = writer_config.max_unflushed_memtable_bytes;
    let recovery_options = ReadOnlyRecoveryOptions::default()
        .with_mem_index_registry(table.mem_index_registry())
        .with_writer_options(writer_config.into())
        .with_max_resident_bytes(table_budget);

    // Unified live-shard selection and pre-recovery validation: if the cached
    // writer has not observed peer fencing, skip redundant storage WAL replay
    // for its shard (sampling and validating it in `read_snapshot` below); if
    // peer fencing was already observed, validate fallback eligibility strictly
    // before including the shard in storage recovery.
    let skipped_live_shard = writer
        .select_live_shard_for_read(&details.dir_id)
        .await?
        .filter(|id| shard_ids.binary_search(id).is_ok());

    let shards_to_recover: Vec<Uuid> = shard_ids
        .iter()
        .copied()
        .filter(|id| skipped_live_shard != Some(*id))
        .collect();

    let mut snapshots: Vec<ShardSnapshot> = Vec::with_capacity(shard_ids.len());
    let mut used_bytes: usize = 0;
    if !shards_to_recover.is_empty() {
        let recovered = dataset
            .recover_mem_wal_shards_read_only(&shards_to_recover, recovery_options.clone())
            .await?;
        for rec in recovered {
            used_bytes = used_bytes.saturating_add(rec.resident_bytes());
            let shard_id = rec.manifest.shard_id;
            upsert_snapshot(
                &mut snapshots,
                snapshot_from_manifest(shard_id, &rec.manifest, &exclude),
            );
            if let Some(mem) = rec.in_memory {
                in_memory.insert(shard_id, mem);
            }
        }
    }

    // Always sample the cached writer after storage recovery so any
    // `check_replaced` error surfaces and a newer live state wins over disk.
    let mut live_supplied_skipped_manifest = false;
    if let Some((id, manifest, memtables)) = writer.read_snapshot(&details.dir_id).await? {
        if let Some(manifest) = manifest {
            if skipped_live_shard == Some(id) {
                live_supplied_skipped_manifest = true;
            }
            upsert_snapshot(
                &mut snapshots,
                snapshot_from_manifest(id, &manifest, &exclude),
            );
        }
        match memtables {
            Some(memtables) => {
                in_memory.insert(id, memtables);
            }
            None => {
                in_memory.remove(&id);
            }
        }
    }

    // If we skipped a shard expecting the live writer to supply it, and that
    // writer closed, was peer-fenced, or switched to a different shard before
    // `read_snapshot`, recover the skipped shard read-only under the remaining
    // table budget, then run a final post-recovery poison check before returning.
    if let Some(skipped_id) = skipped_live_shard
        && !live_supplied_skipped_manifest
    {
        if let Some(rec) = dataset
            .recover_mem_wal_shard_read_only(
                skipped_id,
                recovery_options.with_max_resident_bytes(table_budget.saturating_sub(used_bytes)),
            )
            .await?
        {
            upsert_snapshot(
                &mut snapshots,
                snapshot_from_manifest(skipped_id, &rec.manifest, &exclude),
            );
            if let Some(mem) = rec.in_memory {
                in_memory.entry(skipped_id).or_insert(mem);
            }
        }
        writer.check_post_recovery_poison(&details.dir_id).await?;
    }

    Ok((snapshots, in_memory))
}

fn upsert_snapshot(snapshots: &mut Vec<ShardSnapshot>, snapshot: ShardSnapshot) {
    match snapshots.binary_search_by_key(&snapshot.shard_id, |s| s.shard_id) {
        Ok(i) => snapshots[i] = snapshot,
        Err(i) => snapshots.insert(i, snapshot),
    }
}

/// Convert a shard manifest into a read snapshot (current + not-yet-compacted
/// flushed SSTables). SSTable generations at or below the shard's compaction
/// watermark are already in the base table and are skipped.
fn snapshot_from_manifest(
    shard_id: Uuid,
    manifest: &ShardManifest,
    compacted: &HashMap<Uuid, u64>,
) -> ShardSnapshot {
    let mut snapshot = ShardSnapshot::new(shard_id)
        .with_spec_id(manifest.shard_spec_id)
        .with_current_generation(manifest.current_generation);
    let watermark = compacted.get(&shard_id).copied();
    for sstable in &manifest.sstables {
        if watermark.is_some_and(|w| sstable.generation <= w) {
            continue;
        }
        snapshot = snapshot.with_sstable(sstable.generation, sstable.path.clone());
    }
    snapshot
}

/// Columns selected by the query, if an explicit projection was requested.
fn selected_columns(query: &VectorQueryRequest) -> Option<Vec<String>> {
    match &query.base.select {
        Select::Columns(columns) => Some(columns.clone()),
        _ => None,
    }
}

/// Non-negative `Option<usize>` limit/offset as the `Option<i64>` the scanner
/// expects.
fn as_i64(value: Option<usize>) -> Option<i64> {
    value.map(|v| v as i64)
}

/// Build a base `LsmScanner` configured with sources, filter, and projection.
///
/// The filter set here is applied as a prefilter across every arm — plain scan,
/// full-text search, and vector search — since all three terminate on this
/// scanner's `create_plan`.
fn base_scanner(
    dataset: &Dataset,
    dir_id: &str,
    query: &VectorQueryRequest,
    pk_columns: Vec<String>,
    snapshots: Vec<ShardSnapshot>,
    in_memory: HashMap<Uuid, InMemoryMemTables>,
) -> Result<LsmScanner> {
    let mut scanner = LsmScanner::new(Arc::new(dataset.clone()), snapshots, pk_columns)
        .with_mem_wal_dir_id(dir_id);
    for (shard_id, memtables) in in_memory {
        scanner = scanner.with_in_memory_memtables(shard_id, memtables);
    }
    if let Some(columns) = selected_columns(query) {
        let refs: Vec<&str> = columns.iter().map(String::as_str).collect();
        scanner = scanner.project(&refs)?;
    }
    if let Some(filter) = &query.base.filter {
        scanner = match filter {
            QueryFilter::Sql(sql) => {
                // Parse here instead of inside `LsmScanner::filter` so the typed
                // DataFusion `FieldNotFound` error is still available for the
                // same nested-field enrichment used by the ordinary scanner.
                let schema = ArrowSchema::from(dataset.schema());
                let df_schema = schema.clone().to_dfschema().map_err(|error| {
                    enrich_filter_error(error, &schema, "Failed to create DFSchema")
                })?;
                let ctx = SessionContext::new();
                lance_datafusion::udf::register_functions(&ctx);
                let expr = ctx.parse_sql_expr(sql, &df_schema).map_err(|error| {
                    enrich_filter_error(error, &schema, "Failed to parse filter expression")
                })?;
                scanner.filter_expr(resolve_filter_expr(&expr, dataset.schema())?)
            }
            QueryFilter::Datafusion(expr) => {
                scanner.filter_expr(resolve_filter_expr(expr, dataset.schema())?)
            }
            QueryFilter::Substrait(_) => {
                return Err(Error::NotSupported {
                    message: "the MemWAL LSM scanner does not support Substrait filters; set use_rte(false) to read the base table only".to_string(),
                });
            }
        };
    }
    Ok(scanner)
}

fn enrich_filter_error(error: DataFusionError, schema: &ArrowSchema, context: &str) -> Error {
    super::field_not_found_diagnostic(&error, schema).unwrap_or_else(|| Error::InvalidInput {
        message: format!("{context}: {error}"),
    })
}

/// Plain scan: filter / projection / limit over base ∪ SSTables ∪ in-memory.
/// The plain scan applies limit and offset inside the planner.
async fn plain_plan(
    dataset: &Dataset,
    details: &MemWalIndexDetails,
    query: &VectorQueryRequest,
    pk_columns: Vec<String>,
    snapshots: Vec<ShardSnapshot>,
    in_memory: HashMap<Uuid, InMemoryMemTables>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let scanner = base_scanner(
        dataset,
        &details.dir_id,
        query,
        pk_columns,
        snapshots,
        in_memory,
    )?
    .limit(as_i64(query.base.limit), as_i64(query.base.offset))?;
    Ok(scanner.create_plan().await?)
}

/// Full-text search over base ∪ SSTables ∪ in-memory, merged by local BM25 score.
/// The scanner threads the query filter in as a prefilter and pages via limit/offset.
#[allow(clippy::too_many_arguments)]
async fn fts_plan(
    dataset: &Dataset,
    fts: lance_index::scalar::FullTextSearchQuery,
    query: &VectorQueryRequest,
    details: &MemWalIndexDetails,
    pk_columns: Vec<String>,
    snapshots: Vec<ShardSnapshot>,
    in_memory: HashMap<Uuid, InMemoryMemTables>,
    limit: Option<usize>,
    offset: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Pre-check for a lancedb-flavored error; `LsmScanner` also validates the
    // single-column requirement, but without the `use_rte(false)` guidance.
    let columns: Vec<String> = fts.columns().into_iter().collect();
    if columns.len() > 1 {
        return Err(Error::NotSupported {
            message: "the MemWAL LSM scanner full-text search supports a single column; set use_rte(false) to read the base table only".to_string(),
        });
    }
    let column = columns.first().ok_or_else(|| Error::NotSupported {
        message: "the MemWAL LSM scanner full-text search requires an explicit FTS column"
            .to_string(),
    })?;

    // Two ways the fresh tier cannot answer: the spec maintains no FTS index for
    // this column, or a resident MemTable was built before the index joined the
    // set. Either leaves the memtable arm an empty plan
    // (`active_source_can_execute_fts` returns false), so the search silently
    // omits un-compacted documents. Reject rather than mislead.
    if !index_maintained(dataset, column, details, "InvertedIndexDetails").await?
        || !resident_memtables_carry(&in_memory, |memtable| {
            !memtable.index_store.fts_granularities_on(column).is_empty()
        })
    {
        return Err(Error::NotSupported {
            message: format!(
                "the MemWAL LSM scanner full-text search requires the FTS index on '{column}' to be maintained by the write spec (RTEWriteSpec::with_maintained_indexes) and carried by every resident MemTable; otherwise un-compacted documents are omitted. set use_rte(false) to read the base table only"
            ),
        });
    }

    let scanner = base_scanner(
        dataset,
        &details.dir_id,
        query,
        pk_columns,
        snapshots,
        in_memory,
    )?
    .with_overfetch_factor(LSM_OVERFETCH_FACTOR)
    .full_text_search(fts)?
    .limit(as_i64(limit), as_i64(offset))?;
    Ok(scanner.create_plan().await?)
}

/// Whether the spec maintains the index named `name`.
///
/// An unnamed set names nothing and covers everything, so the stored list alone
/// cannot answer this.
fn spec_maintains(details: &MemWalIndexDetails, name: &str) -> bool {
    details.maintain_all_indexes || details.maintained_indexes.iter().any(|n| n == name)
}

/// Whether every resident MemTable carries the index an arm needs.
///
/// The spec is intent; a MemTable built before the index joined the set
/// contributes nothing to an indexed read, so its rows would go missing.
fn resident_memtables_carry(
    in_memory: &HashMap<Uuid, InMemoryMemTables>,
    carries: impl Fn(&InMemoryMemTableRef) -> bool,
) -> bool {
    in_memory
        .values()
        .all(|tables| carries(&tables.active) && tables.frozen.iter().all(&carries))
}

/// Whether an index of `type_url_suffix` covering `column` is in the RTE spec's
/// maintained set. Only a maintained index has its catch-up tracked (so exclusion is
/// gated correctly) and its in-memory arm kept current; an unmaintained base index
/// falls back to the compaction watermark and can drop rows it has not re-indexed.
/// The type must match specifically — a maintained BTree on the same column is not
/// the FTS/vector index the arm relies on.
async fn index_maintained(
    dataset: &Dataset,
    column: &str,
    details: &MemWalIndexDetails,
    type_url_suffix: &str,
) -> Result<bool> {
    use lance::index::DatasetIndexExt;
    let Some(field) = dataset.schema().field(column) else {
        return Ok(false);
    };
    let indices = dataset.load_indices().await?;
    Ok(indices.iter().any(|idx| {
        idx.fields.contains(&field.id)
            && spec_maintains(details, &idx.name)
            && idx
                .index_details
                .as_ref()
                .is_some_and(|d| d.type_url.ends_with(type_url_suffix))
    }))
}

/// Every maintained base index this query relies on, used to gate SSTable
/// exclusion by index catch-up.
///
/// Returns a list because the watermark must be the lowest across every index a
/// query relies on. Today it never holds more than one: `reject_unsupported`
/// refuses hybrid search, so the vector and full-text arms are mutually
/// exclusive.
///
/// The case that is genuinely multi-index -- a vector search with a scalar or
/// bitmap prefilter -- is **not collected yet**. Identifying those needs the
/// planner's chosen indexes, not the columns the filter names, and no Lance API
/// exposes them. Until it does, such a query is gated on its vector index alone.
///
/// Empty for a plain scan, or when no maintained index covers the searched
/// column.
async fn arm_maintained_index_names(
    dataset: &Dataset,
    query: &VectorQueryRequest,
    details: &MemWalIndexDetails,
) -> Result<Vec<String>> {
    use lance::index::DatasetIndexExt;

    // Each arm's searched column, the index-detail type it relies on, and a
    // label for diagnostics — catch-up is taken from the vector/FTS index
    // specifically, not a BTree on the same column.
    let mut arms: Vec<(String, &str, &str)> = Vec::new();
    if !query.query_vector.is_empty() {
        let arrow_schema = ArrowSchema::from(dataset.schema());
        let column = match &query.column {
            Some(column) => column.clone(),
            None => {
                let dim = query.query_vector.first().map(|v| v.len() as i32);
                default_vector_column(&arrow_schema, dim)?
            }
        };
        arms.push((column, "VectorIndexDetails", "vector"));
    }
    if let Some(fts) = &query.base.full_text_search
        && let Some(column) = fts.columns().into_iter().next()
    {
        arms.push((column, "InvertedIndexDetails", "full-text"));
    }
    if arms.is_empty() {
        return Ok(Vec::new());
    }

    let indices = dataset.load_indices().await?;
    let mut names = Vec::with_capacity(arms.len());
    for (column, type_url_suffix, arm) in arms {
        let Some(field) = dataset.schema().field(&column) else {
            continue;
        };
        let segment_names: Vec<String> = indices
            .iter()
            .filter(|idx| {
                idx.fields.contains(&field.id)
                    && idx
                        .index_details
                        .as_ref()
                        .is_some_and(|d| d.type_url.ends_with(type_url_suffix))
            })
            .map(|idx| idx.name.clone())
            .collect();
        if let Some(name) = resolve_single_index(segment_names, details, arm, &column)? {
            names.push(name);
        }
    }
    names.sort();
    names.dedup();
    Ok(names)
}

/// Resolve the single logical index from the names of its matching physical
/// segments. `load_indices` returns one entry per segment, so one logical index can
/// appear multiple times (same name); dedupe by name before counting. Errors when
/// more than one *distinct* index covers the field — the base planner's choice is
/// ambiguous and their catch-up watermarks can diverge, so gating exclusion on the
/// wrong one could drop SSTables the used index has not caught up to. Otherwise
/// returns the name only when it is maintained (else the caller falls back to the
/// compaction watermark).
fn resolve_single_index(
    mut names: Vec<String>,
    details: &MemWalIndexDetails,
    arm: &str,
    column: &str,
) -> Result<Option<String>> {
    names.sort();
    names.dedup();
    if names.len() > 1 {
        return Err(Error::NotSupported {
            message: format!(
                "the MemWAL LSM scanner cannot resolve the {arm} index catch-up watermark for '{column}': it has multiple {arm} indexes; set use_rte(false) to read the base table only"
            ),
        });
    }
    Ok(names
        .into_iter()
        .next()
        .filter(|name| spec_maintains(details, name)))
}

/// Drop the primary-key columns Lance appends internally for dedup when the user's
/// explicit projection did not request them, and drop unrequested auto-projected
/// scoring columns (`_distance` / `_score`) when `disable_scoring_autoprojection` is set.
fn restore_projection(
    plan: Arc<dyn ExecutionPlan>,
    query: &VectorQueryRequest,
    pk_columns: &[String],
    table_schema: &lance_core::datatypes::Schema,
) -> Result<Arc<dyn ExecutionPlan>> {
    let drop_distance = query.base.disable_scoring_autoprojection
        && !query.query_vector.is_empty()
        && table_schema.field("_distance").is_none();
    let drop_score = query.base.disable_scoring_autoprojection
        && query.base.full_text_search.is_some()
        && table_schema.field("_score").is_none();

    let schema = plan.schema();
    let keep: Vec<(Arc<dyn PhysicalExpr>, String)> = match &query.base.select {
        Select::Columns(selected) => schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| {
                let name = f.name();
                if selects_top_level(selected, |column| column == name) {
                    return true;
                }
                let is_leaked_pk = pk_columns.iter().any(|pk| pk == name);
                let is_unrequested_scoring =
                    (drop_distance && name == "_distance") || (drop_score && name == "_score");
                !is_leaked_pk && !is_unrequested_scoring
            })
            .map(|(i, f)| {
                (
                    Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>,
                    f.name().clone(),
                )
            })
            .collect(),
        Select::All if drop_distance || drop_score => schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| {
                !(drop_distance && f.name() == "_distance") && !(drop_score && f.name() == "_score")
            })
            .map(|(i, f)| {
                (
                    Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>,
                    f.name().clone(),
                )
            })
            .collect(),
        _ => return Ok(plan),
    };
    if keep.len() == schema.fields().len() {
        return Ok(plan);
    }
    Ok(Arc::new(ProjectionExec::try_new(keep, plan)?))
}

/// Vector (ANN) search over base ∪ SSTables ∪ in-memory, routed through the same
/// [`LsmScanner`] as the other arms so the query filter is applied as a prefilter.
///
/// Note: the base and SSTable arms use `fast_search` (indexed data only), so a
/// base-table row not covered by a vector index is invisible here — it surfaces
/// only via the memtable or `use_rte(false)`.
#[allow(clippy::too_many_arguments)]
async fn vector_plan(
    dataset: &Dataset,
    query: &VectorQueryRequest,
    details: &MemWalIndexDetails,
    pk_columns: Vec<String>,
    snapshots: Vec<ShardSnapshot>,
    in_memory: HashMap<Uuid, InMemoryMemTables>,
    limit: Option<usize>,
    offset: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let query_vector = query
        .query_vector
        .first()
        .cloned()
        .ok_or_else(|| Error::InvalidInput {
            message: "vector search requires a query vector".to_string(),
        })?;

    let arrow_schema = ArrowSchema::from(dataset.schema());
    let column = match &query.column {
        Some(column) => column.clone(),
        None => default_vector_column(&arrow_schema, Some(query_vector.len() as i32))?,
    };

    // The base arm relies on the column's vector index (`fast_search`). Unmaintained,
    // its catch-up is untracked and exclusion falls back to the compaction watermark,
    // dropping compacted SSTables the lagging base index has not re-indexed.
    // Reject rather than silently omit rows, mirroring the FTS arm.
    // A resident MemTable needs no index of its own: one that cannot answer
    // compares every row.
    if !index_maintained(dataset, &column, details, "VectorIndexDetails").await? {
        return Err(Error::NotSupported {
            message: format!(
                "the MemWAL LSM scanner requires the vector index on '{column}' to be maintained by the write spec (RTEWriteSpec::with_maintained_indexes); otherwise compacted rows not yet re-indexed are omitted. set use_rte(false) to read the base table only"
            ),
        });
    }

    // The LSM vector planner is Float32-only; reject binary (uint8) vectors with a
    // clear error rather than failing deep in the planner.
    if is_binary_vector_column(&arrow_schema, &column) {
        return Err(Error::NotSupported {
            message: "the MemWAL LSM scanner does not support binary (uint8) vector search; set use_rte(false) to read the base table only".to_string(),
        });
    }

    let distance_type = resolve_distance_type(dataset, query, &column).await?;

    // `nearest` takes a flat query vector and builds the fixed-size list itself.
    // Guard `k` to at least 1 so a degenerate `limit(0)` is trimmed by `limit`
    // below rather than rejected by `nearest`.
    let k = limit.unwrap_or(DEFAULT_TOP_K).max(1);
    let mut scanner = base_scanner(
        dataset,
        &details.dir_id,
        query,
        pk_columns,
        snapshots,
        in_memory,
    )?
    .with_overfetch_factor(LSM_OVERFETCH_FACTOR)
    .nearest(&column, query_vector.as_ref(), k)?
    .distance_metric(distance_type.into());
    if let Some(nprobes) = query.nprobes {
        scanner = if query.maximum_nprobes == Some(0) {
            scanner.minimum_nprobes(nprobes)
        } else {
            scanner.nprobes(nprobes)
        };
    }
    if let Some(minimum_nprobes) = query.minimum_nprobes {
        scanner = scanner.minimum_nprobes(minimum_nprobes);
    }
    if let Some(maximum_nprobes) = query.maximum_nprobes.filter(|nprobes| *nprobes != 0) {
        scanner = scanner.maximum_nprobes(maximum_nprobes);
    }
    if let Some(refine_factor) = query.refine_factor {
        scanner = scanner.refine(refine_factor);
    }
    scanner = scanner.limit(as_i64(limit), as_i64(offset))?;
    Ok(scanner.create_plan().await?)
}

/// Whether `column` stores binary (uint8) vectors, which the LSM vector planner
/// does not support.
fn is_binary_vector_column(schema: &ArrowSchema, column: &str) -> bool {
    matches!(
        schema.field_with_name(column).map(|f| f.data_type()),
        Ok(DataType::FixedSizeList(field, _)) if matches!(field.data_type(), DataType::UInt8)
    )
}

/// Resolve the distance metric for the vector arm: the explicit query metric if
/// set, else the metric of the column's vector index, else L2.
async fn resolve_distance_type(
    dataset: &Dataset,
    query: &VectorQueryRequest,
    column: &str,
) -> Result<DistanceType> {
    if let Some(dt) = query.distance_type {
        return Ok(dt);
    }
    // Inherit the column's vector-index metric so cross-source distances match
    // the metric the maintained memtable index was built with.
    use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};
    use lance_index::metrics::NoOpMetricsCollector;
    let field = dataset.schema().field(column);
    if let Some(field) = field {
        let indices = dataset.load_indices().await?;
        for index in indices.iter() {
            if index.fields.contains(&field.id)
                && let Ok(vector_index) = dataset
                    .open_vector_index(column, &index.uuid, &NoOpMetricsCollector)
                    .await
            {
                return Ok(vector_index.metric_type().into());
            }
        }
    }
    Ok(DistanceType::L2)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance_index::mem_wal::{CompactedSsTable, IndexCatchupProgress};

    #[test]
    fn search_effort_is_not_silently_ignored() {
        let query = VectorQueryRequest {
            query_vector: vec![Arc::new(arrow_array::Float32Array::from(vec![1.0, 0.0]))],
            search_effort: Some(0.5),
            ..Default::default()
        };
        assert!(
            matches!(reject_unsupported(&query), Err(Error::NotSupported { message })
            if message.contains("search_effort") && message.contains("un-compacted RTE"))
        );
    }

    #[test]
    fn query_parallelism_is_not_silently_ignored() {
        let query = VectorQueryRequest {
            query_vector: vec![Arc::new(arrow_array::Float32Array::from(vec![1.0, 0.0]))],
            query_parallelism: Some(4),
            ..Default::default()
        };
        assert!(
            matches!(reject_unsupported(&query), Err(Error::NotSupported { message })
            if message.contains("query_parallelism"))
        );
    }

    #[test]
    fn resident_fts_check_distinguishes_columns() {
        use arrow_schema::Field;
        use lance::dataset::mem_wal::index::{IndexStore, MemIndexSpec};

        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, true),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
                true,
            ),
        ]);
        let schema = lance_core::datatypes::Schema::try_from(&schema).unwrap();
        let specs = vec![
            MemIndexSpec::btree("id_idx", 0, "id"),
            MemIndexSpec::fts("text_idx", 1, "text"),
            MemIndexSpec::hnsw(
                "vector_idx",
                2,
                "vector",
                lance_linalg::distance::DistanceType::Cosine,
            ),
        ];
        let store = IndexStore::from_specs(&specs, &schema, 1_000, 16).unwrap();
        assert!(!store.fts_granularities_on("text").is_empty());
        for column in ["id", "vector", "missing"] {
            assert!(store.fts_granularities_on(column).is_empty());
        }
        let empty = IndexStore::from_specs(&[], &schema, 1_000, 16).unwrap();
        assert!(empty.fts_granularities_on("text").is_empty());
    }

    #[test]
    fn exclusion_watermark_gates_on_lagging_index_catchup() {
        let shard = Uuid::from_u128(1);
        let details = MemWalIndexDetails {
            // Compaction has drained SSTables through generation 5 into the base table...
            compacted_sstables: vec![CompactedSsTable::new(shard, 5)],
            // ...but the FTS index has only caught up through generation 2.
            index_catchup: vec![IndexCatchupProgress::new(
                "fts_idx".to_string(),
                vec![CompactedSsTable::new(shard, 2)],
            )],
            maintained_indexes: vec!["fts_idx".to_string()],
            ..Default::default()
        };

        // Plain scan: drop every compacted generation (through 5).
        assert_eq!(exclusion_watermarks(&details, &[]).get(&shard), Some(&5));

        // FTS arm with a lagging index: exclusion is capped at the index catch-up
        // (2), so SSTable generations 3..=5 are retained until the index covers
        // them — otherwise those documents would silently vanish from FTS results.
        assert_eq!(
            exclusion_watermarks(&details, &["fts_idx".to_string()]).get(&shard),
            Some(&2)
        );

        // An index absent from index_catchup is *not* known to hold these rows,
        // so nothing may be excluded and every generation stays readable from
        // its SSTable. An indexed query against an index that has not caught up
        // must not silently lose rows.
        assert_eq!(
            exclusion_watermarks(&details, &["untracked_idx".to_string()]).get(&shard),
            Some(&0)
        );

        // One missing entry is enough to hold everything back, even alongside an
        // index that has caught up.
        let mixed = vec!["fts_idx".to_string(), "untracked_idx".to_string()];
        assert_eq!(exclusion_watermarks(&details, &mixed).get(&shard), Some(&0));
    }

    /// A hybrid search reads a vector and a full-text index, and either may lag.
    /// Retaining to the lower of the two is what keeps both arms complete;
    /// gating on one alone would drop SSTables the other has not indexed.
    #[test]
    fn exclusion_watermark_takes_the_minimum_across_every_index_used() {
        let shard = Uuid::from_u128(1);
        let details = MemWalIndexDetails {
            compacted_sstables: vec![CompactedSsTable::new(shard, 9)],
            index_catchup: vec![
                IndexCatchupProgress::new(
                    "vec_idx".to_string(),
                    vec![CompactedSsTable::new(shard, 7)],
                ),
                IndexCatchupProgress::new(
                    "fts_idx".to_string(),
                    vec![CompactedSsTable::new(shard, 4)],
                ),
            ],
            maintained_indexes: vec!["vec_idx".to_string(), "fts_idx".to_string()],
            ..Default::default()
        };

        // Each index alone stops at its own catch-up.
        assert_eq!(
            exclusion_watermarks(&details, &["vec_idx".to_string()]).get(&shard),
            Some(&7)
        );
        assert_eq!(
            exclusion_watermarks(&details, &["fts_idx".to_string()]).get(&shard),
            Some(&4)
        );

        // Used together, the lower one governs regardless of order.
        let both = ["vec_idx".to_string(), "fts_idx".to_string()];
        assert_eq!(exclusion_watermarks(&details, &both).get(&shard), Some(&4));
        let reversed = ["fts_idx".to_string(), "vec_idx".to_string()];
        assert_eq!(
            exclusion_watermarks(&details, &reversed).get(&shard),
            Some(&4)
        );
    }

    /// An index with no catch-up entry is not known to hold these rows, so it
    /// retains everything -- it is never widened by a tracked sibling that has
    /// caught up further.
    #[test]
    fn an_untracked_index_retains_everything() {
        let shard = Uuid::from_u128(1);
        let details = MemWalIndexDetails {
            compacted_sstables: vec![CompactedSsTable::new(shard, 9)],
            index_catchup: vec![IndexCatchupProgress::new(
                "fts_idx".to_string(),
                vec![CompactedSsTable::new(shard, 4)],
            )],
            maintained_indexes: vec!["fts_idx".to_string(), "untracked_idx".to_string()],
            ..Default::default()
        };

        let both = ["fts_idx".to_string(), "untracked_idx".to_string()];
        assert_eq!(exclusion_watermarks(&details, &both).get(&shard), Some(&0));

        // The tracked sibling still caps on its own.
        assert_eq!(
            exclusion_watermarks(&details, &["fts_idx".to_string()]).get(&shard),
            Some(&4)
        );
    }

    #[test]
    fn resolve_single_index_dedupes_segments() {
        let maintained = MemWalIndexDetails {
            maintained_indexes: vec!["fts_idx".to_string()],
            ..Default::default()
        };
        // Two physical segments of ONE logical index must not count as "multiple".
        assert_eq!(
            resolve_single_index(
                vec!["fts_idx".to_string(), "fts_idx".to_string()],
                &maintained,
                "full-text",
                "text"
            )
            .unwrap(),
            Some("fts_idx".to_string())
        );
        // Two distinct indexes on the field are ambiguous → error.
        assert!(
            resolve_single_index(
                vec!["fts_a".to_string(), "fts_b".to_string()],
                &maintained,
                "full-text",
                "text"
            )
            .is_err()
        );
        // A single unmaintained index resolves to None (compaction-watermark fallback).
        assert_eq!(
            resolve_single_index(vec!["other".to_string()], &maintained, "full-text", "text")
                .unwrap(),
            None
        );
    }

    /// A spec that maintains every index names none of them, so the stored list
    /// is empty while every index on the table is in fact maintained. Reading
    /// the list alone would refuse the read path on the default spec.
    #[test]
    fn an_unnamed_set_maintains_every_index() {
        let all = MemWalIndexDetails {
            maintained_indexes: Vec::new(),
            maintain_all_indexes: true,
            ..Default::default()
        };
        assert!(spec_maintains(&all, "fts_idx"));
        assert_eq!(
            resolve_single_index(vec!["fts_idx".to_string()], &all, "full-text", "text").unwrap(),
            Some("fts_idx".to_string()),
        );

        // The same empty list without the flag maintains nothing.
        let none = MemWalIndexDetails {
            maintained_indexes: Vec::new(),
            maintain_all_indexes: false,
            ..Default::default()
        };
        assert!(!spec_maintains(&none, "fts_idx"));
        assert_eq!(
            resolve_single_index(vec!["fts_idx".to_string()], &none, "full-text", "text").unwrap(),
            None,
        );
    }

    #[tokio::test]
    async fn filters_compare_float32_columns_in_float32_on_rte_queries() {
        use arrow_array::{Float32Array, Int32Array, RecordBatch};
        use arrow_schema::Field;
        use futures::TryStreamExt;

        use crate::connect;
        use crate::expr::{col, lit};
        use crate::query::{ExecutableQuery, QueryBase};
        use crate::table::RTEWriteSpec;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("c", DataType::Float32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2])),
                Arc::new(Float32Array::from(vec![0.1, 0.3, 0.9])),
            ],
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db.create_table("items", batch).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        for query in [
            table.query().only_if("c > 0.3"),
            table.query().only_if_expr(col("c").gt(lit(0.3))),
        ] {
            let stream = query.execute().await.unwrap();
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, 1);
        }
    }

    #[tokio::test]
    async fn count_rows_includes_rows_that_are_not_in_the_base_table() {
        use arrow_array::{RecordBatch, RecordBatchIterator, record_batch};
        use arrow_schema::Field;

        use crate::Table;
        use crate::connect;
        use crate::table::RTEWriteSpec;

        async fn check(table: &Table, stage: &str, total: usize, with_v_1: usize) {
            let filter = || Some("v = 1".to_string());
            assert_eq!(table.count_rows(None).await.unwrap(), total, "{stage}");
            assert_eq!(
                table.count_rows(filter()).await.unwrap(),
                with_v_1,
                "{stage}"
            );
            // The data loader plans on the base table, which still has 3 rows.
            assert_eq!(
                table
                    .count_base_rows(None, crate::table::CountRowsOptions::default())
                    .await
                    .unwrap(),
                3,
                "{stage}"
            );
            let base = table
                .count_base_rows(filter(), crate::table::CountRowsOptions::default())
                .await
                .unwrap();
            assert_eq!(base, 3, "{stage}");
        }

        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        // The primary key column must not be nullable.
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
        ]));
        let batch = record_batch!(("id", Int32, [1, 2, 3]), ("v", Int32, [1, 1, 1])).unwrap();
        let batch = RecordBatch::try_new(schema, batch.columns().to_vec()).unwrap();
        let table = db.create_table("items", batch).execute().await.unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        check(&table, "nothing written", 3, 3).await;

        // 3 replaces a base row, 4 and 5 are new.
        let batch = record_batch!(("id", Int32, [3, 4, 5]), ("v", Int32, [2, 2, 1])).unwrap();
        let schema = batch.schema();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge
            .execute(Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
            .await
            .unwrap();
        check(&table, "upsert", 5, 3).await;

        table.delete("id IN (1, 4)").await.unwrap();
        check(&table, "delete", 3, 2).await;

        table.close_rte_writers().await.unwrap();
        check(&table, "flushed", 3, 2).await;

        // A checked-out version has only the base rows.
        let version = table.version().await.unwrap();
        table.checkout(version).await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
        let filter = Some("v = 1".to_string());
        assert_eq!(table.count_rows(filter).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn disable_scoring_autoprojection_is_honored_on_rte_queries() {
        use arrow_array::{FixedSizeListArray, Int32Array, RecordBatch, StringArray};
        use arrow_schema::Field;
        use futures::TryStreamExt;
        use lance_index::scalar::FullTextSearchQuery;

        use crate::connect;
        use crate::index::Index;
        use crate::query::{ExecutableQuery, HasQuery, QueryBase, Select};
        use crate::table::RTEWriteSpec;

        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
        ]));
        let vectors = FixedSizeListArray::from_iter_primitive::<
            arrow_array::types::Float32Type,
            _,
            _,
        >((0..8).map(|i| Some(vec![Some(i as f32), Some(0.0)])), 2);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..8)),
                Arc::new(StringArray::from_iter_values(
                    (0..8).map(|i| format!("doc {i} alpha")),
                )),
                Arc::new(vectors),
            ],
        )
        .unwrap();

        let table = db.create_table("items", batch).execute().await.unwrap();
        table
            .create_index(&["text"], Index::FTS(Default::default()))
            .execute()
            .await
            .unwrap();
        table
            .create_index(&["vector"], Index::IvfFlat(Default::default()))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        // Vector search with Select::Columns and disable_scoring_autoprojection
        let mut vec_query = table
            .vector_search(&[1.0_f32, 0.0])
            .unwrap()
            .select(Select::columns(&["text"]))
            .limit(3);
        vec_query.mut_query().disable_scoring_autoprojection = true;
        let vec_batches: Vec<RecordBatch> = vec_query
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(!vec_batches.is_empty());
        let vec_schema = vec_batches[0].schema();
        let vec_cols: Vec<&str> = vec_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(vec_cols, vec!["text"]);

        // FTS search with Select::Columns and disable_scoring_autoprojection
        let mut fts_query = table
            .query()
            .full_text_search(
                FullTextSearchQuery::new("alpha".to_string())
                    .with_column("text".to_string())
                    .unwrap(),
            )
            .select(Select::columns(&["text"]))
            .limit(3);
        fts_query.mut_query().disable_scoring_autoprojection = true;
        let fts_batches: Vec<RecordBatch> = fts_query
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(!fts_batches.is_empty());
        let fts_schema = fts_batches[0].schema();
        let fts_cols: Vec<&str> = fts_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(fts_cols, vec!["text"]);

        // Explicit _distance selection still works when disable_scoring_autoprojection is set.
        let mut explicit_vec = table
            .vector_search(&[1.0_f32, 0.0])
            .unwrap()
            .select(Select::columns(&["text", "_distance"]))
            .limit(3);
        explicit_vec.mut_query().disable_scoring_autoprojection = true;
        let explicit_batches: Vec<RecordBatch> = explicit_vec
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let explicit_schema = explicit_batches[0].schema();
        let explicit_cols: Vec<&str> = explicit_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(explicit_cols, vec!["text", "_distance"]);

        // Select::All with disable_scoring_autoprojection omits _distance / _score.
        let mut all_vec = table.vector_search(&[1.0_f32, 0.0]).unwrap().limit(3);
        all_vec.mut_query().disable_scoring_autoprojection = true;
        let all_batches: Vec<RecordBatch> = all_vec
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let all_schema = all_batches[0].schema();
        assert!(all_schema.field_with_name("_distance").is_err());

        // Backtick-quoted _score still survives when explicitly selected with opt-out.
        let mut quoted_fts = table
            .query()
            .full_text_search(
                FullTextSearchQuery::new("alpha".to_string())
                    .with_column("text".to_string())
                    .unwrap(),
            )
            .select(Select::columns(&["text", "`_score`"]))
            .limit(3);
        quoted_fts.mut_query().disable_scoring_autoprojection = true;
        let quoted_batches: Vec<RecordBatch> = quoted_fts
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let quoted_schema = quoted_batches[0].schema();
        let quoted_cols: Vec<&str> = quoted_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(quoted_cols, vec!["text", "_score"]);
    }

    #[test]
    fn nested_projection_and_doc_index_survive_scoring_suppression() {
        use crate::query::QueryRequest;
        use arrow_schema::Field;
        use datafusion_physical_plan::empty::EmptyExec;
        use lance_index::scalar::FullTextSearchQuery;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "meta",
                DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
                true,
            ),
            Field::new("_doc_index", DataType::UInt32, true),
            Field::new("_score", DataType::Float32, true),
        ]));
        let table_schema = lance_core::datatypes::Schema::try_from(&ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "meta",
                DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
                true,
            ),
        ]))
        .unwrap();
        let query = VectorQueryRequest {
            base: QueryRequest {
                select: Select::columns(&["meta.a"]),
                full_text_search: Some(FullTextSearchQuery::new("alpha".to_string())),
                disable_scoring_autoprojection: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let plan = restore_projection(
            Arc::new(EmptyExec::new(schema)),
            &query,
            &["id".into()],
            &table_schema,
        )
        .unwrap();
        let out_schema = plan.schema();
        let cols: Vec<&str> = out_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(cols, vec!["meta", "_doc_index"]);
    }
}

#[cfg(test)]
mod manifest_io_tests;

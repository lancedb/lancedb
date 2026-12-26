// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::error::Result;

use super::{RTEStats, Table, TableOverrides, checkpoint};

/// Specification enabling the realtime engine (RTE), which routes
/// `merge_insert` through Lance's MemWAL LSM-style write path.
///
/// Construct via [`RTEWriteSpec::bucket`], [`RTEWriteSpec::identity`], or
/// [`RTEWriteSpec::unsharded`], then optionally chain
/// [`RTEWriteSpec::with_maintained_indexes`] (indexes the RTE keeps up to
/// date) and [`RTEWriteSpec::with_writer_config_defaults`] (default
/// `ShardWriter` configuration recorded in the MemWAL index).
///
/// A fresh spec maintains every index on the table, including ones created
/// after it is installed.
///
/// Install a spec with [`super::Table::enable_rte`] and remove it with
/// [`super::Table::disable_rte`]. The actual `merge_insert` dispatch
/// onto the RTE writer is a follow-up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RTEWriteSpec {
    /// Hash-bucket sharding by a scalar column.
    ///
    /// `column` must be a non-nested column with a supported scalar type.
    /// `num_buckets` must be in `[1, 1024]`.
    /// Iceberg-compatible Murmur3-x86-32 (seed 0) is used so each row's
    /// `bucket(column, num_buckets)` value is stable across processes.
    Bucket {
        column: String,
        num_buckets: u32,
        /// Indexes the RTE maintains in-memory as rows are appended.
        ///
        /// `None` means every index the table has, including ones created
        /// later. `Some([])` maintains nothing.
        maintained_indexes: Option<Vec<String>>,
        /// Default `ShardWriter` configuration recorded in the MemWAL index.
        writer_config_defaults: HashMap<String, String>,
    },
    /// Identity sharding — shard by the raw value of `column`.
    ///
    /// Use this when the data is already partitioned by `column`; each
    /// distinct value of `column` becomes its own shard.
    Identity {
        column: String,
        /// Indexes the RTE maintains in-memory as rows are appended.
        ///
        /// `None` means every index the table has, including ones created
        /// later. `Some([])` maintains nothing.
        maintained_indexes: Option<Vec<String>>,
        /// Default `ShardWriter` configuration recorded in the MemWAL index.
        writer_config_defaults: HashMap<String, String>,
    },
    /// No sharding — every `merge_insert` call writes to a single RTE shard.
    Unsharded {
        /// Indexes the RTE maintains in-memory as rows are appended.
        ///
        /// `None` means every index the table has, including ones created
        /// later. `Some([])` maintains nothing.
        maintained_indexes: Option<Vec<String>>,
        /// Default `ShardWriter` configuration recorded in the MemWAL index.
        writer_config_defaults: HashMap<String, String>,
    },
}

impl RTEWriteSpec {
    /// Construct a hash-bucket sharding spec maintaining every index on the table.
    pub fn bucket(column: impl Into<String>, num_buckets: u32) -> Self {
        Self::Bucket {
            column: column.into(),
            num_buckets,
            maintained_indexes: None,
            writer_config_defaults: HashMap::new(),
        }
    }

    /// Construct an identity-sharding spec (shard by the raw value of
    /// `column`) maintaining every index on the table.
    ///
    /// `column` must be a deterministic function of the unenforced primary
    /// key: every row with a given primary key must always produce the same
    /// `column` value. RTE dedups upserts by primary key but tracks
    /// SSTables per shard, so if the same key is written with two
    /// different `column` values its versions land in different shards and a
    /// stale value can win. Typically `column` is the primary key itself, or
    /// a stable attribute of it (e.g. a tenant id).
    pub fn identity(column: impl Into<String>) -> Self {
        Self::Identity {
            column: column.into(),
            maintained_indexes: None,
            writer_config_defaults: HashMap::new(),
        }
    }

    /// Construct an unsharded spec maintaining every index on the table.
    pub fn unsharded() -> Self {
        Self::Unsharded {
            maintained_indexes: None,
            writer_config_defaults: HashMap::new(),
        }
    }

    /// Set which indexes the RTE maintains.
    ///
    /// `None` (the default) is every index on the table, re-read as the table
    /// changes, so an index created later is maintained too; one of a kind the
    /// RTE cannot mirror is skipped rather than failing the table. A list is
    /// verbatim: each name must already exist and be maintainable, and an empty
    /// list maintains nothing. The maintainable kinds are Lance's built-ins plus
    /// any added with [`super::NativeTable::set_mem_index_registry`].
    ///
    /// ```
    /// # use lancedb::table::RTEWriteSpec;
    /// // Every index the table has, now and later:
    /// RTEWriteSpec::unsharded().with_maintained_indexes(None);
    /// // Exactly these:
    /// RTEWriteSpec::unsharded().with_maintained_indexes(vec!["id_idx".to_string()]);
    /// // None at all:
    /// RTEWriteSpec::unsharded().with_maintained_indexes(Vec::new());
    /// ```
    pub fn with_maintained_indexes(mut self, indexes: impl Into<Option<Vec<String>>>) -> Self {
        let indexes = indexes.into();
        match &mut self {
            Self::Bucket {
                maintained_indexes, ..
            }
            | Self::Identity {
                maintained_indexes, ..
            }
            | Self::Unsharded {
                maintained_indexes, ..
            } => *maintained_indexes = indexes,
        }
        self
    }

    /// Replace the default `ShardWriter` configuration recorded in the RTE
    /// index, so every writer starts from the same defaults. Keys are
    /// `ShardWriter` config field names (`Duration` knobs use a `_ms` suffix);
    /// values are their string encodings.
    ///
    /// If the writer rejects `max_wal_flush_interval_ms`, omit the key for the
    /// 100 ms default or set it to an integer string in `1..=60_000` ms.
    /// The timer is required even when `durable_write` is false.
    pub fn with_writer_config_defaults<I, K, V>(mut self, defaults: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let m: HashMap<String, String> = defaults
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        match &mut self {
            Self::Bucket {
                writer_config_defaults,
                ..
            }
            | Self::Identity {
                writer_config_defaults,
                ..
            }
            | Self::Unsharded {
                writer_config_defaults,
                ..
            } => *writer_config_defaults = m,
        }
        self
    }

    /// Borrow the list of index names this spec asks RTE to maintain, or
    /// `None` when it asks for every index on the table.
    pub fn maintained_indexes(&self) -> Option<&[String]> {
        match self {
            Self::Bucket {
                maintained_indexes, ..
            }
            | Self::Identity {
                maintained_indexes, ..
            }
            | Self::Unsharded {
                maintained_indexes, ..
            } => maintained_indexes.as_deref(),
        }
    }

    /// Borrow the default `ShardWriter` configuration recorded by this spec.
    pub fn writer_config_defaults(&self) -> &HashMap<String, String> {
        match self {
            Self::Bucket {
                writer_config_defaults,
                ..
            }
            | Self::Identity {
                writer_config_defaults,
                ..
            }
            | Self::Unsharded {
                writer_config_defaults,
                ..
            } => writer_config_defaults,
        }
    }
}

impl Table {
    /// Install an [`RTEWriteSpec`] on this table, selecting Lance's MemWAL
    /// LSM-style write path for future `merge_insert` calls.
    ///
    /// [`RTEWriteSpec`] chooses one of three sharding strategies:
    ///
    /// - [`RTEWriteSpec::bucket`] — hash-bucket writes by a scalar column.
    /// - [`RTEWriteSpec::identity`] — shard by the raw value of a scalar column.
    /// - [`RTEWriteSpec::unsharded`] — route every write to a single shard.
    ///
    /// Every spec requires the table to declare an unenforced primary key
    /// ([`Table::set_unenforced_primary_key`]); otherwise this fails.
    ///
    /// A table carries one spec: this fails while one is installed, since the
    /// SSTables already written were homed under it.
    /// [`Table::disable_rte`] removes one.
    ///
    /// # Example
    ///
    /// ```
    /// # use lancedb::table::{RTEWriteSpec, Table};
    /// # async fn example(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// table
    ///     .enable_rte(
    ///         RTEWriteSpec::bucket("id", 16).with_maintained_indexes(vec!["id_idx".to_string()]),
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn enable_rte(&self, spec: RTEWriteSpec) -> Result<()> {
        self.inner.enable_rte(spec).await
    }

    /// Remove the [`RTEWriteSpec`] from this table, reverting to the standard
    /// `merge_insert` write path.
    ///
    /// Errors if no spec is currently set, or if the RTE still holds rows that
    /// have not been merged into the base table, since removing it would drop
    /// them.
    pub async fn disable_rte(&self) -> Result<()> {
        self.inner.disable_rte().await
    }

    /// Read the [`RTEWriteSpec`] currently installed on this table.
    ///
    /// `Ok(None)` means the RTE write path is not enabled at all — no spec has
    /// been set, or one was removed with [`Table::disable_rte`]. That
    /// is a different answer from a spec whose
    /// [`RTEWriteSpec::maintained_indexes`] is `None`, which is an installed
    /// spec selecting indexes automatically.
    ///
    /// The spec read back is the one that was installed, selection included:
    /// `None` maintains every supported index the table has now or gains
    /// later, `[]` maintains none, and a non-empty list maintains exactly
    /// those. All three round-trip.
    ///
    /// # Example
    ///
    /// ```
    /// # use lancedb::table::Table;
    /// # async fn example(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// if let Some(spec) = table.get_rte_spec().await? {
    ///     println!("RTE write path enabled: {:?}", spec);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_rte_spec(&self) -> Result<Option<RTEWriteSpec>> {
        self.inner.get_rte_spec().await
    }

    /// Read Enterprise table overrides for this table.
    ///
    /// Table overrides configure Enterprise-managed background behavior such as
    /// automatic compaction, cleanup, and reindex execution. Local tables return
    /// `NotSupported` because they do not have an Enterprise background planner
    /// consuming these overrides.
    pub async fn get_table_overrides(&self) -> Result<TableOverrides> {
        self.inner.get_table_overrides().await
    }

    /// Merge Enterprise table overrides into the current stored overrides.
    ///
    /// Fetches the current overrides, recursively merges nested objects locally,
    /// then sends the complete replacement using REST PUT. Other values replace
    /// existing values; unrelated fields from the read snapshot are preserved.
    /// This read-modify-write is not atomic: concurrent edits can be overwritten,
    /// even to unrelated fields. Coordinate writers when concurrent edits must
    /// be preserved. An empty update only reads and returns the current overrides.
    ///
    /// Unlike this SDK method, CLI `set` and REST PUT replace the overrides object
    /// without merging. Use [`Self::reset_table_overrides`] to clear all overrides.
    /// Supported only on remote Enterprise tables.
    pub async fn update_table_overrides(
        &self,
        overrides: TableOverrides,
    ) -> Result<TableOverrides> {
        self.inner.update_table_overrides(overrides).await
    }

    /// Clear Enterprise table overrides for this table.
    pub async fn reset_table_overrides(&self) -> Result<TableOverrides> {
        self.inner.reset_table_overrides().await
    }

    /// Converge this table's RTE write path into its base table.
    ///
    /// This operation is available on LanceDB Enterprise tables only.
    ///
    /// One `flush` to freeze every memtable into an SSTable, then compaction triggers
    /// until every generation that existed at that moment has reached base.
    /// The loop runs client-side, reading progress from `get_rte_stats`, so
    /// there is no held socket and nothing to reconcile if you drop this
    /// future partway through.
    ///
    /// **Best-effort.** Generations created *after* the opening flush are
    /// deliberately not waited on — that is what lets this terminate on a
    /// table taking writes. Idempotent and safe on a cadence: an
    /// already-converged table costs two round trips and triggers nothing.
    ///
    /// A supporting Enterprise server reports repeated terminal compaction
    /// failures for a pending target. Queued jobs, index catch-up and servers
    /// without failure evidence continue polling. Wrap this in
    /// `tokio::time::timeout` if you need a wall-clock bound.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use lancedb::Table;
    /// # async fn example(table: &Table) -> Result<(), Box<dyn std::error::Error>> {
    /// let before = table.get_rte_stats(false).await?;
    /// table.checkpoint_rte().await?;
    /// let after = table.get_rte_stats(false).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn checkpoint_rte(&self) -> Result<()> {
        checkpoint::checkpoint_rte(self).await
    }

    /// Freeze every table shard's active memtable into an SSTable without touching the
    /// base table.
    ///
    /// This operation is available on LanceDB Enterprise tables only.
    ///
    /// Independently useful: flushing makes memtable rows readable from an SSTable at
    /// a lower per-query cost. On a node that has not claimed this table it
    /// claims it and replays the WAL log first — reporting "nothing to flush"
    /// without replaying would lie about durable data.
    pub async fn flush_rte(&self) -> Result<()> {
        self.inner.flush_rte().await
    }

    /// Run one bounded SSTable compaction pass per table shard, reporting what
    /// it merged and what is left.
    ///
    /// This operation is available on LanceDB Enterprise tables only.
    ///
    /// One pass, not convergence: that bounds each request's cost and gives a
    /// caller driving its own cadence a progress signal per round trip.
    pub async fn compact_rte(&self) -> Result<()> {
        self.inner.compact_rte().await
    }

    /// Read live per-table-shard RTE state.
    ///
    /// This operation is available on LanceDB Enterprise tables only.
    ///
    /// Answers "how far behind is my fresh tier", "which table shard is hot", and
    /// "why is my fresh-tier vector search brute-force". Mutates no table
    /// state, though on a node that has not claimed this table it claims it,
    /// exactly as a read would.
    ///
    /// `include_sstable_rows` reports a row count per SSTable. Off by
    /// default: each count opens an uncached Lance dataset, and
    /// `checkpoint_rte` polls this needing only generation numbers.
    ///
    /// `Ok(None)` only when the RTE write path is not enabled, matching
    /// [`Table::get_rte_spec`]. Stats is fresh-tier only, so with the
    /// WAL off there is no manifest to report and a struct of zeros would
    /// read as measurements.
    ///
    /// Use [`Table::checkpoint_rte`] to wait for a fixed set of SSTables to
    /// drain and receive supported compaction diagnostics.
    pub async fn get_rte_stats(&self, include_sstable_rows: bool) -> Result<Option<RTEStats>> {
        self.inner.get_rte_stats(include_sstable_rows).await
    }

    /// Drain and close any cached RTE shard writers held for this table.
    ///
    /// When an [`RTEWriteSpec`] is installed, `merge_insert` opens RTE shard
    /// writers and caches them for reuse across calls. This closes them,
    /// flushing pending data; writers reopen lazily on the next `merge_insert`.
    /// It is a no-op when no writers are cached.
    pub async fn close_rte_writers(&self) -> Result<()> {
        self.inner.close_rte_writers().await
    }
}

#[cfg(test)]
mod tests {
    use super::RTEWriteSpec;

    #[test]
    fn test_rte_write_spec_builders_and_serde() {
        let bucket = RTEWriteSpec::bucket("id", 16)
            .with_maintained_indexes(vec!["id_idx".to_string()])
            .with_writer_config_defaults([("durable_write", "false")]);
        assert_eq!(
            bucket.maintained_indexes(),
            Some(&["id_idx".to_string()][..])
        );
        assert_eq!(
            bucket
                .writer_config_defaults()
                .get("durable_write")
                .map(String::as_str),
            Some("false")
        );

        let round_tripped: RTEWriteSpec =
            serde_json::from_str(&serde_json::to_string(&bucket).unwrap()).unwrap();
        assert_eq!(round_tripped, bucket);

        let identity = RTEWriteSpec::identity("tenant_id").with_maintained_indexes(Vec::new());
        assert_eq!(identity.maintained_indexes(), Some(&[][..]));
        assert!(identity.writer_config_defaults().is_empty());

        let unsharded = RTEWriteSpec::unsharded();
        assert_eq!(unsharded.maintained_indexes(), None);
        assert!(unsharded.writer_config_defaults().is_empty());
    }
}

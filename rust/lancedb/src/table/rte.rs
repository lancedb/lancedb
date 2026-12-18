// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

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

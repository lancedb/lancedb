// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Telling a table version apart from the same version of a replacement table.
//!
//! Version numbers start over when a table or branch is dropped and created
//! again, so a version number alone can name other rows later. Work that plans
//! reads now and runs them later, such as a permutation read by data loader
//! workers, records a [`SnapshotId`] too and checks it before using any rows.

use std::collections::HashMap;
use std::fmt::Display;

use lance::Dataset;
use lance::dataset::SnapshotIdentity;

use crate::error::{Error, Result};

#[cfg(test)]
mod tests;

/// Schema metadata of a permutation table: [`SnapshotId::identity`] of its base.
pub const BASE_SNAPSHOT_CONFIG_KEY: &str = "base_snapshot";
/// Schema metadata of a permutation table: [`SnapshotId::commit`] of its base.
pub const BASE_COMMIT_CONFIG_KEY: &str = "base_commit";

/// Identifies the commit that made one table version.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotId {
    /// Lance's [`SnapshotIdentity`], which remote tables report with every query.
    pub identity: String,
    /// UUID of the commit. Always set for a snapshot that was opened directly,
    /// and never for one that a server reported, so it also tells which of the
    /// two found the snapshot.
    ///
    /// Unlike the identity it does not depend on the table's URI, so a database
    /// that was copied or mounted somewhere else still matches.
    pub commit: Option<String>,
}

impl SnapshotId {
    /// `None` if the manifest is too old to identify its commit.
    pub(crate) fn for_dataset(dataset: &Dataset) -> Option<Self> {
        let identity = dataset.snapshot_identity()?.to_string();
        // An identity implies a transaction file named `<read version>-<uuid>.txn`.
        let file = dataset.manifest().transaction_file.as_deref()?;
        let (_, commit) = file.strip_suffix(".txn")?.split_once('-')?;
        Some(Self {
            identity,
            commit: Some(commit.to_string()),
        })
    }

    /// Read what [`Self::write_metadata`] recorded.
    pub(crate) fn from_metadata(metadata: &HashMap<String, String>) -> Result<Option<Self>> {
        let commit = metadata.get(BASE_COMMIT_CONFIG_KEY).cloned();
        match metadata.get(BASE_SNAPSHOT_CONFIG_KEY) {
            Some(identity) if SnapshotIdentity::parse(identity).is_some() => Ok(Some(Self {
                identity: identity.clone(),
                commit,
            })),
            None if commit.is_none() => Ok(None),
            identity => Err(Error::InvalidInput {
                message: format!(
                    "Permutation table has an unreadable {BASE_SNAPSHOT_CONFIG_KEY} of {identity:?}"
                ),
            }),
        }
    }

    pub(crate) fn write_metadata(&self, metadata: &mut HashMap<String, String>) {
        metadata.insert(BASE_SNAPSHOT_CONFIG_KEY.into(), self.identity.clone());
        if let Some(commit) = &self.commit {
            metadata.insert(BASE_COMMIT_CONFIG_KEY.into(), commit.clone());
        }
    }

    /// Whether a reader of `table` can compare this with the snapshot it reaches.
    ///
    /// The identity depends on the table's URI, and a server may use another URI
    /// than a client that opens the table directly. So only snapshots found by the
    /// same kind of access compare. If `strict`, others are an error.
    pub(crate) fn is_comparable(
        &self,
        opened_directly: bool,
        table: &str,
        strict: bool,
    ) -> Result<bool> {
        let comparable = self.commit.is_some() == opened_directly;
        if strict && !comparable {
            return Err(incomparable_error(table));
        }
        Ok(comparable)
    }
}

/// The error for a read that reached another table than it was planned for.
pub fn replaced_error(table: &str, branch: Option<&str>, version: u64) -> Error {
    let branch = branch.map_or(String::new(), |branch| format!(" on branch '{branch}'"));
    Error::SnapshotVerification {
        message: format!(
            "version {version} of table '{table}'{branch} is not the snapshot this read was \
             planned for: the table or branch was dropped and created again, or is now stored \
             at a different location. Rebuild the permutation or dataset from the current table"
        ),
    }
}

/// The error for a read that found another number of rows than the server counted.
///
/// This does not show that the table was replaced: `now()` and `random()` can make
/// a filter select other rows of the same snapshot.
pub fn count_mismatch_error(
    table: &str,
    branch: Option<&str>,
    version: u64,
    counted: u64,
    read: impl Display,
    is_filtered: bool,
) -> Error {
    let branch = branch.map_or(String::new(), |branch| format!(" on branch '{branch}'"));
    let filter_cause = if is_filtered {
        ", or the filter does not select the same rows each time, as with now() or random()"
    } else {
        ""
    };
    Error::SnapshotVerification {
        message: format!(
            "the server counted {counted} rows in version {version} of table '{table}'{branch}, \
             but a read of the same version returned {read}, so a plan made from them cannot \
             be trusted. The two requests may have read different snapshots{filter_cause}"
        ),
    }
}

/// The error for a strict read of a snapshot found by the other kind of access.
fn incomparable_error(table: &str) -> Error {
    Error::SnapshotVerification {
        message: format!(
            "a strict read cannot compare the snapshot of table '{table}' with the one it was \
             planned for: one was opened directly and the other through a server. Rebuild \
             the permutation or dataset through the same kind of access that reads it"
        ),
    }
}

/// The error for a strict read of a snapshot that nothing identifies.
pub fn unidentified_error(table: &str) -> Error {
    Error::SnapshotVerification {
        message: format!(
            "a strict read needs to know which snapshot of table '{table}' it was planned for, \
             but none was identified. In-memory tables cannot be read strictly, a server has to \
             report the snapshot it reads, and permutations from earlier releases have to be \
             built again"
        ),
    }
}

/// The error for a response that does not say which snapshot it read.
#[cfg(feature = "remote")]
pub fn unverified_error(table: &str, version: u64) -> Error {
    Error::SnapshotVerification {
        message: format!(
            "the server did not say which snapshot of table '{table}' it read, so the rows \
             cannot be checked against version {version}, which this read was planned for. \
             Every server must send the x-lancedb-query-snapshot header, and proxies must \
             forward it"
        ),
    }
}

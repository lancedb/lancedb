// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Snapshot-local attribution for values published by Enterprise Functions.
//!
//! Field metadata points to an immutable directory of shards. The high 48 bits
//! of a stable row ID select a shard. Each shard has its own producer dictionary
//! so a sparse refresh can replace one shard without rewriting the others.
//! The remaining 16 bits index disjoint, inclusive runs of equal attribution.

use std::collections::{BTreeMap, HashSet};
use std::ops::RangeInclusive;

use arrow_array::UInt64Array;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::rowids::{get_row_id_index, row_ids_to_row_addrs};
use lance_core::ROW_ID;
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::freshness::{is_sha256_hex, read_computed_object, write_computed_object};
use crate::{Error, Result};

pub(super) const METADATA_KEY: &str = "computed_refresh.function_provenance";
pub const REFERENCE_PREFIX: &str = "v1:";
// Older freshness collectors sweep every unreferenced .sig object.
pub const EXTENSION: &str = "prov";
pub const SHARD_CONCURRENCY: usize = 8;
/// Maximum number of requested IDs or live rows in an unfiltered lookup.
pub const MAX_ROWS: usize = 100_000;

/// The immutable Function identity and publication that produced a value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Producer {
    pub object_id: String,
    pub manifest_digest: String,
    pub version: String,
    pub job_id: String,
    pub source_version: u64,
    pub published_version: u64,
}

/// Missing historical evidence is distinct from a row absent at this version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Attribution {
    Known(Producer),
    Unknown,
    RowNotFound,
}

/// The answer for one stable row ID. IDs travel as decimal strings so JSON
/// clients can represent the full unsigned 64-bit range.
#[serde_with::serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    #[serde_as(as = "serde_with::DisplayFromStr")]
    pub row_id: u64,
    #[serde(flatten)]
    pub attribution: Attribution,
}

#[derive(Default, Serialize, Deserialize)]
pub struct Directory {
    shards: BTreeMap<u64, String>,
    // Resume cleanup in key order even when publications touch the same IDs.
    next_cleanup_key: u64,
}

#[derive(Default, Serialize, Deserialize)]
pub struct Shard {
    producers: Vec<Producer>,
    runs: Vec<Run>,
}

#[derive(Serialize, Deserialize)]
pub struct Run {
    first: u16,
    last: u16,
    producer: u16,
}

pub fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidInput {
        message: message.into(),
    }
}

pub fn unreadable(message: impl std::fmt::Display) -> Error {
    Error::Runtime {
        message: format!("Cannot read Function provenance: {message}"),
    }
}

async fn read<T: DeserializeOwned>(dataset: &Dataset, digest: &str) -> Result<T> {
    let bytes = read_computed_object(dataset, digest, EXTENSION)
        .await
        .map_err(unreadable)?;
    serde_json::from_slice(&bytes).map_err(unreadable)
}

async fn write(dataset: &Dataset, value: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|error| Error::Runtime {
        message: error.to_string(),
    })?;
    write_computed_object(dataset, &bytes, EXTENSION).await
}

pub fn root_digest(reference: &str) -> Result<&str> {
    reference
        .strip_prefix(REFERENCE_PREFIX)
        .filter(|digest| is_sha256_hex(digest))
        .ok_or_else(|| unreadable("invalid or unsupported directory reference"))
}

impl Directory {
    async fn read(dataset: &Dataset, digest: &str) -> Result<Self> {
        let directory: Self = read(dataset, digest).await?;
        if directory
            .shards
            .iter()
            .any(|(&key, digest)| key > (u64::MAX >> 16) || !is_sha256_hex(digest))
        {
            return Err(unreadable("invalid shard reference"));
        }
        Ok(directory)
    }

    async fn load(dataset: &Dataset, column: &str) -> Result<Self> {
        if !dataset.manifest().uses_stable_row_ids() {
            return Err(invalid(
                "Function provenance requires a table with stable row IDs",
            ));
        }
        let field = dataset
            .schema()
            .field(column)
            .ok_or_else(|| invalid(format!("Column {column:?} does not exist")))?;
        match field.metadata.get(METADATA_KEY) {
            Some(reference) => Self::read(dataset, root_digest(reference)?).await,
            None => Ok(Self::default()),
        }
    }

    async fn discard_empty_shards(&mut self, dataset: &Dataset, new_shards: usize) -> Result<()> {
        // A dense ID space has no empty shards. Avoid building a row ID index
        // for an append-only table, including its first publication.
        let manifest = dataset.manifest();
        if self.shards.is_empty()
            || manifest
                .fragments
                .iter()
                .map(|f| f.num_rows().map(|n| n as u64))
                .sum::<Option<u64>>()
                == Some(manifest.next_row_id)
        {
            return Ok(());
        }
        let index = get_row_id_index(dataset)
            .await
            .map_err(unreadable)?
            .ok_or_else(|| unreadable("missing stable row ID index"))?;
        // Check twice as many old shards as we add, and at least one per
        // publication. A sparse refresh must not probe the entire ID space.
        let cursor = self.next_cleanup_key;
        let keys_to_check: Vec<_> = self
            .shards
            .range(cursor..)
            .chain(self.shards.range(..cursor))
            .take(new_shards.saturating_mul(2).max(1))
            .map(|(&key, _)| key)
            .collect();
        'shards: for key in keys_to_check {
            self.next_cleanup_key = key + 1;
            for offset in 0..=u16::MAX {
                let id = (key << 16) | u64::from(offset);
                if index.get(id).map_err(unreadable)?.is_some() {
                    continue 'shards;
                }
            }
            self.shards.remove(&key);
        }
        Ok(())
    }

    async fn shard(&self, dataset: &Dataset, key: u64) -> Result<Shard> {
        let Some(digest) = self.shards.get(&key) else {
            return Ok(Shard::default());
        };
        let shard: Shard = read(dataset, digest).await?;
        let mut previous = None;
        for run in &shard.runs {
            if run.first > run.last
                || previous.is_some_and(|last| run.first <= last)
                || usize::from(run.producer) >= shard.producers.len()
            {
                return Err(unreadable("invalid producer run"));
            }
            previous = Some(run.last);
        }
        Ok(shard)
    }
}

impl Shard {
    fn get(&self, offset: u16) -> Option<&Producer> {
        let index = self.runs.partition_point(|run| run.last < offset);
        let run = self.runs.get(index)?;
        (run.first <= offset).then(|| &self.producers[usize::from(run.producer)])
    }

    fn replace(
        &self,
        changes: &[(RangeInclusive<u16>, usize)],
        updates: &[(Producer, RoaringTreemap)],
    ) -> Result<Self> {
        // A slot per possible offset bounds scratch space independently of the
        // table size. Rebuild the dictionary to drop superseded producers.
        let mut slots = vec![None; usize::from(u16::MAX) + 1];
        for run in &self.runs {
            slots[usize::from(run.first)..=usize::from(run.last)]
                .fill(Some(&self.producers[usize::from(run.producer)]));
        }
        for (range, index) in changes {
            slots[usize::from(*range.start())..=usize::from(*range.end())]
                .fill(Some(&updates[*index].0));
        }
        let mut result = Self::default();
        let mut indices = BTreeMap::new();
        for (offset, producer) in (0..=u16::MAX).zip(slots) {
            let Some(producer) = producer else { continue };
            if let Some(last) = result.runs.last_mut()
                && last.last.checked_add(1) == Some(offset)
                && &result.producers[usize::from(last.producer)] == producer
            {
                last.last = offset;
                continue;
            }
            let index = *indices.entry(producer).or_insert_with(|| {
                let index = result.producers.len();
                result.producers.push(producer.clone());
                index
            });
            result.runs.push(Run {
                first: offset,
                last: offset,
                producer: u16::try_from(index).map_err(unreadable)?,
            });
        }
        Ok(result)
    }
}

/// Stage attribution for successful live fills and return the field metadata
/// update. Commit it with the matching values against this exact dataset
/// version. A conflict requires preparing again against the new snapshot.
pub async fn prepare(
    dataset: &Dataset,
    column: &str,
    updates: &[(Producer, RoaringTreemap)],
) -> Result<(String, Option<String>)> {
    let mut directory = Directory::load(dataset, column).await?;
    // Keep borrowed producers out of the buffered stream's item type so the
    // preparation future can be sent between executor threads.
    let mut changes = BTreeMap::<u64, Vec<(RangeInclusive<u16>, usize)>>::new();
    for (index, (producer, ids)) in updates.iter().enumerate() {
        if producer.published_version != dataset.version_id() + 1 {
            return Err(invalid(
                "Function provenance publication must match the next table version",
            ));
        }
        for id in ids.iter() {
            let offsets = changes.entry(id >> 16).or_default();
            let offset = id as u16;
            if let Some((range, previous)) = offsets.last_mut()
                && *previous == index
                && range.end().checked_add(1) == Some(offset)
            {
                *range = *range.start()..=offset;
            } else {
                offsets.push((offset..=offset, index));
            }
        }
    }
    let new_shards = changes
        .keys()
        .filter(|key| !directory.shards.contains_key(*key))
        .count();
    directory.discard_empty_shards(dataset, new_shards).await?;
    let directory_ref = &directory;
    let changed: Vec<_> = stream::iter(changes)
        .map(|(key, rows)| async move {
            let prior = directory_ref.shard(dataset, key).await?;
            let shard = prior.replace(&rows, updates)?;
            Ok::<_, Error>((key, write(dataset, &shard).await?))
        })
        .buffer_unordered(SHARD_CONCURRENCY)
        .try_collect()
        .await?;
    directory.shards.extend(changed);
    let digest = write(dataset, &directory).await?;
    Ok((
        METADATA_KEY.into(),
        Some(format!("{REFERENCE_PREFIX}{digest}")),
    ))
}

pub fn over_limit() -> Error {
    invalid(format!(
        "Function provenance exceeds {MAX_ROWS} rows. Filter by row_id and request at most {MAX_ROWS} IDs at a time."
    ))
}

async fn live_ids(dataset: &Dataset) -> Result<Vec<u64>> {
    let mut scan = dataset.scan();
    scan.with_row_id()
        .project::<&str>(&[])?
        .limit(Some(MAX_ROWS as i64 + 1), None)?;
    let mut batches = scan.try_into_stream().await?;
    let mut ids = Vec::new();
    while let Some(batch) = batches.try_next().await? {
        if ids.len() + batch.num_rows() > MAX_ROWS {
            return Err(over_limit());
        }
        let rows = batch
            .column_by_name(ROW_ID)
            .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| unreadable("missing stable row IDs"))?;
        ids.extend_from_slice(rows.values());
    }
    Ok(ids)
}

/// Resolve each requested ID in input order, preserving duplicates. Without
/// a filter, return all live rows or an error if the result exceeds `MAX_ROWS`.
/// Only shards containing requested live IDs are read.
pub async fn lookup(
    dataset: &Dataset,
    column: &str,
    row_ids: Option<&[u64]>,
) -> Result<Vec<Record>> {
    if row_ids.is_some_and(|ids| ids.len() > MAX_ROWS) {
        return Err(over_limit());
    }
    let directory = Directory::load(dataset, column).await?;
    let mut records = match row_ids {
        Some(ids) => {
            let addresses = row_ids_to_row_addrs(dataset, ids)
                .await
                .map_err(unreadable)?;
            ids.iter()
                .zip(addresses)
                .map(|(&row_id, address)| Record {
                    row_id,
                    attribution: if address.is_some() {
                        Attribution::Unknown
                    } else {
                        Attribution::RowNotFound
                    },
                })
                .collect::<Vec<_>>()
        }
        None => live_ids(dataset)
            .await?
            .into_iter()
            .map(|row_id| Record {
                row_id,
                attribution: Attribution::Unknown,
            })
            .collect(),
    };
    let mut requests = BTreeMap::<u64, Vec<usize>>::new();
    for (i, record) in records.iter().enumerate() {
        if record.attribution == Attribution::Unknown {
            requests.entry(record.row_id >> 16).or_default().push(i);
        }
    }
    let directory = &directory;
    let mut shards = stream::iter(requests)
        .map(|(key, indices)| async move {
            Ok::<_, Error>((indices, directory.shard(dataset, key).await?))
        })
        .buffer_unordered(SHARD_CONCURRENCY);
    while let Some((indices, shard)) = shards.try_next().await? {
        for i in indices {
            let record = &mut records[i];
            if let Some(producer) = shard.get(record.row_id as u16) {
                record.attribution = Attribution::Known(producer.clone());
            }
        }
    }
    Ok(records)
}

/// A missing or unreadable directory must abort the sweep. Otherwise its
/// reachable shards would look like abandoned writes.
pub(super) async fn mark_referenced(
    dataset: &Dataset,
    reference: &str,
    into: &mut HashSet<String>,
) -> Result<()> {
    let digest = root_digest(reference)?;
    if into.insert(format!("{digest}.{EXTENSION}")) {
        let directory = Directory::read(dataset, digest).await?;
        into.extend(
            directory
                .shards
                .values()
                .map(|digest| format!("{digest}.{EXTENSION}")),
        );
    }
    Ok(())
}

#[cfg(test)]
pub mod tests;

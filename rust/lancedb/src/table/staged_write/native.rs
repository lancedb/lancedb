// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion_physical_plan::execute_stream;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::refs::BranchIdentifier;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, InsertBuilder, WriteMode, WriteParams};
use lance_core::datatypes::SchemaCompareOptions;
use lance_table::format::{Fragment, pb};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use prost::Message;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::table::{NativeTable, TableDefinition, computed_columns, validate_embedded_add};
use crate::{Error, Result};

use super::{AddDataBuilder, AddDataMode, AddResult, StagedWriteId, invalid};

#[derive(Deserialize, Serialize)]
struct SessionMarker {
    base_version: u64,
    branch: BranchIdentifier,
    overwrite: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
enum Entry {
    Part { key: Uuid, attempt: Uuid },
    Commit { claim: Uuid },
    Abort { claim: Uuid },
}

#[derive(Clone, Copy)]
enum Closed {
    Commit,
    Abort,
}

impl Closed {
    fn error(self) -> Error {
        match self {
            Self::Commit => invalid(
                "staged write has been sealed for commit; check the table if its outcome is unknown",
            ),
            Self::Abort => invalid("staged write has been aborted"),
        }
    }
}

/// One branch-local session. Workers write data independently, then register
/// their transactions in an ordered journal using conditional object creation.
/// Commit and abort reserve a slot in the same journal. A worker whose part
/// wins a slot before that seal belongs to the snapshot; a worker that loses
/// the race can delete its own attempt. An uncertain seal is never reopened.
///
/// Slots are immutable, including after finalization. A proven precommit
/// failure releases only its own slot by writing a separate marker. This makes
/// delayed requests harmless and works on stores that support Create but not
/// compare-and-swap (including the local filesystem).
pub(in crate::table) struct NativeStagedWrite {
    dataset: Arc<Dataset>,
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    marker: SessionMarker,
}

impl NativeStagedWrite {
    pub(in crate::table) async fn begin(
        table: &NativeTable,
        mode: AddDataMode,
    ) -> Result<StagedWriteId> {
        let dataset = table.dataset.writable_dataset().await?;
        let latest = dataset.latest_version_id().await?;
        let dataset = at_version(dataset, latest).await?;
        crate::materialized_view::ensure_not_a_view(
            table.name.as_str(),
            &dataset.schema().metadata,
            "add to",
        )?;
        let id = StagedWriteId {
            upload: Uuid::new_v4(),
            mode,
            enterprise_scope: None,
        };
        let marker = SessionMarker {
            base_version: latest,
            branch: dataset.branch_identifier().await?,
            overwrite: matches!(id.mode, AddDataMode::Overwrite),
        };
        let prefix = session_prefix(&dataset, &id);
        let store = dataset.object_store(None).await?;
        let bytes = serde_json::to_vec(&marker).map_err(metadata_error)?;
        store
            .inner
            .put_opts(
                &prefix.join("created"),
                bytes.into(),
                PutMode::Create.into(),
            )
            .await?;
        Ok(id)
    }

    pub(in crate::table) async fn open(table: &NativeTable, id: &StagedWriteId) -> Result<Self> {
        let dataset = table.dataset.writable_dataset().await?;
        id.validate_scope(None)?;
        let prefix = session_prefix(&dataset, id);
        let store = dataset.object_store(None).await?.inner.clone();
        let marker: SessionMarker = match store.get(&prefix.clone().join("created")).await {
            Ok(result) => decode_json(&result.bytes().await?)?,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(invalid(
                    "staged write_id was not found on this table and branch",
                ));
            }
            Err(error) => return Err(error.into()),
        };
        if marker.branch != dataset.branch_identifier().await?
            || marker.overwrite != matches!(id.mode, AddDataMode::Overwrite)
        {
            return Err(invalid(
                "write_id does not match the staged write's branch or mode",
            ));
        }
        Ok(Self {
            dataset,
            store,
            prefix,
            marker,
        })
    }

    pub(in crate::table) async fn schema(&self) -> Result<arrow_schema::SchemaRef> {
        let base = self.base_dataset().await?;
        Ok(Arc::new(Schema::from(base.schema())))
    }

    pub(in crate::table) async fn add(
        &self,
        table: &NativeTable,
        add: AddDataBuilder,
        key: Uuid,
    ) -> Result<()> {
        let (mut slot, closed) = self.journal_tail().await?;
        if let Some(closed) = closed {
            return Err(closed.error());
        }
        if add.data.num_rows() == Some(0) {
            return Ok(());
        }
        let base = self.base_dataset().await?;
        crate::materialized_view::ensure_not_a_view(
            table.name.as_str(),
            &base.schema().metadata,
            "add to",
        )?;
        let schema = Arc::new(Schema::from(base.schema()));
        validate_embedded_add(&schema, &add)?;
        let definition = TableDefinition::try_from_rich_schema(schema.clone())?;
        let output = add.into_plan(&schema, &definition)?;
        let declared: Vec<_> = computed_columns::computed_columns(&schema)
            .into_iter()
            .map(|declaration| declaration.name)
            .collect();
        // Keep the plan alive through staging, including any source Blob snapshots.
        let input = execute_stream(output.plan.clone(), Default::default())?;
        let input_schema = input.schema();
        let input = input
            .try_filter(|batch| futures::future::ready(batch.num_rows() != 0))
            .map(move |batch| {
                let batch = batch?;
                computed_columns::ensure_batch_writes_no_computed_values(&declared, &batch)
                    .map_err(|error| {
                        datafusion_common::DataFusionError::External(Box::new(error))
                    })?;
                Ok(batch)
            });
        let input: datafusion_execution::SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(input_schema, input));
        let params = WriteParams {
            mode: if self.marker.overwrite {
                WriteMode::Overwrite
            } else {
                WriteMode::Append
            },
            ..Default::default()
        };
        let transaction = InsertBuilder::new(base)
            .with_params(&params)
            .execute_uncommitted_stream(input)
            .await?;
        if self.part_fragments(&transaction)?.is_empty() {
            return Ok(());
        }
        let attempt = Uuid::new_v4();
        let part_path = self.part_path(attempt);
        let store_part = async {
            let encoded = pb::Transaction::try_from(&transaction)?.encode_to_vec();
            self.store.put(&part_path, encoded.into()).await?;
            Ok::<_, Error>(())
        };
        if let Err(error) = store_part.await {
            // This attempt has never been offered to the journal.
            if let Err(cleanup) = self.cleanup_part(&part_path, &transaction).await {
                log::warn!("Failed to clean up staged write part {part_path}: {cleanup}");
            }
            return Err(error);
        }
        // A storage error during registration can hide a successful PUT.
        // Keep the transaction and files for reconciliation by finalization.
        match self.append(&mut slot, Entry::Part { key, attempt }).await? {
            None => Ok(()),
            Some(closed) => {
                self.cleanup_part(&part_path, &transaction).await?;
                Err(closed.error())
            }
        }
    }

    pub(in crate::table) async fn commit(&self, table: &NativeTable) -> Result<AddResult> {
        let slot = self
            .seal(Entry::Commit {
                claim: Uuid::new_v4(),
            })
            .await?;
        let (transaction, selected, base) = match self.prepare_commit(slot).await {
            Ok(prepared) => prepared,
            Err(error) => {
                self.release_commit(slot).await;
                return Err(error);
            }
        };
        let mut builder = CommitBuilder::new(base);
        if self.marker.overwrite {
            // Lance strict overwrite attempts exactly base_version + 1.
            builder = builder.with_max_retries(0);
        }
        let committed = match builder.execute(transaction).await {
            Ok(committed) => committed,
            Err(error) => {
                if matches!(
                    error.find_root(),
                    lance::Error::CommitConflict { .. }
                        | lance::Error::RetryableCommitConflict { .. }
                        | lance::Error::IncompatibleTransaction { .. }
                ) {
                    self.release_commit(slot).await;
                    return Err(error.into());
                }
                return Err(Error::Runtime {
                    message: format!(
                        "staged write commit outcome unknown; check the table before retrying or aborting: {error}"
                    ),
                });
            }
        };
        let version = committed.manifest().version;
        table.dataset.update(committed);
        table.bump_freshness();

        // The version is published. Cleanup can never turn it into a failed
        // commit or delete data referenced by the selected part transactions.
        if let Err(error) = self.cleanup_parts(&selected).await {
            log::warn!(
                "Failed to clean up staged write {} after commit: {error}",
                self.prefix
            );
        }
        Ok(AddResult { version })
    }

    pub(in crate::table) async fn abort(&self) -> Result<()> {
        self.seal(Entry::Abort {
            claim: Uuid::new_v4(),
        })
        .await?;
        self.cleanup_parts(&HashSet::new()).await
    }

    async fn base_dataset(&self) -> Result<Arc<Dataset>> {
        at_version(self.dataset.clone(), self.marker.base_version).await
    }

    async fn prepare_commit(
        &self,
        slot: u64,
    ) -> Result<(Transaction, HashSet<Uuid>, Arc<Dataset>)> {
        let parts: Vec<_> = stream::iter(0..slot)
            .map(|index| async move { self.read_entry(index).await })
            .buffered(16)
            .try_collect()
            .await?;
        let mut newest = HashMap::new();
        for (index, part) in parts.into_iter().enumerate() {
            if let Entry::Part { key, attempt } = part {
                newest.insert(key, (index, attempt));
            }
        }
        let mut selected: Vec<_> = newest.into_values().collect();
        selected.sort_unstable_by_key(|&(index, _)| index);
        if selected.is_empty() {
            return Err(invalid("cannot commit a staged write with no staged rows"));
        }
        let transactions: Vec<_> = stream::iter(selected.iter().map(|&(_, attempt)| attempt))
            .map(|attempt| async move { self.read_part(&self.part_path(attempt)).await })
            .buffered(16)
            .try_collect()
            .await?;
        let merged = self.merge_parts(transactions)?;
        let base = self.base_dataset().await?;
        if self.marker.overwrite {
            let latest = base.latest_version_id().await?;
            if latest != self.marker.base_version {
                return Err(invalid(format!(
                    "cannot commit staged overwrite: table advanced from version {} to {latest}",
                    self.marker.base_version,
                )));
            }
        }
        // A long-running writer can outlive storage retention. Check the files
        // referenced by the proposed manifest before publishing it.
        stream::iter(
            self.part_fragments(&merged)?
                .iter()
                .flat_map(|part| &part.files),
        )
        .map(|file| {
            let base = &base;
            async move {
                let (store, path) = base.resolve_data_file_location(file).await?;
                store.inner.head(&path).await?;
                Ok::<_, Error>(())
            }
        })
        .buffer_unordered(16)
        .try_for_each(|()| futures::future::ready(Ok(())))
        .await?;
        Ok((
            merged,
            selected.into_iter().map(|(_, attempt)| attempt).collect(),
            base,
        ))
    }

    fn merge_parts(&self, transactions: Vec<Transaction>) -> Result<Transaction> {
        let mut transactions = transactions.into_iter();
        let mut operation = transactions
            .next()
            .ok_or_else(|| invalid("no staged transactions"))?
            .operation;
        let comparison = SchemaCompareOptions {
            compare_metadata: true,
            compare_field_ids: true,
            ..Default::default()
        };
        for transaction in transactions {
            match (&mut operation, transaction.operation) {
                (Operation::Append { fragments }, Operation::Append { fragments: other }) => {
                    fragments.extend(other);
                }
                (
                    Operation::Overwrite {
                        fragments,
                        schema,
                        config_upsert_values,
                        initial_bases,
                    },
                    Operation::Overwrite {
                        fragments: other,
                        schema: other_schema,
                        config_upsert_values: other_config,
                        initial_bases: other_bases,
                    },
                ) if schema.compare_with_options(&other_schema, &comparison)
                    && *config_upsert_values == other_config
                    && *initial_bases == other_bases =>
                {
                    fragments.extend(other);
                }
                _ => {
                    return Err(invalid(
                        "staged parts must have identical schemas and compatible write modes",
                    ));
                }
            }
        }
        Ok(Transaction::new(self.marker.base_version, operation, None))
    }

    fn part_fragments<'a>(&self, transaction: &'a Transaction) -> Result<&'a [Fragment]> {
        if transaction.read_version != self.marker.base_version {
            return Err(invalid(
                "staged part was written against a different base version",
            ));
        }
        match &transaction.operation {
            Operation::Append { fragments } if !self.marker.overwrite => Ok(fragments),
            Operation::Overwrite { fragments, .. } if self.marker.overwrite => Ok(fragments),
            _ => Err(invalid(
                "staged part has a different write mode from the session",
            )),
        }
    }

    fn journal_path(&self, slot: u64) -> Path {
        self.prefix
            .clone()
            .join("journal")
            .join(format!("{slot:020}"))
    }

    fn release_path(&self, slot: u64) -> Path {
        self.prefix
            .clone()
            .join("released")
            .join(format!("{slot:020}"))
    }

    fn part_path(&self, attempt: Uuid) -> Path {
        self.prefix
            .clone()
            .join("parts")
            .join(format!("{attempt}.txn"))
    }

    async fn read_entry(&self, slot: u64) -> Result<Entry> {
        let bytes = self
            .store
            .get(&self.journal_path(slot))
            .await?
            .bytes()
            .await?;
        decode_json(&bytes)
    }

    async fn read_part(&self, path: &Path) -> Result<Transaction> {
        let bytes = self.store.get(path).await?.bytes().await?;
        let transaction = pb::Transaction::decode(bytes)
            .map_err(lance::Error::from)?
            .try_into()?;
        self.part_fragments(&transaction)?;
        Ok(transaction)
    }

    async fn closed_at(&self, slot: u64, entry: Entry) -> Result<Option<Closed>> {
        match entry {
            Entry::Part { .. } => Ok(None),
            Entry::Abort { .. } => Ok(Some(Closed::Abort)),
            Entry::Commit { .. } => match self.store.head(&self.release_path(slot)).await {
                Ok(_) => Ok(None),
                Err(object_store::Error::NotFound { .. }) => Ok(Some(Closed::Commit)),
                Err(error) => Err(error.into()),
            },
        }
    }

    async fn journal_tail(&self) -> Result<(u64, Option<Closed>)> {
        let prefix = self.prefix.clone().join("journal");
        let mut entries = self.store.list(Some(&prefix));
        let mut last = None;
        while let Some(meta) = entries.try_next().await? {
            let slot = meta
                .location
                .filename()
                .and_then(|name| name.parse::<u64>().ok())
                .ok_or_else(|| invalid("invalid staged write journal slot"))?;
            last = last.max(Some(slot));
        }
        match last {
            None => Ok((0, None)),
            Some(last) => Ok((
                last + 1,
                self.closed_at(last, self.read_entry(last).await?).await?,
            )),
        }
    }

    /// Return `None` on success, or the observed seal if finalization won.
    async fn append(&self, slot: &mut u64, entry: Entry) -> Result<Option<Closed>> {
        let bytes = bytes::Bytes::from(serde_json::to_vec(&entry).map_err(metadata_error)?);
        loop {
            let path = self.journal_path(*slot);
            match self
                .store
                .put_opts(&path, bytes.clone().into(), PutMode::Create.into())
                .await
            {
                Ok(_) => return Ok(None),
                Err(error) => {
                    // A lost acknowledgement can leave our entry durable, or
                    // a storage client can retry Create and report a conflict
                    // with its own first request. Check the exact entry before
                    // proceeding, dropping data, or interpreting the slot as
                    // a competing claim.
                    let winner = self.read_entry(*slot).await;
                    if winner.as_ref().is_ok_and(|winner| *winner == entry) {
                        return Ok(None);
                    }
                    if !matches!(
                        error,
                        object_store::Error::AlreadyExists { .. }
                            | object_store::Error::Precondition { .. }
                    ) {
                        return Err(error.into());
                    }
                    if let Some(closed) = self.closed_at(*slot, winner?).await? {
                        return Ok(Some(closed));
                    }
                    // A worker can spend a long time producing data. Jump to
                    // the current tail after a collision instead of walking
                    // every slot published since that worker started.
                    let (tail, closed) = self.journal_tail().await?;
                    if closed.is_some() {
                        return Ok(closed);
                    }
                    *slot = tail.max(*slot + 1);
                }
            }
        }
    }

    async fn seal(&self, kind: Entry) -> Result<u64> {
        let (mut slot, closed) = self.journal_tail().await?;
        let closed = match closed {
            Some(closed) => Some(closed),
            None => self.append(&mut slot, kind).await?,
        };
        match (kind, closed) {
            (_, None) | (Entry::Abort { .. }, Some(Closed::Abort)) => Ok(slot),
            (_, Some(closed)) => Err(closed.error()),
        }
    }

    async fn release_commit(&self, slot: u64) {
        if let Err(error) = self
            .store
            .put(
                &self.release_path(slot),
                bytes::Bytes::from_static(b"released").into(),
            )
            .await
        {
            log::warn!(
                "Failed to release staged write commit seal {}: {error}",
                self.prefix
            );
        }
    }

    async fn cleanup_parts(&self, committed: &HashSet<Uuid>) -> Result<()> {
        let prefix = self.prefix.clone().join("parts");
        let paths: Vec<_> = self
            .store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await?;
        for path in paths {
            let attempt = path
                .filename()
                .and_then(|name| name.strip_suffix(".txn"))
                .and_then(|name| name.parse::<Uuid>().ok())
                .ok_or_else(|| invalid("invalid staged transaction filename"))?;
            if committed.contains(&attempt) {
                delete_if_present(&self.store, &path).await?;
                continue;
            }
            // A concurrent abort or a worker that lost the seal race may
            // already have removed this transaction after deleting its files.
            let transaction = match self.read_part(&path).await {
                Ok(transaction) => transaction,
                Err(Error::ObjectStore {
                    source: object_store::Error::NotFound { .. },
                }) => continue,
                Err(error) => return Err(error),
            };
            self.cleanup_part(&path, &transaction).await?;
        }
        Ok(())
    }

    async fn cleanup_part(&self, path: &Path, transaction: &Transaction) -> Result<()> {
        for fragment in self.part_fragments(transaction)? {
            for file in &fragment.files {
                let (store, data_path) = self.dataset.resolve_data_file_location(file).await?;
                // Lance owns the data-file stem and its adjacent Blob V2
                // sidecar directory. Descriptors can also reference shared
                // Managed or External objects, which must be left alone.
                let stem = file
                    .path
                    .strip_suffix(".lance")
                    .filter(|stem| !stem.is_empty() && !stem.contains('/'))
                    .ok_or_else(|| invalid("invalid staged data filename"))?;
                let parent: Path = data_path
                    .parts()
                    .take(data_path.parts_count() - 1)
                    .collect();
                let blobs = parent.join(stem);
                let blob_paths: Vec<_> = store
                    .inner
                    .list(Some(&blobs))
                    .map_ok(|meta| meta.location)
                    .try_collect()
                    .await?;
                for blob in blob_paths {
                    delete_if_present(&store.inner, &blob).await?;
                }
                delete_if_present(&store.inner, &data_path).await?;
            }
        }
        // Keep the reference until all data and its sidecars are gone.
        delete_if_present(&self.store, path).await
    }
}

async fn at_version(dataset: Arc<Dataset>, version: u64) -> Result<Arc<Dataset>> {
    if dataset.manifest().version == version {
        Ok(dataset)
    } else {
        Ok(Arc::new(dataset.checkout_version(version).await?))
    }
}

fn session_prefix(dataset: &Dataset, id: &StagedWriteId) -> Path {
    dataset
        .data_dir()
        .join("_transactions")
        .join(id.upload.to_string())
}

fn decode_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(metadata_error)
}

fn metadata_error(error: serde_json::Error) -> Error {
    Error::Runtime {
        message: format!("invalid staged write metadata: {error}"),
    }
}

async fn delete_if_present(store: &Arc<dyn ObjectStore>, path: &Path) -> Result<()> {
    match store.delete(path).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

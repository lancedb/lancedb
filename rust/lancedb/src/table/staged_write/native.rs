// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion_physical_plan::execute_stream;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, InsertBuilder, WriteMode, WriteParams};
use lance_table::format::{Fragment, pb};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use prost::Message;
use uuid::Uuid;

use crate::table::{NativeTable, TableDefinition, computed_columns, validate_embedded_add};
use crate::{Error, Result};

use super::{AddDataBuilder, AddDataMode, AddResult, StagedWriteId, invalid};

mod journal;
#[cfg(test)]
mod tests;

use journal::{
    Disposition, Entry, Journal, Publication, Registration, SessionMarker, Tail, delete_if_present,
};

pub(in crate::table) struct NativeStagedWrite {
    dataset: Arc<Dataset>,
    journal: Journal,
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
        open_journal(&dataset, &id).await?.start(marker).await?;
        Ok(id)
    }

    pub(in crate::table) async fn open(table: &NativeTable, id: &StagedWriteId) -> Result<Self> {
        let dataset = table.dataset.writable_dataset().await?;
        id.validate_scope(None)?;
        let journal = open_journal(&dataset, id).await?;
        let marker = journal.marker().await?;
        if marker.branch != dataset.branch_identifier().await?
            || marker.overwrite != matches!(id.mode, AddDataMode::Overwrite)
        {
            return Err(invalid(
                "write_id does not match the staged write's branch or mode",
            ));
        }
        Ok(Self {
            dataset,
            journal,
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
        let tail = self.journal.writable_tail().await?;
        let Tail::Open(slot) = tail else {
            return Err(tail.closed_error());
        };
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
        if let Err(error) = self.write_part(&part_path, &transaction).await {
            // This attempt has never been offered to the journal.
            if let Err(cleanup) = self
                .cleanup_part(&part_path, &transaction, &HashSet::new())
                .await
            {
                log::warn!("Failed to clean up staged write part {part_path}: {cleanup}");
            }
            return Err(error);
        }
        // On an ambiguous error, keep this part for finalization. It may
        // have registered before we lost the acknowledgement.
        match self
            .journal
            .register(slot, Entry::Part { key, attempt })
            .await?
        {
            Registration::Recorded(_) => Ok(()),
            Registration::Closed(Tail::Finished(disposition)) => {
                self.cleanup(disposition).await?;
                Err(disposition.error())
            }
            Registration::Closed(tail) => {
                self.cleanup_part(&part_path, &transaction, &HashSet::new())
                    .await?;
                Err(tail.closed_error())
            }
        }
    }

    pub(in crate::table) async fn commit(&self, table: &NativeTable) -> Result<AddResult> {
        let claim = Uuid::new_v4();
        let slot = match self.journal.writable_tail().await? {
            Tail::Open(slot) => match self.journal.register(slot, Entry::Commit(claim)).await? {
                Registration::Recorded(slot) => slot,
                Registration::Closed(tail) => return self.recover_commit(table, tail).await,
            },
            tail => return self.recover_commit(table, tail).await,
        };
        let (mut transaction, base) = match self.prepare_commit(slot).await {
            Ok(prepared) => prepared,
            Err(error) => return Err(self.release_claim(claim, error).await),
        };
        transaction.uuid = claim.to_string();
        let publisher = Arc::new(Publication::new(
            base.commit_handler(),
            self.journal.clone(),
            claim,
        ));
        let mut builder = CommitBuilder::new(base).with_commit_handler(publisher.clone());
        if self.marker.overwrite {
            // Lance strict overwrite attempts exactly base_version + 1.
            builder = builder.with_max_retries(0);
        }
        let committed = match builder.execute(transaction).await {
            Ok(committed) => committed,
            Err(error) => {
                // Before forwarding, we know the manifest was never submitted.
                // Once forwarded, only Lance's verified conflict errors permit
                // release. A transport error or a missing manifest is insufficient.
                if !publisher.forwarded()
                    || matches!(
                        error.find_root(),
                        lance::Error::CommitConflict { .. }
                            | lance::Error::RetryableCommitConflict { .. }
                            | lance::Error::IncompatibleTransaction { .. }
                    )
                {
                    return Err(self.release_claim(claim, error.into()).await);
                }
                return Err(Error::Other {
                    message: "staged write commit outcome unknown; check the table before retrying or aborting".into(),
                    source: Some(Box::new(error)),
                });
            }
        };
        let version = committed.manifest().version;
        table.dataset.update(committed);
        table.bump_freshness();
        Ok(self.finish_commit(version, claim).await)
    }

    async fn recover_commit(&self, table: &NativeTable, tail: Tail) -> Result<AddResult> {
        let (version, claim) = match tail {
            Tail::Finished(Disposition::Committed {
                version,
                transaction,
            }) => (version, transaction),
            Tail::Submitting {
                claim,
                first_version,
            } => {
                let Some(version) = self.find_commit(claim, first_version).await? else {
                    return Err(tail.closed_error());
                };
                (version, claim)
            }
            _ => return Err(tail.closed_error()),
        };
        // Recovering a published version never submits a Lance transaction again.
        if self.dataset.manifest().version < version {
            match self.dataset.checkout_version(version).await {
                Ok(dataset) => table.dataset.update(dataset),
                Err(error) => log::warn!(
                    "Failed to refresh table after staged write at version {version}: {error}"
                ),
            }
        }
        table.bump_freshness();
        Ok(self.finish_commit(version, claim).await)
    }

    async fn find_commit(&self, claim: Uuid, first_version: u64) -> Result<Option<u64>> {
        let uuid = claim.to_string();
        let latest = self.dataset.latest_version_id().await?;
        for version in (first_version..=latest).rev() {
            match self.dataset.read_transaction_by_version(version).await {
                Ok(Some(transaction)) if transaction.uuid == uuid => return Ok(Some(version)),
                Ok(_) => {}
                Err(error) if error.is_not_found() => {}
                Err(error) => {
                    return Err(Error::Other {
                        message: "could not verify the staged write's publication outcome".into(),
                        source: Some(Box::new(error)),
                    });
                }
            }
        }
        // Entries missing from retained history cannot prove rejection.
        Ok(None)
    }

    async fn release_claim(&self, claim: Uuid, cause: Error) -> Error {
        match self.journal.release(claim).await {
            Ok(()) => match self.journal.tail().await {
                Ok(tail @ (Tail::Aborting | Tail::Finished(_))) => tail.closed_error(),
                _ => cause,
            },
            Err(error) => Error::Other {
                message: format!(
                    "staged write did not commit ({cause}), but could not persist its release"
                ),
                source: Some(Box::new(error)),
            },
        }
    }

    async fn finish_commit(&self, version: u64, transaction: Uuid) -> AddResult {
        let disposition = Disposition::Committed {
            version,
            transaction,
        };
        if let Err(error) = self.finish(disposition).await {
            // Publication succeeded. Reopening with the ID can resume cleanup
            // using the terminal record or the transaction in Lance history.
            log::warn!(
                "Failed to clean up staged write {} at version {version}: {error}",
                self.journal.prefix
            );
        }
        AddResult { version }
    }

    pub(in crate::table) async fn abort(&self) -> Result<()> {
        let tail = match self.journal.writable_tail().await? {
            Tail::Open(slot) => match self
                .journal
                .register(slot, Entry::Abort(Uuid::new_v4()))
                .await?
            {
                Registration::Recorded(_) => Tail::Aborting,
                Registration::Closed(tail) => tail,
            },
            tail => tail,
        };
        match tail {
            Tail::Aborting => self.finish(Disposition::Aborted).await,
            Tail::Finished(Disposition::Aborted) => self.cleanup(Disposition::Aborted).await,
            _ => Err(tail.closed_error()),
        }
    }

    async fn finish(&self, disposition: Disposition) -> Result<()> {
        self.journal.finish(&self.marker, disposition).await?;
        self.cleanup(disposition).await
    }

    async fn base_dataset(&self) -> Result<Arc<Dataset>> {
        at_version(self.dataset.clone(), self.marker.base_version).await
    }

    async fn prepare_commit(&self, slot: u64) -> Result<(Transaction, Arc<Dataset>)> {
        let parts: Vec<_> = stream::iter(0..slot)
            .map(|index| async move { self.journal.entry(index).await })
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
        let transactions: Vec<_> = stream::iter(selected.into_iter().map(|(_, attempt)| attempt))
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
        let files: Vec<_> = self
            .part_fragments(&merged)?
            .iter()
            .flat_map(|part| part.files.iter().cloned())
            .collect();
        stream::iter(files)
            .map(|file| {
                let base = base.clone();
                async move {
                    let (store, path) = base.resolve_data_file_location(&file).await?;
                    store.inner.head(&path).await?;
                    Ok::<_, Error>(())
                }
            })
            .buffer_unordered(16)
            .try_for_each(|()| futures::future::ready(Ok(())))
            .await?;
        Ok((merged, base))
    }

    fn merge_parts(&self, transactions: Vec<Transaction>) -> Result<Transaction> {
        let mut transactions = transactions.into_iter();
        let mut operation = transactions
            .next()
            .ok_or_else(|| invalid("no staged transactions"))?
            .operation;
        for transaction in transactions {
            match (&mut operation, transaction.operation) {
                (Operation::Append { fragments }, Operation::Append { fragments: other }) => {
                    fragments.extend(other);
                }
                // Lance's schema equality ignores the top-level metadata map.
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
                ) if schema.fields == other_schema.fields
                    && schema.metadata == other_schema.metadata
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

    fn part_path(&self, attempt: Uuid) -> Path {
        self.journal.path("parts", format!("{attempt}.txn"))
    }

    async fn write_part(&self, path: &Path, transaction: &Transaction) -> Result<()> {
        let mut part = pb::Transaction::try_from(transaction)?;
        // Lance's transaction codec preserves field metadata but omits
        // top-level schema metadata for overwrites.
        if let (
            Operation::Overwrite { schema, .. },
            Some(pb::transaction::Operation::Overwrite(overwrite)),
        ) = (&transaction.operation, &mut part.operation)
        {
            overwrite.schema_metadata = schema
                .metadata
                .iter()
                .map(|(key, value)| (key.clone(), value.as_bytes().to_vec()))
                .collect();
        }
        self.journal
            .store
            .put(path, part.encode_to_vec().into())
            .await?;
        Ok(())
    }

    async fn read_part(&self, path: &Path) -> Result<Transaction> {
        let bytes = self.journal.store.get(path).await?.bytes().await?;
        let mut part = pb::Transaction::decode(bytes).map_err(lance::Error::from)?;
        // Restore the map that Lance's conversion would otherwise discard
        // before checking agreement across the overwrite parts.
        let schema_metadata = match &mut part.operation {
            Some(pb::transaction::Operation::Overwrite(overwrite)) => {
                std::mem::take(&mut overwrite.schema_metadata)
            }
            _ => HashMap::new(),
        };
        let mut transaction: Transaction = part.try_into()?;
        if let Operation::Overwrite { schema, .. } = &mut transaction.operation {
            schema.metadata = schema_metadata
                .into_iter()
                .map(|(key, value)| {
                    let value = String::from_utf8(value).map_err(|_| {
                        invalid("invalid UTF-8 in staged overwrite schema metadata")
                    })?;
                    Ok((key, value))
                })
                .collect::<Result<_>>()?;
        }
        self.part_fragments(&transaction)?;
        Ok(transaction)
    }

    async fn cleanup(&self, disposition: Disposition) -> Result<()> {
        let prefix = self.journal.prefix.clone().join("parts");
        let paths: Vec<_> = self
            .journal
            .store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await?;
        if !paths.is_empty() {
            let keep = self.published_files(disposition).await?;
            for path in paths {
                // Another finalizer can remove the transaction after its data
                // is safe. This also covers a worker cleaning its rejected part.
                let transaction = match self.read_part(&path).await {
                    Ok(transaction) => transaction,
                    Err(Error::ObjectStore {
                        source: object_store::Error::NotFound { .. },
                    }) => continue,
                    Err(error) => return Err(error),
                };
                self.cleanup_part(&path, &transaction, &keep).await?;
            }
        }
        self.journal.delete_metadata().await
    }

    async fn published_files(&self, disposition: Disposition) -> Result<HashSet<String>> {
        let Disposition::Committed {
            version,
            transaction,
        } = disposition
        else {
            return Ok(HashSet::new());
        };
        // The authoritative Lance transaction protects committed data even
        // when the journal has already been partly swept. If the transaction
        // is no longer available, keep the remaining parts for safe recovery.
        let uuid = transaction.to_string();
        let committed = self
            .dataset
            .read_transaction_by_version(version)
            .await?
            .filter(|commit| commit.uuid == uuid)
            .ok_or_else(|| invalid("cannot verify published files for staged write cleanup"))?;
        let fragments = match committed.operation {
            Operation::Append { fragments } | Operation::Overwrite { fragments, .. } => fragments,
            _ => return Err(invalid("staged write published an unexpected operation")),
        };
        Ok(fragments
            .into_iter()
            .flat_map(|fragment| fragment.files)
            .map(|file| file.path)
            .collect())
    }

    async fn cleanup_part(
        &self,
        path: &Path,
        transaction: &Transaction,
        keep: &HashSet<String>,
    ) -> Result<()> {
        for fragment in self.part_fragments(transaction)? {
            for file in &fragment.files {
                if keep.contains(&file.path) {
                    continue;
                }
                let (store, data_path) = self.dataset.resolve_data_file_location(file).await?;
                // Clean Lance-owned sidecars while preserving referenced
                // objects in Managed or External storage.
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
                let mut blob_paths = store.inner.list(Some(&blobs));
                while let Some(blob) = blob_paths.try_next().await? {
                    delete_if_present(&store.inner, &blob.location).await?;
                }
                delete_if_present(&store.inner, &data_path).await?;
            }
        }
        // Keep the reference until all data and its sidecars are safe.
        self.journal.delete(path).await
    }
}

async fn at_version(dataset: Arc<Dataset>, version: u64) -> Result<Arc<Dataset>> {
    if dataset.manifest().version == version {
        Ok(dataset)
    } else {
        Ok(Arc::new(dataset.checkout_version(version).await?))
    }
}

async fn open_journal(dataset: &Dataset, id: &StagedWriteId) -> Result<Journal> {
    let prefix = dataset
        .data_dir()
        .join("_transactions")
        .join(id.upload.to_string());
    let store = dataset.object_store(None).await?;
    // Lance excludes COS from put-if-absent because bucket versioning can
    // make it accept a conflicting creation. On filesystems the pinned
    // object_store publishes Create with a hard link and hides its temp file
    // from journal listings.
    if store.scheme() == "cos" {
        return Err(Error::NotSupported {
            message:
                "staged writes require atomic object creation, which Tencent COS does not guarantee"
                    .into(),
        });
    }
    Ok(Journal {
        store: store.inner.clone(),
        prefix,
    })
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::sync::Arc;

use uuid::Uuid;

#[allow(deprecated)]
use super::{
    AddDataBuilder, AddDataMode, AddResult, BadVectorDimensionHandling, BadVectorValueHandling,
    BaseTable, NaNVectorBehavior,
};
use crate::data::scannable::Scannable;
use crate::embeddings::EmbeddingRegistry;
use crate::{Error, Result};

pub(super) mod native;

/// A resumable write to one table and branch.
///
/// Share [`Self::id`] with workers and reopen it with
/// [`crate::Table::open_write`]. Workers can stage data without publishing a
/// version. After all worker calls finish, explicitly call [`Self::commit`] or
/// [`Self::abort`]. Dropping a handle leaves the session available to others.
#[derive(Debug, Clone)]
pub struct StagedWrite {
    id: StagedWriteId,
    encoded_id: String,
    table: Arc<dyn BaseTable>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
}

impl StagedWrite {
    pub(super) fn new(
        id: StagedWriteId,
        table: Arc<dyn BaseTable>,
        embedding_registry: Arc<dyn EmbeddingRegistry>,
    ) -> Self {
        Self {
            encoded_id: id.to_string(),
            id,
            table,
            embedding_registry,
        }
    }

    /// An opaque identifier to pass to [`crate::Table::open_write`].
    pub fn id(&self) -> &str {
        &self.encoded_id
    }

    /// The mode set when the write was started. Used by SDK data converters.
    #[doc(hidden)]
    pub fn mode(&self) -> AddDataMode {
        self.id.mode.clone()
    }

    /// Schema to use for SDK input conversion. Embedded uses the pinned base.
    #[doc(hidden)]
    pub async fn input_schema(&self) -> Result<arrow_schema::SchemaRef> {
        self.table.staged_write_schema(&self.id).await
    }

    /// Stage data using the table's add preprocessing. An empty input is a no-op.
    ///
    /// On LanceDB Enterprise, [`StagedAddBuilder::execute`] rejects non-empty
    /// overwrite input with top-level schema metadata before uploading any parts.
    /// Field and nested field metadata are supported.
    pub fn add<T: Scannable + 'static>(&self, data: T) -> StagedAddBuilder {
        StagedAddBuilder {
            id: self.id.clone(),
            add: AddDataBuilder::new(
                self.table.clone(),
                Box::new(data),
                Some(self.embedding_registry.clone()),
            )
            .mode(self.mode()),
            idempotency_key: None,
        }
    }

    /// Publish the staged data as one version. A write with no staged rows fails.
    ///
    /// Append can rebase over concurrent appends. Overwrite requires identical
    /// schemas across parts and fails if another write advanced the table since
    /// this write began. If completion reports an unknown outcome, inspect the
    /// table before trying to commit or abort again. On Embedded, retrying
    /// a confirmed commit returns the published version and resumes cleanup.
    pub async fn commit(&self) -> Result<AddResult> {
        self.table.commit_staged_write(&self.id).await
    }

    /// Discard staged data. Repeating an abort is safe and can retry cleanup.
    /// Current Enterprise servers leave unreferenced overwrite files for
    /// storage cleanup after aborting the upload.
    pub async fn abort(&self) -> Result<()> {
        self.table.abort_staged_write(&self.id).await
    }
}

/// Configures one [`StagedWrite::add`] call.
#[derive(Debug)]
pub struct StagedAddBuilder {
    id: StagedWriteId,
    add: AddDataBuilder,
    idempotency_key: Option<String>,
}

impl StagedAddBuilder {
    /// Set a nonempty caller-chosen key. Use the same key and data for retries
    /// of one worker task, with the same input order and batching.
    ///
    /// Enterprise replaces matching parts by key and chunk number. If changed
    /// input produces fewer chunks, the original trailing chunks remain staged.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Configure how NaN values and null elements in vector columns are handled.
    #[deprecated(note = "Use `on_bad_vector_values` instead")]
    #[allow(deprecated)]
    pub fn on_nan_vectors(mut self, behavior: NaNVectorBehavior) -> Self {
        self.add = self.add.on_nan_vectors(behavior);
        self
    }

    /// Configure how NaN values and null elements inside vector columns are handled.
    pub fn on_bad_vector_values(mut self, handling: BadVectorValueHandling) -> Self {
        self.add = self.add.on_bad_vector_values(handling);
        self
    }

    /// Configure how vectors with lengths different from the table schema's fixed
    /// vector dimension are handled.
    pub fn on_bad_vector_dimensions(mut self, handling: BadVectorDimensionHandling) -> Self {
        self.add = self.add.on_bad_vector_dimensions(handling);
        self
    }

    /// Run the worker write. Only [`StagedWrite::commit`] publishes a version.
    pub async fn execute(self) -> Result<()> {
        let key = match self.idempotency_key.as_deref() {
            Some("") => return Err(invalid("idempotency_key must be nonempty")),
            Some(key) => Uuid::new_v5(&self.id.upload, key.as_bytes()),
            None => Uuid::new_v4(),
        };
        self.add
            .parent
            .clone()
            .stage_add(&self.id, self.add, key)
            .await
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct StagedWriteId {
    pub(crate) upload: Uuid,
    pub(crate) mode: AddDataMode,
    // Enterprise has no open-session endpoint. Match the table and branch
    // addressed by the client before accepting the ID. Embedded verifies its
    // stored marker at the selected table and branch instead.
    pub(crate) enterprise_scope: Option<Uuid>,
}

impl StagedWriteId {
    pub(crate) fn validate_scope(&self, enterprise_scope: Option<Uuid>) -> Result<()> {
        if self.enterprise_scope == enterprise_scope {
            Ok(())
        } else {
            Err(invalid("write_id belongs to a different table or branch"))
        }
    }
}

impl Display for StagedWriteId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mode = match self.mode {
            AddDataMode::Append => "append",
            AddDataMode::Overwrite => "overwrite",
        };
        write!(f, "sw1.{mode}.{}", self.upload)?;
        if let Some(scope) = self.enterprise_scope {
            write!(f, ".{scope}")?;
        }
        Ok(())
    }
}

impl FromStr for StagedWriteId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        fn parse(value: &str) -> Option<StagedWriteId> {
            let mut fields = value.split('.');
            if fields.next()? != "sw1" {
                return None;
            }
            let mode = match fields.next()? {
                "append" => AddDataMode::Append,
                "overwrite" => AddDataMode::Overwrite,
                _ => return None,
            };
            let upload = fields.next()?.parse().ok()?;
            let enterprise_scope = match fields.next() {
                Some(scope) => Some(scope.parse().ok()?),
                None => None,
            };
            if fields.next().is_some() {
                return None;
            }
            Some(StagedWriteId {
                upload,
                mode,
                enterprise_scope,
            })
        }
        parse(value).ok_or_else(|| invalid("invalid staged write_id"))
    }
}

pub(super) fn unsupported() -> Error {
    Error::NotSupported {
        message: "staged writes are not supported on this table".into(),
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidInput {
        message: message.into(),
    }
}

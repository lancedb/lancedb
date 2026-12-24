// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lance::dataset::WriteParams;
use lance::table::format::BasePath;
use lance_io::object_store::StorageOptionsProvider;

use crate::{
    Error, Result, Table,
    connection::{merge_storage_options, set_storage_options_provider},
    data::scannable::{Scannable, WithEmbeddingsScannable},
    database::{CreateTableMode, CreateTableRequest, Database},
    embeddings::{EmbeddingDefinition, EmbeddingFunction, EmbeddingRegistry},
    table::{
        BadVectorValueHandling, WriteOptions,
        datafusion::bad_vector_values::handle_bad_vector_values_scannable,
    },
};

pub struct CreateTableBuilder {
    parent: Arc<dyn Database>,
    embeddings: Vec<(EmbeddingDefinition, Arc<dyn EmbeddingFunction>)>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
    on_bad_vector_values: Option<BadVectorValueHandling>,
    source_collect_threshold_bytes: usize,
    request: CreateTableRequest,
}

impl CreateTableBuilder {
    pub(super) fn new(
        parent: Arc<dyn Database>,
        embedding_registry: Arc<dyn EmbeddingRegistry>,
        name: String,
        data: Box<dyn Scannable>,
    ) -> Self {
        Self {
            parent,
            embeddings: Vec::new(),
            embedding_registry,
            on_bad_vector_values: Some(BadVectorValueHandling::Error),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
            request: CreateTableRequest::new(name, data),
        }
    }

    /// Configure how NaN values and null elements in vector columns are handled.
    ///
    /// By default, any vectors containing NaN values or null elements will be
    /// rejected with an error ([`BadVectorValueHandling::Error`]), since these
    /// vectors cannot be indexed for search. Whole null vectors are always
    /// allowed. Call [`CreateTableBuilder::keep_bad_vector_values`] to write NaN
    /// values and null elements as-is.
    ///
    /// # Example
    ///
    /// ```
    /// # use arrow_array::RecordBatch;
    /// # use lancedb::{Connection, table::BadVectorValueHandling};
    /// # async fn create(db: &Connection, data: Vec<RecordBatch>) -> lancedb::Result<()> {
    /// let table = db
    ///     .create_table("my_table", data)
    ///     .on_bad_vector_values(BadVectorValueHandling::Drop)
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn on_bad_vector_values(mut self, handling: BadVectorValueHandling) -> Self {
        self.on_bad_vector_values = Some(handling);
        self
    }

    /// Allow NaN values and null elements inside vector columns to be written
    /// as-is without indexing or searchability.
    pub fn keep_bad_vector_values(mut self) -> Self {
        self.on_bad_vector_values = None;
        self
    }

    pub(crate) fn with_source_collect_threshold_bytes(mut self, bytes: usize) -> Self {
        self.source_collect_threshold_bytes = bytes;
        self
    }

    /// Set the mode for creating the table
    ///
    /// This controls what happens if a table with the given name already exists
    pub fn mode(mut self, mode: CreateTableMode) -> Self {
        self.request.mode = mode;
        self
    }

    /// Apply the given write options when writing the initial data
    ///
    /// LanceDB Enterprise connections reject explicit Lance write parameters with
    /// [`Error::NotSupported`] instead of silently using server defaults.
    pub fn write_options(mut self, write_options: WriteOptions) -> Self {
        self.request.write_options = write_options;
        self
    }

    /// Create the table with an edition, such as `"16"`.
    ///
    /// An edition is a named set of table features and a default data file version.
    /// Every Lance version from that number on can read and write the table. If it
    /// is not set, LanceDB Embedded uses the default of the Lance library and LanceDB
    /// Enterprise uses the default that its operator configured. An explicit data
    /// storage version wins over the edition's.
    ///
    /// ```
    /// # use arrow_array::RecordBatch;
    /// # async fn create(db: &lancedb::Connection, data: Vec<RecordBatch>) -> lancedb::Result<()> {
    /// let table = db
    ///     .create_table("events", data)
    ///     .edition("16")
    ///     .features(["stable_row_ids"])
    ///     .execute()
    ///     .await?;
    /// assert_eq!(table.features().await?.features, "16 +stable_row_ids");
    /// # Ok(())
    /// # }
    /// ```
    pub fn edition(mut self, edition: impl Into<String>) -> Self {
        self.request.edition = Some(edition.into());
        self
    }

    /// Enable table features in addition to those of the edition.
    /// In `exist_ok` mode, an existing table that lacks a requested feature is an error.
    ///
    /// Replaces the features of an earlier call. See [`Table::update_features`] to
    /// change the features of a table that exists.
    pub fn features(mut self, features: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.request.features = features.into_iter().map(Into::into).collect();
        self
    }

    /// Register additional base paths in the new table's manifest.
    ///
    /// The bases are written in the same commit that creates the table, so a
    /// create with data stays a single atomic operation. Blob URIs that fall
    /// under a registered base are stored relative to it instead of as absolute
    /// URIs; see [`Table::fetch_blobs`].
    ///
    /// Set [`BasePath::id`] to `0` to let Lance assign an ID, or to a unique
    /// non-zero value. Pass an empty list to leave the request unchanged.
    ///
    /// When supplying IDs for multiple bases, use distinct explicit non-zero
    /// IDs. The pinned Lance release can collide when one base asks for
    /// automatic allocation (`0`) and another supplies an explicit ID: the
    /// create fails, the table name can remain listed but unopenable, and
    /// retrying with distinct explicit IDs succeeds. Automatic allocation for
    /// every base is supported.
    ///
    /// LanceDB Embedded only.
    ///
    /// [`Table::fetch_blobs`]: crate::table::Table::fetch_blobs
    pub fn initial_bases(mut self, bases: Vec<BasePath>) -> Self {
        let empty = bases.is_empty();
        self.update_lance_write_params(!empty, |params| {
            params.initial_bases = (!empty).then_some(bases);
        });
        self
    }

    /// Store blob URIs that sit outside registered blob bases.
    ///
    /// The row keeps a reference, so the object has to stay readable.
    /// [`Table::fetch_blobs`] reads from that location. Defaults to `false`.
    ///
    /// The opt-in covers only the rows written by this create. A later `add`
    /// must enable it again.
    ///
    /// LanceDB Embedded only.
    ///
    /// [`Table::fetch_blobs`]: crate::table::Table::fetch_blobs
    pub fn allow_external_blob_outside_bases(mut self, allow: bool) -> Self {
        self.update_lance_write_params(allow, |params| {
            params.allow_external_blob_outside_bases = allow;
        });
        self
    }

    /// Apply `update` to the Lance write parameters, creating them only when
    /// `create` is set. A no-op call on a request that has no write parameters
    /// leaves it that way, so default creation does not look customized.
    fn update_lance_write_params(&mut self, create: bool, update: impl FnOnce(&mut WriteParams)) {
        if !create && self.request.write_options.lance_write_params.is_none() {
            return;
        }
        update(
            self.request
                .write_options
                .lance_write_params
                .get_or_insert_default(),
        );
    }

    /// Set an option for the storage layer.
    ///
    /// Options already set on the connection will be inherited by the table,
    /// but can be overridden here.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let store_params = self
            .request
            .write_options
            .lance_write_params
            .get_or_insert(Default::default())
            .store_params
            .get_or_insert(Default::default());
        merge_storage_options(store_params, [(key.into(), value.into())]);
        self
    }

    /// Set multiple options for the storage layer.
    ///
    /// Table-level storage options are not supported by LanceDB Enterprise connections.
    ///
    /// Options already set on the connection will be inherited by the table,
    /// but can be overridden here.
    ///
    /// See available options at <https://docs.lancedb.com/storage/>
    pub fn storage_options(
        mut self,
        pairs: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let store_params = self
            .request
            .write_options
            .lance_write_params
            .get_or_insert(Default::default())
            .store_params
            .get_or_insert(Default::default());
        let updates = pairs
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()));
        merge_storage_options(store_params, updates);
        self
    }

    /// Add an embedding definition to the table.
    ///
    /// The `embedding_name` must match the name of an embedding function that
    /// was previously registered with the connection's [`EmbeddingRegistry`].
    pub fn add_embedding(mut self, definition: EmbeddingDefinition) -> Result<Self> {
        // Early verification of the embedding name
        let embedding_func = self
            .embedding_registry
            .get(&definition.embedding_name)
            .ok_or_else(|| Error::EmbeddingFunctionNotFound {
                name: definition.embedding_name.clone(),
                reason: "No embedding function found in the connection's embedding_registry"
                    .to_string(),
            })?;

        self.embeddings.push((definition, embedding_func));
        Ok(self)
    }

    /// Set the namespace path for the table
    pub fn namespace(mut self, namespace_path: Vec<String>) -> Self {
        self.request.namespace_path = namespace_path;
        self
    }

    /// Set a custom location for the table.
    ///
    /// If not set, the database will derive a location from its URI and the table name.
    /// This is useful when integrating with namespace systems that manage table locations.
    pub fn location(mut self, location: impl Into<String>) -> Self {
        self.request.location = Some(location.into());
        self
    }

    /// Set a storage options provider for automatic credential refresh.
    ///
    /// This allows tables to automatically refresh cloud storage credentials
    /// when they expire, enabling long-running operations on remote storage.
    pub fn storage_options_provider(mut self, provider: Arc<dyn StorageOptionsProvider>) -> Self {
        let store_params = self
            .request
            .write_options
            .lance_write_params
            .get_or_insert(Default::default())
            .store_params
            .get_or_insert(Default::default());
        set_storage_options_provider(store_params, provider);
        self
    }

    /// Execute the create table operation
    pub async fn execute(mut self) -> Result<Table> {
        let embedding_registry = self.embedding_registry.clone();
        let parent = self.parent.clone();

        // If embeddings were configured via add_embedding(), wrap the data
        if !self.embeddings.is_empty() {
            let wrapped_data: Box<dyn Scannable> = Box::new(WithEmbeddingsScannable::try_new(
                self.request.data,
                self.embeddings,
            )?);
            self.request.data = wrapped_data;
        }

        if let Some(handling) = self.on_bad_vector_values {
            self.request.data = handle_bad_vector_values_scannable(self.request.data, handling);
        }

        Ok(Table::new_with_embedding_registry(
            parent.create_table(self.request).await?,
            parent,
            embedding_registry,
        )
        .with_source_collect_threshold_bytes(self.source_collect_threshold_bytes))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        Array, FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator,
        cast::AsArray, record_batch, types::Int32Type,
    };
    use arrow_schema::{ArrowError, DataType, Field, Schema};
    use futures::TryStreamExt;
    use lance_file::version::LanceFileVersion;
    use tempfile::tempdir;

    use crate::{
        arrow::{SendableRecordBatchStream, SimpleRecordBatchStream},
        connect,
        database::listing::{ListingDatabaseOptions, NewTableConfig},
        embeddings::{EmbeddingDefinition, EmbeddingFunction, MemoryRegistry},
        query::{ExecutableQuery, QueryBase, Select},
        test_utils::embeddings::MockEmbed,
    };
    use std::borrow::Cow;

    use super::*;

    #[tokio::test]
    async fn create_empty_table() {
        let db = connect("memory://").execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Float64, false),
        ]));
        db.create_empty_table("name", schema.clone())
            .execute()
            .await
            .unwrap();
        let table = db.open_table("name").execute().await.unwrap();
        assert_eq!(table.schema().await.unwrap(), schema);
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn create_table_in_named_memory_database() {
        let db = connect("memory://foo").execute().await.unwrap();
        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();

        let table = db.create_table("my_table", batch).execute().await.unwrap();

        assert_eq!(table.uri().await.unwrap(), "memory://foo/my_table.lance");
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn create_table_with_default_blob_base_options() {
        // Explicit empty bases and opt-out follow the ordinary create path: no
        // write parameters are attached just because the fluent methods ran.
        let db = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();

        let table = db
            .create_table("no_bases", batch)
            .initial_bases(Vec::new())
            .allow_external_blob_outside_bases(false)
            .execute()
            .await
            .unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 3);
    }

    async fn test_create_table_with_data<T>(data: T)
    where
        T: Scannable + 'static,
    {
        let db = connect("memory://").execute().await.unwrap();
        let schema = data.schema();
        db.create_table("data_table", data).execute().await.unwrap();
        let table = db.open_table("data_table").execute().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 3);
        assert_eq!(table.schema().await.unwrap(), schema);
    }

    #[tokio::test]
    async fn create_table_with_batch() {
        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        test_create_table_with_data(batch).await;
    }

    #[tokio::test]
    async fn test_create_table_with_vec_batch() {
        let data = vec![
            record_batch!(("id", Int64, [1, 2])).unwrap(),
            record_batch!(("id", Int64, [3])).unwrap(),
        ];
        test_create_table_with_data(data).await;
    }

    #[tokio::test]
    async fn test_create_table_with_record_batch_reader() {
        let data = vec![
            record_batch!(("id", Int64, [1, 2])).unwrap(),
            record_batch!(("id", Int64, [3])).unwrap(),
        ];
        let schema = data[0].schema();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            RecordBatchIterator::new(data.into_iter().map(Ok), schema.clone()),
        );
        test_create_table_with_data(reader).await;
    }

    #[tokio::test]
    async fn test_create_table_with_stream() {
        let data = vec![
            record_batch!(("id", Int64, [1, 2])).unwrap(),
            record_batch!(("id", Int64, [3])).unwrap(),
        ];
        let schema = data[0].schema();
        let inner = futures::stream::iter(data.into_iter().map(Ok));
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
            schema,
            stream: inner,
        });
        test_create_table_with_data(stream).await;
    }

    #[derive(Debug)]
    struct MyError;

    impl std::fmt::Display for MyError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "MyError occurred")
        }
    }

    impl std::error::Error for MyError {}

    #[tokio::test]
    async fn test_create_preserves_reader_error() {
        let first_batch = record_batch!(("id", Int64, [1, 2])).unwrap();
        let schema = first_batch.schema();
        let iterator = vec![
            Ok(first_batch),
            Err(ArrowError::ExternalError(Box::new(MyError))),
        ];
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(
            RecordBatchIterator::new(iterator.into_iter(), schema.clone()),
        );

        let db = connect("memory://").execute().await.unwrap();
        let result = db.create_table("failing_table", reader).execute().await;

        assert!(result.is_err());
        // TODO: when we upgrade to Lance 2.0.0, this should pass
        // assert!(matches!(result, Err(Error::External { source})
        //     if source.downcast_ref::<MyError>().is_some()
        // ));
    }

    #[tokio::test]
    async fn test_create_preserves_stream_error() {
        let first_batch = record_batch!(("id", Int64, [1, 2])).unwrap();
        let schema = first_batch.schema();
        let iterator = vec![
            Ok(first_batch),
            Err(Error::External {
                source: Box::new(MyError),
            }),
        ];
        let stream = futures::stream::iter(iterator);
        let stream: SendableRecordBatchStream = Box::pin(SimpleRecordBatchStream {
            schema: schema.clone(),
            stream,
        });

        let db = connect("memory://").execute().await.unwrap();
        let result = db
            .create_table("failing_stream_table", stream)
            .execute()
            .await;

        assert!(result.is_err());
        // TODO: when we upgrade to Lance 2.0.0, this should pass
        // assert!(matches!(result, Err(Error::External { source})
        //     if source.downcast_ref::<MyError>().is_some()
        // ));
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_create_table_with_storage_options() {
        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let db = connect("memory://").execute().await.unwrap();

        let table = db
            .create_table("options_table", batch)
            .storage_option("timeout", "30s")
            .storage_options([("retry_count", "3")])
            .execute()
            .await
            .unwrap();

        let final_options = table.storage_options().await.unwrap();
        assert_eq!(final_options.get("timeout"), Some(&"30s".to_string()));
        assert_eq!(final_options.get("retry_count"), Some(&"3".to_string()));
    }

    #[tokio::test]
    async fn test_create_table_unregistered_embedding() {
        let db = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("text", Utf8, ["hello", "world"])).unwrap();

        // Try to add an embedding that doesn't exist in the registry
        let result = db
            .create_table("embed_table", batch)
            .add_embedding(EmbeddingDefinition::new(
                "text",
                "nonexistent_embedding_function",
                None::<&str>,
            ));

        match result {
            Err(Error::EmbeddingFunctionNotFound { name, .. }) => {
                assert_eq!(name, "nonexistent_embedding_function");
            }
            Err(other) => panic!("Expected EmbeddingFunctionNotFound error, got: {:?}", other),
            Ok(_) => panic!("Expected error, but got Ok"),
        }
    }

    #[tokio::test]
    async fn test_create_table_already_exists() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let db = connect(uri).execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        db.create_empty_table("test", schema.clone())
            .execute()
            .await
            .unwrap();
        db.create_empty_table("test", schema)
            .mode(CreateTableMode::exist_ok(|mut req| {
                req.index_cache_size = Some(16);
                req
            }))
            .execute()
            .await
            .unwrap();
        let other_schema = Arc::new(Schema::new(vec![Field::new("y", DataType::Int32, false)]));
        assert!(
            db.create_empty_table("test", other_schema.clone())
                .execute()
                .await
                .is_err()
        ); // TODO: assert what this error is
        let overwritten = db
            .create_empty_table("test", other_schema.clone())
            .mode(CreateTableMode::Overwrite)
            .execute()
            .await
            .unwrap();
        assert_eq!(other_schema, overwritten.schema().await.unwrap());
    }

    #[tokio::test]
    #[rstest::rstest]
    #[case::non_nullable_list_item(DataType::new_fixed_size_list(DataType::Float32, 2, false))]
    #[case::renamed_list_item(DataType::FixedSizeList(
        Arc::new(Field::new("element", DataType::Float32, true)),
        2
    ))]
    #[case::string_view(DataType::Utf8View)]
    async fn test_create_table_exist_ok_with_lance_normalized_type(#[case] data_type: DataType) {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let db = connect(uri).execute().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("x", data_type.clone(), false)]));
        db.create_empty_table("test", schema.clone())
            .execute()
            .await
            .unwrap();
        db.create_empty_table("test", schema)
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap();

        let nullable_schema = Arc::new(Schema::new(vec![Field::new("x", data_type, true)]));
        let result = db
            .create_empty_table("test", nullable_schema)
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await;
        assert!(matches!(result, Err(Error::Schema { .. })));
    }

    /// `exist_ok` must reopen the table at the requested location, not the one at the
    /// default location of a table with the same name.
    #[tokio::test]
    #[rstest::rstest]
    #[case::original_schema(false)]
    #[case::normalized_schema(true)]
    async fn test_create_table_exist_ok_opens_requested_location(#[case] nullable_item: bool) {
        let tmp_dir = tempdir().unwrap();
        let db = connect(tmp_dir.path().join("db").to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let location = tmp_dir.path().join("elsewhere").join("test.lance");
        let location = location.to_str().unwrap();

        let item = Arc::new(Field::new("item", DataType::Float32, nullable_item));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vector", DataType::FixedSizeList(item.clone(), 2), false),
        ]));
        let batch_with_id = |id: i32| {
            let vector = FixedSizeListArray::new(
                item.clone(),
                2,
                Arc::new(Float32Array::from(vec![1.0, 2.0])),
                None,
            );
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![id])), Arc::new(vector)],
            )
            .unwrap()
        };
        db.create_table("test", batch_with_id(10))
            .execute()
            .await
            .unwrap();
        db.create_table("test", batch_with_id(20))
            .location(location)
            .execute()
            .await
            .unwrap();

        let table = db
            .create_empty_table("test", schema.clone())
            .location(location)
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap();

        assert_eq!(table.uri().await.unwrap(), location);
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let ids = batches
            .iter()
            .flat_map(|batch| batch["id"].as_primitive::<Int32Type>().values().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(ids, [20]);
    }

    #[tokio::test]
    #[rstest::rstest]
    #[case(LanceFileVersion::Legacy)]
    #[case(LanceFileVersion::Stable)]
    async fn test_create_table_with_storage_version(
        #[case] data_storage_version: LanceFileVersion,
    ) {
        let db = connect("memory://")
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    data_storage_version: Some(data_storage_version),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("legacy_table", batch)
            .execute()
            .await
            .unwrap();

        let native_table = table.as_native().unwrap();
        let storage_format = native_table
            .manifest()
            .await
            .unwrap()
            .data_storage_format
            .lance_file_format();
        // Compare resolved versions since Stable/Next are aliases that resolve at storage time
        assert_eq!(storage_format, data_storage_version.resolve());
    }

    /// Helper to get the auto cleanup config keys from a table's manifest
    async fn get_auto_cleanup_config(table: &crate::Table) -> (Option<String>, Option<String>) {
        let native_table = table.as_native().unwrap();
        let config = &native_table.manifest().await.unwrap().config;
        (
            config.get("lance.auto_cleanup.interval").cloned(),
            config.get("lance.auto_cleanup.older_than").cloned(),
        )
    }

    #[tokio::test]
    async fn test_auto_cleanup_defaults() {
        // With no configuration, auto cleanup is not enabled and no config keys
        // are written to the manifest.
        let db = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("default_cleanup", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert!(interval.is_none());
        assert!(older_than.is_none());
    }

    #[tokio::test]
    async fn test_auto_cleanup_custom_interval() {
        let db = connect("memory://")
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    auto_cleanup_interval: Some(10),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("custom_interval", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert_eq!(interval.unwrap(), "10");
        // older_than should still be the default (14 days)
        assert_eq!(older_than.unwrap(), "14days");
    }

    #[tokio::test]
    async fn test_auto_cleanup_custom_older_than() {
        let db = connect("memory://")
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    auto_cleanup_older_than_secs: Some(3600),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("custom_older_than", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        // interval should still be the default (20)
        assert_eq!(interval.unwrap(), "20");
        assert_eq!(older_than.unwrap(), "1h");
    }

    #[tokio::test]
    async fn test_auto_cleanup_custom_both() {
        let db = connect("memory://")
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    auto_cleanup_interval: Some(5),
                    auto_cleanup_older_than_secs: Some(86400),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("custom_both", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert_eq!(interval.unwrap(), "5");
        assert_eq!(older_than.unwrap(), "1day");
    }

    #[tokio::test]
    async fn test_auto_cleanup_disabled() {
        let db = connect("memory://")
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    auto_cleanup_interval: Some(0),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("disabled_cleanup", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert!(interval.is_none());
        assert!(older_than.is_none());
    }

    #[tokio::test]
    async fn test_auto_cleanup_disabled_wins_over_older_than() {
        // Regression test: interval=0 (disable sentinel) must win over a
        // simultaneously-set older_than_secs. Previously the older_than block
        // would silently re-enable cleanup with default interval.
        let db = connect("memory://")
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    auto_cleanup_interval: Some(0),
                    auto_cleanup_older_than_secs: Some(3600),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("disabled_wins", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert!(interval.is_none());
        assert!(older_than.is_none());
    }

    #[tokio::test]
    async fn test_auto_cleanup_disabled_wins_via_storage_options() {
        let db = connect("memory://")
            .storage_options([
                ("auto_cleanup_interval", "0"),
                ("auto_cleanup_older_than_secs", "3600"),
            ])
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("disabled_wins_storage", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert!(interval.is_none());
        assert!(older_than.is_none());
    }

    #[tokio::test]
    async fn test_auto_cleanup_older_than_secs_out_of_range() {
        let db = connect("memory://")
            .database_options(&ListingDatabaseOptions {
                new_table_config: NewTableConfig {
                    auto_cleanup_older_than_secs: Some(u64::MAX),
                    ..Default::default()
                },
                ..Default::default()
            })
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let err = db
            .create_table("bad_older_than", batch)
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::InvalidInput { .. }),
            "expected InvalidInput, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_auto_cleanup_via_storage_options() {
        // Users can also pass these as storage_options strings (the Python/Node path)
        let db = connect("memory://")
            .storage_options([
                ("auto_cleanup_interval", "50"),
                ("auto_cleanup_older_than_secs", "7200"),
            ])
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("storage_opts_cleanup", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert_eq!(interval.unwrap(), "50");
        assert_eq!(older_than.unwrap(), "2h");
    }

    #[tokio::test]
    async fn test_auto_cleanup_disabled_via_storage_options() {
        let db = connect("memory://")
            .storage_options([("auto_cleanup_interval", "0")])
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int64, [1, 2, 3])).unwrap();
        let table = db
            .create_table("storage_opts_disabled", batch)
            .execute()
            .await
            .unwrap();

        let (interval, older_than) = get_auto_cleanup_config(&table).await;
        assert!(interval.is_none());
        assert!(older_than.is_none());
    }

    #[tokio::test]
    async fn test_create_table_with_embedding() {
        // Register the mock embedding function
        let registry = Arc::new(MemoryRegistry::new());
        let mock_embedding: Arc<dyn EmbeddingFunction> = Arc::new(MockEmbed::new("mock", 4));
        registry.register("mock", mock_embedding).unwrap();

        // Connect with the custom registry
        let conn = connect("memory://")
            .embedding_registry(registry)
            .execute()
            .await
            .unwrap();

        // Create data without the embedding column
        let batch = record_batch!(("text", Utf8, ["hello", "world", "test"])).unwrap();

        // Create table with add_embedding - embeddings should be computed automatically
        let table = conn
            .create_table("embed_test", batch)
            .add_embedding(EmbeddingDefinition::new(
                "text",
                "mock",
                Some("text_embedding"),
            ))
            .unwrap()
            .execute()
            .await
            .unwrap();

        // Verify row count
        assert_eq!(table.count_rows(None).await.unwrap(), 3);

        // Verify the schema includes the embedding column
        let result_schema = table.schema().await.unwrap();
        assert_eq!(result_schema.fields().len(), 2);
        assert_eq!(result_schema.field(0).name(), "text");
        assert_eq!(result_schema.field(1).name(), "text_embedding");

        // Verify the embedding column has the correct type
        assert!(matches!(
            result_schema.field(1).data_type(),
            DataType::FixedSizeList(_, 4)
        ));

        // Query to verify the embeddings were computed
        let results: Vec<RecordBatch> = table
            .query()
            .select(Select::columns(&["text", "text_embedding"]))
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);

        // Check that all rows have embedding values (not null)
        for batch in &results {
            let embedding_col = batch.column(1);
            assert_eq!(embedding_col.null_count(), 0);
            assert_eq!(embedding_col.len(), batch.num_rows());
        }

        // Verify the schema metadata contains the column definitions
        assert!(
            result_schema
                .metadata
                .contains_key("lancedb::column_definitions"),
            "Schema metadata should contain column definitions"
        );
    }

    #[tokio::test]
    async fn test_create_empty_table_with_embeddings() {
        #[derive(Debug, Clone)]
        struct MockEmbedding {
            dim: usize,
        }

        impl EmbeddingFunction for MockEmbedding {
            fn name(&self) -> &str {
                "test_embedding"
            }

            fn source_type(&self) -> Result<Cow<'_, DataType>> {
                Ok(Cow::Owned(DataType::Utf8))
            }

            fn dest_type(&self) -> Result<Cow<'_, DataType>> {
                Ok(Cow::Owned(DataType::new_fixed_size_list(
                    DataType::Float32,
                    self.dim as i32,
                    true,
                )))
            }

            fn compute_source_embeddings(&self, source: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
                let len = source.len();
                let values = vec![1.0f32; len * self.dim];
                let values = Arc::new(Float32Array::from(values));
                let field = Arc::new(Field::new("item", DataType::Float32, true));
                Ok(Arc::new(FixedSizeListArray::new(
                    field,
                    self.dim as i32,
                    values,
                    None,
                )))
            }

            fn compute_query_embeddings(&self, _input: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
                unimplemented!()
            }
        }

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let db = connect(uri).execute().await.unwrap();

        let embed_func = Arc::new(MockEmbedding { dim: 128 });
        db.embedding_registry()
            .register("test_embedding", embed_func.clone())
            .unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)]));
        let ed = EmbeddingDefinition {
            source_column: "name".to_owned(),
            dest_column: Some("name_embedding".to_owned()),
            embedding_name: "test_embedding".to_owned(),
        };

        let table = db
            .create_empty_table("test", schema)
            .mode(CreateTableMode::Overwrite)
            .add_embedding(ed)
            .unwrap()
            .execute()
            .await
            .unwrap();

        let table_schema = table.schema().await.unwrap();
        assert!(table_schema.column_with_name("name").is_some());
        assert!(table_schema.column_with_name("name_embedding").is_some());

        let embedding_field = table_schema.field_with_name("name_embedding").unwrap();
        assert_eq!(
            embedding_field.data_type(),
            &DataType::new_fixed_size_list(DataType::Float32, 128, true)
        );

        let input_batch = record_batch!(("name", Utf8, ["Alice", "Bob", "Charlie"])).unwrap();
        table.add(input_batch).execute().await.unwrap();

        let results = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        let batch = &results[0];
        assert_eq!(batch.num_rows(), 3);
        assert!(batch.column_by_name("name_embedding").is_some());

        let embedding_col = batch
            .column_by_name("name_embedding")
            .unwrap()
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(embedding_col.len(), 3);
    }

    #[tokio::test]
    async fn create_table_rejects_nan_vectors_by_default_and_allows_keep() {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("vec", DataType::FixedSizeList(item.clone(), 2), true),
        ]));

        let nan_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(
                    FixedSizeListArray::try_new(
                        item.clone(),
                        2,
                        Arc::new(Float32Array::from(vec![1.0, f32::NAN])),
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();

        let err = conn
            .create_table("nan_default", nan_batch.clone())
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("NaN or null"),
            "expected NaN or null error, got: {err}"
        );

        let null_elem_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(
                    FixedSizeListArray::try_new(
                        item.clone(),
                        2,
                        Arc::new(Float32Array::from(vec![Some(1.0), None])),
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let err = conn
            .create_table("null_elem", null_elem_batch)
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("NaN or null"),
            "expected NaN or null error, got: {err}"
        );

        // Whole-null parent vectors are allowed by default.
        let whole_null_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(
                    FixedSizeListArray::try_new(
                        item,
                        2,
                        Arc::new(Float32Array::from(vec![0.0, 0.0])),
                        Some(arrow_buffer::NullBuffer::from(vec![false])),
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let tbl = conn
            .create_table("whole_null", whole_null_batch)
            .execute()
            .await
            .unwrap();
        assert_eq!(tbl.count_rows(None).await.unwrap(), 1);

        // Opting into keep_bad_vector_values allows creating with NaN vectors.
        let kept_tbl = conn
            .create_table("nan_keep", nan_batch)
            .keep_bad_vector_values()
            .execute()
            .await
            .unwrap();
        assert_eq!(kept_tbl.count_rows(None).await.unwrap(), 1);
    }
}

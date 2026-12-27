// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{collections::HashMap, sync::Arc};

use arrow_array::RecordBatch;
use futures::{StreamExt, TryStreamExt, stream};
use lance_core::ROW_ID;

use crate::{
    Error, Result, Table,
    arrow::{SendableRecordBatchStream, SimpleRecordBatchStream},
    connect,
    database::{CreateTableMode, CreateTableRequest, Database},
    dataloader::permutation::{
        shuffle::{PERMUTATION_SHUFFLE_RUN_ROWS, Shuffler, ShufflerConfig},
        sort::{sort_by_column_chunked, sort_by_split_id},
        split::{SplitStrategy, Splitter},
        util::{TemporaryDirectory, rename_column},
        window::{FixedWindows, ScanOptions, WindowSpec},
    },
    query::{ExecutableQuery, QueryBase, QueryExecutionOptions, Select},
    table::snapshot::count_mismatch_error,
};

pub const SRC_ROW_ID_COL: &str = "row_id";

pub const SPLIT_NAMES_CONFIG_KEY: &str = "split_names";

/// Base table version the permutation was built against.
pub const BASE_VERSION_CONFIG_KEY: &str = "base_version";

/// Base table branch the permutation was built against.  Absent means main.
pub const BASE_BRANCH_CONFIG_KEY: &str = "base_branch";

pub const DEFAULT_MEMORY_LIMIT: usize = 100 * 1024 * 1024;

/// Rows per batch when the scan reads only row ids.
const ROW_ID_SCAN_BATCH_ROWS: u32 = 64 * 1024;

/// Where to store the permutation table
#[derive(Debug, Clone, Default)]
enum PermutationDestination {
    /// The permutation table is a temporary table in memory
    #[default]
    Temporary,
    /// The permutation table is a permanent table in a database
    Permanent {
        database: Arc<dyn Database>,
        table_name: String,
        namespace_path: Vec<String>,
        mode: PermutationPersistMode,
    },
}

/// How a persisted permutation table handles an existing table of the same name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PermutationPersistMode {
    /// Fail if the destination table already exists.
    #[default]
    Create,
    /// Replace the destination table with the new plan.
    ///
    /// The previous table version remains readable by handles that were already
    /// opened against it.
    Overwrite,
}

/// Options for storing a permutation table in a database.
#[derive(Debug, Clone, Default)]
pub struct PermutationPersistOptions {
    /// The namespace path to create the table in. Empty means the root namespace.
    pub namespace_path: Vec<String>,
    /// Whether an existing table may be replaced.
    pub mode: PermutationPersistMode,
}

/// Configuration for creating a permutation table
#[derive(Debug, Default)]
pub struct PermutationConfig {
    /// Splitting configuration
    split_strategy: SplitStrategy,
    /// Optional names for the splits
    split_names: Option<Vec<String>>,
    /// Shuffle strategy
    shuffle_strategy: ShuffleStrategy,
    /// Permute windows of rows instead of rows
    windows: Option<WindowSpec>,
    /// Optional filter to apply to the base table
    filter: Option<String>,
    /// Whether every response must say which snapshot it read
    strict_snapshot: bool,
    /// Whether the filtered scan may use scalar indexes; `None` keeps the default
    use_scalar_index: Option<bool>,
    /// Directory to use for temporary files
    temp_dir: TemporaryDirectory,
    /// Destination
    destination: PermutationDestination,
}

/// Strategy for shuffling the data.
#[derive(Debug, Clone, Default)]
pub enum ShuffleStrategy {
    /// The data is randomly shuffled
    ///
    /// A seed can be provided to make the shuffle deterministic.
    ///
    /// If a clump size is provided, then data will be shuffled in small blocks of contiguous rows.
    /// This decreases the overall randomization but can improve I/O performance when reading from
    /// cloud storage.
    ///
    /// For example, a clump size of 16 will means we will shuffle blocks of 16 contiguous rows.  This
    /// will mean 16x fewer IOPS but these 16 rows will always be close together and this can influence
    /// the performance of the model.  Note: shuffling within clumps can still be done at read time but
    /// this will only provide a local shuffle and not a global shuffle.
    Random {
        seed: Option<u64>,
        clump_size: Option<u64>,
    },
    /// The data is not shuffled
    ///
    /// This is useful for debugging and testing.
    #[default]
    None,
}

/// Builder for creating a permutation table.
///
/// A permutation table is a table that stores split assignments and a shuffled order of rows.  This
/// can be used to create a permutation reader that reads rows in the order defined by the permutation.
///
/// The permutation table is not a materialized copy of the underlying data and can be very lightweight.
/// It is not a view of the underlying data and is not a copy of the data.  It is a separate table that
/// stores just row id and split id, or, for [windows](PermutationBuilder::with_windows), each
/// window's position and split id.
pub struct PermutationBuilder {
    config: PermutationConfig,
    base_table: Table,
}

impl PermutationBuilder {
    pub fn new(base_table: Table) -> Self {
        Self {
            config: PermutationConfig::default(),
            base_table,
        }
    }

    /// Configures the strategy for assigning rows to splits.
    ///
    /// For example, it is common to create a test/train split of the data.  Splits can also be used
    /// to limit the number of rows.  For example, to only use 10% of the data in a permutation you can
    /// create a single split with 10% of the data.
    ///
    /// Splits are _not_ required for parallel processing.  A single split can be loaded in parallel across
    /// multiple processes and multiple nodes.
    ///
    /// The default is a single split that contains all rows.
    ///
    /// An optional list of names can be provided for the splits.  This is for convenience and the names
    /// will be stored in the permutation table's config metadata.
    pub fn with_split_strategy(
        mut self,
        split_strategy: SplitStrategy,
        split_names: Option<Vec<String>>,
    ) -> Self {
        self.config.split_strategy = split_strategy;
        self.config.split_names = split_names;
        self
    }

    /// Configures the strategy for shuffling the data.
    ///
    /// The default is to shuffle the data randomly at row-level granularity (no clump size) and
    /// with a random seed.
    pub fn with_shuffle_strategy(mut self, shuffle_strategy: ShuffleStrategy) -> Self {
        self.config.shuffle_strategy = shuffle_strategy;
        self
    }

    /// Makes each entry of the permutation a window of consecutive rows.
    ///
    /// This is for models whose training sample is a stretch of rows, such as
    /// part of a time series or a robot episode. Splitting and shuffling then
    /// apply to whole windows. A [`PermutationReader`](super::reader::PermutationReader)
    /// returns one row per window, whose columns are fixed-size lists of the
    /// window's values. With [`WindowSpec::offsets`], each column can have a window
    /// of its own.
    ///
    /// Overlapping windows share rows, so a random split can put the same row in
    /// two splits. To keep a run of rows in one split, use
    /// [`SplitStrategy::Hash`] on the window key.
    ///
    /// ```
    /// use lancedb::dataloader::permutation::{builder::PermutationBuilder, window::WindowSpec};
    ///
    /// # async fn windows(frames: lancedb::Table) -> lancedb::Result<()> {
    /// // 16-frame windows every 4 frames, never crossing between episodes
    /// let plan = PermutationBuilder::new(frames)
    ///     .with_windows(WindowSpec::fixed_by_key(16, 4, "episode_id"))
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_windows(mut self, windows: WindowSpec) -> Self {
        self.config.windows = Some(windows);
        self
    }

    /// Configures a filter to apply to the base table.
    ///
    /// Only rows matching the filter will be included in the permutation.
    pub fn with_filter(mut self, filter: String) -> Self {
        self.config.filter = Some(filter);
        self
    }

    /// Controls whether the filter may be evaluated with scalar indexes, both
    /// in the scan that loads row ids and in the row count.
    ///
    /// By default, a scalar index on a filtered column is used when available.
    /// Passing `false` evaluates the filter by scanning the column data instead,
    /// which can be faster for filters that select a large share of the table.
    /// The permutation contains the same rows either way. See
    /// [`QueryBase::use_scalar_index`] for the limits of this option.
    pub fn with_use_scalar_index(mut self, enabled: bool) -> Self {
        self.config.use_scalar_index = Some(enabled);
        self
    }

    /// Requires every response to confirm which snapshot of the base table it read.
    ///
    /// The permutation is always planned against one version of the base table,
    /// and building fails if a response says that the table was dropped and
    /// created again. By default, a server that does not say which snapshot it
    /// read is trusted to have read that version. With `true`, that is an
    /// [`Error::SnapshotVerification`], and so is a base table whose snapshots
    /// cannot be identified, such as one in memory.
    ///
    /// This applies to building. To read the permutation strictly too, use
    /// [`PermutationReader::try_from_tables_strict`](super::reader::PermutationReader::try_from_tables_strict).
    ///
    /// ```
    /// use lancedb::dataloader::permutation::builder::PermutationBuilder;
    ///
    /// # async fn strict(table: lancedb::Table) -> lancedb::Result<()> {
    /// let plan = PermutationBuilder::new(table)
    ///     .with_strict_snapshot(true)
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_strict_snapshot(mut self, strict: bool) -> Self {
        self.config.strict_snapshot = strict;
        self
    }

    /// Configures the directory to use for temporary files.
    ///
    /// The default is to use the operating system's default temporary directory.
    pub fn with_temp_dir(mut self, temp_dir: TemporaryDirectory) -> Self {
        self.config.temp_dir = temp_dir;
        self
    }

    /// Stores the permutation as a table in a database
    ///
    /// By default, the permutation is stored in memory.  If this method is called then
    /// the permutation will be stored as a table in the given database. The table is
    /// created in the root namespace and an existing table is not replaced; use
    /// [`Self::persist_with_options`] to choose a namespace or overwrite mode.
    pub fn persist(self, database: Arc<dyn Database>, table_name: String) -> Self {
        self.persist_with_options(database, table_name, PermutationPersistOptions::default())
    }

    /// Stores the permutation as a table in a database with explicit options.
    ///
    /// This is the same as [`Self::persist`] but lets the caller select the target
    /// namespace and whether an existing table may be overwritten.
    pub fn persist_with_options(
        mut self,
        database: Arc<dyn Database>,
        table_name: String,
        options: PermutationPersistOptions,
    ) -> Self {
        self.config.destination = PermutationDestination::Permanent {
            database,
            table_name,
            namespace_path: options.namespace_path,
            mode: options.mode,
        };
        self
    }

    /// Replaces the stream's schema metadata with the permutation config.
    ///
    /// The scan of the base table can carry the base table's schema metadata (e.g. Hugging
    /// Face's `huggingface` key).  That metadata describes columns the permutation table does
    /// not have, and its keys could collide with the config keys, so it is dropped rather
    /// than merged.
    fn add_config_metadata(
        data: SendableRecordBatchStream,
        metadata: HashMap<String, String>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = data.schema().as_ref().clone().with_metadata(metadata);
        let schema = Arc::new(schema);
        let schema_clone = schema.clone();
        // `RecordBatch::with_schema` only accepts a superset of the batch's schema, which a
        // schema with replaced metadata is not, so rebuild the batch around the new schema.
        let stream = data.and_then(move |batch| {
            std::future::ready(
                RecordBatch::try_new(schema.clone(), batch.columns().to_vec()).map_err(Error::from),
            )
        });
        Ok(Box::pin(SimpleRecordBatchStream {
            schema: schema_clone,
            stream,
        }))
    }

    /// Fail at the end of `rows` unless there were `counted` of them.
    ///
    /// The server counts and scans in separate requests, and a count does not say
    /// which snapshot it is for.
    fn check_scanned_rows(
        &self,
        rows: SendableRecordBatchStream,
        counted: u64,
        version: u64,
    ) -> SendableRecordBatchStream {
        let schema = rows.schema();
        let table = self.base_table.name().to_string();
        let branch = self.base_table.current_branch();
        let is_filtered = self.config.filter.is_some();
        let mut scanned = 0;
        let end = stream::once(std::future::ready(None));
        let stream = rows.map(Some).chain(end).filter_map(move |batch| {
            std::future::ready(match batch {
                Some(Ok(batch)) => {
                    scanned += batch.num_rows() as u64;
                    Some(Ok(batch))
                }
                Some(error) => Some(error),
                None if scanned == counted => None,
                None => Some(Err(count_mismatch_error(
                    &table,
                    branch.as_deref(),
                    version,
                    counted,
                    scanned,
                    is_filtered,
                ))),
            })
        });
        Box::pin(SimpleRecordBatchStream { schema, stream })
    }

    /// Options for the scan that loads row ids.
    ///
    /// The default batches are so short that handling them dominates a scan of nothing but row
    /// ids. Longer ones are used only when no other column is read, because a long batch of
    /// text or vectors could take a lot of memory. Remote tables keep the server's batch
    /// sizes.
    fn scan_execution_options(&self) -> QueryExecutionOptions {
        // What `ExecutableQuery::execute` uses
        let mut options = QueryExecutionOptions::default().with_optional_max_batch_length(None);
        let reads_only_row_ids = self.config.filter.is_none()
            && !matches!(
                self.config.split_strategy,
                SplitStrategy::Hash { .. }
                    | SplitStrategy::Calculated { .. }
                    | SplitStrategy::Weighted { .. }
            );
        if reads_only_row_ids {
            options.max_batch_length = ROW_ID_SCAN_BATCH_ROWS;
        }
        options
    }

    /// Builds the permutation table and stores it in the given database.
    ///
    /// For an RTE-enabled table, the permutation describes the published base
    /// version selected at build time. WAL writes that have yet to reach that
    /// base version are outside the permutation.
    pub async fn build(self) -> Result<Table> {
        let memory_limit = std::env::var("LANCEDB_PERM_BUILDER_MEMORY_LIMIT")
            .unwrap_or_else(|_| DEFAULT_MEMORY_LIMIT.to_string())
            .parse::<usize>()
            .unwrap_or_else(|_| {
                log::error!(
                    "Failed to parse LANCEDB_PERM_BUILDER_MEMORY_LIMIT, using default: {}",
                    DEFAULT_MEMORY_LIMIT
                );
                DEFAULT_MEMORY_LIMIT
            });
        self.build_with_sort_memory_limit(memory_limit).await
    }

    pub(crate) async fn build_with_sort_memory_limit(
        mut self,
        memory_limit: usize,
    ) -> Result<Table> {
        // Remote tables resolve latest independently for each request, and a
        // native handle can refresh or answer a query from a namespace server.
        // Use a separate pinned handle so count, projection, and scan all refer
        // to one snapshot without changing the caller's table checkout state. Pin
        // before anything is counted, so that all of it describes the same commit.
        let (base_table, base_snapshot) = self
            .base_table
            .identified_snapshot(self.config.strict_snapshot)
            .await?;
        self.base_table = base_table;

        // The handle above is already pinned to one version.  Record which one, so a
        // reader -- in a DataLoader worker, against a table that has since moved --
        // resolves these row addresses against the same snapshot.  The commit tells
        // that version from the same version of a table created again.
        let base_version = self.base_table.version().await?;
        let base_branch = self.base_table.current_branch();

        let scan = ScanOptions {
            filter: self.config.filter.clone(),
            use_scalar_index: self.config.use_scalar_index,
            temp_dir: self.config.temp_dir.clone(),
            memory_limit,
        };
        let windows = match self.config.windows.take() {
            Some(spec) => Some(Arc::new(
                FixedWindows::plan(spec, &self.base_table, &scan).await?,
            )),
            None => None,
        };

        let splitter = Splitter::new(
            self.config.temp_dir.clone(),
            self.config.split_strategy.clone(),
        );

        let num_rows = match &windows {
            Some(windows) => windows.num_windows,
            None => {
                self.base_table
                    .count_base_rows(self.config.filter.clone(), self.config.use_scalar_index)
                    .await? as u64
            }
        };

        self.config.split_strategy.validate(num_rows)?;
        // A sampling strategy's output row count (num_samples) differs from its input row count
        // (num_rows); every other strategy's output matches its input. The shuffler
        // must be told the former, not assume it always equals the latter.
        // Plan the output row count before scanning so invalid or unrepresentable
        // dimensions fail fast before materialization.
        let output_rows = splitter.try_output_row_count(num_rows)?;

        // First pass, apply filter and load row ids.  `Shuffler` permutes positions, so
        // every rank must scan the rows in the same order to build the same permutation.
        let rows = if let Some(windows) = &windows {
            windows.stream(&self.config.split_strategy)?
        } else {
            let rows = scan.apply(self.base_table.query().select(Select::columns(&[ROW_ID])));
            // Might need to load additional columns to calculate splits (e.g. hash columns or
            // calculated split id)
            let rows = splitter
                .project(rows)
                .execute_with_options(self.scan_execution_options())
                .await?;
            if base_snapshot.is_some() && self.base_table.as_native().is_none() {
                self.check_scanned_rows(rows, num_rows, base_version)
            } else {
                rows
            }
        };
        // Splits are assigned by position, so the scan has to arrive in a fixed order.
        let rows =
            if windows.is_some() || self.base_table.base_table().scan_order_is_deterministic() {
                rows
            } else {
                sort_by_column_chunked(
                    rows,
                    ROW_ID,
                    self.config.temp_dir.clone(),
                    memory_limit,
                    false,
                )
                .await?
            };
        let split_data = splitter.apply(rows, num_rows).await?;

        // Shuffle data if requested
        let shuffled = match self.config.shuffle_strategy {
            ShuffleStrategy::None => split_data,
            ShuffleStrategy::Random { seed, clump_size } => {
                let shuffler = Shuffler::new(ShufflerConfig {
                    seed,
                    clump_size,
                    temp_dir: self.config.temp_dir.clone(),
                    max_rows_per_file: PERMUTATION_SHUFFLE_RUN_ROWS,
                });
                shuffler.shuffle(split_data, output_rows).await?
            }
        };

        // We want the final permutation to be sorted by split_id. Sort only when there can be
        // multiple splits and either the splitter did not already order by split_id or a
        // subsequent shuffle mixed rows across splits.
        let needs_sort = !splitter.has_single_split()
            && (!splitter.orders_by_split_id()
                || !matches!(self.config.shuffle_strategy, ShuffleStrategy::None));

        let sorted = if needs_sort {
            sort_by_split_id(shuffled, self.config.temp_dir.clone(), memory_limit).await?
        } else {
            shuffled
        };

        let entries = match &windows {
            Some(windows) => windows.entries(sorted)?,
            None => rename_column(sorted, ROW_ID, SRC_ROW_ID_COL)?,
        };

        let mut metadata = HashMap::from([(
            BASE_VERSION_CONFIG_KEY.to_string(),
            base_version.to_string(),
        )]);
        if let Some(snapshot) = &base_snapshot {
            snapshot.write_metadata(&mut metadata);
        }
        if let Some(windows) = &windows {
            metadata.extend([windows.config()?]);
        }
        // Version numbers are per-branch, so the branch is part of the coordinate.
        if let Some(branch) = &base_branch {
            metadata.insert(BASE_BRANCH_CONFIG_KEY.to_string(), branch.clone());
        }
        if let Some(split_names) = &self.config.split_names {
            metadata.insert(
                SPLIT_NAMES_CONFIG_KEY.to_string(),
                serde_json::to_string(split_names).map_err(|e| Error::Other {
                    message: format!("Failed to serialize split names: {}", e),
                    source: Some(e.into()),
                })?,
            );
        }
        let streaming_data = Self::add_config_metadata(entries, metadata)?;

        let (name, database) = match &self.config.destination {
            PermutationDestination::Permanent {
                database,
                table_name,
                ..
            } => (table_name.as_str(), database.clone()),
            PermutationDestination::Temporary => {
                let conn = connect("memory:///").execute().await?;
                ("permutation", conn.database().clone())
            }
        };

        let mut create_table_request =
            CreateTableRequest::new(name.to_string(), Box::new(streaming_data));
        if let PermutationDestination::Permanent {
            namespace_path,
            mode,
            ..
        } = &self.config.destination
        {
            create_table_request.namespace_path = namespace_path.clone();
            create_table_request.mode = match mode {
                PermutationPersistMode::Create => CreateTableMode::Create,
                PermutationPersistMode::Overwrite => CreateTableMode::Overwrite,
            };
        }

        let table = database.create_table(create_table_request).await?;

        Ok(Table::new(table, database))
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Int32Type;
    use lance_datagen::{BatchCount, RowCount};

    use crate::{
        arrow::LanceDbDatagenExt,
        connect,
        dataloader::permutation::split::{SPLIT_ID_COLUMN, SplitSizes},
    };

    use super::*;

    /// Stands in for a namespace server whose table has advanced past the local
    /// dataset. A pushed-down query reads this newer row instead of the local
    /// snapshot.
    #[derive(Debug, Default)]
    struct ServerLatestNamespace {
        query_table_calls: std::sync::atomic::AtomicUsize,
        latest_row_id: u64,
    }

    #[async_trait::async_trait]
    impl lance_namespace::LanceNamespace for ServerLatestNamespace {
        fn namespace_id(&self) -> String {
            "server-latest".to_string()
        }

        async fn query_table(
            &self,
            _request: lance_namespace::models::QueryTableRequest,
        ) -> lance::Result<bytes::Bytes> {
            self.query_table_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            use arrow_array::UInt64Array;
            use arrow_schema::{DataType, Field, Schema};

            let schema = Arc::new(Schema::new(vec![Field::new(
                ROW_ID,
                DataType::UInt64,
                false,
            )]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(UInt64Array::from(vec![self.latest_row_id]))],
            )
            .unwrap();
            let mut body = Vec::new();
            {
                let mut writer =
                    arrow_ipc::writer::FileWriter::try_new(&mut body, &schema).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
            }
            Ok(bytes::Bytes::from(body))
        }
    }

    #[tokio::test]
    async fn test_long_scan_batches_only_for_row_ids() {
        let db = connect("memory:///").execute().await.unwrap();
        let data = lance_datagen::gen_batch()
            .col("id", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(1));
        let table = db.create_table("base", data).execute().await.unwrap();

        let hash = SplitStrategy::Hash {
            columns: vec!["id".to_string()],
            split_weights: vec![1, 1],
            discard_weight: 0,
        };
        let calculated = SplitStrategy::Calculated {
            calculation: "id % 2".to_string(),
        };
        let weighted = SplitStrategy::Weighted {
            weight: "id".to_string(),
            num_samples: 5,
            replacement: true,
            sizes: SplitSizes::Fixed(1),
            seed: None,
        };
        let short = QueryExecutionOptions::default().max_batch_length;
        for (strategy, filter, expected) in [
            (SplitStrategy::NoSplit, None, ROW_ID_SCAN_BATCH_ROWS),
            (SplitStrategy::NoSplit, Some("id > 3"), short),
            (hash, None, short),
            (calculated, None, short),
            (weighted, None, short),
        ] {
            let mut builder =
                PermutationBuilder::new(table.clone()).with_split_strategy(strategy.clone(), None);
            if let Some(filter) = filter {
                builder = builder.with_filter(filter.to_string());
            }
            assert_eq!(
                builder.scan_execution_options().max_batch_length,
                expected,
                "strategy={strategy:?} filter={filter:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_permutation_table_only_stores_row_id_and_split_id() {
        let temp_dir = tempfile::tempdir().unwrap();

        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let initial_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .col("col_b", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(10));
        let data_table = db
            .create_table("base_tbl", initial_data)
            .execute()
            .await
            .unwrap();

        let permutation_table = PermutationBuilder::new(data_table.clone())
            .with_split_strategy(
                SplitStrategy::Sequential {
                    sizes: SplitSizes::Percentages(vec![0.5, 0.5]),
                },
                None,
            )
            .with_filter("col_a > 57".to_string())
            .build()
            .await
            .unwrap();

        let schema = permutation_table.schema().await.unwrap();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec!["row_id", "split_id"],
            "Permutation table should only contain row_id and split_id columns, but found: {:?}",
            field_names,
        );
    }

    #[tokio::test]
    async fn test_percentage_splits_preserve_exact_quotas() {
        let db = connect("memory://").execute().await.unwrap();
        let data = lance_datagen::gen_batch()
            .col("value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(1));
        let table = db.create_table("base_tbl", data).execute().await.unwrap();

        for (ratios, expected) in [
            (vec![0.01, 0.495, 0.495], vec![1, 49, 50]),
            (vec![0.29, 0.355, 0.355], vec![29, 35, 36]),
            (vec![0.07, 0.313, 0.313, 0.304], vec![7, 32, 31, 30]),
        ] {
            let ratios = SplitSizes::Percentages(ratios);
            for strategy in [
                SplitStrategy::Sequential {
                    sizes: ratios.clone(),
                },
                SplitStrategy::Random {
                    sizes: ratios.clone(),
                    seed: Some(42),
                    clump_size: None,
                },
                SplitStrategy::Bootstrap {
                    num_samples: 100,
                    sizes: ratios,
                    seed: Some(42),
                },
            ] {
                let permutation = PermutationBuilder::new(table.clone())
                    .with_split_strategy(strategy, None)
                    .build()
                    .await
                    .unwrap();
                let batches = permutation
                    .query()
                    .execute()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                let mut counts = vec![0; expected.len()];
                for batch in batches {
                    for id in batch[SPLIT_ID_COLUMN]
                        .as_any()
                        .downcast_ref::<arrow_array::UInt64Array>()
                        .unwrap()
                        .values()
                    {
                        counts[*id as usize] += 1;
                    }
                }
                assert_eq!(counts, expected);
            }
        }
    }

    #[tokio::test]
    async fn test_permutation_builder_use_scalar_index_keeps_rows() {
        let db = connect("memory://").execute().await.unwrap();
        let data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(10));
        let table = db.create_table("base_tbl", data).execute().await.unwrap();
        table
            .create_index(&["col_a"], crate::index::Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();

        let row_ids = |use_scalar_index: Option<bool>| {
            let table = table.clone();
            async move {
                let mut builder =
                    PermutationBuilder::new(table).with_filter("col_a >= 250".to_string());
                if let Some(enabled) = use_scalar_index {
                    builder = builder.with_use_scalar_index(enabled);
                }
                let permutation = builder.build().await.unwrap();
                let mut ids = permutation
                    .query()
                    .execute()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
                    .iter()
                    .flat_map(|batch| {
                        batch[SRC_ROW_ID_COL]
                            .as_any()
                            .downcast_ref::<arrow_array::UInt64Array>()
                            .unwrap()
                            .values()
                            .to_vec()
                    })
                    .collect::<Vec<_>>();
                ids.sort_unstable();
                ids
            }
        };

        let indexed = row_ids(None).await;
        assert_eq!(indexed.len(), 750);
        assert_eq!(row_ids(Some(false)).await, indexed);
        assert_eq!(row_ids(Some(true)).await, indexed);
    }

    #[tokio::test]
    async fn test_count_base_rows_use_scalar_index_false_skips_index() {
        let session = Arc::new(lance::session::Session::default());
        let db = connect("memory://")
            .session(session.clone())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(10));
        let table = db.create_table("base_tbl", data).execute().await.unwrap();
        table
            .create_index(&["col_a"], crate::index::Index::BTree(Default::default()))
            .execute()
            .await
            .unwrap();

        let count = |use_scalar_index: Option<bool>| {
            let table = table.clone();
            let session = session.clone();
            async move {
                let before = session.index_cache_stats().await;
                let rows = table
                    .count_base_rows(Some("col_a >= 250".to_string()), use_scalar_index)
                    .await
                    .unwrap();
                let after = session.index_cache_stats().await;
                let lookups = (after.hits + after.misses) - (before.hits + before.misses);
                (rows, lookups)
            }
        };

        let (indexed_rows, indexed_lookups) = count(None).await;
        let (scanned_rows, scanned_lookups) = count(Some(false)).await;
        assert_eq!(indexed_rows, 750);
        assert_eq!(scanned_rows, indexed_rows);
        assert!(
            scanned_lookups < indexed_lookups,
            "a count with use_scalar_index(false) must not open the scalar index: \
             {scanned_lookups} index cache lookups vs {indexed_lookups} by default"
        );
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn test_remote_permutation_builder_forwards_use_scalar_index() {
        // Enterprise tables reject use_scalar_index(false) before sending the
        // query, so the error proves the builder's filtered scan carries it.
        let table = Table::new_with_handler("remote_base", |request| match request.url().path() {
            "/v1/table/remote_base/describe/" => http::Response::builder()
                .status(200)
                .body(br#"{"version":1,"schema":{"fields":[]}}"#.to_vec())
                .unwrap(),
            "/v1/table/remote_base/count_rows/" => http::Response::builder()
                .status(200)
                .body(b"1".to_vec())
                .unwrap(),
            // Finding out which snapshot the table is at; this server does not say.
            "/v1/table/remote_base/query/" => {
                let body = request.body().unwrap().as_bytes().unwrap();
                let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert!(
                    body["filter"].is_null(),
                    "the filtered scan must not be sent"
                );
                let mut file = Vec::new();
                let schema = arrow_schema::Schema::empty();
                arrow_ipc::writer::FileWriter::try_new(&mut file, &schema)
                    .unwrap()
                    .finish()
                    .unwrap();
                http::Response::builder()
                    .status(200)
                    .header("content-type", "application/vnd.apache.arrow.file")
                    .body(file)
                    .unwrap()
            }
            path => panic!("unexpected request: {path}"),
        });

        let Err(err) = PermutationBuilder::new(table)
            .with_filter("value > 0".to_string())
            .with_use_scalar_index(false)
            .build()
            .await
        else {
            panic!("the builder's scan must carry use_scalar_index(false)");
        };
        assert!(
            matches!(&err, Error::NotSupported { message }
                if message.contains("use_scalar_index(false)")),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_native_scan_order_is_deterministic() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(1));
        let table = db.create_table("t", data).execute().await.unwrap();

        // Native tables skip the canonicalizing sort; remote does not.
        assert!(table.base_table().scan_order_is_deterministic());

        // A main/latest handle may answer from a namespace server, and its
        // QueryTable request carries no order. The local native scan guarantee
        // does not extend to that path.
        let mut pushed_down = table.as_native().unwrap().clone();
        pushed_down.namespace_client = Some(Arc::new(ServerLatestNamespace::default()));
        pushed_down
            .pushdown_operations
            .insert(crate::connection::NamespaceClientPushdownOperation::QueryTable);
        let pushed_down: Arc<dyn crate::table::BaseTable> = Arc::new(pushed_down);
        let pushed_down = Table::from(pushed_down);
        assert!(!pushed_down.base_table().scan_order_is_deterministic());
    }

    /// The builder must pin one native snapshot before it counts or scans. A
    /// namespace-backed latest handle can otherwise count local rows, scan
    /// server-latest rows, and record the local version as if they agreed.
    #[tokio::test]
    async fn test_native_permutation_builder_pins_namespace_pushdown() {
        use std::sync::atomic::Ordering;

        use arrow_array::{cast::AsArray, types::UInt64Type};

        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(1));
        let table = db.create_table("base_tbl", data).execute().await.unwrap();

        let namespace = Arc::new(ServerLatestNamespace {
            latest_row_id: 10,
            ..Default::default()
        });
        let mut native = table.as_native().unwrap().clone();
        native.namespace_client = Some(namespace.clone());
        native
            .pushdown_operations
            .insert(crate::connection::NamespaceClientPushdownOperation::QueryTable);
        let native: Arc<dyn crate::table::BaseTable> = Arc::new(native);
        let table = Table::from(native);

        let permutation = PermutationBuilder::new(table.clone())
            .build()
            .await
            .unwrap();

        assert_eq!(
            namespace.query_table_calls.load(Ordering::SeqCst),
            0,
            "the builder must read its pinned local snapshot, not server-latest rows"
        );
        assert_eq!(permutation.count_rows(None).await.unwrap(), 10);

        let batches: Vec<RecordBatch> = permutation
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let ids: Vec<u64> = batches
            .iter()
            .flat_map(|batch| {
                batch[SRC_ROW_ID_COL]
                    .as_primitive::<UInt64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, (0..10).collect::<Vec<_>>());

        let recorded = permutation
            .schema()
            .await
            .unwrap()
            .metadata
            .get(BASE_VERSION_CONFIG_KEY)
            .expect("permutation should record its base version")
            .parse::<u64>()
            .unwrap();
        assert_eq!(recorded, table.version().await.unwrap());
    }

    /// `snapshot_at_current_version` is the builder's one-snapshot hook. With
    /// read refresh enabled, the caller can advance while the pin stays put.
    #[tokio::test]
    async fn test_native_snapshot_pins_count_scan_and_version() {
        use std::time::Duration;

        use crate::connection::ConnectBuilder;

        let temp_dir = tempfile::tempdir().unwrap();
        let db = ConnectBuilder::new(temp_dir.path().to_str().unwrap())
            .read_consistency_interval(Duration::ZERO)
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(1));
        let table = db.create_table("base_tbl", data).execute().await.unwrap();

        let snapshot = table
            .base_table()
            .snapshot_at_current_version()
            .await
            .unwrap()
            .expect("native tables should provide an independent pinned handle");
        let version = snapshot.version().await.unwrap();
        assert_eq!(snapshot.count_rows(None).await.unwrap(), 10);

        let more_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(5), BatchCount::from(1));
        table.add(more_data).execute().await.unwrap();
        assert!(table.version().await.unwrap() > version);

        assert_eq!(snapshot.version().await.unwrap(), version);
        assert_eq!(snapshot.count_rows(None).await.unwrap(), 10);
        let batches: Vec<RecordBatch> = Table::from(snapshot)
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
        assert_eq!(table.count_rows(None).await.unwrap(), 15);
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn test_remote_permutation_builder_pins_snapshot() {
        use std::sync::{
            Mutex,
            atomic::{AtomicU64, Ordering},
        };

        use arrow_array::{RecordBatch, UInt64Array};
        use arrow_schema::{DataType, Field, Schema};

        let row_ids = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                ROW_ID,
                DataType::UInt64,
                false,
            )])),
            vec![Arc::new(UInt64Array::from(vec![100]))],
        )
        .unwrap();
        let mut query_body = Vec::new();
        {
            let mut writer =
                arrow_ipc::writer::FileWriter::try_new(&mut query_body, &row_ids.schema()).unwrap();
            writer.write(&row_ids).unwrap();
            writer.finish().unwrap();
        }

        let latest = Arc::new(AtomicU64::new(7));
        let expected_snapshot = Arc::new(AtomicU64::new(7));
        let planning_versions = Arc::new(Mutex::new(Vec::new()));
        let latest_ref = latest.clone();
        let expected_snapshot_ref = expected_snapshot.clone();
        let planning_versions_ref = planning_versions.clone();
        let table = Table::new_with_handler("remote_base", move |request| {
            let path = request.url().path();
            let body = request
                .body()
                .and_then(|body| body.as_bytes())
                .map(|body| serde_json::from_slice::<serde_json::Value>(body).unwrap());

            match path {
                "/v1/table/remote_base/describe/" => {
                    let requested = body.as_ref().and_then(|body| body["version"].as_u64());
                    let version = requested.unwrap_or_else(|| latest_ref.load(Ordering::SeqCst));
                    http::Response::builder()
                        .status(200)
                        .body(
                            format!(r#"{{"version":{version},"schema":{{"fields":[]}}}}"#)
                                .into_bytes(),
                        )
                        .unwrap()
                }
                "/v1/table/remote_base/count_rows/" => {
                    let body = body.unwrap();
                    let version = body["version"].as_u64().unwrap();
                    assert_eq!(version, expected_snapshot_ref.load(Ordering::SeqCst));
                    assert_eq!(body["predicate"], "value > 0");
                    assert_eq!(body["use_rte"], false);
                    planning_versions_ref.lock().unwrap().push(version);

                    // Simulate a concurrent append after count_rows. An unpinned
                    // scan would now resolve version 8 and include different rows.
                    latest_ref.store(8, Ordering::SeqCst);
                    http::Response::builder()
                        .status(200)
                        .body(b"1".to_vec())
                        .unwrap()
                }
                // This server does not say which snapshot it read, so the version
                // is pinned from the describe response.
                "/v1/table/remote_base/query/" if body.as_ref().unwrap()["k"] == 1 => {
                    http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.file")
                        .body(query_body.clone())
                        .unwrap()
                }
                "/v1/table/remote_base/query/" => {
                    let body = body.unwrap();
                    let version = body["version"].as_u64().unwrap();
                    assert_eq!(version, expected_snapshot_ref.load(Ordering::SeqCst));
                    assert_eq!(body["filter"], "value > 0");
                    assert_eq!(body["columns"], serde_json::json!([ROW_ID]));
                    assert_eq!(body["use_rte"], false);
                    planning_versions_ref.lock().unwrap().push(version);
                    http::Response::builder()
                        .status(200)
                        .header("content-type", "application/vnd.apache.arrow.file")
                        .body(query_body.clone())
                        .unwrap()
                }
                _ => panic!("unexpected request: {path}"),
            }
        });

        let permutation = PermutationBuilder::new(table.clone())
            .with_filter("value > 0".to_string())
            .build()
            .await
            .unwrap();
        assert_eq!(permutation.count_rows(None).await.unwrap(), 1);

        // Building uses a separate handle and must not pin the caller's table.
        assert_eq!(table.version().await.unwrap(), 8);

        // An explicit checkout is copied as-is and remains checked out afterward.
        expected_snapshot.store(6, Ordering::SeqCst);
        table.checkout(6).await.unwrap();
        let permutation = PermutationBuilder::new(table.clone())
            .with_filter("value > 0".to_string())
            .build()
            .await
            .unwrap();
        assert_eq!(permutation.count_rows(None).await.unwrap(), 1);
        assert_eq!(table.version().await.unwrap(), 6);
        assert_eq!(*planning_versions.lock().unwrap(), vec![7, 7, 6, 6]);
    }

    /// The `(row_id, split_id)` pairs of a permutation, in stored order.
    async fn stored_entries(permutation: &Table) -> Vec<(u64, u64)> {
        use arrow::{array::AsArray, datatypes::UInt64Type};

        let batches = permutation.query().execute().await.unwrap();
        let batches: Vec<RecordBatch> = batches.try_collect().await.unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                let [rows, splits] = [SRC_ROW_ID_COL, SPLIT_ID_COLUMN]
                    .map(|name| batch[name].as_primitive::<UInt64Type>().values());
                rows.iter().copied().zip(splits.iter().copied())
            })
            .collect()
    }

    #[tokio::test]
    async fn test_weighted_permutation_reads_every_occurrence() {
        use crate::dataloader::permutation::reader::PermutationReader;
        use arrow::array::AsArray;

        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("id", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(5), BatchCount::from(4));
        let base = db.create_table("base", data).execute().await.unwrap();

        // Rows 0 to 9 pass the filter and only 8 and 9 have a weight above 0.
        let build = |name: &str| {
            PermutationBuilder::new(base.clone())
                .with_filter("id < 10".to_string())
                .with_split_strategy(
                    SplitStrategy::Weighted {
                        weight: "CASE WHEN id > 7 THEN id - 7 ELSE 0 END".to_string(),
                        num_samples: 60,
                        replacement: true,
                        sizes: SplitSizes::Fixed(2),
                        seed: Some(7),
                    },
                    None,
                )
                .with_shuffle_strategy(ShuffleStrategy::Random {
                    seed: Some(7),
                    clump_size: None,
                })
                .persist(db.database().clone(), name.to_string())
                .build()
        };
        let plan = build("plan").await.unwrap();
        let entries = stored_entries(&plan).await;
        assert_eq!(
            entries,
            stored_entries(&build("again").await.unwrap()).await
        );

        // The stored plan keeps the repeats, and reading it returns each one in its place.
        let reopened = db.open_table("plan").execute().await.unwrap();
        assert_eq!(entries, stored_entries(&reopened).await);
        for split in [0, 1] {
            let expected = entries
                .iter()
                .filter(|(_, s)| *s == split)
                .map(|(row, _)| *row as i32)
                .collect::<Vec<_>>();
            assert_eq!(expected.len(), 30);
            assert!(expected.iter().all(|id| [8, 9].contains(id)));

            let reader = PermutationReader::try_from_tables(
                base.base_table().clone(),
                reopened.base_table().clone(),
                split,
            )
            .await
            .unwrap();
            let offsets = (0..30).collect::<Vec<_>>();
            let batch = reader.take_offsets(&offsets, Select::All).await.unwrap();
            assert_eq!(batch["id"].as_primitive::<Int32Type>().values(), &expected);
        }
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn test_remote_weighted_permutation_ignores_scan_order() {
        use crate::dataloader::permutation::split::SAMPLE_WEIGHT_COLUMN;
        use arrow_array::{ArrayRef, Float32Array, UInt64Array};
        use std::sync::atomic::{AtomicBool, Ordering};

        // The server returns rows in a different order for every scan.
        let reversed = Arc::new(AtomicBool::new(false));
        let table = Table::new_with_handler("remote_base", move |request| {
            let path = request.url().path();
            let response = http::Response::builder().status(200);
            match path {
                "/v1/table/remote_base/describe/" => response
                    .body(br#"{"version":7,"schema":{"fields":[]}}"#.to_vec())
                    .unwrap(),
                "/v1/table/remote_base/count_rows/" => response.body(b"20".to_vec()).unwrap(),
                "/v1/table/remote_base/query/" => {
                    let body = request.body().unwrap().as_bytes().unwrap();
                    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
                    // One row, to learn which snapshot the server reads. It does not say.
                    let is_scan = body["k"] != 1;
                    if is_scan {
                        assert_eq!(body["version"], 7);
                        let columns = body["columns"].to_string();
                        assert!(columns.contains("importance * 2"), "{columns}");
                    }

                    let mut rows = (0..20u64).collect::<Vec<_>>();
                    if is_scan && reversed.fetch_xor(true, Ordering::SeqCst) {
                        rows.reverse();
                    }
                    let weights = rows.iter().map(|row| (row % 4) as f32);
                    let batch = RecordBatch::try_from_iter([
                        (
                            SAMPLE_WEIGHT_COLUMN,
                            Arc::new(Float32Array::from_iter_values(weights)) as ArrayRef,
                        ),
                        (ROW_ID, Arc::new(UInt64Array::from(rows)) as ArrayRef),
                    ])
                    .unwrap();
                    let mut bytes = Vec::new();
                    {
                        let mut writer =
                            arrow_ipc::writer::FileWriter::try_new(&mut bytes, &batch.schema())
                                .unwrap();
                        writer.write(&batch).unwrap();
                        writer.finish().unwrap();
                    }
                    response
                        .header("content-type", "application/vnd.apache.arrow.file")
                        .body(bytes)
                        .unwrap()
                }
                _ => panic!("unexpected request: {path}"),
            }
        });

        for (replacement, num_samples) in [(true, 100), (false, 10)] {
            let build = || {
                PermutationBuilder::new(table.clone())
                    .with_split_strategy(
                        SplitStrategy::Weighted {
                            weight: "importance * 2".to_string(),
                            num_samples,
                            replacement,
                            sizes: SplitSizes::Fixed(1),
                            seed: Some(1),
                        },
                        None,
                    )
                    .build()
            };
            let entries = stored_entries(&build().await.unwrap()).await;
            assert_eq!(entries.len(), num_samples as usize);
            assert!(entries.iter().all(|(row, _)| row % 4 != 0));
            assert_eq!(entries, stored_entries(&build().await.unwrap()).await);
        }
    }

    #[tokio::test]
    async fn test_permutation_records_base_version() {
        let temp_dir = tempfile::tempdir().unwrap();

        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let initial_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(2));
        let data_table = db
            .create_table("base_tbl", initial_data)
            .execute()
            .await
            .unwrap();

        let build_version = data_table.version().await.unwrap();
        let permutation_table = PermutationBuilder::new(data_table.clone())
            .build()
            .await
            .unwrap();

        let recorded = permutation_table
            .schema()
            .await
            .unwrap()
            .metadata
            .get(BASE_VERSION_CONFIG_KEY)
            .expect("permutation should record the base version")
            .parse::<u64>()
            .unwrap();
        assert_eq!(recorded, build_version);

        // Advancing the base table must not move the recorded version.
        let more_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(50), BatchCount::from(1));
        data_table.add(more_data).execute().await.unwrap();
        assert!(data_table.version().await.unwrap() > recorded);
        assert_eq!(
            permutation_table
                .schema()
                .await
                .unwrap()
                .metadata
                .get(BASE_VERSION_CONFIG_KEY)
                .unwrap()
                .parse::<u64>()
                .unwrap(),
            recorded,
        );
    }

    /// Version numbers are per-branch, so a permutation built on a branch must record
    /// it -- a worker reopens by name and lands on main at the same number.
    #[tokio::test]
    async fn test_permutation_records_base_branch() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let initial_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(1));
        let data_table = db
            .create_table("base_tbl", initial_data)
            .execute()
            .await
            .unwrap();

        let branch = data_table
            .create_branch("exp", lance::dataset::refs::Ref::from(("main", 1)))
            .await
            .unwrap();
        let permutation_table = PermutationBuilder::new(branch.clone())
            .build()
            .await
            .unwrap();

        let metadata = permutation_table.schema().await.unwrap().metadata.clone();
        assert_eq!(
            metadata.get(BASE_BRANCH_CONFIG_KEY).map(String::as_str),
            Some("exp")
        );

        // Main records nothing, so an absent key keeps meaning main.
        let main_permutation = PermutationBuilder::new(data_table.clone())
            .build()
            .await
            .unwrap();
        assert!(
            !main_permutation
                .schema()
                .await
                .unwrap()
                .metadata
                .contains_key(BASE_BRANCH_CONFIG_KEY)
        );
    }

    #[tokio::test]
    async fn test_build_does_not_pin_the_callers_table() {
        let temp_dir = tempfile::tempdir().unwrap();

        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let initial_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(1));
        let data_table = db
            .create_table("base_tbl", initial_data)
            .execute()
            .await
            .unwrap();

        PermutationBuilder::new(data_table.clone())
            .build()
            .await
            .unwrap();

        // The builder pins its own handle; the caller's must still track latest.
        let more_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(50), BatchCount::from(1));
        data_table.add(more_data).execute().await.unwrap();
        assert_eq!(data_table.count_rows(None).await.unwrap(), 150);
    }

    #[tokio::test]
    async fn test_permutation_builder() {
        let temp_dir = tempfile::tempdir().unwrap();

        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let initial_data = lance_datagen::gen_batch()
            .col("some_value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(10));
        let data_table = db
            .create_table("mytbl", initial_data)
            .execute()
            .await
            .unwrap();

        let permutation_table = PermutationBuilder::new(data_table.clone())
            .with_filter("some_value > 57".to_string())
            .with_split_strategy(
                SplitStrategy::Random {
                    seed: Some(42),
                    sizes: SplitSizes::Percentages(vec![0.05, 0.30]),
                    clump_size: None,
                },
                None,
            )
            .build()
            .await
            .unwrap();

        // Potentially brittle seed-dependent values below
        assert_eq!(permutation_table.count_rows(None).await.unwrap(), 330);
        assert_eq!(
            permutation_table
                .count_rows(Some("split_id = 0".to_string()))
                .await
                .unwrap(),
            47
        );
        assert_eq!(
            permutation_table
                .count_rows(Some("split_id = 1".to_string()))
                .await
                .unwrap(),
            283
        );
    }

    #[tokio::test]
    async fn test_oversized_random_split_keeps_seeded_order() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(4096), BatchCount::from(1));
        let base = db.create_table("base", data).execute().await.unwrap();

        let builder = || {
            PermutationBuilder::new(base.clone())
                .with_split_strategy(
                    SplitStrategy::Random {
                        seed: Some(42),
                        sizes: SplitSizes::Counts(vec![1000, 1000, 1000]),
                        clump_size: None,
                    },
                    None,
                )
                .with_filter("value >= 8".to_string())
                .with_temp_dir(TemporaryDirectory::None)
        };
        let read = |table: Table| async move {
            let stream = table.query().execute().await.unwrap();
            let schema = stream.schema();
            let batches: Vec<_> = stream.try_collect().await.unwrap();
            arrow::compute::concat_batches(&schema, &batches).unwrap()
        };

        let reference = read(
            builder()
                .build_with_sort_memory_limit(DEFAULT_MEMORY_LIMIT)
                .await
                .unwrap(),
        )
        .await;
        let memory_limit = 64 * 1024;
        let bounded = read(
            builder()
                .build_with_sort_memory_limit(memory_limit)
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(bounded.num_rows(), 3000);
        assert_eq!(bounded, reference);

        // With the compact 8-byte/row split-bucket sorter, 3000 rows (~24 KiB) fit in 64 KiB
        // even with an explicit post-split shuffle, and match the default budget bit-for-bit.
        let shuffled_default = read(
            builder()
                .with_shuffle_strategy(ShuffleStrategy::Random {
                    seed: Some(13),
                    clump_size: None,
                })
                .build_with_sort_memory_limit(DEFAULT_MEMORY_LIMIT)
                .await
                .unwrap(),
        )
        .await;
        let shuffled_64k = read(
            builder()
                .with_shuffle_strategy(ShuffleStrategy::Random {
                    seed: Some(13),
                    clump_size: None,
                })
                .build_with_sort_memory_limit(memory_limit)
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(shuffled_64k, shuffled_default);

        // A budget smaller than the 3000 * 8 = 24 KiB bucket storage still enforces the limit
        // and surfaces the override hint when spilling is disabled.
        let error = builder()
            .with_shuffle_strategy(ShuffleStrategy::Random {
                seed: Some(13),
                clump_size: None,
            })
            .build_with_sort_memory_limit(16 * 1024)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("LANCEDB_PERM_BUILDER_MEMORY_LIMIT")
        );
    }

    #[rstest::rstest]
    #[case::plain(SplitStrategy::NoSplit)]
    #[case::hash(SplitStrategy::Hash {
        columns: vec!["value".into()],
        split_weights: vec![1],
        discard_weight: 0,
    })]
    #[case::calculated(SplitStrategy::Calculated { calculation: "id % 1".into() })]
    #[tokio::test]
    async fn test_permutation_reads_published_rte_base_rows(#[case] strategy: SplitStrategy) {
        use crate::dataloader::permutation::reader::PermutationReader;
        use crate::query::QueryExecutionOptions;
        use crate::table::RTEWriteSpec;
        use arrow_array::{Int32Array, RecordBatchIterator};
        use arrow_schema::{DataType, Field, Schema};

        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]));
        let data = |ids: Vec<i32>, values: Vec<i32>| {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Int32Array::from(values)),
                ],
            )
            .unwrap();
            Box::new(RecordBatchIterator::new([Ok(batch)], schema.clone()))
                as Box<dyn arrow_array::RecordBatchReader + Send>
        };
        let table = db
            .create_table("tbl", data(vec![1, 2, 3], vec![10, 20, 30]))
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge.execute(data(vec![2, 4], vec![2, 40])).await.unwrap();

        let mut live = table
            .query()
            .only_if("value >= 20")
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .flat_map(|batch| {
                batch["value"]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        live.sort_unstable();
        assert_eq!(live, [30, 40]);

        let plan = PermutationBuilder::new(table.clone())
            .with_split_strategy(strategy, None)
            .with_filter("value >= 20".into())
            .build()
            .await
            .unwrap();
        let reader = PermutationReader::try_from_tables(
            table.base_table().clone(),
            plan.base_table().clone(),
            0,
        )
        .await
        .unwrap();
        assert_eq!(reader.count_rows(), 2);
        let selection = Select::columns(&["value"]);
        let batches = reader
            .read(selection.clone(), QueryExecutionOptions::default())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        let values = |batch: &RecordBatch| {
            batch["value"]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .to_vec()
        };
        let order = values(&batch);
        let mut membership = order.clone();
        membership.sort_unstable();
        assert_eq!(membership, [20, 30]);
        let repeated = reader
            .take_offsets(&[1, 0, 1], selection.clone())
            .await
            .unwrap();
        assert_eq!(values(&repeated), [order[1], order[0], order[1]]);
        let empty = reader.take_offsets(&[], selection).await.unwrap();
        assert_eq!(empty.schema(), repeated.schema());
        assert_eq!(empty.num_rows(), 0);
    }

    /// Base table schema metadata (e.g. Hugging Face's `huggingface` key) describes the base
    /// table's columns, so the permutation table drops it and keeps only its own config.
    #[tokio::test]
    async fn test_permutation_over_table_with_schema_metadata() {
        use arrow_array::{Int64Array, RecordBatchIterator};
        use arrow_schema::{DataType, Field, Schema};

        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(
            Schema::new(vec![Field::new("x", DataType::Int64, false)]).with_metadata(
                HashMap::from([
                    ("huggingface".to_string(), "{}".to_string()),
                    // Collides with a config key; the config value must win.
                    (SPLIT_NAMES_CONFIG_KEY.to_string(), "not json".to_string()),
                ]),
            ),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..100))],
        )
        .unwrap();
        let reader: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone()));
        let table = db.create_table("tbl", reader).execute().await.unwrap();
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .metadata
                .contains_key("huggingface")
        );

        let permutation_table = PermutationBuilder::new(table)
            .with_split_strategy(
                SplitStrategy::Random {
                    seed: Some(1),
                    sizes: SplitSizes::Fixed(2),
                    clump_size: None,
                },
                Some(vec!["train".to_string(), "test".to_string()]),
            )
            .with_shuffle_strategy(ShuffleStrategy::Random {
                seed: Some(1),
                clump_size: None,
            })
            .build()
            .await
            .unwrap();

        assert_eq!(permutation_table.count_rows(None).await.unwrap(), 100);
        let metadata = permutation_table.schema().await.unwrap().metadata.clone();
        assert!(!metadata.contains_key("huggingface"));
        assert_eq!(
            metadata.get(SPLIT_NAMES_CONFIG_KEY).map(String::as_str),
            Some(r#"["train","test"]"#)
        );
        assert!(metadata.contains_key(BASE_VERSION_CONFIG_KEY));
    }

    #[tokio::test]
    async fn test_permutation_persist_create_overwrite_and_namespace() {
        use lance_namespace::models::CreateNamespaceRequest;

        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let initial_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(1));
        let data_table = db
            .create_table("base_tbl", initial_data)
            .execute()
            .await
            .unwrap();

        let namespace_path = vec!["plans".to_string()];
        db.create_namespace(CreateNamespaceRequest {
            id: Some(namespace_path.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

        let persist = |mode| PermutationPersistOptions {
            namespace_path: namespace_path.clone(),
            mode,
        };
        let first_plan = PermutationBuilder::new(data_table.clone())
            .persist_with_options(
                db.database().clone(),
                "splits".to_string(),
                persist(PermutationPersistMode::Create),
            )
            .build()
            .await
            .unwrap();
        let first_version = first_plan.version().await.unwrap();
        assert_eq!(first_plan.count_rows(None).await.unwrap(), 100);

        let opened = db
            .open_table("splits")
            .namespace(namespace_path.clone())
            .execute()
            .await
            .unwrap();
        assert_eq!(opened.count_rows(None).await.unwrap(), 100);

        let err = PermutationBuilder::new(data_table.clone())
            .persist_with_options(
                db.database().clone(),
                "splits".to_string(),
                persist(PermutationPersistMode::Create),
            )
            .build()
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists, got: {err:?}"
        );

        let more_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(50), BatchCount::from(1));
        data_table.add(more_data).execute().await.unwrap();

        let second_plan = PermutationBuilder::new(data_table)
            .persist_with_options(
                db.database().clone(),
                "splits".to_string(),
                persist(PermutationPersistMode::Overwrite),
            )
            .build()
            .await
            .unwrap();
        assert_eq!(second_plan.count_rows(None).await.unwrap(), 150);

        // Overwrite creates a new table version; the old handle stays on its snapshot.
        assert_eq!(first_plan.count_rows(None).await.unwrap(), 100);
        assert_eq!(first_plan.version().await.unwrap(), first_version);
    }

    #[tokio::test]
    async fn test_permutation_builder_rejects_invalid_bootstrap_config() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let initial_data = lance_datagen::gen_batch()
            .col("col_a", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(1));
        let data_table = db
            .create_table("base_tbl", initial_data)
            .execute()
            .await
            .unwrap();

        let invalid_strategies = vec![
            SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes: SplitSizes::Fixed(0),
                seed: Some(42),
            },
            SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes: SplitSizes::Counts(vec![20]),
                seed: Some(42),
            },
            SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes: SplitSizes::Counts(vec![u64::MAX, 1]),
                seed: Some(42),
            },
            SplitStrategy::Bootstrap {
                num_samples: 0,
                sizes: SplitSizes::Fixed(0),
                seed: Some(42),
            },
            SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes: SplitSizes::Percentages(vec![f64::NAN]),
                seed: Some(42),
            },
            SplitStrategy::Bootstrap {
                num_samples: u64::MAX,
                sizes: SplitSizes::Fixed(u64::MAX),
                seed: Some(42),
            },
            SplitStrategy::Bootstrap {
                num_samples: u64::MAX,
                sizes: SplitSizes::Percentages(vec![0.5, 0.5]),
                seed: Some(42),
            },
        ];

        for strategy in invalid_strategies {
            let err = PermutationBuilder::new(data_table.clone())
                .with_split_strategy(strategy, None)
                .build()
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "expected InvalidInput, got: {err:?}"
            );
        }

        // Also validate against the filtered eligible row count (0 eligible rows).
        let err = PermutationBuilder::new(data_table)
            .with_filter("col_a > 1000".to_string())
            .with_split_strategy(
                SplitStrategy::Bootstrap {
                    num_samples: 10,
                    sizes: SplitSizes::Fixed(2),
                    seed: Some(42),
                },
                None,
            )
            .build()
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidInput { .. }),
            "expected InvalidInput for empty filtered bootstrap table, got: {err:?}"
        );
    }

    async fn read_permutation_columns(table: &Table) -> (Vec<u64>, Vec<u64>) {
        use arrow_array::{cast::AsArray, types::UInt64Type};
        use arrow_schema::DataType;

        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut row_ids = Vec::new();
        let mut split_ids = Vec::new();
        for batch in &batches {
            row_ids.extend_from_slice(batch[SRC_ROW_ID_COL].as_primitive::<UInt64Type>().values());
            let split_col =
                arrow::compute::cast(&batch[SPLIT_ID_COLUMN], &DataType::UInt64).unwrap();
            split_ids.extend_from_slice(split_col.as_primitive::<UInt64Type>().values());
        }
        (row_ids, split_ids)
    }

    #[tokio::test]
    async fn test_ordered_and_single_split_strategies_skip_sort() {
        use arrow_array::{cast::AsArray, types::UInt64Type};

        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(4));
        let base = db.create_table("base", data).execute().await.unwrap();

        let build_with_tiny_sort_budget = |strategy: SplitStrategy, shuffle: ShuffleStrategy| {
            let base = base.clone();
            async move {
                let perm = PermutationBuilder::new(base)
                    .with_split_strategy(strategy, None)
                    .with_shuffle_strategy(shuffle)
                    .with_temp_dir(TemporaryDirectory::None)
                    .build_with_sort_memory_limit(1)
                    .await
                    .unwrap();
                read_permutation_columns(&perm).await
            }
        };

        let direct_splitter_row_ids = |strategy: SplitStrategy| {
            let base = base.clone();
            async move {
                let scan = base
                    .query()
                    .select(Select::columns(&[ROW_ID]))
                    .execute()
                    .await
                    .unwrap();
                let splitter = Splitter::new(TemporaryDirectory::None, strategy);
                let batches: Vec<RecordBatch> = splitter
                    .apply(scan, 400)
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                batches
                    .iter()
                    .flat_map(|b| b[ROW_ID].as_primitive::<UInt64Type>().values().to_vec())
                    .collect::<Vec<_>>()
            }
        };

        // 1. NoSplit + ShuffleStrategy::None
        let (row_ids, split_ids) =
            build_with_tiny_sort_budget(SplitStrategy::NoSplit, ShuffleStrategy::None).await;
        assert_eq!(row_ids, (0..400u64).collect::<Vec<_>>());
        assert_eq!(split_ids, vec![0u64; 400]);

        // 2. NoSplit + ShuffleStrategy::Random
        let (row_ids, split_ids) = build_with_tiny_sort_budget(
            SplitStrategy::NoSplit,
            ShuffleStrategy::Random {
                seed: Some(42),
                clump_size: None,
            },
        )
        .await;
        assert_eq!(row_ids.len(), 400);
        assert_ne!(row_ids, (0..400u64).collect::<Vec<_>>());
        let mut sorted_row_ids = row_ids.clone();
        sorted_row_ids.sort_unstable();
        assert_eq!(sorted_row_ids, (0..400u64).collect::<Vec<_>>());
        assert_eq!(split_ids, vec![0u64; 400]);

        // 3. Sequential { Fixed(3) } + ShuffleStrategy::None
        let (row_ids, split_ids) = build_with_tiny_sort_budget(
            SplitStrategy::Sequential {
                sizes: SplitSizes::Fixed(3),
            },
            ShuffleStrategy::None,
        )
        .await;
        assert_eq!(row_ids, (0..399u64).collect::<Vec<_>>());
        let mut expected_three_splits = Vec::with_capacity(399);
        expected_three_splits.extend(std::iter::repeat_n(0u64, 133));
        expected_three_splits.extend(std::iter::repeat_n(1u64, 133));
        expected_three_splits.extend(std::iter::repeat_n(2u64, 133));
        assert_eq!(split_ids, expected_three_splits);

        // 4. Sequential single-split variants + ShuffleStrategy::Random
        for (sizes, expected_rows) in [
            (SplitSizes::Fixed(1), 400usize),
            (SplitSizes::Counts(vec![150]), 150usize),
            (SplitSizes::Percentages(vec![0.5]), 200usize),
        ] {
            let (row_ids, split_ids) = build_with_tiny_sort_budget(
                SplitStrategy::Sequential { sizes },
                ShuffleStrategy::Random {
                    seed: Some(42),
                    clump_size: None,
                },
            )
            .await;
            assert_eq!(row_ids.len(), expected_rows);
            assert_eq!(split_ids, vec![0u64; expected_rows]);
        }

        // 5. Random { Fixed(3) } + ShuffleStrategy::None
        let random_strategy = SplitStrategy::Random {
            seed: Some(42),
            sizes: SplitSizes::Fixed(3),
            clump_size: None,
        };
        let (row_ids, split_ids) =
            build_with_tiny_sort_budget(random_strategy.clone(), ShuffleStrategy::None).await;
        assert_eq!(split_ids, expected_three_splits);
        assert_eq!(row_ids, direct_splitter_row_ids(random_strategy).await);

        // 6. Random { Fixed(1) } + ShuffleStrategy::Random
        let (row_ids, split_ids) = build_with_tiny_sort_budget(
            SplitStrategy::Random {
                seed: Some(42),
                sizes: SplitSizes::Fixed(1),
                clump_size: None,
            },
            ShuffleStrategy::Random {
                seed: Some(13),
                clump_size: None,
            },
        )
        .await;
        assert_eq!(row_ids.len(), 400);
        assert_eq!(split_ids, vec![0u64; 400]);

        // 7. Bootstrap { Fixed(3) } + ShuffleStrategy::None
        let bootstrap_strategy = SplitStrategy::Bootstrap {
            num_samples: 300,
            sizes: SplitSizes::Fixed(3),
            seed: Some(42),
        };
        let (row_ids, split_ids) =
            build_with_tiny_sort_budget(bootstrap_strategy.clone(), ShuffleStrategy::None).await;
        let mut expected_bootstrap_splits = Vec::with_capacity(300);
        expected_bootstrap_splits.extend(std::iter::repeat_n(0u64, 100));
        expected_bootstrap_splits.extend(std::iter::repeat_n(1u64, 100));
        expected_bootstrap_splits.extend(std::iter::repeat_n(2u64, 100));
        assert_eq!(split_ids, expected_bootstrap_splits);
        assert_eq!(row_ids, direct_splitter_row_ids(bootstrap_strategy).await);

        // 8. Bootstrap { Fixed(1) } + ShuffleStrategy::Random
        let (row_ids, split_ids) = build_with_tiny_sort_budget(
            SplitStrategy::Bootstrap {
                num_samples: 300,
                sizes: SplitSizes::Fixed(1),
                seed: Some(42),
            },
            ShuffleStrategy::Random {
                seed: Some(13),
                clump_size: None,
            },
        )
        .await;
        assert_eq!(row_ids.len(), 300);
        assert_eq!(split_ids, vec![0u64; 300]);

        // 9. Single-weight Hash with both ShuffleStrategy::None and ShuffleStrategy::Random
        let single_hash = SplitStrategy::Hash {
            columns: vec!["value".to_string()],
            split_weights: vec![1],
            discard_weight: 1,
        };
        for shuffle in [
            ShuffleStrategy::None,
            ShuffleStrategy::Random {
                seed: Some(42),
                clump_size: None,
            },
        ] {
            let (row_ids, split_ids) =
                build_with_tiny_sort_budget(single_hash.clone(), shuffle).await;
            assert!(!row_ids.is_empty() && row_ids.len() < 400);
            assert_eq!(split_ids, vec![0u64; row_ids.len()]);
        }
    }

    #[tokio::test]
    async fn test_unordered_and_shuffled_multi_split_strategies_sort_by_split_id() {
        use std::collections::HashSet;

        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(4));
        let base = db.create_table("base", data).execute().await.unwrap();

        enum ExpectedRows {
            Exact(usize),
            StrictSubset(usize),
        }

        let cases = vec![
            (
                "hash_multi_no_discard_none",
                SplitStrategy::Hash {
                    columns: vec!["value".to_string()],
                    split_weights: vec![1, 2],
                    discard_weight: 0,
                },
                ShuffleStrategy::None,
                ExpectedRows::Exact(400),
                false,
            ),
            (
                "hash_multi_with_discard_none",
                SplitStrategy::Hash {
                    columns: vec!["value".to_string()],
                    split_weights: vec![1, 2],
                    discard_weight: 1,
                },
                ShuffleStrategy::None,
                ExpectedRows::StrictSubset(400),
                false,
            ),
            (
                "hash_multi_shuffled",
                SplitStrategy::Hash {
                    columns: vec!["value".to_string()],
                    split_weights: vec![1, 2],
                    discard_weight: 0,
                },
                ShuffleStrategy::Random {
                    seed: Some(42),
                    clump_size: None,
                },
                ExpectedRows::Exact(400),
                false,
            ),
            (
                "calculated_none",
                SplitStrategy::Calculated {
                    calculation: "value % 3".to_string(),
                },
                ShuffleStrategy::None,
                ExpectedRows::Exact(400),
                true,
            ),
            (
                "calculated_shuffled",
                SplitStrategy::Calculated {
                    calculation: "value % 3".to_string(),
                },
                ShuffleStrategy::Random {
                    seed: Some(42),
                    clump_size: None,
                },
                ExpectedRows::Exact(400),
                true,
            ),
            (
                "sequential_multi_shuffled",
                SplitStrategy::Sequential {
                    sizes: SplitSizes::Fixed(3),
                },
                ShuffleStrategy::Random {
                    seed: Some(42),
                    clump_size: None,
                },
                ExpectedRows::Exact(399),
                false,
            ),
            (
                "random_multi_shuffled",
                SplitStrategy::Random {
                    seed: Some(42),
                    sizes: SplitSizes::Fixed(3),
                    clump_size: None,
                },
                ShuffleStrategy::Random {
                    seed: Some(13),
                    clump_size: None,
                },
                ExpectedRows::Exact(399),
                false,
            ),
            (
                "bootstrap_multi_shuffled",
                SplitStrategy::Bootstrap {
                    num_samples: 300,
                    sizes: SplitSizes::Fixed(3),
                    seed: Some(42),
                },
                ShuffleStrategy::Random {
                    seed: Some(13),
                    clump_size: None,
                },
                ExpectedRows::Exact(300),
                false,
            ),
        ];

        for (name, strategy, shuffle, expected_rows, check_mod3) in cases {
            let err = PermutationBuilder::new(base.clone())
                .with_split_strategy(strategy.clone(), None)
                .with_shuffle_strategy(shuffle.clone())
                .with_temp_dir(TemporaryDirectory::None)
                .build_with_sort_memory_limit(1)
                .await
                .expect_err(&format!(
                    "expected sort_by_column to fail with 1-byte budget for {name}"
                ));
            assert!(
                err.to_string()
                    .contains("LANCEDB_PERM_BUILDER_MEMORY_LIMIT"),
                "expected LANCEDB_PERM_BUILDER_MEMORY_LIMIT in error for {name}, got: {err}"
            );

            let perm = PermutationBuilder::new(base.clone())
                .with_split_strategy(strategy, None)
                .with_shuffle_strategy(shuffle)
                .with_temp_dir(TemporaryDirectory::None)
                .build_with_sort_memory_limit(DEFAULT_MEMORY_LIMIT)
                .await
                .unwrap_or_else(|e| {
                    panic!("expected default budget build to succeed for {name}: {e}")
                });

            let (row_ids, split_ids) = read_permutation_columns(&perm).await;
            let total_rows = row_ids.len();
            assert_eq!(
                total_rows,
                split_ids.len(),
                "column length mismatch for {name}"
            );
            match expected_rows {
                ExpectedRows::Exact(expected) => {
                    assert_eq!(total_rows, expected, "unexpected row count for {name}");
                }
                ExpectedRows::StrictSubset(upper) => {
                    assert!(
                        total_rows > 0 && total_rows < upper,
                        "expected 0 < total_rows < {upper} for {name}, got {total_rows}"
                    );
                }
            }

            let distinct_splits: HashSet<u64> = split_ids.iter().copied().collect();
            assert!(
                distinct_splits.len() >= 2,
                "expected >= 2 distinct splits for {name}, got {:?}",
                distinct_splits
            );
            assert!(
                split_ids.windows(2).all(|w| w[0] <= w[1]),
                "expected monotonically non-decreasing split_id for {name}"
            );

            if check_mod3 {
                for (&row_id, &split_id) in row_ids.iter().zip(split_ids.iter()) {
                    assert_eq!(
                        split_id,
                        row_id % 3,
                        "calculated split_id mismatch for row_id {row_id} in {name}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn test_empty_filtered_input_across_strategies() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db = connect(temp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("value", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(1));
        let base = db.create_table("base", data).execute().await.unwrap();

        let cases = vec![
            (
                SplitStrategy::NoSplit,
                ShuffleStrategy::None,
                vec![SRC_ROW_ID_COL, SPLIT_ID_COLUMN],
            ),
            (
                SplitStrategy::NoSplit,
                ShuffleStrategy::Random {
                    seed: Some(1),
                    clump_size: None,
                },
                vec![SRC_ROW_ID_COL, SPLIT_ID_COLUMN],
            ),
            (
                SplitStrategy::Hash {
                    columns: vec!["value".to_string()],
                    split_weights: vec![1],
                    discard_weight: 0,
                },
                ShuffleStrategy::None,
                vec![SRC_ROW_ID_COL, SPLIT_ID_COLUMN],
            ),
            (
                SplitStrategy::Hash {
                    columns: vec!["value".to_string()],
                    split_weights: vec![1, 2],
                    discard_weight: 0,
                },
                ShuffleStrategy::None,
                vec![SRC_ROW_ID_COL, SPLIT_ID_COLUMN],
            ),
            (
                SplitStrategy::Calculated {
                    calculation: "value % 2".to_string(),
                },
                ShuffleStrategy::None,
                vec![SPLIT_ID_COLUMN, SRC_ROW_ID_COL],
            ),
        ];

        for (strategy, shuffle, expected_fields) in cases {
            let perm = PermutationBuilder::new(base.clone())
                .with_filter("value > 1000".to_string())
                .with_split_strategy(strategy.clone(), None)
                .with_shuffle_strategy(shuffle)
                .build()
                .await
                .unwrap_or_else(|e| panic!("empty filtered build failed for {strategy:?}: {e}"));

            assert_eq!(perm.count_rows(None).await.unwrap(), 0);
            let schema = perm.schema().await.unwrap();
            let field_names: Vec<&str> =
                schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(
                field_names, expected_fields,
                "unexpected schema fields for {strategy:?}"
            );
            assert!(
                schema.metadata.contains_key(BASE_VERSION_CONFIG_KEY),
                "missing BASE_VERSION_CONFIG_KEY metadata for {strategy:?}"
            );
        }
    }
}

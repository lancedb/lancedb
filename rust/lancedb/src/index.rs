// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_schema::{DataType, Field};
use chrono::{DateTime, Utc};
use lance::index::IndexBuildProgress;
use lance::index::scalar::IndexDetails;
use scalar::FtsIndexBuilder;
use serde::{Deserialize, Serialize};
use serde_with::skip_serializing_none;
use std::sync::Arc;
use std::time::Duration;
use vector::IvfFlatIndexBuilder;

use crate::index::vector::IvfRqIndexBuilder;
use crate::utils::{supported_vector_data_type, supports_btree_field};
use crate::{DistanceType, Error, Result, job::Job, table::BaseTable};

use self::{
    scalar::{
        BTreeIndexBuilder, BitmapIndexBuilder, BloomFilterIndexBuilder, FmIndexBuilder,
        LabelListIndexBuilder, NGramIndexBuilder, PluginIndexBuilder, RTreeIndexBuilder,
        ZoneMapIndexBuilder,
    },
    vector::{
        IvfHnswFlatIndexBuilder, IvfHnswPqIndexBuilder, IvfHnswSqIndexBuilder, IvfPqIndexBuilder,
        IvfSqIndexBuilder,
    },
};

pub mod scalar;
pub(crate) mod tokenizer_model;
pub mod vector;
pub mod waiter;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum AutoIndex {
    IvfPq(DistanceType),
    IvfFlat(DistanceType),
    BTree,
}

impl AutoIndex {
    /// Lance indexes multivectors by cosine distance only, and binary vectors
    /// by hamming distance and without PQ only.
    pub(crate) fn resolve(field: &Field) -> Option<Self> {
        match field.data_type() {
            data_type if !supported_vector_data_type(data_type) => {
                supports_btree_field(field).then_some(Self::BTree)
            }
            DataType::FixedSizeList(item, _) if item.data_type() == &DataType::UInt8 => {
                Some(Self::IvfFlat(DistanceType::Hamming))
            }
            DataType::List(item) => (Self::resolve(item) == Some(Self::IvfPq(DistanceType::L2)))
                .then_some(Self::IvfPq(DistanceType::Cosine)),
            _ => Some(Self::IvfPq(DistanceType::L2)),
        }
    }

    /// The index to build, with default parameters.
    pub(crate) fn into_index(self) -> Index {
        match self {
            Self::IvfPq(distance_type) => {
                Index::IvfPq(IvfPqIndexBuilder::default().distance_type(distance_type))
            }
            Self::IvfFlat(distance_type) => {
                Index::IvfFlat(IvfFlatIndexBuilder::default().distance_type(distance_type))
            }
            Self::BTree => Index::BTree(BTreeIndexBuilder::default()),
        }
    }

    pub(crate) fn unsupported_message(field: &Field) -> String {
        format!(
            "there are no indices supported for the field `{}` with the data type {}",
            field.name(),
            field.data_type()
        )
    }
}

/// Supported index types.
#[derive(Debug, Clone)]
pub enum Index {
    /// Picks the index from the type of the column:
    ///
    /// * vectors of floats: [`Index::IvfPq`] with [`DistanceType::L2`]
    /// * multivectors, which are lists of such vectors: [`Index::IvfPq`] with
    ///   [`DistanceType::Cosine`]
    /// * binary vectors, which are vectors of `UInt8`: [`Index::IvfFlat`] with
    ///   [`DistanceType::Hamming`]
    /// * scalar columns: [`Index::BTree`]
    Auto,
    /// A `BTree` index is an sorted index on scalar columns.
    /// This index is good for scalar columns with mostly distinct values and does best when
    /// the query is highly selective. It can apply to numeric, temporal, string, and binary columns.
    ///
    /// BTree index is useful to answer queries with
    /// equality (`=`), inequality (`>`, `>=`, `<`, `<=`),and range queries.
    ///
    /// This is the default index type for scalar columns.
    BTree(BTreeIndexBuilder),

    /// A `Bitmap` index stores a bitmap for each distinct value in the column for every row.
    ///
    /// This index works best for low-cardinality columns,
    /// where the number of unique values is small (i.e., less than a few hundreds).
    Bitmap(BitmapIndexBuilder),

    /// [LabelListIndexBuilder] is a scalar index that can be used on `List<T>` columns to
    /// support queries with `array_has_all` and `array_has_any`
    /// using an underlying bitmap index.
    LabelList(LabelListIndexBuilder),

    /// An `FM` index is a scalar index on string/binary columns that accelerates
    /// substring search (`contains(col, 'needle')`). It matches arbitrary
    /// substrings of the raw bytes, unlike the tokenized [`Index::FTS`] index.
    Fm(FmIndexBuilder),

    /// A `ZoneMap` index stores min/max summaries for ranges of rows.
    ///
    /// It can accelerate range filters by skipping zones whose min/max values
    /// prove they cannot match the predicate.
    ZoneMap(ZoneMapIndexBuilder),

    /// An NGram index accelerates substring and pattern filters on UTF-8 strings.
    NGram(NGramIndexBuilder),

    /// A Bloom filter index skips groups of scalar values that cannot match a filter.
    BloomFilter(BloomFilterIndexBuilder),

    /// An R-tree index accelerates spatial intersection filters on GeoArrow geometries.
    /// Native creation requires the `geo` feature.
    RTree(RTreeIndexBuilder),

    /// Configure a scalar index of a type recognized by a registered database plugin.
    ///
    /// Select the type by name and provide optional JSON parameters with
    /// [`PluginIndexBuilder`]. Prefer a dedicated variant when one is available.
    ///
    /// ```
    /// use lancedb::index::{Index, scalar::PluginIndexBuilder};
    ///
    /// # async fn create_zonemap(table: &lancedb::Table) -> lancedb::Result<()> {
    /// table
    ///     .create_index(&["timestamp"], Index::Plugin(PluginIndexBuilder::new("zonemap")?))
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    Plugin(PluginIndexBuilder),

    /// Full text search index using BM25.
    ///
    /// Supports strings, lists of strings, and `lance.json` logical fields
    /// stored as `LargeBinary`. Raw binary fields are not supported. Lance
    /// selects its JSON-aware tokenizer from the field metadata.
    ///
    /// JSON queries use `path,str,value` triples, where the dotted path is
    /// relative to the indexed column. For example, `meta.tag,str,nature`
    /// searches the string value at `$.meta.tag`, not other paths or key names.
    /// Create the index on the JSON column, not on a JSON subpath. Plain text
    /// queries are invalid for this tokenizer; malformed triples can panic in
    /// the current Lance dependency (see [lance#8812](https://github.com/lance-format/lance/issues/8812)).
    ///
    /// The posting block size defaults to 128. Supported values are 128 and 256;
    /// a value of 256 uses the experimental FTS V3 format and may introduce
    /// breaking changes.
    ///
    /// ```
    /// use lancedb::index::{Index, scalar::FtsIndexBuilder};
    ///
    /// # async fn create_fts_index(
    /// #     table: &lancedb::Table,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let params = FtsIndexBuilder::default().block_size(256)?;
    /// table
    ///     .create_index(&["text"], Index::FTS(params))
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    FTS(FtsIndexBuilder),

    /// IVF index
    IvfFlat(IvfFlatIndexBuilder),

    /// IVF index with Product Quantization
    IvfPq(IvfPqIndexBuilder),

    /// IVF index with scalar quantization.
    ///
    /// Enterprise requires server support for `IVF_SQ`. Older servers may reject it.
    IvfSq(IvfSqIndexBuilder),

    /// IVF index with RabitQ Quantization
    IvfRq(IvfRqIndexBuilder),

    /// IVF-HNSW index with Product Quantization (Embedded only).
    /// It is a variant of the HNSW algorithm that uses product quantization to compress the vectors.
    IvfHnswPq(IvfHnswPqIndexBuilder),

    /// IVF-HNSW index with Scalar Quantization
    /// It is a variant of the HNSW algorithm that uses scalar quantization to compress the vectors.
    IvfHnswSq(IvfHnswSqIndexBuilder),

    /// IVF-HNSW index without quantization (Embedded only).
    /// Stores raw vectors in an HNSW graph.
    ///
    /// On Enterprise tables, replace `Index::IvfHnswFlat(...)` in
    /// [`Table::create_index`](crate::Table::create_index) with
    /// `Index::IvfFlat(Default::default())` to keep unquantized vectors without
    /// the graph, or `Index::IvfHnswSq(Default::default())` to keep the graph
    /// with scalar quantization. Preserve the distance metric when configuring
    /// the new builder and check recall and latency before switching.
    IvfHnswFlat(IvfHnswFlatIndexBuilder),
}

/// Builder for the create_index operation
///
/// The methods on this builder are used to specify options common to all indices.
///
/// # Examples
///
/// Creating a basic vector index:
///
/// ```
/// use lancedb::{connect, index::{Index, vector::IvfPqIndexBuilder}};
///
/// # async fn create_basic_vector_index() -> lancedb::Result<()> {
/// let db = connect("data/sample-lancedb").execute().await?;
/// let table = db.open_table("my_table").execute().await?;
///
/// // Create a vector index with default settings
/// table
///     .create_index(&["vector"], Index::IvfPq(IvfPqIndexBuilder::default()))
///     .execute()
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// Creating an index with a custom name:
///
/// ```
/// use lancedb::{connect, index::{Index, vector::IvfPqIndexBuilder}};
///
/// # async fn create_named_index() -> lancedb::Result<()> {
/// let db = connect("data/sample-lancedb").execute().await?;
/// let table = db.open_table("my_table").execute().await?;
///
/// // Create a vector index with a custom name
/// table
///     .create_index(&["embeddings"], Index::IvfPq(IvfPqIndexBuilder::default()))
///     .name("my_embeddings_index".to_string())
///     .execute()
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// Creating an untrained index (for scalar indices only):
///
/// ```
/// use lancedb::{connect, index::{Index, scalar::BTreeIndexBuilder}};
///
/// # async fn create_untrained_index() -> lancedb::Result<()> {
/// let db = connect("data/sample-lancedb").execute().await?;
/// let table = db.open_table("my_table").execute().await?;
///
/// // Create a BTree index without training (creates empty index)
/// table
///     .create_index(&["category"], Index::BTree(BTreeIndexBuilder::default()))
///     .train(false)
///     .name("category_index".to_string())
///     .execute()
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// Creating a scalar index with all options:
///
/// ```
/// use lancedb::{connect, index::{Index, scalar::BitmapIndexBuilder}};
///
/// # async fn create_full_options_index() -> lancedb::Result<()> {
/// let db = connect("data/sample-lancedb").execute().await?;
/// let table = db.open_table("my_table").execute().await?;
///
/// // Create a bitmap index with full configuration
/// table
///     .create_index(&["status"], Index::Bitmap(BitmapIndexBuilder::default()))
///     .name("status_bitmap_index".to_string())
///     .train(true)  // Train the index with existing data
///     .replace(false)  // Don't replace if index already exists
///     .execute()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct IndexBuilder {
    parent: Arc<dyn BaseTable>,
    pub(crate) index: Index,
    pub(crate) columns: Vec<String>,
    pub(crate) replace: bool,
    pub(crate) exist_ok: bool,
    pub(crate) wait_timeout: Option<Duration>,
    pub(crate) train: bool,
    pub(crate) name: Option<String>,
    pub(crate) progress: Option<Arc<dyn IndexBuildProgress>>,
}

impl IndexBuilder {
    pub(crate) fn new(parent: Arc<dyn BaseTable>, columns: Vec<String>, index: Index) -> Self {
        Self {
            parent,
            index,
            columns,
            replace: true,
            exist_ok: false,
            train: true,
            wait_timeout: None,
            name: None,
            progress: None,
        }
    }

    /// Whether to replace the existing index, the default is `true`.
    ///
    /// If this is false, and another index already exists on the same columns
    /// and the same name, then an error will be returned.  This is true even if
    /// that index is out of date.
    pub fn replace(mut self, v: bool) -> Self {
        self.replace = v;
        self
    }

    /// The name of the index. If not set, a default name will be generated.
    ///
    /// # Examples
    ///
    /// ```
    /// use lancedb::{connect, index::{Index, scalar::BTreeIndexBuilder}};
    ///
    /// # async fn name_example() -> lancedb::Result<()> {
    /// let db = connect("data/sample-lancedb").execute().await?;
    /// let table = db.open_table("my_table").execute().await?;
    ///
    /// // Create an index with a custom name
    /// table
    ///     .create_index(&["user_id"], Index::BTree(BTreeIndexBuilder::default()))
    ///     .name("user_id_btree_index".to_string())
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn name(mut self, v: String) -> Self {
        self.name = Some(v);
        self
    }

    /// Whether to train the index, the default is `true`.
    ///
    /// If this is false, the index will not be trained and just created empty.
    ///
    /// This is not supported for vector indices yet.
    ///
    /// # Examples
    ///
    /// Creating an empty index that will be populated later:
    ///
    /// ```
    /// use lancedb::{connect, index::{Index, scalar::BitmapIndexBuilder}};
    ///
    /// # async fn train_false_example() -> lancedb::Result<()> {
    /// let db = connect("data/sample-lancedb").execute().await?;
    /// let table = db.open_table("my_table").execute().await?;
    ///
    /// // Create an empty bitmap index (not trained with existing data)
    /// table
    ///     .create_index(&["category"], Index::Bitmap(BitmapIndexBuilder::default()))
    ///     .train(false)  // Create empty index
    ///     .name("category_bitmap".to_string())
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Creating a trained index (default behavior):
    ///
    /// ```
    /// use lancedb::{connect, index::{Index, scalar::BTreeIndexBuilder}};
    ///
    /// # async fn train_true_example() -> lancedb::Result<()> {
    /// let db = connect("data/sample-lancedb").execute().await?;
    /// let table = db.open_table("my_table").execute().await?;
    ///
    /// // Create a trained BTree index (includes existing data)
    /// table
    ///     .create_index(&["timestamp"], Index::BTree(BTreeIndexBuilder::default()))
    ///     .train(true)  // Train with existing data (this is the default)
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn train(mut self, v: bool) -> Self {
        self.train = v;
        self
    }

    /// Preserve an existing index with the requested name. Defaults to false.
    /// This takes precedence over `replace`; a skipped creation does not rebuild.
    ///
    /// ```no_run
    /// # async fn example(table: &lancedb::Table) -> lancedb::Result<()> {
    /// table.create_index(&["id"], lancedb::index::Index::Auto)
    ///     .exist_ok(true).execute().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn exist_ok(mut self, exist_ok: bool) -> Self {
        self.exist_ok = exist_ok;
        self
    }

    /// Duration of time to wait for asynchronous indexing to complete. If not set,
    /// `create_index()` will not wait.
    ///
    /// This is not supported for `NativeTable` since indexing is synchronous.
    pub fn wait_timeout(mut self, d: Duration) -> Self {
        self.wait_timeout = Some(d);
        self
    }

    /// Progress callback for index building and distributed index finalization.
    ///
    /// LanceDB Embedded only. Supplying this callback to a LanceDB Enterprise table returns
    /// [`Error::NotSupported`](crate::Error::NotSupported) when executed. For Enterprise job
    /// progress, use [`Self::execute_async`] and [`Job::wait_with_progress`] instead.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use async_trait::async_trait;
    /// use lance::index::IndexBuildProgress;
    /// use lancedb::{Table, index::Index};
    ///
    /// #[derive(Debug)]
    /// struct LogProgress;
    ///
    /// #[async_trait]
    /// impl IndexBuildProgress for LogProgress {
    ///     async fn stage_start(&self, stage: &str, total: Option<u64>, unit: &str) -> lance::Result<()> {
    ///         eprintln!("{stage}: started (total: {total:?} {unit})");
    ///         Ok(())
    ///     }
    ///
    ///     async fn stage_progress(&self, stage: &str, completed: u64) -> lance::Result<()> {
    ///         eprintln!("{stage}: {completed} completed");
    ///         Ok(())
    ///     }
    ///
    ///     async fn stage_complete(&self, stage: &str) -> lance::Result<()> {
    ///         eprintln!("{stage}: complete");
    ///         Ok(())
    ///     }
    /// }
    ///
    /// # async fn example(table: &Table) -> lancedb::Result<()> {
    /// table.create_index(&["vector"], Index::Auto)
    ///     .progress(Arc::new(LogProgress))
    ///     .execute_async().await?
    ///     .wait().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn progress(mut self, progress: Arc<dyn IndexBuildProgress>) -> Self {
        self.progress = Some(progress);
        self
    }

    pub async fn execute(self) -> Result<()> {
        self.parent.clone().create_index(self).await
    }

    /// Creates the index, returning a [`Job`] tracking the operation.
    ///
    /// The job may already be complete when returned, and callers must not
    /// assume the index exists until [`Job::wait`] resolves.
    ///
    /// Avoid sharing one table handle across concurrent time-travel checkouts
    /// and index creation. In Rust, Python, and TypeScript, a `checkout` that
    /// races preparation can cause submission to fail because the handle is
    /// pinned read-only, while a `checkout` after preparation captures the
    /// writable snapshot lets the background build finish on its original
    /// snapshot while the handle remains pinned to the checked-out version.
    /// Open separate table handles when mixing time-travel reads with writes.
    pub async fn execute_async(self) -> Result<Job> {
        self.parent.clone().create_index_async(self).await
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum IndexType {
    // Vector
    #[serde(alias = "IVF_FLAT")]
    IvfFlat,
    #[serde(alias = "IVF_SQ")]
    IvfSq,
    #[serde(alias = "IVF_PQ")]
    IvfPq,
    #[serde(alias = "IVF_RQ")]
    IvfRq,
    #[serde(alias = "IVF_HNSW_PQ")]
    IvfHnswPq,
    #[serde(alias = "IVF_HNSW_SQ")]
    IvfHnswSq,
    #[serde(alias = "IVF_HNSW_FLAT")]
    IvfHnswFlat,
    // Scalar
    #[serde(alias = "BTREE")]
    BTree,
    #[serde(alias = "BITMAP")]
    Bitmap,
    #[serde(alias = "LABEL_LIST")]
    LabelList,
    #[serde(alias = "FM", alias = "FMINDEX", alias = "FMIndex")]
    Fm,
    #[serde(alias = "ZONEMAP", alias = "ZONE_MAP")]
    ZoneMap,
    #[serde(alias = "NGRAM", alias = "N_GRAM")]
    NGram,
    #[serde(alias = "BLOOM_FILTER", alias = "BLOOMFILTER")]
    BloomFilter,
    #[serde(alias = "RTREE", alias = "R_TREE")]
    RTree,
    // FTS
    #[serde(alias = "INVERTED", alias = "Inverted")]
    FTS,
    /// A registered scalar index plugin's display name, preserved verbatim.
    ///
    /// For example, `Custom("Sketch".into()).to_string()` returns `"Sketch"`.
    Custom(String),
    /// Catch-all for index types not recognized by this version of LanceDB.
    Unknown,
}

impl IndexType {
    pub(crate) fn from_description(
        description: &dyn lance_index::traits::IndexDescription,
    ) -> Self {
        let index_type = description.index_type().parse().unwrap_or(Self::Unknown);
        if index_type != Self::Unknown {
            return index_type;
        }
        let Some(metadata) = description.segments().first() else {
            return Self::Unknown;
        };
        if lance_index::is_system_index(metadata) {
            return Self::Unknown;
        }
        let Some(details) = metadata.index_details.as_ref() else {
            return Self::Unknown;
        };
        IndexDetails(details.clone())
            .get_plugin()
            .map(|plugin| Self::Custom(plugin.name().to_string()))
            .unwrap_or(Self::Unknown)
    }
}

impl std::fmt::Display for IndexType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::IvfFlat => write!(f, "IVF_FLAT"),
            Self::IvfSq => write!(f, "IVF_SQ"),
            Self::IvfPq => write!(f, "IVF_PQ"),
            Self::IvfRq => write!(f, "IVF_RQ"),
            Self::IvfHnswPq => write!(f, "IVF_HNSW_PQ"),
            Self::IvfHnswSq => write!(f, "IVF_HNSW_SQ"),
            Self::IvfHnswFlat => write!(f, "IVF_HNSW_FLAT"),
            Self::BTree => write!(f, "BTREE"),
            Self::Bitmap => write!(f, "BITMAP"),
            Self::LabelList => write!(f, "LABEL_LIST"),
            Self::Fm => write!(f, "FM"),
            Self::ZoneMap => write!(f, "ZONEMAP"),
            Self::NGram => write!(f, "NGRAM"),
            Self::BloomFilter => write!(f, "BLOOM_FILTER"),
            Self::RTree => write!(f, "RTREE"),
            Self::FTS => write!(f, "FTS"),
            Self::Custom(name) => f.write_str(name),
            Self::Unknown => write!(f, "UNKNOWN"),
        }
    }
}

impl std::str::FromStr for IndexType {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.to_uppercase().as_str() {
            "BTREE" => Ok(Self::BTree),
            "BITMAP" => Ok(Self::Bitmap),
            "LABEL_LIST" | "LABELLIST" => Ok(Self::LabelList),
            "FM" | "FMINDEX" => Ok(Self::Fm),
            "ZONEMAP" | "ZONE_MAP" => Ok(Self::ZoneMap),
            "NGRAM" | "N_GRAM" => Ok(Self::NGram),
            "BLOOM_FILTER" | "BLOOMFILTER" => Ok(Self::BloomFilter),
            "RTREE" | "R_TREE" => Ok(Self::RTree),
            "FTS" | "INVERTED" => Ok(Self::FTS),
            "IVF_FLAT" => Ok(Self::IvfFlat),
            "IVF_SQ" => Ok(Self::IvfSq),
            "IVF_PQ" => Ok(Self::IvfPq),
            "IVF_RQ" => Ok(Self::IvfRq),
            "IVF_HNSW_PQ" => Ok(Self::IvfHnswPq),
            "IVF_HNSW_SQ" => Ok(Self::IvfHnswSq),
            "IVF_HNSW_FLAT" => Ok(Self::IvfHnswFlat),
            _ => Ok(Self::Unknown),
        }
    }
}

/// What the segments of an index return to identify matching rows.
///
/// On a table with stable row IDs, deferred index remapping requires every
/// index to use [`RowAddress`](Self::RowAddress). Check each index after a rebuild.
///
/// ```
/// use lancedb::index::IndexDomain;
/// # async fn check(table: &lancedb::Table) -> lancedb::Result<()> {
/// for index in table.list_indices().await? {
///     if index.index_domain != Some(IndexDomain::RowAddress) {
///         println!("Check {} before deferring remapping", index.name);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, strum_macros::Display,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum IndexDomain {
    /// All segments return row IDs.
    RowId,
    /// All segments return physical row addresses.
    RowAddress,
    /// Some segments return row IDs and others return physical row addresses.
    Mixed,
}

/// Treat domains introduced by newer Enterprise servers as unavailable.
pub(crate) fn deserialize_opt_index_domain<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<IndexDomain>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(
        match Option::<String>::deserialize(deserializer)?.as_deref() {
            Some("row_id") => Some(IndexDomain::RowId),
            Some("row_address") => Some(IndexDomain::RowAddress),
            Some("mixed") => Some(IndexDomain::Mixed),
            _ => None,
        },
    )
}

impl IndexDomain {
    pub(crate) fn from_segments(segments: &[lance_table::format::IndexMetadata]) -> Option<Self> {
        // `results_are_row_addrs` is also false when Lance does not recognize the index type.
        if segments
            .iter()
            .any(|segment| !segment.results_are_row_addrs() && !segment.can_follow_stable_row_ids())
        {
            return None;
        }
        Self::from_segment_flags(
            segments
                .iter()
                .map(|segment| segment.results_are_row_addrs()),
        )
    }

    fn from_segment_flags(flags: impl IntoIterator<Item = bool>) -> Option<Self> {
        let mut flags = flags.into_iter();
        let first = flags.next()?;
        Some(if flags.any(|flag| flag != first) {
            Self::Mixed
        } else if first {
            Self::RowAddress
        } else {
            Self::RowId
        })
    }
}

/// A description of an index currently configured on a column
#[derive(Debug, PartialEq, Clone)]
pub struct IndexConfig {
    /// The name of the index
    pub name: String,
    /// The type of the index
    pub index_type: IndexType,
    /// The columns in the index
    ///
    /// Currently this is always a Vec of size 1.  In the future there may
    /// be more columns to represent composite indices.
    pub columns: Vec<String>,
    /// The UUID of the first segment of the index.
    ///
    /// An index may be made up of multiple segments, each with their own UUID.
    /// This is the UUID of the first segment. `None` if it could not be
    /// determined (e.g. in LanceDB Enterprise, which does not yet surface this).
    pub index_uuid: Option<String>,
    /// The protobuf type URL, a precise type identifier for the index.
    ///
    /// `None` if unavailable (e.g. in LanceDB Enterprise).
    pub type_url: Option<String>,
    /// When the index was created, taken as the minimum creation time across
    /// all segments.
    ///
    /// `None` if unavailable, such as for indices created before creation
    /// timestamps were tracked, or in LanceDB Enterprise.
    pub created_at: Option<DateTime<Utc>>,
    /// The number of rows indexed, across all segments.
    ///
    /// This is approximate and may include rows that have since been deleted.
    /// `None` if unavailable (e.g. in LanceDB Enterprise when the server
    /// does not report it).
    pub num_indexed_rows: Option<u64>,
    /// The number of rows in the table that are not yet covered by this index.
    ///
    /// Computed as the table's total row count minus [`Self::num_indexed_rows`].
    /// Optimizing the index will fold these rows into it. `None` if unavailable
    /// (e.g. in LanceDB Enterprise when the server does not report it).
    pub num_unindexed_rows: Option<u64>,
    /// The total size in bytes of all index files across all segments.
    ///
    /// `None` if size information is unavailable, such as for indices created
    /// before file sizes were tracked, or in LanceDB Enterprise.
    pub size_bytes: Option<u64>,
    /// The number of segments that make up the index.
    ///
    /// `None` if unavailable (e.g. in LanceDB Enterprise).
    pub num_segments: Option<u32>,
    /// The on-disk index format version, taken from the first segment.
    ///
    /// `None` if unavailable (e.g. in LanceDB Enterprise).
    pub index_version: Option<i32>,
    /// The result domain across all index segments, or `None` if unavailable.
    pub index_domain: Option<IndexDomain>,
    /// Index-type-specific details, serialized as JSON.
    ///
    /// The shape of this JSON varies by index type. `None` if the details
    /// could not be produced (e.g. no plugin available) or in LanceDB Enterprise.
    pub index_details: Option<String>,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize)]
pub(crate) struct IndexMetadata {
    pub metric_type: Option<DistanceType>,
}

// Deserializes the JSON returned by Dataset::index_statistics().
#[skip_serializing_none]
#[derive(Debug, Deserialize)]
pub(crate) struct IndexStatisticsImpl {
    pub num_indexed_rows: usize,
    pub num_unindexed_rows: usize,
    pub indices: Vec<IndexMetadata>,
    pub num_indices: Option<u32>,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, PartialEq)]
pub struct IndexStatistics {
    /// The number of rows in the table that are covered by this index.
    pub num_indexed_rows: usize,
    /// The number of rows in the table that are not covered by this index.
    /// These are rows that haven't yet been added to the index.
    pub num_unindexed_rows: usize,
    /// The type of the index.
    pub index_type: IndexType,
    /// The distance type used by the index.
    ///
    /// This is only present for vector indices.
    pub distance_type: Option<DistanceType>,
    /// The number of parts this index is split into.
    pub num_indices: Option<u32>,
    /// The result domain across all index segments, or `None` if unavailable.
    #[serde(
        default,
        deserialize_with = "crate::index::deserialize_opt_index_domain"
    )]
    pub index_domain: Option<IndexDomain>,
}

#[cfg(test)]
mod tests {
    use super::{
        AutoIndex, DataType, DistanceType, Field, IndexDomain, IndexStatistics, IndexType,
    };
    use std::sync::Arc;

    #[test]
    fn index_domain_from_segment_flags() {
        use IndexDomain::{Mixed, RowAddress, RowId};
        assert_eq!(IndexDomain::from_segment_flags([]), None);
        assert_eq!(IndexDomain::from_segment_flags([false, false]), Some(RowId));
        assert_eq!(
            IndexDomain::from_segment_flags([true, true]),
            Some(RowAddress)
        );
        assert_eq!(
            IndexDomain::from_segment_flags([true, true, false]),
            Some(Mixed)
        );
        assert_eq!(IndexDomain::from_segment_flags([false, true]), Some(Mixed));
    }

    #[test]
    fn index_domain_of_unrecognized_plugin_is_unavailable() {
        // An index written by a plugin or a newer Lance that this build does not know.
        let segment = lance_table::format::IndexMetadata {
            uuid: uuid::Uuid::nil(),
            fields: vec![0],
            covering_fields: vec![],
            name: "new_idx".into(),
            dataset_version: 1,
            fragment_bitmap: None,
            index_details: Some(Arc::new(
                prost::Message::decode(&b"\x0a\x0f/new.NewDetails"[..]).unwrap(),
            )),
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        };
        assert!(!segment.can_follow_stable_row_ids());
        assert_eq!(IndexDomain::from_segments(&[segment]), None);
    }

    #[test]
    fn index_domain_in_statistics() {
        let mut response = serde_json::json!({
            "num_indexed_rows": 5,
            "num_unindexed_rows": 0,
            "index_type": "BTREE"
        });
        let stats: IndexStatistics = serde_json::from_value(response.clone()).unwrap();
        assert_eq!(stats.index_domain, None);
        for wire in [serde_json::Value::Null, "future_domain".into()] {
            response["index_domain"] = wire;
            let stats: IndexStatistics = serde_json::from_value(response.clone()).unwrap();
            assert_eq!(stats.index_domain, None);
        }
        for (wire, domain) in [
            ("row_id", IndexDomain::RowId),
            ("row_address", IndexDomain::RowAddress),
            ("mixed", IndexDomain::Mixed),
        ] {
            response["index_domain"] = wire.into();
            let stats: IndexStatistics = serde_json::from_value(response.clone()).unwrap();
            assert_eq!(stats.index_domain, Some(domain));
            assert_eq!(domain.to_string(), wire);
            assert_eq!(serde_json::to_value(domain).unwrap(), wire);
        }
        response["index_domain"] = 42.into();
        assert!(serde_json::from_value::<IndexStatistics>(response).is_err());
    }

    #[test]
    fn builtin_scalar_index_type_names() {
        for (index_type, canonical, aliases) in [
            (IndexType::NGram, "NGRAM", ["NGram", "NGRAM", "N_GRAM"]),
            (
                IndexType::BloomFilter,
                "BLOOM_FILTER",
                ["BloomFilter", "BLOOMFILTER", "BLOOM_FILTER"],
            ),
            (IndexType::RTree, "RTREE", ["RTree", "RTREE", "R_TREE"]),
        ] {
            assert_eq!(index_type.to_string(), canonical);
            for alias in aliases {
                assert_eq!(alias.parse::<IndexType>().unwrap(), index_type);
                assert_eq!(
                    alias.to_lowercase().parse::<IndexType>().unwrap(),
                    index_type
                );
                assert_eq!(
                    serde_json::from_value::<IndexType>(serde_json::json!(alias)).unwrap(),
                    index_type
                );
            }
        }
    }

    #[test]
    fn test_resolve_auto_index() {
        let list = |item| DataType::List(Arc::new(Field::new("item", item, true)));
        let vector =
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 16);
        let multivector = list(vector.clone());
        let binary =
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::UInt8, true)), 16);
        for (data_type, expected) in [
            (DataType::Int32, Some(AutoIndex::BTree)),
            (DataType::Utf8, Some(AutoIndex::BTree)),
            (DataType::LargeUtf8, Some(AutoIndex::BTree)),
            (DataType::Utf8View, Some(AutoIndex::BTree)),
            (DataType::Binary, Some(AutoIndex::BTree)),
            (DataType::LargeBinary, Some(AutoIndex::BTree)),
            (DataType::Null, None),
            (vector.clone(), Some(AutoIndex::IvfPq(DistanceType::L2))),
            (
                multivector.clone(),
                Some(AutoIndex::IvfPq(DistanceType::Cosine)),
            ),
            (list(multivector), None),
            (
                binary.clone(),
                Some(AutoIndex::IvfFlat(DistanceType::Hamming)),
            ),
            (list(binary), None),
            (
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                None,
            ),
            (
                DataType::Struct(vec![Field::new("child", DataType::Int32, true)].into()),
                None,
            ),
        ] {
            let field = Field::new("value", data_type, true);
            assert_eq!(
                AutoIndex::resolve(&field),
                expected,
                "{}",
                field.data_type()
            );
        }
    }
}

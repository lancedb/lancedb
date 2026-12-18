// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lancedb::Session as LanceSession;
use pyo3::{PyResult, pyclass, pymethods};

use crate::object_store::PyObjectStoreRegistry;

/// A session for managing caches and object stores across LanceDB operations.
///
/// Sessions allow you to configure cache sizes for index and metadata caches,
/// which can significantly impact memory use and performance. They can
/// also be re-used across multiple connections to share the same cache state.
/// A session also owns the object store registry that resolves table URIs.
#[pyclass(module = "lancedb._lancedb", from_py_object)]
#[derive(Clone)]
pub struct Session {
    pub(crate) inner: Arc<LanceSession>,
    store_registry: PyObjectStoreRegistry,
}

impl Default for Session {
    fn default() -> Self {
        let store_registry = PyObjectStoreRegistry::default();
        Self {
            inner: Arc::new(LanceSession::new(
                DEFAULT_INDEX_CACHE_SIZE,
                DEFAULT_METADATA_CACHE_SIZE,
                store_registry.inner.clone(),
            )),
            store_registry,
        }
    }
}

const DEFAULT_INDEX_CACHE_SIZE: usize = 6 * 1024 * 1024 * 1024;
const DEFAULT_METADATA_CACHE_SIZE: usize = 1024 * 1024 * 1024;

#[pymethods]
impl Session {
    /// Create a new session with custom cache sizes.
    ///
    /// Parameters
    /// ----------
    /// index_cache_size_bytes : int, optional
    ///     The size of the index cache in bytes.
    ///     Index data is stored in memory in this cache to speed up queries.
    ///     Default: 6GB (6 * 1024 * 1024 * 1024 bytes)
    /// metadata_cache_size_bytes : int, optional
    ///     The size of the metadata cache in bytes.
    ///     The metadata cache stores file metadata and schema information in memory.
    ///     This cache improves scan and write performance.
    ///     Default: 1GB (1024 * 1024 * 1024 bytes)
    /// store_registry : ObjectStoreRegistry, optional
    ///     The object store providers that resolve table URIs, by scheme.
    ///     Register a provider for another URI scheme on an
    ///     [ObjectStoreRegistry][lancedb.ObjectStoreRegistry] and pass it here,
    ///     and connections that use this session can open and query tables at
    ///     that scheme, including through ``Permutation``, ``permutation_builder``
    ///     and ``StreamingDataset`` reads. Creating and writing tables require a
    ///     provider that supports writes; versioned interface v1 providers are
    ///     read-only. Operations that go through pylance do not see session
    ///     providers and fail for such a scheme: ``to_lance()``, lazy blob reads
    ///     in ``to_pandas()``, ``merge``, ``cleanup_old_versions``, ``compact_files``
    ///     and accelerated index builds. ``StreamingDataset`` checkpoints on such
    ///     tables fall back to timestamp generations and treat a
    ///     compaction-only version advance as a data change. A session cannot
    ///     be pickled, so worker processes and block-mode ``StreamingDataset``
    ///     need a picklable ``connection_factory`` that creates the session
    ///     and registers the provider in each process. Providers
    ///     registered after the session is created are also used.
    ///     Default: a new registry with Lance's built-in schemes.
    #[new]
    #[pyo3(signature = (index_cache_size_bytes=None, metadata_cache_size_bytes=None, store_registry=None))]
    pub fn new(
        index_cache_size_bytes: Option<usize>,
        metadata_cache_size_bytes: Option<usize>,
        store_registry: Option<PyObjectStoreRegistry>,
    ) -> PyResult<Self> {
        let index_cache_size = index_cache_size_bytes.unwrap_or(DEFAULT_INDEX_CACHE_SIZE);
        let metadata_cache_size = metadata_cache_size_bytes.unwrap_or(DEFAULT_METADATA_CACHE_SIZE);
        let store_registry = store_registry.unwrap_or_default();

        let session = LanceSession::new(
            index_cache_size,
            metadata_cache_size,
            store_registry.inner.clone(),
        );

        Ok(Self {
            inner: Arc::new(session),
            store_registry,
        })
    }

    /// Create a session with default cache sizes.
    ///
    /// This is equivalent to creating a session with 6GB index cache
    /// and 1GB metadata cache.
    ///
    /// Returns
    /// -------
    /// Session
    ///     A new Session with default cache sizes
    #[staticmethod]
    #[allow(clippy::should_implement_trait)]
    pub fn default() -> Self {
        Default::default()
    }

    /// Get the current size of the session caches in bytes.
    ///
    /// Returns
    /// -------
    /// int
    ///     The total size of all caches in the session
    #[getter]
    pub fn size_bytes(&self) -> u64 {
        self.inner.size_bytes()
    }

    /// Get the approximate number of items cached in the session.
    ///
    /// Returns
    /// -------
    /// int
    ///     The number of cached items across all caches
    #[getter]
    pub fn approx_num_items(&self) -> usize {
        self.inner.approx_num_items()
    }

    /// The object store registry this session resolves table URIs with.
    ///
    /// Returns
    /// -------
    /// ObjectStoreRegistry
    ///     The registry passed as ``store_registry``, or the session's
    ///     default registry.
    #[getter]
    pub fn store_registry(&self) -> PyObjectStoreRegistry {
        self.store_registry.clone()
    }

    fn __repr__(&self) -> String {
        format!(
            "Session(size_bytes={}, approx_num_items={})",
            self.size_bytes(),
            self.approx_num_items()
        )
    }
}

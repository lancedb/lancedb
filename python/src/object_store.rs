// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Runtime registration of extra Lance object store providers.
//!
//! An embedded LanceDB connection resolves table URIs through the object store
//! registry of its [`Session`](crate::session::Session). By default that
//! registry holds only Lance's built-in schemes (`file`, `memory`, `s3`, ...).
//! The classes here let Python code add a provider for another URI scheme:
//!
//! - [`PyObjectStoreProvider`] wraps an `Arc<dyn ObjectStoreProvider>` that a
//!   separately compiled extension hands over in a `PyCapsule`.
//! - [`PyObjectStoreRegistry`] wraps an `ObjectStoreRegistry` and registers
//!   providers under schemes. Passing it to `Session(store_registry=...)` makes
//!   those schemes available to every connection that uses the session.
//!
//! # Versioned provider interface
//!
//! Separately distributed providers can implement `__lance_object_store_provider__()`
//! returning a capsule named `lance_object_store_provider_abi_v1`. The pointer
//! follows Lance's versioned C provider interface, imported by `lance-io-ffi`.
//! Providers can use their own compiler and dependencies. Version 1 supports
//! reads and paginated listings; writes return a not-supported error. Hosts must
//! implement this interface version. The provider library must remain loaded
//! while its callbacks, buffers, or background work can still be used. Unless
//! the loader can prove those lifetimes have ended, keep it loaded until exit.
//!
//! # The lockstep capsule contract
//!
//! This is the one complete statement of what a provider must meet; the
//! Python-facing docs point here.
//!
//! A provider capsule's pointer is a `Box<Arc<dyn ObjectStoreProvider>>`,
//! which is what `PyCapsule::new_with_value(py, provider, NAME)` stores, and
//! its name carries the provider's build fingerprint, computed when the
//! provider is compiled:
//!
//! ```text
//! lancedb_object_store_provider:lance=<lance-io version>;object_store=<version>;rustc=<rustc --version, without "rustc ">
//! ```
//!
//! [`PyObjectStoreProvider::from_capsule`] reads only the name before it trusts
//! the pointer, and refuses a capsule whose fingerprint differs in any part
//! from this build's (`ObjectStoreProvider.BUILD_FINGERPRINT` in Python). The
//! name differs from the one pylance's `_ObjectStoreProvider.from_capsule`
//! accepts, so a capsule meant for pylance is refused rather than misread.
//!
//! Rust has no stable ABI, so the provider must be built in lockstep with
//! lancedb's own build:
//!
//! - the same Lance source and version;
//! - the same rustc and compiler flags;
//! - the same `object_store` version and the same resolved versions of every
//!   other dependency (build against lancedb's `Cargo.lock`);
//! - the same `lance-io` cargo features, which change the layout of shared
//!   types such as `ObjectStoreParams`. lancedb-python's default and
//!   free-threaded builds enable `aws`, `azure`, `gcp`, `goosefs`,
//!   `huggingface`, `metrics`, `oss` and `tencent`; `cargo tree -p
//!   lancedb-python -e features -i lance-io` prints the set for a build.
//!
//! The provider also:
//!
//! - must not install its own `#[global_allocator]`, because memory crosses
//!   the capsule boundary and is freed by lancedb's allocator;
//! - must run its async I/O on a runtime it owns (for example `object_store`'s
//!   spawned HTTP connector with its own runtime handle), because its `tokio`,
//!   `log`, `tracing` and `metrics` statics and thread-locals are its own, not
//!   lancedb's; its log output goes through its own logger;
//! - must catch its own panics at its boundary (each trait method, and the
//!   futures and streams its stores return) and return errors instead: it
//!   links its own `std`, so lancedb cannot catch them and one aborts the
//!   process;
//! - must expect lancedb to cancel its futures by dropping them.
//!
//! The fingerprint checks only the Lance, `object_store` and rustc versions.
//! Everything else above is the provider's responsibility, and getting the
//! features or the allocator wrong is accepted and causes undefined behavior.

use std::collections::BTreeSet;
use std::ffi::{CStr, CString};
use std::sync::{Arc, LazyLock, Mutex};

use lance_io::object_store::{ObjectStoreProvider, ObjectStoreRegistry};
use lance_io_ffi::abi::{FfiProvider, PYTHON_CAPSULE_NAME, PYTHON_PROTOCOL_METHOD};
use lance_io_ffi::host::ForeignProvider;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyCapsuleMethods};

/// The `lance-io` version this extension is built against (see `build.rs`).
pub const LANCE_VERSION: &str = env!("LANCEDB_LANCE_VERSION");
/// The `object_store` version `lance-io` is built against (see `build.rs`).
pub const OBJECT_STORE_VERSION: &str = env!("LANCEDB_OBJECT_STORE_VERSION");
/// The compiler this extension is built with (see `build.rs`).
pub const RUSTC_VERSION: &str = env!("LANCEDB_RUSTC_VERSION");

/// Prefix of every object store provider capsule name.
pub const PROVIDER_CAPSULE_PREFIX: &str = "lancedb_object_store_provider";

/// The parts of a build fingerprint, in order.
const FINGERPRINT_PARTS: [&str; 3] = ["lance", "object_store", "rustc"];

/// This build's fingerprint, `lance=...;object_store=...;rustc=...`.
pub static BUILD_FINGERPRINT: LazyLock<String> = LazyLock::new(|| {
    format!("lance={LANCE_VERSION};object_store={OBJECT_STORE_VERSION};rustc={RUSTC_VERSION}")
});

/// The capsule name this build accepts: the prefix plus this build's fingerprint.
pub static PROVIDER_CAPSULE_NAME: LazyLock<CString> = LazyLock::new(|| {
    CString::new(format!("{PROVIDER_CAPSULE_PREFIX}:{}", *BUILD_FINGERPRINT))
        .expect("capsule name has no interior NUL")
});

/// Capsule name used by pylance's `_ObjectStoreProvider.from_capsule`.
const PYLANCE_PROVIDER_CAPSULE_NAME: &str = "lance_object_store_provider";

fn capsule_name() -> &'static str {
    PROVIDER_CAPSULE_NAME
        .to_str()
        .expect("capsule name is UTF-8")
}

/// The value of each fingerprint part, or `None` for a part that is missing.
fn fingerprint_parts(fingerprint: &str) -> Vec<(&'static str, Option<&str>)> {
    FINGERPRINT_PARTS
        .iter()
        .map(|key| {
            let value = fingerprint.split(';').find_map(|part| {
                part.split_once('=')
                    .filter(|(k, _)| k == key)
                    .map(|(_, v)| v)
            });
            (*key, value)
        })
        .collect()
}

/// Check a capsule's name against the one this build accepts, explaining any
/// mismatch. Only the name is inspected, never the pointer.
fn check_capsule_name(name: Option<&CStr>) -> PyResult<()> {
    let expected = capsule_name();
    let Some(name) = name else {
        return Err(PyValueError::new_err(format!(
            "expected an object store provider capsule named {expected:?}, \
             got a capsule with no name"
        )));
    };
    let name = name.to_string_lossy();
    if name == expected {
        return Ok(());
    }
    if let Some(theirs) = name
        .strip_prefix(PROVIDER_CAPSULE_PREFIX)
        .and_then(|rest| rest.strip_prefix(':'))
    {
        let ours = fingerprint_parts(&BUILD_FINGERPRINT);
        let differences: Vec<String> = fingerprint_parts(theirs)
            .into_iter()
            .zip(ours)
            .filter(|((_, provider), (_, lancedb))| provider != lancedb)
            .map(|((key, provider), (_, lancedb))| {
                format!(
                    "{key} {} (provider) vs {} (lancedb)",
                    provider.unwrap_or("<missing>"),
                    lancedb.unwrap_or("<missing>"),
                )
            })
            .collect();
        let differences = if differences.is_empty() {
            format!(
                "fingerprint {theirs:?} (provider) vs {:?} (lancedb)",
                *BUILD_FINGERPRINT
            )
        } else {
            differences.join(", ")
        };
        return Err(PyValueError::new_err(format!(
            "object store provider was not built in lockstep with this lancedb: \
             {differences}. See the lockstep contract in the module documentation \
             of lancedb's python/src/object_store.rs"
        )));
    }
    if name == PYLANCE_PROVIDER_CAPSULE_NAME {
        return Err(PyValueError::new_err(format!(
            "this capsule holds a provider for pylance, not lancedb; lancedb needs \
             a provider built in lockstep with it, in a capsule named {expected:?}"
        )));
    }
    Err(PyValueError::new_err(format!(
        "expected an object store provider capsule named {expected:?}, got {name:?}"
    )))
}

/// A Lance object store provider that can be registered under a URI scheme.
///
/// Build one with [from_capsule][lancedb.ObjectStoreProvider.from_capsule] from a capsule
/// produced by a separately compiled extension, then register it with
/// [register_provider][lancedb.ObjectStoreRegistry.register_provider].
///
/// ``BUILD_FINGERPRINT`` is this lancedb build's fingerprint,
/// ``"lance=<version>;object_store=<version>;rustc=<version>"``: the
/// ``lance-io`` version, the ``object_store`` version ``lance-io`` uses, and
/// ``rustc --version`` without the leading ``"rustc "``. A provider must meet
/// the lockstep contract in the module documentation of
/// ``python/src/object_store.rs`` in the LanceDB repository, of which the
/// fingerprint checks only these three versions.
#[pyclass(
    name = "ObjectStoreProvider",
    module = "lancedb._lancedb",
    from_py_object
)]
#[derive(Clone)]
pub struct PyObjectStoreProvider {
    pub(crate) inner: Arc<dyn ObjectStoreProvider>,
}

#[pymethods]
impl PyObjectStoreProvider {
    /// This build's fingerprint; its format is documented on the class.
    #[classattr]
    #[pyo3(name = "BUILD_FINGERPRINT")]
    fn build_fingerprint_attr() -> &'static str {
        BUILD_FINGERPRINT.as_str()
    }

    /// Adopt a provider carried in a ``PyCapsule`` from another extension.
    ///
    /// The capsule must hold a ``Box<Arc<dyn ObjectStoreProvider>>`` and be
    /// named ``"lancedb_object_store_provider:<fingerprint>"``, where
    /// ``<fingerprint>`` is the provider's own build fingerprint in the format
    /// of ``BUILD_FINGERPRINT``, computed when the provider is compiled. A
    /// capsule whose fingerprint differs from ``BUILD_FINGERPRINT`` is refused
    /// with a ``ValueError`` naming both sides, as is a capsule meant for
    /// pylance. Passing this check is not enough: the provider must meet the
    /// lockstep contract in the module documentation of
    /// ``python/src/object_store.rs``.
    ///
    /// Parameters
    /// ----------
    /// capsule : PyCapsule
    ///     The capsule holding the provider.
    ///
    /// Returns
    /// -------
    /// ObjectStoreProvider
    #[staticmethod]
    fn from_capsule(capsule: &Bound<'_, PyAny>) -> PyResult<Self> {
        let capsule = capsule.cast::<PyCapsule>().map_err(|_| {
            PyTypeError::new_err(format!(
                "expected a PyCapsule, got {}",
                capsule
                    .get_type()
                    .name()
                    .map(|n| n.to_string())
                    .unwrap_or_else(|_| "an unknown type".to_string())
            ))
        })?;
        let name = capsule.name()?;
        // SAFETY: the name pointer is valid while the capsule is alive, and we
        // only read it here, before any Python code can run.
        check_capsule_name(name.map(|n| unsafe { n.as_cstr() }))?;
        let ptr = capsule.pointer_checked(Some(PROVIDER_CAPSULE_NAME.as_c_str()))?;
        // SAFETY: the capsule name says the pointer is a `Box<Arc<dyn
        // ObjectStoreProvider>>` built with this build's fingerprint.
        // We only clone the `Arc`; the capsule keeps its own reference and
        // releases it in its destructor.
        let provider = unsafe { ptr.cast::<Arc<dyn ObjectStoreProvider>>().as_ref() };
        Ok(Self {
            inner: provider.clone(),
        })
    }

    fn __repr__(&self) -> String {
        format!("ObjectStoreProvider({:?})", self.inner)
    }
}

/// Import a versioned provider, or preserve an existing lockstep wrapper.
fn provider_from_py(provider: &Bound<'_, PyAny>) -> PyResult<Arc<dyn ObjectStoreProvider>> {
    if let Ok(provider) = provider.extract::<PyObjectStoreProvider>() {
        return Ok(provider.inner);
    }
    if !provider.hasattr(PYTHON_PROTOCOL_METHOD)? {
        return Err(PyTypeError::new_err(format!(
            "provider must be an ObjectStoreProvider or implement {PYTHON_PROTOCOL_METHOD}()"
        )));
    }
    let capsule = provider.call_method0(PYTHON_PROTOCOL_METHOD)?;
    let capsule = capsule.cast::<PyCapsule>().map_err(|_| {
        PyTypeError::new_err(format!(
            "{PYTHON_PROTOCOL_METHOD}() must return a PyCapsule named {:?}",
            PYTHON_CAPSULE_NAME.to_string_lossy(),
        ))
    })?;
    // Validate the interface major version before interpreting the pointer.
    let pointer = capsule
        .pointer_checked(Some(PYTHON_CAPSULE_NAME))
        .map_err(|e| {
            PyValueError::new_err(format!(
                "{PYTHON_PROTOCOL_METHOD}() must return a PyCapsule named {:?}: {e}",
                PYTHON_CAPSULE_NAME.to_string_lossy(),
            ))
        })?;
    // SAFETY: the named capsule carries an FfiProvider following the interface
    // contract and keeps it alive during import. Import retains its own reference,
    // so neither the capsule nor the Python provider needs to remain alive.
    let provider = unsafe { ForeignProvider::import(pointer.as_ptr().cast::<FfiProvider>()) }
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok(Arc::new(provider))
}

/// A set of object store providers keyed by URI scheme.
///
/// A new registry holds Lance's built-in schemes. Pass it to
/// ``Session(store_registry=...)`` so connections that use the session
/// resolve URIs with the registered schemes through these providers.
///
/// Through such a connection you can connect, open and query tables, create
/// and write them when the provider supports writes (providers using the
/// versioned interface version 1 are read-only), and read them with
/// [Permutation][lancedb.permutation.Permutation],
/// [permutation_builder][lancedb.permutation.permutation_builder] and
/// [StreamingDataset][lancedb.streaming.StreamingDataset]. Operations that go
/// through pylance do not see session providers, so for a scheme only a
/// session provider serves they fail: ``to_lance()``, lazy blob reads in
/// ``to_pandas()``, ``merge``, ``cleanup_old_versions``, ``compact_files``
/// and accelerated index builds. On such tables, ``StreamingDataset``
/// checkpoints fall back to timestamp generations and treat a
/// compaction-only version advance as a data change.
///
/// A session cannot be pickled, and worker processes and block-mode
/// ``StreamingDataset`` reopen the table, so pass them a picklable
/// ``connection_factory`` that creates the session and registers the
/// provider in each process.
///
/// Examples
/// --------
/// Register a provider from a separately compiled extension (here a
/// hypothetical ``my_provider`` module implementing the versioned protocol) and open a
/// table through it:
///
/// ```python
/// import lancedb
/// import my_provider
///
/// registry = lancedb.ObjectStoreRegistry()
/// provider = my_provider.Provider()
/// registry.register_provider("myfs", provider)
/// session = lancedb.Session(store_registry=registry)
///
/// db = lancedb.connect("myfs://bucket/db", session=session)
/// table = db.open_table("my_table")
/// ```
#[pyclass(
    name = "ObjectStoreRegistry",
    module = "lancedb._lancedb",
    from_py_object
)]
#[derive(Clone)]
pub struct PyObjectStoreRegistry {
    pub(crate) inner: Arc<ObjectStoreRegistry>,
    registered: Arc<Mutex<BTreeSet<String>>>,
}

impl Default for PyObjectStoreRegistry {
    fn default() -> Self {
        Self {
            inner: Arc::new(ObjectStoreRegistry::default()),
            registered: Default::default(),
        }
    }
}

/// Validate a URI scheme (RFC 3986: a letter, then letters, digits, `+`, `-`
/// or `.`) and lower-case it, since URL parsing lower-cases schemes.
fn normalize_scheme(scheme: &str) -> PyResult<String> {
    let mut chars = scheme.chars();
    let valid = chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    if !valid {
        return Err(PyValueError::new_err(format!(
            "invalid URI scheme {scheme:?}: a scheme starts with a letter and \
             contains only letters, digits, '+', '-' and '.'"
        )));
    }
    Ok(scheme.to_ascii_lowercase())
}

#[pymethods]
impl PyObjectStoreRegistry {
    /// Create a registry holding Lance's built-in schemes.
    #[new]
    fn new() -> Self {
        Self::default()
    }

    /// Register ``provider`` for URIs with the given scheme.
    ///
    /// Registering a scheme again replaces its provider, and registering a
    /// built-in scheme (such as ``"s3"``) overrides the built-in provider.
    ///
    /// Parameters
    /// ----------
    /// scheme : str
    ///     The URI scheme, without ``"://"``, for example ``"myfs"``.
    ///     Schemes are case-insensitive.
    /// provider : ObjectStoreProvider or object
    ///     A lockstep provider wrapper, or an object implementing
    ///     ``__lance_object_store_provider__()`` returning a ``PyCapsule`` named
    ///     ``lance_object_store_provider_abi_v1``. The latter follows Lance's
    ///     versioned C provider interface and may be built independently of
    ///     this package. Version 1 supports reads and listings only; writes
    ///     raise a not-supported error. Registration retains the provider even
    ///     after the Python object and capsule are collected.
    ///     The provider's shared library must remain loaded until process exit,
    ///     unless its loader can prove all callback, buffer, and background uses
    ///     have ended. Retaining the provider or capsule alone is insufficient.
    fn register_provider(&self, scheme: &str, provider: &Bound<'_, PyAny>) -> PyResult<()> {
        let scheme = normalize_scheme(scheme)?;
        let provider = provider_from_py(provider)?;
        self.inner.insert(&scheme, provider);
        self.registered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(scheme);
        Ok(())
    }

    /// The schemes registered with `register_provider`, sorted.
    ///
    /// Built-in schemes are not listed unless they were overridden.
    #[getter]
    fn registered_schemes(&self) -> Vec<String> {
        self.registered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    fn __repr__(&self) -> String {
        format!(
            "ObjectStoreRegistry(registered_schemes={:?})",
            self.registered_schemes()
        )
    }
}

/// Test-only producer of provider capsules, mirroring what a separately
/// compiled provider extension emits. It wraps Lance's built-in local file
/// provider, so a table at ``<scheme>:///abs/path`` is stored at ``/abs/path``.
///
/// ``capsule_name`` overrides the capsule name, to exercise the refusal of
/// capsules from a build with another fingerprint. Compiled only into debug builds
/// (which is what ``maturin develop`` and CI tests use), never into release
/// wheels.
#[cfg(debug_assertions)]
#[pyfunction]
#[pyo3(signature = (capsule_name=None))]
pub fn _test_object_store_provider_capsule(
    py: Python<'_>,
    capsule_name: Option<String>,
) -> PyResult<Bound<'_, PyCapsule>> {
    let name: &'static CStr = match capsule_name {
        None => PROVIDER_CAPSULE_NAME.as_c_str(),
        // A capsule name must outlive the capsule; leaking a few bytes is fine
        // for a test helper.
        Some(name) => Box::leak(
            CString::new(name)
                .map_err(|e| PyValueError::new_err(e.to_string()))?
                .into_boxed_c_str(),
        ),
    };
    let provider: Arc<dyn ObjectStoreProvider> =
        Arc::new(lance_io::object_store::providers::local::FileStoreProvider);
    PyCapsule::new_with_value(py, provider, name)
}

/// Export a file store through the versioned interface for Python regression tests.
/// An optional root makes keys relative to a fixture directory, independent of the URL.
/// Malformed variants exercise host validation before any provider callback runs.
#[cfg(all(debug_assertions, feature = "test-object-store-provider"))]
#[pyfunction]
#[pyo3(signature = (root=None, malformed=None))]
pub fn _test_versioned_object_store_provider_capsule<'py>(
    py: Python<'py>,
    root: Option<String>,
    malformed: Option<&str>,
) -> PyResult<Bound<'py, PyCapsule>> {
    use lance_io_ffi::export::{ExportProvider, ExportStore, ExportedProvider, OpenStoreRequest};

    // The interface must be the first field: the capsule points to this struct.
    #[repr(C)]
    struct TestCapsule {
        ffi: FfiProvider,
        _owner: ExportedProvider,
    }

    // SAFETY: all interface callbacks are thread-safe. The owner keeps the
    // provider state valid when the capsule moves between Python threads.
    unsafe impl Send for TestCapsule {}

    #[derive(Debug)]
    struct FileProvider(Option<String>);

    #[async_trait::async_trait]
    impl ExportProvider for FileProvider {
        async fn open_store(&self, request: OpenStoreRequest) -> object_store::Result<ExportStore> {
            if request.storage_options.contains_key("test.deny") {
                return Err(object_store::Error::PermissionDenied {
                    path: request.url,
                    source: "test provider denied access".into(),
                });
            }
            let store = match &self.0 {
                Some(root) => object_store::local::LocalFileSystem::new_with_prefix(root)?,
                None => object_store::local::LocalFileSystem::new(),
            };
            Ok(ExportStore::new(Arc::new(store)))
        }
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|e| PyValueError::new_err(format!("cannot start provider runtime: {e}")))?;
    let provider = ExportedProvider::new("test-file-store", FileProvider(root), runtime)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    // SAFETY: this copy borrows the reference owned by `_owner`. It stays valid
    // throughout capsule import, which retains a separate reference on success.
    let mut ffi = unsafe { std::ptr::read(provider.as_ffi()) };
    match malformed {
        None => {}
        Some("major") => ffi.header.abi_major += 1,
        Some("size") => ffi.header.struct_size = 0,
        Some("callback") => ffi.open_store = None,
        Some(_) => return Err(PyValueError::new_err("unknown malformed provider variant")),
    }
    PyCapsule::new_with_value(
        py,
        TestCapsule {
            ffi,
            _owner: provider,
        },
        PYTHON_CAPSULE_NAME,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(name: &str) -> PyResult<()> {
        check_capsule_name(Some(&CString::new(name).unwrap()))
    }

    #[test]
    fn capsule_name_checks() {
        Python::initialize();
        Python::attach(|_py| {
            assert!(check(capsule_name()).is_ok());

            let other_rustc = format!(
                "{PROVIDER_CAPSULE_PREFIX}:lance={LANCE_VERSION};\
                 object_store={OBJECT_STORE_VERSION};rustc=0.0.1"
            );
            let err = check(&other_rustc).unwrap_err().to_string();
            assert!(
                err.contains(&format!(
                    "rustc 0.0.1 (provider) vs {RUSTC_VERSION} (lancedb)"
                )),
                "{err}"
            );
            assert!(!err.contains("lance "), "{err}");

            let other_lance = format!("{PROVIDER_CAPSULE_PREFIX}:lance=0.0.1");
            let err = check(&other_lance).unwrap_err().to_string();
            assert!(
                err.contains(&format!(
                    "lance 0.0.1 (provider) vs {LANCE_VERSION} (lancedb)"
                )),
                "{err}"
            );
            assert!(err.contains("object_store <missing> (provider)"), "{err}");

            let err = check(PYLANCE_PROVIDER_CAPSULE_NAME)
                .unwrap_err()
                .to_string();
            assert!(err.contains("pylance"), "{err}");
            assert!(check_capsule_name(None).is_err());
            assert!(check("something_else").is_err());
        });
    }

    #[test]
    fn scheme_validation() {
        Python::initialize();
        Python::attach(|_py| {
            assert_eq!(normalize_scheme("MyFS").unwrap(), "myfs");
            assert_eq!(normalize_scheme("s3+ddb").unwrap(), "s3+ddb");
            assert!(normalize_scheme("").is_err());
            assert!(normalize_scheme("1fs").is_err());
            assert!(normalize_scheme("my fs").is_err());
            assert!(normalize_scheme("myfs://").is_err());
        });
    }
}

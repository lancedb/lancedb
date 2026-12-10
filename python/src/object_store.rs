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
//! # The capsule contract
//!
//! Rust has no stable ABI, so a trait object built by one extension is only
//! sound to use from another when both were built in lockstep: the same
//! `lance-io` source, the same `object_store` version, the same `rustc`, and
//! in general the same resolved versions of every dependency that appears in
//! the trait's signatures. A provider capsule therefore carries a build
//! fingerprint covering the Lance version, the `object_store` version and the
//! compiler, in its name:
//!
//! ```text
//! lancedb_object_store_provider:lance=<lance-io version>;object_store=<version>;rustc=<rustc --version, without "rustc ">
//! ```
//!
//! and its pointer is a `Box<Arc<dyn ObjectStoreProvider>>`, which is what
//! `PyCapsule::new_with_value(py, provider, NAME)` stores.
//! [`PyObjectStoreProvider::from_capsule`] reads only the name before it trusts
//! the pointer, and refuses a capsule whose fingerprint differs from this
//! build's in any part. The name differs from the one pylance's
//! `_ObjectStoreProvider.from_capsule` accepts, so a capsule meant for pylance
//! is refused rather than misread.
//!
//! Lockstep also means three things the fingerprint cannot detect:
//!
//! - The provider must enable the same `lance-io` cargo features as this
//!   build, because they change the layout of types it shares with lancedb,
//!   such as `ObjectStoreParams`. lancedb-python's default and
//!   free-threaded builds enable `aws`, `azure`, `gcp`, `goosefs`,
//!   `huggingface`, `metrics`, `oss` and `tencent`; `cargo tree -p
//!   lancedb-python -e features -i lance-io` prints the set for a build.
//! - The provider must not install its own `#[global_allocator]`. Memory
//!   crosses the capsule boundary and is freed by lancedb's allocator.
//! - The provider links its own copies of `tokio`, `log` and `tracing`, whose
//!   statics and thread-locals are not shared with lancedb. It must run its
//!   async I/O on a runtime it owns (for example `object_store`'s spawned HTTP
//!   connector with its own runtime handle), and its log output goes through
//!   its own logger, not lancedb's.
//!
//! The fingerprint cannot prove every dependency matches either; building the
//! provider against the same lancedb release's `Cargo.lock` and toolchain is
//! still the provider author's responsibility.

use std::collections::BTreeSet;
use std::ffi::{CStr, CString};
use std::sync::{Arc, LazyLock, Mutex};

use lance_io::object_store::{ObjectStoreProvider, ObjectStoreRegistry};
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
             {differences}. A provider must be built with the same Lance version, \
             object_store version, rustc and lance-io cargo features as lancedb, \
             and must not install its own global allocator; the fingerprint \
             cannot detect a feature or allocator mismatch. See the \
             lancedb.ObjectStoreProvider documentation for every lockstep requirement"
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
/// Rust has no stable ABI, so a provider extension must be built in lockstep
/// with lancedb: against the same Lance and ``object_store`` versions
/// (ideally lancedb's own ``Cargo.lock``) with the same rustc.
/// ``BUILD_FINGERPRINT`` records those parts of this lancedb build, and a
/// provider's capsule name must carry the same fingerprint. Its format is
/// ``"lance=<version>;object_store=<version>;rustc=<version>"``,
/// ``;``-separated ``key=value`` parts in that order: the ``lance-io``
/// version lancedb is built against, the ``object_store`` version
/// ``lance-io`` uses, and the compiler as ``rustc --version`` reports it,
/// without the leading ``"rustc "``.
///
/// Lockstep also means three things the fingerprint cannot detect:
///
/// - The provider must enable the same ``lance-io`` cargo features as
///   lancedb's build, because they change the layout of shared types.
///   lancedb's default and free-threaded builds enable ``aws``, ``azure``,
///   ``gcp``, ``goosefs``, ``huggingface``, ``metrics``, ``oss`` and
///   ``tencent``.
/// - The provider must not install a ``#[global_allocator]`` of its own,
///   because memory crosses the capsule boundary and is freed by lancedb's
///   allocator.
/// - The provider links its own copies of tokio, ``log`` and ``tracing``,
///   whose statics and thread-locals are not shared with lancedb. It must run
///   its async I/O on a runtime it owns (for example ``object_store``'s
///   spawned HTTP connector with its own runtime handle), and its log output
///   goes through its own logger, not lancedb's.
///
/// A provider with mismatched features or its own allocator is accepted and
/// then causes undefined behavior.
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
    /// ``<fingerprint>`` is the provider's own build fingerprint, in the
    /// ``"lance=<version>;object_store=<version>;rustc=<version>"`` format of
    /// ``BUILD_FINGERPRINT``. The provider must compute it when it is
    /// compiled, not copy ``BUILD_FINGERPRINT`` at runtime, or the check means
    /// nothing. A capsule whose fingerprint differs from ``BUILD_FINGERPRINT``
    /// in its Lance version, ``object_store`` version or rustc is refused with
    /// a ``ValueError`` naming both sides, as is a capsule meant for pylance.
    ///
    /// The fingerprint cannot detect a ``lance-io`` cargo feature or global
    /// allocator mismatch, which causes undefined behavior. The provider also
    /// links its own copies of tokio, ``log`` and ``tracing``, so it must run
    /// its async I/O on a runtime it owns and logs through its own logger. See
    /// [ObjectStoreProvider][lancedb.ObjectStoreProvider] for every lockstep
    /// requirement.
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

/// A set of object store providers keyed by URI scheme.
///
/// A new registry holds Lance's built-in schemes. Pass it to
/// ``Session(store_registry=...)`` so connections that use the session
/// resolve URIs with the registered schemes through these providers.
///
/// Through such a connection you can connect, create, write, open and query
/// tables, and read them with [Permutation][lancedb.permutation.Permutation],
/// [permutation_builder][lancedb.permutation.permutation_builder] and
/// [StreamingDataset][lancedb.streaming.StreamingDataset]. Operations that go
/// through pylance do not see session providers, so for a scheme only a
/// session provider serves they fail: ``to_lance()``, lazy blob reads in
/// ``to_pandas()``, ``merge``, ``cleanup_old_versions``, ``compact_files``
/// and accelerated index builds. On such tables, ``StreamingDataset``
/// checkpoints fall back to timestamp generations and treat a
/// compaction-only version advance as a data change.
///
/// Examples
/// --------
/// Register a provider from a separately compiled extension (here a
/// hypothetical ``my_provider`` module that returns its capsule) and open a
/// table through it:
///
/// ```python
/// import lancedb
/// import my_provider
///
/// registry = lancedb.ObjectStoreRegistry()
/// provider = lancedb.ObjectStoreProvider.from_capsule(my_provider.capsule())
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
    /// provider : ObjectStoreProvider
    ///     The provider that opens stores for this scheme.
    fn register_provider(&self, scheme: &str, provider: &PyObjectStoreProvider) -> PyResult<()> {
        let scheme = normalize_scheme(scheme)?;
        self.inner.insert(&scheme, provider.inner.clone());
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

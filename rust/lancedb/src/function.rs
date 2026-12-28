// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Canonical Function values exchanged with the Enterprise service, plus the
//! backend-neutral terminal result of a computed-column refresh.
//!
//! This module contains client/wire values only. Catalog persistence,
//! environment bake, secret resolution, and execution are owned by Sophon.

use std::collections::BTreeMap;

use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::secrets::SecretBinding;
use crate::{Error, Result};

pub mod retry;
pub use retry::{
    FunctionErrorClassification, FunctionErrorPolicy, FunctionErrorRule, FunctionRetryPolicy,
};

/// Semantic Function type for a Blob v2 value.
pub const FUNCTION_BLOB_V2_TYPE: &str = "blob_v2";

/// Configured placement-independent hardware and worker limits of a Function
/// GPU class.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct GpuClass {
    /// Stable class name accepted by Function registration and refresh options.
    pub name: String,
    /// Kubernetes extended resource requested by this class.
    pub resource_name: String,
    /// Human-readable GPU model, when configured by the operator.
    pub gpu_model: Option<String>,
    /// Usable memory of one GPU in the class, in bytes.
    pub gpu_memory_bytes: Option<u64>,
    /// Maximum GPUs one worker in this class may request.
    pub max_gpu_count_per_worker: Option<u32>,
    /// CPU limit for a worker in this class, in millicores.
    pub cpu_millis: Option<u64>,
    /// Memory limit for a worker in this class, in bytes.
    pub memory_bytes: Option<u64>,
    /// Ephemeral-storage limit for a worker in this class, in bytes.
    pub ephemeral_storage_bytes: Option<u64>,
}

pub const GPU_CLASS_NAME_ERROR: &str = "gpu_class must be a lowercase name of at most 63 letters, digits, or hyphens, and cannot start or end with a hyphen";

pub fn validate_gpu_class_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 63
        || name.starts_with('-')
        || name.ends_with('-')
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(Error::InvalidInput {
            message: GPU_CLASS_NAME_ERROR.to_string(),
        });
    }
    Ok(())
}

pub fn invalid_json(error: impl std::fmt::Display) -> Error {
    Error::InvalidInput {
        message: format!("invalid remote Function JSON: {error}"),
    }
}

pub fn write_canonical_json(value: &Value, output: &mut String) -> serde_json::Result<()> {
    match value {
        Value::Object(map) => {
            output.push('{');
            let mut entries = map.iter().collect::<Vec<_>>();
            entries.sort_unstable_by_key(|(key, _)| *key);
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index != 0 {
                    output.push(',');
                }
                output.push_str(&serde_json::to_string(key)?);
                output.push(':');
                write_canonical_json(value, output)?;
            }
            output.push('}');
        }
        Value::Array(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index != 0 {
                    output.push(',');
                }
                write_canonical_json(value, output)?;
            }
            output.push(']');
        }
        other => output.push_str(&serde_json::to_string(other)?),
    }
    Ok(())
}

pub fn canonical_json<T: Serialize>(value: &T) -> Result<String> {
    let value = serde_json::to_value(value).map_err(invalid_json)?;
    let mut output = String::new();
    write_canonical_json(&value, &mut output).map_err(invalid_json)?;
    Ok(output)
}

pub fn from_json<T: DeserializeOwned>(json: &str) -> Result<T> {
    serde_json::from_str(json).map_err(invalid_json)
}

pub fn validate_literal(value: &Value) -> Result<()> {
    match value {
        Value::Number(number) if number.is_f64() => Err(Error::InvalidInput {
            message: "floating-point Function literals are not part of the Slice 1 canonical wire contract"
                .to_string(),
        }),
        Value::Array(values) => values.iter().try_for_each(validate_literal),
        Value::Object(values) => values.values().try_for_each(validate_literal),
        _ => Ok(()),
    }
}

pub fn has_unknown_keys(value: &Value, allowed: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.keys().any(|key| !allowed.contains(&key.as_str())))
}

/// Every field a [`FunctionVersionRef`] document may carry. An application or
/// binding with any other key comes from a newer contract.
pub const FUNCTION_VERSION_REF_FIELDS: &[&str] = &[
    "name",
    "namespace_path",
    "object_id",
    "location",
    "version",
    "manifest_digest",
];

pub fn application_has_unknown_nested_fields(value: &Value) -> bool {
    let Some(application) = value.as_object() else {
        return false;
    };
    if application
        .get("function")
        .is_some_and(|value| has_unknown_keys(value, FUNCTION_VERSION_REF_FIELDS))
    {
        return true;
    }
    if application
        .get("inputs")
        .and_then(Value::as_array)
        .is_some_and(|inputs| {
            inputs
                .iter()
                .any(|input| has_unknown_keys(input, &["parameter", "kind", "value"]))
        })
    {
        return true;
    }
    application.get("output").is_some_and(|output| {
        has_unknown_keys(
            output,
            &[
                "kind",
                "arrow_type",
                "nullable",
                "fields",
                "blob_writer_paths",
            ],
        ) || output
            .get("fields")
            .and_then(Value::as_array)
            .is_some_and(|fields| {
                fields
                    .iter()
                    .any(|field| has_unknown_keys(field, &["name", "arrow_type", "nullable"]))
            })
    })
}

macro_rules! impl_json {
    ($type:ty) => {
        impl $type {
            /// Decode a remote value. Unknown fields and discriminator values
            /// are accepted so newer servers remain readable.
            pub fn from_json(json: &str) -> Result<Self> {
                from_json(json)
            }

            /// Encode the known client contract with bytewise-sorted JSON keys.
            pub fn to_canonical_json(&self) -> Result<String> {
                canonical_json(self)
            }
        }
    };
}

/// Packaged Python artifact identity. Source bytes are never part of this value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionArtifact {
    pub kind: String,
    pub digest: String,
    pub entrypoint: String,
}

/// One ordered Arrow input parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlobAccess {
    Bytes,
    Reader,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionParameter {
    pub name: String,
    pub arrow_type: String,
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob_access: Option<BlobAccess>,
}

/// One field of an ordered named-struct result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionResultField {
    pub name: String,
    pub arrow_type: String,
    pub nullable: bool,
}

/// One step from the Function result root to a writer-capable Blob v2 leaf.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum BlobWriterPathStep {
    /// A struct child addressed by its literal Arrow field name.
    Field { field: String },
    /// A list value field, independent of its name.
    ListItem(BlobWriterListItem),
}

/// The list step in a Blob writer path, encoded as `"item"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlobWriterListItem {
    Item,
}

/// Scalar, named-struct or table Function output.
///
/// `kind` remains a string so unknown future result shapes can be decoded.
/// A `table` output's `fields` are the columns of the rows the Function
/// yields, zero or more per input row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionOutput {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arrow_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nullable: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<FunctionResultField>,
    /// Writer-capable Blob v2 leaves in `scalar_blob_writer` and
    /// `named_struct_blob_writer` results. An empty path denotes a scalar
    /// Blob result; an empty list denotes a result with no writer leaves.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blob_writer_paths: Vec<Vec<BlobWriterPathStep>>,
}

/// A typed constructor argument shared by every instance of a Function version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixedInitialization {
    pub field: FunctionParameter,
    /// A JSON initialization literal, including an explicit null for a nullable field.
    pub value: Value,
}

/// Ordered language-neutral Function signature.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionSignature {
    pub inputs: Vec<FunctionParameter>,
    pub output: FunctionOutput,
    /// Constructor fields that a binding can supply, in declaration order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub initialization: Vec<FunctionParameter>,
    /// Arguments fixed by the Function version, in declaration order.
    /// Use an empty vector for definitions with no fixed arguments.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fixed_initialization: Vec<FixedInitialization>,
}

/// One Python environment source.
///
/// The selected source is interpreted by Sophon. `kind` is open for forward
/// compatible decoding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PythonEnvironmentSpec {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub packages: Vec<String>,
    /// Conda channels in priority order; conda environments only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub channels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub modules: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Debian packages (`name` or `name=version`) added to the Function's
    /// image before its Python environment is installed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub system_packages: Vec<String>,
}

/// Reproducible Python runtime definition understood by Sophon.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PythonRuntimeSpec {
    /// The V1 Sophon-managed Python runtime.
    Python {
        python_version: String,
        environment: PythonEnvironmentSpec,
        env: BTreeMap<String, String>,
    },
    /// The GPU-enabled Sophon-managed Python runtime.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use lancedb::function::{PythonEnvironmentSpec, PythonRuntimeSpec};
    ///
    /// let runtime = PythonRuntimeSpec::PythonV2 {
    ///     python_version: "3.12".to_string(),
    ///     environment: PythonEnvironmentSpec {
    ///         kind: "pip".to_string(),
    ///         packages: vec!["cupy-cuda12x".to_string()],
    ///         channels: Vec::new(),
    ///         path: None,
    ///         modules: Vec::new(),
    ///         image: None,
    ///         system_packages: Vec::new(),
    ///     },
    ///     env: BTreeMap::new(),
    ///     gpu_class: Some("a10g".to_string()),
    ///     gpus_per_worker: std::num::NonZeroU32::new(2),
    /// };
    /// assert!(runtime.requires_gpu());
    /// ```
    PythonV2 {
        python_version: String,
        environment: PythonEnvironmentSpec,
        env: BTreeMap<String, String>,
        /// Operator-defined GPU class; absent accepts any eligible configured class.
        gpu_class: Option<String>,
        /// GPUs allocated together to each worker.
        gpus_per_worker: Option<std::num::NonZeroU32>,
    },
    /// A runtime kind introduced by a newer server.
    ///
    /// Unknown payload fields are intentionally not retained because the
    /// client does not proxy catalog values.
    Unrecognized { kind: String },
}

impl PythonRuntimeSpec {
    /// The wire discriminator reported by Sophon.
    pub fn kind(&self) -> &str {
        match self {
            Self::Python { .. } => "python",
            Self::PythonV2 { .. } => "python_v2",
            Self::Unrecognized { kind } => kind,
        }
    }

    /// The Python version for a known Python runtime, or `None` for an unknown kind.
    pub fn python_version(&self) -> Option<&str> {
        match self {
            Self::Python { python_version, .. } | Self::PythonV2 { python_version, .. } => {
                Some(python_version)
            }
            Self::Unrecognized { .. } => None,
        }
    }

    /// The Python environment for a known Python runtime, or `None` for an unknown kind.
    pub fn environment(&self) -> Option<&PythonEnvironmentSpec> {
        match self {
            Self::Python { environment, .. } | Self::PythonV2 { environment, .. } => {
                Some(environment)
            }
            Self::Unrecognized { .. } => None,
        }
    }

    /// Environment variables, or `None` for an unknown kind.
    pub fn env(&self) -> Option<&BTreeMap<String, String>> {
        match self {
            Self::Python { env, .. } | Self::PythonV2 { env, .. } => Some(env),
            Self::Unrecognized { .. } => None,
        }
    }

    /// Whether the runtime requires a GPU selected by the execution platform.
    pub fn requires_gpu(&self) -> bool {
        matches!(self, Self::PythonV2 { .. })
    }

    /// Requested GPU class; `None` and `"any"` both accept any eligible class.
    /// This does not identify the hardware selected for execution.
    pub fn gpu_class(&self) -> Option<&str> {
        match self {
            Self::PythonV2 { gpu_class, .. } => gpu_class.as_deref(),
            _ => None,
        }
    }

    /// GPUs allocated to one worker; zero for CPU runtimes.
    pub fn gpus_per_worker(&self) -> u32 {
        match self {
            Self::PythonV2 {
                gpus_per_worker, ..
            } => gpus_per_worker.map_or(1, std::num::NonZeroU32::get),
            _ => 0,
        }
    }
}

#[derive(Deserialize)]
pub struct PythonRuntimeV1Wire {
    #[serde(default)]
    gpus_per_worker: Option<Value>,
    python_version: String,
    environment: PythonEnvironmentSpec,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    gpu: Option<Value>,
    #[serde(default)]
    gpu_class: Option<String>,
}

#[derive(Deserialize)]
pub struct PythonRuntimeV2Wire {
    #[serde(default)]
    gpus_per_worker: Option<std::num::NonZeroU32>,
    python_version: String,
    environment: PythonEnvironmentSpec,
    #[serde(default)]
    env: BTreeMap<String, String>,
    gpu: bool,
    #[serde(default)]
    gpu_class: Option<String>,
}

impl<'de> Deserialize<'de> for PythonRuntimeSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let kind = value
            .get("kind")
            .ok_or_else(|| de::Error::missing_field("kind"))?
            .as_str()
            .ok_or_else(|| de::Error::custom("runtime.kind must be a string"))?
            .to_string();
        match kind.as_str() {
            "python" => {
                let wire: PythonRuntimeV1Wire =
                    serde_json::from_value(value).map_err(de::Error::custom)?;
                if wire.gpu.is_some() {
                    return Err(de::Error::custom(
                        "python runtime with gpu requires kind='python_v2'",
                    ));
                }
                if wire.gpu_class.is_some() {
                    return Err(de::Error::custom(
                        "python runtime with gpu_class requires kind='python_v2'",
                    ));
                }
                if wire.gpus_per_worker.is_some() {
                    return Err(de::Error::custom(
                        "gpus_per_worker requires kind='python_v2'",
                    ));
                }
                Ok(Self::Python {
                    python_version: wire.python_version,
                    environment: wire.environment,
                    env: wire.env,
                })
            }
            "python_v2" => {
                let wire: PythonRuntimeV2Wire =
                    serde_json::from_value(value).map_err(de::Error::custom)?;
                if !wire.gpu {
                    return Err(de::Error::custom("runtime.gpu must be true"));
                }
                if let Some(gpu_class) = wire.gpu_class.as_deref() {
                    validate_gpu_class_name(gpu_class).map_err(de::Error::custom)?;
                }
                Ok(Self::PythonV2 {
                    python_version: wire.python_version,
                    environment: wire.environment,
                    env: wire.env,
                    gpu_class: wire.gpu_class,
                    gpus_per_worker: wire.gpus_per_worker,
                })
            }
            _ => Ok(Self::Unrecognized { kind }),
        }
    }
}

impl Serialize for PythonRuntimeSpec {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct PythonRuntimeRef<'a> {
            kind: &'static str,
            python_version: &'a str,
            environment: &'a PythonEnvironmentSpec,
            #[serde(skip_serializing_if = "BTreeMap::is_empty")]
            env: &'a BTreeMap<String, String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            gpu: Option<bool>,
            #[serde(skip_serializing_if = "Option::is_none")]
            gpu_class: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            gpus_per_worker: Option<std::num::NonZeroU32>,
        }

        #[derive(Serialize)]
        struct UnrecognizedRuntimeRef<'a> {
            kind: &'a str,
        }

        match self {
            Self::Python {
                python_version,
                environment,
                env,
            } => PythonRuntimeRef {
                kind: "python",
                python_version,
                environment,
                env,
                gpu: None,
                gpu_class: None,
                gpus_per_worker: None,
            }
            .serialize(serializer),
            Self::PythonV2 {
                python_version,
                environment,
                env,
                gpu_class,
                gpus_per_worker,
            } => PythonRuntimeRef {
                kind: "python_v2",
                python_version,
                environment,
                env,
                gpu: Some(true),
                gpu_class: gpu_class.as_deref(),
                gpus_per_worker: *gpus_per_worker,
            }
            .serialize(serializer),
            Self::Unrecognized { kind } => UnrecognizedRuntimeRef { kind }.serialize(serializer),
        }
    }
}

/// An immutable Hugging Face model snapshot required by a Function.
///
/// The service prepares this snapshot before user code runs. `revision` is a
/// full 40-character lowercase commit SHA, not a branch or tag.
///
/// ```
/// use lancedb::function::HuggingFaceModel;
///
/// let model = HuggingFaceModel {
///     repo: "sentence-transformers/all-MiniLM-L6-v2".into(),
///     revision: "1110a243fdf4706b3f48f1d95db1a4f5529b4d41".into(),
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HuggingFaceModel {
    /// Hugging Face repository in `owner/name` form.
    pub repo: String,
    /// Exact repository commit containing the model snapshot.
    pub revision: String,
}

/// One installed Python distribution as measured from a Function's baked
/// environment.
///
/// `version` is the complete version string reported by the package metadata,
/// including local labels such as `+cu130`. `source` is present only when the
/// submitted lock retained a per-package source; a missing value is unknown and
/// must not be inferred from other package indexes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedPackage {
    pub name: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Sanitized source and accelerator provenance retained with a resolved
/// environment.
///
/// `configured_*` records what the build was asked to use. `resolved_indexes`
/// records indexes visible in the submitted lock, so a configured source is
/// not mistaken for evidence that a package came from it. Empty lists and
/// absent fields remain absent rather than being synthesized by the client.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedEnvironmentProvenance {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub configured_index_urls: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub configured_find_links: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolved_indexes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cuda_toolkit: Option<String>,
    /// The fully resolved `torch==<version>` when torch was installed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub torch_version: Option<String>,
}

/// Actual installed distributions and registration warnings for one native
/// Function environment.
///
/// A missing environment means its measurement is unknown, not an empty
/// installed-package list. The field keeps the complete versions and only the
/// provenance the producer recorded; SDK readers do not recompute package
/// policy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedEnvironment {
    pub packages: Vec<ResolvedPackage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<ResolvedEnvironmentProvenance>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// A complete OCI Function image. Its digest is independent of catalog names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionImage {
    pub manifest_digest: String,
    pub descriptor: Value,
    pub source: bool,
    /// Immutable snapshots declared by this Function version.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<HuggingFaceModel>,
}

pub fn deserialize_object_version<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<String, D::Error> {
    let value = String::deserialize(deserializer)?;
    match value.parse::<u64>() {
        Ok(number) if number > 0 && number.to_string() == value => Ok(value),
        _ => Err(de::Error::custom(
            "Function version must be a canonical positive uint64",
        )),
    }
}

/// A positive, finite per-call deadline reported by the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(transparent)]
pub struct RowTimeoutSeconds(f64);

impl Eq for RowTimeoutSeconds {}

impl RowTimeoutSeconds {
    fn get(self) -> f64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for RowTimeoutSeconds {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let seconds = f64::deserialize(deserializer)?;
        if !seconds.is_finite() || seconds <= 0.0 {
            return Err(de::Error::custom(
                "row_timeout_seconds must be positive and finite",
            ));
        }
        Ok(Self(seconds))
    }
}

// Function inspection includes this build setting alongside the SDK's authored
// runtime spec. Keep it on the readback model so registration keeps its own wire shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestedPythonRuntime {
    spec: PythonRuntimeSpec,
    index_url: Option<String>,
}

impl<'de> Deserialize<'de> for RequestedPythonRuntime {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let document = Value::deserialize(deserializer)?;
        let index_url = document
            .pointer("/environment/build/index_url")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let spec: PythonRuntimeSpec =
            serde_json::from_value(document).map_err(de::Error::custom)?;
        let index_url = spec.environment().and(index_url);
        Ok(Self { spec, index_url })
    }
}

impl Serialize for RequestedPythonRuntime {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let Some(index_url) = &self.index_url else {
            return self.spec.serialize(serializer);
        };
        let mut document = serde_json::to_value(&self.spec).map_err(serde::ser::Error::custom)?;
        document["environment"]["build"] = serde_json::json!({"index_url": index_url});
        document.serialize(serializer)
    }
}

/// One immutable Function object revision and its executable artifact.
///
/// The Function is named by its parts, `name` and `namespace_path`, the way a
/// [`SecretReference`](crate::secrets::SecretReference) names a Secret.
///
/// Unknown top-level fields from newer servers are accepted for forward
/// decoding, but they are not part of this value and are omitted from
/// canonical JSON. Known fields retain their complete values, while unknown
/// fields inside the open [`FunctionImage::descriptor`] JSON object remain
/// available. Single-platform measurements use `resolved_environment`;
/// multiarchitecture measurements use `resolved_environments`, keyed by OCI
/// `os/architecture`, without flattening the platforms.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionVersion {
    name: String,
    /// The namespace holding the Function. Empty is the root, and is absent
    /// from the wire, as a [`SecretReference`](crate::secrets::SecretReference)
    /// omits it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    namespace_path: Vec<String>,
    object_id: String,
    location: String,
    #[serde(deserialize_with = "deserialize_object_version")]
    version: String,
    image: FunctionImage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    git_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime_digest: Option<String>,
    signature: FunctionSignature,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    secret_bindings: Vec<SecretBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_storage: Option<Value>,
    /// When this version was created, in milliseconds since the epoch.
    created_at_millis: i64,
    metadata: BTreeMap<String, String>,
    disabled: bool,
    /// Operator-defined GPU class declared at registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gpu_class: Option<String>,
    /// Default maximum rows in one callable batch.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_batch_size"
    )]
    batch_size: Option<u32>,
    /// Default maximum concurrent user-code calls per logical execution.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_max_concurrency"
    )]
    max_concurrency: Option<u32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_total_cpu_millis"
    )]
    total_cpu_millis: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_total_memory_bytes"
    )]
    total_memory_bytes: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_total_gpu_count"
    )]
    total_gpu_count: Option<u32>,
    /// Per-call deadline in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    row_timeout_seconds: Option<RowTimeoutSeconds>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_inline_init_timeout"
    )]
    inline_init_timeout_seconds: Option<u32>,
    /// Result-stability value declared at registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result_stability: Option<String>,
    /// The runtime requested at registration, with submitted lock bytes omitted.
    ///
    /// This is a specification, not the measured installation. Compare it with
    /// [`Self::resolved_environment`] when the caller needs actual package
    /// versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime: Option<RequestedPythonRuntime>,
    /// Actual installed distributions, provenance, and registration warnings.
    ///
    /// This is the single-platform compatibility field. `None` on a
    /// multiarchitecture version is expected; use
    /// [`Self::resolved_environments`] for its per-platform measurements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resolved_environment: Option<ResolvedEnvironment>,
    /// Measurements for a multiarchitecture image, keyed by OCI
    /// `os/architecture`.
    ///
    /// Unmeasured platforms are absent. An empty map is unknown, not an
    /// aggregate of packages from the available platforms. Single-platform
    /// images use [`Self::resolved_environment`] instead.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    resolved_environments: BTreeMap<String, ResolvedEnvironment>,
}

impl FunctionVersion {
    pub fn object_id(&self) -> &str {
        &self.object_id
    }
    pub fn location(&self) -> &str {
        &self.location
    }
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }
    pub fn disabled(&self) -> bool {
        self.disabled
    }
    pub fn reference(&self) -> FunctionVersionRef {
        FunctionVersionRef {
            name: self.name.clone(),
            namespace_path: self.namespace_path.clone(),
            object_id: self.object_id.clone(),
            location: self.location.clone(),
            version: self.version.clone(),
            manifest_digest: self.image.manifest_digest.clone(),
        }
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn namespace_path(&self) -> &[String] {
        &self.namespace_path
    }
    pub fn version(&self) -> &str {
        &self.version
    }
    pub fn image(&self) -> &FunctionImage {
        &self.image
    }

    /// The Git object ID supplied at registration, if known.
    /// Registering identical content can update or clear it without changing the version.
    pub fn git_commit(&self) -> Option<&str> {
        self.git_commit.as_deref()
    }

    /// Digest of the registered source artifact, when provided by the server.
    ///
    /// Compare this with [`FunctionArtifactRequest::digest`] to identify matching
    /// source, independently of the built image's manifest digest. It excludes
    /// dependencies, environment variables, Python version, and GPU settings;
    /// matching source alone does not establish that a version can be reused.
    ///
    /// ```
    /// use lancedb::function::{FunctionArtifactRequest, FunctionVersion};
    ///
    /// fn has_same_source(version: &FunctionVersion, artifact: &FunctionArtifactRequest) -> bool {
    ///     version.source_digest() == Some(artifact.digest.as_str())
    /// }
    /// ```
    pub fn source_digest(&self) -> Option<&str> {
        self.source_digest.as_deref()
    }

    /// Digest of canonical runtime inputs, when provided by the server.
    ///
    /// Compare it with the digest of a locally authored runtime. The runtime
    /// projection on this version can omit inputs needed to reproduce the digest.
    /// A missing digest cannot establish that a local runtime matches. Reusing a
    /// version also requires matching its source and other registration inputs.
    pub fn runtime_digest(&self) -> Option<&str> {
        self.runtime_digest.as_deref()
    }

    /// Storage Integration and input scope pinned to this version.
    pub fn input_storage(&self) -> Option<&Value> {
        self.input_storage.as_ref()
    }

    /// Operator-defined GPU class declared at registration.
    pub fn gpu_class(&self) -> Option<&str> {
        self.gpu_class.as_deref()
    }

    /// Default total CPU budget for executions of this pinned Function.
    pub fn total_cpu_millis(&self) -> Option<u64> {
        self.total_cpu_millis
    }

    /// Default total memory budget for executions of this pinned Function.
    pub fn total_memory_bytes(&self) -> Option<u64> {
        self.total_memory_bytes
    }

    /// Default aggregate GPU budget, independent of the per-worker device count.
    pub fn total_gpu_count(&self) -> Option<u32> {
        self.total_gpu_count
    }

    /// Default maximum rows in one callable batch, when declared.
    pub fn batch_size(&self) -> Option<u32> {
        self.batch_size
    }

    /// Default maximum concurrent user-code calls, when declared.
    pub fn max_concurrency(&self) -> Option<u32> {
        self.max_concurrency
    }

    /// Per-call deadline in seconds, when declared.
    pub fn row_timeout_seconds(&self) -> Option<f64> {
        self.row_timeout_seconds.map(RowTimeoutSeconds::get)
    }

    /// Cold initialization deadline for inline Python calls, if declared.
    /// Enterprise uses 1200 seconds when the version omits this setting.
    pub fn inline_init_timeout_seconds(&self) -> Option<u32> {
        self.inline_init_timeout_seconds
    }

    /// Result-stability value declared at registration, when present.
    pub fn result_stability(&self) -> Option<&str> {
        self.result_stability.as_deref()
    }

    /// Runtime metadata requested at registration and exposed by the server.
    ///
    /// This view can omit input needed to reproduce [`Self::runtime_digest`].
    /// Read the explicit primary package index with [`Self::requested_index_url`],
    /// and inspect installed distributions with [`Self::resolved_environment`].
    pub fn runtime(&self) -> Option<&PythonRuntimeSpec> {
        self.runtime.as_ref().map(|runtime| &runtime.spec)
    }

    /// Explicit primary package index URL requested for this Function version.
    ///
    /// An absent value can still accompany extra indexes, other sources, or
    /// service defaults. For build provenance, see [`ResolvedEnvironmentProvenance`].
    pub fn requested_index_url(&self) -> Option<&str> {
        self.runtime.as_ref()?.index_url.as_deref()
    }

    /// Actual installed distributions and registration warnings for a
    /// single-platform image, when measured by the server.
    ///
    /// `None` is unknown, not an empty environment. Package versions are
    /// retained verbatim, including local labels such as `+cu130`; `source`
    /// remains absent when the producer did not retain it.
    pub fn resolved_environment(&self) -> Option<&ResolvedEnvironment> {
        self.resolved_environment.as_ref()
    }

    /// Per-platform measurements for a multiarchitecture image, keyed by OCI
    /// `os/architecture`.
    ///
    /// The map is returned without flattening or synthesis. A missing platform
    /// means its measurement is unknown; an empty environment value is a
    /// measured empty environment and is retained. Single-platform images use
    /// [`Self::resolved_environment`] instead.
    pub fn resolved_environments(&self) -> &BTreeMap<String, ResolvedEnvironment> {
        &self.resolved_environments
    }

    pub fn signature(&self) -> &FunctionSignature {
        &self.signature
    }

    /// Declared environment variable name to the Secret each one resolves.
    ///
    /// Bindings are part of this version's identity; the credentials behind
    /// them are not, and resolve at execution. Rotating a bound Secret
    /// therefore changes what the same version runs with, and no value has a
    /// field in this model.
    pub fn secret_bindings(&self) -> &[SecretBinding] {
        &self.secret_bindings
    }

    /// When this version was created, in milliseconds since the epoch.
    pub fn created_at_millis(&self) -> i64 {
        self.created_at_millis
    }
}

impl_json!(FunctionVersion);

/// Encoded artifact bytes uploaded with a Function registration request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionArtifactContent {
    /// Encoding of `data`. V1 Python authoring uses `base64`.
    pub encoding: String,
    pub data: String,
}

/// Internal execution adapter selected for a Python callable artifact.
///
/// This is part of the executor request envelope, not the user-facing Function
/// authoring mode. For version 1, the executor selects vectorized execution
/// when every callable parameter is annotated as `pyarrow.Array`; it passes one
/// Arrow array per declared input and requires an Arrow array matching the
/// declared output. Other callables are invoked row by row. Both modes use the
/// same internal adapter kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PythonAdapterSpec {
    pub kind: String,
    pub version: u32,
}

/// Python artifact uploaded while registering a Function.
///
/// Unlike [`FunctionArtifact`], which is the durable artifact identity
/// returned by the catalog, this request value contains the encoded source
/// bytes that Sophon must durably bake before publishing a FunctionVersion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionArtifactRequest {
    pub kind: String,
    pub digest: String,
    pub entrypoint: String,
    pub content: FunctionArtifactContent,
    pub adapter: PythonAdapterSpec,
}

pub fn deserialize_batch_size<'de, D>(deserializer: D) -> std::result::Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<u32>::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("batch_size: {error}")))?;
    validate_batch_size_value(value).map_err(de::Error::custom)?;
    Ok(value)
}

pub fn deserialize_row_timeout<'de, D>(deserializer: D) -> std::result::Result<Option<f64>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<f64>::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("row_timeout_seconds: {error}")))?;
    validate_row_timeout_value(value).map_err(de::Error::custom)?;
    Ok(value)
}

pub fn deserialize_total_cpu_millis<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<u64>::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("total_cpu_millis: {error}")))?;
    if value == Some(0) {
        return Err(de::Error::custom("total_cpu_millis must be positive"));
    }
    Ok(value)
}

pub fn deserialize_total_memory_bytes<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<u64>::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("total_memory_bytes: {error}")))?;
    if value == Some(0) {
        return Err(de::Error::custom("total_memory_bytes must be positive"));
    }
    Ok(value)
}

pub fn deserialize_total_gpu_count<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<u32>::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("total_gpu_count: {error}")))
}

pub fn deserialize_max_concurrency<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<u32>::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("max_concurrency: {error}")))?;
    validate_max_concurrency_value(value).map_err(de::Error::custom)?;
    Ok(value)
}

pub fn validate_batch_size_value(value: Option<u32>) -> std::result::Result<(), &'static str> {
    if value == Some(0) {
        return Err("batch_size must be between 1 and u32::MAX");
    }
    Ok(())
}

pub fn validate_max_concurrency_value(value: Option<u32>) -> std::result::Result<(), &'static str> {
    if value == Some(0) {
        return Err("max_concurrency must be between 1 and u32::MAX");
    }
    Ok(())
}

pub fn validate_row_timeout_value(value: Option<f64>) -> std::result::Result<(), &'static str> {
    if value.is_some_and(|seconds| !seconds.is_finite() || seconds <= 0.0) {
        return Err("row_timeout_seconds must be positive and finite");
    }
    Ok(())
}

pub fn is_false(value: &bool) -> bool {
    !*value
}

/// How a Function result depends on the call inputs and execution context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FunctionResultStability {
    /// A result may vary across calls with the same inputs and context.
    PerCall,
    /// The same inputs and execution context produce the same result.
    InputAndContext,
}

/// Stable request envelope for remote immutable Function registration.
///
/// Credential values deliberately have no field here. The only secret-shaped
/// thing a client sends is `secret_bindings`: the name of a Secret the
/// database already holds, which Sophon resolves inside the remote runtime.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunctionRegistrationRequest {
    /// Preserve an existing named Function version instead of registering a new one.
    #[serde(default, skip_serializing_if = "is_false")]
    pub exist_ok: bool,
    /// Default retries of failed user-code calls. Enterprise only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<FunctionRetryPolicy>,
    pub name: String,
    pub artifact: FunctionArtifactRequest,
    pub signature: FunctionSignature,
    #[serde(deserialize_with = "deserialize_registration_runtime")]
    pub runtime: PythonRuntimeSpec,
    /// Maximum rows in one execution batch; the executor may use fewer.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_batch_size"
    )]
    pub batch_size: Option<u32>,
    /// Default maximum concurrent user-code calls for each logical execution
    /// of this Function version. Omission leaves the current behavior
    /// unchanged.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_max_concurrency"
    )]
    pub max_concurrency: Option<u32>,
    /// Default total CPU capacity for one execution, in millicores.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_total_cpu_millis"
    )]
    pub total_cpu_millis: Option<u64>,
    /// Default total memory for one execution, in bytes.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_total_memory_bytes"
    )]
    pub total_memory_bytes: Option<u64>,
    /// Default total GPUs across one execution's workers.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_total_gpu_count"
    )]
    pub total_gpu_count: Option<u32>,
    /// Deadline for each Python call, in seconds: one row for scalar Functions
    /// and one batch for vectorized Functions. It does not govern Function
    /// initialization.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_row_timeout"
    )]
    pub row_timeout_seconds: Option<f64>,
    /// Declared environment variable name to the Secret it binds. A binding is
    /// a reference: whether the Secret exists is answered when a column is
    /// declared against this version, not here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_bindings: Vec<SecretBinding>,
    /// AWS role Storage Integration used for read-only input object access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_integration: Option<String>,
    /// Optional S3 directory (ending in `/`) or exact object URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_integration_scope: Option<String>,
    /// Optional key ARN for SSE-KMS input objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_integration_kms_key_arn: Option<String>,
    /// Model snapshots prepared by the service before user code runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<HuggingFaceModel>,
    /// Ask the service to resolve a fresh environment lock for this request
    /// instead of reusing the published version's lock. Omitted when false.
    #[serde(default, skip_serializing_if = "is_false")]
    pub refresh_lock: bool,
}

pub fn deserialize_registration_runtime<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<PythonRuntimeSpec, D::Error> {
    let document = Value::deserialize(deserializer)?;
    match document.pointer("/environment/build") {
        None | Some(Value::Null) => {}
        Some(Value::Object(build)) if build.is_empty() => {}
        Some(_) => {
            return Err(de::Error::custom(
                "runtime.environment.build is unsupported in typed Function registration",
            ));
        }
    }
    serde_json::from_value(document).map_err(de::Error::custom)
}

pub(crate) fn validate_inline_init_timeout(seconds: u32) -> Result<()> {
    if !(1..=1200).contains(&seconds) {
        return Err(Error::InvalidInput {
            message: "inline_init_timeout_seconds must be an integer between 1 and 1200".into(),
        });
    }
    Ok(())
}

fn deserialize_inline_init_timeout<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<u32>::deserialize(deserializer)
        .map_err(|error| de::Error::custom(format!("inline_init_timeout_seconds: {error}")))?;
    if let Some(seconds) = value {
        validate_inline_init_timeout(seconds).map_err(de::Error::custom)?;
    }
    Ok(value)
}

/// Optional settings for a Function registration.
///
/// ```
/// use lancedb::function::FunctionRegistrationOptions;
/// let mut options = FunctionRegistrationOptions::default();
/// options.inline_init_timeout_seconds = Some(90);
/// ```
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct FunctionRegistrationOptions {
    /// Cold initialization deadline for inline Python calls (1 to 1200 seconds).
    /// Defaults to 1200 on Enterprise. Independent of queue, row and refresh timeouts.
    #[serde(deserialize_with = "deserialize_inline_init_timeout")]
    pub inline_init_timeout_seconds: Option<u32>,
    /// Optional 40- or 64-digit hexadecimal Git object ID for provenance.
    /// Sent separately from the inputs that determine the Function version.
    pub git_commit: Option<String>,
    /// Stability declaration for the registered Function result.
    pub result_stability: Option<FunctionResultStability>,
    /// Version default for platform-managed error classification.
    pub error_classification: Option<FunctionErrorClassification>,
}

/// Lock documents supplied with a checkout Function through a language binding.
#[doc(hidden)]
#[derive(Clone, Serialize)]
pub struct FunctionCheckoutLock {
    pub pyproject_toml: String,
    pub uv_lock: String,
}

impl FunctionRegistrationRequest {
    /// Decode a registration request supplied by an SDK language binding.
    /// Nonempty environment build settings are rejected by this typed API.
    pub fn from_json(json: &str) -> Result<Self> {
        from_json(json)
    }

    /// Decode a language binding request and its optional stability declaration.
    #[doc(hidden)]
    pub fn from_json_with_result_stability(
        json: &str,
    ) -> Result<(Self, Option<FunctionResultStability>)> {
        let (request, options) = Self::from_json_with_options(json)?;
        if options.inline_init_timeout_seconds.is_some() {
            return Err(Error::InvalidInput {
                message: "inline_init_timeout_seconds requires registration options".into(),
            });
        }
        if options.git_commit.is_some() {
            return Err(Error::InvalidInput {
                message: "git_commit requires registration options".into(),
            });
        }
        if options.error_classification.is_some() {
            return Err(Error::InvalidInput {
                message: "error_classification requires registration options".into(),
            });
        }
        Ok((request, options.result_stability))
    }

    /// Decode a registration request and its optional version settings.
    pub fn from_json_with_options(json: &str) -> Result<(Self, FunctionRegistrationOptions)> {
        #[derive(Deserialize)]
        struct AuthoredRequest {
            #[serde(flatten)]
            request: FunctionRegistrationRequest,
            #[serde(flatten)]
            options: FunctionRegistrationOptions,
        }

        let AuthoredRequest { request, options } = from_json(json)?;
        if let Some(classification) = &options.error_classification {
            classification.validate_options(request.retry_policy.is_some())?;
        }
        Ok((request, options))
    }

    /// Encode the known client contract with bytewise-sorted JSON keys.
    pub fn to_canonical_json(&self) -> Result<String> {
        self.validate()?;
        canonical_json(self)
    }

    /// Reject explicit execution controls that cannot be submitted safely.
    pub fn validate(&self) -> Result<()> {
        let invalid_input = |message: &'static str| Error::InvalidInput {
            message: message.to_string(),
        };
        if self.total_cpu_millis == Some(0) || self.total_memory_bytes == Some(0) {
            return Err(invalid_input(
                "total_cpu_millis and total_memory_bytes must be positive integers",
            ));
        }
        validate_batch_size_value(self.batch_size).map_err(invalid_input)?;
        validate_max_concurrency_value(self.max_concurrency).map_err(invalid_input)?;
        validate_row_timeout_value(self.row_timeout_seconds).map_err(invalid_input)?;
        if self.storage_integration.is_none()
            && (self.storage_integration_scope.is_some()
                || self.storage_integration_kms_key_arn.is_some())
        {
            return Err(invalid_input(
                "storage_integration_scope and storage_integration_kms_key_arn require storage_integration",
            ));
        }
        if let Some(policy) = &self.retry_policy {
            policy.validate()?;
        }
        Ok(())
    }
}

/// Exact FunctionVersion reference embedded in applications and bindings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionVersionRef {
    pub name: String,
    /// The namespace holding the Function; empty is the root and is absent
    /// from the wire.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub namespace_path: Vec<String>,
    pub object_id: String,
    pub location: String,
    #[serde(deserialize_with = "deserialize_object_version")]
    pub version: String,
    pub manifest_digest: String,
}

/// Parameter binding in a FunctionApplication.
///
/// `kind` remains open until Python authoring is added in Slice 2. Slice 1
/// freezes JSON integers, strings, booleans, nulls, arrays, and objects as
/// canonical literal values. Floating-point literals are rejected until a
/// language-neutral numeric representation is defined.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApplicationInput {
    pub parameter: String,
    pub kind: String,
    pub value: Value,
}

/// Pre-declaration application of an exact FunctionVersion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunctionApplication {
    function: FunctionVersionRef,
    inputs: Vec<ApplicationInput>,
    output: FunctionOutput,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    columns: BTreeMap<String, String>,
    /// Initialization values for this binding, by initialization field name.
    /// The service validates them against the Function's initialization
    /// schema and persists the resulting Arrow row in the binding; this JSON
    /// is transport only and never hashed into an identity, so floating-point
    /// values are accepted here.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    initialization: BTreeMap<String, Value>,
    #[serde(default, flatten, skip_serializing)]
    unknown_fields: BTreeMap<String, Value>,
    #[serde(default, skip)]
    unknown_nested_fields: bool,
}

impl FunctionApplication {
    pub fn function(&self) -> &FunctionVersionRef {
        &self.function
    }

    pub fn inputs(&self) -> &[ApplicationInput] {
        &self.inputs
    }

    pub fn output(&self) -> &FunctionOutput {
        &self.output
    }

    pub fn columns(&self) -> &BTreeMap<String, String> {
        &self.columns
    }

    /// Initialization values supplied by this application, by field name.
    pub fn initialization(&self) -> &BTreeMap<String, Value> {
        &self.initialization
    }
    /// Whether a newer writer attached application fields this client cannot
    /// validate. Such applications remain readable but must not be declared.
    pub fn has_unknown_fields(&self) -> bool {
        !self.unknown_fields.is_empty() || self.unknown_nested_fields
    }

    /// Decode a remote application after validating the Slice 1 literal domain.
    pub fn from_json(json: &str) -> Result<Self> {
        let value: Value = from_json(json)?;
        let has_unknown_nested_fields = application_has_unknown_nested_fields(&value);
        let mut application: Self = serde_json::from_value(value).map_err(invalid_json)?;
        application.unknown_nested_fields = has_unknown_nested_fields;
        application
            .inputs
            .iter()
            .try_for_each(|input| validate_literal(&input.value))?;
        Ok(application)
    }

    /// Encode the application with bytewise-sorted JSON keys.
    pub fn to_canonical_json(&self) -> Result<String> {
        self.inputs
            .iter()
            .try_for_each(|input| validate_literal(&input.value))?;
        canonical_json(self)
    }
}

/// Stable table input bound to a registered parameter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputBinding {
    pub parameter: String,
    pub field_id: i32,
    pub field_path: String,
    pub arrow_type: String,
    pub nullable: bool,
}

/// Constant value bound to a Function parameter for every input row.
///
/// Values use the same canonical JSON domain as [`ApplicationInput`]. The
/// Enterprise service validates their types against the exact Function version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiteralInputBinding {
    /// Function parameter name, distinct from all column-bound parameters.
    pub parameter: String,
    /// Immutable canonical JSON value.
    pub value: Value,
}

/// A parameter bound to a SQL expression over the table's columns. Its Arrow
/// field is the one of the same name in the binding's `input_schema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpressionInputBinding {
    pub parameter: String,
    /// SQL a refresh plans against the table schema.
    pub expression: String,
    /// Canonical paths of the columns the expression reads.
    pub columns: Vec<String>,
}

/// Ordered result-field to table-field mapping for a Function binding.
///
/// `nullable` describes the logical Function result. Physical computed-column
/// fields remain nullable while unassigned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputMapping {
    pub result_field: String,
    pub output_name: String,
    pub output_field_id: i32,
    pub output_ordinal: u32,
    pub arrow_type: String,
    pub nullable: bool,
}

/// Internal physical column preserving assignment of a nullable scalar result
/// or the parent validity of a flattened named-struct result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssignmentMapping {
    pub output_name: String,
    pub output_field_id: i32,
}

/// Immutable Function binding persisted by the Enterprise table service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionBinding {
    binding_id: String,
    function: FunctionVersionRef,
    inputs: Vec<InputBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    literal_inputs: Vec<LiteralInputBinding>,
    /// Parameters bound to expressions; `inputs` holds only column inputs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    expression_inputs: Vec<ExpressionInputBinding>,
    outputs: Vec<OutputMapping>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    assignment: Option<AssignmentMapping>,
    /// Exact Arrow schema presented to the Function, encoded with the Lance
    /// Namespace Arrow JSON representation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_schema: Option<Value>,
    /// Exact physical Arrow schema of the binding's table outputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_schema: Option<Value>,
    /// Standard base64 of the one-row Arrow IPC stream every instance of this
    /// binding is created with, already validated against the Function's
    /// initialization schema. Absent when the Function takes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    initialization: Option<String>,
}

impl FunctionBinding {
    pub fn binding_id(&self) -> &str {
        &self.binding_id
    }

    pub fn function(&self) -> &FunctionVersionRef {
        &self.function
    }

    pub fn inputs(&self) -> &[InputBinding] {
        &self.inputs
    }

    pub fn expression_inputs(&self) -> &[ExpressionInputBinding] {
        &self.expression_inputs
    }

    /// Every column path the binding reads: the column inputs as bound, then
    /// the columns only expression inputs read.
    pub fn input_columns(&self) -> Vec<String> {
        let mut columns = (self.inputs.iter())
            .map(|input| input.field_path.clone())
            .collect::<Vec<_>>();
        for path in (self.expression_inputs.iter()).flat_map(|input| &input.columns) {
            if !columns.contains(path) {
                columns.push(path.clone());
            }
        }
        columns
    }

    /// Constants supplied for every row; these are not table dependencies.
    pub fn literal_inputs(&self) -> &[LiteralInputBinding] {
        &self.literal_inputs
    }

    pub fn validate_inputs(&self) -> Result<()> {
        let mut parameters = std::collections::HashSet::new();
        for parameter in self
            .inputs
            .iter()
            .map(|input| &input.parameter)
            .chain(self.literal_inputs.iter().map(|input| &input.parameter))
            .chain(self.expression_inputs.iter().map(|input| &input.parameter))
        {
            if !parameters.insert(parameter) {
                return Err(invalid_json(format!(
                    "duplicate Function parameter '{parameter}'"
                )));
            }
        }
        self.literal_inputs
            .iter()
            .try_for_each(|input| validate_literal(&input.value))
    }

    pub fn outputs(&self) -> &[OutputMapping] {
        &self.outputs
    }

    pub fn assignment(&self) -> Option<&AssignmentMapping> {
        self.assignment.as_ref()
    }

    pub fn input_schema(&self) -> Option<&Value> {
        self.input_schema.as_ref()
    }

    pub fn output_schema(&self) -> Option<&Value> {
        self.output_schema.as_ref()
    }

    /// Base64 one-row Arrow IPC initialization stream, if the Function takes one.
    pub fn initialization(&self) -> Option<&str> {
        self.initialization.as_deref()
    }
}

impl FunctionBinding {
    /// Decode an immutable binding, validating its canonical input values.
    pub fn from_json(json: &str) -> Result<Self> {
        let binding: Self = from_json(json)?;
        binding.validate_inputs()?;
        Ok(binding)
    }

    /// Encode this binding without dropping its constant inputs.
    pub fn to_canonical_json(&self) -> Result<String> {
        self.validate_inputs()?;
        canonical_json(self)
    }
}

/// One byte-bounded size tier of a Function refresh plan.
///
/// A row belongs to the first tier whose `max_row_bytes` admits its total
/// descriptor payload size. The final tier has no upper bound and carries the
/// largest configured worker class.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionRefreshTier {
    /// Inclusive upper bound of the rows this tier admits. `None` on the last
    /// tier, which also serves rows larger than every configured class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_row_bytes: Option<u64>,
    /// Worker resource class selected for this tier.
    pub worker_class: String,
    /// Worker container memory limit for `worker_class`.
    pub worker_memory_bytes: u64,
    /// Logical UDF executor budget derived from the worker limit.
    pub executor_budget_bytes: u64,
    /// Byte target for one materialized Blob input batch on this tier.
    pub batch_bytes: u64,
    /// Rows assigned to this tier.
    pub rows: u64,
    /// Byte-bounded batches the assigned rows form at `batch_bytes`.
    pub batches: u64,
}

/// Descriptor-derived tier plan for one Function refresh.
///
/// The plan is computed from Blob descriptor sizes before any payload read. It
/// names the same worker classes the refresh supervisor uses for routing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionRefreshPlan {
    /// Worker class the supervisor starts ordinary work on.
    pub default_worker_class: String,
    /// Row cap supplied through the `batch_size` override, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u32>,
    /// Tiers ordered from the smallest to the largest worker class.
    pub tiers: Vec<FunctionRefreshTier>,
}

/// Stable terminal result of an expression-backed or Function-backed column
/// refresh [`crate::Job`].
///
/// LanceDB Embedded refresh jobs produce this value in process. LanceDB
/// Enterprise decodes the same value from the durable job's terminal payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshColumnResult {
    /// Grouped row failures, when the server reports them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub error_groups: Vec<FunctionErrorGroup>,
    /// Whether the grouped counts omit any failures.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub error_groups_truncated: bool,
    /// Rows assigned a value by this refresh.
    pub rows_assigned: u64,
    /// Rows whose computation failed.
    pub rows_failed: u64,
    /// Rows that still need a value when the job completes.
    pub rows_remaining: u64,
    /// Exact table version the refresh read.
    pub source_version: u64,
    /// Table version made visible by the refresh, when one was published.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_version: Option<u64>,
    /// Descriptor-derived tier plan, when the refresh is Function-backed and
    /// its inputs expose Blob descriptor sizes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<FunctionRefreshPlan>,
}

/// Which per-row errors [`crate::Table::function_errors`] lists. Every
/// filter is optional; the listing is table-addressed, so with none set it
/// covers every refresh of every column.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FunctionErrorsRequest {
    /// Include retained historical errors, including repaired rows.
    pub history: bool,
    /// Only errors recorded by this job.
    pub job_id: Option<String>,
    /// Only errors on this column.
    pub column: Option<String>,
    /// At most this many records; the server default is 10000 and its cap
    /// 100000. [`FunctionErrors::truncated`] says whether the cap was hit.
    pub limit: Option<usize>,
    /// Empty starts retained history for an exact job_id, including repaired rows.
    /// A returned token continues that history regardless of `history`.
    pub page_token: Option<String>,
}

impl FunctionErrorsRequest {
    /// Include retained historical records instead of current failures.
    pub fn history(mut self, history: bool) -> Self {
        self.history = history;
        self
    }
    /// A request with no filter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only errors recorded by `job_id`.
    pub fn job_id(mut self, job_id: impl Into<String>) -> Self {
        self.job_id = Some(job_id.into());
        self
    }

    /// Only errors on `column`.
    pub fn column(mut self, column: impl Into<String>) -> Self {
        self.column = Some(column.into());
        self
    }

    /// At most `limit` records.
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Start with an empty token, then continue using the response's token.
    /// Paging requires an exact job_id and a supporting backend.
    pub fn page_token(mut self, token: impl Into<String>) -> Self {
        self.page_token = Some(token.into());
        self
    }
}

/// One row a Function refresh skipped, as the server recorded it. The
/// message carries the input that failed, which is why reading errors needs
/// read access to the table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionErrorRecord {
    /// Earliest retained failure time for this current failure.
    #[serde(default)]
    pub first_seen_at_millis: Option<i64>,
    /// Most recent failure time.
    #[serde(default)]
    pub last_seen_at_millis: Option<i64>,
    /// Whether normal refreshes skip this row until explicitly retried.
    #[serde(default)]
    pub quarantined: bool,
    /// Source identities for a materialized-view Function invocation.
    #[serde(default)]
    pub input: Option<serde_json::Value>,
    /// Number of user-code calls for this failed invocation, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u32>,
    /// The refresh job that recorded the error.
    pub job_id: String,
    /// The fragment holding the row.
    pub fragment_id: u64,
    /// The row's offset within the fragment; `None` when the fragment's
    /// detail was capped and only the fragment summary remains.
    #[serde(default)]
    pub row_offset: Option<u32>,
    /// Stable row identity at the table version the refresh read.
    ///
    /// Present only when that version used stable row IDs. It remains valid
    /// across later compaction and rewrite, unlike `row_address`. `None` on
    /// legacy tables and on records written before the server reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_id: Option<u64>,
    /// Portable physical row address, `(fragment_id << 32) | row_offset`.
    ///
    /// `None` when the record covers a fragment rather than one row, or when
    /// an older server does not report row addresses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_address: Option<u64>,
    /// The column being computed.
    pub column: String,
    /// The Function that failed.
    pub function: String,
    /// The Function's version.
    pub function_version: String,
    /// The table version the refresh read.
    pub table_version: u64,
    /// The error's class, as the executor reported it.
    pub error_type: String,
    /// The error's text.
    pub error_message: String,
    /// User-code traceback, possibly truncated by the server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traceback: Option<String>,
    /// When the error was recorded, in milliseconds since the epoch.
    pub created_at_millis: i64,
}

/// A fragment whose per-row detail was capped: `rows_skipped` rows failed,
/// of which only `rows_recorded` have a [`FunctionErrorRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionErrorFragment {
    /// The refresh job that recorded the errors.
    pub job_id: String,
    /// The fragment.
    pub fragment_id: u64,
    /// Rows the refresh skipped in this fragment.
    pub rows_skipped: u64,
    /// Rows with a record of their own.
    pub rows_recorded: u64,
}

/// A table's per-row Function errors; see [`crate::Table::function_errors`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionErrors {
    /// Version of the server's current-failure, retry, upgrade, and quarantine contract.
    #[serde(default)]
    pub workflow_version: Option<u16>,
    /// Grouped causes for the returned records. Counts are bounded by the listing.
    #[serde(default)]
    pub error_groups: Vec<FunctionErrorGroup>,
    /// The recorded rows, newest job first.
    pub records: Vec<FunctionErrorRecord>,
    /// Fragments whose detail was capped.
    #[serde(default)]
    pub fragments: Vec<FunctionErrorFragment>,
    /// Whether the listing stopped at its limit.
    #[serde(default)]
    pub truncated: bool,
    /// Continue this exact job/filter, or `None` when a paged read is complete.
    /// Older servers and legacy non-paged reads omit this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_token: Option<String>,
}

/// Which existing rows to recompute when upgrading a Function column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FunctionRecompute {
    /// Recompute exactly the current failures.
    Failed,
    /// Recompute all live rows.
    All,
    /// Preserve existing values; new and changed rows use the new Function.
    None,
}

/// One cause in a Function failure listing or refresh result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionErrorGroup {
    pub column: String,
    pub error_type: String,
    pub error_message: String,
    pub rows_failed: u64,
}

/// Selection and state for explicitly quarantining or releasing failed rows.
#[derive(Debug, Clone, Serialize)]
pub struct FunctionQuarantineOptions {
    pub quarantined: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after_attempts: Option<u32>,
}

impl Default for FunctionQuarantineOptions {
    fn default() -> Self {
        Self {
            quarantined: true,
            job_id: None,
            error_type: None,
            after_attempts: None,
        }
    }
}

/// Select a table snapshot and the stable IDs to look up.
#[serde_with::serde_as]
#[derive(Debug, Clone, Default, Serialize)]
pub struct FunctionProvenanceOptions {
    /// Defaults to the table handle's read version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    /// Omit to read all live rows on a small table. An empty list selects no rows.
    #[serde_as(as = "Option<Vec<serde_with::DisplayFromStr>>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_ids: Option<Vec<u64>>,
}

pub use crate::table::function_provenance::{
    Attribution, Producer, Record as FunctionValueProvenance,
};

/// Complete answers for the selected rows, in request order.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionProvenance {
    pub records: Vec<FunctionValueProvenance>,
}

impl RefreshColumnResult {
    /// Deprecated compatibility alias for `rows_assigned`.
    pub fn rows_filled(&self) -> u64 {
        self.rows_assigned
    }

    /// Deprecated compatibility alias for `published_version`.
    pub fn version(&self) -> Option<u64> {
        self.published_version
    }
}

impl_json!(RefreshColumnResult);

#[cfg(test)]
mod refresh_result_tests {
    use super::{FunctionRefreshPlan, FunctionRefreshTier, RefreshColumnResult};

    fn result(plan: Option<FunctionRefreshPlan>) -> RefreshColumnResult {
        RefreshColumnResult {
            rows_assigned: 3,
            rows_failed: 0,
            rows_remaining: 0,
            source_version: 7,
            published_version: Some(8),
            plan,
            error_groups: Vec::new(),
            error_groups_truncated: false,
        }
    }

    #[test]
    fn absent_plan_stays_out_of_the_terminal_payload() {
        let encoded = serde_json::to_value(result(None)).unwrap();
        assert!(encoded.get("plan").is_none());
    }

    #[test]
    fn descriptor_plan_round_trips_through_the_terminal_payload() {
        let plan = FunctionRefreshPlan {
            default_worker_class: "medium".to_string(),
            batch_size: Some(1),
            tiers: vec![FunctionRefreshTier {
                max_row_bytes: None,
                worker_class: "large".to_string(),
                worker_memory_bytes: 16 << 30,
                executor_budget_bytes: 11 << 30,
                batch_bytes: 1 << 20,
                rows: 3,
                batches: 2,
            }],
        };
        let encoded = serde_json::to_value(result(Some(plan.clone()))).unwrap();
        let decoded: RefreshColumnResult = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.plan, Some(plan));
    }
}

#[cfg(test)]
mod conda_environment_tests {
    use super::{PythonEnvironmentSpec, PythonRuntimeSpec};
    use serde_json::Value;

    #[test]
    fn conda_channels_round_trip_and_pip_stays_bare() {
        let conda: PythonEnvironmentSpec = serde_json::from_str(
            r#"{"kind":"conda","packages":["numpy"],"channels":["conda-forge"]}"#,
        )
        .unwrap();
        assert_eq!(conda.channels, ["conda-forge"]);
        assert!(
            serde_json::to_string(&conda)
                .unwrap()
                .contains(r#""channels":["conda-forge"]"#)
        );

        let pip: PythonEnvironmentSpec =
            serde_json::from_str(r#"{"kind":"pip","packages":["numpy"]}"#).unwrap();
        assert!(!serde_json::to_string(&pip).unwrap().contains("channels"));
    }

    #[test]
    fn system_packages_round_trip_and_stay_absent_when_empty() {
        let apt: PythonEnvironmentSpec = serde_json::from_str(
            r#"{"kind":"pip","packages":["torchcodec"],"system_packages":["libavutil58"]}"#,
        )
        .unwrap();
        assert_eq!(apt.system_packages, ["libavutil58"]);
        assert!(
            serde_json::to_string(&apt)
                .unwrap()
                .contains(r#""system_packages":["libavutil58"]"#)
        );
        let pip: PythonEnvironmentSpec =
            serde_json::from_str(r#"{"kind":"pip","packages":["numpy"]}"#).unwrap();
        assert!(
            !serde_json::to_string(&pip)
                .unwrap()
                .contains("system_packages")
        );
    }

    #[test]
    fn gpu_python_runtime_marker_round_trips_and_validates() {
        let runtime: PythonRuntimeSpec = serde_json::from_str(
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":true}"#,
        )
        .unwrap();
        assert_eq!(runtime.kind(), "python_v2");
        assert!(runtime.requires_gpu());
        assert_eq!(
            super::canonical_json(&runtime).unwrap(),
            r#"{"environment":{"kind":"pip"},"gpu":true,"kind":"python_v2","python_version":"3.12"}"#
        );
        let runtime: PythonRuntimeSpec = serde_json::from_str(
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":true,"gpu_class":"a10g"}"#,
        )
        .unwrap();
        assert_eq!(runtime.gpu_class(), Some("a10g"));
        assert_eq!(
            super::canonical_json(&runtime).unwrap(),
            r#"{"environment":{"kind":"pip"},"gpu":true,"gpu_class":"a10g","kind":"python_v2","python_version":"3.12"}"#
        );
        let runtime: PythonRuntimeSpec = serde_json::from_str(
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":true,"gpu_class":"any","gpus_per_worker":2}"#,
        ).unwrap();
        assert_eq!(runtime.gpus_per_worker(), 2);
        assert_eq!(runtime.gpu_class(), Some("any"));
        let encoded = super::canonical_json(&runtime).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&encoded).unwrap()["gpus_per_worker"],
            2
        );
        for count in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!(true),
            serde_json::json!("2"),
            serde_json::json!(1.5),
            serde_json::json!(4294967296_u64),
        ] {
            let mut value: Value = serde_json::from_str(&encoded).unwrap();
            value["gpus_per_worker"] = count;
            assert!(serde_json::from_value::<PythonRuntimeSpec>(value).is_err());
        }

        for invalid in [
            r#"{"kind":"python","python_version":"3.12","environment":{"kind":"pip"},"gpu":true}"#,
            r#"{"kind":"python","python_version":"3.12","environment":{"kind":"pip"},"gpu_class":"a10g"}"#,
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"}}"#,
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":1}"#,
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":false}"#,
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":"true"}"#,
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":"H100"}"#,
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":true,"gpu_class":"H100"}"#,
            r#"{"kind":"python_v2","python_version":"3.12","environment":{"kind":"pip"},"gpu":true,"gpu_class":"-bad"}"#,
        ] {
            assert!(serde_json::from_str::<PythonRuntimeSpec>(invalid).is_err());
        }
    }

    #[test]
    fn unknown_runtime_discards_payload_before_known_field_validation() {
        for encoded in [
            r#"{"kind":"python_v3","gpu":{"model":"H100"}}"#,
            r#"{"kind":"python_v3","resources":[]}"#,
            r#"{"kind":"python_v3","python_version":3.15,"environment":{"kind":[]}}"#,
        ] {
            let runtime: PythonRuntimeSpec = serde_json::from_str(encoded).unwrap();
            assert_eq!(runtime.kind(), "python_v3");
            assert_eq!(
                super::canonical_json(&runtime).unwrap(),
                r#"{"kind":"python_v3"}"#
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn function_version_preserves_runtime_digest() {
        const VERSION: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_version.canonical.json"
        );
        let mut document: Value = serde_json::from_str(VERSION).unwrap();
        let legacy = FunctionVersion::from_json(VERSION).unwrap();
        assert_eq!(legacy.runtime_digest(), None);
        assert_eq!(legacy.to_canonical_json().unwrap(), VERSION.trim_end());
        for digest in [Value::Null, serde_json::json!("sha256:runtime-inputs")] {
            document["runtime_digest"] = digest.clone();
            let version = FunctionVersion::from_json(&document.to_string()).unwrap();
            assert_eq!(version.runtime_digest(), digest.as_str());
            let encoded = version.to_canonical_json().unwrap();
            let encoded_value: Value = serde_json::from_str(&encoded).unwrap();
            if digest.is_null() {
                assert!(encoded_value.get("runtime_digest").is_none());
            } else {
                assert_eq!(encoded_value["runtime_digest"], digest);
            }
            assert_eq!(FunctionVersion::from_json(&encoded).unwrap(), version);
        }
    }

    #[test]
    fn function_version_preserves_source_digest() {
        const VERSION: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_version.canonical.json"
        );
        let mut document: Value = serde_json::from_str(VERSION).unwrap();
        let legacy = FunctionVersion::from_json(VERSION).unwrap();
        assert_eq!(legacy.source_digest(), None);
        assert_eq!(legacy.to_canonical_json().unwrap(), VERSION.trim_end());

        for digest in [Value::Null, serde_json::json!("sha256:source-artifact")] {
            document["source_digest"] = digest.clone();
            let version = FunctionVersion::from_json(&document.to_string()).unwrap();
            assert_eq!(version.source_digest(), digest.as_str());
            assert_eq!(version.image(), legacy.image());
            let encoded = version.to_canonical_json().unwrap();
            let encoded_value: Value = serde_json::from_str(&encoded).unwrap();
            if digest.is_null() {
                assert!(encoded_value.get("source_digest").is_none());
            } else {
                assert_eq!(encoded_value["source_digest"], digest);
            }
            assert_eq!(FunctionVersion::from_json(&encoded).unwrap(), version);
        }

        document["gpu_class"] = serde_json::json!("a10g");
        let version = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert_eq!(version.gpu_class(), Some("a10g"));
        let encoded: Value = serde_json::from_str(&version.to_canonical_json().unwrap()).unwrap();
        assert_eq!(encoded["gpu_class"], "a10g");

        document["max_concurrency"] = serde_json::json!(4);
        let version = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert_eq!(version.max_concurrency(), Some(4));
        let encoded: Value = serde_json::from_str(&version.to_canonical_json().unwrap()).unwrap();
        assert_eq!(encoded["max_concurrency"], 4);

        document["max_concurrency"] = serde_json::json!(0);
        assert!(FunctionVersion::from_json(&document.to_string()).is_err());
    }

    #[test]
    fn function_version_exposes_the_explicit_primary_index() {
        const VERSION: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_version.canonical.json"
        );
        const PRIMARY: &str = "https://primary.example/simple/";
        const EXTRA: &str = "https://extra.example/simple/";
        const DIGEST: &str = "sha256:requested-runtime";
        let mut document: Value = serde_json::from_str(VERSION).unwrap();
        document["runtime"] = serde_json::json!({
            "kind": "python",
            "python_version": "3.12",
            "environment": {"kind": "pip", "packages": ["example==1.0"]},
        });
        document["runtime_digest"] = serde_json::json!(DIGEST);
        document["resolved_environment"] = serde_json::json!({
            "packages": [],
            "provenance": {"configured_index_urls": [EXTRA]},
        });

        let legacy = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert_eq!(legacy.requested_index_url(), None);
        let legacy_json = legacy.to_canonical_json().unwrap();
        for (build, index) in [
            (Value::Null, None),
            (serde_json::json!({}), None),
            (serde_json::json!({"extra_index_urls": [EXTRA]}), None),
            (serde_json::json!({"index_url": 1}), None),
            (serde_json::json!("invalid-build"), None),
            (
                serde_json::json!({"index_url": PRIMARY, "extra_index_urls": [EXTRA]}),
                Some(PRIMARY),
            ),
        ] {
            document["runtime"]["environment"]["build"] = build;
            let version = FunctionVersion::from_json(&document.to_string()).unwrap();
            assert_eq!(version.requested_index_url(), index);
            assert_eq!(version.runtime_digest(), Some(DIGEST));
            let canonical = version.to_canonical_json().unwrap();
            if let Some(index) = index {
                let mut expected: Value = serde_json::from_str(&legacy_json).unwrap();
                expected["runtime"]["environment"]["build"] =
                    serde_json::json!({"index_url": index});
                assert_eq!(serde_json::from_str::<Value>(&canonical).unwrap(), expected);
            } else {
                assert_eq!(canonical, legacy_json);
            }
            assert_eq!(FunctionVersion::from_json(&canonical).unwrap(), version);
        }
    }

    #[test]
    fn typed_registration_rejects_environment_build_settings() {
        const REQUEST: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_registration_request.json"
        );
        let mut document: Value = serde_json::from_str(REQUEST).unwrap();
        let expected = FunctionRegistrationRequest::from_json(REQUEST).unwrap();
        for build in [Value::Null, serde_json::json!({})] {
            document["runtime"]["environment"]["build"] = build;
            assert_eq!(
                FunctionRegistrationRequest::from_json(&document.to_string()).unwrap(),
                expected
            );
        }
        for build in [
            serde_json::json!({"index_url": "https://primary.example/simple/"}),
            serde_json::json!({"extra_index_urls": ["https://extra.example/simple/"]}),
            serde_json::json!("invalid-build"),
        ] {
            document["runtime"]["environment"]["build"] = build;
            let error = FunctionRegistrationRequest::from_json(&document.to_string()).unwrap_err();
            assert!(error.to_string().contains(
                "runtime.environment.build is unsupported in typed Function registration"
            ));
        }
    }

    #[test]
    fn registration_preserves_explicit_input_storage_and_omits_legacy_fields() {
        const REQUEST: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_registration_request.json"
        );
        let mut document: Value = serde_json::from_str(REQUEST).unwrap();
        let request = FunctionRegistrationRequest::from_json(REQUEST).unwrap();
        let canonical: Value = serde_json::from_str(&request.to_canonical_json().unwrap()).unwrap();
        assert!(canonical.get("storage_integration").is_none());
        assert!(canonical.get("storage_integration_scope").is_none());
        document["storage_integration_scope"] = serde_json::json!("s3://example-input/frame.bin");
        let incomplete = FunctionRegistrationRequest::from_json(&document.to_string()).unwrap();
        assert!(incomplete.validate().is_err());
        document["storage_integration"] = serde_json::json!("input_objects");
        document["storage_integration_kms_key_arn"] = serde_json::json!(
            "arn:aws:kms:us-east-1:111122223333:key/1c19cc12-2059-4d39-8719-5874f7ac0562"
        );
        let request = FunctionRegistrationRequest::from_json(&document.to_string()).unwrap();
        let canonical: Value = serde_json::from_str(&request.to_canonical_json().unwrap()).unwrap();
        for field in [
            "storage_integration",
            "storage_integration_scope",
            "storage_integration_kms_key_arn",
        ] {
            assert_eq!(canonical[field], document[field]);
        }
    }

    #[test]
    fn function_version_preserves_requested_and_resolved_environments() {
        const VERSION: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_version.canonical.json"
        );
        let mut document: Value = serde_json::from_str(VERSION).unwrap();
        let legacy = FunctionVersion::from_json(VERSION).unwrap();
        assert!(legacy.runtime().is_none());
        assert!(legacy.resolved_environment().is_none());
        assert!(legacy.resolved_environments().is_empty());

        document["runtime"] = serde_json::json!({
            "kind": "python",
            "python_version": "3.12",
            "environment": {
                "kind": "pip",
                "packages": ["vllm==0.11.0"]
            }
        });
        document["resolved_environment"] = serde_json::json!({
            "packages": [
                {
                    "name": "torch",
                    "version": "2.9.0+cu130",
                    "source": "https://packages.example/simple"
                },
                {
                    "name": "transformers",
                    "version": "4.57.1"
                }
            ],
            "provenance": {
                "configured_index_urls": ["https://packages.example/simple"],
                "configured_find_links": ["https://downloads.example/wheels"],
                "resolved_indexes": ["https://packages.example/simple"],
                "cuda_toolkit": "12.8",
                "torch_version": "torch==2.9.0+cu130"
            },
            "warnings": [
                "transformers resolved to transformers==4.57.1 but is not pinned exactly; add transformers==4.57.1 to pin it."
            ]
        });

        let version = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert_eq!(version.runtime().unwrap().kind(), "python");
        assert!(version.resolved_environments().is_empty());
        let resolved = version.resolved_environment().unwrap();
        assert_eq!(resolved.packages[0].version, "2.9.0+cu130");
        assert_eq!(
            resolved.packages[0].source.as_deref(),
            Some("https://packages.example/simple")
        );
        assert_eq!(resolved.packages[1].source, None);
        assert_eq!(
            resolved
                .provenance
                .as_ref()
                .unwrap()
                .torch_version
                .as_deref(),
            Some("torch==2.9.0+cu130")
        );
        assert_eq!(resolved.warnings.len(), 1);

        let encoded = version.to_canonical_json().unwrap();
        let encoded_value: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(
            encoded_value["resolved_environment"]["packages"][0]["version"],
            "2.9.0+cu130"
        );
        assert!(
            encoded_value["resolved_environment"]["packages"][1]
                .get("source")
                .is_none()
        );
        assert_eq!(FunctionVersion::from_json(&encoded).unwrap(), version);

        document["resolved_environment"] = serde_json::json!({"warnings": []});
        assert!(FunctionVersion::from_json(&document.to_string()).is_err());
    }

    #[test]
    fn function_version_preserves_resolved_environments_by_platform() {
        const VERSION: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_version.canonical.json"
        );
        let mut document: Value = serde_json::from_str(VERSION).unwrap();
        document["runtime"] = serde_json::json!({
            "kind": "python",
            "python_version": "3.12",
            "environment": {
                "kind": "pip",
                "packages": ["vllm==0.11.0"]
            }
        });
        document["resolved_environments"] = serde_json::json!({
            "linux/amd64": {
                "packages": [
                    {"name": "torch", "version": "2.9.0+cu130"}
                ],
                "warnings": ["amd64 measurement"]
            },
            "linux/arm64": {
                "packages": [],
                "warnings": ["arm64 measurement"]
            }
        });

        let version = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert!(version.resolved_environment().is_none());
        let environments = version.resolved_environments();
        assert_eq!(environments.len(), 2);
        assert_eq!(
            environments["linux/amd64"].packages[0].version,
            "2.9.0+cu130"
        );
        assert!(environments["linux/arm64"].packages.is_empty());
        assert_eq!(environments["linux/arm64"].warnings, ["arm64 measurement"]);

        let encoded = version.to_canonical_json().unwrap();
        let encoded_value: Value = serde_json::from_str(&encoded).unwrap();
        assert!(encoded_value.get("resolved_environment").is_none());
        assert_eq!(
            encoded_value["resolved_environments"]["linux/amd64"]["packages"][0]["version"],
            "2.9.0+cu130"
        );
        assert_eq!(
            encoded_value["resolved_environments"]["linux/arm64"]["packages"],
            serde_json::json!([])
        );
        assert_eq!(FunctionVersion::from_json(&encoded).unwrap(), version);

        document["resolved_environments"]
            .as_object_mut()
            .unwrap()
            .remove("linux/arm64");
        let missing_platform = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert!(
            !missing_platform
                .resolved_environments()
                .contains_key("linux/arm64")
        );

        document["resolved_environments"] = serde_json::json!({});
        let empty_map = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert!(empty_map.resolved_environments().is_empty());
        assert!(
            !empty_map
                .to_canonical_json()
                .unwrap()
                .contains("resolved_environments")
        );

        document["resolved_environments"] = serde_json::json!({
            "linux/amd64": {"warnings": []}
        });
        assert!(FunctionVersion::from_json(&document.to_string()).is_err());
    }

    #[test]
    fn blob_reader_access_survives_signature_round_trip() {
        let parameter: FunctionParameter = serde_json::from_value(serde_json::json!({
            "name": "video", "arrow_type": "blob_v2", "nullable": false,
            "blob_access": "reader"
        }))
        .unwrap();
        assert_eq!(parameter.blob_access, Some(BlobAccess::Reader));
        assert_eq!(
            serde_json::to_value(parameter).unwrap()["blob_access"],
            "reader"
        );
    }

    /// Canonical form is what the FunctionVersion hash is taken over, so key
    /// order must come from the keys and not from however serde happened to
    /// emit them. Nesting is included because the sort is recursive.
    #[test]
    fn canonical_json_sorts_keys_at_every_depth() {
        let value = serde_json::json!({
            "runtime": {"kind": "python", "env": {"B": "2", "A": "1"}},
            "artifact": {"digest": "sha256:x"},
            "name": "embed",
        });
        let mut out = String::new();
        write_canonical_json(&value, &mut out).expect("canonical JSON");

        assert_eq!(
            out,
            r#"{"artifact":{"digest":"sha256:x"},"name":"embed","runtime":{"env":{"A":"1","B":"2"},"kind":"python"}}"#
        );
    }

    /// A Function is named by its parts, and a root one states no namespace.
    #[test]
    fn function_version_carries_its_namespace_as_a_separate_field() {
        const VERSION: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_version.canonical.json"
        );
        let root = FunctionVersion::from_json(VERSION).unwrap();
        assert!(root.namespace_path().is_empty());
        assert_eq!(root.to_canonical_json().unwrap(), VERSION.trim_end());

        let mut document: Value = serde_json::from_str(VERSION).unwrap();
        document["namespace_path"] = serde_json::json!(["analytics", "features"]);
        let nested = FunctionVersion::from_json(&document.to_string()).unwrap();
        assert_eq!(nested.name(), "embed");
        assert_eq!(nested.namespace_path(), ["analytics", "features"]);
        let reference = nested.reference();
        assert_eq!(reference.name, "embed");
        assert_eq!(reference.namespace_path, ["analytics", "features"]);
        let reference: Value = serde_json::to_value(&reference).unwrap();
        assert_eq!(
            reference["namespace_path"],
            serde_json::json!(["analytics", "features"])
        );
        let root_reference = serde_json::to_value(root.reference()).unwrap();
        assert!(root_reference.get("namespace_path").is_none());

        // An application carrying the namespace is not from a newer contract.
        let application = serde_json::json!({
            "function": reference,
            "inputs": [],
            "output": serde_json::to_value(nested.signature().output.clone()).unwrap(),
        });
        let application = FunctionApplication::from_json(&application.to_string()).unwrap();
        assert!(!application.has_unknown_fields());
        assert_eq!(
            application.function().namespace_path,
            ["analytics", "features"]
        );
    }

    /// Arrays are ordered by the caller, so canonicalization must leave them
    /// alone -- sorting them would change what a signature means.
    #[test]
    fn canonical_json_preserves_array_order() {
        let value = serde_json::json!({"inputs": ["b", "a", "c"]});
        let mut out = String::new();
        write_canonical_json(&value, &mut out).expect("canonical JSON");

        assert_eq!(out, r#"{"inputs":["b","a","c"]}"#);
    }

    /// A float has no single canonical spelling, so two clients could hash the
    /// same literal differently. Rejected at any depth rather than rounded.
    #[test]
    fn validate_literal_rejects_floats_at_any_depth() {
        for value in [
            serde_json::json!(1.5),
            serde_json::json!([1, [2, 3.5]]),
            serde_json::json!({"a": {"b": 0.25}}),
        ] {
            let error = validate_literal(&value).expect_err("floats are not canonical");
            assert!(
                error.to_string().contains("floating-point"),
                "unexpected error: {error}"
            );
        }

        for value in [
            serde_json::json!(1),
            serde_json::json!("1.5"),
            serde_json::json!([1, {"a": true}]),
            serde_json::json!(null),
        ] {
            validate_literal(&value).expect("non-float literals are canonical");
        }
    }

    /// A Function without initialization keeps its pre-initialization wire
    /// form, so existing signatures and applications encode byte-identically.
    #[test]
    fn empty_initialization_is_omitted_from_the_wire() {
        let signature: FunctionSignature = serde_json::from_str(
            r#"{"inputs":[{"name":"x","arrow_type":"int64","nullable":true}],"output":{"kind":"scalar","arrow_type":"int64","nullable":false}}"#,
        )
        .unwrap();
        assert!(signature.initialization.is_empty());
        assert!(
            !canonical_json(&signature)
                .unwrap()
                .contains("initialization")
        );

        let signature: FunctionSignature = serde_json::from_str(
            r#"{"inputs":[],"output":{"kind":"scalar","arrow_type":"int64","nullable":false},"initialization":[{"name":"factor","arrow_type":"float64","nullable":false}]}"#,
        )
        .unwrap();
        assert_eq!(signature.initialization[0].name, "factor");
        assert!(
            canonical_json(&signature)
                .unwrap()
                .contains(r#""initialization":[{"#)
        );
    }

    #[test]
    fn fixed_initialization_survives_registration_and_version_readback() {
        let fixed = serde_json::json!([
            {"field": {"name": "scale", "arrow_type": "float64", "nullable": false}, "value": 0.5},
            {"field": {"name": "bias", "arrow_type": "int64", "nullable": true}, "value": null}
        ]);
        let mut request: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_registration_request.json"
        ))
        .unwrap();
        request["signature"]["fixed_initialization"] = fixed.clone();
        let (typed, _) =
            FunctionRegistrationRequest::from_json_with_result_stability(&request.to_string())
                .unwrap();
        let wire: Value = serde_json::from_str(&typed.to_canonical_json().unwrap()).unwrap();
        assert_eq!(wire["signature"]["fixed_initialization"], fixed);

        let mut version: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_version.canonical.json"
        ))
        .unwrap();
        version["signature"]["fixed_initialization"] = fixed;
        let read = FunctionVersion::from_json(&version.to_string()).unwrap();
        assert_eq!(
            read.signature().fixed_initialization,
            typed.signature.fixed_initialization
        );
        assert!(read.signature().initialization.is_empty());
    }

    #[test]
    fn registration_options_preserve_classification_and_reject_legacy_conflicts() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_registration_request.json"
        ))
        .unwrap();
        body["error_classification"] = serde_json::json!({
            "non_retryable": [{"exception_type": "builtins.ValueError"}]
        });
        body["result_stability"] = serde_json::json!("per_call");
        let (request, options) =
            FunctionRegistrationRequest::from_json_with_options(&body.to_string()).unwrap();
        let rules = options.error_classification.unwrap();
        assert_eq!(
            rules.non_retryable,
            [FunctionErrorRule::exception_type("builtins.ValueError")]
        );
        assert_eq!(
            options.result_stability,
            Some(FunctionResultStability::PerCall)
        );
        assert!(request.retry_policy.is_none());
        body["retry_policy"] = serde_json::json!({"transient": true});
        assert!(FunctionRegistrationRequest::from_json_with_options(&body.to_string()).is_err());
    }

    /// Initialization values are transport JSON, validated and re-encoded as
    /// Arrow by the service, so floats are accepted there while column-input
    /// literals keep the Slice 1 domain.
    #[test]
    fn application_initialization_accepts_floats() {
        let application = FunctionApplication::from_json(
            r#"{"function":{"name":"scale","object_id":"o","location":"l","version":"1","manifest_digest":"sha256:x"},"inputs":[{"parameter":"x","kind":"column","value":{"path":"x"}}],"output":{"kind":"scalar","arrow_type":"float64","nullable":false},"initialization":{"factor":2.5,"label":"fast"}}"#,
        )
        .unwrap();
        assert!(!application.has_unknown_fields());
        assert_eq!(
            application.initialization()["factor"],
            serde_json::json!(2.5)
        );
        let encoded = application.to_canonical_json().unwrap();
        assert!(encoded.contains(r#""initialization":{"factor":2.5,"label":"fast"}"#));
    }

    #[test]
    fn binding_initialization_round_trips() {
        let binding = FunctionBinding::from_json(
            r#"{"binding_id":"fb_1","function":{"name":"scale","object_id":"o","location":"l","version":"1","manifest_digest":"sha256:x"},"inputs":[],"outputs":[],"initialization":"QUJD"}"#,
        )
        .unwrap();
        assert_eq!(binding.initialization(), Some("QUJD"));
        assert!(
            binding
                .to_canonical_json()
                .unwrap()
                .ends_with(r#""initialization":"QUJD","inputs":[],"outputs":[]}"#)
        );
    }

    #[test]
    fn bindings_without_expression_inputs_encode_as_before() {
        const BINDING: &str = include_str!(
            "../tests/fixtures/first_class_functions/v1/remote_function_binding.canonical.json"
        );
        let binding = FunctionBinding::from_json(BINDING).unwrap();
        assert!(binding.expression_inputs().is_empty());
        assert_eq!(binding.input_columns(), ["title", "body"]);
        assert_eq!(binding.to_canonical_json().unwrap(), BINDING.trim_end());
    }

    #[test]
    fn binding_expression_inputs_round_trip() {
        const BINDING: &str = r#"{"binding_id":"fb_1","expression_inputs":[{"columns":["recording","t_start"],"expression":"mcap_messages(recording, '/imu', t_start, t_start + 3)","parameter":"messages"}],"function":{"location":"l","manifest_digest":"sha256:x","name":"pose","object_id":"o","version":"1"},"inputs":[{"arrow_type":"int64","field_id":-1,"field_path":"t_start","nullable":false,"parameter":"start"}],"outputs":[]}"#;
        let binding = FunctionBinding::from_json(BINDING).unwrap();
        assert_eq!(binding.expression_inputs()[0].parameter, "messages");
        assert_eq!(binding.input_columns(), ["t_start", "recording"]);
        assert_eq!(binding.to_canonical_json().unwrap(), BINDING);
    }

    /// Unknown keys are how a newer server's payload reaches an older client,
    /// so the check has to be exact about which level it is looking at.
    #[test]
    fn has_unknown_keys_only_inspects_the_level_it_is_given() {
        let value = serde_json::json!({"name": "embed", "version": "fv_1"});
        assert!(!has_unknown_keys(&value, &["name", "version"]));
        assert!(has_unknown_keys(&value, &["name"]));

        // A nested unknown is not this level's business.
        let nested = serde_json::json!({"name": {"unexpected": 1}});
        assert!(!has_unknown_keys(&nested, &["name"]));

        // A non-object has no keys to be unknown.
        assert!(!has_unknown_keys(&serde_json::json!("embed"), &["name"]));
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Computed columns.
//!
//! A computed column is defined by a rule rather than by values supplied at
//! write time. Declaring one commits the column carrying that rule in field
//! metadata but no data, so the cost does not scale with the table; a later
//! refresh fills the rows.
//!
//! The rule is tagged by kind ([`ComputedColumnKind`]) because kinds differ in
//! where the column's type and inputs come from. A SQL expression determines
//! its inputs and physical result type. A direct projection of a Blob v2 field
//! also inherits that field's semantic type while execution continues to use
//! `LargeBinary`. A kind resolved through a registry cannot be typed without
//! consulting it.
//! Registered Functions use an exact remote version plus a schema-level
//! Function binding; unknown newer kinds remain readable and fail closed
//! before mutation.
//!
//! [`computed_columns`] and [`computed_column_from_field`] read declarations
//! back off a schema.

use futures::StreamExt;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema, SchemaRef};
use datafusion::execution::context::SessionContext;
use datafusion_common::{ScalarValue, tree_node::TreeNode};
use datafusion_expr::Expr;
use datafusion_physical_plan::PhysicalExpr;
use lance::dataset::NewColumnTransform;
use lance_arrow::{ARROW_EXT_NAME_KEY, BLOB_V2_EXT_NAME, FieldExt};
use lance_core::datatypes::{
    BLOB_V2_DESC_FIELD, BlobV2Layout, format_field_path_minimal, parse_field_path,
};
use lance_datafusion::planner::Planner;
use lance_namespace::models::{JsonArrowDataType, JsonArrowField, JsonArrowSchema};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(any(feature = "remote", test))]
use crate::function::FunctionApplication;
use crate::function::{FUNCTION_BLOB_V2_TYPE, FunctionBinding, OutputMapping};
use crate::materialized_view::without_declarations;
use crate::utils::resolve_arrow_field_path;
use crate::{Error, Result};

/// Field metadata key marking a column as computed. The value is `"true"`.
pub const COMPUTED_COLUMN_META_KEY: &str = "computed_column";

/// Field metadata key naming the kind of rule that defines the column.
pub const KIND_META_KEY: &str = "computed_column.kind";

/// Field metadata key holding the SQL expression that defines the column.
pub const EXPRESSION_META_KEY: &str = "computed_column.expression";

/// Field metadata key holding the column's inputs, as a JSON array of names.
pub const INPUTS_META_KEY: &str = "computed_column.inputs";

/// Field metadata key holding the id shared by SQL computed columns declared
/// as one output group: a refresh of any of them fills them all and publishes
/// them in one commit.
pub const OUTPUT_GROUP_META_KEY: &str = "computed_column.output_group";

/// Whether the server may automatically refresh this output.
pub const AUTO_REFRESH_ENABLED_META_KEY: &str = "computed_column.auto_refresh_enabled";
/// Minimum interval between successful automatic refreshes, in seconds.
pub const AUTO_REFRESH_INTERVAL_META_KEY: &str = "computed_column.auto_refresh_interval_seconds";
/// Scheduling settings persisted on each computed output. LanceDB Embedded
/// stores these settings; automatic scheduling requires LanceDB Enterprise.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ComputedColumnOptions {
    /// Permit automatic refresh. Manual refresh is always available.
    pub auto_refresh_enabled: bool,
    /// Minimum seconds after a successful refresh before another is eligible.
    /// When omitted, the server determines when to refresh.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_refresh_interval_seconds: Option<u64>,
    /// Default total CPU budget in millicores for manual and automatic refreshes.
    /// Requires a registered Function output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_cpu_millis: Option<u64>,
    /// Default total memory budget in bytes for manual and automatic refreshes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_memory_bytes: Option<u64>,
    /// Default total GPU budget for manual and automatic refreshes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_gpu_count: Option<u32>,
    /// GPU pool used by each Function worker unless overridden at refresh.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_class: Option<String>,
    /// Positive number of GPUs per worker, independent of the total budget.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_count: Option<u32>,
}

impl Default for ComputedColumnOptions {
    fn default() -> Self {
        Self {
            auto_refresh_enabled: true,
            auto_refresh_interval_seconds: None,
            total_cpu_millis: None,
            total_memory_bytes: None,
            total_gpu_count: None,
            gpu_class: None,
            gpu_count: None,
        }
    }
}

impl ComputedColumnOptions {
    pub fn has_resource_defaults(&self) -> bool {
        self.total_cpu_millis.is_some()
            || self.total_memory_bytes.is_some()
            || self.total_gpu_count.is_some()
            || self.gpu_class.is_some()
            || self.gpu_count.is_some()
    }

    /// Reject intervals that cannot be represented by the server scheduler.
    pub fn validate(&self) -> Result<()> {
        if self
            .auto_refresh_interval_seconds
            .is_some_and(|interval| interval == 0 || interval.checked_mul(1000).is_none())
        {
            return Err(Error::InvalidInput {
                message: "auto_refresh_interval_seconds must be a positive integer no greater than u64::MAX / 1000".into(),
            });
        }
        if self.total_cpu_millis == Some(0) || self.total_memory_bytes == Some(0) {
            return Err(Error::InvalidInput {
                message: "total_cpu_millis and total_memory_bytes must be positive integers".into(),
            });
        }
        if let Some(class) = &self.gpu_class {
            crate::function::validate_gpu_class_name(class)?;
        }
        if self.gpu_count == Some(0) {
            return Err(Error::InvalidInput {
                message: "gpu_count must be positive".into(),
            });
        }
        if self
            .gpu_count
            .zip(self.total_gpu_count)
            .is_some_and(|(per_worker, total)| per_worker > total)
            || (self.gpu_class.is_some() && self.total_gpu_count == Some(0))
        {
            return Err(Error::InvalidInput {
                message: "total_gpu_count cannot fit one Function worker".into(),
            });
        }
        Ok(())
    }

    /// Read scheduling settings, using defaults for omitted properties.
    pub fn from_metadata(metadata: &HashMap<String, String>) -> Result<Self> {
        let mut options = Self::default();
        if let Some(value) = metadata.get(AUTO_REFRESH_ENABLED_META_KEY) {
            options.auto_refresh_enabled = value.parse().map_err(|_| Error::InvalidInput {
                message: "auto_refresh_enabled must be true or false".into(),
            })?;
        }
        if let Some(value) = metadata.get(AUTO_REFRESH_INTERVAL_META_KEY) {
            options.auto_refresh_interval_seconds =
                Some(value.parse().map_err(|_| Error::InvalidInput {
                    message: "auto_refresh_interval_seconds must be a positive integer".into(),
                })?);
        }
        if let Some(value) = metadata.get("computed_column.total_cpu_millis") {
            options.total_cpu_millis = Some(value.parse().map_err(|_| Error::InvalidInput {
                message: "invalid total_cpu_millis".into(),
            })?);
        }
        if let Some(value) = metadata.get("computed_column.total_memory_bytes") {
            options.total_memory_bytes = Some(value.parse().map_err(|_| Error::InvalidInput {
                message: "invalid total_memory_bytes".into(),
            })?);
        }
        if let Some(value) = metadata.get("computed_column.total_gpu_count") {
            options.total_gpu_count = Some(value.parse().map_err(|_| Error::InvalidInput {
                message: "invalid total_gpu_count".into(),
            })?);
        }
        options.gpu_class = metadata.get("computed_column.gpu_class").cloned();
        options.gpu_count = metadata
            .get("computed_column.gpu_count")
            .map(|value| value.parse())
            .transpose()
            .map_err(|_| Error::InvalidInput {
                message: "invalid gpu_count".into(),
            })?;
        options.validate()?;
        Ok(options)
    }

    /// Attach validated settings to newly declared computed output fields.
    pub fn apply_to_schema(&self, schema: &ArrowSchema) -> Result<ArrowSchema> {
        self.validate()?;
        let option_metadata = self.metadata()?;
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                if computed_column_from_field(field).is_none()
                    || field
                        .metadata()
                        .get(FUNCTION_OUTPUT_ORDINAL_META_KEY)
                        .is_some_and(|ordinal| {
                            ordinal == &FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL.to_string()
                        })
                {
                    return field.clone();
                }
                let mut metadata = field.metadata().clone();
                metadata.extend(option_metadata.clone());
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            })
            .collect::<Vec<_>>();
        Ok(ArrowSchema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        ))
    }

    /// Field metadata values shared by native and server declaration paths.
    pub fn metadata(&self) -> Result<HashMap<String, String>> {
        let mut metadata = HashMap::from([(
            AUTO_REFRESH_ENABLED_META_KEY.into(),
            self.auto_refresh_enabled.to_string(),
        )]);
        if let Some(interval) = self.auto_refresh_interval_seconds {
            metadata.insert(AUTO_REFRESH_INTERVAL_META_KEY.into(), interval.to_string());
        }
        for (key, value) in [
            ("total_cpu_millis", self.total_cpu_millis),
            ("total_memory_bytes", self.total_memory_bytes),
            ("total_gpu_count", self.total_gpu_count.map(u64::from)),
        ] {
            if let Some(value) = value {
                metadata.insert(format!("computed_column.{key}"), value.to_string());
            }
        }
        if let Some(class) = &self.gpu_class {
            metadata.insert("computed_column.gpu_class".into(), class.clone());
        }
        if let Some(count) = self.gpu_count {
            metadata.insert("computed_column.gpu_count".into(), count.to_string());
        }
        Ok(metadata)
    }
}

/// `schema` with every field marked as a member of output group `group`.
///
/// A refresh computes every member from one snapshot, so no member may read
/// another: it would read the placeholder, not the new value.
pub(crate) fn with_output_group(schema: &ArrowSchema, group: &str) -> Result<ArrowSchema> {
    let members = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<HashSet<_>>();
    for declaration in computed_columns(schema) {
        if let Some(input) = declaration
            .inputs
            .iter()
            .find(|input| members.contains(root(input).as_str()))
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "'{}' reads '{input}', another column of the same output group; \
                     declare it separately",
                    declaration.name
                ),
            });
        }
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let mut metadata = field.metadata().clone();
            metadata.insert(KIND_META_KEY.into(), SQL_OUTPUT_KIND.into());
            metadata.insert(OUTPUT_GROUP_META_KEY.into(), group.into());
            Arc::new(field.as_ref().clone().with_metadata(metadata))
        })
        .collect::<Vec<_>>();
    Ok(ArrowSchema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ))
}

/// The SQL computed columns a refresh of `column` fills, in schema order:
/// every member of its output group, or `column` alone.
pub(crate) fn output_group_members(schema: &ArrowSchema, column: &str) -> Vec<String> {
    let group = schema
        .field_with_name(column)
        .ok()
        .and_then(computed_column_from_field)
        .and_then(|declaration| declaration.output_group);
    let Some(group) = group else {
        return vec![column.to_string()];
    };
    computed_columns(schema)
        .into_iter()
        .filter(|declaration| declaration.output_group.as_ref() == Some(&group))
        .map(|declaration| declaration.name)
        .collect()
}

/// Field metadata key holding the Function binding identity.
pub const FUNCTION_BINDING_ID_META_KEY: &str = "computed_column.function.binding_id";

/// Field metadata key holding this sibling's ordered Function output ordinal.
pub const FUNCTION_OUTPUT_ORDINAL_META_KEY: &str = "computed_column.function.output_ordinal";

/// Reserved Function output ordinal for an internal flattened-result
/// assignment column.
pub const FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL: u32 = u32::MAX;

/// Schema metadata key holding all immutable Function bindings.
pub const FUNCTION_BINDINGS_META_KEY: &str = "lancedb::function_bindings";

/// Version of the schema-level Function binding envelope.
pub const FUNCTION_BINDINGS_VERSION: u32 = 1;

/// Envelope version required when a Function binding contains constant inputs.
/// Older readers reject this version instead of dropping those inputs.
pub const FUNCTION_LITERAL_BINDINGS_VERSION: u32 = 2;

/// Envelope version required when a Function binding contains expression
/// inputs, for the same reason.
pub const FUNCTION_EXPRESSION_BINDINGS_VERSION: u32 = 3;

/// Field metadata key holding `{fragment id -> input signature}` as JSON,
/// recorded by the refresh that last computed each fragment. Outside the
/// declaration namespace on purpose: a declaration is immutable through
/// metadata edits, this is rewritten by every refresh. Seeded empty at
/// declaration, so a column is tracked from birth; a column without it was
/// declared before signatures existed.
pub const SOURCE_SIGNATURE_META_KEY: &str = "computed_refresh.source_signature";

/// Signatures of input-preserving rewrites whose retained Function outputs
/// are current but whose inserted rows still need their first computation.
/// A sidecar reference keeps this separate from completed freshness stamps.
pub const PENDING_FILL_SIGNATURE_META_KEY: &str = "computed_refresh.pending_fill_signature";

/// Field metadata key holding the definition digest a column was last
/// computed under. A change to it makes every row stale.
pub const DEFINITION_VERSION_META_KEY: &str = "computed_refresh.definition_version";

/// Field metadata key holding the table version the signature map describes:
/// where a refresh starts following compactions to carry freshness forward.
pub const RECORDED_AT_VERSION_META_KEY: &str = "computed_refresh.recorded_at_version";

/// Value of [`KIND_META_KEY`] for a column defined by a SQL expression.
pub const SQL_KIND: &str = "sql";

/// Value of [`KIND_META_KEY`] for a SQL column declared in an output group,
/// so that versions which cannot refresh the group together refuse it.
pub const SQL_OUTPUT_KIND: &str = "sql_output";

/// Value of [`KIND_META_KEY`] for a registered Function binding.
pub const FUNCTION_KIND: &str = "function";

/// Synthetic result identity used when the entire Function result maps to one
/// table column (scalar or struct-as-one-column).
pub const WHOLE_RESULT_FIELD: &str = "$value";

/// The rule that defines a computed column's values.
///
/// Non-exhaustive: a kind added later is an additive change, and a caller that
/// only handles the kinds it knows keeps compiling.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ComputedColumnKind {
    /// A SQL expression evaluated by DataFusion. It is the whole definition:
    /// the column's type and its inputs are both derived from it.
    Sql {
        /// The expression.
        expression: String,
    },
    /// One physical output in an immutable registered-Function
    /// binding. The full binding lives in schema metadata.
    Function {
        /// Shared immutable binding identity.
        binding_id: String,
        /// Position of this field in the binding's ordered sibling outputs.
        output_ordinal: u32,
    },
    /// A kind this version does not understand, written by a newer one.
    ///
    /// Reported rather than hidden so a caller can tell a column it cannot
    /// refresh apart from one that was never computed. Nothing produces this.
    Unrecognized {
        /// The kind as it was found in the metadata.
        kind: String,
    },
}

/// A computed column's declaration, as read back from field metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputedColumn {
    /// Name of the computed column.
    pub name: String,
    /// The rule that defines it.
    pub kind: ComputedColumnKind,
    /// Columns the rule reads, recorded at declaration time.
    ///
    /// Outside the kind because every kind has inputs and the consumers that
    /// use them -- refresh planning, dependency ordering -- do not care which
    /// kind produced them. Where they come from does differ, and that is
    /// settled at declaration: derived from a SQL expression, supplied by the
    /// caller for a kind that cannot be parsed.
    pub inputs: Vec<String>,
    /// The output group the column was declared in, if any: the columns
    /// carrying the same [`OUTPUT_GROUP_META_KEY`] refresh together.
    pub output_group: Option<String>,
}

/// Build the field metadata recording a SQL binding.
fn computed_column_metadata(expression: &str, inputs: &[String]) -> HashMap<String, String> {
    HashMap::from([
        (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
        (KIND_META_KEY.to_string(), SQL_KIND.to_string()),
        (EXPRESSION_META_KEY.to_string(), expression.to_string()),
        (
            INPUTS_META_KEY.to_string(),
            serde_json::to_string(inputs).unwrap_or_else(|_| "[]".to_string()),
        ),
        (SOURCE_SIGNATURE_META_KEY.to_string(), "{}".to_string()),
    ])
}

/// Build field metadata for one physical sibling of a Function binding.
pub fn function_computed_column_metadata(
    binding_id: &str,
    output_ordinal: u32,
    inputs: &[String],
) -> HashMap<String, String> {
    HashMap::from([
        (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
        (KIND_META_KEY.to_string(), FUNCTION_KIND.to_string()),
        (
            FUNCTION_BINDING_ID_META_KEY.to_string(),
            binding_id.to_string(),
        ),
        (
            FUNCTION_OUTPUT_ORDINAL_META_KEY.to_string(),
            output_ordinal.to_string(),
        ),
        (
            INPUTS_META_KEY.to_string(),
            serde_json::to_string(inputs).unwrap_or_else(|_| "[]".to_string()),
        ),
        (SOURCE_SIGNATURE_META_KEY.to_string(), "{}".to_string()),
    ])
}

#[derive(Debug, Serialize, Deserialize)]
struct FunctionBindingEnvelope {
    version: u32,
    bindings: Vec<Value>,
}

/// Encode immutable Function bindings for schema-level persistence.
pub fn function_bindings_metadata(bindings: &[FunctionBinding]) -> Result<String> {
    bindings
        .iter()
        .try_for_each(FunctionBinding::validate_inputs)?;
    let version = if bindings
        .iter()
        .any(|binding| !binding.expression_inputs().is_empty())
    {
        FUNCTION_EXPRESSION_BINDINGS_VERSION
    } else if bindings
        .iter()
        .any(|binding| !binding.literal_inputs().is_empty())
    {
        FUNCTION_LITERAL_BINDINGS_VERSION
    } else {
        FUNCTION_BINDINGS_VERSION
    };
    let bindings = bindings
        .iter()
        .map(serde_json::to_value)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| Error::InvalidInput {
            message: format!("invalid Function binding metadata: {e}"),
        })?;
    serde_json::to_string(&FunctionBindingEnvelope { version, bindings }).map_err(|e| {
        Error::InvalidInput {
            message: format!("invalid Function binding metadata: {e}"),
        }
    })
}

/// Decode known Function bindings without rewriting their raw schema
/// metadata. Unknown envelope versions fail closed.
pub fn function_bindings(schema: &ArrowSchema) -> Result<Vec<FunctionBinding>> {
    let Some(envelope) = function_binding_envelope(schema)? else {
        return Ok(Vec::new());
    };
    envelope
        .bindings
        .into_iter()
        .map(|binding| {
            let binding: FunctionBinding =
                serde_json::from_value(binding).map_err(|e| Error::InvalidInput {
                    message: format!("invalid Function binding metadata: {e}"),
                })?;
            binding.validate_inputs()?;
            Ok(binding)
        })
        .collect()
}

fn function_binding_envelope(schema: &ArrowSchema) -> Result<Option<FunctionBindingEnvelope>> {
    let Some(raw) = schema.metadata().get(FUNCTION_BINDINGS_META_KEY) else {
        return Ok(None);
    };
    let envelope: FunctionBindingEnvelope =
        serde_json::from_str(raw).map_err(|e| Error::InvalidInput {
            message: format!("invalid Function binding metadata: {e}"),
        })?;
    if !matches!(
        envelope.version,
        FUNCTION_BINDINGS_VERSION
            | FUNCTION_LITERAL_BINDINGS_VERSION
            | FUNCTION_EXPRESSION_BINDINGS_VERSION
    ) {
        return Err(Error::NotSupported {
            message: format!(
                "Function binding metadata version {} is not supported by this client",
                envelope.version
            ),
        });
    }
    let holds = |key: &str| {
        envelope.bindings.iter().any(|binding| {
            binding
                .get(key)
                .and_then(Value::as_array)
                .is_some_and(|inputs| !inputs.is_empty())
        })
    };
    if envelope.version < FUNCTION_LITERAL_BINDINGS_VERSION && holds("literal_inputs") {
        return Err(invalid_function(
            "literal Function bindings require metadata version 2",
        ));
    }
    if envelope.version < FUNCTION_EXPRESSION_BINDINGS_VERSION && holds("expression_inputs") {
        return Err(invalid_function(
            "expression Function bindings require metadata version 3",
        ));
    }
    Ok(Some(envelope))
}

/// Validate metadata before a schema mutation. Read-only access remains
/// possible for older datasets, while incomplete or newer contracts cannot be
/// silently rewritten by this client.
pub(crate) fn ensure_supported_function_metadata(schema: &ArrowSchema) -> Result<()> {
    let raw_bindings = function_binding_envelope(schema)?
        .map(|envelope| envelope.bindings)
        .unwrap_or_default();
    for value in &raw_bindings {
        ensure_known_binding_shape(value)?;
    }
    let bindings = raw_bindings
        .into_iter()
        .map(|binding| {
            serde_json::from_value(binding).map_err(|e| Error::InvalidInput {
                message: format!("invalid Function binding metadata: {e}"),
            })
        })
        .collect::<Result<Vec<FunctionBinding>>>()?;
    let mut binding_ids = BTreeSet::new();
    for binding in &bindings {
        binding.validate_inputs()?;
        if !binding_ids.insert(binding.binding_id().to_string()) {
            return Err(Error::InvalidInput {
                message: format!("duplicate Function binding '{}'", binding.binding_id()),
            });
        }
        if binding.outputs().is_empty() {
            return Err(Error::InvalidInput {
                message: format!("Function binding '{}' has no outputs", binding.binding_id()),
            });
        }
        if binding.function().name.is_empty() || binding.function().version.is_empty() {
            return Err(Error::InvalidInput {
                message: format!(
                    "Function binding '{}' has no exact version",
                    binding.binding_id()
                ),
            });
        }
        if binding.input_schema().is_none() || binding.output_schema().is_none() {
            return Err(Error::NotSupported {
                message: format!(
                    "Function binding '{}' does not contain exact Arrow schemas",
                    binding.binding_id()
                ),
            });
        }
        for (ordinal, output) in binding.outputs().iter().enumerate() {
            if output.output_ordinal != ordinal as u32 {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Function binding '{}' has non-canonical output ordinals",
                        binding.binding_id()
                    ),
                });
            }
        }
        ensure_binding_matches_schema(schema, binding)?;
    }

    let bindings_by_id = bindings
        .iter()
        .map(|binding| (binding.binding_id(), binding))
        .collect::<HashMap<_, _>>();
    let assignment_columns = bindings
        .iter()
        .filter_map(|binding| {
            binding
                .assignment()
                .map(|assignment| assignment.output_name.as_str())
        })
        .collect::<HashSet<_>>();
    for field in schema.fields() {
        // Assignment columns are server-owned bookkeeping, even when describe
        // includes them. Only user-visible outputs require reciprocal metadata.
        if assignment_columns.contains(field.name().as_str())
            || field
                .metadata()
                .get(COMPUTED_COLUMN_META_KEY)
                .map(String::as_str)
                != Some("true")
        {
            continue;
        }
        match computed_column_from_field(field) {
            Some(ComputedColumn {
                kind:
                    ComputedColumnKind::Function {
                        binding_id,
                        output_ordinal,
                    },
                ..
            }) => {
                let binding =
                    bindings_by_id
                        .get(binding_id.as_str())
                        .ok_or_else(|| Error::InvalidInput {
                            message: format!(
                                "Function output '{}' references missing binding '{}'",
                                field.name(),
                                binding_id
                            ),
                        })?;
                let destination = if output_ordinal == FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL {
                    binding
                        .assignment()
                        .map(|assignment| assignment.output_name.as_str())
                } else {
                    binding
                        .outputs()
                        .get(output_ordinal as usize)
                        .map(|output| output.output_name.as_str())
                }
                .ok_or_else(|| Error::InvalidInput {
                    message: format!(
                        "Function output '{}' has invalid ordinal {}",
                        field.name(),
                        output_ordinal
                    ),
                })?;
                if destination != field.name().as_str() {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Function output '{}' does not match binding destination '{}'",
                            field.name(),
                            destination
                        ),
                    });
                }
            }
            Some(ComputedColumn {
                kind: ComputedColumnKind::Sql { .. },
                ..
            }) => {}
            Some(ComputedColumn {
                kind: ComputedColumnKind::Unrecognized { kind },
                ..
            }) => {
                return Err(Error::NotSupported {
                    message: format!(
                        "computed column '{}' uses unsupported kind '{}'",
                        field.name(),
                        kind
                    ),
                });
            }
            None => {
                return Err(Error::InvalidInput {
                    message: format!(
                        "computed column '{}' has incomplete declaration metadata",
                        field.name()
                    ),
                });
            }
        }
    }
    ensure_computed_inputs_acyclic(schema, &bindings)
}

/// Strict Function-metadata validation for enabling RTE/WAL on a table.
///
/// [`ensure_supported_function_metadata`] intentionally skips physical
/// assignment columns and strips the assignment entry from persisted
/// `output_schema` so read/describe paths stay compatible with server responses
/// that hide internal bookkeeping columns. Enabling RTE requires every
/// binding's physical assignment column AND persisted `output_schema` to match
/// the exact server write-path contract so `enable_rte` never admits a table
/// whose subsequent WAL writes fail binding validation.
pub(crate) fn ensure_rte_function_metadata(schema: &ArrowSchema) -> Result<()> {
    ensure_supported_function_metadata(schema)?;
    let bindings = function_bindings(schema)?;
    let bindings_by_id = bindings
        .iter()
        .map(|binding| (binding.binding_id(), binding))
        .collect::<HashMap<_, _>>();

    for binding in &bindings {
        let bid = binding.binding_id();
        let in_paths = binding.input_columns();
        let out_names = binding
            .outputs()
            .iter()
            .map(|output| output.output_name.as_str())
            .collect::<HashSet<_>>();
        let all_null = binding.outputs().iter().all(|output| output.nullable);
        let expanded = binding
            .outputs()
            .iter()
            .all(|output| output.result_field != WHOLE_RESULT_FIELD);
        let whole =
            binding.outputs().len() == 1 && binding.outputs()[0].result_field == WHOLE_RESULT_FIELD;
        if binding.assignment().is_none() && all_null && (expanded || whole) {
            return Err(Error::InvalidInput {
                message: format!("nullable Function binding '{bid}' has no assignment column"),
            });
        }

        let mut expected_output_fields = Vec::with_capacity(
            binding.outputs().len() + usize::from(binding.assignment().is_some()),
        );
        for output in binding.outputs() {
            expected_output_fields.push(function_output_field(
                &output.output_name,
                true,
                &output.arrow_type,
            )?);
        }

        if let Some(assignment) = binding.assignment() {
            let col = assignment.output_name.as_str();
            if out_names.contains(col) {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Function binding '{bid}' assignment column '{col}' duplicates an output"
                    ),
                });
            }
            let field = schema
                .field_with_name(col)
                .map_err(|_| Error::InvalidInput {
                    message: format!(
                        "Function binding '{bid}' assignment column '{col}' is missing from table schema"
                    ),
                })?;
            if !field.is_nullable() || field.data_type() != &DataType::Boolean {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Function binding '{bid}' assignment column '{col}' must be a nullable Boolean column"
                    ),
                });
            }
            if field
                .metadata()
                .get(COMPUTED_COLUMN_META_KEY)
                .map(String::as_str)
                != Some("true")
            {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Function binding '{bid}' assignment column '{col}' is not managed"
                    ),
                });
            }
            let decl = computed_column_from_field(field).ok_or_else(|| Error::InvalidInput {
                message: format!(
                    "Function binding '{bid}' assignment column '{col}' has incomplete declaration metadata"
                ),
            })?;
            if decl.inputs != in_paths
                || decl.kind
                    != (ComputedColumnKind::Function {
                        binding_id: bid.to_string(),
                        output_ordinal: FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                    })
            {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Function assignment column '{col}' no longer matches binding '{bid}'"
                    ),
                });
            }
            expected_output_fields.push(function_output_field(col, true, "bool")?);
        }

        if !json_output_schema_matches(binding.output_schema(), &expected_output_fields)? {
            return Err(Error::InvalidInput {
                message: format!(
                    "Function binding '{bid}' output schema does not match its physical outputs and assignment column"
                ),
            });
        }
    }

    for field in schema.fields() {
        if let Some(ComputedColumn {
            kind:
                ComputedColumnKind::Function {
                    binding_id,
                    output_ordinal,
                },
            ..
        }) = computed_column_from_field(field)
            && output_ordinal == FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL
        {
            let expected = bindings_by_id
                .get(binding_id.as_str())
                .and_then(|binding| binding.assignment())
                .map(|assignment| assignment.output_name.as_str());
            if expected != Some(field.name().as_str()) {
                return Err(Error::InvalidInput {
                    message: format!(
                        "Function assignment column '{}' does not match binding '{}'",
                        field.name(),
                        binding_id
                    ),
                });
            }
        }
    }

    Ok(())
}

/// Refuse `operation` only when a path in `touched` names a column a Function
/// binding depends on: an input's root, an output, or the assignment column.
/// A binding stores those columns' exact Arrow fields, so editing one strands it.
pub(crate) fn ensure_not_function_bound<S: AsRef<str>>(
    schema: &ArrowSchema,
    operation: &str,
    touched: impl IntoIterator<Item = S>,
) -> Result<()> {
    ensure_supported_function_metadata(schema)?;
    ensure_not_bound_by(&function_bindings(schema)?, operation, touched)
}

/// [`ensure_not_function_bound`] against an explicit set of bindings, for a
/// caller that is retiring some of the schema's own in the same operation and
/// must be checked against what survives it.
pub(crate) fn ensure_not_bound_by<S: AsRef<str>>(
    bindings: &[FunctionBinding],
    operation: &str,
    touched: impl IntoIterator<Item = S>,
) -> Result<()> {
    let protected = protected_roots(bindings)?;
    if protected.is_empty() {
        return Ok(());
    }
    for path in touched {
        let column = field_root(path.as_ref())?;
        if protected.contains(&column) {
            return Err(Error::InvalidInput {
                message: format!(
                    "{operation} of '{column}' is not supported: a Function binding reads or \
                     writes it"
                ),
            });
        }
    }
    Ok(())
}

/// Every column `bindings` depend on, inputs taken at their root.
fn protected_roots(bindings: &[FunctionBinding]) -> Result<BTreeSet<String>> {
    let mut protected = BTreeSet::new();
    for binding in bindings {
        for path in binding.input_columns() {
            protected.insert(field_root(&path)?);
        }
        protected.extend(
            binding
                .outputs()
                .iter()
                .map(|output| output.output_name.clone()),
        );
        protected.extend(
            binding
                .assignment()
                .map(|assignment| assignment.output_name.clone()),
        );
    }
    Ok(protected)
}

/// What a drop must do besides removing columns, so that the Function
/// bindings it covers are retired rather than stranded.
#[derive(Debug, Default)]
pub struct FunctionUnbinding {
    /// The bindings the drop leaves in place. Later columns in the same
    /// operation are checked against these, not against the schema's.
    pub retained: Vec<FunctionBinding>,
    /// Assignment columns of the retired bindings that the caller did not
    /// name. Internal bookkeeping columns, so the drop adds them itself.
    pub assignment_columns: Vec<String>,
    /// Columns whose `computed_column.*` declaration metadata the unbind
    /// commit clears.
    pub cleared_columns: Vec<String>,
    /// The new value of [`FUNCTION_BINDINGS_META_KEY`]; `None` deletes it.
    pub bindings_metadata: Option<String>,
}

impl FunctionUnbinding {
    /// True when the drop retires nothing and is an ordinary column drop.
    pub fn is_noop(&self) -> bool {
        self.cleared_columns.is_empty()
    }

    /// Refuse `operation` on a path that a binding surviving this drop still
    /// reads or writes. The retired ones no longer protect anything.
    pub fn ensure_retained_unaffected<S: AsRef<str>>(
        &self,
        operation: &str,
        touched: impl IntoIterator<Item = S>,
    ) -> Result<()> {
        ensure_not_bound_by(&self.retained, operation, touched)
    }
}

/// Plan the retirement of every Function binding whose outputs `columns`
/// covers.
///
/// Naming one output of a binding means naming all of them: the outputs of
/// one Function are written by one refresh in one commit, so a binding that
/// kept some of them would have no coherent shape to write. A partial drop is
/// refused and names the siblings that are missing.
pub fn plan_function_unbinding(
    schema: &ArrowSchema,
    columns: &[&str],
) -> Result<FunctionUnbinding> {
    ensure_supported_function_metadata(schema)?;
    let named = columns
        .iter()
        .map(|column| whole_column(column))
        .collect::<Result<Vec<Option<String>>>>()?
        .into_iter()
        .flatten()
        .collect::<BTreeSet<String>>();

    let mut plan = FunctionUnbinding::default();
    for binding in function_bindings(schema)? {
        let outputs = binding
            .outputs()
            .iter()
            .map(|output| output.output_name.clone())
            .collect::<Vec<_>>();
        let Some(dropped) = outputs.iter().find(|name| named.contains(name.as_str())) else {
            plan.retained.push(binding);
            continue;
        };
        let missing = outputs
            .iter()
            .filter(|name| !named.contains(name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(Error::InvalidInput {
                message: format!(
                    "dropping Function output '{dropped}' must drop every output of its \
                     binding; the same request must also name {}",
                    missing.join(", ")
                ),
            });
        }
        plan.cleared_columns.extend(outputs);
        if let Some(assignment) = binding.assignment() {
            plan.cleared_columns.push(assignment.output_name.clone());
            if !named.contains(assignment.output_name.as_str()) {
                plan.assignment_columns.push(assignment.output_name.clone());
            }
        }
    }

    // Re-encoding an untouched set would rewrite bytes a stricter reader
    // compares against its own encoding, so leave the key alone when the drop
    // retires nothing.
    if !plan.is_noop() {
        plan.bindings_metadata = if plan.retained.is_empty() {
            None
        } else {
            Some(function_bindings_metadata(&plan.retained)?)
        };
    }
    Ok(plan)
}

/// Read a field's computed-column declaration, if it carries one.
///
/// A field flagged computed but carrying no kind, or a SQL one missing its
/// expression, is not a computed column here: without the rule there is
/// nothing to refresh from, so it is reported as absent rather than as a
/// half-formed declaration. An unrecognized kind is different -- the rule is
/// there and intact, this version just cannot act on it -- and comes back as
/// [`ComputedColumnKind::Unrecognized`].
pub fn computed_column_from_field(field: &ArrowField) -> Option<ComputedColumn> {
    let metadata = field.metadata();
    if metadata.get(COMPUTED_COLUMN_META_KEY).map(String::as_str) != Some("true") {
        return None;
    }
    let group = metadata
        .get(OUTPUT_GROUP_META_KEY)
        .filter(|group| !group.is_empty());
    let mut output_group = None;
    let kind = match metadata.get(KIND_META_KEY)?.as_str() {
        SQL_KIND => ComputedColumnKind::Sql {
            expression: metadata.get(EXPRESSION_META_KEY)?.clone(),
        },
        SQL_OUTPUT_KIND => match group {
            Some(group) => {
                output_group = Some(group.clone());
                ComputedColumnKind::Sql {
                    expression: metadata.get(EXPRESSION_META_KEY)?.clone(),
                }
            }
            None => ComputedColumnKind::Unrecognized {
                kind: SQL_OUTPUT_KIND.to_string(),
            },
        },
        FUNCTION_KIND => match (
            metadata.get(FUNCTION_BINDING_ID_META_KEY),
            metadata
                .get(FUNCTION_OUTPUT_ORDINAL_META_KEY)
                .and_then(|value| value.parse::<u32>().ok()),
        ) {
            (Some(binding_id), Some(output_ordinal)) if !binding_id.is_empty() => {
                ComputedColumnKind::Function {
                    binding_id: binding_id.clone(),
                    output_ordinal,
                }
            }
            _ => ComputedColumnKind::Unrecognized {
                kind: FUNCTION_KIND.to_string(),
            },
        },
        other => ComputedColumnKind::Unrecognized {
            kind: other.to_string(),
        },
    };
    let inputs = metadata
        .get(INPUTS_META_KEY)
        .and_then(|raw| serde_json::from_str::<Vec<String>>(raw).ok())
        .unwrap_or_default();
    Some(ComputedColumn {
        name: field.name().clone(),
        kind,
        inputs,
        output_group,
    })
}

/// Read every computed-column declaration carried by `schema`, in field order.
///
/// Introspection is a pure read of the schema the caller already holds, the
/// way a SQL catalog reports a generation expression as another column of
/// `information_schema.columns`.
pub fn computed_columns(schema: &ArrowSchema) -> Vec<ComputedColumn> {
    schema
        .fields()
        .iter()
        .filter_map(|field| computed_column_from_field(field))
        .collect()
}

#[cfg(any(feature = "remote", test))]
#[derive(Debug, Clone, Serialize)]
pub(crate) struct FunctionOutputTarget {
    pub result_field: String,
    pub output_name: String,
    pub output_ordinal: u32,
}

#[cfg(any(feature = "remote", test))]
#[derive(Debug, Clone, Serialize)]
pub(crate) struct FunctionInputTarget {
    pub parameter: String,
    pub field_path: String,
    pub arrow_type: String,
    pub nullable: bool,
}

#[cfg(any(feature = "remote", test))]
#[derive(Debug, Clone, Serialize)]
pub(crate) struct FunctionDeclarationPlan {
    pub application: FunctionApplication,
    pub binding_metadata_version: u32,
    pub input_bindings: Vec<FunctionInputTarget>,
    pub input_schema: JsonArrowSchema,
    pub output_schema: JsonArrowSchema,
    pub outputs: Vec<FunctionOutputTarget>,
}

fn invalid_function(message: impl Into<String>) -> Error {
    Error::InvalidInput {
        message: message.into(),
    }
}

fn reject_unknown_object_fields(value: &Value, allowed: &[&str], context: &str) -> Result<()> {
    let object = value.as_object().ok_or_else(|| {
        invalid_function(format!(
            "invalid Function binding metadata: {context} must be an object"
        ))
    })?;
    let unknown = object
        .keys()
        .filter(|key| !allowed.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(Error::NotSupported {
            message: format!(
                "Function binding metadata contains newer {context} fields: {unknown:?}"
            ),
        })
    }
}

fn ensure_known_binding_shape(value: &Value) -> Result<()> {
    reject_unknown_object_fields(
        value,
        &[
            "binding_id",
            "function",
            "inputs",
            "literal_inputs",
            "expression_inputs",
            "outputs",
            "assignment",
            "input_schema",
            "output_schema",
            "initialization",
        ],
        "binding",
    )?;
    let object = value.as_object().unwrap();
    if let Some(inputs) = object.get("literal_inputs") {
        for input in inputs
            .as_array()
            .ok_or_else(|| invalid_function("Function literal_inputs must be an array"))?
        {
            reject_unknown_object_fields(input, &["parameter", "value"], "literal input binding")?;
        }
    }
    reject_unknown_object_fields(
        object
            .get("function")
            .ok_or_else(|| invalid_function("Function binding is missing its exact version"))?,
        crate::function::FUNCTION_VERSION_REF_FIELDS,
        "version reference",
    )?;
    for input in object
        .get("inputs")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_function("Function binding inputs must be an array"))?
    {
        reject_unknown_object_fields(
            input,
            &[
                "parameter",
                "field_id",
                "field_path",
                "arrow_type",
                "nullable",
            ],
            "input binding",
        )?;
    }
    for input in object
        .get("expression_inputs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        reject_unknown_object_fields(
            input,
            &["parameter", "expression", "columns"],
            "expression input",
        )?;
    }
    for output in object
        .get("outputs")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_function("Function binding outputs must be an array"))?
    {
        reject_unknown_object_fields(
            output,
            &[
                "result_field",
                "output_name",
                "output_field_id",
                "output_ordinal",
                "arrow_type",
                "nullable",
            ],
            "output mapping",
        )?;
    }
    if let Some(assignment) = object.get("assignment") {
        reject_unknown_object_fields(
            assignment,
            &["output_name", "output_field_id"],
            "assignment mapping",
        )?;
    }
    Ok(())
}

struct ResolvedFieldPath<'a> {
    root: &'a ArrowField,
    leaf: &'a ArrowField,
}

fn resolve_field_path<'a>(schema: &'a ArrowSchema, path: &str) -> Result<ResolvedFieldPath<'a>> {
    let parts = lance_core::datatypes::parse_field_path(path).map_err(|e| {
        invalid_function(format!("invalid Function input field path '{path}': {e}"))
    })?;
    let Some((root, children)) = parts.split_first() else {
        return Err(invalid_function(
            "Function input field path cannot be empty",
        ));
    };
    let root = schema
        .field_with_name(root)
        .map_err(|_| invalid_function(format!("unknown Function input column '{path}'")))?;
    let mut leaf = root;
    for child in children {
        let DataType::Struct(fields) = leaf.data_type() else {
            return Err(invalid_function(format!(
                "Function input field path '{path}' traverses a non-struct field"
            )));
        };
        leaf = fields
            .iter()
            .find(|field| field.name() == child)
            .map(AsRef::as_ref)
            .ok_or_else(|| invalid_function(format!("unknown Function input column '{path}'")))?;
    }
    Ok(ResolvedFieldPath { root, leaf })
}

/// Whether a Function input rooted at `root` reads a computed column,
/// refusing a computed column a Function cannot read.
///
/// A computed input is filled by its own refresh, so until then it holds
/// placeholder nulls. A Function refresh treats a null computed input as not
/// yet computed: it skips the row and leaves its outputs null for a later
/// refresh, after the input is filled. A computed input that is null by
/// definition therefore leaves the row unfilled too, which is the price of
/// not tracking fill state per row.
pub fn function_input_is_computed(root: &ArrowField, path: &str) -> Result<bool> {
    if root
        .metadata()
        .get(COMPUTED_COLUMN_META_KEY)
        .map(String::as_str)
        != Some("true")
    {
        return Ok(false);
    }
    match computed_column_from_field(root).map(|column| column.kind) {
        Some(ComputedColumnKind::Sql { .. }) => Ok(true),
        Some(ComputedColumnKind::Function { output_ordinal, .. })
            if output_ordinal != FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL =>
        {
            Ok(true)
        }
        Some(ComputedColumnKind::Function { .. }) => Err(invalid_function(format!(
            "Function input '{path}' is an internal Function assignment column"
        ))),
        Some(ComputedColumnKind::Unrecognized { kind }) => Err(Error::NotSupported {
            message: format!(
                "Function input '{path}' is computed by '{kind}', which this version of \
                 lancedb cannot fill"
            ),
        }),
        None => Err(invalid_function(format!(
            "Function input '{path}' carries an incomplete computed-column declaration"
        ))),
    }
}

/// Nullability of the parameter a Function input binds: the source field's,
/// except that a computed source never passes a null (see
/// [`function_input_is_computed`]).
#[cfg(any(feature = "remote", test))]
fn function_input_nullability(resolved: &ResolvedFieldPath<'_>, path: &str) -> Result<bool> {
    Ok(!function_input_is_computed(resolved.root, path)? && resolved.leaf.is_nullable())
}

/// The metadata a Function parameter carries from the column it binds: the
/// column's semantic Arrow metadata, such as a Blob v2 extension, without its
/// computed-column declaration or refresh stamps. A binding's input schema is
/// immutable, and a refresh of a computed input rewrites those stamps, so
/// they cannot be part of it. A plain column carries none of them, so its
/// parameter keeps every key.
pub fn function_input_metadata(field: &ArrowField) -> HashMap<String, String> {
    field
        .metadata()
        .iter()
        .filter(|(key, _)| !is_declaration_key(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// The input paths of `binding` that read a computed column. A Function
/// refresh computes a row only where every one of them holds a value; see
/// [`function_input_is_computed`].
pub fn computed_function_inputs(
    schema: &ArrowSchema,
    binding: &FunctionBinding,
) -> Result<Vec<String>> {
    let mut computed = Vec::new();
    for path in binding.input_columns() {
        let resolved = resolve_field_path(schema, &path)?;
        if function_input_is_computed(resolved.root, &path)? {
            computed.push(path);
        }
    }
    Ok(computed)
}

/// Refuse a schema whose computed columns read each other in a cycle: no
/// refresh order could fill any column on it. A declaration can only read
/// columns that already exist, so only a schema supplied whole can hold one.
fn ensure_computed_inputs_acyclic(
    schema: &ArrowSchema,
    bindings: &[FunctionBinding],
) -> Result<()> {
    let columns = computed_columns(schema);
    let declared = columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<HashSet<_>>();
    let bindings_by_id = bindings
        .iter()
        .map(|binding| (binding.binding_id(), binding))
        .collect::<HashMap<_, _>>();
    let mut reads: HashMap<&str, BTreeSet<String>> = HashMap::new();
    for column in &columns {
        let paths = match &column.kind {
            ComputedColumnKind::Function { binding_id, .. } => bindings_by_id
                .get(binding_id.as_str())
                .map(|binding| binding.input_columns())
                .unwrap_or_default(),
            _ => column.inputs.clone(),
        };
        let roots = paths
            .iter()
            .map(|path| root(path))
            .filter(|root| declared.contains(root.as_str()))
            .collect();
        reads.insert(column.name.as_str(), roots);
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Visit {
        Open,
        Done,
    }
    fn visit<'a>(
        column: &'a str,
        reads: &'a HashMap<&str, BTreeSet<String>>,
        state: &mut HashMap<&'a str, Visit>,
    ) -> Result<()> {
        match state.get(column) {
            Some(Visit::Done) => return Ok(()),
            Some(Visit::Open) => {
                return Err(Error::InvalidInput {
                    message: format!("computed column '{column}' depends on itself"),
                });
            }
            None => {}
        }
        state.insert(column, Visit::Open);
        for input in reads.get(column).into_iter().flatten() {
            visit(input.as_str(), reads, state)?;
        }
        state.insert(column, Visit::Done);
        Ok(())
    }
    let mut state = HashMap::new();
    for column in &columns {
        visit(column.name.as_str(), &reads, &mut state)?;
    }
    Ok(())
}

fn canonical_input_arrow_type(field: &JsonArrowField) -> Result<String> {
    let is_blob_v2 = field
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get(ARROW_EXT_NAME_KEY))
        .map(String::as_str)
        == Some(BLOB_V2_EXT_NAME);
    if is_blob_v2 || field.r#type.fields.is_some() {
        let arrow_field = lance_namespace::schema::convert_json_arrow_field(field)
            .map_err(|e| invalid_function(format!("invalid Function input field: {e}")))?;
        validate_function_blob_nesting(&arrow_field, false, false)?;
        if is_blob_v2 {
            return Ok(FUNCTION_BLOB_V2_TYPE.to_string());
        }
    }
    if field.r#type.fields.is_none() && field.r#type.length.is_none() {
        Ok(field.r#type.r#type.clone())
    } else {
        serde_json::to_string(field.r#type.as_ref()).map_err(|e| {
            invalid_function(format!("could not encode exact Function input type: {e}"))
        })
    }
}

/// Whether `actual_json_field` / `actual_field` matches a binding's declared
/// `input.arrow_type`.
///
/// Sophon persists exact temporal and parameterized scalar types such as
/// `{"type":"timestamp:ns:UTC"}` or `{"type":"duration:s"}` as JSON-encoded
/// `JsonArrowDataType` objects, whereas `canonical_input_arrow_type` emits
/// bare `"timestamp:ns:UTC"` / `"duration:s"` when `fields` and `length` are
/// absent. Accept equivalent exact Arrow type encodings while keeping Blob v2
/// and precision/timezone distinctions strict.
fn input_arrow_type_matches(
    actual_json_field: &JsonArrowField,
    actual_field: &ArrowField,
    expected_raw: &str,
) -> Result<bool> {
    let actual_canonical = canonical_input_arrow_type(actual_json_field)?;
    if actual_canonical == expected_raw {
        return Ok(true);
    }
    if actual_canonical == FUNCTION_BLOB_V2_TYPE || expected_raw == FUNCTION_BLOB_V2_TYPE {
        return Ok(false);
    }
    let Ok(expected_json) = parse_output_arrow_type(expected_raw) else {
        return Ok(false);
    };
    let Ok(expected_dt) = lance_namespace::schema::convert_json_arrow_type(&expected_json) else {
        return Ok(false);
    };
    Ok(function_output_type_matches(
        &expected_dt,
        actual_field.data_type(),
    ))
}

/// Compare a persisted `output_schema` JSON value against the expected
/// `JsonArrowField` list, accepting exact Arrow-type encoding equivalents
/// (e.g. `timestamp` vs `timestamp:us` or `{"type":"timestamp:ns:UTC"}`)
/// while preserving strict field count, order, names, nullability, metadata,
/// and exact Arrow type precision.
fn json_output_schema_matches(
    actual: Option<&Value>,
    expected_fields: &[JsonArrowField],
) -> Result<bool> {
    let Some(actual) = actual else {
        return Ok(false);
    };
    let expected_value = serde_json::to_value(JsonArrowSchema::new(expected_fields.to_vec()))
        .map_err(|e| {
            invalid_function(format!(
                "could not encode exact Function output schema: {e}"
            ))
        })?;
    if actual == &expected_value {
        return Ok(true);
    }
    let Ok(actual_schema) = serde_json::from_value::<JsonArrowSchema>(actual.clone()) else {
        return Ok(false);
    };
    if actual_schema.fields.len() != expected_fields.len() {
        return Ok(false);
    }
    for (expected_jf, actual_jf) in expected_fields.iter().zip(&actual_schema.fields) {
        if expected_jf.metadata != actual_jf.metadata {
            return Ok(false);
        }
        let Ok(expected_af) = lance_namespace::schema::convert_json_arrow_field(expected_jf) else {
            return Ok(false);
        };
        let Ok(actual_af) = lance_namespace::schema::convert_json_arrow_field(actual_jf) else {
            return Ok(false);
        };
        if !function_output_field_matches(&expected_af, &actual_af, true) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn has_supported_blob_v2_layout(field: &ArrowField) -> bool {
    field.is_blob_v2()
        && matches!(
            field.data_type(),
            DataType::Struct(fields) if BlobV2Layout::classify(fields).is_some()
        )
}

/// Blob v2 under a collection is accepted only where `collection_blobs` is set (outputs).
fn validate_function_blob_nesting(
    field: &ArrowField,
    inside_collection: bool,
    collection_blobs: bool,
) -> Result<()> {
    if field.is_blob_v2() {
        if inside_collection && !collection_blobs {
            return Err(invalid_function(format!(
                "Function field '{}' nests Blob v2 under a collection; only a Function output may, under a list or large_list",
                field.name()
            )));
        }
        if !has_supported_blob_v2_layout(field) {
            return Err(invalid_function(format!(
                "Function field '{}' has an invalid Blob v2 storage layout",
                field.name()
            )));
        }
        return Ok(());
    }
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().try_for_each(|field| {
            validate_function_blob_nesting(field, inside_collection, collection_blobs)
        }),
        DataType::List(field) | DataType::LargeList(field) => {
            validate_function_blob_nesting(field, true, collection_blobs)
        }
        // Lance stores Blob v2 under List and LargeList only.
        DataType::FixedSizeList(field, _) | DataType::Map(field, _) => {
            validate_function_blob_nesting(field, true, false)
        }
        _ => Ok(()),
    }
}

/// `fixed_size_list<item, size>` -> (`item`, `size`); the comma must sit outside
/// any nested `<...>`.
fn split_fixed_size_list(raw: &str) -> Option<(&str, i32)> {
    let inner = raw.strip_prefix("fixed_size_list<")?.strip_suffix('>')?;
    let mut depth = 0_u32;
    let mut separator = None;
    for (index, byte) in inner.bytes().enumerate() {
        match byte {
            b'<' => depth += 1,
            b'>' => depth = depth.checked_sub(1)?,
            b',' if depth == 0 => separator = Some(index),
            _ => {}
        }
    }
    let (item, size) = inner.split_at(separator?);
    let size: i32 = size[1..].trim().parse().ok()?;
    (size > 0).then_some((item.trim(), size))
}

fn parse_output_arrow_type(raw: &str) -> Result<JsonArrowDataType> {
    fn parse(raw: &str) -> Result<JsonArrowDataType> {
        let raw = raw.trim();
        if raw.starts_with('{') {
            return serde_json::from_str(raw).map_err(|e| {
                invalid_function(format!("invalid Function Arrow type '{raw}': {e}"))
            });
        }
        if let Some(inner) = raw
            .strip_prefix("list<")
            .and_then(|value| value.strip_suffix('>'))
        {
            let mut data_type = JsonArrowDataType::new("list".to_string());
            data_type.fields = Some(vec![JsonArrowField::new(
                "item".to_string(),
                false,
                parse(inner)?,
            )]);
            return Ok(data_type);
        }
        if let Some(inner) = raw
            .strip_prefix("large_list<")
            .and_then(|value| value.strip_suffix('>'))
        {
            let mut data_type = JsonArrowDataType::new("large_list".to_string());
            data_type.fields = Some(vec![JsonArrowField::new(
                "item".to_string(),
                false,
                parse(inner)?,
            )]);
            return Ok(data_type);
        }
        if let Some((inner, size)) = split_fixed_size_list(raw) {
            let mut data_type = JsonArrowDataType::new("fixed_size_list".to_string());
            data_type.fields = Some(vec![JsonArrowField::new(
                "item".to_string(),
                false,
                parse(inner)?,
            )]);
            data_type.length = Some(i64::from(size));
            return Ok(data_type);
        }
        let normalized = match raw {
            "boolean" => "bool",
            "string" => "utf8",
            "large_string" => "large_utf8",
            "halffloat" => "float16",
            "float" => "float32",
            "double" => "float64",
            other => other,
        };
        Ok(JsonArrowDataType::new(normalized.to_string()))
    }

    let data_type = parse(raw)?;
    lance_namespace::schema::convert_json_arrow_type(&data_type)
        .map_err(|e| invalid_function(format!("unsupported Function Arrow type '{raw}': {e}")))?;
    Ok(data_type)
}

fn function_output_field(name: &str, nullable: bool, raw: &str) -> Result<JsonArrowField> {
    let field = if raw == FUNCTION_BLOB_V2_TYPE {
        lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![crate::blob(
            name, nullable,
        )]))
        .map_err(|e| invalid_function(format!("could not encode Blob v2 output field: {e}")))?
        .fields
        .into_iter()
        .next()
        .ok_or_else(|| invalid_function("Blob v2 output field is missing"))?
    } else {
        JsonArrowField::new(name.to_string(), nullable, parse_output_arrow_type(raw)?)
    };
    let arrow_field = lance_namespace::schema::convert_json_arrow_field(&field)
        .map_err(|e| invalid_function(format!("invalid Function output field: {e}")))?;
    validate_function_blob_nesting(&arrow_field, false, true)?;
    Ok(field)
}

/// Whether two fields describe the same Function output.
///
/// `compare_identity` covers the field's own name and nullability. Struct
/// children carry both as part of the declaration and compare with it on. List
/// children do not: Lance rewrites a list item's name and nullability when it
/// writes, so a stored `fixed_size_list<item: float not null>` comes back as
/// `fixed_size_list<item: float>` and never matches the declaration again.
/// Comparing those by type alone keeps this agreeing with the server, which
/// draws the same distinction and is what accepted the column when it was
/// declared.
fn function_output_field_matches(
    expected: &ArrowField,
    actual: &ArrowField,
    compare_identity: bool,
) -> bool {
    if compare_identity
        && (expected.name() != actual.name() || expected.is_nullable() != actual.is_nullable())
    {
        return false;
    }
    match (expected.is_blob_v2(), actual.is_blob_v2()) {
        (false, false) => function_output_type_matches(expected.data_type(), actual.data_type()),
        (true, true) => {
            has_supported_blob_v2_layout(expected) && has_supported_blob_v2_layout(actual)
        }
        _ => false,
    }
}

fn function_output_type_matches(expected: &DataType, actual: &DataType) -> bool {
    if expected == actual {
        return true;
    }
    match (expected, actual) {
        (DataType::Struct(expected), DataType::Struct(actual)) => {
            expected.len() == actual.len()
                && expected
                    .iter()
                    .zip(actual)
                    .all(|(expected, actual)| function_output_field_matches(expected, actual, true))
        }
        (DataType::List(expected), DataType::List(actual))
        | (DataType::LargeList(expected), DataType::LargeList(actual)) => {
            function_output_field_matches(expected, actual, false)
        }
        (
            DataType::FixedSizeList(expected, expected_size),
            DataType::FixedSizeList(actual, actual_size),
        ) => expected_size == actual_size && function_output_field_matches(expected, actual, false),
        (DataType::Map(expected, expected_sorted), DataType::Map(actual, actual_sorted)) => {
            expected_sorted == actual_sorted
                && function_output_field_matches(expected, actual, true)
        }
        _ => false,
    }
}

/// Whether a whole-result binding may carry the server-owned assignment marker.
///
/// Only a nullable scalar result needs a marker to distinguish a computed NULL
/// from an unfilled row. A non-nullable result, a whole named-struct column,
/// and a Blob v2 value keep their existing rejection.
fn nullable_scalar_allows_assignment(output: &OutputMapping) -> Result<bool> {
    if !output.nullable || output.arrow_type == FUNCTION_BLOB_V2_TYPE {
        return Ok(false);
    }
    let json = parse_output_arrow_type(&output.arrow_type)?;
    let data_type = lance_namespace::schema::convert_json_arrow_type(&json)
        .map_err(|e| invalid_function(format!("invalid Function output type: {e}")))?;
    Ok(!matches!(data_type, DataType::Struct(_)))
}

fn ensure_binding_matches_schema(schema: &ArrowSchema, binding: &FunctionBinding) -> Result<()> {
    binding.validate_inputs()?;
    let mut input_fields = Vec::with_capacity(binding.inputs().len());
    for input in binding.inputs() {
        let resolved = resolve_field_path(schema, &input.field_path)?;
        let computed = function_input_is_computed(resolved.root, &input.field_path)?;
        let field = resolved.leaf;
        if computed && input.nullable {
            return Err(invalid_function(format!(
                "Function input '{}' is computed, so parameter '{}' in binding '{}' must be \
                 non-nullable: a refresh passes it only rows where the input holds a value",
                input.field_path,
                input.parameter,
                binding.binding_id()
            )));
        }
        // A non-null source is within a nullable parameter's domain. The
        // reverse can pass nulls to a Function that does not accept them.
        // A computed source never passes one: see `function_input_nullability`.
        if !computed && field.is_nullable() && !input.nullable {
            return Err(invalid_function(format!(
                "Function input column '{}' is nullable, but parameter '{}' in binding '{}' is non-nullable",
                input.field_path,
                input.parameter,
                binding.binding_id()
            )));
        }
        let parameter_field = ArrowField::new(
            input.parameter.clone(),
            field.data_type().clone(),
            input.nullable,
        )
        .with_metadata(function_input_metadata(field));
        let json = lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![
            parameter_field.clone(),
        ]))
        .map_err(|e| invalid_function(format!("invalid Function input schema: {e}")))?;
        let json_field = json.fields.into_iter().next().unwrap();
        if !input_arrow_type_matches(&json_field, field, &input.arrow_type)? {
            return Err(invalid_function(format!(
                "Function input '{}' type no longer matches binding '{}'",
                input.field_path,
                binding.binding_id()
            )));
        }
        input_fields.push(parameter_field);
    }
    if !binding.literal_inputs().is_empty() || !binding.expression_inputs().is_empty() {
        // Column types still come from the table. Literal and expression types
        // come from the complete signature schema persisted by the Enterprise
        // service.
        let declared: JsonArrowSchema =
            serde_json::from_value(binding.input_schema().cloned().ok_or_else(|| {
                invalid_function("literal or expression Function binding requires an input schema")
            })?)
            .map_err(|e| invalid_function(format!("invalid Function input schema: {e}")))?;
        let mut columns = input_fields
            .into_iter()
            .map(|field| (field.name().clone(), field))
            .collect::<HashMap<_, _>>();
        let mut literals = binding
            .literal_inputs()
            .iter()
            .map(|input| (input.parameter.as_str(), &input.value))
            .collect::<HashMap<_, _>>();
        let mut expressions = binding
            .expression_inputs()
            .iter()
            .map(|input| input.parameter.as_str())
            .collect::<HashSet<_>>();
        input_fields = Vec::with_capacity(declared.fields.len());
        for field in &declared.fields {
            if let Some(column) = columns.remove(&field.name) {
                input_fields.push(column);
            } else if let Some(value) = literals.remove(field.name.as_str()) {
                let field =
                    lance_namespace::schema::convert_json_arrow_field(field).map_err(|e| {
                        invalid_function(format!("invalid Function literal field: {e}"))
                    })?;
                if field.is_blob_v2() || (value.is_null() && !field.is_nullable()) {
                    return Err(invalid_function(format!(
                        "invalid literal for Function parameter '{}'",
                        field.name()
                    )));
                }
                input_fields.push(field);
            } else if expressions.remove(field.name.as_str()) {
                input_fields.push(
                    lance_namespace::schema::convert_json_arrow_field(field).map_err(|e| {
                        invalid_function(format!("invalid Function expression field: {e}"))
                    })?,
                );
            } else {
                return Err(invalid_function(format!(
                    "Function input schema has an unknown or duplicate parameter '{}'",
                    field.name
                )));
            }
        }
        if !columns.is_empty() || !literals.is_empty() || !expressions.is_empty() {
            return Err(invalid_function(
                "Function input schema is missing bound parameters",
            ));
        }
    }
    let input_schema =
        lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(input_fields))
            .map_err(|e| invalid_function(format!("invalid Function input schema: {e}")))?;
    let input_schema = serde_json::to_value(input_schema).map_err(|e| {
        invalid_function(format!("could not encode exact Function input schema: {e}"))
    })?;
    if binding.input_schema() != Some(&input_schema) {
        return Err(invalid_function(format!(
            "Function binding '{}' input schema does not match its inputs",
            binding.binding_id()
        )));
    }

    let expected_inputs = binding.input_columns();
    let mut output_fields = Vec::with_capacity(binding.outputs().len());
    for output in binding.outputs() {
        let field = schema.field_with_name(&output.output_name).map_err(|_| {
            invalid_function(format!(
                "Function binding '{}' output '{}' is missing",
                binding.binding_id(),
                output.output_name
            ))
        })?;
        if field.name() != &output.output_name || !field.is_nullable() {
            return Err(invalid_function(format!(
                "Function output '{}' no longer matches binding '{}'",
                output.output_name,
                binding.binding_id()
            )));
        }
        let type_matches = if output.arrow_type == FUNCTION_BLOB_V2_TYPE {
            has_supported_blob_v2_layout(field)
        } else {
            let expected_type = parse_output_arrow_type(&output.arrow_type)?;
            let expected_type = lance_namespace::schema::convert_json_arrow_type(&expected_type)
                .map_err(|e| invalid_function(format!("invalid Function output type: {e}")))?;
            function_output_type_matches(&expected_type, field.data_type())
        };
        if !type_matches {
            return Err(invalid_function(format!(
                "Function output '{}' type no longer matches binding '{}'",
                output.output_name,
                binding.binding_id()
            )));
        }
        let metadata = field.metadata();
        let declared_inputs = metadata
            .get(INPUTS_META_KEY)
            .and_then(|raw| serde_json::from_str::<Vec<String>>(raw).ok());
        if metadata.get(COMPUTED_COLUMN_META_KEY).map(String::as_str) != Some("true")
            || metadata.get(KIND_META_KEY).map(String::as_str) != Some(FUNCTION_KIND)
            || metadata
                .get(FUNCTION_BINDING_ID_META_KEY)
                .map(String::as_str)
                != Some(binding.binding_id())
            || metadata
                .get(FUNCTION_OUTPUT_ORDINAL_META_KEY)
                .and_then(|value| value.parse::<u32>().ok())
                != Some(output.output_ordinal)
            || declared_inputs.as_deref() != Some(expected_inputs.as_slice())
        {
            return Err(invalid_function(format!(
                "Function output '{}' declaration metadata does not match binding '{}'",
                output.output_name,
                binding.binding_id()
            )));
        }
        // Rebuild from the declaration rather than from the stored field. The
        // stored field carries Lance's write-time normalization, which would
        // never round-trip back to the schema the binding recorded -- the same
        // reason list children compare by type above. Whether the column on
        // disk still matches is settled by that comparison, not here.
        output_fields.push(function_output_field(
            field.name(),
            true,
            &output.arrow_type,
        )?);
    }
    let mut declared_output_schema = binding.output_schema().cloned();
    if let Some(assignment) = binding.assignment() {
        if let Some(whole_result) = binding
            .outputs()
            .iter()
            .find(|output| output.result_field == WHOLE_RESULT_FIELD)
            && (binding.outputs().len() != 1 || !nullable_scalar_allows_assignment(whole_result)?)
        {
            return Err(invalid_function(format!(
                "Function binding '{}' cannot attach an assignment column to a whole result; only a single nullable scalar output permits one",
                binding.binding_id()
            )));
        }
        // Servers may include the internal assignment in the persisted output
        // schema while omitting it from describe. Compare only user outputs.
        if let Some(fields) = declared_output_schema
            .as_mut()
            .and_then(|schema| schema.get_mut("fields"))
            .and_then(Value::as_array_mut)
        {
            fields.retain(|field| {
                field.get("name").and_then(Value::as_str) != Some(assignment.output_name.as_str())
            });
        }
    }
    if !json_output_schema_matches(declared_output_schema.as_ref(), &output_fields)? {
        return Err(invalid_function(format!(
            "Function binding '{}' output schema does not match physical siblings",
            binding.binding_id()
        )));
    }
    Ok(())
}

/// Resolve a Function application against a table schema before any request is
/// serialized. Input paths and the complete sibling output schema are fixed in
/// one plan.
#[cfg(any(feature = "remote", test))]
pub(crate) fn plan_function_application(
    schema: &ArrowSchema,
    application: &FunctionApplication,
    output_name: Option<&str>,
) -> Result<FunctionDeclarationPlan> {
    ensure_supported_function_metadata(schema)?;
    let (outputs, output_schema) = plan_function_outputs(schema, application, output_name)?;
    plan_function_inputs(schema, &HashSet::new(), application, outputs, output_schema)
}

/// All output types are known from the registered signatures. Resolve inputs
/// against the complete set so an application can read a later sibling.
#[cfg(any(feature = "remote", test))]
pub(crate) fn plan_function_bindings(
    schema: &ArrowSchema,
    bindings: &[(FunctionApplication, Option<String>)],
) -> Result<Vec<FunctionDeclarationPlan>> {
    ensure_supported_function_metadata(schema)?;
    let mut fields = schema.fields().to_vec();
    let mut destinations = HashSet::new();
    let mut plans = Vec::with_capacity(bindings.len());
    for (application, name) in bindings {
        let (outputs, output_schema) = plan_function_outputs(schema, application, name.as_deref())?;
        for field in &output_schema.fields {
            if !destinations.insert(field.name.clone()) {
                return Err(Error::ColumnAlreadyExists {
                    name: field.name.clone(),
                });
            }
            let field =
                lance_namespace::schema::convert_json_arrow_field(field).map_err(|error| {
                    invalid_function(format!("invalid Function output schema: {error}"))
                })?;
            fields.push(Arc::new(field));
        }
        plans.push((application, outputs, output_schema));
    }
    let candidate = ArrowSchema::new(fields);
    plans
        .into_iter()
        .map(|(application, outputs, output_schema)| {
            plan_function_inputs(
                &candidate,
                &destinations,
                application,
                outputs,
                output_schema,
            )
        })
        .collect()
}

#[cfg(any(feature = "remote", test))]
fn plan_function_outputs(
    schema: &ArrowSchema,
    application: &FunctionApplication,
    output_name: Option<&str>,
) -> Result<(Vec<FunctionOutputTarget>, JsonArrowSchema)> {
    if application.has_unknown_fields() {
        return Err(Error::NotSupported {
            message: "Function application contains fields from a newer contract".into(),
        });
    }
    if application.function().name.is_empty() || application.function().version.is_empty() {
        return Err(invalid_function(
            "Function application requires an exact version",
        ));
    }

    let output = application.output();
    let mut outputs = Vec::new();
    let mut output_fields = Vec::new();
    match output.kind.as_str() {
        "scalar" | "scalar_blob_writer" => {
            if !application.columns().is_empty() {
                return Err(invalid_function(
                    "scalar Function applications cannot rename result fields",
                ));
            }
            let name = output_name.ok_or_else(|| {
                invalid_function(
                    "a scalar Function application must be mapped to one output column",
                )
            })?;
            let nullable = output.nullable.ok_or_else(|| {
                invalid_function("scalar Function output must declare nullability")
            })?;
            let arrow_type = output.arrow_type.as_deref().ok_or_else(|| {
                invalid_function("scalar Function output is missing its Arrow type")
            })?;
            if nullable && arrow_type == FUNCTION_BLOB_V2_TYPE {
                return Err(invalid_function(
                    "Blob v2 Function outputs cannot be nullable",
                ));
            }
            outputs.push(FunctionOutputTarget {
                result_field: WHOLE_RESULT_FIELD.to_string(),
                output_name: name.to_string(),
                output_ordinal: 0,
            });
            output_fields.push(function_output_field(name, true, arrow_type)?);
        }
        "named_struct" | "named_struct_blob_writer" => {
            if output.fields.is_empty() {
                return Err(invalid_function(
                    "named-struct Function output requires at least one field",
                ));
            }
            let result_names = output
                .fields
                .iter()
                .map(|field| field.name.as_str())
                .collect::<BTreeSet<_>>();
            if result_names.len() != output.fields.len() {
                return Err(invalid_function(
                    "named-struct Function result field names must be unique",
                ));
            }
            let unknown = application
                .columns()
                .keys()
                .filter(|name| !result_names.contains(name.as_str()))
                .cloned()
                .collect::<Vec<_>>();
            if !unknown.is_empty() {
                return Err(invalid_function(format!(
                    "unknown Function result fields: {unknown:?}"
                )));
            }

            if let Some(name) = output_name {
                if !application.columns().is_empty() {
                    return Err(invalid_function(
                        "a named-struct mapped to one column cannot also rename expanded fields",
                    ));
                }
                let fields = output
                    .fields
                    .iter()
                    .map(|field| {
                        function_output_field(&field.name, field.nullable, &field.arrow_type)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut data_type = JsonArrowDataType::new("struct".to_string());
                data_type.fields = Some(fields);
                outputs.push(FunctionOutputTarget {
                    result_field: WHOLE_RESULT_FIELD.to_string(),
                    output_name: name.to_string(),
                    output_ordinal: 0,
                });
                output_fields.push(JsonArrowField::new(name.to_string(), true, data_type));
            } else {
                let mut destinations = BTreeSet::new();
                for (ordinal, field) in output.fields.iter().enumerate() {
                    let name = application
                        .columns()
                        .get(&field.name)
                        .unwrap_or(&field.name);
                    if !destinations.insert(name.as_str()) {
                        return Err(invalid_function(
                            "Function output destinations must be unique",
                        ));
                    }
                    outputs.push(FunctionOutputTarget {
                        result_field: field.name.clone(),
                        output_name: name.clone(),
                        output_ordinal: ordinal as u32,
                    });
                    output_fields.push(function_output_field(name, true, &field.arrow_type)?);
                }
            }
        }
        "table" => {
            return Err(Error::NotSupported {
                message: format!(
                    "Function '{}' returns a table; call it in FROM, not as a column",
                    application.function().name
                ),
            });
        }
        kind => {
            return Err(Error::NotSupported {
                message: format!(
                    "Function output kind '{kind}' is not supported for column declaration"
                ),
            });
        }
    }

    for output in &outputs {
        if output.output_name.is_empty() {
            return Err(invalid_function(
                "Function output column name cannot be empty",
            ));
        }
        if schema.field_with_name(&output.output_name).is_ok() {
            return Err(Error::ColumnAlreadyExists {
                name: output.output_name.clone(),
            });
        }
    }

    Ok((outputs, JsonArrowSchema::new(output_fields)))
}

#[cfg(any(feature = "remote", test))]
fn plan_function_inputs(
    schema: &ArrowSchema,
    new_outputs: &HashSet<String>,
    application: &FunctionApplication,
    outputs: Vec<FunctionOutputTarget>,
    output_schema: JsonArrowSchema,
) -> Result<FunctionDeclarationPlan> {
    let mut parameters = BTreeSet::new();
    let mut input_bindings = Vec::with_capacity(application.inputs().len());
    let mut input_fields = Vec::with_capacity(application.inputs().len());
    for input in application.inputs() {
        if !parameters.insert(input.parameter.as_str()) {
            return Err(invalid_function(format!(
                "duplicate Function parameter '{}'",
                input.parameter
            )));
        }
        if input.kind == "literal" {
            crate::function::validate_literal(&input.value)?;
            continue;
        }
        if input.kind != "column" {
            return Err(Error::NotSupported {
                message: format!(
                    "Function input kind '{}' is not supported for column declaration",
                    input.kind
                ),
            });
        }
        let source = input.value.as_object().ok_or_else(|| {
            invalid_function(format!(
                "Function parameter '{}' has an invalid column source",
                input.parameter
            ))
        })?;
        if source.len() != 1 {
            return Err(Error::NotSupported {
                message: format!(
                    "Function parameter '{}' uses a newer column source contract",
                    input.parameter
                ),
            });
        }
        let path = source.get("path").and_then(Value::as_str).ok_or_else(|| {
            invalid_function(format!(
                "Function parameter '{}' requires a column path",
                input.parameter
            ))
        })?;
        let resolved = resolve_field_path(schema, path)?;
        let nullable = !new_outputs.contains(resolved.root.name())
            && function_input_nullability(&resolved, path)?;
        let field = resolved.leaf;
        let parameter_field =
            ArrowField::new(input.parameter.clone(), field.data_type().clone(), nullable)
                .with_metadata(function_input_metadata(field));
        let input_schema = lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![
            parameter_field.clone(),
        ]))
        .map_err(|e| invalid_function(format!("invalid Function input schema: {e}")))?;
        let json_field = input_schema.fields.into_iter().next().unwrap();
        input_bindings.push(FunctionInputTarget {
            parameter: input.parameter.clone(),
            field_path: path.to_string(),
            arrow_type: canonical_input_arrow_type(&json_field)?,
            nullable,
        });
        input_fields.push(parameter_field);
    }
    let input_schema =
        lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(input_fields))
            .map_err(|e| invalid_function(format!("invalid Function input schema: {e}")))?;

    Ok(FunctionDeclarationPlan {
        application: application.clone(),
        binding_metadata_version: if application
            .inputs()
            .iter()
            .any(|input| input.kind == "literal")
        {
            FUNCTION_LITERAL_BINDINGS_VERSION
        } else {
            FUNCTION_BINDINGS_VERSION
        },
        input_bindings,
        input_schema,
        output_schema,
        outputs,
    })
}

/// Reject a schema change to a column some declaration reads.
///
/// A binding is SQL text naming its inputs, so renaming, retyping or dropping
/// one leaves an expression that no longer resolves. Refusing the change keeps
/// a declaration that survived [`plan`] evaluable for as long as it exists.
///
/// Paths are compared at their root: a declaration reading `metadata` is
/// invalidated by a change to `metadata.age` just as surely.
pub(crate) fn ensure_not_an_input(
    schema: &SchemaRef,
    paths: &[&str],
    session: Option<&SessionContext>,
) -> Result<()> {
    ensure_not_an_input_of(schema, paths, &[], session)
}

/// [`ensure_not_an_input`] where `removed` names columns whose own
/// declarations the same operation deletes. A reader that is going away
/// cannot be stranded by dropping what it reads, so a group drops together.
pub(crate) fn ensure_not_an_input_of(
    schema: &SchemaRef,
    paths: &[&str],
    removed: &[&str],
    session: Option<&SessionContext>,
) -> Result<()> {
    // By identity, not spelling: a quoted path names the same column, while
    // a path *into* one removes no declaration at all.
    let removed = removed
        .iter()
        .map(|path| whole_column(path))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect::<BTreeSet<String>>();
    for declaration in computed_columns(schema) {
        if removed.contains(&declaration.name) {
            continue;
        }
        // The expression, not stored inputs, is the source of truth; an
        // expression that no longer parses proves nothing, so refuse.
        let inputs = match &declaration.kind {
            ComputedColumnKind::Sql { expression } => session_planner(schema.clone(), session)
                .parse_expr(expression)
                .map(|parsed| Planner::column_names_in_expr(&parsed))
                .map_err(|e| Error::InvalidInput {
                    message: format!(
                        "computed column '{}' has an unevaluable expression ({e}); drop it \
                         before changing the schema",
                        declaration.name
                    ),
                })?,
            _ => declaration.inputs.clone(),
        };
        for path in paths {
            // Exact target only: the binding travels with the whole column,
            // not with a nested field the expression still shapes. Compare by
            // identity so a quoted spelling of the column still matches.
            if whole_column(path)?.as_deref() == Some(declaration.name.as_str()) {
                continue;
            }
            if declaration.name == root(path) {
                return Err(Error::InvalidInput {
                    message: format!(
                        "'{}' is part of computed column '{}'; drop the column and declare \
                         it again",
                        path, declaration.name
                    ),
                });
            }
            if inputs.iter().any(|input| root(input) == root(path)) {
                return Err(Error::InvalidInput {
                    message: format!(
                        "column '{}' is read by computed column '{}'; drop that column first",
                        path, declaration.name
                    ),
                });
            }
        }
    }
    Ok(())
}

/// Reject a write that supplies values for a computed column directly:
/// only refresh materializes one, and only refresh decides what it
/// recomputes.
pub(crate) fn ensure_not_written<'a>(
    schema: &ArrowSchema,
    written: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    ensure_supported_function_metadata(schema)?;
    let mut declared: Vec<String> = computed_columns(schema)
        .into_iter()
        .map(|declaration| declaration.name)
        .collect();
    declared.extend(
        function_bindings(schema)?
            .into_iter()
            .filter_map(|binding| {
                binding
                    .assignment()
                    .map(|assignment| assignment.output_name.clone())
            }),
    );
    for name in written {
        if declared.iter().any(|declared| *declared == root(name)) {
            return Err(Error::InvalidInput {
                message: format!(
                    "column '{}' is computed; its values come from refresh and cannot be \
                     written directly",
                    root(name)
                ),
            });
        }
    }
    Ok(())
}

/// Reject a batch holding values for a computed column. Null slots are the
/// declared state, so planner-padded placeholders pass.
pub(crate) fn ensure_batch_writes_no_computed_values(
    declared: &[String],
    batch: &arrow_array::RecordBatch,
) -> Result<()> {
    for name in declared {
        if let Some(column) = batch.column_by_name(name)
            && column.null_count() != column.len()
        {
            return Err(Error::InvalidInput {
                message: format!(
                    "column '{name}' is computed; its values come from refresh and cannot \
                     be written directly"
                ),
            });
        }
    }
    Ok(())
}

fn assignment_column_names(schema: &ArrowSchema) -> HashSet<String> {
    let mut names: HashSet<String> = function_bindings(schema)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|binding| {
            binding
                .assignment()
                .map(|assignment| assignment.output_name.clone())
        })
        .collect();
    for column in computed_columns(schema) {
        if matches!(
            column.kind,
            ComputedColumnKind::Function { output_ordinal, .. }
                if output_ordinal == FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL
        ) {
            names.insert(column.name);
        }
    }
    names
}

/// Validate every computed-column declaration `schema` carries against the
/// schema itself: every field with declaration metadata is a complete
/// declaration, a SQL declaration re-plans to the field it declares, a
/// Function declaration satisfies the binding contract, no output-group
/// member reads another member of the same group, no SQL declaration reads
/// an internal Function assignment column, and the dependency graph is
/// acyclic.
pub(crate) fn ensure_declarations_are_planned(
    schema: &ArrowSchema,
    session: Option<&SessionContext>,
) -> Result<()> {
    let invalid = |message: String| Error::InvalidInput { message };
    // A field with any declaration key is a declaration; a partial one is
    // not "no declaration", it is a broken one.
    for field in schema.fields() {
        if field.metadata().keys().any(|k| is_declaration_key(k))
            && computed_column_from_field(field).is_none()
        {
            return Err(invalid(format!(
                "field '{}' carries an incomplete computed-column declaration",
                field.name()
            )));
        }
    }
    let columns = computed_columns(schema);
    let declared_by_name: HashMap<&str, &ComputedColumn> = columns
        .iter()
        .map(|column| (column.name.as_str(), column))
        .collect();
    let assignment_columns = assignment_column_names(schema);
    for column in &columns {
        let field = schema.field_with_name(&column.name)?;
        if !field.is_nullable() {
            return Err(invalid(format!(
                "computed column '{}' must be nullable until a refresh fills it",
                column.name
            )));
        }
        match &column.kind {
            ComputedColumnKind::Sql { expression } => {
                let others: Vec<ArrowField> = schema
                    .fields()
                    .iter()
                    .filter(|f| f.name() != &column.name)
                    .map(|f| f.as_ref().clone())
                    .collect();
                let bound = bind(
                    Arc::new(ArrowSchema::new(others)),
                    &column.name,
                    expression,
                    session,
                )?;
                for input in &bound.roots {
                    if assignment_columns.contains(input) {
                        return Err(invalid(format!(
                            "computed column '{}' reads internal Function assignment column \
                             '{input}'",
                            column.name
                        )));
                    }
                    if let Some(group) = &column.output_group
                        && declared_by_name
                            .get(input.as_str())
                            .and_then(|upstream| upstream.output_group.as_ref())
                            == Some(group)
                    {
                        return Err(invalid(format!(
                            "'{}' reads '{input}', another column of the same output group; \
                             declare it separately",
                            column.name
                        )));
                    }
                }
                let expected_type = bound
                    .projected_blob_field
                    .as_ref()
                    .map_or(&bound.data_type, ArrowField::data_type);
                if expected_type != field.data_type() {
                    return Err(invalid(format!(
                        "computed column '{}' is declared as {} but its expression yields {}",
                        column.name,
                        field.data_type(),
                        expected_type
                    )));
                }
                if bound.projected_blob_field.is_some() != field.is_blob_v2() {
                    return Err(invalid(format!(
                        "computed column '{}' has mismatched Blob v2 semantics for its expression",
                        column.name
                    )));
                }
                let mut declared_inputs = column.inputs.clone();
                declared_inputs.sort();
                if declared_inputs != bound.inputs {
                    return Err(invalid(format!(
                        "computed column '{}' declares inputs {:?} but its expression reads {:?}",
                        column.name, declared_inputs, bound.inputs
                    )));
                }
            }
            // The binding validator below checks what a Function reads.
            ComputedColumnKind::Function { .. } => {}
            ComputedColumnKind::Unrecognized { kind } => {
                return Err(Error::NotSupported {
                    message: format!(
                        "computed column '{}' is defined by '{kind}', which this version \
                         of lancedb cannot fill",
                        column.name
                    ),
                });
            }
        }
    }
    ensure_supported_function_metadata(schema)
}

/// Reject fields carrying declaration metadata that did not come through
/// [`plan`]. One authority for creation, overwrite and raw transforms.
pub(crate) fn ensure_no_foreign_declarations<'a>(
    fields: impl IntoIterator<Item = &'a Arc<ArrowField>>,
) -> Result<()> {
    for field in fields {
        ensure_no_foreign_declaration(field)?;
    }
    Ok(())
}

fn ensure_no_foreign_declaration(field: &ArrowField) -> Result<()> {
    if field.metadata().keys().any(|k| is_declaration_key(k)) {
        return Err(Error::InvalidInput {
            message: format!(
                "field '{}' carries computed-column metadata; declare computed columns \
                 with add_columns().computed()",
                field.name()
            ),
        });
    }
    Ok(())
}

/// True for field-metadata keys that belong to a computed-column declaration.
///
/// A declaration is immutable through metadata edits: it is validated as a
/// whole at declare time, and rewriting any piece of it -- the flag, the
/// kind, the expression, the inputs -- would bypass that validation or move
/// a binding out from under a refresh. Drop the column and declare it again.
pub(crate) fn is_declaration_key(key: &str) -> bool {
    key == COMPUTED_COLUMN_META_KEY
        || key.starts_with("computed_column.")
        || key.starts_with("computed_refresh.")
}

/// Reject retyping a computed column itself.
///
/// A cast keeps the stored expression while changing the type it must yield
/// -- and lance's cast rewrites the field without its metadata, so the
/// declaration silently stops being one. Dropping and redeclaring is the
/// coherent way to change a computed column's type.
pub(crate) fn ensure_not_retyped(schema: &ArrowSchema, paths: &[&str]) -> Result<()> {
    for declaration in computed_columns(schema) {
        for path in paths {
            if declaration.name == root(path) {
                return Err(Error::InvalidInput {
                    message: format!(
                        "column '{}' is computed; drop it and declare it again to change \
                         its type",
                        declaration.name
                    ),
                });
            }
        }
    }
    Ok(())
}

/// The top-level column a path addresses, by the grammar lance resolves it
/// with, so a quoted spelling names the same column as a bare one.
pub(crate) fn field_root(path: &str) -> Result<String> {
    parse_field_path(path)
        .map_err(|e| Error::InvalidInput {
            message: format!("invalid column path '{path}': {e}"),
        })?
        .into_iter()
        .next()
        .ok_or_else(|| Error::InvalidInput {
            message: format!("column path '{path}' is empty"),
        })
}

/// The column a path names when it names the whole column, and `None` when it
/// addresses a field inside one. Retiring a binding takes the whole output;
/// a path into one is left to the ordinary guard to refuse.
pub(crate) fn whole_column(path: &str) -> Result<Option<String>> {
    let mut segments = parse_field_path(path)
        .map_err(|e| Error::InvalidInput {
            message: format!("invalid column path '{path}': {e}"),
        })?
        .into_iter();
    let column = segments.next().ok_or_else(|| Error::InvalidInput {
        message: format!("column path '{path}' is empty"),
    })?;
    Ok(segments.next().is_none().then_some(column))
}

/// [`field_root`], falling back to the text before the first dot for a
/// spelling lance would not resolve.
pub(crate) fn root(path: &str) -> String {
    field_root(path).unwrap_or_else(|_| path.split('.').next().unwrap_or(path).to_string())
}

/// A declaration's expression bound to a schema, ready to evaluate.
pub(crate) struct BoundExpression {
    /// The columns the expression names, as written; nested inputs keep
    /// their dotted path.
    pub inputs: Vec<String>,
    /// The top-level columns evaluation reads, in physical-expression order.
    /// A nested input appears through its root.
    pub roots: Vec<String>,
    /// The compiled expression.
    pub physical: Arc<dyn PhysicalExpr>,
    /// The type the expression yields.
    pub data_type: DataType,
    /// Blob v2 leaves the scan must materialize as `LargeBinary`.
    pub blob_paths: Vec<String>,
    /// A directly projected Blob v2 field whose semantics the output inherits.
    projected_blob_field: Option<ArrowField>,
    /// Field metadata of the expression's return field, e.g. a function's
    /// logical type.
    return_metadata: HashMap<String, String>,
}

/// Plans against `session`'s functions when given, else Lance's defaults.
fn session_planner(schema: SchemaRef, session: Option<&SessionContext>) -> Planner {
    match session {
        Some(session) => Planner::new_with_session(schema, session.clone()),
        None => Planner::new(schema),
    }
}

fn is_direct_field_projection(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::ScalarFunction(function)
            if function.name() == "get_field" && function.args.len() == 2 =>
        {
            is_direct_field_projection(&function.args[0])
                && matches!(
                    &function.args[1],
                    Expr::Literal(ScalarValue::Utf8(Some(_)), _)
                )
        }
        _ => false,
    }
}

fn projected_blob_field(schema: &ArrowSchema, expr: &Expr) -> Result<Option<ArrowField>> {
    if !is_direct_field_projection(expr) {
        return Ok(None);
    }
    let paths = Planner::column_names_in_expr(expr);
    let [path] = paths.as_slice() else {
        return Ok(None);
    };
    let (_, field) = resolve_arrow_field_path(schema, path)?;
    Ok(field.is_blob_v2().then_some(field))
}

fn collect_blob_paths(field: &ArrowField, parent: &[String], paths: &mut Vec<Vec<String>>) {
    let mut path = parent.to_vec();
    path.push(field.name().clone());
    if field.is_blob_v2() {
        paths.push(path);
        return;
    }
    match field.data_type() {
        DataType::Struct(children) => {
            for child in children {
                collect_blob_paths(child, &path, paths);
            }
        }
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => collect_blob_paths(child, &path, paths),
        _ => {}
    }
}

fn schema_blob_paths(schema: &ArrowSchema) -> Vec<Vec<String>> {
    let mut paths = Vec::new();
    for field in schema.fields() {
        collect_blob_paths(field, &[], &mut paths);
    }
    paths
}

fn transform_blob_field(
    field: &ArrowField,
    parent: &[String],
    materialized: &HashSet<Vec<String>>,
) -> ArrowField {
    let mut path = parent.to_vec();
    path.push(field.name().clone());
    if field.is_blob_v2() {
        if materialized.contains(&path) {
            return ArrowField::new(field.name(), DataType::LargeBinary, field.is_nullable());
        }
        return ArrowField::new(
            field.name(),
            BLOB_V2_DESC_FIELD.data_type().clone(),
            field.is_nullable(),
        )
        .with_metadata(BLOB_V2_DESC_FIELD.metadata().clone());
    }

    let data_type = match field.data_type() {
        DataType::Struct(children) => DataType::Struct(
            children
                .iter()
                .map(|child| Arc::new(transform_blob_field(child, &path, materialized)))
                .collect(),
        ),
        DataType::List(child) => {
            DataType::List(Arc::new(transform_blob_field(child, &path, materialized)))
        }
        DataType::LargeList(child) => {
            DataType::LargeList(Arc::new(transform_blob_field(child, &path, materialized)))
        }
        DataType::FixedSizeList(child, size) => DataType::FixedSizeList(
            Arc::new(transform_blob_field(child, &path, materialized)),
            *size,
        ),
        DataType::Map(child, sorted) => DataType::Map(
            Arc::new(transform_blob_field(child, &path, materialized)),
            *sorted,
        ),
        _ => return field.clone(),
    };
    ArrowField::new(field.name(), data_type, field.is_nullable())
        .with_metadata(field.metadata().clone())
}

fn blob_runtime_schema(schema: &ArrowSchema, materialized: &HashSet<Vec<String>>) -> SchemaRef {
    Arc::new(ArrowSchema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| Arc::new(transform_blob_field(field, &[], materialized)))
            .collect::<Fields>(),
        schema.metadata().clone(),
    ))
}

fn referenced_blob_paths(schema: &ArrowSchema, inputs: &[String]) -> Result<Vec<Vec<String>>> {
    let input_paths = inputs
        .iter()
        .map(|input| {
            parse_field_path(input).map_err(|error| Error::InvalidInput {
                message: format!("invalid computed-column input path '{input}': {error}"),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(schema_blob_paths(schema)
        .into_iter()
        .filter(|blob_path| {
            input_paths.iter().any(|input_path| {
                input_path.len() <= blob_path.len()
                    && input_path
                        .iter()
                        .zip(blob_path)
                        .all(|(input, blob)| input == blob)
            })
        })
        .collect())
}

/// Parse, resolve and compile `expression` against `schema`.
///
/// Inputs come from the expression as written, before optimization: the
/// simplifier can fold a referenced column out entirely (`true OR x > 0`),
/// and the guard protecting the stored SQL has to see every column the text
/// names, not just the ones the simplified form still reads.
pub(crate) fn bind(
    schema: SchemaRef,
    column: &str,
    expression: &str,
    session: Option<&SessionContext>,
) -> Result<BoundExpression> {
    let invalid = |message: String| Error::InvalidExpression {
        column: column.to_string(),
        message,
    };

    // Blob v2 is a semantic type whose runtime expression ABI is
    // `LargeBinary`. Parse against that ABI first so a direct Blob reference
    // is not mistaken for its storage descriptor struct.
    let all_blob_paths = schema_blob_paths(schema.as_ref())
        .into_iter()
        .collect::<HashSet<_>>();
    let parsing_schema = blob_runtime_schema(schema.as_ref(), &all_blob_paths);
    let planner = session_planner(parsing_schema, session);
    let parsed = planner
        .parse_expr(expression)
        .map_err(|e| invalid(e.to_string()))?;
    let projected_blob_field = projected_blob_field(schema.as_ref(), &parsed)?;

    // A declaration is evaluated more than once -- staging and writing are
    // separate passes, and a refresh years later replays the same text -- so
    // a function that can answer differently each time has no coherent value
    // to declare.
    let mut volatile = None;
    parsed
        .apply(|expr| {
            use datafusion_common::tree_node::TreeNodeRecursion;
            if let datafusion_expr::Expr::ScalarFunction(function) = expr
                && function.func.signature().volatility != datafusion_expr::Volatility::Immutable
            {
                volatile = Some(function.func.name().to_string());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(|e| invalid(e.to_string()))?;
    if let Some(function) = volatile {
        return Err(invalid(format!(
            "'{function}' is not deterministic; a computed column's expression must \
             yield the same value every time it is evaluated"
        )));
    }

    let mut inputs = Planner::column_names_in_expr(&parsed);
    inputs.sort();
    inputs.dedup();

    let blob_paths = referenced_blob_paths(schema.as_ref(), &inputs)?;
    let runtime_schema = blob_runtime_schema(
        schema.as_ref(),
        &blob_paths.iter().cloned().collect::<HashSet<_>>(),
    );

    // A nested input is recorded by its path but read through its root
    // column; Schema::index_of resolves top-level names only. Resolved here
    // rather than left to the planner so an unknown column names itself in
    // the error instead of surfacing as a plan failure.
    let mut indices = Vec::with_capacity(inputs.len());
    for input in &inputs {
        let index = runtime_schema
            .index_of(&root(input))
            .map_err(|_| invalid(format!("unknown column '{input}'")))?;
        if !indices.contains(&index) {
            indices.push(index);
        }
    }
    indices.sort_unstable();

    // Physical expressions address columns by position, so the planner that
    // compiles the expression has to be built on the projected schema
    // evaluation will actually read.
    let read_schema = Arc::new(
        runtime_schema
            .project(&indices)
            .map_err(|e| invalid(e.to_string()))?,
    );
    let roots = read_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();

    let runtime_planner = session_planner(runtime_schema, session);
    let optimized = runtime_planner
        .optimize_expr(parsed)
        .map_err(|e| invalid(e.to_string()))?;
    let physical = session_planner(read_schema.clone(), session)
        .create_physical_expr(&optimized)
        .map_err(|e| invalid(e.to_string()))?;
    let return_field = physical
        .return_field(read_schema.as_ref())
        .map_err(|e| invalid(e.to_string()))?;

    Ok(BoundExpression {
        inputs,
        roots,
        physical,
        data_type: return_field.data_type().clone(),
        blob_paths: blob_paths
            .iter()
            .map(|path| {
                let segments = path.iter().map(String::as_str).collect::<Vec<_>>();
                format_field_path_minimal(&segments)
            })
            .collect(),
        projected_blob_field,
        return_metadata: return_field.metadata().clone(),
    })
}

/// Resolve `(name, expression)` pairs against `schema` into fields carrying
/// their bindings.
///
/// Everything that can be known statically is checked here rather than at
/// refresh time: that the expression parses, that every column it reads
/// exists, and that the target name is free. A declaration that survives this
/// is one a refresh can always act on.
///
/// Each accepted column joins the schema the next one resolves against, so a
/// batch may declare `a` and then `b = a + 1` in one commit. Refresh order
/// then matters, and refresh enforces it: `b` is refused while `a` still has
/// unfilled rows.
fn plan_declarations(
    schema: SchemaRef,
    columns: &[(String, String)],
    session: Option<&SessionContext>,
) -> Result<Vec<ArrowField>> {
    if columns.is_empty() {
        return Err(Error::InvalidInput {
            message: "at least one computed column is required".into(),
        });
    }

    let assignment_columns = assignment_column_names(schema.as_ref());
    let mut schema = schema;
    let mut fields = Vec::with_capacity(columns.len());

    for (name, expression) in columns {
        if schema.field_with_name(name).is_ok() {
            return Err(Error::ColumnAlreadyExists { name: name.clone() });
        }

        let bound = bind(schema.clone(), name, expression, session)?;
        for input in &bound.roots {
            if assignment_columns.contains(input) {
                return Err(Error::InvalidInput {
                    message: format!(
                        "computed column '{name}' reads internal Function assignment column \
                         '{input}'"
                    ),
                });
            }
        }

        // Declared columns start entirely null, so nullability is a property
        // of the declaration rather than of what the expression yields.
        let computed_metadata = computed_column_metadata(expression, &bound.inputs);
        let projected = match bound.projected_blob_field {
            Some(source) => source.with_name(name),
            None => {
                ArrowField::new(name, bound.data_type, true).with_metadata(bound.return_metadata)
            }
        };
        // Keep the source's descriptive metadata, not its schema declarations.
        let projected = without_declarations(&projected);
        let mut metadata = projected.metadata().clone();
        metadata.extend(computed_metadata);
        let field = projected.with_nullable(true).with_metadata(metadata);
        schema = Arc::new(ArrowSchema::new_with_metadata(
            schema
                .fields()
                .iter()
                .cloned()
                .chain(std::iter::once(Arc::new(field.clone())))
                .collect::<Fields>(),
            schema.metadata().clone(),
        ));
        fields.push(field);
    }

    Ok(fields)
}

pub(crate) fn plan(
    schema: SchemaRef,
    columns: &[(String, String)],
    session: Option<&SessionContext>,
) -> Result<Vec<ArrowField>> {
    plan_declarations(schema, columns, session)
}

/// Run the schema-level checks of
/// [`AddColumnsBuilder::computed`](super::AddColumnsBuilder::computed) against
/// `schema` without committing: the Function-binding guard and the planning of
/// every declaration. For callers that stage declarations behind other work
/// and need those rejections before any of it lands.
///
/// Expressions may call the functions of `session`, the DataFusion session
/// the table's lance session carries (see
/// [`lance::session::Session::with_datafusion_session`]); `None` allows Lance's
/// defaults only.
///
/// Only the schema is consulted. Declaring also refuses a table with an RTE
/// write spec or retained SSTables; that is table state, checked at commit.
///
/// ```
/// # use std::sync::Arc;
/// # use arrow_schema::{DataType, Field, Schema};
/// use lancedb::table::computed_columns::validate_declarations;
///
/// let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
/// let declarations = vec![
///     ("a".to_string(), "x + 1".to_string()),
///     ("b".to_string(), "a * 2".to_string()),
/// ];
/// assert!(validate_declarations(schema.clone(), &declarations, None).is_ok());
/// assert!(validate_declarations(schema, &[("c".into(), "random()".into())], None).is_err());
/// ```
pub fn validate_declarations(
    schema: SchemaRef,
    columns: &[(String, String)],
    session: Option<&SessionContext>,
) -> Result<()> {
    ensure_not_function_bound(
        schema.as_ref(),
        "schema evolution",
        columns.iter().map(|(name, _)| name),
    )?;
    plan(schema, columns, session).map(drop)
}

/// Build the transform that declares `columns` against `schema`.
///
/// An all-null column is how a binding with no values yet is carried into a
/// commit; that it is spelled `AllNulls` is a detail of the commit, not of the
/// column, which is why this is internal and
/// [`AddColumnsBuilder::computed`](super::AddColumnsBuilder::computed) is the
/// public way in.
pub(crate) fn declare(
    schema: SchemaRef,
    columns: &[(String, String)],
    session: Option<&SessionContext>,
) -> Result<NewColumnTransform> {
    let fields = plan_declarations(schema, columns, session)?;
    Ok(NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(
        fields,
    ))))
}

/// Commit a declaration of a kind this version does not produce, the way a
/// newer lancedb would leave one behind. Bypasses admission, which exists to
/// stop exactly this through the public API.
#[cfg(test)]
pub(super) async fn add_foreign_kind(table: &crate::Table, name: &str, kind: &str) {
    let field = ArrowField::new(name, DataType::Int32, true).with_metadata(HashMap::from([
        (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
        (KIND_META_KEY.to_string(), kind.to_string()),
        (INPUTS_META_KEY.to_string(), r#"["x"]"#.to_string()),
    ]));
    super::schema_evolution::commit_add_columns(
        table.as_native().unwrap(),
        NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(vec![field]))),
        None,
    )
    .await
    .unwrap();
}

/// Admit a table's initial data: every declaration it carries is validated,
/// and the stream refuses any batch with values in a computed column, whose
/// values come from refresh alone. One boundary for every way a table is
/// created.
pub(crate) fn admit_create_source<S: lance_datafusion::utils::StreamingWriteSource>(
    batches: S,
    session: Option<&SessionContext>,
) -> Result<UnfilledDeclarations<S>> {
    let schema = batches.arrow_schema();
    ensure_declarations_are_planned(&schema, session)?;
    let declared = computed_columns(&schema)
        .into_iter()
        .map(|c| c.name)
        .collect();
    Ok(UnfilledDeclarations {
        inner: batches,
        declared,
    })
}

/// A write source whose computed columns must arrive unfilled.
pub(crate) struct UnfilledDeclarations<S> {
    inner: S,
    declared: Vec<String>,
}

impl<S: lance_datafusion::utils::StreamingWriteSource> lance_datafusion::utils::StreamingWriteSource
    for UnfilledDeclarations<S>
{
    fn arrow_schema(&self) -> SchemaRef {
        self.inner.arrow_schema()
    }

    fn into_stream(self) -> datafusion_physical_plan::SendableRecordBatchStream {
        if self.declared.is_empty() {
            return self.inner.into_stream();
        }
        let schema = self.inner.arrow_schema();
        let declared = self.declared;
        let stream = self.inner.into_stream().map(move |batch| {
            let batch = batch?;
            ensure_batch_writes_no_computed_values(&declared, &batch)
                .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
            Ok(batch)
        });
        Box::pin(datafusion_physical_plan::stream::RecordBatchStreamAdapter::new(schema, stream))
    }
}

/// Test fixtures for a table carrying a Function binding, shared by the
/// write-path tests. No local path declares a binding, so these stamp one
/// the way the server does.
#[cfg(test)]
pub(crate) mod test_support {
    use arrow_array::record_batch;

    use super::{
        FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL, FUNCTION_BINDINGS_META_KEY,
        ensure_supported_function_metadata, function_bindings_metadata,
        function_computed_column_metadata,
    };
    use crate::Table;
    use crate::connect;
    use crate::function::FunctionBinding;

    /// A table carrying the fixture binding: `title` and `body` are its
    /// inputs, `search_text` and `search_token_count` its outputs, `spare`
    /// nobody's. Stamped the way the server does it, since no local path
    /// declares a binding.
    pub async fn bound_table() -> Table {
        let batch = record_batch!(
            ("title", Utf8, ["a"]),
            ("body", Utf8, ["b"]),
            ("search_text", Utf8, ["a b"]),
            ("search_token_count", Int64, [2]),
            ("spare", Int32, [1])
        )
        .unwrap();
        bound_table_from(batch).await
    }

    /// [`bound_table`] over a caller's batch, which must carry `title`, `body`,
    /// `search_text` and `search_token_count`.
    pub async fn bound_table_from(batch: arrow_array::RecordBatch) -> Table {
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn.create_table("bound", batch).execute().await.unwrap();
        stamp_bindings(&table, &[text_features_binding("")]).await;
        table
    }

    /// The fixture binding, its id and output names suffixed so a table can
    /// carry more than one.
    pub fn text_features_binding(suffix: &str) -> FunctionBinding {
        let raw = include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        );
        if suffix.is_empty() {
            return FunctionBinding::from_json(raw).unwrap();
        }
        FunctionBinding::from_json(
            &raw.replace("fb_01K3TEXT", &format!("fb_01K3TEXT{suffix}"))
                .replace("search_text", &format!("search_text{suffix}"))
                .replace("search_token_count", &format!("search_token_count{suffix}")),
        )
        .unwrap()
    }

    /// Stamp bindings the way the server does it, since no local path
    /// declares one: the envelope on the schema, a declaration marker on
    /// every output field.
    pub async fn stamp_bindings(table: &Table, bindings: &[FunctionBinding]) {
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        dataset
            .update_schema_metadata(vec![(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                Some(function_bindings_metadata(bindings).unwrap()),
            )])
            .await
            .unwrap();
        let schema = dataset.schema();
        let outputs = bindings
            .iter()
            .flat_map(|binding| {
                let inputs = binding
                    .inputs()
                    .iter()
                    .map(|input| input.field_path.clone())
                    .collect::<Vec<_>>();
                let assignment = binding.assignment().map(|assignment| {
                    (
                        assignment.output_name.clone(),
                        FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                    )
                });
                binding
                    .outputs()
                    .iter()
                    .map(|output| (output.output_name.clone(), output.output_ordinal))
                    .chain(assignment)
                    .map(move |(name, ordinal)| {
                        (
                            schema.field(&name).unwrap().id as u32,
                            function_computed_column_metadata(
                                binding.binding_id(),
                                ordinal,
                                &inputs,
                            ),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        dataset.replace_field_metadata(outputs).await.unwrap();
        native.dataset.update(dataset);
        ensure_supported_function_metadata(&table.schema().await.unwrap()).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{RecordBatch, record_batch};
    use arrow_schema::{DataType, TimeUnit};
    use futures::TryStreamExt;
    use lance::dataset::ColumnAlteration;

    use super::*;
    use crate::connect;
    use crate::query::{ExecutableQuery, QueryBase, Select};
    use crate::{Error, Table};

    #[test]
    fn gpu_worker_defaults_round_trip_independently_of_totals() {
        let options = super::ComputedColumnOptions {
            gpu_class: Some("any".into()),
            gpu_count: Some(2),
            total_gpu_count: Some(8),
            ..Default::default()
        };
        let metadata = options.metadata().unwrap();
        assert_eq!(metadata["computed_column.gpu_count"], "2");
        assert_eq!(metadata["computed_column.total_gpu_count"], "8");
        assert_eq!(
            super::ComputedColumnOptions::from_metadata(&metadata).unwrap(),
            options
        );
        assert!(
            super::ComputedColumnOptions {
                gpu_count: Some(0),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            super::ComputedColumnOptions {
                gpu_count: Some(4),
                total_gpu_count: Some(2),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn computed_default_resource_metadata_round_trips_partial_dimensions() {
        let options = super::ComputedColumnOptions {
            total_cpu_millis: Some(8000),
            total_memory_bytes: None,
            total_gpu_count: Some(0),
            ..Default::default()
        };
        let metadata = options.metadata().unwrap();
        assert_eq!(metadata["computed_column.total_cpu_millis"], "8000");
        assert_eq!(metadata["computed_column.total_gpu_count"], "0");
        assert!(!metadata.contains_key("computed_column.total_memory_bytes"));
        assert_eq!(
            super::ComputedColumnOptions::from_metadata(&metadata).unwrap(),
            options
        );
        for invalid in ["0", "-1", "1.5", "18446744073709551616"] {
            let malformed =
                HashMap::from([("computed_column.total_cpu_millis".into(), invalid.into())]);
            assert!(super::ComputedColumnOptions::from_metadata(&malformed).is_err());
        }
    }

    #[test]
    fn computed_auto_refresh_resource_budget_applies_to_function_outputs() {
        let function_field = |name: &str, ordinal: u32| {
            ArrowField::new(name, DataType::Int32, true).with_metadata(HashMap::from([
                (
                    super::COMPUTED_COLUMN_META_KEY.to_string(),
                    "true".to_string(),
                ),
                (
                    super::KIND_META_KEY.to_string(),
                    super::FUNCTION_KIND.to_string(),
                ),
                (
                    super::FUNCTION_BINDING_ID_META_KEY.to_string(),
                    "binding-1".to_string(),
                ),
                (
                    super::FUNCTION_OUTPUT_ORDINAL_META_KEY.to_string(),
                    ordinal.to_string(),
                ),
                ("custom".to_string(), "preserved".to_string()),
            ]))
        };
        let schema = ArrowSchema::new(vec![
            ArrowField::new("input", DataType::Int32, true),
            function_field("first", 0),
            function_field("second", 1),
            function_field("assignment", super::FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL),
        ]);
        let budget = crate::table::FunctionWorkerResourceBudget::new(8_000, 17_179_869_184)
            .with_total_gpu_count(2);
        let updated = super::ComputedColumnOptions {
            total_cpu_millis: Some((budget).total_cpu_millis),
            total_memory_bytes: Some((budget).total_memory_bytes),
            total_gpu_count: Some((budget).total_gpu_count),
            ..Default::default()
        }
        .apply_to_schema(&schema)
        .unwrap();

        for name in ["first", "second"] {
            let metadata = updated.field_with_name(name).unwrap().metadata();
            assert_eq!(
                metadata.get("computed_column.total_cpu_millis"),
                Some(&"8000".to_string())
            );
            assert_eq!(
                metadata.get("custom").map(String::as_str),
                Some("preserved")
            );
        }
        assert!(
            !updated
                .field_with_name("assignment")
                .unwrap()
                .metadata()
                .contains_key("computed_column.total_cpu_millis")
        );
    }

    /// The gate's reproducer: the validator applies the same schema-level
    /// guard declaring does, so a staging caller is refused before it commits
    /// anything else.
    #[test]
    fn test_validate_declarations_matches_schema_admission_barriers() {
        let schema = Arc::new(ArrowSchema::new_with_metadata(
            vec![ArrowField::new("x", DataType::Int32, true)],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                "not valid binding metadata".to_string(),
            )]),
        ));
        let declarations = vec![("a".to_string(), "x + 1".to_string())];
        assert!(super::validate_declarations(schema, &declarations, None).is_err());
    }

    #[test]
    fn list_children_match_by_type_but_struct_children_by_identity() {
        use arrow_schema::Field as F;

        // Lance rewrites a list item's name and nullability on write, so the
        // stored field is no longer identical to what was declared. Comparing
        // those by type keeps a table with a vector output usable.
        let declared =
            DataType::FixedSizeList(Arc::new(F::new("item", DataType::Float32, false)), 4);
        let stored = DataType::FixedSizeList(Arc::new(F::new("item", DataType::Float32, true)), 4);
        assert!(super::function_output_type_matches(&declared, &stored));

        let renamed =
            DataType::FixedSizeList(Arc::new(F::new("element", DataType::Float32, true)), 4);
        assert!(super::function_output_type_matches(&declared, &renamed));

        // The dimension is still part of the declaration.
        let resized = DataType::FixedSizeList(Arc::new(F::new("item", DataType::Float32, true)), 8);
        assert!(!super::function_output_type_matches(&declared, &resized));

        // Struct children keep comparing by name and nullability.
        let struct_declared =
            DataType::Struct(vec![F::new("changed", DataType::Boolean, false)].into());
        let struct_nullable =
            DataType::Struct(vec![F::new("changed", DataType::Boolean, true)].into());
        let struct_renamed =
            DataType::Struct(vec![F::new("altered", DataType::Boolean, false)].into());
        assert!(super::function_output_type_matches(
            &struct_declared,
            &struct_declared
        ));
        assert!(!super::function_output_type_matches(
            &struct_declared,
            &struct_nullable
        ));
        assert!(!super::function_output_type_matches(
            &struct_declared,
            &struct_renamed
        ));

        // A list nested inside a struct gets the list rule.
        let nested_declared = DataType::Struct(
            vec![F::new(
                "tokens",
                DataType::List(Arc::new(F::new("item", DataType::Utf8, false))),
                true,
            )]
            .into(),
        );
        let nested_stored = DataType::Struct(
            vec![F::new(
                "tokens",
                DataType::List(Arc::new(F::new("item", DataType::Utf8, true))),
                true,
            )]
            .into(),
        );
        assert!(super::function_output_type_matches(
            &nested_declared,
            &nested_stored
        ));
    }

    #[test]
    fn output_arrow_type_grammar_matches_the_shared_golden() {
        let golden: serde_json::Value =
            serde_json::from_str(crate::test_fixtures::FUNCTION_ARROW_TYPES_JSON).unwrap();
        let valid = golden["valid"].as_array().unwrap().iter();
        for case in valid.chain(golden["server_only"].as_array().unwrap()) {
            let raw = case["arrow_type"].as_str().unwrap();
            let parsed = super::parse_output_arrow_type(raw)
                .unwrap_or_else(|error| panic!("{raw}: {error}"));
            assert_eq!(
                serde_json::to_value(&parsed).unwrap(),
                case["json"],
                "{raw}"
            );
        }
        for raw in golden["invalid"].as_array().unwrap() {
            let raw = raw.as_str().unwrap();
            assert!(
                super::parse_output_arrow_type(raw).is_err(),
                "{raw:?} should be rejected"
            );
        }
    }

    async fn table_with_ints(name: &str) -> Table {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("x", Int32, [1, 2, 3])).unwrap();
        conn.create_table(name, batch).execute().await.unwrap()
    }

    /// Declare `columns` the way a caller would: plan the expressions, then
    /// add them through the ordinary column API.
    async fn add_computed(table: &Table, columns: &[(String, String)]) -> Result<u64> {
        let mut builder = table.add_columns();
        for (name, expression) in columns {
            builder = builder.computed(name, expression);
        }
        Ok(builder.execute().await?.version)
    }

    async fn declared(table: &Table) -> Vec<ComputedColumn> {
        computed_columns(table.schema().await.unwrap().as_ref())
    }

    /// Echoes an Int32 and tags its return field, like a function with a
    /// logical type.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Tagged(datafusion_expr::Signature);

    impl datafusion_expr::ScalarUDFImpl for Tagged {
        fn name(&self) -> &str {
            "tagged"
        }

        fn signature(&self) -> &datafusion_expr::Signature {
            &self.0
        }

        fn return_type(&self, _: &[DataType]) -> datafusion_common::Result<DataType> {
            Ok(DataType::Int32)
        }

        fn return_field_from_args(
            &self,
            _: datafusion_expr::ReturnFieldArgs,
        ) -> datafusion_common::Result<arrow_schema::FieldRef> {
            Ok(Arc::new(
                ArrowField::new("tagged", DataType::Int32, true)
                    .with_metadata(HashMap::from([("tag".into(), "yes".into())])),
            ))
        }

        fn invoke_with_args(
            &self,
            args: datafusion_expr::ScalarFunctionArgs,
        ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
            Ok(args.args[0].clone())
        }
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_declarations_plan_against_the_session_functions() {
        let functions = SessionContext::new();
        functions.register_udf(datafusion_expr::ScalarUDF::new_from_impl(Tagged(
            datafusion_expr::Signature::exact(
                vec![DataType::Int32],
                datafusion_expr::Volatility::Immutable,
            ),
        )));
        let session =
            Arc::new(lance::session::Session::default().with_datafusion_session(functions));
        let conn = connect("memory://")
            .session(session)
            .execute()
            .await
            .unwrap();
        let batch = record_batch!(("x", Int32, [1, 2, 3]), ("y", Int32, [4, 5, 6])).unwrap();
        let table = conn
            .create_table("session_functions", batch)
            .execute()
            .await
            .unwrap();

        add_computed(&table, &[("t".into(), "tagged(x)".into())])
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        assert_eq!(
            schema.field_with_name("t").unwrap().metadata().get("tag"),
            Some(&"yes".to_string())
        );
        table.refresh_column("t").await.unwrap();
        // Dropping a column re-plans every declaration on the table.
        table.drop_columns(&["y"]).await.unwrap();

        let batches = table
            .query()
            .select(Select::columns(&["t"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let expected = record_batch!(("t", Int32, [1, 2, 3])).unwrap();
        assert_eq!(batches[0].column(0).as_ref(), expected.column(0).as_ref());

        let plain = table_with_ints("no_session").await;
        let err = add_computed(&plain, &[("t".into(), "tagged(x)".into())])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("tagged"), "{err}");
    }

    /// A projection keeps its source's descriptive metadata, not its schema
    /// declarations: a copy of the primary key is not a primary key.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_projecting_the_primary_key_drops_its_declaration() {
        let conn = connect("memory://").execute().await.unwrap();
        let ints = record_batch!(("x", Int32, [1, 2, 3])).unwrap();
        let schema = ArrowSchema::new(vec![
            ArrowField::new("x", DataType::Int32, false)
                .with_metadata(HashMap::from([("note".into(), "kept".into())])),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), ints.columns().to_vec()).unwrap();
        let table = conn
            .create_table("key_projection", batch)
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["x"]).await.unwrap();

        add_computed(&table, &[("copy".into(), "x".into())])
            .await
            .unwrap();
        let schema = table.schema().await.unwrap();
        let copy = schema.field_with_name("copy").unwrap();
        assert!(
            !copy
                .metadata()
                .keys()
                .any(|key| key.starts_with("lance-schema:")),
            "{copy:?}"
        );
        assert_eq!(copy.metadata().get("note"), Some(&"kept".to_string()));
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_declare_infers_type_and_inputs() {
        let table = table_with_ints("declare_infers").await;
        let initial = table.version().await.unwrap();

        let version = add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();
        assert!(version > initial);

        let schema = table.schema().await.unwrap();
        let field = schema.field_with_name("doubled").unwrap();
        assert_eq!(field.data_type(), &DataType::Int32);
        assert!(field.is_nullable());

        assert_eq!(
            declared(&table).await,
            vec![ComputedColumn {
                name: "doubled".into(),
                kind: ComputedColumnKind::Sql {
                    expression: "x * 2".into()
                },
                inputs: vec!["x".into()],
                output_group: None,
            }]
        );
    }

    #[test]
    fn test_direct_blob_projection_inherits_semantics() {
        let schema = Arc::new(ArrowSchema::new(vec![crate::blob("image", false)]));
        let fields = plan(
            schema,
            &[
                ("first".to_string(), "image".to_string()),
                ("second".to_string(), "first".to_string()),
            ],
            None,
        )
        .unwrap();

        for field in &fields {
            assert!(field.is_blob_v2());
            assert!(field.is_nullable());
        }
        assert_eq!(
            fields[1]
                .metadata()
                .get(EXPRESSION_META_KEY)
                .map(String::as_str),
            Some("first")
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_create_empty_table_accepts_direct_blob_projection_schema() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let base_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            crate::blob("image", true),
        ]));
        let t1 = db
            .create_empty_table("blob_source", base_schema)
            .execute()
            .await
            .unwrap();
        t1.add_columns()
            .computed("first", "image")
            .computed("second", "first")
            .execute()
            .await
            .unwrap();

        let schema = t1.schema().await.unwrap();
        let t2 = db
            .create_empty_table("blob_clone", schema.clone())
            .execute()
            .await
            .unwrap();
        let cloned = t2.schema().await.unwrap();
        assert!(cloned.field_with_name("first").unwrap().is_blob_v2());
        assert!(cloned.field_with_name("second").unwrap().is_blob_v2());

        // A forged LargeBinary declaration for a direct Blob v2 projection is rejected.
        let forged_binary_fields: Vec<ArrowField> = schema
            .fields()
            .iter()
            .map(|field| {
                if field.name() == "first" {
                    let meta = field
                        .metadata()
                        .iter()
                        .filter(|(k, _)| !k.starts_with("ARROW:extension:"))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    ArrowField::new("first", DataType::LargeBinary, true).with_metadata(meta)
                } else {
                    field.as_ref().clone()
                }
            })
            .collect();
        let err = db
            .create_empty_table(
                "blob_forged_binary",
                Arc::new(ArrowSchema::new(forged_binary_fields)),
            )
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

        // A forged Struct declaration missing Blob v2 extension metadata is also rejected.
        let forged_struct_fields: Vec<ArrowField> = schema
            .fields()
            .iter()
            .map(|field| {
                if field.name() == "first" {
                    let meta = field
                        .metadata()
                        .iter()
                        .filter(|(k, _)| !k.starts_with("ARROW:extension:"))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    field.as_ref().clone().with_metadata(meta)
                } else {
                    field.as_ref().clone()
                }
            })
            .collect();
        let err = db
            .create_empty_table(
                "blob_forged_struct",
                Arc::new(ArrowSchema::new(forged_struct_fields)),
            )
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
    }

    #[test]
    fn test_blob_expression_transformation_does_not_inherit_semantics() {
        let schema = Arc::new(ArrowSchema::new(vec![crate::blob("image", true)]));
        let fields = plan(
            schema,
            &[("payload".to_string(), "coalesce(image, image)".to_string())],
            None,
        )
        .unwrap();

        assert!(!fields[0].is_blob_v2());
        assert_eq!(fields[0].data_type(), &DataType::LargeBinary);
    }

    /// The binding reaches the schema only if `AllNulls` carries per-field
    /// metadata through the commit. The whole representation rests on it.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_all_nulls_preserves_field_metadata() {
        let table = table_with_ints("metadata_survives").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let schema = table.schema().await.unwrap();
        let metadata = schema.field_with_name("doubled").unwrap().metadata();
        assert_eq!(
            metadata.get(COMPUTED_COLUMN_META_KEY).map(String::as_str),
            Some("true")
        );
        assert_eq!(metadata.get(KIND_META_KEY).map(String::as_str), Some("sql"));
        assert_eq!(
            metadata.get(EXPRESSION_META_KEY).map(String::as_str),
            Some("x * 2")
        );
        assert_eq!(
            metadata.get(INPUTS_META_KEY).map(String::as_str),
            Some(r#"["x"]"#)
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_declared_column_is_all_null() {
        let table = table_with_ints("declare_is_null").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let batches = table
            .query()
            .select(Select::columns(&["doubled"]))
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 3);
        for batch in &batches {
            assert_eq!(batch["doubled"].null_count(), batch.num_rows());
        }
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_unknown_column_fails_at_declare_time() {
        let table = table_with_ints("unknown_input").await;
        let err = add_computed(&table, &[("bad".into(), "missing + 1".into())])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidExpression { column, .. } if column == "bad"));

        let schema = table.schema().await.unwrap();
        assert!(schema.field_with_name("bad").is_err());
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_unparsable_expression_fails_at_declare_time() {
        let table = table_with_ints("bad_syntax").await;
        let err = add_computed(&table, &[("bad".into(), "x *".into())])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidExpression { column, .. } if column == "bad"));
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name("bad")
                .is_err()
        );
    }

    /// A user-defined function is an expression like any other; only its
    /// resolution is missing. When a registry-aware planner exists this
    /// becomes a supported declaration rather than a new API.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_unregistered_function_is_rejected_for_now() {
        let table = table_with_ints("udf_not_yet").await;
        let err = add_computed(&table, &[("vec".into(), "embed(x)".into())])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidExpression { column, .. } if column == "vec"));
        assert!(
            table
                .schema()
                .await
                .unwrap()
                .field_with_name("vec")
                .is_err()
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_existing_column_name_is_rejected() {
        let table = table_with_ints("name_taken").await;
        let err = add_computed(&table, &[("x".into(), "x * 2".into())])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ColumnAlreadyExists { name } if name == "x"));
        assert!(declared(&table).await.is_empty());
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_constant_expression_needs_no_inputs() {
        let table = table_with_ints("constant").await;
        add_computed(&table, &[("answer".into(), "42".into())])
            .await
            .unwrap();

        let declared = declared(&table).await;
        assert_eq!(declared.len(), 1);
        assert!(declared[0].inputs.is_empty());
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_multiple_columns_in_one_commit() {
        let table = table_with_ints("multi").await;
        let initial = table.version().await.unwrap();

        add_computed(
            &table,
            &[
                ("plus".into(), "x + 1".into()),
                ("squared".into(), "x * x".into()),
            ],
        )
        .await
        .unwrap();

        assert_eq!(table.version().await.unwrap(), initial + 1);
        let declared = declared(&table).await;
        assert_eq!(declared.len(), 2);
        assert_eq!(declared[0].name, "plus");
        assert_eq!(declared[1].name, "squared");
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_duplicate_declaration_in_one_call_is_rejected() {
        let table = table_with_ints("dupe").await;
        let err = add_computed(
            &table,
            &[
                ("dup".into(), "x + 1".into()),
                ("dup".into(), "x + 2".into()),
            ],
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::ColumnAlreadyExists { name } if name == "dup"));
        assert!(declared(&table).await.is_empty());
    }

    /// A batch may build on itself: one commit, and the later entry's inputs
    /// name the earlier one.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_declaration_may_read_one_declared_before_it() {
        let table = table_with_ints("chain").await;
        let before = table.version().await.unwrap();
        add_computed(
            &table,
            &[("a".into(), "x + 1".into()), ("b".into(), "a * 2".into())],
        )
        .await
        .unwrap();
        assert_eq!(table.version().await.unwrap(), before + 1);
        let declared = declared(&table).await;
        assert_eq!(declared[1].name, "b");
        assert_eq!(declared[1].inputs, vec!["a".to_string()]);

        // Order is the dependency order; reading ahead is still unknown.
        let err = add_computed(
            &table,
            &[("c".into(), "d + 1".into()), ("d".into(), "x + 1".into())],
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::InvalidExpression { column, .. } if column == "c"));
        assert!(
            validate_declarations(
                table.schema().await.unwrap(),
                &[("e".into(), "random()".into())],
                None,
            )
            .is_err()
        );
    }

    /// A column added by an ordinary transform is materialized, not bound, so
    /// it carries no declaration to report.
    #[tokio::test]
    async fn test_ordinary_columns_are_not_reported_as_computed() {
        let table = table_with_ints("plain").await;
        assert!(declared(&table).await.is_empty());

        table
            .add_columns()
            .transform(NewColumnTransform::SqlExpressions(vec![(
                "eager".into(),
                "x * 2".into(),
            )]))
            .execute()
            .await
            .unwrap();
        assert!(declared(&table).await.is_empty());
    }

    /// Built-in functions type the column the same way an operator does.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_builtin_function_inference() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("name", Utf8, ["ada", "grace"]), ("n", Int32, [-1, 2])).unwrap();
        let table = conn
            .create_table("builtins", batch)
            .execute()
            .await
            .unwrap();

        add_computed(
            &table,
            &[
                ("shout".into(), "upper(name)".into()),
                ("width".into(), "length(name)".into()),
                ("magnitude".into(), "abs(n)".into()),
            ],
        )
        .await
        .unwrap();

        let schema = table.schema().await.unwrap();
        assert_eq!(
            schema.field_with_name("shout").unwrap().data_type(),
            &DataType::Utf8
        );
        assert_eq!(
            schema.field_with_name("magnitude").unwrap().data_type(),
            &DataType::Int32
        );
        // length() returns a width-dependent integer type; assert it is one
        // rather than pinning which.
        assert!(
            schema
                .field_with_name("width")
                .unwrap()
                .data_type()
                .is_integer()
        );

        let declared = declared(&table).await;
        assert_eq!(declared.len(), 3);
        assert_eq!(declared[0].inputs, vec!["name".to_string()]);
        assert_eq!(declared[2].inputs, vec!["n".to_string()]);
    }

    /// The reason the kind is tagged: a declaration written by a newer version
    /// has to read back as a computed column this one cannot evaluate, not as
    /// an ordinary column. Reported as absent it would be refreshable by
    /// nothing and redeclarable over, silently.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_unrecognized_kind_is_reported_rather_than_hidden() {
        let table = table_with_ints("foreign_kind").await;
        super::add_foreign_kind(&table, "embedding", "udf").await;

        assert_eq!(
            declared(&table).await,
            vec![ComputedColumn {
                name: "embedding".into(),
                kind: ComputedColumnKind::Unrecognized { kind: "udf".into() },
                inputs: vec!["x".into()],
                output_group: None,
            }]
        );

        let err = add_computed(&table, &[("embedding".into(), "x * 2".into())])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));
    }

    /// A kind is what makes a declaration readable at all, so the flag alone
    /// is half-formed in the same way a missing expression is.
    #[test]
    fn test_flag_without_a_kind_is_not_a_declaration() {
        let field =
            ArrowField::new("half", DataType::Int32, true).with_metadata(HashMap::from([(
                COMPUTED_COLUMN_META_KEY.to_string(),
                "true".to_string(),
            )]));
        assert_eq!(computed_column_from_field(&field), None);
    }

    /// A SQL declaration is its expression; without one there is nothing to
    /// refresh from.
    #[test]
    fn test_sql_kind_without_an_expression_is_not_a_declaration() {
        let field = ArrowField::new("half", DataType::Int32, true).with_metadata(HashMap::from([
            (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
            (KIND_META_KEY.to_string(), SQL_KIND.to_string()),
        ]));
        assert_eq!(computed_column_from_field(&field), None);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_inputs_are_deduplicated_and_sorted() {
        let conn = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("b", Int32, [1, 2]), ("a", Int32, [3, 4])).unwrap();
        let table = conn.create_table("dedupe", batch).execute().await.unwrap();

        add_computed(&table, &[("total".into(), "b + a + b".into())])
            .await
            .unwrap();

        assert_eq!(
            declared(&table).await[0].inputs,
            vec!["a".to_string(), "b".to_string()]
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_dropping_an_input_is_refused() {
        let table = table_with_ints("drop_input").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let err = table.drop_columns(&["x"]).await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("doubled")),
            "{err:?}"
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_renaming_an_input_is_refused() {
        let table = table_with_ints("rename_input").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let err = table
            .alter_columns(&[ColumnAlteration::new("x".into()).rename("y".into())])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("doubled")),
            "{err:?}"
        );
    }

    /// Nothing resolves against nullability, so it is not a rebinding.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_altering_an_input_nullability_is_allowed() {
        let table = table_with_ints("nullable_input").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        table
            .alter_columns(&[ColumnAlteration::new("x".into()).set_nullable(true)])
            .await
            .unwrap();
    }

    /// The gate's reproducer: a volatile function evaluates differently in
    /// the counting and writing passes, so the declared value is incoherent.
    /// Refused at declare time.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_volatile_expression_is_refused() {
        let table = table_with_ints("volatile_expr").await;
        let err = add_computed(&table, &[("maybe".into(), "random() < 0.5".into())])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidExpression { message, .. }
                if message.contains("random") && message.contains("deterministic")),
            "{err:?}"
        );
    }

    /// The gate's reproducer: the simplifier folds `true OR x > 0` to a
    /// constant, but the stored SQL still names `x`, so the recorded inputs
    /// must too -- otherwise dropping `x` is allowed and refresh breaks.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_inputs_survive_expression_optimization() {
        let table = table_with_ints("optimized_inputs").await;
        add_computed(&table, &[("flag".into(), "true OR x > 0".into())])
            .await
            .unwrap();

        assert_eq!(declared(&table).await[0].inputs, vec!["x".to_string()]);
        let err = table.drop_columns(&["x"]).await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("flag")),
            "{err:?}"
        );
    }

    /// The gate's reproducer: casting a computed column rewrites the field
    /// without its metadata, silently destroying the declaration.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_retyping_the_computed_column_is_refused() {
        use arrow_schema::DataType as ArrowDataType;

        let table = table_with_ints("retype_computed").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let err = table
            .alter_columns(&[ColumnAlteration::new("doubled".into()).cast_to(ArrowDataType::Int64)])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("computed")),
            "{err:?}"
        );

        // The declaration survives the refused change.
        table.refresh_column("doubled").await.unwrap();
    }

    /// A declaration cannot be edited, fabricated or erased through field
    /// metadata: it is validated as a whole at declare time.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_declaration_metadata_is_immutable() {
        use crate::table::FieldMetadataUpdate;

        let table = table_with_ints("metadata_tamper").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        // Moving the binding.
        let err = table
            .update_field_metadata(&[
                FieldMetadataUpdate::new("doubled").set(EXPRESSION_META_KEY, "x * 3")
            ])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

        // Fabricating a declaration on a plain column.
        let err = table
            .update_field_metadata(&[FieldMetadataUpdate::new("x")
                .set(COMPUTED_COLUMN_META_KEY, "true")
                .set(KIND_META_KEY, SQL_KIND)
                .set(EXPRESSION_META_KEY, "x")])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

        // Erasing the declaration wholesale.
        let err = table
            .update_field_metadata(&[FieldMetadataUpdate::new("doubled")
                .set("note", "hi")
                .replace()])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

        // Ordinary metadata on a computed column still merges.
        table
            .update_field_metadata(&[FieldMetadataUpdate::new("doubled").set("note", "hi")])
            .await
            .unwrap();
        table.refresh_column("doubled").await.unwrap();
    }

    /// The gate's reproducer: only refresh materializes a declared column;
    /// a direct write would store an arbitrary durable value.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_computed_column_cannot_be_written_directly() {
        let table = table_with_ints("direct_write").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let batch = record_batch!(("x", Int32, [4]), ("doubled", Int32, [999])).unwrap();
        let err = table.add(batch.clone()).execute().await.unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("refresh")),
            "{err:?}"
        );

        let err = table
            .update()
            .column("doubled", "999")
            .execute()
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));

        let mut merge = table.merge_insert(&["x"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let err = merge
            .execute(Box::new(arrow_array::RecordBatchIterator::new(
                vec![Ok(batch.clone())],
                batch.schema(),
            )))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));

        // The append that omits the column still works.
        let plain = record_batch!(("x", Int32, [4])).unwrap();
        table.add(plain).execute().await.unwrap();
    }

    /// The gate's reproducer: the reciprocal of the declare-under-spec check.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_installing_an_lsm_spec_over_computed_columns_is_refused() {
        use crate::table::RTEWriteSpec;

        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "x",
            DataType::Int32,
            false,
        )]));
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::Int32Array::from(vec![1, 2])) as _],
        )
        .unwrap();
        let table = conn
            .create_table("lsm_after", batch)
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["x"]).await.unwrap();
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let err = table
            .enable_rte(RTEWriteSpec::unsharded())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("computed")),
            "{err:?}"
        );
        assert!(table.get_rte_spec().await.unwrap().is_none());
    }

    /// The gate's reproducer: declaration metadata is admitted only through
    /// the validated declare path, never smuggled through a raw transform.
    #[tokio::test]
    async fn test_forged_declaration_metadata_is_rejected() {
        let table = table_with_ints("forged_metadata").await;
        let field =
            ArrowField::new("doubled", DataType::Int32, true).with_metadata(HashMap::from([
                (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
                (KIND_META_KEY.to_string(), SQL_KIND.to_string()),
                (EXPRESSION_META_KEY.to_string(), "x * 2".to_string()),
                (INPUTS_META_KEY.to_string(), "[]".to_string()),
            ]));
        let err = table
            .add_columns()
            .transform(NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(
                vec![field],
            ))))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("computed()")),
            "{err:?}"
        );
        assert!(declared(&table).await.is_empty());
    }

    /// The gate's reproducer: SQL INSERT is a write path too.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_sql_insert_cannot_write_a_computed_column() {
        use datafusion::prelude::SessionContext;

        let table = table_with_ints("sql_insert").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let provider =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("t", Arc::new(provider)).unwrap();

        let result = async {
            ctx.sql("INSERT INTO t (x, doubled) VALUES (4, 999)")
                .await?
                .collect()
                .await
        }
        .await;
        let err = result.unwrap_err().to_string();
        assert!(err.contains("refresh"), "{err}");
    }

    /// The gate's reproducer: an overwrite must not smuggle in a filled
    /// declaration.
    #[tokio::test]
    async fn test_overwrite_cannot_inject_a_declaration() {
        use crate::table::AddDataMode;

        let table = table_with_ints("overwrite_inject").await;
        let field =
            ArrowField::new("doubled", DataType::Int32, true).with_metadata(HashMap::from([
                (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
                (KIND_META_KEY.to_string(), SQL_KIND.to_string()),
                (EXPRESSION_META_KEY.to_string(), "x * 2".to_string()),
            ]));
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("x", DataType::Int32, true),
            field,
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![1])) as _,
                Arc::new(arrow_array::Int32Array::from(vec![999])) as _,
            ],
        )
        .unwrap();

        let err = table
            .add(batch)
            .mode(AddDataMode::Overwrite)
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("declare")),
            "{err:?}"
        );
    }

    /// A create carries a declaration only if it re-plans completely; this
    /// one lacks its inputs and is refused before its forged value matters.
    #[tokio::test]
    async fn test_create_table_cannot_inject_a_declaration() {
        let conn = connect("memory://").execute().await.unwrap();
        let field =
            ArrowField::new("doubled", DataType::Int32, true).with_metadata(HashMap::from([
                (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
                (KIND_META_KEY.to_string(), SQL_KIND.to_string()),
                (EXPRESSION_META_KEY.to_string(), "x * 2".to_string()),
            ]));
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("x", DataType::Int32, true),
            field,
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![1])) as _,
                Arc::new(arrow_array::Int32Array::from(vec![999])) as _,
            ],
        )
        .unwrap();
        let err = conn
            .create_table("forged_create", batch)
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("computed column 'doubled'")),
            "{err:?}"
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_sql_insert_omitting_computed_is_allowed() {
        use datafusion::prelude::SessionContext;

        let table = table_with_ints("sql_insert_omitted").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let provider =
            crate::table::datafusion::BaseTableAdapter::try_new(table.base_table().clone())
                .await
                .unwrap();
        ctx.register_table("t", Arc::new(provider)).unwrap();
        ctx.sql("INSERT INTO t (x) VALUES (4)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        table.checkout_latest().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 4);
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_a_nested_computed_field_cannot_be_renamed() {
        let table = table_with_ints("computed_struct_rename").await;
        add_computed(&table, &[("payload".into(), "named_struct('a', x)".into())])
            .await
            .unwrap();

        let err = table
            .alter_columns(&[ColumnAlteration::new("payload.a".into()).rename("b".into())])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("payload")),
            "{err:?}"
        );
    }

    /// Stale handles must not commit the computed/RTE state in either order.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_stale_handles_cannot_mix_computed_and_lsm() {
        use crate::table::RTEWriteSpec;

        let tmp_dir = tempfile::tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "x",
            DataType::Int32,
            false,
        )]));
        let batch = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int32Array::from(vec![1])) as _],
        )
        .unwrap();
        let conn = connect(uri).execute().await.unwrap();
        let table = conn.create_table("mix", batch).execute().await.unwrap();
        table.set_unenforced_primary_key(["x"]).await.unwrap();
        let stale = conn.open_table("mix").execute().await.unwrap();

        // Declare on one handle; the stale handle must not install a spec.
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();
        let err = stale
            .enable_rte(RTEWriteSpec::unsharded())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }), "install won");

        // Reverse order on fresh tables.
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::Int32Array::from(vec![1])) as _],
        )
        .unwrap();
        let table = conn.create_table("mix2", batch).execute().await.unwrap();
        table.set_unenforced_primary_key(["x"]).await.unwrap();
        let stale = conn.open_table("mix2").execute().await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();
        let err = add_computed(&stale, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }), "declare won");
    }

    /// Rows written through the RTE keep the spec installed, since
    /// `disable_rte` refuses while they are unmerged, so declaration refuses.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_unset_with_retained_lsm_rows_cannot_admit_a_declaration() {
        use crate::table::RTEWriteSpec;
        use arrow_array::{Int64Array, RecordBatchIterator};

        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("value", DataType::Int64, false),
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])) as _,
                Arc::new(Int64Array::from(vec![10, 20])) as _,
            ],
        )
        .unwrap();
        let table = conn
            .create_table("t", batch.clone())
            .execute()
            .await
            .unwrap();
        table.set_unenforced_primary_key(["id"]).await.unwrap();
        table.enable_rte(RTEWriteSpec::unsharded()).await.unwrap();

        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all()
            .use_rte(true);
        merge
            .execute(Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema)))
            .await
            .unwrap();
        // The RTE holds the written rows, so unsetting it is refused.
        table.disable_rte().await.unwrap_err();

        let err = add_computed(&table, &[("doubled".into(), "value * 2".into())])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::NotSupported { message } if message.contains("LSM")),
            "{err:?}"
        );
    }

    /// A declaration does not read itself, so it travels with its binding.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_dropping_the_computed_column_is_allowed() {
        let table = table_with_ints("drop_computed").await;
        add_computed(&table, &[("doubled".into(), "x * 2".into())])
            .await
            .unwrap();

        table.drop_columns(&["doubled"]).await.unwrap();
        assert!(declared(&table).await.is_empty());
    }

    fn function_input_schema() -> ArrowSchema {
        ArrowSchema::new(vec![
            ArrowField::new("title", DataType::Utf8, true),
            ArrowField::new("body", DataType::Utf8, true),
        ])
    }

    fn named_struct_application(columns: &str) -> FunctionApplication {
        FunctionApplication::from_json(&format!(
            r#"{{
                "function":{{"name":"text_features","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"}},
                "inputs":[
                    {{"parameter":"title","kind":"column","value":{{"path":"title"}}}},
                    {{"parameter":"body","kind":"column","value":{{"path":"body"}}}}
                ],
                "output":{{"kind":"named_struct","fields":[
                    {{"name":"normalized_text","arrow_type":"utf8","nullable":false}},
                    {{"name":"token_count","arrow_type":"int64","nullable":false}}
                ]}},
                "columns":{columns}
            }}"#
        ))
        .unwrap()
    }

    fn blob_application(output: &str) -> FunctionApplication {
        FunctionApplication::from_json(&format!(
            r#"{{
                "function":{{"name":"blob_features","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"}},
                "inputs":[
                    {{"parameter":"image","kind":"column","value":{{"path":"image"}}}}
                ],
                "output":{output}
            }}"#
        ))
        .unwrap()
    }

    fn exact_arrow_type(field: ArrowField) -> String {
        let json =
            lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![field])).unwrap();
        serde_json::to_string(json.fields[0].r#type.as_ref()).unwrap()
    }

    fn single_input_application(path: &str) -> FunctionApplication {
        FunctionApplication::from_json(
            &serde_json::json!({
                "function": {"name": "inspect", "version": "1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs": [{
                    "parameter": "value",
                    "kind": "column",
                    "value": {"path": path}
                }],
                "output": {"kind": "scalar", "arrow_type": "int64", "nullable": false}
            })
            .to_string(),
        )
        .unwrap()
    }

    #[test]
    fn test_table_function_is_refused_as_a_column() {
        let mut value = serde_json::to_value(single_input_application("value")).unwrap();
        value["output"] = serde_json::json!({
            "kind": "table",
            "fields": [{"name": "text", "arrow_type": "string", "nullable": false}]
        });
        let application = FunctionApplication::from_json(&value.to_string()).unwrap();
        assert_eq!(application.output().kind, "table");
        let schema = ArrowSchema::new(vec![ArrowField::new("value", DataType::Int64, false)]);
        let error = plan_function_outputs(&schema, &application, Some("out")).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("call it in FROM, not as a column"),
            "{error}"
        );
    }

    fn nullable_scalar_application() -> FunctionApplication {
        FunctionApplication::from_json(
            &serde_json::json!({
                "function": {"name": "nullable_scalar", "version": "1", "object_id": "fixture", "location": "memory:///fixture", "manifest_digest": "sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs": [{
                    "parameter": "value",
                    "kind": "column",
                    "value": {"path": "value"}
                }],
                "output": {"kind": "scalar", "arrow_type": "int64", "nullable": true}
            })
            .to_string(),
        )
        .unwrap()
    }

    fn binding_from_plan(plan: &FunctionDeclarationPlan) -> FunctionBinding {
        let inputs = plan
            .input_bindings
            .iter()
            .enumerate()
            .map(|(index, input)| {
                serde_json::json!({
                    "parameter": input.parameter,
                    "field_id": index,
                    "field_path": input.field_path,
                    "arrow_type": input.arrow_type,
                    "nullable": input.nullable,
                })
            })
            .collect::<Vec<_>>();
        let outputs = plan
            .outputs
            .iter()
            .zip(&plan.output_schema.fields)
            .enumerate()
            .map(|(index, (output, field))| {
                serde_json::json!({
                    "result_field": output.result_field,
                    "output_name": output.output_name,
                    "output_field_id": 100 + index,
                    "output_ordinal": output.output_ordinal,
                    "arrow_type": canonical_input_arrow_type(field).unwrap(),
                    "nullable": false,
                })
            })
            .collect::<Vec<_>>();
        FunctionBinding::from_json(
            &serde_json::json!({
                "binding_id": "fb_blob",
                "function": plan.application.function(),
                "inputs": inputs,
                "outputs": outputs,
                "input_schema": plan.input_schema,
                "output_schema": plan.output_schema,
            })
            .to_string(),
        )
        .unwrap()
    }

    fn full_blob_field(name: &str, nullable: bool) -> ArrowField {
        ArrowField::new(
            name,
            DataType::Struct(lance_core::datatypes::BLOB_V2_LOGICAL_FIELDS.clone()),
            nullable,
        )
        .with_metadata(crate::blob(name, nullable).metadata().clone())
    }

    fn function_binding_schema(title_nullable: bool, body_nullable: bool) -> ArrowSchema {
        ArrowSchema::new(vec![
            ArrowField::new("title", DataType::Utf8, title_nullable),
            ArrowField::new("body", DataType::Utf8, body_nullable),
            ArrowField::new("search_text", DataType::Utf8, true),
            ArrowField::new("search_token_count", DataType::Int64, true),
        ])
    }

    fn valid_function_binding_schema(
        title_nullable: bool,
        body_nullable: bool,
        binding: &FunctionBinding,
    ) -> ArrowSchema {
        let mut fields = function_binding_schema(title_nullable, body_nullable)
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        let inputs = binding.input_columns();
        for output in binding.outputs() {
            let index = fields
                .iter()
                .position(|field| field.name() == &output.output_name)
                .unwrap();
            fields[index] = fields[index]
                .clone()
                .with_metadata(function_computed_column_metadata(
                    binding.binding_id(),
                    output.output_ordinal,
                    &inputs,
                ));
        }
        if let Some(assignment) = binding.assignment() {
            fields.push(
                ArrowField::new(&assignment.output_name, DataType::Boolean, true).with_metadata(
                    function_computed_column_metadata(
                        binding.binding_id(),
                        FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                        &inputs,
                    ),
                ),
            );
        }
        ArrowSchema::new(fields)
    }

    #[test]
    fn input_writes_preserve_the_assignment_column_guard() {
        let mut raw: Value = serde_json::to_value(test_support::text_features_binding("")).unwrap();
        raw["assignment"] = serde_json::json!({
            "output_name": "__function_assignment_fb_01K3TEXT", "output_field_id": -1,
        });
        raw["outputs"][0]["nullable"] = Value::Bool(true);
        raw["outputs"][1]["nullable"] = Value::Bool(true);
        raw["output_schema"]["fields"].as_array_mut().unwrap().push(serde_json::json!({
            "name": "__function_assignment_fb_01K3TEXT", "nullable": true, "type": {"type": "bool"},
        }));
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let schema = ArrowSchema::new_with_metadata(
            valid_function_binding_schema(true, true, &binding)
                .fields()
                .to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.into(),
                function_bindings_metadata(&[binding]).unwrap(),
            )]),
        );
        ensure_not_written(&schema, ["title", "body"]).unwrap();
        for output in [
            "search_text",
            "search_token_count",
            "__function_assignment_fb_01K3TEXT",
        ] {
            assert!(ensure_not_written(&schema, [output]).is_err(), "{output}");
        }
    }

    #[test]
    fn test_non_nullable_function_inputs_can_bind_to_nullable_parameters() {
        let binding = FunctionBinding::from_json(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();

        ensure_binding_matches_schema(
            &valid_function_binding_schema(false, false, &binding),
            &binding,
        )
        .unwrap();
    }

    /// The scoped guard refuses exactly the columns a binding uses -- input
    /// roots, outputs and the assignment column -- and nothing else.
    #[test]
    fn test_function_bound_columns_are_the_only_ones_refused() {
        let mut raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        raw_binding["outputs"][0]["nullable"] = Value::Bool(true);
        raw_binding["outputs"][1]["nullable"] = Value::Bool(true);
        raw_binding["assignment"] = serde_json::json!({
            "output_name": "__function_assignment_fb_01K3TEXT",
            "output_field_id": -1,
        });
        raw_binding["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": "__function_assignment_fb_01K3TEXT",
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw_binding).unwrap();
        let mut fields = valid_function_binding_schema(true, true, &binding)
            .fields()
            .to_vec();
        fields.push(Arc::new(ArrowField::new("spare", DataType::Int32, true)));
        let schema = ArrowSchema::new_with_metadata(
            fields,
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&binding)).unwrap(),
            )]),
        );

        ensure_not_function_bound(
            &schema,
            "schema evolution",
            ["spare", "spare.nested", "new", "`spare`", "`spare.nested`"],
        )
        .unwrap();
        for path in [
            "title",
            "body.nested",
            "search_text",
            "search_token_count",
            "__function_assignment_fb_01K3TEXT",
            "`title`",
            "`body`.nested",
            "`search_text`",
        ] {
            let err = ensure_not_function_bound(&schema, "schema evolution", [path]).unwrap_err();
            assert!(
                matches!(&err, Error::InvalidInput { message }
                    if message.contains("a Function binding reads or writes it")),
                "{path}: {err:?}"
            );
        }
        // A spelling lance cannot resolve is refused rather than compared as text.
        let err = ensure_not_function_bound(&schema, "schema evolution", ["`title"]).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("invalid column path")),
            "{err:?}"
        );
    }

    #[test]
    fn test_binding_accepts_server_owned_assignment_columns() {
        let mut raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        raw_binding["outputs"][0]["nullable"] = Value::Bool(true);
        raw_binding["outputs"][1]["nullable"] = Value::Bool(true);
        let without_assignment: FunctionBinding =
            serde_json::from_value(raw_binding.clone()).unwrap();
        ensure_binding_matches_schema(
            &valid_function_binding_schema(true, true, &without_assignment),
            &without_assignment,
        )
        .unwrap();

        raw_binding["assignment"] = serde_json::json!({
            "output_name": "__function_assignment_fb_01K3TEXT",
            "output_field_id": -1,
        });
        raw_binding["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": "__function_assignment_fb_01K3TEXT",
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw_binding).unwrap();
        ensure_binding_matches_schema(
            &valid_function_binding_schema(true, true, &binding),
            &binding,
        )
        .unwrap();

        let schema = ArrowSchema::new_with_metadata(
            valid_function_binding_schema(true, true, &binding)
                .fields()
                .to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&binding)).unwrap(),
            )]),
        );
        ensure_supported_function_metadata(&schema).unwrap();

        let assignment_name = &binding.assignment().unwrap().output_name;
        let fields = schema
            .fields()
            .iter()
            .filter(|field| field.name() != assignment_name)
            .cloned()
            .collect::<Vec<_>>();
        let hidden = ArrowSchema::new_with_metadata(fields.clone(), schema.metadata().clone());
        ensure_supported_function_metadata(&hidden).unwrap();

        // The assignment field's type and metadata belong to the server.
        let mut fields = fields;
        fields.push(Arc::new(
            ArrowField::new(assignment_name, DataType::Int32, false).with_metadata(HashMap::from(
                [
                    (COMPUTED_COLUMN_META_KEY.into(), "true".into()),
                    (KIND_META_KEY.into(), "server_owned".into()),
                ],
            )),
        ));
        let changed = ArrowSchema::new_with_metadata(fields, schema.metadata().clone());
        ensure_supported_function_metadata(&changed).unwrap();

        // Describe metadata may also omit the internal output-schema field.
        let mut raw = serde_json::to_value(&binding).unwrap();
        raw["output_schema"]["fields"].as_array_mut().unwrap().pop();
        let binding_without_assignment_field: FunctionBinding =
            serde_json::from_value(raw).unwrap();
        ensure_binding_matches_schema(&hidden, &binding_without_assignment_field).unwrap();

        let mut metadata: Value =
            serde_json::from_str(schema.metadata().get(FUNCTION_BINDINGS_META_KEY).unwrap())
                .unwrap();
        metadata["bindings"][0]["assignment"]["future"] = Value::Bool(true);
        let future_schema = ArrowSchema::new_with_metadata(
            schema.fields().to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                serde_json::to_string(&metadata).unwrap(),
            )]),
        );
        assert!(matches!(
            ensure_supported_function_metadata(&future_schema),
            Err(Error::NotSupported { .. })
        ));
    }

    #[test]
    fn test_nullable_scalar_application_plans_one_nullable_output() {
        let input = ArrowField::new("value", DataType::Int64, false);
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input]),
            &nullable_scalar_application(),
            Some("maybe"),
        )
        .unwrap();

        assert_eq!(plan.application.output().nullable, Some(true));
        assert_eq!(plan.outputs.len(), 1);
        assert_eq!(plan.outputs[0].result_field, WHOLE_RESULT_FIELD);
        assert_eq!(plan.outputs[0].output_name, "maybe");
        assert_eq!(plan.outputs[0].output_ordinal, 0);
        assert_eq!(plan.output_schema.fields.len(), 1);
        assert!(plan.output_schema.fields[0].nullable);
        assert_eq!(plan.output_schema.fields[0].r#type.r#type, "int64");
    }

    #[test]
    fn test_invalid_nullable_scalar_applications_fail_closed() {
        let input = ArrowField::new("value", DataType::Int64, false);
        let schema = ArrowSchema::new(vec![input]);

        let mut missing_nullability = serde_json::to_value(nullable_scalar_application()).unwrap();
        missing_nullability["output"]
            .as_object_mut()
            .unwrap()
            .remove("nullable");
        let application = FunctionApplication::from_json(&missing_nullability.to_string()).unwrap();
        let err = plan_function_application(&schema, &application, Some("maybe")).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("declare nullability")),
            "{err:?}"
        );

        let nullable_blob =
            blob_application(r#"{"kind":"scalar","arrow_type":"blob_v2","nullable":true}"#);
        let err = plan_function_application(
            &ArrowSchema::new(vec![crate::blob("image", false)]),
            &nullable_blob,
            Some("copy"),
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("Blob v2") && message.contains("nullable")),
            "{err:?}"
        );
    }

    #[test]
    fn test_nullable_scalar_binding_accepts_server_owned_assignment() {
        let input = ArrowField::new("value", DataType::Int64, false);
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input.clone()]),
            &nullable_scalar_application(),
            Some("maybe"),
        )
        .unwrap();
        let assignment_name = "__function_assignment_nullable_scalar";
        let mut raw = serde_json::to_value(binding_from_plan(&plan)).unwrap();
        raw["outputs"][0]["nullable"] = Value::Bool(true);
        raw["assignment"] = serde_json::json!({
            "output_name": assignment_name,
            "output_field_id": -1,
        });
        raw["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": assignment_name,
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let output = ArrowField::new("maybe", DataType::Int64, true).with_metadata(
            function_computed_column_metadata(binding.binding_id(), 0, &["value".into()]),
        );
        let assignment = ArrowField::new(assignment_name, DataType::Boolean, true).with_metadata(
            function_computed_column_metadata(
                binding.binding_id(),
                FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                &["value".into()],
            ),
        );

        let schema = ArrowSchema::new(vec![input.clone(), output.clone(), assignment]);
        ensure_binding_matches_schema(&schema, &binding).unwrap();
        let hidden = ArrowSchema::new(vec![input, output]);
        ensure_binding_matches_schema(&hidden, &binding).unwrap();

        let schema = ArrowSchema::new_with_metadata(
            schema.fields().to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&binding)).unwrap(),
            )]),
        );
        ensure_supported_function_metadata(&schema).unwrap();
    }

    #[test]
    fn test_non_nullable_scalar_binding_rejects_server_owned_assignment() {
        let input = ArrowField::new("value", DataType::Int64, false);
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input.clone()]),
            &single_input_application("value"),
            Some("maybe"),
        )
        .unwrap();
        let assignment_name = "__function_assignment_non_nullable_scalar";
        let mut raw = serde_json::to_value(binding_from_plan(&plan)).unwrap();
        raw["assignment"] = serde_json::json!({
            "output_name": assignment_name,
            "output_field_id": -1,
        });
        raw["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": assignment_name,
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let output = ArrowField::new("maybe", DataType::Int64, true).with_metadata(
            function_computed_column_metadata(binding.binding_id(), 0, &["value".into()]),
        );
        let assignment = ArrowField::new(assignment_name, DataType::Boolean, true).with_metadata(
            function_computed_column_metadata(
                binding.binding_id(),
                FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                &["value".into()],
            ),
        );

        let err = ensure_binding_matches_schema(
            &ArrowSchema::new(vec![input, output, assignment]),
            &binding,
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("nullable scalar")),
            "{err:?}"
        );
    }

    #[test]
    fn test_named_struct_whole_binding_rejects_server_owned_assignment() {
        let plan = plan_function_application(
            &function_input_schema(),
            &named_struct_application("{}"),
            Some("features"),
        )
        .unwrap();
        let assignment_name = "__function_assignment_whole_struct";
        let mut raw = serde_json::to_value(binding_from_plan(&plan)).unwrap();
        raw["outputs"][0]["nullable"] = Value::Bool(true);
        raw["assignment"] = serde_json::json!({
            "output_name": assignment_name,
            "output_field_id": -1,
        });
        raw["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": assignment_name,
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let output =
            lance_namespace::schema::convert_json_arrow_field(&plan.output_schema.fields[0])
                .unwrap()
                .with_metadata(function_computed_column_metadata(
                    binding.binding_id(),
                    0,
                    &["title".into(), "body".into()],
                ));
        let assignment = ArrowField::new(assignment_name, DataType::Boolean, true).with_metadata(
            function_computed_column_metadata(
                binding.binding_id(),
                FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                &["title".into(), "body".into()],
            ),
        );
        let mut fields = function_input_schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        fields.push(output);
        fields.push(assignment);

        let err = ensure_binding_matches_schema(&ArrowSchema::new(fields), &binding).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("nullable scalar")),
            "{err:?}"
        );
    }

    #[test]
    fn test_blob_whole_binding_rejects_server_owned_assignment() {
        let input = crate::blob("image", false);
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input.clone()]),
            &blob_application(r#"{"kind":"scalar","arrow_type":"blob_v2","nullable":false}"#),
            Some("thumbnail"),
        )
        .unwrap();
        let assignment_name = "__function_assignment_whole_blob";
        let mut raw = serde_json::to_value(binding_from_plan(&plan)).unwrap();
        raw["outputs"][0]["nullable"] = Value::Bool(true);
        raw["assignment"] = serde_json::json!({
            "output_name": assignment_name,
            "output_field_id": -1,
        });
        raw["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": assignment_name,
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let mut metadata = full_blob_field("thumbnail", true).metadata().clone();
        metadata.extend(function_computed_column_metadata(
            binding.binding_id(),
            0,
            &["image".into()],
        ));
        let output = full_blob_field("thumbnail", true).with_metadata(metadata);
        let assignment = ArrowField::new(assignment_name, DataType::Boolean, true).with_metadata(
            function_computed_column_metadata(
                binding.binding_id(),
                FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                &["image".into()],
            ),
        );

        let err = ensure_binding_matches_schema(
            &ArrowSchema::new(vec![input, output, assignment]),
            &binding,
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("nullable scalar")),
            "{err:?}"
        );
    }

    #[test]
    fn test_nullable_function_input_cannot_bind_to_non_nullable_parameter() {
        let mut raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        raw_binding["inputs"][0]["nullable"] = Value::Bool(false);
        raw_binding["input_schema"]["fields"][0]["nullable"] = Value::Bool(false);
        let binding: FunctionBinding = serde_json::from_value(raw_binding).unwrap();

        let err = ensure_binding_matches_schema(
            &valid_function_binding_schema(true, false, &binding),
            &binding,
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("input column 'title' is nullable")
                    && message.contains("parameter 'title'")
                    && message.contains("binding 'fb_01K3TEXT'")
                    && message.contains("non-nullable")),
            "{err:?}"
        );
    }

    #[test]
    fn test_second_binding_rejects_outputs_without_reciprocal_metadata() {
        let binding = FunctionBinding::from_json(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        let schema = ArrowSchema::new_with_metadata(
            function_binding_schema(true, true).fields().to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&binding)).unwrap(),
            )]),
        );

        let err = plan_function_application(
            &schema,
            &named_struct_application(
                r#"{"normalized_text":"secondary_text","token_count":"secondary_token_count"}"#,
            ),
            None,
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("declaration metadata")
                    && message.contains("fb_01K3TEXT")),
            "{err:?}"
        );
    }

    #[test]
    fn test_persisted_nested_input_keeps_leaf_level_validation() {
        let mut raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        raw_binding["inputs"][0]["field_path"] = Value::String("title.value".to_string());
        let binding: FunctionBinding = serde_json::from_value(raw_binding).unwrap();
        let title = ArrowField::new(
            "title",
            DataType::Struct(vec![ArrowField::new("value", DataType::Utf8, true)].into()),
            true,
        );
        let mut fields = vec![title, ArrowField::new("body", DataType::Utf8, true)];
        fields.extend(binding.outputs().iter().map(|output| {
            let data_type = match output.arrow_type.as_str() {
                "utf8" => DataType::Utf8,
                "int64" => DataType::Int64,
                other => panic!("unexpected fixture output type {other}"),
            };
            ArrowField::new(&output.output_name, data_type, true).with_metadata(
                function_computed_column_metadata(
                    binding.binding_id(),
                    output.output_ordinal,
                    &["title.value".into(), "body".into()],
                ),
            )
        }));

        ensure_binding_matches_schema(&ArrowSchema::new(fields), &binding).unwrap();
    }

    /// The fixture binding with `body` bound to an expression under `parameter`.
    fn expression_input_binding(parameter: &str) -> Value {
        let mut raw: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        raw.as_object_mut().unwrap().remove("future_binding");
        raw["inputs"].as_array_mut().unwrap().pop();
        raw["input_schema"]["fields"][1]["type"] = serde_json::json!({
            "type": "list",
            "fields": [{"name": "item", "nullable": true, "type": {
                "type": "struct",
                "fields": [{"name": "t", "nullable": false, "type": {"type": "int64"}}],
            }}],
        });
        raw["expression_inputs"] = serde_json::json!([{
            "parameter": parameter,
            "expression": "windows(body, title)",
            "columns": ["body", "title"],
        }]);
        raw
    }

    #[rstest::rstest]
    #[case::bound_parameter("body", true)]
    #[case::parameter_absent_from_the_input_schema("other", false)]
    fn test_expression_inputs_take_their_field_from_the_input_schema(
        #[case] parameter: &str,
        #[case] valid: bool,
    ) {
        let raw = expression_input_binding(parameter);
        ensure_known_binding_shape(&raw).unwrap();
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        assert_eq!(binding.input_columns(), ["title", "body"]);
        let schema = valid_function_binding_schema(true, true, &binding);
        let checked = ensure_binding_matches_schema(&schema, &binding);
        assert_eq!(checked.is_ok(), valid, "{checked:?}");
    }

    #[test]
    fn test_expression_inputs_reject_fields_from_a_newer_contract() {
        let mut raw = expression_input_binding("body");
        raw["expression_inputs"][0]["dialect"] = Value::String("v2".to_string());
        let err = ensure_known_binding_shape(&raw).unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
    }

    /// Mirrors the literal case: a reader that predates expression inputs
    /// refuses the envelope instead of dropping the columns they read.
    #[rstest::rstest]
    #[case::expression_only(false)]
    #[case::beside_a_literal(true)]
    fn test_expression_function_bindings_use_envelope_version_3(#[case] literal: bool) {
        let mut raw = expression_input_binding("body");
        if literal {
            raw["input_schema"]["fields"].as_array_mut().unwrap().push(
                serde_json::json!({"name": "limit", "nullable": true, "type": {"type": "int64"}}),
            );
            raw["literal_inputs"] = serde_json::json!([{"parameter": "limit", "value": 3}]);
        }
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let metadata = function_bindings_metadata(std::slice::from_ref(&binding)).unwrap();
        let mut envelope: Value = serde_json::from_str(&metadata).unwrap();
        assert_eq!(envelope["version"], 3);
        let schema = valid_function_binding_schema(true, true, &binding).with_metadata(
            HashMap::from([(FUNCTION_BINDINGS_META_KEY.to_string(), metadata.clone())]),
        );
        ensure_supported_function_metadata(&schema).unwrap();
        let decoded = function_bindings(&schema).unwrap();
        assert_eq!(function_bindings_metadata(&decoded).unwrap(), metadata);
        assert!(protected_roots(&decoded).unwrap().contains("body"));

        envelope["version"] = serde_json::json!(2);
        let downgraded = schema.with_metadata(HashMap::from([(
            FUNCTION_BINDINGS_META_KEY.to_string(),
            envelope.to_string(),
        )]));
        let err = function_bindings(&downgraded).unwrap_err().to_string();
        assert!(err.contains("require metadata version 3"), "{err}");
    }

    #[test]
    fn test_literal_function_application_keeps_only_column_dependencies() {
        let mut value = serde_json::to_value(single_input_application("title")).unwrap();
        value["inputs"] = serde_json::json!([
            {"parameter": "count", "kind": "literal", "value": 16},
            {"parameter": "text", "kind": "column", "value": {"path": "title"}},
            {"parameter": "optional", "kind": "literal", "value": null}
        ]);
        let application = FunctionApplication::from_json(&value.to_string()).unwrap();
        let plan =
            plan_function_application(&function_input_schema(), &application, Some("result"))
                .unwrap();
        assert_eq!(plan.binding_metadata_version, 2);
        assert_eq!(plan.input_bindings.len(), 1);
        assert_eq!(plan.input_bindings[0].parameter, "text");
        assert_eq!(plan.input_bindings[0].field_path, "title");
        assert_eq!(plan.input_schema.fields.len(), 1);
        assert_eq!(plan.input_schema.fields[0].name, "text");
        assert_eq!(
            serde_json::to_value(plan.application).unwrap()["inputs"],
            value["inputs"]
        );
        value["inputs"][0]["parameter"] = serde_json::json!("text");
        let duplicate = FunctionApplication::from_json(&value.to_string()).unwrap();
        assert!(
            plan_function_application(&function_input_schema(), &duplicate, Some("result"))
                .unwrap_err()
                .to_string()
                .contains("duplicate Function parameter")
        );
    }

    #[test]
    fn test_literal_function_metadata_survives_schema_mutation_guards() {
        let legacy = FunctionBinding::from_json(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        let legacy_envelope: Value = serde_json::from_str(
            &function_bindings_metadata(std::slice::from_ref(&legacy)).unwrap(),
        )
        .unwrap();
        assert_eq!(legacy_envelope["version"], 1);
        let mut value = serde_json::to_value(&legacy).unwrap();
        value["inputs"].as_array_mut().unwrap().pop();
        value["literal_inputs"] = serde_json::json!([{"parameter": "body", "value": null}]);
        let binding = FunctionBinding::from_json(&value.to_string()).unwrap();
        let raw = function_bindings_metadata(std::slice::from_ref(&binding)).unwrap();
        let mut envelope: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(envelope["version"], 2);
        assert_eq!(
            envelope["bindings"][0]["literal_inputs"],
            value["literal_inputs"]
        );
        let schema = valid_function_binding_schema(true, true, &binding);
        let schema = schema.with_metadata(HashMap::from([(
            FUNCTION_BINDINGS_META_KEY.to_string(),
            raw.clone(),
        )]));
        ensure_supported_function_metadata(&schema).unwrap();
        let decoded = function_bindings(&schema).unwrap();
        assert_eq!(decoded.as_slice(), std::slice::from_ref(&binding));
        assert_eq!(function_bindings_metadata(&decoded).unwrap(), raw);
        assert!(!protected_roots(&decoded).unwrap().contains("body"));

        envelope["version"] = serde_json::json!(1);
        let downgraded = schema.clone().with_metadata(HashMap::from([(
            FUNCTION_BINDINGS_META_KEY.to_string(),
            envelope.to_string(),
        )]));
        assert!(
            function_bindings(&downgraded)
                .unwrap_err()
                .to_string()
                .contains("require metadata version 2")
        );

        value["literal_inputs"][0]["parameter"] = serde_json::json!("title");
        assert!(
            FunctionBinding::from_json(&value.to_string())
                .unwrap_err()
                .to_string()
                .contains("duplicate Function parameter")
        );
    }

    #[test]
    fn test_literal_function_binding_requires_complete_input_schema() {
        let mut value: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        value["inputs"].as_array_mut().unwrap().pop();
        value["literal_inputs"] = serde_json::json!([{"parameter": "body", "value": null}]);
        value["input_schema"]["fields"][1]["nullable"] = serde_json::json!(false);
        let binding = FunctionBinding::from_json(&value.to_string()).unwrap();
        let schema = valid_function_binding_schema(true, true, &binding);
        assert!(
            ensure_binding_matches_schema(&schema, &binding)
                .unwrap_err()
                .to_string()
                .contains("invalid literal")
        );
        value["input_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .pop();
        let missing = FunctionBinding::from_json(&value.to_string()).unwrap();
        assert!(
            ensure_binding_matches_schema(&schema, &missing)
                .unwrap_err()
                .to_string()
                .contains("missing bound parameters")
        );
        value["literal_inputs"][0]["value"] = serde_json::json!(1.5);
        assert!(
            FunctionBinding::from_json(&value.to_string())
                .unwrap_err()
                .to_string()
                .contains("floating-point Function literals")
        );
    }

    #[test]
    fn test_function_binding_metadata_survives_schema_round_trip() {
        let binding = FunctionBinding::from_json(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        let raw = function_bindings_metadata(std::slice::from_ref(&binding)).unwrap();
        let mut fields = vec![
            ArrowField::new("title", DataType::Utf8, true),
            ArrowField::new("body", DataType::Utf8, true),
        ];
        fields.extend(
            binding
                .outputs()
                .iter()
                .map(|output| {
                    let data_type = match output.arrow_type.as_str() {
                        "utf8" => DataType::Utf8,
                        "int64" => DataType::Int64,
                        other => panic!("unexpected fixture output type {other}"),
                    };
                    let metadata = function_computed_column_metadata(
                        binding.binding_id(),
                        output.output_ordinal,
                        &["title".into(), "body".into()],
                    );
                    ArrowField::new(&output.output_name, data_type, true).with_metadata(metadata)
                })
                .collect::<Vec<_>>(),
        );
        let schema = ArrowSchema::new_with_metadata(
            fields,
            HashMap::from([(FUNCTION_BINDINGS_META_KEY.to_string(), raw)]),
        );

        let reopened =
            ArrowSchema::new_with_metadata(schema.fields().to_vec(), schema.metadata().clone());
        let bindings = function_bindings(&reopened).unwrap();
        assert_eq!(bindings, vec![binding.clone()]);
        assert!(bindings[0].input_schema().is_some());
        assert!(bindings[0].output_schema().is_some());
        assert!(matches!(
            computed_column_from_field(reopened.field(3)).unwrap().kind,
            ComputedColumnKind::Function {
                ref binding_id,
                output_ordinal: 1,
            } if binding_id == "fb_01K3TEXT"
        ));
        let dependent_application = FunctionApplication::from_json(
            r#"{
                "function":{"name":"dependent","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[
                    {"parameter":"text","kind":"column","value":{"path":"search_text"}}
                ],
                "output":{"kind":"scalar","arrow_type":"int64","nullable":false}
            }"#,
        )
        .unwrap();
        let dependent =
            plan_function_application(&reopened, &dependent_application, Some("dependent"))
                .unwrap();
        assert_eq!(dependent.input_bindings[0].field_path, "search_text");
        assert!(!dependent.input_bindings[0].nullable);
        let plan = plan_function_application(
            &reopened,
            &named_struct_application(
                r#"{"normalized_text":"secondary_text","token_count":"secondary_token_count"}"#,
            ),
            None,
        )
        .unwrap();
        assert_eq!(
            plan.outputs
                .iter()
                .map(|output| output.output_name.as_str())
                .collect::<Vec<_>>(),
            ["secondary_text", "secondary_token_count"]
        );
    }

    #[test]
    fn test_newer_binding_fields_remain_readable_but_fail_closed_on_mutation() {
        let raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        let binding: FunctionBinding = serde_json::from_value(raw_binding.clone()).unwrap();
        assert_eq!(binding.binding_id(), "fb_01K3TEXT");

        let schema = ArrowSchema::new_with_metadata(
            Vec::<ArrowField>::new(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                serde_json::json!({
                    "version": FUNCTION_BINDINGS_VERSION,
                    "bindings": [raw_binding],
                })
                .to_string(),
            )]),
        );
        let err = ensure_supported_function_metadata(&schema).unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));
    }

    /// A binding's initialization row is part of the known contract, so a
    /// table that holds one can still take further declarations.
    #[test]
    fn test_initialized_bindings_are_a_known_shape() {
        let raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_initialized_function_binding.json"
        ))
        .unwrap();
        ensure_known_binding_shape(&raw_binding).unwrap();
    }

    /// A binding names its Function by parts, so one declared against a
    /// namespaced Function is part of the known contract too.
    #[test]
    fn test_namespaced_bindings_are_a_known_shape() {
        let mut raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_initialized_function_binding.json"
        ))
        .unwrap();
        raw_binding["function"]["namespace_path"] = serde_json::json!(["analytics", "features"]);
        ensure_known_binding_shape(&raw_binding).unwrap();
        let binding = FunctionBinding::from_json(&raw_binding.to_string()).unwrap();
        assert_eq!(binding.function().namespace_path, ["analytics", "features"]);
    }

    #[test]
    fn test_named_struct_can_be_kept_as_one_nullable_physical_column() {
        let application = named_struct_application("{}");
        let plan =
            plan_function_application(&function_input_schema(), &application, Some("features"))
                .unwrap();

        assert_eq!(plan.outputs.len(), 1);
        assert_eq!(plan.outputs[0].result_field, WHOLE_RESULT_FIELD);
        assert_eq!(plan.output_schema.fields.len(), 1);
        assert!(plan.output_schema.fields[0].nullable);
        assert_eq!(plan.output_schema.fields[0].r#type.r#type, "struct");
        assert_eq!(
            plan.output_schema.fields[0]
                .r#type
                .fields
                .as_ref()
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn test_named_struct_plan_preserves_nullable_result_fields() {
        let mut value = serde_json::to_value(named_struct_application("{}")).unwrap();
        value["output"]["fields"][0]["nullable"] = Value::Bool(true);
        value["output"]["fields"][1]["nullable"] = Value::Bool(true);
        let application = FunctionApplication::from_json(&value.to_string()).unwrap();

        let expanded =
            plan_function_application(&function_input_schema(), &application, None).unwrap();
        assert!(
            expanded
                .output_schema
                .fields
                .iter()
                .all(|field| field.nullable)
        );

        let whole =
            plan_function_application(&function_input_schema(), &application, Some("features"))
                .unwrap();
        let fields = whole.output_schema.fields[0]
            .r#type
            .fields
            .as_ref()
            .unwrap();
        assert!(fields[0].nullable);
        assert!(fields[1].nullable);
    }

    #[test]
    fn test_blob_function_plans_semantic_input_and_scalar_output() {
        let schema = ArrowSchema::new(vec![crate::blob("image", false)]);
        for output in [
            r#"{"kind":"scalar","arrow_type":"blob_v2","nullable":false}"#,
            r#"{"kind":"scalar_blob_writer","arrow_type":"blob_v2","nullable":false,"blob_writer_paths":[[]]}"#,
        ] {
            let application = blob_application(output);
            let plan = plan_function_application(&schema, &application, Some("thumbnail")).unwrap();

            assert_eq!(plan.input_bindings[0].arrow_type, FUNCTION_BLOB_V2_TYPE);
            let input_schema =
                lance_namespace::schema::convert_json_arrow_schema(&plan.input_schema).unwrap();
            assert!(input_schema.field(0).is_blob_v2());
            let output_schema =
                lance_namespace::schema::convert_json_arrow_schema(&plan.output_schema).unwrap();
            assert!(output_schema.field(0).is_blob_v2());
        }
    }

    #[test]
    fn test_named_blob_writer_plan_preserves_logical_output_columns() {
        let schema = ArrowSchema::new(vec![crate::blob("image", false)]);
        let application = blob_application(
            r#"{
                "kind":"named_struct_blob_writer",
                "fields":[
                    {"name":"item","arrow_type":"blob_v2","nullable":true},
                    {"name":"checksum","arrow_type":"binary","nullable":false}
                ],
                "blob_writer_paths":[[{"field":"item"}]]
            }"#,
        );
        let expanded = plan_function_application(&schema, &application, None).unwrap();
        let expanded_schema =
            lance_namespace::schema::convert_json_arrow_schema(&expanded.output_schema).unwrap();
        assert_eq!(expanded_schema.field(0).name(), "item");
        assert!(expanded_schema.field(0).is_blob_v2());
        assert_eq!(expanded_schema.field(1).data_type(), &DataType::Binary);

        let whole = plan_function_application(&schema, &application, Some("rendered")).unwrap();
        let whole_schema =
            lance_namespace::schema::convert_json_arrow_schema(&whole.output_schema).unwrap();
        let DataType::Struct(fields) = whole_schema.field(0).data_type() else {
            panic!("named writer output must bind as a struct");
        };
        assert!(fields[0].is_blob_v2());
        assert!(fields[0].is_nullable());
        assert_eq!(fields[1].data_type(), &DataType::Binary);
        assert!(!fields[1].is_nullable());
    }

    #[test]
    fn binding_accepts_a_lance_normalized_list_child() {
        // The whole guard, not just the type helper: this also reaches the
        // output-schema comparison at the end of ensure_binding_matches_schema,
        // which used to rebuild the schema from the stored field and so failed
        // on exactly the same normalization.
        let input = ArrowField::new("value", DataType::Int64, false);
        let application = FunctionApplication::from_json(
            &serde_json::json!({
                "function": {"name": "embed", "version": "1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs": [{
                    "parameter": "value",
                    "kind": "column",
                    "value": {"path": "value"}
                }],
                "output": {
                    "kind": "scalar",
                    "arrow_type": "fixed_size_list<float32, 4>",
                    "nullable": false
                }
            })
            .to_string(),
        )
        .unwrap();
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input.clone()]),
            &application,
            Some("embedding"),
        )
        .unwrap();
        let binding = binding_from_plan(&plan);

        // The declaration says the item is non-nullable; Lance rewrites it to
        // nullable on write, so this is what the column looks like on disk.
        let stored = DataType::FixedSizeList(
            Arc::new(ArrowField::new("item", DataType::Float32, true)),
            4,
        );
        let output = ArrowField::new("embedding", stored, true).with_metadata(
            function_computed_column_metadata(binding.binding_id(), 0, &["value".into()]),
        );

        ensure_binding_matches_schema(&ArrowSchema::new(vec![input.clone(), output]), &binding)
            .unwrap();

        // A different element type is still a mismatch.
        let wrong = ArrowField::new(
            "embedding",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float64, true)),
                4,
            ),
            true,
        )
        .with_metadata(function_computed_column_metadata(
            binding.binding_id(),
            0,
            &["value".into()],
        ));
        assert!(
            ensure_binding_matches_schema(&ArrowSchema::new(vec![input, wrong]), &binding).is_err()
        );
    }

    #[test]
    fn test_blob_scalar_binding_accepts_full_logical_layout() {
        let input = crate::blob("image", false);
        let application =
            blob_application(r#"{"kind":"scalar","arrow_type":"blob_v2","nullable":false}"#);
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input.clone()]),
            &application,
            Some("thumbnail"),
        )
        .unwrap();
        let binding = binding_from_plan(&plan);
        let mut metadata = full_blob_field("thumbnail", true).metadata().clone();
        metadata.extend(function_computed_column_metadata(
            binding.binding_id(),
            0,
            &["image".into()],
        ));
        let output = full_blob_field("thumbnail", true).with_metadata(metadata);

        ensure_binding_matches_schema(&ArrowSchema::new(vec![input, output]), &binding).unwrap();
    }

    #[test]
    fn test_blob_binding_rejects_marker_on_invalid_storage_layout() {
        let input = crate::blob("image", false);
        let application =
            blob_application(r#"{"kind":"scalar","arrow_type":"blob_v2","nullable":false}"#);
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input.clone()]),
            &application,
            Some("thumbnail"),
        )
        .unwrap();
        let binding = binding_from_plan(&plan);
        let malformed = ArrowField::new("thumbnail", DataType::Int64, true)
            .with_metadata(crate::blob("thumbnail", true).metadata().clone());

        ensure_binding_matches_schema(&ArrowSchema::new(vec![input, malformed]), &binding)
            .unwrap_err();
    }

    #[test]
    fn test_blob_input_rejects_marker_on_invalid_storage_layout() {
        let malformed = ArrowField::new("image", DataType::Int64, false)
            .with_metadata(crate::blob("image", false).metadata().clone());
        let application =
            blob_application(r#"{"kind":"scalar","arrow_type":"blob_v2","nullable":false}"#);

        plan_function_application(
            &ArrowSchema::new(vec![malformed]),
            &application,
            Some("thumbnail"),
        )
        .unwrap_err();
    }

    #[test]
    fn test_non_blob_input_does_not_require_json_round_trip() {
        for (unit, expected) in [
            (TimeUnit::Microsecond, "time64:us"),
            (TimeUnit::Nanosecond, "time64:ns"),
        ] {
            let json = lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![
                ArrowField::new("event_time", DataType::Time64(unit), false),
            ]))
            .unwrap();

            assert_eq!(
                canonical_input_arrow_type(&json.fields[0]).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn test_blob_named_struct_plans_expanded_and_whole_outputs() {
        let schema = ArrowSchema::new(vec![crate::blob("image", false)]);
        let application = blob_application(
            r#"{"kind":"named_struct","fields":[
                {"name":"thumbnail","arrow_type":"blob_v2","nullable":false},
                {"name":"width","arrow_type":"int32","nullable":false}
            ]}"#,
        );

        let expanded = plan_function_application(&schema, &application, None).unwrap();
        let expanded_schema =
            lance_namespace::schema::convert_json_arrow_schema(&expanded.output_schema).unwrap();
        assert!(expanded_schema.field(0).is_blob_v2());
        assert_eq!(expanded_schema.field(1).data_type(), &DataType::Int32);

        let whole = plan_function_application(&schema, &application, Some("analysis")).unwrap();
        let whole_schema =
            lance_namespace::schema::convert_json_arrow_schema(&whole.output_schema).unwrap();
        let DataType::Struct(fields) = whole_schema.field(0).data_type() else {
            panic!("whole Function output should be a struct");
        };
        assert!(fields[0].is_blob_v2());
        assert_eq!(fields[1].data_type(), &DataType::Int32);
    }

    #[test]
    fn test_struct_blob_input_preserves_exact_schema_and_nullability() {
        let payload = ArrowField::new(
            "payload",
            DataType::Struct(Fields::from(vec![
                ArrowField::new("mime_type", DataType::Utf8, false),
                ArrowField::new(
                    "nested",
                    DataType::Struct(Fields::from(vec![crate::blob("image", true)])),
                    true,
                ),
            ])),
            true,
        );
        let plan = plan_function_application(
            &ArrowSchema::new(vec![payload]),
            &single_input_application("payload"),
            Some("size"),
        )
        .unwrap();

        let declared: JsonArrowDataType =
            serde_json::from_str(&plan.input_bindings[0].arrow_type).unwrap();
        let DataType::Struct(fields) =
            lance_namespace::schema::convert_json_arrow_type(&declared).unwrap()
        else {
            panic!("expected a struct Function input")
        };
        assert!(fields[1].is_nullable());
        let DataType::Struct(nested) = fields[1].data_type() else {
            panic!("expected a recursive struct Function input")
        };
        assert!(nested[0].is_blob_v2());
        assert!(nested[0].is_nullable());

        let exact = lance_namespace::schema::convert_json_arrow_schema(&plan.input_schema).unwrap();
        let DataType::Struct(fields) = exact.field(0).data_type() else {
            panic!("expected exact input schema to retain the struct")
        };
        let DataType::Struct(nested) = fields[1].data_type() else {
            panic!("expected exact input schema to retain the nested struct")
        };
        assert!(nested[0].is_blob_v2());
    }

    #[test]
    fn test_recursive_blob_result_plans_one_whole_named_struct_column() {
        let details_type = exact_arrow_type(ArrowField::new(
            "details",
            DataType::Struct(Fields::from(vec![crate::blob("image", true)])),
            false,
        ));
        let application = FunctionApplication::from_json(
            &serde_json::json!({
                "function": {"name": "inspect", "version": "1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs": [],
                "output": {
                    "kind": "named_struct",
                    "fields": [
                        {"name": "mime_type", "arrow_type": "utf8", "nullable": false},
                        {"name": "details", "arrow_type": details_type, "nullable": false}
                    ]
                }
            })
            .to_string(),
        )
        .unwrap();
        let plan = plan_function_application(&ArrowSchema::empty(), &application, Some("payload"))
            .unwrap();

        assert_eq!(plan.outputs.len(), 1);
        assert_eq!(plan.outputs[0].result_field, WHOLE_RESULT_FIELD);
        let schema =
            lance_namespace::schema::convert_json_arrow_schema(&plan.output_schema).unwrap();
        assert_eq!(schema.field(0).name(), "payload");
        let DataType::Struct(fields) = schema.field(0).data_type() else {
            panic!("whole named result must be one struct column")
        };
        assert_eq!(
            fields.iter().map(|field| field.name()).collect::<Vec<_>>(),
            ["mime_type", "details"]
        );
        let DataType::Struct(details) = fields[1].data_type() else {
            panic!("expected recursive result struct")
        };
        assert!(details[0].is_blob_v2());
        assert!(!fields.iter().any(|field| field.name() == "payload"));
    }

    #[test]
    fn test_blob_children_under_lists_are_output_only() {
        let input = crate::blob("image", false);
        let accepted = [
            DataType::List(Arc::new(crate::blob("item", true))),
            DataType::LargeList(Arc::new(crate::blob("item", true))),
        ];
        for data_type in accepted {
            let output_type = exact_arrow_type(ArrowField::new("frames", data_type, false));
            let output = serde_json::json!({
                "kind": "scalar",
                "arrow_type": output_type,
                "nullable": false
            });
            let application = blob_application(&output.to_string());
            let plan = plan_function_application(
                &ArrowSchema::new(vec![input.clone()]),
                &application,
                Some("frames"),
            )
            .unwrap();

            assert_eq!(plan.outputs.len(), 1);
            assert_eq!(plan.outputs[0].output_name, "frames");
            assert!(plan.output_schema.fields[0].nullable);
            let schema =
                lance_namespace::schema::convert_json_arrow_schema(&plan.output_schema).unwrap();
            let item = match schema.field(0).data_type() {
                DataType::List(item) | DataType::LargeList(item) => item,
                other => panic!("expected a list output, got {other}"),
            };
            assert!(item.is_blob_v2());
        }

        let rejected = [
            DataType::FixedSizeList(Arc::new(crate::blob("item", true)), 2),
            DataType::Map(
                Arc::new(ArrowField::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        ArrowField::new("key", DataType::Utf8, false),
                        crate::blob("value", true),
                    ])),
                    false,
                )),
                false,
            ),
        ];
        for data_type in rejected {
            let output_type = exact_arrow_type(ArrowField::new("frames", data_type, false));
            let output = serde_json::json!({
                "kind": "scalar",
                "arrow_type": output_type,
                "nullable": false
            });
            let application = blob_application(&output.to_string());
            let error = plan_function_application(
                &ArrowSchema::new(vec![input.clone()]),
                &application,
                Some("frames"),
            )
            .unwrap_err();
            assert!(error.to_string().contains("nests Blob v2"), "{error}");
        }
    }

    #[test]
    fn test_blob_children_under_collections_are_rejected() {
        let collections = vec![
            DataType::List(Arc::new(crate::blob("item", false))),
            DataType::LargeList(Arc::new(crate::blob("item", false))),
            DataType::FixedSizeList(Arc::new(crate::blob("item", false)), 2),
            DataType::Map(
                Arc::new(ArrowField::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        ArrowField::new("key", DataType::Utf8, false),
                        crate::blob("value", false),
                    ])),
                    false,
                )),
                false,
            ),
        ];
        for data_type in collections {
            let schema = ArrowSchema::new(vec![ArrowField::new("value", data_type, false)]);
            let error = plan_function_application(
                &schema,
                &single_input_application("value"),
                Some("size"),
            )
            .unwrap_err();
            assert!(
                error.to_string().contains("under a collection"),
                "got: {error}"
            );
        }
    }

    #[test]
    fn test_blob_whole_struct_binding_accepts_full_logical_layout() {
        let input = crate::blob("image", false);
        let application = blob_application(
            r#"{"kind":"named_struct","fields":[
                {"name":"thumbnail","arrow_type":"blob_v2","nullable":false},
                {"name":"width","arrow_type":"int32","nullable":false}
            ]}"#,
        );
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input.clone()]),
            &application,
            Some("analysis"),
        )
        .unwrap();
        let binding = binding_from_plan(&plan);

        let output = ArrowField::new(
            "analysis",
            DataType::Struct(Fields::from(vec![
                full_blob_field("thumbnail", false),
                ArrowField::new("width", DataType::Int32, false),
            ])),
            true,
        )
        .with_metadata(function_computed_column_metadata(
            binding.binding_id(),
            0,
            &["image".into()],
        ));
        ensure_binding_matches_schema(&ArrowSchema::new(vec![input, output]), &binding).unwrap();
    }

    #[test]
    fn test_function_mapping_and_sibling_collisions_fail_before_request() {
        let unknown = named_struct_application(r#"{"missing":"renamed"}"#);
        let err = plan_function_application(&function_input_schema(), &unknown, None).unwrap_err();
        assert!(matches!(&err, Error::InvalidInput { message } if message.contains("unknown")));

        let duplicate =
            named_struct_application(r#"{"normalized_text":"same","token_count":"same"}"#);
        let err =
            plan_function_application(&function_input_schema(), &duplicate, None).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("destinations"))
        );

        let mut fields = function_input_schema().fields().to_vec();
        fields.push(Arc::new(ArrowField::new(
            "token_count",
            DataType::Int64,
            true,
        )));
        let collision_schema = ArrowSchema::new(fields);
        let err =
            plan_function_application(&collision_schema, &named_struct_application("{}"), None)
                .unwrap_err();
        assert!(matches!(err, Error::ColumnAlreadyExists { name } if name == "token_count"));
    }

    #[test]
    fn test_unknown_and_mixed_version_function_contracts_fail_closed() {
        let application = FunctionApplication::from_json(
            r#"{
                "function":{"name":"f","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[{"parameter":"title","kind":"future_source","value":{"path":"title"}}],
                "output":{"kind":"scalar","arrow_type":"int64","nullable":false}
            }"#,
        )
        .unwrap();
        let err = plan_function_application(&function_input_schema(), &application, Some("out"))
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));

        let future_application = FunctionApplication::from_json(
            r#"{
                "function":{"name":"f","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[],
                "output":{"kind":"scalar","arrow_type":"int64","nullable":false},
                "future_declaration":{"mode":"managed"}
            }"#,
        )
        .unwrap();
        let err =
            plan_function_application(&function_input_schema(), &future_application, Some("out"))
                .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));

        let nested_future_application = FunctionApplication::from_json(
            r#"{
                "function":{"name":"f","version":"1","object_id":"fixture","location":"memory:///fixture","manifest_digest":"sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"},
                "inputs":[],
                "output":{"kind":"scalar","arrow_type":"int64","nullable":false,"assignment":"cell_flag"}
            }"#,
        )
        .unwrap();
        let err = plan_function_application(
            &function_input_schema(),
            &nested_future_application,
            Some("out"),
        )
        .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));

        let mixed_schema = ArrowSchema::new_with_metadata(
            function_input_schema().fields().to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                r#"{"version":4,"bindings":[]}"#.to_string(),
            )]),
        );
        let err = plan_function_application(&mixed_schema, &named_struct_application("{}"), None)
            .unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }));
    }

    #[test]
    fn test_function_inputs_use_paths() {
        let plan = plan_function_application(
            &function_input_schema(),
            &named_struct_application("{}"),
            None,
        )
        .unwrap();
        assert_eq!(plan.input_bindings[0].field_path, "title");
        assert_eq!(plan.input_bindings[1].field_path, "body");
        assert!(plan.input_bindings.iter().all(|input| input.nullable));
    }

    /// Declare `plan` on `schema` the way the table service persists it: the
    /// binding in schema metadata, one nullable field per output.
    fn declare_plan(
        schema: &ArrowSchema,
        plan: &FunctionDeclarationPlan,
        binding_id: &str,
    ) -> ArrowSchema {
        let mut raw = serde_json::to_value(binding_from_plan(plan)).unwrap();
        raw["binding_id"] = Value::String(binding_id.to_string());
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let inputs = binding
            .inputs()
            .iter()
            .map(|input| input.field_path.clone())
            .collect::<Vec<_>>();
        let mut fields = schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        for (output, field) in binding.outputs().iter().zip(&plan.output_schema.fields) {
            let field = lance_namespace::schema::convert_json_arrow_field(field).unwrap();
            fields.push(field.with_metadata(function_computed_column_metadata(
                binding_id,
                output.output_ordinal,
                &inputs,
            )));
        }
        let mut bindings = function_bindings(schema).unwrap();
        bindings.push(binding);
        ArrowSchema::new_with_metadata(
            fields,
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(&bindings).unwrap(),
            )]),
        )
    }

    fn sql_computed_field(name: &str, data_type: DataType, expression: &str) -> ArrowField {
        ArrowField::new(name, data_type, true)
            .with_metadata(computed_column_metadata(expression, &["title".to_string()]))
    }

    #[test]
    fn test_function_reads_a_function_output() {
        let upstream = plan_function_application(
            &function_input_schema(),
            &named_struct_application("{}"),
            None,
        )
        .unwrap();
        let schema = declare_plan(&function_input_schema(), &upstream, "fb_upstream");

        let downstream = plan_function_application(
            &schema,
            &single_input_application("normalized_text"),
            Some("inspected"),
        )
        .unwrap();
        // The refresh skips a row whose computed input is still null, so the
        // Function only ever sees a value.
        assert!(!downstream.input_bindings[0].nullable);
        assert!(!downstream.input_schema.fields[0].nullable);

        let schema = declare_plan(&schema, &downstream, "fb_downstream");
        ensure_supported_function_metadata(&schema).unwrap();
        ensure_declarations_are_planned(&schema, None).unwrap();
        let bindings = function_bindings(&schema).unwrap();
        assert!(
            computed_function_inputs(&schema, &bindings[0])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            computed_function_inputs(&schema, &bindings[1]).unwrap(),
            ["normalized_text"]
        );

        // An upstream output a binding reads cannot be dropped out from under it.
        let unbinding =
            plan_function_unbinding(&schema, &["normalized_text", "token_count"]).unwrap();
        assert!(
            unbinding
                .ensure_retained_unaffected("drop", ["normalized_text"])
                .is_err()
        );
        let unbinding =
            plan_function_unbinding(&schema, &["normalized_text", "token_count", "inspected"])
                .unwrap();
        assert!(unbinding.retained.is_empty());
    }

    #[test]
    fn test_function_reads_a_sql_computed_column_and_nested_path() {
        let title = ArrowField::new(
            "title",
            DataType::Struct(vec![ArrowField::new("value", DataType::Utf8, true)].into()),
            true,
        );
        let schema = ArrowSchema::new(vec![
            title,
            sql_computed_field("upper_title", DataType::Utf8, "upper(title.value)"),
            sql_computed_field(
                "wrapped",
                DataType::Struct(vec![ArrowField::new("value", DataType::Utf8, true)].into()),
                "named_struct('value', title.value)",
            ),
        ]);
        for path in ["upper_title", "wrapped.value"] {
            let plan =
                plan_function_application(&schema, &single_input_application(path), Some("out"))
                    .unwrap();
            assert_eq!(plan.input_bindings[0].field_path, path);
            assert!(!plan.input_bindings[0].nullable, "{path}");
        }
    }

    /// A refresh of a computed input rewrites its freshness stamps; the
    /// downstream binding's immutable input schema must not record them, or
    /// the first upstream refresh strands the table.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_computed_input_survives_upstream_refresh() {
        use arrow_array::{Int32Array, Int64Array, RecordBatch};

        let base = ArrowSchema::new(vec![ArrowField::new("x", DataType::Int32, true)]);
        let mut fields = base.fields().to_vec();
        fields.extend(
            plan(Arc::new(base), &[("doubled".into(), "x * 2".into())], None)
                .unwrap()
                .into_iter()
                .map(Arc::new),
        );
        let schema = ArrowSchema::new(fields);
        let downstream = plan_function_application(
            &schema,
            &single_input_application("doubled"),
            Some("inspected"),
        )
        .unwrap();
        assert!(
            downstream.input_schema.fields[0]
                .metadata
                .as_ref()
                .is_none_or(|metadata| !metadata.keys().any(|key| is_declaration_key(key)))
        );
        let schema = Arc::new(declare_plan(&schema, &downstream, "fb_downstream"));
        ensure_declarations_are_planned(&schema, None).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![None])),
                Arc::new(Int64Array::from(vec![None])),
            ],
        )
        .unwrap();
        let conn = connect("memory://").execute().await.unwrap();
        let table = conn
            .create_table("upstream_refresh", batch)
            .execute()
            .await
            .unwrap();
        assert_eq!(
            table.refresh_column("doubled").await.unwrap().rows_filled,
            1
        );

        ensure_supported_function_metadata(&table.schema().await.unwrap()).unwrap();
        table
            .add(record_batch!(("x", Int32, [2])).unwrap())
            .execute()
            .await
            .unwrap();
        table.drop_columns(&["inspected"]).await.unwrap();
    }

    #[test]
    fn test_a_computed_input_must_bind_a_non_nullable_parameter() {
        let upstream = plan_function_application(
            &function_input_schema(),
            &named_struct_application("{}"),
            None,
        )
        .unwrap();
        let schema = declare_plan(&function_input_schema(), &upstream, "fb_upstream");
        let mut downstream = plan_function_application(
            &schema,
            &single_input_application("normalized_text"),
            Some("inspected"),
        )
        .unwrap();
        downstream.input_bindings[0].nullable = true;
        downstream.input_schema.fields[0].nullable = true;
        let schema = declare_plan(&schema, &downstream, "fb_downstream");
        let err = ensure_supported_function_metadata(&schema).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("non-nullable")),
            "{err:?}"
        );
    }

    #[rstest::rstest]
    #[case::grouped(SQL_OUTPUT_KIND, Some("g"), Some("g"), true)]
    #[case::grouped_without_an_id(SQL_OUTPUT_KIND, None, None, false)]
    #[case::plain_sql_ignores_a_stray_id(SQL_KIND, Some("g"), None, true)]
    fn test_output_group_is_read_only_from_its_kind(
        #[case] kind: &str,
        #[case] group: Option<&str>,
        #[case] expected_group: Option<&str>,
        #[case] is_sql: bool,
    ) {
        let mut metadata = HashMap::from([
            (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
            (KIND_META_KEY.to_string(), kind.to_string()),
            (EXPRESSION_META_KEY.to_string(), "x".to_string()),
        ]);
        if let Some(group) = group {
            metadata.insert(OUTPUT_GROUP_META_KEY.to_string(), group.to_string());
        }
        let field = ArrowField::new("a", DataType::Int32, true).with_metadata(metadata);
        let declaration = computed_column_from_field(&field).unwrap();
        assert_eq!(declaration.output_group.as_deref(), expected_group);
        assert_eq!(
            matches!(declaration.kind, ComputedColumnKind::Sql { .. }),
            is_sql
        );
    }

    #[test]
    fn test_function_cannot_read_an_unreadable_computed_column() {
        // A schema carrying either of these fails validation before any input
        // is resolved, so the rule is exercised on the field itself.
        let unknown =
            ArrowField::new("future", DataType::Utf8, true).with_metadata(HashMap::from([
                (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
                (KIND_META_KEY.to_string(), "from_the_future".to_string()),
                (INPUTS_META_KEY.to_string(), "[]".to_string()),
            ]));
        let err = function_input_is_computed(&unknown, "future").unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
        let incomplete = ArrowField::new("partial", DataType::Utf8, true).with_metadata(
            HashMap::from([(COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string())]),
        );
        let err = function_input_is_computed(&incomplete, "partial").unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("incomplete")),
            "{err:?}"
        );

        let mut raw_binding: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        raw_binding["outputs"][0]["nullable"] = Value::Bool(true);
        raw_binding["outputs"][1]["nullable"] = Value::Bool(true);
        raw_binding["assignment"] = serde_json::json!({
            "output_name": "__function_assignment_fb_01K3TEXT",
            "output_field_id": -1,
        });
        raw_binding["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": "__function_assignment_fb_01K3TEXT",
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw_binding).unwrap();
        let schema = ArrowSchema::new_with_metadata(
            valid_function_binding_schema(true, true, &binding)
                .fields()
                .to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&binding)).unwrap(),
            )]),
        );
        let err = plan_function_application(
            &schema,
            &single_input_application("__function_assignment_fb_01K3TEXT"),
            Some("out"),
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("assignment")),
            "{err:?}"
        );
    }

    #[test]
    fn test_computed_columns_cannot_read_each_other_in_a_cycle() {
        let upstream = plan_function_application(
            &function_input_schema(),
            &named_struct_application("{}"),
            None,
        )
        .unwrap();
        let schema = declare_plan(&function_input_schema(), &upstream, "fb_upstream");
        let downstream = plan_function_application(
            &schema,
            &single_input_application("normalized_text"),
            Some("inspected"),
        )
        .unwrap();
        let schema = declare_plan(&schema, &downstream, "fb_downstream");

        // Rewire the upstream binding to read the downstream output: a graph
        // only a whole-schema write could carry. Field metadata is irrelevant;
        // a Function column's inputs are its binding's.
        let mut bindings = function_bindings(&schema)
            .unwrap()
            .into_iter()
            .map(|binding| serde_json::to_value(binding).unwrap())
            .collect::<Vec<_>>();
        bindings[0]["inputs"][0]["field_path"] = Value::String("inspected".to_string());
        let bindings = bindings
            .into_iter()
            .map(|binding| serde_json::from_value(binding).unwrap())
            .collect::<Vec<FunctionBinding>>();
        let err = ensure_computed_inputs_acyclic(&schema, &bindings).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("depends on itself")),
            "{err:?}"
        );
    }

    #[test]
    fn test_ensure_declarations_are_planned_allows_acyclic_sql_chains() {
        let base = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "x",
            DataType::Int32,
            true,
        )]));
        let planned = plan(
            base.clone(),
            &[("a".into(), "x + 1".into()), ("b".into(), "a * 2".into())],
            None,
        )
        .unwrap();
        let mut fields = base.fields().to_vec();
        fields.extend(planned.into_iter().map(Arc::new));
        let schema = ArrowSchema::new(fields);
        ensure_declarations_are_planned(&schema, None).unwrap();

        // Output-group members may read an earlier computed column and be read
        // by a later one, but may not read another member of the same group.
        let group_fields = with_output_group(
            &ArrowSchema::new(
                plan(
                    Arc::new(schema.clone()),
                    &[("g1".into(), "a + 1".into()), ("g2".into(), "b + 1".into())],
                    None,
                )
                .unwrap(),
            ),
            "grp-1",
        )
        .unwrap();
        let mut with_group_fields = schema.fields().to_vec();
        with_group_fields.extend(group_fields.fields().iter().cloned());
        let with_group = ArrowSchema::new(with_group_fields);
        let downstream = plan(
            Arc::new(with_group.clone()),
            &[("after_group".into(), "g1 + g2".into())],
            None,
        )
        .unwrap();
        let mut full_fields = with_group.fields().to_vec();
        full_fields.extend(downstream.into_iter().map(Arc::new));
        ensure_declarations_are_planned(&ArrowSchema::new(full_fields), None).unwrap();

        // Same-group read crafted directly in schema metadata is refused.
        let bad_group_field = |name: &str, expr: &str, inputs: &[&str]| {
            let mut metadata = computed_column_metadata(
                expr,
                &inputs.iter().map(|s| (*s).to_string()).collect::<Vec<_>>(),
            );
            metadata.insert(KIND_META_KEY.into(), SQL_OUTPUT_KIND.into());
            metadata.insert(OUTPUT_GROUP_META_KEY.into(), "grp-bad".into());
            ArrowField::new(name, DataType::Int32, true).with_metadata(metadata)
        };
        let bad_group = ArrowSchema::new(vec![
            ArrowField::new("x", DataType::Int32, true),
            bad_group_field("g1", "x + 1", &["x"]),
            bad_group_field("g2", "g1 + 1", &["g1"]),
        ]);
        let err = ensure_declarations_are_planned(&bad_group, None).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message }
                if message.contains("another column of the same output group")),
            "{err:?}"
        );

        // Cyclic SQL computed columns are refused.
        let cyclic = ArrowSchema::new(vec![
            ArrowField::new("a", DataType::Int32, true)
                .with_metadata(computed_column_metadata("b + 1", &["b".into()])),
            ArrowField::new("b", DataType::Int32, true)
                .with_metadata(computed_column_metadata("a + 1", &["a".into()])),
        ]);
        let err = ensure_declarations_are_planned(&cyclic, None).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("depends on itself")),
            "{err:?}"
        );

        // A SQL computed column cannot read an internal Function assignment column.
        let assignment_field =
            ArrowField::new("__function_assignment_fb_1", DataType::Boolean, true).with_metadata(
                function_computed_column_metadata(
                    "fb_1",
                    FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                    &["x".into()],
                ),
            );
        let reads_assignment = ArrowSchema::new(vec![
            ArrowField::new("x", DataType::Int32, true),
            assignment_field,
            ArrowField::new("leaked", DataType::Boolean, true).with_metadata(
                computed_column_metadata(
                    "NOT __function_assignment_fb_1",
                    &["__function_assignment_fb_1".into()],
                ),
            ),
        ]);
        let err = ensure_declarations_are_planned(&reads_assignment, None).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("assignment")),
            "{err:?}"
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "experimental-functions"),
        ignore = "requires experimental-functions"
    )]
    async fn test_validate_and_declare_reject_reading_assignment_column() {
        let mut raw = serde_json::from_str::<Value>(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        let assignment_name = "__function_assignment_fb_01K3TEXT";
        raw["assignment"] = serde_json::json!({
            "output_name": assignment_name,
            "output_field_id": -1,
        });
        raw["outputs"][0]["nullable"] = Value::Bool(true);
        raw["outputs"][1]["nullable"] = Value::Bool(true);
        raw["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": assignment_name,
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        let schema = Arc::new(ArrowSchema::new_with_metadata(
            valid_function_binding_schema(true, true, &binding)
                .fields()
                .to_vec(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(&[binding]).unwrap(),
            )]),
        ));

        // 1. Public `validate_declarations` must refuse reading the assignment column.
        let err = validate_declarations(
            schema.clone(),
            &[("leaked".to_string(), format!("NOT {assignment_name}"))],
            None,
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("assignment")),
            "{err:?}"
        );

        // 2. Public `Table::add_columns().computed(...)` must also refuse it.
        let dir = tempfile::tempdir().unwrap();
        let db = crate::connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_empty_table("fn_assignment_guard", schema)
            .execute()
            .await
            .unwrap();
        let err = table
            .add_columns()
            .computed("leaked", format!("NOT {assignment_name}"))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("assignment")),
            "{err:?}"
        );
    }

    #[test]
    fn test_ensure_rte_function_metadata_validates_assignment_and_output_schema() {
        let assignment_name = "__function_assignment_fb_01K3TEXT";
        let make_nullable_binding_raw = || -> Value {
            let mut raw: Value = serde_json::from_str(include_str!(
                "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
            ))
            .unwrap();
            raw["outputs"][0]["nullable"] = Value::Bool(true);
            raw["outputs"][1]["nullable"] = Value::Bool(true);
            raw["assignment"] = serde_json::json!({
                "output_name": assignment_name,
                "output_field_id": -1,
            });
            raw["output_schema"]["fields"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "name": assignment_name,
                    "nullable": true,
                    "type": {"type": "bool"},
                }));
            raw
        };
        let schema_with_binding = |fields: Vec<Arc<ArrowField>>, binding: &FunctionBinding| {
            ArrowSchema::new_with_metadata(
                fields,
                HashMap::from([(
                    FUNCTION_BINDINGS_META_KEY.to_string(),
                    function_bindings_metadata(std::slice::from_ref(binding)).unwrap(),
                )]),
            )
        };

        // 1. Valid nullable OCI binding with physical assignment & matching output_schema.
        let valid_raw = make_nullable_binding_raw();
        let valid_binding: FunctionBinding = serde_json::from_value(valid_raw.clone()).unwrap();
        let valid_fields = valid_function_binding_schema(true, true, &valid_binding)
            .fields()
            .to_vec();
        let valid_schema = schema_with_binding(valid_fields.clone(), &valid_binding);
        ensure_rte_function_metadata(&valid_schema).unwrap();

        // 2. Valid non-nullable SQL-backed Function binding without assignment.
        let sql_binding = FunctionBinding::from_json(include_str!(
            "../../tests/fixtures/first_class_functions/v1/remote_function_binding.json"
        ))
        .unwrap();
        let sql_schema = schema_with_binding(
            valid_function_binding_schema(true, true, &sql_binding)
                .fields()
                .to_vec(),
            &sql_binding,
        );
        ensure_rte_function_metadata(&sql_schema).unwrap();

        // 3. Missing physical assignment column: lenient describe check passes, RTE rejects.
        let hidden_fields = valid_fields
            .iter()
            .filter(|f| f.name() != assignment_name)
            .cloned()
            .collect::<Vec<_>>();
        let hidden_schema = schema_with_binding(hidden_fields.clone(), &valid_binding);
        ensure_supported_function_metadata(&hidden_schema).unwrap();
        let err = ensure_rte_function_metadata(&hidden_schema).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("missing from table schema")),
            "{err:?}"
        );

        // 4. Non-Boolean physical assignment column -> refused.
        let mut wrong_type_fields = hidden_fields.clone();
        wrong_type_fields.push(Arc::new(
            ArrowField::new(assignment_name, DataType::Int32, true).with_metadata(
                function_computed_column_metadata(
                    valid_binding.binding_id(),
                    FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                    &["title".into(), "body".into()],
                ),
            ),
        ));
        let err =
            ensure_rte_function_metadata(&schema_with_binding(wrong_type_fields, &valid_binding))
                .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("nullable Boolean")),
            "{err:?}"
        );

        // 5. Non-nullable physical assignment column -> refused.
        let mut non_null_fields = hidden_fields.clone();
        non_null_fields.push(Arc::new(
            ArrowField::new(assignment_name, DataType::Boolean, false).with_metadata(
                function_computed_column_metadata(
                    valid_binding.binding_id(),
                    FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                    &["title".into(), "body".into()],
                ),
            ),
        ));
        let err =
            ensure_rte_function_metadata(&schema_with_binding(non_null_fields, &valid_binding))
                .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("nullable Boolean")),
            "{err:?}"
        );

        // 6. Unmanaged assignment column (missing COMPUTED_COLUMN_META_KEY) -> refused.
        let mut unmanaged_fields = hidden_fields.clone();
        unmanaged_fields.push(Arc::new(ArrowField::new(
            assignment_name,
            DataType::Boolean,
            true,
        )));
        let err =
            ensure_rte_function_metadata(&schema_with_binding(unmanaged_fields, &valid_binding))
                .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("not managed")),
            "{err:?}"
        );

        // 7. Wrong binding_id, wrong output_ordinal, and wrong inputs on assignment -> refused.
        for (bad_bid, bad_ord, bad_inputs) in [
            (
                "fb_other",
                FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                vec!["title".into(), "body".into()],
            ),
            (
                valid_binding.binding_id(),
                99,
                vec!["title".into(), "body".into()],
            ),
            (
                valid_binding.binding_id(),
                FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                vec!["title".into()],
            ),
        ] {
            let mut bad_fields = hidden_fields.clone();
            bad_fields.push(Arc::new(
                ArrowField::new(assignment_name, DataType::Boolean, true).with_metadata(
                    function_computed_column_metadata(bad_bid, bad_ord, &bad_inputs),
                ),
            ));
            let err =
                ensure_rte_function_metadata(&schema_with_binding(bad_fields, &valid_binding))
                    .unwrap_err();
            assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
        }

        // 8. Orphaned FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL field -> refused.
        let mut orphan_fields = sql_schema.fields().to_vec();
        orphan_fields.push(Arc::new(
            ArrowField::new("__function_assignment_orphan", DataType::Boolean, true).with_metadata(
                function_computed_column_metadata(
                    sql_binding.binding_id(),
                    FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                    &["title".into(), "body".into()],
                ),
            ),
        ));
        let err = ensure_rte_function_metadata(&schema_with_binding(orphan_fields, &sql_binding))
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("does not match binding") || message.contains("invalid ordinal")),
            "{err:?}"
        );

        // 9. Nullable-result binding missing assignment (expanded AND whole-result) -> refused.
        let mut no_assign_expanded_raw = valid_raw.clone();
        no_assign_expanded_raw
            .as_object_mut()
            .unwrap()
            .remove("assignment");
        no_assign_expanded_raw["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .pop();
        let no_assign_expanded: FunctionBinding =
            serde_json::from_value(no_assign_expanded_raw).unwrap();
        let err = ensure_rte_function_metadata(&schema_with_binding(
            hidden_fields.clone(),
            &no_assign_expanded,
        ))
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("has no assignment column")),
            "{err:?}"
        );

        let input_field = ArrowField::new("value", DataType::Int64, false);
        let plan = plan_function_application(
            &ArrowSchema::new(vec![input_field.clone()]),
            &nullable_scalar_application(),
            Some("maybe"),
        )
        .unwrap();
        let mut whole_raw = serde_json::to_value(binding_from_plan(&plan)).unwrap();
        whole_raw["outputs"][0]["nullable"] = Value::Bool(true);
        let whole_no_assign: FunctionBinding = serde_json::from_value(whole_raw).unwrap();
        let whole_schema = schema_with_binding(
            vec![
                Arc::new(input_field),
                Arc::new(
                    ArrowField::new("maybe", DataType::Int64, true).with_metadata(
                        function_computed_column_metadata(
                            whole_no_assign.binding_id(),
                            0,
                            &["value".into()],
                        ),
                    ),
                ),
            ],
            &whole_no_assign,
        );
        let err = ensure_rte_function_metadata(&whole_schema).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("has no assignment column")),
            "{err:?}"
        );

        // 10. Persisted `output_schema` mutations (missing, duplicated, mistyped, non-nullable,
        //     misordered assignment entry) must ALL be rejected by `ensure_rte_function_metadata`.
        let mut missing_os = valid_raw.clone();
        missing_os["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .pop();
        let missing_os_binding: FunctionBinding = serde_json::from_value(missing_os).unwrap();
        let missing_os_schema = schema_with_binding(valid_fields.clone(), &missing_os_binding);
        // Confirm describe/read compatibility remains intact.
        ensure_supported_function_metadata(&missing_os_schema).unwrap();
        let err = ensure_rte_function_metadata(&missing_os_schema).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidInput { message } if message.contains("output schema")),
            "{err:?}"
        );

        let mut dup_os = valid_raw.clone();
        let assign_entry = dup_os["output_schema"]["fields"][2].clone();
        dup_os["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(assign_entry);
        let dup_os_binding: FunctionBinding = serde_json::from_value(dup_os).unwrap();
        assert!(
            ensure_rte_function_metadata(&schema_with_binding(
                valid_fields.clone(),
                &dup_os_binding
            ))
            .is_err()
        );

        let mut mistyped_os = valid_raw.clone();
        mistyped_os["output_schema"]["fields"][2]["type"] = serde_json::json!({"type": "int32"});
        let mistyped_os_binding: FunctionBinding = serde_json::from_value(mistyped_os).unwrap();
        assert!(
            ensure_rte_function_metadata(&schema_with_binding(
                valid_fields.clone(),
                &mistyped_os_binding
            ))
            .is_err()
        );

        let mut non_null_os = valid_raw.clone();
        non_null_os["output_schema"]["fields"][2]["nullable"] = Value::Bool(false);
        let non_null_os_binding: FunctionBinding = serde_json::from_value(non_null_os).unwrap();
        assert!(
            ensure_rte_function_metadata(&schema_with_binding(
                valid_fields.clone(),
                &non_null_os_binding
            ))
            .is_err()
        );

        let mut misordered_os = valid_raw;
        let fields_arr = misordered_os["output_schema"]["fields"]
            .as_array_mut()
            .unwrap();
        let assign_entry = fields_arr.pop().unwrap();
        fields_arr.insert(0, assign_entry);
        let misordered_os_binding: FunctionBinding = serde_json::from_value(misordered_os).unwrap();
        assert!(
            ensure_rte_function_metadata(&schema_with_binding(
                valid_fields,
                &misordered_os_binding
            ))
            .is_err()
        );
    }

    #[test]
    fn test_ensure_rte_function_metadata_accepts_server_temporal_encodings() {
        use arrow_schema::TimeUnit;

        let ts_ns_utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let assign_col = "__function_assignment_fb_ts";

        // Server-produced nullable timestamp binding: Sophon persists
        // `{"type":"timestamp:ns:UTC"}` for both input and output arrow_type
        // and uses `arrow_schema_to_json` for `input_schema`/`output_schema`.
        let input_schema_json =
            lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![
                ArrowField::new("t", ts_ns_utc.clone(), true),
                ArrowField::new("label", DataType::Utf8, true),
            ]))
            .unwrap();
        let output_schema_json =
            lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![
                ArrowField::new("observed", ts_ns_utc.clone(), true),
                ArrowField::new(assign_col, DataType::Boolean, true),
            ]))
            .unwrap();
        let ts_binding: FunctionBinding = serde_json::from_value(serde_json::json!({
            "binding_id": "fb_ts",
            "function": {
                "name": "nullable_timestamp_value",
                "version": "1",
                "object_id": "fixture",
                "location": "memory:///fixture",
                "manifest_digest": "sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"
            },
            "inputs": [
                {
                    "parameter": "t",
                    "field_id": 1,
                    "field_path": "t",
                    "arrow_type": r#"{"type":"timestamp:ns:UTC"}"#,
                    "nullable": true
                },
                {
                    "parameter": "label",
                    "field_id": 2,
                    "field_path": "label",
                    "arrow_type": "utf8",
                    "nullable": true
                }
            ],
            "outputs": [
                {
                    "result_field": "$value",
                    "output_name": "observed",
                    "output_field_id": 10,
                    "output_ordinal": 0,
                    "arrow_type": r#"{"type":"timestamp:ns:UTC"}"#,
                    "nullable": true
                }
            ],
            "assignment": {
                "output_name": assign_col,
                "output_field_id": -1
            },
            "input_schema": input_schema_json,
            "output_schema": output_schema_json
        }))
        .unwrap();

        let ts_schema = ArrowSchema::new_with_metadata(
            vec![
                ArrowField::new("id", DataType::Int32, false),
                ArrowField::new("t", ts_ns_utc.clone(), true),
                ArrowField::new("label", DataType::Utf8, true),
                ArrowField::new("observed", ts_ns_utc.clone(), true).with_metadata(
                    function_computed_column_metadata("fb_ts", 0, &["t".into(), "label".into()]),
                ),
                ArrowField::new(assign_col, DataType::Boolean, true).with_metadata(
                    function_computed_column_metadata(
                        "fb_ts",
                        FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                        &["t".into(), "label".into()],
                    ),
                ),
            ],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&ts_binding)).unwrap(),
            )]),
        );
        ensure_rte_function_metadata(&ts_schema).unwrap();

        // Bare `"timestamp"` (`timestamp:us` naive) and `"duration"` (`duration:us`)
        // plus JSON `{"type":"duration:s"}` also match their exact Arrow types.
        let dur_s = DataType::Duration(TimeUnit::Second);
        let dur_in_json = lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![
            ArrowField::new("d", dur_s.clone(), true),
        ]))
        .unwrap();
        let dur_out_json = lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![
            ArrowField::new("d_out", dur_s.clone(), true),
        ]))
        .unwrap();
        let dur_binding: FunctionBinding = serde_json::from_value(serde_json::json!({
            "binding_id": "fb_dur",
            "function": {
                "name": "duration_fn",
                "version": "1",
                "object_id": "fixture",
                "location": "memory:///fixture",
                "manifest_digest": "sha256:7e22f815b6648e14f093a3979a8e5a2082fa773ebe1ec84b135cae7e84d6f8e6"
            },
            "inputs": [{
                "parameter": "d",
                "field_id": 1,
                "field_path": "d",
                "arrow_type": r#"{"type":"duration:s"}"#,
                "nullable": true
            }],
            "outputs": [{
                "result_field": "$value",
                "output_name": "d_out",
                "output_field_id": 10,
                "output_ordinal": 0,
                "arrow_type": r#"{"type":"duration:s"}"#,
                "nullable": false
            }],
            "input_schema": dur_in_json,
            "output_schema": dur_out_json
        }))
        .unwrap();
        let dur_schema = ArrowSchema::new_with_metadata(
            vec![
                ArrowField::new("id", DataType::Int32, false),
                ArrowField::new("d", dur_s.clone(), true),
                ArrowField::new("d_out", dur_s, true).with_metadata(
                    function_computed_column_metadata("fb_dur", 0, &["d".into()]),
                ),
            ],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(&[dur_binding]).unwrap(),
            )]),
        );
        ensure_rte_function_metadata(&dur_schema).unwrap();

        // Mismatched temporal unit/timezone MUST still be rejected.
        let wrong_ts = DataType::Timestamp(TimeUnit::Microsecond, None);
        let mismatched_schema = ArrowSchema::new_with_metadata(
            vec![
                ArrowField::new("id", DataType::Int32, false),
                ArrowField::new("t", wrong_ts, true),
                ArrowField::new("label", DataType::Utf8, true),
                ArrowField::new("observed", ts_ns_utc, true).with_metadata(
                    function_computed_column_metadata("fb_ts", 0, &["t".into(), "label".into()]),
                ),
                ArrowField::new(assign_col, DataType::Boolean, true).with_metadata(
                    function_computed_column_metadata(
                        "fb_ts",
                        FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                        &["t".into(), "label".into()],
                    ),
                ),
            ],
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(&[ts_binding]).unwrap(),
            )]),
        );
        assert!(ensure_rte_function_metadata(&mismatched_schema).is_err());
    }

    #[test]
    fn test_ensure_rte_function_metadata_accepts_v3_expression_inputs_with_assignment() {
        let assignment_name = "__function_assignment_fb_01K3TEXT";
        let mut raw = expression_input_binding("body");
        raw["outputs"][0]["nullable"] = Value::Bool(true);
        raw["outputs"][1]["nullable"] = Value::Bool(true);
        raw["assignment"] = serde_json::json!({
            "output_name": assignment_name,
            "output_field_id": -1,
        });
        raw["output_schema"]["fields"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": assignment_name,
                "nullable": true,
                "type": {"type": "bool"},
            }));
        let binding: FunctionBinding = serde_json::from_value(raw).unwrap();
        assert_eq!(binding.input_columns(), ["title", "body"]);

        let valid_fields = valid_function_binding_schema(true, true, &binding)
            .fields()
            .to_vec();
        let valid_schema = ArrowSchema::new_with_metadata(
            valid_fields.clone(),
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&binding)).unwrap(),
            )]),
        );
        ensure_rte_function_metadata(&valid_schema).unwrap();

        // Assignment column omitting the expression-input column `body` must be rejected.
        let truncated_fields = valid_fields
            .into_iter()
            .map(|f| {
                if f.name() == assignment_name {
                    Arc::new(
                        ArrowField::new(assignment_name, DataType::Boolean, true).with_metadata(
                            function_computed_column_metadata(
                                binding.binding_id(),
                                FUNCTION_ASSIGNMENT_OUTPUT_ORDINAL,
                                &["title".to_string()],
                            ),
                        ),
                    )
                } else {
                    f
                }
            })
            .collect::<Vec<_>>();
        let truncated_schema = ArrowSchema::new_with_metadata(
            truncated_fields,
            HashMap::from([(
                FUNCTION_BINDINGS_META_KEY.to_string(),
                function_bindings_metadata(std::slice::from_ref(&binding)).unwrap(),
            )]),
        );
        let err = ensure_rte_function_metadata(&truncated_schema).unwrap_err();
        assert!(
            err.to_string().contains("no longer matches binding"),
            "{err:?}"
        );
    }
}

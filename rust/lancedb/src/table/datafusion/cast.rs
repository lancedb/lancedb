// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, BooleanArray, StructArray};
use arrow_buffer::NullBuffer;
use arrow_cast::can_cast_types;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};
use arrow_select::nullif::nullif;
use datafusion::functions::core::{get_field, named_struct};
use datafusion_common::config::ConfigOptions;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::nested_struct::{
    requires_nested_struct_cast, validate_data_type_compatibility,
};
use datafusion_common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::expressions::{CastExpr, Literal};
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::{ExecutionPlan, PhysicalExpr};
use lance_arrow::json::{ARROW_JSON_EXT_NAME, has_json_fields, is_arrow_json_field, is_json_field};
use lance_arrow::{ARROW_EXT_NAME_KEY, FieldExt};
use lance_core::datatypes::{LANCE_UNENFORCED_PRIMARY_KEY, LANCE_UNENFORCED_PRIMARY_KEY_POSITION};

use super::blob_coerce::{coerce_blob_expr, coerce_blob_list_expr};
use crate::data::list_cast::AlignListCast;
use crate::{Error, Result};

#[derive(Clone, Copy, PartialEq, Eq)]
enum CastMode {
    All,
    MergeSafe,
}

pub fn cast_to_table_schema(
    input: Arc<dyn ExecutionPlan>,
    table_schema: &Schema,
) -> Result<Arc<dyn ExecutionPlan>> {
    cast_to_table_schema_with_mode(input, table_schema, CastMode::All)
}

/// Cast input batches to match the target table schema. Reject casts that can
/// lose precision, including in nested columns, before writing any data.
pub fn cast_to_table_schema_for_merge(
    input: Arc<dyn ExecutionPlan>,
    table_schema: &Schema,
) -> Result<Arc<dyn ExecutionPlan>> {
    cast_to_table_schema_with_mode(input, table_schema, CastMode::MergeSafe)
}

fn cast_to_table_schema_with_mode(
    input: Arc<dyn ExecutionPlan>,
    table_schema: &Schema,
    cast_mode: CastMode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();

    if input_schema.fields() == table_schema.fields() {
        return Ok(input);
    }

    let exprs = build_field_exprs_with_mode(
        input_schema.fields(),
        table_schema.fields(),
        &|idx| Arc::new(Column::new(input_schema.field(idx).name(), idx)) as Arc<dyn PhysicalExpr>,
        &[],
        cast_mode,
    )?;

    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = exprs
        .into_iter()
        .map(|(expr, field)| (expr, field.name().clone()))
        .collect();

    let projection = ProjectionExec::try_new(exprs, input).map_err(crate::Error::from)?;

    Ok(Arc::new(projection))
}

fn is_lossless_numeric_widening(input: &DataType, target: &DataType) -> bool {
    matches!(
        (input, target),
        (
            DataType::Int8,
            DataType::Int16 | DataType::Int32 | DataType::Int64
        ) | (DataType::Int16, DataType::Int32 | DataType::Int64)
            | (DataType::Int32, DataType::Int64)
            | (
                DataType::UInt8,
                DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
            )
            | (
                DataType::UInt16,
                DataType::UInt32 | DataType::UInt64 | DataType::Int32 | DataType::Int64
            )
            | (DataType::UInt32, DataType::UInt64 | DataType::Int64)
            | (DataType::Float16, DataType::Float32 | DataType::Float64)
            | (DataType::Float32, DataType::Float64)
    )
}

fn is_safe_merge_cast(input: &DataType, target: &DataType) -> bool {
    match (input, target) {
        (DataType::Dictionary(_, inp), tbl) => is_safe_merge_cast(inp, tbl),
        (inp, DataType::Dictionary(_, tbl)) => is_safe_merge_cast(inp, tbl),
        (DataType::Null, _) => true,
        (inp, tbl) if inp == tbl => true,
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        )
        | (
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_),
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_),
        )
        | (DataType::Boolean, DataType::Boolean) => true,
        (
            DataType::List(inp)
            | DataType::LargeList(inp)
            | DataType::FixedSizeList(inp, _)
            | DataType::ListView(inp)
            | DataType::LargeListView(inp),
            DataType::List(tbl)
            | DataType::LargeList(tbl)
            | DataType::FixedSizeList(tbl, _)
            | DataType::ListView(tbl)
            | DataType::LargeListView(tbl),
        ) => is_safe_merge_cast(inp.data_type(), tbl.data_type()),
        (DataType::Map(inp, _), DataType::Map(tbl, _)) => {
            is_safe_merge_cast(inp.data_type(), tbl.data_type())
        }
        (DataType::Struct(in_children), DataType::Struct(tbl_children)) => {
            (!in_children.is_empty() || tbl_children.is_empty())
                && in_children.iter().all(|in_child| {
                    tbl_children
                        .iter()
                        .find(|tbl_child| tbl_child.name() == in_child.name())
                        .is_some_and(|tbl_child| {
                            is_safe_merge_cast(in_child.data_type(), tbl_child.data_type())
                        })
                })
        }
        (DataType::Date32, DataType::Date64) => true,
        _ => is_lossless_numeric_widening(input, target),
    }
}

/// Build expressions to project input fields to match the table schema.
///
/// For each table field that exists in the input, produce an expression that
/// reads from the input and casts if needed. Fields in the table but not in the
/// input are omitted (the storage layer handles missing columns).
/// `ancestors` carries the validity of the parents, for blob range validation and for
/// nulls in required struct children. A non-nullable child beneath a null parent stays
/// valid unless it holds such a null.
pub(super) fn build_field_exprs(
    input_fields: &Fields,
    table_fields: &Fields,
    get_input_expr: &dyn Fn(usize) -> Arc<dyn PhysicalExpr>,
    ancestors: &[Arc<dyn PhysicalExpr>],
) -> Result<Vec<(Arc<dyn PhysicalExpr>, FieldRef)>> {
    build_field_exprs_with_mode(
        input_fields,
        table_fields,
        get_input_expr,
        ancestors,
        CastMode::All,
    )
}

fn build_field_exprs_with_mode(
    input_fields: &Fields,
    table_fields: &Fields,
    get_input_expr: &dyn Fn(usize) -> Arc<dyn PhysicalExpr>,
    ancestors: &[Arc<dyn PhysicalExpr>],
    cast_mode: CastMode,
) -> Result<Vec<(Arc<dyn PhysicalExpr>, FieldRef)>> {
    let config = Arc::new(ConfigOptions::default());
    let mut result = Vec::new();

    for table_field in table_fields {
        let Some(input_idx) = input_fields
            .iter()
            .position(|f| f.name() == table_field.name())
        else {
            continue;
        };

        let input_field = &input_fields[input_idx];
        let input_expr = get_input_expr(input_idx);
        let table_field = &write_projection_field(input_field, table_field);

        // PyArrow's pa.json_() is already labelled arrow.json, which is what lance-core wants
        // to see, so pass it straight through once its extension metadata matches the table's
        // (see `arrow_json_field`); otherwise it takes the relabelling cast below.
        if is_json_field(table_field)
            && is_arrow_json_field(input_field)
            && input_field.as_ref() == &arrow_json_field(table_field, input_field.data_type())
        {
            result.push((input_expr, Arc::clone(input_field) as FieldRef));
            continue;
        }

        validate_field_extension(input_field, table_field, table_field.name())?;

        // Keep JSON text labelled until the writer encodes it. Structs use the
        // field-by-field projection below, which also handles partial input.
        let json_target = match (input_field.data_type(), table_field.data_type()) {
            (DataType::Struct(_), DataType::Struct(_)) => None,
            _ => json_write_target(input_field, table_field)?,
        };
        if let Some(target) = json_target
            && can_cast_write_types(input_field.data_type(), target.data_type())
        {
            if cast_mode == CastMode::MergeSafe
                && !is_safe_merge_cast(input_field.data_type(), target.data_type())
            {
                return Err(Error::InvalidInput {
                    message: format!(
                        "cannot safely cast merge field '{}' from {} to {}",
                        table_field.name(),
                        input_field.data_type(),
                        target.data_type(),
                    ),
                });
            }
            // The label goes on the cast's target field rather than the field returned
            // alongside it, because DataFusion derives the projection's output schema from
            // `PhysicalExpr::return_field`.
            validate_cast_extensions(input_field, &target, table_field.name())?;
            let target: FieldRef = Arc::new(target);
            let relaxed = relax_nested_nullability(target.data_type());
            let expr: Arc<dyn PhysicalExpr> = if &relaxed == target.data_type() {
                Arc::new(CastExpr::new_with_target_field(
                    align_list_cast_input(input_expr, input_field, target.data_type(), &config),
                    target.clone(),
                    None,
                ))
            } else {
                let relaxed_target =
                    Arc::new(target.as_ref().clone().with_data_type(relaxed.clone()));
                let cast = Arc::new(CastExpr::new_with_target_field(
                    align_list_cast_input(input_expr, input_field, &relaxed, &config),
                    relaxed_target,
                    None,
                ));
                Arc::new(ScalarFunctionExpr::new(
                    &format!("restore_nullability({})", target.name()),
                    RESTORE_NULLABILITY_UDF.clone(),
                    vec![cast],
                    target.clone(),
                    config.clone(),
                ))
            };
            result.push((expr, target));
            continue;
        }

        // Blob columns accept raw binary on write; exact matches pass through below.
        if table_field.is_blob_v2() && input_field.as_ref() != table_field.as_ref() {
            result.push(coerce_blob_expr(
                input_expr,
                input_field,
                table_field,
                &config,
                ancestors,
            )?);
            continue;
        }

        // Blob values in lists need the same coercion as top-level blob columns.
        if let Some(coerced) =
            coerce_blob_list_expr(input_expr.clone(), input_field, table_field, ancestors)?
        {
            result.push(coerced);
            continue;
        }

        // A column whose values are all null infers as `Null` (pyarrow does this for a list of
        // dicts), so there is no input type to cast from. Emit typed nulls carrying the table
        // field verbatim: a plain cast would drop the field metadata, and extension columns
        // such as lance.json are identified by that metadata alone, so lance-core would then
        // reject the batch as a schema mismatch.
        if matches!(input_field.data_type(), DataType::Null)
            && !matches!(table_field.data_type(), DataType::Null)
        {
            result.push((null_literal(table_field)?, table_field.clone()));
            continue;
        }

        let expr = match (input_field.data_type(), table_field.data_type()) {
            // Both are structs: recurse into sub-fields to handle subschemas and casts.
            (DataType::Struct(in_children), DataType::Struct(tbl_children))
                if in_children != tbl_children =>
            {
                let mut child_ancestors = ancestors.to_vec();
                child_ancestors.push(input_expr.clone());
                let mut sub_exprs = build_field_exprs_with_mode(
                    in_children,
                    tbl_children,
                    &|child_idx| {
                        let child_name = in_children[child_idx].name();
                        Arc::new(ScalarFunctionExpr::new(
                            &format!("get_field({child_name})"),
                            get_field(),
                            vec![
                                input_expr.clone(),
                                Arc::new(Literal::new(ScalarValue::from(child_name.as_str()))),
                            ],
                            Arc::new(in_children[child_idx].as_ref().clone()),
                            config.clone(),
                        )) as Arc<dyn PhysicalExpr>
                    },
                    &child_ancestors,
                    cast_mode,
                )?;

                // An empty dict has no children to read, and `named_struct` panics
                // without arguments, so write a null for every child.
                if sub_exprs.is_empty() {
                    if cast_mode == CastMode::MergeSafe {
                        return Err(Error::InvalidInput {
                            message: format!(
                                "cannot safely merge empty struct field '{}' into non-empty table struct",
                                table_field.name(),
                            ),
                        });
                    }
                    for child in tbl_children {
                        if !child.is_nullable() {
                            return Err(Error::InvalidInput {
                                message: format!(
                                    "field '{}' is missing its required child '{}'",
                                    table_field.name(),
                                    child.name(),
                                ),
                            });
                        }
                        sub_exprs.push((null_literal(child)?, child.clone()));
                    }
                }

                let output_struct_fields: Fields = sub_exprs
                    .iter()
                    .map(|(_, f)| f.clone())
                    .collect::<Vec<_>>()
                    .into();
                let output_field: FieldRef = Arc::new(
                    table_field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(output_struct_fields)),
                );

                // Build named_struct(lit("a"), expr_a, lit("b"), expr_b, ...)
                let mut ns_args: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
                for (sub_expr, sub_field) in &sub_exprs {
                    ns_args.push(Arc::new(Literal::new(ScalarValue::from(
                        sub_field.name().as_str(),
                    ))));
                    ns_args.push(sub_expr.clone());
                }

                // A null struct can hide a null in a required child. Build the struct with
                // nullable children, since `named_struct` panics on such a null. The step
                // that restores the parent's nulls then checks the required children.
                let nullable_children = sub_exprs
                    .iter()
                    .map(|(_, f)| f.as_ref().clone().with_nullable(true))
                    .collect();
                let ns_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                    &format!("named_struct({})", table_field.name()),
                    named_struct(),
                    ns_args,
                    Arc::new(
                        output_field
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(nullable_children)),
                    ),
                    config.clone(),
                ));

                result.push((
                    restore_struct_validity(
                        ns_expr,
                        input_expr,
                        input_field,
                        &output_field,
                        ancestors,
                        config.clone(),
                    ),
                    output_field,
                ));
                continue;
            }
            (inp, tbl) if inp == tbl => {
                // A direct projection keeps the input field's metadata.
                if input_field.metadata() == table_field.metadata() {
                    input_expr
                } else {
                    Arc::new(CastExpr::new_with_target_field(
                        input_expr,
                        table_field.clone(),
                        None,
                    ))
                }
            }
            // Types differ: cast.
            // safe: false (the default) means overflow/truncation errors surface at execution time.
            (_, tbl) if can_cast_write_types(input_field.data_type(), tbl) => {
                if cast_mode == CastMode::MergeSafe
                    && !is_safe_merge_cast(input_field.data_type(), tbl)
                {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "cannot safely cast merge field '{}' from {} to {}",
                            table_field.name(),
                            input_field.data_type(),
                            tbl,
                        ),
                    });
                }
                // DataFusion refuses at planning time to cast a nullable struct child to a
                // non-nullable one, which rejects every list<struct> write whose input was
                // inferred as nullable (e.g. from Python dicts). Cast to the table type with
                // nested fields relaxed instead, then restore the declared nullability, which
                // Arrow checks against the actual values.
                let relaxed = relax_nested_nullability(tbl);
                let target = Arc::new(table_field.as_ref().clone().with_data_type(relaxed.clone()));
                validate_cast_extensions(input_field, &target, table_field.name())?;
                let input_expr = if table_field.is_nullable() {
                    mask_hidden_values(input_expr, input_field, ancestors, &config)
                } else {
                    input_expr
                };
                let input_expr = align_list_cast_input(input_expr, input_field, &relaxed, &config);
                let cast: Arc<dyn PhysicalExpr> =
                    Arc::new(CastExpr::new_with_target_field(input_expr, target, None));
                if &relaxed == tbl {
                    cast
                } else {
                    Arc::new(ScalarFunctionExpr::new(
                        &format!("restore_nullability({})", table_field.name()),
                        RESTORE_NULLABILITY_UDF.clone(),
                        vec![cast],
                        table_field.clone(),
                        config.clone(),
                    ))
                }
            }
            (inp, tbl) => {
                return Err(Error::InvalidInput {
                    message: format!(
                        "cannot cast field '{}' from {} to {}",
                        table_field.name(),
                        inp,
                        tbl,
                    ),
                });
            }
        };

        result.push((expr, table_field.clone()));
    }

    Ok(result)
}

/// Match `CastExpr`'s planning rules. Arrow's predicate rejects nested struct
/// evolution, while DataFusion fills missing nullable fields by name.
fn can_cast_write_types(input: &DataType, target: &DataType) -> bool {
    can_cast_types(input, target)
        || (requires_nested_struct_cast(input, target)
            && has_all_required_struct_children(input, target)
            && validate_data_type_compatibility("", input, &relax_nested_nullability(target))
                .is_ok())
}

/// DataFusion validates missing struct children and supplied-child nullability
/// together. Writes relax the latter for the cast and restore it afterward, so
/// retain only the missing required-child check against the declared schema.
fn has_all_required_struct_children(input: &DataType, target: &DataType) -> bool {
    match (input, target) {
        (DataType::Struct(input), DataType::Struct(target)) => target.iter().all(|target_field| {
            input.find(target_field.name()).map_or_else(
                || target_field.is_nullable(),
                |(_, input_field)| {
                    has_all_required_struct_children(
                        input_field.data_type(),
                        target_field.data_type(),
                    )
                },
            )
        }),
        (
            DataType::List(input)
            | DataType::LargeList(input)
            | DataType::ListView(input)
            | DataType::LargeListView(input),
            DataType::List(target)
            | DataType::LargeList(target)
            | DataType::ListView(target)
            | DataType::LargeListView(target),
        ) => has_all_required_struct_children(input.data_type(), target.data_type()),
        (
            DataType::FixedSizeList(input, input_size),
            DataType::FixedSizeList(target, target_size),
        ) if input_size == target_size => {
            has_all_required_struct_children(input.data_type(), target.data_type())
        }
        (DataType::Dictionary(_, input), DataType::Dictionary(_, target)) => {
            has_all_required_struct_children(input, target)
        }
        _ => true,
    }
}

fn write_projection_field(input: &Field, target: &FieldRef) -> FieldRef {
    let primary_key_keys = [
        LANCE_UNENFORCED_PRIMARY_KEY,
        LANCE_UNENFORCED_PRIMARY_KEY_POSITION,
    ];
    // CastExpr can expose a nullable input as nullable even with an explicit
    // non-nullable target. Lance validates primary-key declarations on incoming
    // schemas before it can check the actual values against the stored schema.
    if input.is_nullable()
        && primary_key_keys
            .iter()
            .any(|key| target.metadata().contains_key(*key))
    {
        let mut metadata = target.metadata().clone();
        for key in primary_key_keys {
            metadata.remove(key);
        }
        Arc::new(target.as_ref().clone().with_metadata(metadata))
    } else {
        target.clone()
    }
}

fn align_list_cast_input(
    input: Arc<dyn PhysicalExpr>,
    field: &FieldRef,
    target: &DataType,
    config: &Arc<ConfigOptions>,
) -> Arc<dyn PhysicalExpr> {
    let alignment = if requires_nested_struct_cast(field.data_type(), target) {
        AlignListCast::new_for_datafusion(field.data_type(), target)
    } else {
        AlignListCast::new(field.data_type(), target)
    };
    let Some(alignment) = alignment else {
        return input;
    };
    Arc::new(ScalarFunctionExpr::new(
        "align_list_cast_input",
        Arc::new(ScalarUDF::from(AlignListCastUdf {
            signature: Signature::any(1, Volatility::Immutable),
            alignment,
        })),
        vec![input],
        field.clone(),
        config.clone(),
    ))
}

#[derive(Debug, Hash, PartialEq, Eq)]
struct AlignListCastUdf {
    signature: Signature,
    alignment: AlignListCast,
}

impl ScalarUDFImpl for AlignListCastUdf {
    fn name(&self) -> &str {
        "align_list_cast_input"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        Ok(ColumnarValue::Array(self.alignment.prepare(array)?))
    }
}

// `named_struct` returns a struct with no null bitmap, and the `get_field` calls feeding it
// read each child without applying the parent's validity, so a null input struct would come
// back non-null with its masked children exposed. Move the input's null buffer onto the
// rebuilt struct.
fn restore_struct_validity(
    rebuilt: Arc<dyn PhysicalExpr>,
    input_expr: Arc<dyn PhysicalExpr>,
    input_field: &FieldRef,
    output_field: &FieldRef,
    ancestors: &[Arc<dyn PhysicalExpr>],
    config: Arc<ConfigOptions>,
) -> Arc<dyn PhysicalExpr> {
    let has_required_child = matches!(
        output_field.data_type(),
        DataType::Struct(children) if children.iter().any(|child| !child.is_nullable())
    );
    if !input_field.is_nullable() && !has_required_child {
        return rebuilt;
    }

    // A struct that is not nullable can only have nulls that a parent hides. They count
    // as nulls further up, so the struct stays valid if it can.
    let mut args = if input_field.is_nullable() {
        vec![rebuilt, input_expr]
    } else {
        let valid = Literal::new(ScalarValue::Boolean(Some(true)));
        vec![rebuilt, Arc::new(valid), input_expr]
    };
    if has_required_child {
        args.extend(ancestors.iter().cloned());
    }
    Arc::new(ScalarFunctionExpr::new(
        &format!("restore_validity({})", output_field.name()),
        RESTORE_VALIDITY_UDF.clone(),
        args,
        output_field.clone(),
        config,
    ))
}

static RESTORE_VALIDITY_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> =
    LazyLock::new(|| Arc::new(datafusion_expr::ScalarUDF::from(RestoreValidityUdf::new())));

/// Returns its first argument, a struct, carrying the null buffer of its second.
///
/// Its children take the nullability of the expression's declared return type. If the second
/// argument is valid in a row with a null in a required child, the row becomes null where
/// any later argument is null. Those are the structs and lists that can hide the row. If
/// none of them is null, Arrow reports an error.
///
/// Selecting a typed null for the null rows instead would nullify their children too, which
/// older Lance file formats reject for a non-nullable child, even where the parent masks it.
/// Children therefore have to survive the round trip byte for byte.
#[derive(Debug, Hash, PartialEq, Eq)]
struct RestoreValidityUdf {
    signature: Signature,
}

impl RestoreValidityUdf {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RestoreValidityUdf {
    fn name(&self) -> &str {
        "restore_validity"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let rows = args.number_rows;
        let rebuilt = args.args[0].to_array(rows)?;
        let DataType::Struct(fields) = args.return_field.data_type() else {
            return Err(DataFusionError::Internal(format!(
                "restore_validity returns a struct, not {}",
                args.return_field.data_type()
            )));
        };

        let rebuilt = rebuilt.as_struct_opt().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "restore_validity expects a struct, got {}",
                rebuilt.data_type()
            ))
        })?;

        let union_nulls = |nulls: Option<NullBuffer>, array: &ArrayRef| {
            NullBuffer::union(nulls.as_ref(), array.logical_nulls().as_ref())
        };
        let mut nulls = args.args[1].to_array(rows)?.logical_nulls();
        let missing = fields
            .iter()
            .zip(rebuilt.columns())
            .filter(|(field, _)| !field.is_nullable())
            .fold(None, |missing, (_, child)| union_nulls(missing, child));
        if let Some(missing) = missing {
            let mut parents = None;
            for parent in &args.args[2..] {
                parents = union_nulls(parents, &parent.to_array(rows)?);
            }
            // Leave the other rows valid. This struct can be a required list item, and
            // Arrow rejects a null in one even if a parent of the list is null.
            if let Some(parents) = parents {
                let hidden = NullBuffer::new(missing.inner() | parents.inner());
                nulls = NullBuffer::union(nulls.as_ref(), Some(&hidden));
            }
        }
        let columns = rebuilt.columns().to_vec();
        let restored = StructArray::try_new_with_length(fields.clone(), columns, nulls, rows)?;
        Ok(ColumnarValue::Array(Arc::new(restored)))
    }
}

/// Null the child values that sit under a null struct before they are cast.
///
/// Such a child can hold any placeholder, like the empty list PyArrow writes for a
/// vector, and the cast would fail on a value that the parent hides anyway.
fn mask_hidden_values(
    child: Arc<dyn PhysicalExpr>,
    child_field: &FieldRef,
    ancestors: &[Arc<dyn PhysicalExpr>],
    config: &Arc<ConfigOptions>,
) -> Arc<dyn PhysicalExpr> {
    // These types have no null buffer of their own to mask
    if ancestors.is_empty()
        || matches!(
            child_field.data_type(),
            DataType::Union(_, _) | DataType::RunEndEncoded(_, _)
        )
    {
        return child;
    }

    let mut args = vec![child];
    args.extend(ancestors.iter().cloned());
    Arc::new(ScalarFunctionExpr::new(
        &format!("mask_hidden_values({})", child_field.name()),
        MASK_HIDDEN_VALUES_UDF.clone(),
        args,
        Arc::new(child_field.as_ref().clone().with_nullable(true)),
        config.clone(),
    ))
}

static MASK_HIDDEN_VALUES_UDF: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(MaskHiddenValuesUdf::new())));

/// Returns its first argument with a null wherever any other argument is null.
#[derive(Debug, Hash, PartialEq, Eq)]
struct MaskHiddenValuesUdf {
    signature: Signature,
}

impl MaskHiddenValuesUdf {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MaskHiddenValuesUdf {
    fn name(&self) -> &str {
        "mask_hidden_values"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let values = args.args[0].to_array(args.number_rows)?;
        let mut nulls = None;
        for ancestor in &args.args[1..] {
            let ancestor = ancestor.to_array(args.number_rows)?;
            nulls = NullBuffer::union(nulls.as_ref(), ancestor.logical_nulls().as_ref());
        }
        Ok(ColumnarValue::Array(match nulls {
            Some(nulls) => nullif(&values, &BooleanArray::new(!nulls.inner(), None))?,
            None => values,
        }))
    }
}

fn list_item_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => Some(item),
        _ => None,
    }
}

fn has_field_extension(field: &Field) -> bool {
    field.extension_type_name().is_some() || field.extension_type_metadata().is_some()
}

fn has_nested_extension(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, values) => has_nested_extension(values),
        DataType::RunEndEncoded(ends, values) => {
            has_explicit_extension(ends) || has_explicit_extension(values)
        }
        DataType::Map(entries, _) => has_explicit_extension(entries),
        DataType::Struct(fields) => fields.iter().any(|field| has_explicit_extension(field)),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| has_explicit_extension(field)),
        other => list_item_field(other).is_some_and(|item| has_explicit_extension(item)),
    }
}

pub(super) fn has_explicit_extension(field: &Field) -> bool {
    has_field_extension(field) || has_nested_extension(field.data_type())
}

fn validate_field_extension(input: &Field, target: &Field, path: &str) -> Result<()> {
    let input_name = input.extension_type_name();
    let input_metadata = input.extension_type_metadata();
    let target_name = target.extension_type_name();
    let target_metadata = target.extension_type_metadata();
    // PyArrow infers this type from `uuid.UUID` values. Their bytes are all a plain
    // 16-byte column stores.
    let uuid_bytes = DataType::FixedSizeBinary(16);
    if input_name == Some("arrow.uuid")
        && target_name.is_none()
        && input.data_type() == &uuid_bytes
        && target.data_type() == &uuid_bytes
    {
        return Ok(());
    }
    // Arrow JSON text encodes to Lance JSONB at write time.
    let json_text = is_arrow_json_field(input);
    let json_conversion = json_text && is_json_field(target);
    // PyArrow exports an empty metadata value for parameterless JSON and blob
    // declarations that Rust represents with an absent metadata key.
    let empty_extension_metadata = ((json_text
        && (json_conversion || is_arrow_json_field(target)))
        || (input.is_blob_v2() && target.is_blob_v2()))
        && input_metadata == Some("")
        && target_metadata.is_none();
    if (input_name.is_some() && input_name != target_name && !json_conversion)
        || (input_metadata.is_some()
            && input_metadata != target_metadata
            && !empty_extension_metadata)
    {
        return Err(Error::InvalidInput {
            message: format!(
                "conflicting Arrow extension for field '{path}': input declares {input_name:?} ({input_metadata:?}), destination declares {target_name:?} ({target_metadata:?})"
            ),
        });
    }
    Ok(())
}

fn unmapped_extension(path: &str) -> Error {
    Error::InvalidInput {
        message: format!(
            "conflicting Arrow extension for field '{path}': the cast would discard a declared extension"
        ),
    }
}

pub(super) fn validate_cast_extensions(input: &Field, target: &Field, path: &str) -> Result<()> {
    validate_mapped_field(
        input,
        target,
        path,
        requires_nested_struct_cast(input.data_type(), target.data_type()),
    )
}

/// Check extension declarations before an SDK normalizes a write schema.
#[doc(hidden)]
pub fn validate_schema_cast_extensions(input: &Schema, target: &Schema) -> Result<()> {
    for field in input.fields() {
        if let Ok(destination) = target.field_with_name(field.name()) {
            validate_cast_extensions(field, destination, field.name())?;
        }
    }
    Ok(())
}

fn validate_mapped_field(
    input: &Field,
    target: &Field,
    path: &str,
    datafusion_nested: bool,
) -> Result<()> {
    validate_field_extension(input, target, path)?;
    validate_cast_types(
        input.data_type(),
        target.data_type(),
        target,
        path,
        datafusion_nested,
    )
}

/// Follow the same child mapping as the physical cast. DataFusion's nested
/// kernel recurses by name, whereas Arrow can fall back to struct positions.
fn validate_cast_types(
    input: &DataType,
    output: &DataType,
    target: &Field,
    path: &str,
    datafusion_nested: bool,
) -> Result<()> {
    use DataType::*;
    if input == output || input == &Null {
        return Ok(());
    }

    let check_child = |source: &Field, destination: &Field, nested| {
        validate_mapped_field(
            source,
            destination,
            &format!("{path}.{}", destination.name()),
            nested,
        )
    };

    match (input, output) {
        (RunEndEncoded(in_ends, in_values), RunEndEncoded(out_ends, out_values)) => {
            check_child(in_ends, out_ends, false)?;
            return check_child(in_values, out_values, false);
        }
        (RunEndEncoded(ends, values), _) => {
            if has_explicit_extension(ends) {
                return Err(unmapped_extension(&format!("{path}.{}", ends.name())));
            }
            let path = format!("{path}.{}", values.name());
            validate_field_extension(values, target, &path)?;
            return validate_cast_types(values.data_type(), output, target, &path, false);
        }
        (_, RunEndEncoded(_, values)) => {
            return validate_cast_types(input, values.data_type(), values, path, false);
        }
        (Union(fields, _), _) if !matches!(output, Union(..)) => {
            // Arrow prefers an exact type match. A single arm is unambiguous
            // even if it needs a cast. For other selections only accept arms
            // whose discarded metadata cannot affect the write.
            let selected = if fields.len() == 1 {
                fields.iter().next()
            } else {
                fields.iter().find(|(_, field)| field.data_type() == output)
            };
            for (id, field) in fields.iter() {
                let arm_path = format!("{path}.{}", field.name());
                if selected.is_some_and(|(selected_id, _)| id == selected_id) {
                    validate_field_extension(field, target, &arm_path)?;
                    validate_cast_types(field.data_type(), output, target, &arm_path, false)?;
                } else if has_explicit_extension(field) {
                    return Err(unmapped_extension(&arm_path));
                }
            }
            return Ok(());
        }
        (Dictionary(_, source), Dictionary(_, destination)) => {
            return validate_cast_types(source, destination, target, path, datafusion_nested);
        }
        (Dictionary(_, source), _) => {
            return validate_cast_types(source, output, target, path, false);
        }
        (_, Dictionary(_, destination)) => {
            return validate_cast_types(input, destination, target, path, false);
        }
        (Map(source, _), Map(destination, _)) => {
            let path = format!("{path}.{}", destination.name());
            validate_field_extension(source, destination, &path)?;
            if let (Struct(source), Struct(destination)) =
                (source.data_type(), destination.data_type())
            {
                // Unlike ordinary structs, Arrow maps entries' key and value
                // fields by position irrespective of their names.
                for (src, dst) in source.iter().zip(destination) {
                    validate_mapped_field(src, dst, &format!("{path}.{}", dst.name()), false)?;
                }
                return Ok(());
            }
        }
        (Struct(source), Struct(destination)) => {
            let same_order = source.len() == destination.len()
                && source
                    .iter()
                    .zip(destination)
                    .all(|(src, dst)| src.name() == dst.name());
            if !datafusion_nested && same_order {
                for (src, dst) in source.iter().zip(destination) {
                    check_child(src, dst, false)?;
                }
                return Ok(());
            }
            if datafusion_nested
                || destination
                    .iter()
                    .all(|dst| source.find(dst.name()).is_some())
            {
                for dst in destination {
                    if let Some((_, src)) = source.find(dst.name()) {
                        check_child(src, dst, datafusion_nested)?;
                    }
                }
                for src in source {
                    if destination.find(src.name()).is_none() && has_explicit_extension(src) {
                        return Err(unmapped_extension(&format!("{path}.{}", src.name())));
                    }
                }
                return Ok(());
            }
            if source.len() == destination.len() {
                for (src, dst) in source.iter().zip(destination) {
                    check_child(src, dst, false)?;
                }
                return Ok(());
            }
        }
        _ => {}
    }

    match (list_item_field(input), list_item_field(output)) {
        (Some(src), Some(dst)) => {
            let same_representation =
                std::mem::discriminant(input) == std::mem::discriminant(output);
            check_child(src, dst, datafusion_nested && same_representation)
        }
        (Some(src), None) if matches!(input, FixedSizeList(_, 1)) => {
            let item_path = format!("{path}.{}", src.name());
            validate_field_extension(src, target, &item_path)?;
            validate_cast_types(src.data_type(), output, target, &item_path, false)
        }
        (None, Some(dst)) if !matches!(output, FixedSizeList(_, size) if *size != 1) => {
            validate_cast_types(
                input,
                dst.data_type(),
                dst,
                &format!("{path}.{}", dst.name()),
                false,
            )
        }
        _ if has_nested_extension(input) => Err(unmapped_extension(path)),
        _ => Ok(()),
    }
}

/// `data_type` with every field nested inside it marked nullable.
fn relax_nested_nullability(data_type: &DataType) -> DataType {
    fn relax_field(field: &FieldRef) -> FieldRef {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(relax_nested_nullability(field.data_type()))
                .with_nullable(true),
        )
    }
    match data_type {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(relax_field).collect()),
        DataType::List(item) => DataType::List(relax_field(item)),
        DataType::LargeList(item) => DataType::LargeList(relax_field(item)),
        DataType::ListView(item) => DataType::ListView(relax_field(item)),
        DataType::LargeListView(item) => DataType::LargeListView(relax_field(item)),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(relax_field(item), *size),
        DataType::Dictionary(key, val) => {
            DataType::Dictionary(key.clone(), Box::new(relax_nested_nullability(val)))
        }
        other => other.clone(),
    }
}

static RESTORE_NULLABILITY_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> = LazyLock::new(|| {
    Arc::new(datafusion_expr::ScalarUDF::from(
        RestoreNullabilityUdf::new(),
    ))
});

/// Casts its argument to the expression's declared return type, which differs from the
/// argument only in the nullability of nested fields. Arrow validates the result, so a null
/// in a non-nullable child (not masked by a null parent) fails at execution time.
#[derive(Debug, Hash, PartialEq, Eq)]
struct RestoreNullabilityUdf {
    signature: Signature,
}

impl RestoreNullabilityUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RestoreNullabilityUdf {
    fn name(&self) -> &str {
        "restore_nullability"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        let restored = arrow_cast::cast(&array, args.return_field.data_type())?;
        Ok(ColumnarValue::Array(restored))
    }
}

// The storage type arrow.json would use for `input`, or None if it cannot hold JSON text.
fn arrow_json_storage_type(input: &DataType) -> Option<DataType> {
    match input {
        // arrow.json only recognises Utf8 and LargeUtf8 storage, so a view has to be cast.
        DataType::Utf8 | DataType::Utf8View => Some(DataType::Utf8),
        DataType::LargeUtf8 => Some(DataType::LargeUtf8),
        _ => None,
    }
}

/// The arrow.json field lance-core should see for `table_field`, a lance.json leaf.
///
/// Lance-core converts the leaf to lance.json by swapping the extension name and keeping the
/// rest of the field metadata, and the file writer then requires the result to match the stored
/// field exactly, `ARROW:extension:metadata` included. PyArrow exports every extension field
/// with that key (empty for JSON), while a schema built in Rust omits it, so the relabelled
/// field mirrors the table field's metadata rather than carrying a fixed set of keys.
fn arrow_json_field(table_field: &Field, storage: &DataType) -> Field {
    let mut metadata = table_field.metadata().clone();
    metadata.insert(
        ARROW_EXT_NAME_KEY.to_string(),
        ARROW_JSON_EXT_NAME.to_string(),
    );
    Field::new(
        table_field.name(),
        storage.clone(),
        table_field.is_nullable(),
    )
    .with_metadata(metadata)
}

/// Choose the field to write for a JSON column or a container of JSON columns.
///
/// Check the original fields before attaching the destination metadata. A cast to
/// LargeBinary can attach the `lance.json` marker without encoding the bytes.
fn json_write_target(input: &Field, target: &Field) -> Result<Option<Field>> {
    if input.data_type() == &DataType::Null || !has_json_fields(target) {
        return Ok(None);
    }
    if is_json_field(target) {
        if is_json_field(input) {
            return Ok(None);
        }
        let storage =
            arrow_json_storage_type(input.data_type()).ok_or_else(|| Error::InvalidInput {
                message: format!(
                    "field '{}' requires JSON text or a JSONB column marked as lance.json, got {}",
                    input.name(),
                    input.data_type(),
                ),
            })?;
        return Ok(Some(arrow_json_field(target, &storage)));
    }

    let data_type = match (input.data_type(), target.data_type()) {
        (
            DataType::List(input_item)
            | DataType::LargeList(input_item)
            | DataType::FixedSizeList(input_item, _)
            | DataType::ListView(input_item)
            | DataType::LargeListView(input_item),
            DataType::List(target_item)
            | DataType::LargeList(target_item)
            | DataType::FixedSizeList(target_item, _),
        ) => {
            let Some(item) = json_write_target(input_item, target_item)? else {
                return Ok(None);
            };
            let item = Arc::new(item);
            match target.data_type() {
                DataType::List(_) => DataType::List(item),
                DataType::LargeList(_) => DataType::LargeList(item),
                DataType::FixedSizeList(_, len) => DataType::FixedSizeList(item, *len),
                _ => unreachable!("matched a list type above"),
            }
        }
        (DataType::Map(input_entries, _), DataType::Map(target_entries, sorted))
            if let (DataType::Struct(input_fields), DataType::Struct(target_fields)) =
                (input_entries.data_type(), target_entries.data_type()) =>
        {
            // Arrow casts map keys and values by position.
            let Some(fields) = json_struct_write_fields(input_fields, target_fields, false)? else {
                return Ok(None);
            };
            let entries = target_entries
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(fields));
            DataType::Map(Arc::new(entries), *sorted)
        }
        (DataType::Struct(input_fields), DataType::Struct(target_fields)) => {
            // Arrow may fall back to position while DataFusion matches by name.
            // Require unambiguous names before assigning JSON types to a struct.
            if input_fields.len() == target_fields.len()
                && !target_fields
                    .iter()
                    .all(|field| input_fields.find(field.name()).is_some())
            {
                return Err(Error::InvalidInput {
                    message: format!(
                        "cannot match JSON struct fields by name in '{}'",
                        input.name()
                    ),
                });
            }
            let Some(fields) = json_struct_write_fields(input_fields, target_fields, true)? else {
                return Ok(None);
            };
            DataType::Struct(fields)
        }
        (DataType::Dictionary(_, values), _) => {
            return json_write_target(
                &input.clone().with_data_type(values.as_ref().clone()),
                target,
            );
        }
        (DataType::RunEndEncoded(_, values), _) => {
            return json_write_target(
                &input.clone().with_data_type(values.data_type().clone()),
                target,
            );
        }
        _ => {
            return Err(Error::InvalidInput {
                message: format!(
                    "cannot cast field '{}' from {} to {} containing JSON",
                    input.name(),
                    input.data_type(),
                    target.data_type(),
                ),
            });
        }
    };

    Ok(Some(target.clone().with_data_type(data_type)))
}

fn json_struct_write_fields(
    input: &Fields,
    target: &Fields,
    match_by_name: bool,
) -> Result<Option<Fields>> {
    let mut fields = Vec::with_capacity(target.len());
    let mut converted = false;
    for (index, target_field) in target.iter().enumerate() {
        let input_field = if match_by_name {
            input.find(target_field.name()).map(|(_, field)| field)
        } else {
            input.get(index)
        };
        if let Some(input_field) = input_field
            && let Some(field) = json_write_target(input_field, target_field)?
        {
            converted = true;
            fields.push(Arc::new(field));
        } else {
            fields.push(target_field.clone());
        }
    }
    Ok(converted.then(|| fields.into()))
}

// The field's metadata is attached to the literal itself, because DataFusion derives the
// projection's output schema from `PhysicalExpr::return_field` rather than from the field we
// return alongside the expression.
fn null_literal(field: &FieldRef) -> Result<Arc<dyn PhysicalExpr>> {
    let scalar = ScalarValue::try_new_null(field.data_type()).map_err(|e| Error::InvalidInput {
        message: format!(
            "cannot build null literal for column '{}' of type {}: {e}",
            field.name(),
            field.data_type()
        ),
    })?;
    Ok(Arc::new(Literal::new_with_metadata(
        scalar,
        Some(FieldMetadata::from(field.as_ref())),
    )))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::buffer::OffsetBuffer;
    use arrow_array::cast::AsArray;
    use arrow_array::{
        Array, ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, ListArray,
        RecordBatch, StringArray, StructArray, UInt32Array, UInt64Array,
    };
    use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};
    use datafusion::prelude::SessionContext;
    use datafusion_catalog::MemTable;
    use futures::TryStreamExt;

    use super::cast_to_table_schema;

    async fn plan_from_batch(
        batch: RecordBatch,
    ) -> Arc<dyn datafusion_physical_plan::ExecutionPlan> {
        let schema = batch.schema();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(table)).unwrap();
        let df = ctx.table("t").await.unwrap();
        df.create_physical_plan().await.unwrap()
    }

    async fn collect(plan: Arc<dyn datafusion_physical_plan::ExecutionPlan>) -> RecordBatch {
        let ctx = SessionContext::new();
        let stream = plan.execute(0, ctx.task_ctx()).unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        arrow_select::concat::concat_batches(&plan.schema(), &batches).unwrap()
    }

    #[tokio::test]
    async fn test_noop_when_schemas_match() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
        )
        .unwrap();

        let input = plan_from_batch(batch).await;
        let input_ptr = Arc::as_ptr(&input);
        let result = cast_to_table_schema(input, &schema).unwrap();
        assert_eq!(Arc::as_ptr(&result), input_ptr);
    }

    #[tokio::test]
    async fn test_simple_type_cast() {
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("val", DataType::Float32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Float32Array::from(vec![1.5, 2.5, 3.5])),
            ],
        )
        .unwrap();

        let table_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, false),
        ]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        assert_eq!(result.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(result.schema().field(1).data_type(), &DataType::Float64);

        let ids: &Int64Array = result.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(ids.values(), &[1, 2, 3]);

        let vals: &Float64Array = result.column(1).as_any().downcast_ref().unwrap();
        assert!((vals.value(0) - 1.5).abs() < 1e-6);
        assert!((vals.value(1) - 2.5).abs() < 1e-6);
        assert!((vals.value(2) - 3.5).abs() < 1e-6);
    }

    #[tokio::test]
    async fn test_missing_table_field_skipped() {
        // Input has "a", table expects "a" and "b". "b" is omitted from the
        // projection since the storage layer fills in missing columns.
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![10, 20]))],
        )
        .unwrap();

        let table_schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        assert_eq!(result.num_columns(), 1);
        assert_eq!(result.schema().field(0).name(), "a");
    }

    #[tokio::test]
    async fn test_extra_input_fields_dropped() {
        // Input has "a" and "extra"; table only expects "a".
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("extra", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
        )
        .unwrap();

        let table_schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        assert_eq!(result.num_columns(), 1);
        assert_eq!(result.schema().field(0).name(), "a");
        assert_eq!(result.schema().field(0).data_type(), &DataType::Int64);
    }

    #[tokio::test]
    async fn test_reorders_to_table_schema() {
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("b", DataType::Utf8, false),
                Field::new("a", DataType::Int32, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )
        .unwrap();

        let table_schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, false),
        ]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        assert_eq!(result.schema().field(0).name(), "a");
        assert_eq!(result.schema().field(1).name(), "b");

        let a: &Int32Array = result.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(a.values(), &[1, 2]);
        let b: &StringArray = result.column(1).as_any().downcast_ref().unwrap();
        assert_eq!(b.value(0), "x");
    }

    #[tokio::test]
    async fn test_struct_subfield_cast() {
        // Input struct has {x: Int32, y: Int32}, table expects {x: Int64, y: Int64}.
        let inner_fields = vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y", DataType::Int32, false),
        ];
        let struct_array = StructArray::from(vec![
            (
                Arc::new(inner_fields[0].clone()),
                Arc::new(Int32Array::from(vec![1, 2])) as _,
            ),
            (
                Arc::new(inner_fields[1].clone()),
                Arc::new(Int32Array::from(vec![3, 4])) as _,
            ),
        ]);
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                DataType::Struct(inner_fields.into()),
                false,
            )])),
            vec![Arc::new(struct_array)],
        )
        .unwrap();

        let table_inner = vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ];
        let table_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(table_inner.into()),
            false,
        )]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        let struct_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(struct_col.column(0).data_type(), &DataType::Int64);
        assert_eq!(struct_col.column(1).data_type(), &DataType::Int64);

        let x: &Int64Array = struct_col.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(x.values(), &[1, 2]);
        let y: &Int64Array = struct_col.column(1).as_any().downcast_ref().unwrap();
        assert_eq!(y.values(), &[3, 4]);
    }

    #[tokio::test]
    async fn test_struct_subschema() {
        // Input struct has {x, y, z}, table only expects {x, z}.
        let inner_fields = vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y", DataType::Int32, false),
            Field::new("z", DataType::Int32, false),
        ];
        let struct_array = StructArray::from(vec![
            (
                Arc::new(inner_fields[0].clone()),
                Arc::new(Int32Array::from(vec![1, 2])) as _,
            ),
            (
                Arc::new(inner_fields[1].clone()),
                Arc::new(Int32Array::from(vec![10, 20])) as _,
            ),
            (
                Arc::new(inner_fields[2].clone()),
                Arc::new(Int32Array::from(vec![100, 200])) as _,
            ),
        ]);
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                DataType::Struct(inner_fields.into()),
                false,
            )])),
            vec![Arc::new(struct_array)],
        )
        .unwrap();

        let table_inner = vec![
            Field::new("x", DataType::Int32, false),
            Field::new("z", DataType::Int32, false),
        ];
        let table_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(table_inner.into()),
            false,
        )]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        let struct_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(struct_col.num_columns(), 2);

        let x: &Int32Array = struct_col
            .column_by_name("x")
            .unwrap()
            .as_any()
            .downcast_ref()
            .unwrap();
        assert_eq!(x.values(), &[1, 2]);
        let z: &Int32Array = struct_col
            .column_by_name("z")
            .unwrap()
            .as_any()
            .downcast_ref()
            .unwrap();
        assert_eq!(z.values(), &[100, 200]);
    }

    #[tokio::test]
    async fn test_incompatible_cast_errors() {
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Binary, false)])),
            vec![Arc::new(arrow_array::BinaryArray::from_vec(vec![b"hi"]))],
        )
        .unwrap();

        let table_schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);

        let plan = plan_from_batch(input_batch).await;
        let result = cast_to_table_schema(plan, &table_schema);
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("cannot cast field 'a'"),
            "unexpected error: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_mixed_cast_and_passthrough() {
        // "a" needs cast (Int32→Int64), "b" passes through unchanged.
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![7, 8])),
                Arc::new(StringArray::from(vec!["hello", "world"])),
            ],
        )
        .unwrap();

        let table_schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, false),
        ]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        assert_eq!(result.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(result.schema().field(1).data_type(), &DataType::Utf8);

        let a: &Int64Array = result.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(a.values(), &[7, 8]);
        let b: &StringArray = result.column(1).as_any().downcast_ref().unwrap();
        assert_eq!(b.value(0), "hello");
        assert_eq!(b.value(1), "world");
    }

    #[tokio::test]
    async fn test_narrowing_numeric_cast_success() {
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::UInt64, false)])),
            vec![Arc::new(UInt64Array::from(vec![1u64, 2, 3]))],
        )
        .unwrap();

        let table_schema = Schema::new(vec![Field::new("a", DataType::UInt32, false)]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        assert_eq!(result.schema().field(0).data_type(), &DataType::UInt32);
        let a: &UInt32Array = result.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(a.values(), &[1u32, 2, 3]);
    }

    #[tokio::test]
    async fn test_narrowing_numeric_cast_overflow_errors() {
        let overflow_val = u32::MAX as u64 + 1;
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::UInt64, false)])),
            vec![Arc::new(UInt64Array::from(vec![overflow_val]))],
        )
        .unwrap();

        let table_schema = Schema::new(vec![Field::new("a", DataType::UInt32, false)]);

        let plan = plan_from_batch(input_batch).await;
        // Planning succeeds — the overflow is only detected at execution time.
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();

        let ctx = SessionContext::new();
        let stream = casted.execute(0, ctx.task_ctx()).unwrap();
        let result: Result<Vec<RecordBatch>, _> = stream.try_collect().await;
        assert!(result.is_err(), "expected overflow error at execution time");
    }

    #[tokio::test]
    async fn test_list_struct_field_reorder() {
        // list<struct<a: Int32, b: Int32>> → list<struct<b: Int64, a: Int64>>
        // Tests both reordering (a,b → b,a) and element-type widening (Int32 → Int64).
        let inner_fields: Fields = vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]
        .into();
        let struct_array = StructArray::from(vec![
            (
                Arc::new(inner_fields[0].as_ref().clone()),
                Arc::new(Int32Array::from(vec![1, 3])) as _,
            ),
            (
                Arc::new(inner_fields[1].as_ref().clone()),
                Arc::new(Int32Array::from(vec![2, 4])) as _,
            ),
        ]);
        // Offsets: one list element containing two struct rows (0..2).
        let offsets = OffsetBuffer::from_lengths(vec![2]);
        let list_array = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Struct(inner_fields), true)),
            offsets,
            Arc::new(struct_array),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s_list",
                list_array.data_type().clone(),
                false,
            )])),
            vec![Arc::new(list_array)],
        )
        .unwrap();

        let table_inner: Fields = vec![
            Field::new("b", DataType::Int64, true),
            Field::new("a", DataType::Int64, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "s_list",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(table_inner),
                true,
            ))),
            false,
        )]);

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        let list_col = result
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let struct_col = list_col
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(struct_col.num_columns(), 2);

        let b: &Int64Array = struct_col
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref()
            .unwrap();
        assert_eq!(b.values(), &[2, 4]);
        let a: &Int64Array = struct_col
            .column_by_name("a")
            .unwrap()
            .as_any()
            .downcast_ref()
            .unwrap();
        assert_eq!(a.values(), &[1, 3]);
    }

    #[tokio::test]
    async fn test_list_struct_missing_nullable_field() {
        let input_fields: Fields = vec![
            Field::new("role", DataType::Utf8, true),
            Field::new("content", DataType::Utf8, true),
        ]
        .into();
        let values = StructArray::from(vec![
            (
                input_fields[0].clone(),
                Arc::new(StringArray::from(vec!["user"])) as _,
            ),
            (
                input_fields[1].clone(),
                Arc::new(StringArray::from(vec!["hi"])) as _,
            ),
        ]);
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "messages",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let target_fields: Fields = vec![
            Field::new("role", DataType::Utf8, true),
            Field::new("content", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "messages",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        let result = collect(
            cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).unwrap(),
        )
        .await;
        let messages = result.column(0).as_list::<i32>();
        let messages = messages.values().as_struct();
        assert_eq!(
            messages
                .column_by_name("role")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            "user"
        );
        assert_eq!(
            messages
                .column_by_name("content")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            "hi"
        );
        assert_eq!(messages.column_by_name("name").unwrap().null_count(), 1);
    }

    #[tokio::test]
    async fn omitted_nullable_field_with_non_nullable_sibling() {
        let input_fields: Fields = vec![Field::new("role", DataType::Utf8, true)].into();
        let values = StructArray::from(vec![(
            input_fields[0].clone(),
            Arc::new(StringArray::from(vec!["user"])) as _,
        )]);
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "messages",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();
        let target_fields: Fields = vec![
            Field::new("role", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "messages",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        let result = collect(
            cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).unwrap(),
        )
        .await;
        let messages = result.column(0).as_list::<i32>().values().as_struct();
        assert_eq!(
            messages
                .column_by_name("role")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            "user"
        );
        assert_eq!(messages.column_by_name("name").unwrap().null_count(), 1);
    }

    #[tokio::test]
    async fn omitted_field_before_sliced_vector_regression() {
        let vector = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::new(vec![2_i32, 4, 6].into()),
            Arc::new(Int32Array::from(vec![900, 901, 10, 20, 30, 40])),
            None,
        )
        .unwrap();
        let input_fields: Fields =
            vec![Field::new("vector", vector.data_type().clone(), true)].into();
        let values =
            StructArray::try_new(input_fields.clone(), vec![Arc::new(vector)], None).unwrap();
        let items = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([2]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                items.data_type().clone(),
                true,
            )])),
            vec![Arc::new(items)],
        )
        .unwrap();

        let target_fields: Fields = vec![
            Field::new("name", DataType::Utf8, true),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int32, true)), 2),
                true,
            ),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        let result = collect(
            cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).unwrap(),
        )
        .await;
        let vectors = result
            .column(0)
            .as_list::<i32>()
            .values()
            .as_struct()
            .column_by_name("vector")
            .unwrap()
            .as_fixed_size_list()
            .values()
            .as_primitive::<arrow_array::types::Int32Type>();
        assert_eq!(vectors.values().as_ref(), &[10, 20, 30, 40]);
    }

    #[tokio::test]
    async fn test_list_struct_json_child_with_omitted_nullable_sibling() {
        let input_fields: Fields = vec![Field::new("doc", DataType::Utf8, true)].into();
        let values = StructArray::from(vec![(
            input_fields[0].clone(),
            Arc::new(StringArray::from(vec![r#"{"a":1}"#])) as _,
        )]);
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let doc_meta = std::collections::HashMap::from([(
            "ARROW:extension:name".to_string(),
            "lance.json".to_string(),
        )]);
        let target_fields: Fields = vec![
            Field::new("doc", DataType::LargeBinary, true).with_metadata(doc_meta),
            Field::new("name", DataType::Utf8, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        let plan = cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).unwrap();
        let out_field = plan.schema().field(0).clone();
        let DataType::List(out_item) = out_field.data_type() else {
            panic!("expected List output");
        };
        let DataType::Struct(out_fields) = out_item.data_type() else {
            panic!("expected Struct item");
        };
        let out_doc = out_fields.find("doc").unwrap().1;
        assert_eq!(out_doc.data_type(), &DataType::Utf8);
        assert_eq!(
            out_doc
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str),
            Some("arrow.json")
        );

        let result = collect(plan).await;
        let items = result.column(0).as_list::<i32>().values().as_struct();
        assert_eq!(
            items
                .column_by_name("doc")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            r#"{"a":1}"#
        );
        assert_eq!(items.column_by_name("name").unwrap().null_count(), 1);
    }

    #[tokio::test]
    async fn test_list_struct_required_json_child_with_omitted_nullable_sibling() {
        let arrow_json_meta =
            HashMap::from([("ARROW:extension:name".to_string(), "arrow.json".to_string())]);
        let input_fields: Fields =
            vec![Field::new("doc", DataType::Utf8, true).with_metadata(arrow_json_meta)].into();
        let values = StructArray::from(vec![(
            input_fields[0].clone(),
            Arc::new(StringArray::from(vec![r#"{"a":1}"#])) as _,
        )]);
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let lance_json_meta =
            HashMap::from([("ARROW:extension:name".to_string(), "lance.json".to_string())]);
        let target_fields: Fields = vec![
            Field::new("doc", DataType::LargeBinary, false).with_metadata(lance_json_meta),
            Field::new("name", DataType::Utf8, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        let plan = cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).unwrap();
        let out_field = plan.schema().field(0).clone();
        assert_eq!(out_field.is_nullable(), table_schema.field(0).is_nullable());
        let DataType::List(out_item) = out_field.data_type() else {
            panic!("expected List output");
        };
        let DataType::List(table_item) = table_schema.field(0).data_type() else {
            panic!("expected List table field");
        };
        assert_eq!(out_item.is_nullable(), table_item.is_nullable());
        let DataType::Struct(out_fields) = out_item.data_type() else {
            panic!("expected Struct item");
        };
        let out_doc = out_fields.find("doc").unwrap().1;
        assert_eq!(out_doc.data_type(), &DataType::Utf8);
        assert!(!out_doc.is_nullable());
        assert_eq!(
            out_doc
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str),
            Some("arrow.json")
        );
        let out_name = out_fields.find("name").unwrap().1;
        assert_eq!(out_name.data_type(), &DataType::Utf8);
        assert!(out_name.is_nullable());

        let result = collect(plan).await;
        let items = result.column(0).as_list::<i32>().values().as_struct();
        assert_eq!(
            items
                .column_by_name("doc")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            r#"{"a":1}"#
        );
        assert_eq!(items.column_by_name("name").unwrap().null_count(), 1);
    }

    #[tokio::test]
    async fn test_list_struct_null_required_json_child_errors() {
        let arrow_json_meta =
            HashMap::from([("ARROW:extension:name".to_string(), "arrow.json".to_string())]);
        let input_fields: Fields =
            vec![Field::new("doc", DataType::Utf8, true).with_metadata(arrow_json_meta)].into();
        let values = StructArray::from(vec![(
            input_fields[0].clone(),
            Arc::new(StringArray::from(vec![Option::<&str>::None])) as _,
        )]);
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let lance_json_meta =
            HashMap::from([("ARROW:extension:name".to_string(), "lance.json".to_string())]);
        let target_fields: Fields = vec![
            Field::new("doc", DataType::LargeBinary, false).with_metadata(lance_json_meta),
            Field::new("name", DataType::Utf8, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        let plan = cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).unwrap();
        let ctx = SessionContext::new();
        let stream = plan.execute(0, ctx.task_ctx()).unwrap();
        let result: Result<Vec<RecordBatch>, _> = stream.try_collect().await;
        assert!(
            result.is_err(),
            "expected a null in a non-nullable JSON child to fail"
        );
    }

    #[tokio::test]
    async fn test_list_struct_missing_non_nullable_field_errors() {
        let input_fields: Fields = vec![Field::new("role", DataType::Utf8, true)].into();
        let values = StructArray::from(vec![(
            input_fields[0].clone(),
            Arc::new(StringArray::from(vec!["user"])) as _,
        )]);
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "messages",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let target_fields: Fields = vec![
            Field::new("role", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, false),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "messages",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        assert!(cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).is_err());
    }

    #[tokio::test]
    async fn test_list_struct_incompatible_nested_type_errors() {
        let input_fields: Fields = vec![Field::new(
            "role",
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        )]
        .into();
        let inner_list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Utf8, true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(StringArray::from(vec!["user"])),
            None,
        )
        .unwrap();
        let values = StructArray::from(vec![(input_fields[0].clone(), Arc::new(inner_list) as _)]);
        let list = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Struct(input_fields), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "messages",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let target_fields: Fields = vec![
            Field::new("role", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "messages",
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(target_fields),
                true,
            ))),
            true,
        )]);

        assert!(cast_to_table_schema(plan_from_batch(input_batch).await, &table_schema).is_err());
    }

    fn list_of_struct_a(a: Int64Array, a_nullable: bool) -> ListArray {
        let inner: Fields = vec![Field::new("a", DataType::Int64, a_nullable)].into();
        let len = a.len();
        let values = StructArray::try_new(inner.clone(), vec![Arc::new(a) as _], None).unwrap();
        ListArray::try_new(
            Arc::new(Field::new("item", DataType::Struct(inner), true)),
            OffsetBuffer::from_lengths(vec![len]),
            Arc::new(values),
            None,
        )
        .unwrap()
    }

    fn non_nullable_list_struct_schema() -> Schema {
        let inner: Fields = vec![Field::new("a", DataType::Int64, false)].into();
        Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new("item", DataType::Struct(inner), true))),
            true,
        )])
    }

    #[tokio::test]
    async fn test_list_struct_nullable_child_into_non_nullable() {
        // Input inferred with a nullable child (as from Python dicts) but holding no nulls.
        let list = list_of_struct_a(Int64Array::from(vec![1, 2]), true);
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();
        let table_schema = non_nullable_list_struct_schema();

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;

        assert_eq!(result.schema().field(0), table_schema.field(0));
        let values = result
            .column(0)
            .as_list::<i32>()
            .values()
            .as_struct()
            .clone();
        let a: &Int64Array = values.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(a.values(), &[1, 2]);
    }

    #[tokio::test]
    async fn test_list_struct_null_into_non_nullable_child_errors() {
        let list = list_of_struct_a(Int64Array::from(vec![Some(1), None]), true);
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let casted = cast_to_table_schema(plan, &non_nullable_list_struct_schema()).unwrap();
        let ctx = SessionContext::new();
        let stream = casted.execute(0, ctx.task_ctx()).unwrap();
        let result: Result<Vec<RecordBatch>, _> = stream.try_collect().await;
        assert!(
            result.is_err(),
            "expected a null in a non-nullable child to fail"
        );
    }

    #[tokio::test]
    async fn test_list_view_struct_nullable_child_into_non_nullable() {
        use arrow_array::{LargeListViewArray, ListViewArray};
        use arrow_buffer::ScalarBuffer;

        for large in [false, true] {
            let target_inner: Fields = vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Utf8, true),
            ]
            .into();
            let target_item = Arc::new(Field::new("item", DataType::Struct(target_inner), true));
            let target_type = if large {
                DataType::LargeListView(target_item)
            } else {
                DataType::ListView(target_item)
            };
            let table_schema = Schema::new(vec![Field::new("items", target_type, true)]);

            let make_batch = |a: Int64Array| {
                let input_inner: Fields = vec![Field::new("a", DataType::Int64, true)].into();
                let len = a.len();
                let values =
                    StructArray::try_new(input_inner.clone(), vec![Arc::new(a) as _], None)
                        .unwrap();
                let input_item = Arc::new(Field::new("item", DataType::Struct(input_inner), true));
                let array: ArrayRef = if large {
                    Arc::new(
                        LargeListViewArray::try_new(
                            input_item,
                            ScalarBuffer::from(vec![0i64]),
                            ScalarBuffer::from(vec![len as i64]),
                            Arc::new(values),
                            None,
                        )
                        .unwrap(),
                    )
                } else {
                    Arc::new(
                        ListViewArray::try_new(
                            input_item,
                            ScalarBuffer::from(vec![0i32]),
                            ScalarBuffer::from(vec![len as i32]),
                            Arc::new(values),
                            None,
                        )
                        .unwrap(),
                    )
                };
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new(
                        "items",
                        array.data_type().clone(),
                        true,
                    )])),
                    vec![array],
                )
                .unwrap()
            };

            // Non-null values in a nullable child succeed and restore target nullability.
            let plan = plan_from_batch(make_batch(Int64Array::from(vec![1, 2]))).await;
            let casted = cast_to_table_schema(plan, &table_schema).unwrap();
            let result = collect(casted).await;
            assert_eq!(result.schema().field(0), table_schema.field(0));

            let struct_values = if large {
                result
                    .column(0)
                    .as_any()
                    .downcast_ref::<LargeListViewArray>()
                    .unwrap()
                    .values()
                    .as_struct()
            } else {
                result
                    .column(0)
                    .as_any()
                    .downcast_ref::<ListViewArray>()
                    .unwrap()
                    .values()
                    .as_struct()
            };
            let a: &Int64Array = struct_values.column(0).as_any().downcast_ref().unwrap();
            assert_eq!(a.values(), &[1, 2]);
            assert_eq!(struct_values.column(1).null_count(), 2);

            // Actual null in a non-nullable child still fails at execution time.
            let plan = plan_from_batch(make_batch(Int64Array::from(vec![Some(1), None]))).await;
            let casted = cast_to_table_schema(plan, &table_schema).unwrap();
            let ctx = SessionContext::new();
            let stream = casted.execute(0, ctx.task_ctx()).unwrap();
            let err: Result<Vec<RecordBatch>, _> = stream.try_collect().await;
            assert!(
                err.is_err(),
                "expected a null in a non-nullable ListView/LargeListView child to fail (large={large})"
            );
        }
    }

    #[tokio::test]
    async fn test_list_view_sliced_nested_vector() {
        use arrow_array::{Int32Array, LargeListViewArray, ListViewArray};
        use arrow_buffer::ScalarBuffer;

        for large in [false, true] {
            let vectors = ListArray::new(
                Arc::new(Field::new_list_field(DataType::Int32, true)),
                OffsetBuffer::new(vec![2_i32, 4, 6].into()),
                Arc::new(Int32Array::from(vec![900, 901, 10, 20, 30, 40])),
                None,
            );
            let fields: Fields = vec![
                Field::new("a", DataType::Int64, true),
                Field::new("vector", vectors.data_type().clone(), true),
            ]
            .into();
            let values = StructArray::new(
                fields.clone(),
                vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(vectors)],
                None,
            );
            let input_item = Arc::new(Field::new_list_field(DataType::Struct(fields), true));
            let view: ArrayRef = if large {
                Arc::new(LargeListViewArray::new(
                    input_item,
                    ScalarBuffer::from(vec![0i64]),
                    ScalarBuffer::from(vec![2i64]),
                    Arc::new(values),
                    None,
                ))
            } else {
                Arc::new(ListViewArray::new(
                    input_item,
                    ScalarBuffer::from(vec![0i32]),
                    ScalarBuffer::from(vec![2i32]),
                    Arc::new(values),
                    None,
                ))
            };
            let batch = RecordBatch::try_from_iter(vec![("items", view)]).unwrap();

            let target_fields: Fields = vec![
                Field::new("a", DataType::Int64, false),
                Field::new(
                    "vector",
                    DataType::FixedSizeList(
                        Arc::new(Field::new_list_field(DataType::Int32, true)),
                        2,
                    ),
                    true,
                ),
            ]
            .into();
            let target_item =
                Arc::new(Field::new_list_field(DataType::Struct(target_fields), true));
            let target_type = if large {
                DataType::LargeListView(target_item)
            } else {
                DataType::ListView(target_item)
            };
            let schema = Schema::new(vec![Field::new("items", target_type, true)]);

            let result =
                collect(cast_to_table_schema(plan_from_batch(batch).await, &schema).unwrap()).await;
            assert_eq!(result.schema().field(0), schema.field(0));

            let struct_values = if large {
                result.column(0).as_list_view::<i64>().values().as_struct()
            } else {
                result.column(0).as_list_view::<i32>().values().as_struct()
            };
            let vector_values = struct_values
                .column(1)
                .as_fixed_size_list()
                .values()
                .as_primitive::<arrow_array::types::Int32Type>();
            assert_eq!(
                vector_values.values().as_ref(),
                &[10, 20, 30, 40],
                "large={large}"
            );
        }
    }

    #[tokio::test]
    async fn test_dictionary_struct_nullable_child_into_non_nullable() {
        use arrow_array::types::Int32Type;
        use arrow_array::{DictionaryArray, Int32Array};

        let target_inner: Fields = vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "items",
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Struct(target_inner)),
            ),
            true,
        )]);

        let make_batch = |a: Int64Array| {
            let input_inner: Fields = vec![Field::new("a", DataType::Int64, true)].into();
            let keys = Int32Array::from((0..a.len() as i32).collect::<Vec<_>>());
            let values =
                StructArray::try_new(input_inner.clone(), vec![Arc::new(a) as _], None).unwrap();
            let dict = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap();
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "items",
                    dict.data_type().clone(),
                    true,
                )])),
                vec![Arc::new(dict)],
            )
            .unwrap()
        };

        // Non-null values in a nullable child succeed and restore target nullability.
        let plan = plan_from_batch(make_batch(Int64Array::from(vec![10, 20]))).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let result = collect(casted).await;
        assert_eq!(result.schema().field(0), table_schema.field(0));
        let dict = result
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        let struct_values = dict.values().as_struct();
        let a: &Int64Array = struct_values.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(a.values(), &[10, 20]);
        assert_eq!(struct_values.column(1).null_count(), 2);

        // Actual null in a non-nullable child still fails at execution time.
        let plan = plan_from_batch(make_batch(Int64Array::from(vec![Some(10), None]))).await;
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();
        let ctx = SessionContext::new();
        let stream = casted.execute(0, ctx.task_ctx()).unwrap();
        let err: Result<Vec<RecordBatch>, _> = stream.try_collect().await;
        assert!(
            err.is_err(),
            "expected a null in a non-nullable Dictionary<Struct> child to fail"
        );
    }

    /// `arrow.json` input (PyArrow `pa.json_()`, Utf8/LargeUtf8 + extension metadata) against a
    /// `lance.json` table field (LargeBinary + extension metadata) must be passed through
    /// without a cast so that lance-core can perform its own arrow.json → JSONB conversion.
    ///
    /// Before the fix, `cast_to_table_schema` attempted a `Utf8 → LargeBinary` DataFusion
    /// cast that preserved the wrong extension metadata, causing lance-core to reject the
    /// batch with a "json vs large_binary" schema-mismatch error.
    #[rstest::rstest]
    #[case::utf8(DataType::Utf8)]
    #[case::large_utf8(DataType::LargeUtf8)]
    #[tokio::test]
    async fn test_arrow_json_passthrough_to_lance_json(#[case] input_type: DataType) {
        use lance_arrow::ARROW_EXT_NAME_KEY;
        use lance_arrow::json::{ARROW_JSON_EXT_NAME, json_field};

        // Build a table schema with a lance.json field (LargeBinary + lance.json metadata).
        let lance_field = json_field("data", true);
        let table_schema = Schema::new(vec![lance_field]);

        // Build an input batch with an arrow.json field (Utf8/LargeUtf8 + arrow.json metadata).
        let arrow_meta = std::collections::HashMap::from([(
            ARROW_EXT_NAME_KEY.to_string(),
            ARROW_JSON_EXT_NAME.to_string(),
        )]);
        let arrow_field = Field::new("data", input_type.clone(), true).with_metadata(arrow_meta);
        let input_schema = Arc::new(Schema::new(vec![arrow_field]));

        let values = vec![Some(r#"{"x": 1}"#), None, Some(r#"{"y": 2}"#)];
        let input_array: Arc<dyn arrow_array::Array> = match input_type {
            DataType::Utf8 => Arc::new(StringArray::from(values)),
            DataType::LargeUtf8 => Arc::new(arrow_array::LargeStringArray::from(values)),
            other => panic!("unsupported arrow.json backing type for this test: {other:?}"),
        };
        let input_batch = RecordBatch::try_new(input_schema, vec![input_array]).unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        // The projected schema's "data" field must carry arrow.json metadata
        // (the input field), not be silently dropped or miscast.
        let out_field = projected.schema().field_with_name("data").unwrap().clone();
        assert_eq!(out_field.data_type(), &input_type);
        assert_eq!(
            out_field
                .metadata()
                .get(ARROW_EXT_NAME_KEY)
                .map(|s| s.as_str()),
            Some(ARROW_JSON_EXT_NAME),
            "output field must still carry arrow.json metadata so lance-core can handle it"
        );

        // The data must flow through correctly (3 rows, no panic).
        let result = collect(projected).await;
        assert_eq!(result.num_rows(), 3);
        let (v0, v2) = match input_type {
            DataType::Utf8 => {
                let col: &StringArray = result.column(0).as_any().downcast_ref().unwrap();
                (col.value(0).to_string(), col.value(2).to_string())
            }
            DataType::LargeUtf8 => {
                let col: &arrow_array::LargeStringArray =
                    result.column(0).as_any().downcast_ref().unwrap();
                (col.value(0).to_string(), col.value(2).to_string())
            }
            _ => unreachable!(),
        };
        assert_eq!(v0, r#"{"x": 1}"#);
        assert!(result.column(0).is_null(1));
        assert_eq!(v2, r#"{"y": 2}"#);
    }

    /// Plain JSON text (what pyarrow infers for a column of `str`, and what a caller writing
    /// JSON by hand supplies) has to be labelled arrow.json so lance-core encodes it as JSONB.
    /// Casting it to the table field's LargeBinary storage type would store the raw text.
    #[rstest::rstest]
    #[case::utf8(DataType::Utf8, DataType::Utf8)]
    #[case::large_utf8(DataType::LargeUtf8, DataType::LargeUtf8)]
    #[case::utf8_view(DataType::Utf8View, DataType::Utf8)]
    #[tokio::test]
    async fn test_unlabelled_string_into_lance_json_gets_arrow_json_label(
        #[case] input_type: DataType,
        #[case] expected_type: DataType,
    ) {
        use lance_arrow::json::{is_arrow_json_field, json_field};

        let table_schema = Schema::new(vec![json_field("data", true)]);

        let input_schema = Arc::new(Schema::new(vec![Field::new("data", input_type, true)]));
        let values = vec![Some(r#"{"x": 1}"#), None];
        let input_array = arrow_cast::cast(
            &StringArray::from(values) as &dyn arrow_array::Array,
            input_schema.field(0).data_type(),
        )
        .unwrap();
        let input_batch = RecordBatch::try_new(input_schema, vec![input_array]).unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("data").unwrap().clone();
        assert_eq!(out_field.data_type(), &expected_type);
        assert!(
            is_arrow_json_field(&out_field),
            "output field must be labelled arrow.json, got {:?}",
            out_field.metadata()
        );

        let result = collect(projected).await;
        assert_eq!(result.num_rows(), 2);
        assert_eq!(result.column(0).null_count(), 1);
    }

    /// A json leaf inside a list is relabelled too. The outer field is a list, so without
    /// recursing into it the generic container cast would turn the text into LargeBinary
    /// labelled lance.json - an append that succeeds but stores unreadable JSON.
    #[rstest::rstest]
    #[case::unlabelled(DataType::Utf8, false)]
    #[case::already_labelled(DataType::Utf8, true)]
    #[tokio::test]
    async fn test_unlabelled_list_item_into_lance_json_gets_arrow_json_label(
        #[case] item_type: DataType,
        #[case] input_labelled: bool,
    ) {
        use lance_arrow::json::{is_arrow_json_field, json_field};

        use super::arrow_json_field;

        let table_schema = Schema::new(vec![Field::new(
            "docs",
            DataType::List(Arc::new(json_field("item", true))),
            true,
        )]);

        let input_item = if input_labelled {
            Arc::new(arrow_json_field(&json_field("item", true), &item_type))
        } else {
            Arc::new(Field::new("item", item_type, true))
        };
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "docs",
            DataType::List(input_item.clone()),
            true,
        )]));
        let values = StringArray::from(vec![Some(r#"{"k": 1}"#), Some(r#"{"k": 2}"#)]);
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(ListArray::new(
                input_item,
                OffsetBuffer::new(vec![0, 1, 2].into()),
                Arc::new(values),
                None,
            ))],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("docs").unwrap().clone();
        let DataType::List(out_item) = out_field.data_type() else {
            panic!("expected a list, got {}", out_field.data_type());
        };
        assert!(
            is_arrow_json_field(out_item),
            "the list item must be labelled arrow.json, got {out_item:?}"
        );

        let result = collect(projected).await;
        assert_eq!(result.num_rows(), 2);
    }

    #[tokio::test]
    async fn test_sliced_list_cast_preserves_json_values_and_metadata() {
        use lance_arrow::json::{is_arrow_json_field, json_field};

        let input = RecordBatch::try_from_iter([(
            "docs",
            Arc::new(
                ListArray::new(
                    Arc::new(Field::new_list_field(DataType::Utf8, true)),
                    OffsetBuffer::new(vec![0, 1, 2].into()),
                    Arc::new(StringArray::from(vec![r#"{"k": 1}"#, r#"{"k": 2}"#])),
                    None,
                )
                .slice(1, 1),
            ) as ArrayRef,
        )])
        .unwrap();
        let schema = Schema::new(vec![Field::new_fixed_size_list(
            "docs",
            json_field("item", true),
            1,
            true,
        )]);
        let projected = cast_to_table_schema(plan_from_batch(input).await, &schema).unwrap();
        let result = collect(projected).await;
        let schema = result.schema();
        let DataType::FixedSizeList(item, 1) = schema.field(0).data_type() else {
            panic!("expected FixedSizeList of JSON");
        };
        assert!(is_arrow_json_field(item));
        let docs = result.column(0).as_fixed_size_list();
        assert_eq!(docs.values().as_string::<i32>().value(0), r#"{"k": 2}"#);
    }

    #[rstest::rstest]
    #[case::struct_field("struct", "field 'b' requires JSON text")]
    #[case::large_list("large_list", "field 'b' requires JSON text")]
    #[case::fixed_size_list("fixed_size_list", "field 'b' requires JSON text")]
    #[case::list_view("list_view", "field 'b' requires JSON text")]
    #[case::large_list_view("large_list_view", "field 'b' requires JSON text")]
    #[case::map("map", "field 'b' requires JSON text")]
    #[case::ambiguous_names("ambiguous", "cannot match JSON struct fields by name")]
    fn test_nested_json_projection_rejects_unmarked_bytes(
        #[case] container: &str,
        #[case] diagnostic: &str,
    ) {
        use datafusion_physical_plan::empty::EmptyExec;
        use lance_arrow::json::json_field;

        let wrap = |children: Vec<Field>, is_input: bool| {
            let structure = DataType::Struct(children.into());
            let item = Arc::new(Field::new_list_field(structure.clone(), true));
            let data_type = match container {
                "struct" => structure,
                "large_list" => DataType::LargeList(item),
                "fixed_size_list" => DataType::FixedSizeList(item, 1),
                "list_view" if is_input => DataType::ListView(item),
                "large_list_view" if is_input => DataType::LargeListView(item),
                "list_view" | "large_list_view" | "ambiguous" => DataType::List(item),
                "map" => DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("key", DataType::Utf8, false),
                                Field::new("value", structure, true),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                _ => unreachable!(),
            };
            Schema::new(vec![Field::new("docs", data_type, true)])
        };
        let input_fields = if container == "ambiguous" {
            // A positional match would validate the marked first field as b.
            // DataFusion's name-based cast would use the unmarked field instead.
            vec![
                json_field("extra", true),
                Field::new("b", DataType::LargeBinary, true),
            ]
        } else {
            vec![
                Field::new("a", DataType::Utf8, true),
                Field::new("b", DataType::LargeBinary, true),
            ]
        };
        let target_fields = if container == "ambiguous" {
            vec![
                json_field("b", true),
                Field::new("a", DataType::LargeBinary, true),
            ]
        } else {
            vec![json_field("a", true), json_field("b", true)]
        };
        let input = wrap(input_fields, true);
        let target = wrap(target_fields, false);
        let error = cast_to_table_schema(Arc::new(EmptyExec::new(Arc::new(input))), &target)
            .expect_err("a cast must not mark raw bytes as JSONB");
        assert!(
            matches!(&error, crate::Error::InvalidInput { message } if message.contains(diagnostic)),
            "{error}"
        );
    }

    /// The same, for a json column nested inside a struct: the struct is rebuilt from its
    /// children, so the label has to travel on the child field.
    #[tokio::test]
    async fn test_unlabelled_struct_child_into_lance_json_gets_arrow_json_label() {
        use lance_arrow::json::{is_arrow_json_field, json_field};

        let table_schema = Schema::new(vec![Field::new(
            "info",
            DataType::Struct(
                vec![
                    Field::new("id", DataType::Int64, true),
                    json_field("value", true),
                ]
                .into(),
            ),
            true,
        )]);

        let input_children: Fields = vec![
            Field::new("id", DataType::Int64, true),
            Field::new("value", DataType::Utf8, true),
        ]
        .into();
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "info",
            DataType::Struct(input_children.clone()),
            true,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(StructArray::new(
                input_children,
                vec![
                    Arc::new(Int64Array::from(vec![1, 2])),
                    Arc::new(StringArray::from(vec![Some(r#"{"a": 1}"#), None])),
                ],
                None,
            ))],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("info").unwrap().clone();
        let DataType::Struct(out_children) = out_field.data_type() else {
            panic!("expected a struct, got {}", out_field.data_type());
        };
        let value = out_children.iter().find(|f| f.name() == "value").unwrap();
        assert!(
            is_arrow_json_field(value),
            "nested field must be labelled arrow.json, got {:?}",
            value.metadata()
        );

        let result = collect(projected).await;
        let info: &StructArray = result.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(info.column_by_name("value").unwrap().null_count(), 1);
    }

    /// An all-null column comes through as `DataType::Null` (pyarrow infers that for a batch
    /// of dicts whose values are all `None`). The lance.json extension metadata lives on the
    /// field alone, so it has to be carried into the output schema or lance-core rejects the
    /// batch with a "json vs large_binary" schema mismatch.
    #[tokio::test]
    async fn test_null_column_into_lance_json_keeps_extension_metadata() {
        use lance_arrow::ARROW_EXT_NAME_KEY;
        use lance_arrow::json::{JSON_EXT_NAME, json_field};

        let table_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            json_field("data", true),
        ]);

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("data", DataType::Null, true),
        ]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2])),
                arrow_array::new_null_array(&DataType::Null, 3),
            ],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("data").unwrap().clone();
        assert_eq!(out_field.data_type(), &DataType::LargeBinary);
        assert_eq!(
            out_field
                .metadata()
                .get(ARROW_EXT_NAME_KEY)
                .map(|s| s.as_str()),
            Some(JSON_EXT_NAME),
            "output field must still identify itself as lance.json"
        );

        let result = collect(projected).await;
        assert_eq!(result.num_rows(), 3);
        assert_eq!(result.column_by_name("data").unwrap().null_count(), 3);
    }

    /// The same, for a lance.json column nested inside a struct: the struct is rebuilt from
    /// its children, so each child field must keep its own metadata, and a null struct must
    /// stay null even though it is rebuilt child by child.
    #[tokio::test]
    async fn test_null_struct_child_into_lance_json_keeps_extension_metadata() {
        use lance_arrow::ARROW_EXT_NAME_KEY;
        use lance_arrow::json::{JSON_EXT_NAME, json_field};

        let table_schema = Schema::new(vec![Field::new(
            "meta",
            DataType::Struct(
                vec![
                    Field::new("id", DataType::Int64, true),
                    json_field("doc", true),
                ]
                .into(),
            ),
            true,
        )]);

        let input_children: Fields = vec![
            Field::new("id", DataType::Int64, true),
            Field::new("doc", DataType::Null, true),
        ]
        .into();
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "meta",
            DataType::Struct(input_children.clone()),
            true,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(StructArray::new(
                input_children,
                vec![
                    Arc::new(Int64Array::from(vec![7, 8])),
                    arrow_array::new_null_array(&DataType::Null, 2),
                ],
                Some(arrow::buffer::NullBuffer::from(vec![false, true])),
            ))],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("meta").unwrap().clone();
        let DataType::Struct(out_children) = out_field.data_type() else {
            panic!("expected a struct, got {}", out_field.data_type());
        };
        let doc = out_children.iter().find(|f| f.name() == "doc").unwrap();
        assert_eq!(doc.data_type(), &DataType::LargeBinary);
        assert_eq!(
            doc.metadata().get(ARROW_EXT_NAME_KEY).map(|s| s.as_str()),
            Some(JSON_EXT_NAME)
        );

        let result = collect(projected).await;
        let meta: &StructArray = result.column(0).as_any().downcast_ref().unwrap();
        assert!(meta.is_null(0), "a null struct must stay null once rebuilt");
        assert!(meta.is_valid(1));
        assert_eq!(meta.column_by_name("doc").unwrap().null_count(), 2);
    }

    /// Any struct whose children need adjusting is rebuilt child by child, so the parent's
    /// nulls have to be restored afterwards - not only for the extension-column cases.
    #[tokio::test]
    async fn test_null_struct_stays_null_when_child_is_cast() {
        let input_children: Fields = vec![Field::new("x", DataType::Int32, true)].into();
        let table_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(vec![Field::new("x", DataType::Int64, true)].into()),
            true,
        )]);

        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(input_children.clone()),
            true,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(StructArray::new(
                input_children,
                vec![Arc::new(Int32Array::from(vec![5, 6]))],
                Some(arrow::buffer::NullBuffer::from(vec![false, true])),
            ))],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let result = collect(projected).await;
        let s: &StructArray = result.column(0).as_any().downcast_ref().unwrap();
        assert!(s.is_null(0));
        assert!(s.is_valid(1));
        let x: &Int64Array = s.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(x.value(1), 6);
    }

    /// PyArrow writes an empty list for the vector of a null struct, and an empty string
    /// for its text. Neither can be cast, but the null struct hides both.
    #[tokio::test]
    async fn test_null_struct_hides_children_that_cannot_be_cast() {
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        let vector = ListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths([2, 0, 0]),
            Arc::new(Float64Array::from(vec![1.0, 2.0])),
            None,
        );
        let input_children: Fields = vec![
            Field::new("vector", DataType::List(item), true),
            Field::new("count", DataType::Utf8, true),
        ]
        .into();
        let chunk = StructArray::new(
            input_children.clone(),
            vec![
                Arc::new(vector),
                Arc::new(StringArray::from(vec!["5", "", ""])),
            ],
            Some(vec![true, false, true].into()),
        );
        let outer_children: Fields =
            vec![Field::new("chunk", DataType::Struct(input_children), true)].into();
        let input_batch = RecordBatch::try_from_iter([(
            "doc",
            Arc::new(StructArray::new(
                outer_children,
                vec![Arc::new(chunk)],
                Some(vec![true, true, false].into()),
            )) as ArrayRef,
        )])
        .unwrap();

        let vector_type =
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2);
        let table_children: Fields = vec![
            Field::new("vector", vector_type, true),
            Field::new("count", DataType::Int64, true),
        ]
        .into();
        let table_schema = Schema::new(vec![Field::new(
            "doc",
            DataType::Struct(
                vec![Field::new("chunk", DataType::Struct(table_children), true)].into(),
            ),
            true,
        )]);

        let plan = plan_from_batch(input_batch).await;
        let result = collect(cast_to_table_schema(plan, &table_schema).unwrap()).await;
        assert_eq!(result.schema().fields(), table_schema.fields());

        let doc = result.column(0).as_struct();
        assert!(doc.is_valid(1) && doc.is_null(2));
        let chunk = doc.column(0).as_struct();
        assert!(chunk.is_valid(0) && chunk.is_null(1));
        let vector = chunk.column(0).as_fixed_size_list().value(0);
        assert_eq!(vector.as_ref(), &Float32Array::from(vec![1.0, 2.0]));
        let count = chunk.column(1).as_ref();
        assert_eq!(count, &Int64Array::from(vec![Some(5), None, None]));
    }

    /// Lance rejects a non-nullable child that carries nulls even where the parent masks
    /// them, so the null rows have to keep the placeholder children the input gave them.
    #[tokio::test]
    async fn test_null_struct_keeps_children_of_a_non_nullable_child() {
        let input_children: Fields = vec![Field::new("x", DataType::Int32, false)].into();
        let table_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(vec![Field::new("x", DataType::Int64, false)].into()),
            true,
        )]);

        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(input_children.clone()),
            true,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(StructArray::new(
                input_children,
                vec![Arc::new(Int32Array::from(vec![0, 6]))],
                Some(arrow::buffer::NullBuffer::from(vec![false, true])),
            ))],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let result = collect(projected).await;
        let s: &StructArray = result.column(0).as_any().downcast_ref().unwrap();
        assert!(s.is_null(0));
        assert!(s.is_valid(1));
        let x: &Int64Array = s.column(0).as_any().downcast_ref().unwrap();
        assert_eq!(x.null_count(), 0);
        assert_eq!(x.value(1), 6);
    }

    fn nullable_struct(
        name: &str,
        child: Field,
        values: ArrayRef,
        nulls: Option<Vec<bool>>,
    ) -> (Field, ArrayRef) {
        let children: Fields = vec![child].into();
        let array = StructArray::new(children.clone(), vec![values], nulls.map(Into::into));
        let field = Field::new(name, DataType::Struct(children), true);
        (field, Arc::new(array))
    }

    /// Polars, and PyArrow by default, mark every child as nullable and can leave a null in a child of
    /// a null struct, even if the table requires that child.
    #[tokio::test]
    async fn test_null_struct_hides_null_in_required_child() {
        let values = Arc::new(Int64Array::from(vec![Some(1), None, None]));
        let x = Field::new("x", DataType::Int64, true);
        let required = DataType::Struct(vec![x.clone().with_nullable(false)].into());

        // The struct itself is null in the rows without a value.
        let (field, array) = nullable_struct(
            "s",
            x.clone(),
            values.clone(),
            Some(vec![true, false, false]),
        );
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let table_schema = Schema::new(vec![Field::new("s", required.clone(), true)]);
        let plan = plan_from_batch(batch).await;
        let result = collect(cast_to_table_schema(plan, &table_schema).unwrap()).await;
        assert_eq!(result.schema().fields(), table_schema.fields());
        let s = result.column(0).as_struct();
        assert!(s.is_valid(0) && s.is_null(1) && s.is_null(2));
        assert_eq!(s.column(0).as_ref(), values.as_ref());

        // Only the outer struct is null, and the table requires both levels below it.
        let (inner, array) = nullable_struct("inner", x, values, None);
        let (field, array) = nullable_struct("outer", inner, array, Some(vec![true, false, false]));
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let table_schema = Schema::new(vec![Field::new(
            "outer",
            DataType::Struct(vec![Field::new("inner", required, false)].into()),
            true,
        )]);
        let plan = plan_from_batch(batch).await;
        let result = collect(cast_to_table_schema(plan, &table_schema).unwrap()).await;
        assert_eq!(result.schema().fields(), table_schema.fields());
        let outer = result.column(0).as_struct();
        assert!(outer.is_valid(0) && outer.is_null(1) && outer.is_null(2));

        // A required struct stays valid if its required child has a value.
        let x = Field::new("x", DataType::Int32, true);
        let values = Arc::new(Int32Array::from(vec![Some(1), Some(2), None]));
        let nulls = Some(vec![true, false, false]);
        let (inner, array) = nullable_struct("inner", x, values, nulls.clone());
        let (field, array) = nullable_struct("outer", inner.with_nullable(false), array, nulls);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let plan = plan_from_batch(batch).await;
        let result = collect(cast_to_table_schema(plan, &table_schema).unwrap()).await;
        let outer = result.column(0).as_struct();
        assert!(outer.is_valid(0) && outer.is_null(1) && outer.is_null(2));
        assert_eq!(outer.column(0).null_count(), 1);
    }

    #[tokio::test]
    async fn test_null_in_required_child_of_a_struct_is_an_error() {
        for nullable in [true, false] {
            let x = Field::new("x", DataType::Int64, true);
            let values = Arc::new(Int64Array::from(vec![Some(1), None]));
            let (field, array) = nullable_struct("s", x.clone(), values, None);
            let schema = Arc::new(Schema::new(vec![field.with_nullable(nullable)]));
            let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
            let required = DataType::Struct(vec![x.with_nullable(false)].into());
            let table_schema = Schema::new(vec![Field::new("s", required, nullable)]);

            let plan = plan_from_batch(batch).await;
            let projected = cast_to_table_schema(plan, &table_schema).unwrap();
            let stream = projected
                .execute(0, SessionContext::new().task_ctx())
                .unwrap();
            let error = stream
                .try_collect::<Vec<_>>()
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("non-nullable"), "{error}");
        }
    }

    /// A `Null` input column against a plain table column writes nulls too, including for
    /// target types that a DataFusion cast would not reach.
    #[tokio::test]
    async fn test_null_column_into_struct_column() {
        let children: Fields = vec![Field::new("x", DataType::Int32, true)].into();
        let table_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(children.clone()),
            true,
        )]);

        let input_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Null, true)]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![arrow_array::new_null_array(&DataType::Null, 2)],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();
        assert_eq!(
            projected.schema().field_with_name("s").unwrap().data_type(),
            &DataType::Struct(children)
        );

        let result = collect(projected).await;
        assert_eq!(result.num_rows(), 2);
        assert_eq!(result.column(0).null_count(), 2);
    }

    /// PyArrow infers a struct without fields from an empty dict.
    #[tokio::test]
    async fn test_empty_struct_writes_null_children() {
        let struct_schema = |children: Vec<Field>| {
            Schema::new(vec![Field::new(
                "s",
                DataType::Struct(children.into()),
                true,
            )])
        };
        let input_batch = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StructArray::new_empty_fields(
                3,
                Some(vec![true, false, true].into()),
            )) as ArrayRef,
        )])
        .unwrap();

        let table_schema = struct_schema(vec![
            Field::new("x", DataType::Int64, true),
            lance_arrow::json::json_field("json", true),
            crate::blob("image", true),
        ]);
        let plan = plan_from_batch(input_batch.clone()).await;
        let result = collect(cast_to_table_schema(plan, &table_schema).unwrap()).await;
        assert_eq!(result.schema().fields(), table_schema.fields());
        let s = result.column(0).as_struct();
        assert_eq!(s.nulls().unwrap(), &vec![true, false, true].into());
        for child in s.columns() {
            assert_eq!(child.null_count(), 3);
        }

        let table_schema = struct_schema(vec![Field::new("x", DataType::Int64, false)]);
        let plan = plan_from_batch(input_batch).await;
        let error = cast_to_table_schema(plan, &table_schema).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invalid input, field 's' is missing its required child 'x'"
        );
    }

    /// PyArrow records `ARROW:extension:metadata` (empty) alongside the extension name when it
    /// exports a `pa.json_()` column, so a table created from one stores that key. Lance-core
    /// swaps the name of a relabelled leaf back to lance.json but keeps the other metadata, and
    /// the file writer then requires the field to match the stored one key for key. The
    /// relabelled field must therefore mirror the table field's metadata.
    #[rstest::rstest]
    #[case::unlabelled_text(false)]
    #[case::arrow_json_without_metadata_key(true)]
    #[tokio::test]
    async fn test_relabelled_json_mirrors_table_extension_metadata(#[case] input_labelled: bool) {
        use lance_arrow::json::{ARROW_JSON_EXT_NAME, JSON_EXT_NAME};
        use lance_arrow::{ARROW_EXT_META_KEY, ARROW_EXT_NAME_KEY};

        let table_schema = Schema::new(vec![
            Field::new("data", DataType::LargeBinary, true).with_metadata(HashMap::from([
                (ARROW_EXT_NAME_KEY.to_string(), JSON_EXT_NAME.to_string()),
                (ARROW_EXT_META_KEY.to_string(), String::new()),
            ])),
        ]);

        let mut input_field = Field::new("data", DataType::Utf8, true);
        if input_labelled {
            input_field = input_field.with_metadata(HashMap::from([(
                ARROW_EXT_NAME_KEY.to_string(),
                ARROW_JSON_EXT_NAME.to_string(),
            )]));
        }
        let input_schema = Arc::new(Schema::new(vec![input_field]));
        let values = StringArray::from(vec![Some(r#"{"x": 1}"#), None]);
        let input_batch = RecordBatch::try_new(input_schema, vec![Arc::new(values)]).unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("data").unwrap().clone();
        assert_eq!(out_field.data_type(), &DataType::Utf8);
        assert_eq!(
            out_field.metadata(),
            &HashMap::from([
                (
                    ARROW_EXT_NAME_KEY.to_string(),
                    ARROW_JSON_EXT_NAME.to_string()
                ),
                (ARROW_EXT_META_KEY.to_string(), String::new()),
            ]),
            "the arrow.json label must carry the table field's other extension metadata"
        );

        let result = collect(projected).await;
        assert_eq!(result.num_rows(), 2);
        assert_eq!(result.column(0).null_count(), 1);
    }

    /// The inverse: a table built in Rust records only the extension name, so an input that
    /// carries the empty metadata key (what pyarrow exports) must drop it, or lance-core sees a
    /// field the file schema does not describe.
    #[tokio::test]
    async fn test_arrow_json_input_drops_metadata_key_the_table_lacks() {
        use lance_arrow::json::{ARROW_JSON_EXT_NAME, json_field};
        use lance_arrow::{ARROW_EXT_META_KEY, ARROW_EXT_NAME_KEY};

        let table_schema = Schema::new(vec![json_field("data", true)]);

        let input_field = Field::new("data", DataType::Utf8, true).with_metadata(HashMap::from([
            (
                ARROW_EXT_NAME_KEY.to_string(),
                ARROW_JSON_EXT_NAME.to_string(),
            ),
            (ARROW_EXT_META_KEY.to_string(), String::new()),
        ]));
        let input_schema = Arc::new(Schema::new(vec![input_field]));
        let values = StringArray::from(vec![Some(r#"{"x": 1}"#)]);
        let input_batch = RecordBatch::try_new(input_schema, vec![Arc::new(values)]).unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("data").unwrap().clone();
        assert_eq!(out_field.data_type(), &DataType::Utf8);
        assert_eq!(
            out_field.metadata(),
            &HashMap::from([(
                ARROW_EXT_NAME_KEY.to_string(),
                ARROW_JSON_EXT_NAME.to_string()
            )])
        );
        assert_eq!(collect(projected).await.num_rows(), 1);
    }

    /// Nested leaves mirror their table leaf's metadata too, since lance-core checks each
    /// child of a list, map or struct against the stored child.
    #[tokio::test]
    async fn test_nested_relabelled_json_mirrors_table_extension_metadata() {
        use lance_arrow::json::{ARROW_JSON_EXT_NAME, JSON_EXT_NAME};
        use lance_arrow::{ARROW_EXT_META_KEY, ARROW_EXT_NAME_KEY};

        let table_item =
            Field::new("item", DataType::LargeBinary, true).with_metadata(HashMap::from([
                (ARROW_EXT_NAME_KEY.to_string(), JSON_EXT_NAME.to_string()),
                (ARROW_EXT_META_KEY.to_string(), String::new()),
            ]));
        let table_schema = Schema::new(vec![Field::new(
            "docs",
            DataType::List(Arc::new(table_item)),
            true,
        )]);

        let input_item: FieldRef = Arc::new(Field::new("item", DataType::Utf8, true));
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "docs",
            DataType::List(input_item.clone()),
            true,
        )]));
        let values = StringArray::from(vec![Some(r#"{"k": 1}"#), Some(r#"{"k": 2}"#)]);
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(ListArray::new(
                input_item,
                OffsetBuffer::new(vec![0, 1, 2].into()),
                Arc::new(values),
                None,
            ))],
        )
        .unwrap();

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("docs").unwrap().clone();
        let DataType::List(out_item) = out_field.data_type() else {
            panic!("expected a list, got {}", out_field.data_type());
        };
        assert_eq!(out_item.data_type(), &DataType::Utf8);
        assert_eq!(
            out_item.metadata(),
            &HashMap::from([
                (
                    ARROW_EXT_NAME_KEY.to_string(),
                    ARROW_JSON_EXT_NAME.to_string()
                ),
                (ARROW_EXT_META_KEY.to_string(), String::new()),
            ])
        );
        assert_eq!(collect(projected).await.num_rows(), 2);
    }

    #[tokio::test]
    async fn test_struct_reconstruction_preserves_child_field_metadata() {
        let meta = HashMap::from([("custom:ext".to_string(), "v1".to_string())]);
        let input_child_a = Field::new("a", DataType::Utf8, false).with_metadata(meta.clone());
        let input_child_b = Field::new("b", DataType::Int32, false);
        let input_struct_fields = vec![input_child_a.clone(), input_child_b.clone()];
        let struct_array = StructArray::from(vec![
            (
                Arc::new(input_child_a),
                Arc::new(StringArray::from(vec!["hello"])) as _,
            ),
            (
                Arc::new(input_child_b),
                Arc::new(Int32Array::from(vec![42])) as _,
            ),
        ]);
        let input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                DataType::Struct(input_struct_fields.into()),
                false,
            )])),
            vec![Arc::new(struct_array)],
        )
        .unwrap();

        let table_child_a = Field::new("a", DataType::Utf8, false).with_metadata(meta.clone());
        let table_child_b = Field::new("b", DataType::Int64, false);
        let table_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(vec![table_child_a, table_child_b].into()),
            false,
        )]);

        let plan = plan_from_batch(input_batch).await;
        let projected = cast_to_table_schema(plan, &table_schema).unwrap();

        let out_field = projected.schema().field_with_name("s").unwrap().clone();
        let DataType::Struct(out_children) = out_field.data_type() else {
            panic!("expected struct, got {}", out_field.data_type());
        };
        assert_eq!(out_children.find("a").unwrap().1.metadata(), &meta);

        let batch = collect(projected).await;
        let out_struct = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let DataType::Struct(batch_children) = out_struct.data_type() else {
            panic!("expected struct");
        };
        assert_eq!(batch_children.find("a").unwrap().1.metadata(), &meta);
    }

    #[tokio::test]
    async fn test_table_add_struct_with_extension_child_and_cast_sibling() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let ext_meta = HashMap::from([("ARROW:extension:name".to_string(), "my.ext".to_string())]);
        let int_ext_meta =
            HashMap::from([("ARROW:extension:name".to_string(), "my.int_ext".to_string())]);
        let table_schema = Arc::new(Schema::new(vec![
            Field::new(
                "s",
                DataType::Struct(
                    vec![
                        Field::new("a", DataType::Utf8, false).with_metadata(ext_meta.clone()),
                        Field::new("b", DataType::Int64, false),
                    ]
                    .into(),
                ),
                false,
            ),
            Field::new("c", DataType::Int64, false).with_metadata(int_ext_meta.clone()),
        ]));

        let table = db
            .create_empty_table("ext_struct_table", table_schema)
            .execute()
            .await
            .unwrap();

        let input_a = Field::new("a", DataType::Utf8, false).with_metadata(ext_meta);
        let input_b = Field::new("b", DataType::Int32, false);
        let input_c = Field::new("c", DataType::Int32, false).with_metadata(int_ext_meta);
        let struct_array = StructArray::from(vec![
            (
                Arc::new(input_a.clone()),
                Arc::new(StringArray::from(vec!["hello"])) as _,
            ),
            (
                Arc::new(input_b.clone()),
                Arc::new(Int32Array::from(vec![42])) as _,
            ),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("s", DataType::Struct(vec![input_a, input_b].into()), false),
                input_c,
            ])),
            vec![Arc::new(struct_array), Arc::new(Int32Array::from(vec![7]))],
        )
        .unwrap();

        table.add(batch).execute().await.unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 1);

        // Also verify nested-nullability restoration (`&relaxed != tbl`) preserves field metadata.
        let list_meta = HashMap::from([("custom:list_ext".to_string(), "v1".to_string())]);
        let list_item = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Field::new("x", DataType::Int64, false)].into()),
            true,
        ));
        let input_list_item = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into()),
            true,
        ));
        let list_array = ListArray::new(
            input_list_item.clone(),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("x", DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![Some(9)])) as _,
            )])),
            None,
        );
        let list_input_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "l",
                DataType::List(input_list_item),
                true,
            )])),
            vec![Arc::new(list_array)],
        )
        .unwrap();
        let list_table_schema = Schema::new(vec![
            Field::new("l", DataType::List(list_item), true).with_metadata(list_meta.clone()),
        ]);
        let list_projected =
            cast_to_table_schema(plan_from_batch(list_input_batch).await, &list_table_schema)
                .unwrap();
        assert_eq!(
            list_projected
                .schema()
                .field_with_name("l")
                .unwrap()
                .metadata(),
            &list_meta
        );
        assert_eq!(collect(list_projected).await.num_rows(), 1);
    }

    #[tokio::test]
    async fn test_table_add_rejects_conflicting_extension_metadata_on_cast() {
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

        let tmp_dir = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let table_meta = HashMap::from([
            (
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "geoarrow.wkb".to_string(),
            ),
            (
                EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{"crs":"EPSG:4326"}"#.to_string(),
            ),
        ]);
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("geom", DataType::LargeBinary, false).with_metadata(table_meta),
        ]));

        let table = db
            .create_empty_table("geo_table", table_schema)
            .execute()
            .await
            .unwrap();

        let input_meta = HashMap::from([
            (
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "geoarrow.wkb".to_string(),
            ),
            (
                EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{"crs":"EPSG:3857"}"#.to_string(),
            ),
        ]);
        let input_field = Field::new("geom", DataType::Binary, false).with_metadata(input_meta);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![input_field])),
            vec![Arc::new(arrow_array::BinaryArray::from_vec(vec![
                b"\x01\x01\x00\x00\x00",
            ]))],
        )
        .unwrap();

        let err = table.add(batch).execute().await.unwrap_err();
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if
                message.contains("conflicting Arrow extension for field 'geom'")),
            "expected InvalidInput for conflicting extension metadata, got: {err}"
        );
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }

    #[rstest::rstest]
    #[case::binary(None, true)]
    #[case::uuid(Some("arrow.uuid"), true)]
    #[case::other_extension(Some("my.id"), false)]
    #[tokio::test]
    async fn test_add_uuids_to_fixed_size_binary(
        #[case] target_extension: Option<&str>,
        #[case] accepted: bool,
    ) {
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

        let field = |extension: Option<&str>, metadata: Option<&str>| {
            let metadata = [
                (EXTENSION_TYPE_NAME_KEY, extension),
                (EXTENSION_TYPE_METADATA_KEY, metadata),
            ]
            .into_iter()
            .filter_map(|(key, value)| Some((key.to_string(), value?.to_string())));
            Field::new("id", DataType::FixedSizeBinary(16), false).with_metadata(metadata.collect())
        };
        // PyArrow writes empty extension metadata for UUIDs.
        let input = Arc::new(Schema::new(vec![field(Some("arrow.uuid"), Some(""))]));
        let ids = arrow_array::FixedSizeBinaryArray::try_from_iter([[1_u8; 16]].iter()).unwrap();
        let batch = RecordBatch::try_new(input, vec![Arc::new(ids)]).unwrap();
        let target_metadata = target_extension.map(|_| "");
        let target = field(target_extension, target_metadata);
        let table = crate::connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_empty_table("ids", Arc::new(Schema::new(vec![target.clone()])))
            .execute()
            .await
            .unwrap();

        let result = table.add(batch).execute().await;

        assert_eq!(result.is_ok(), accepted, "{result:?}");
        assert_eq!(table.count_rows(None).await.unwrap(), accepted as usize);
        assert_eq!(table.schema().await.unwrap().field(0), &target);
    }

    #[tokio::test]
    async fn test_table_add_rejects_nested_conflicting_extension_metadata_on_cast() {
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

        let ext = |name: &str, meta: Option<&str>| {
            let mut m = HashMap::from([(EXTENSION_TYPE_NAME_KEY.to_string(), name.to_string())]);
            if let Some(meta) = meta {
                m.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), meta.to_string());
            }
            m
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let outer_meta = ext("my.geometry_list", None);
        let table_item = Arc::new(
            Field::new("item", DataType::LargeBinary, true)
                .with_metadata(ext("geoarrow.wkb", Some(r#"{"crs":"EPSG:4326"}"#))),
        );
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("geoms", DataType::List(table_item), true).with_metadata(outer_meta.clone()),
        ]));
        let table = db
            .create_empty_table("nested_geo_table", table_schema)
            .execute()
            .await
            .unwrap();

        let input_item = Arc::new(
            Field::new("item", DataType::Binary, true)
                .with_metadata(ext("geoarrow.wkb", Some(r#"{"crs":"EPSG:3857"}"#))),
        );
        let values = Arc::new(arrow_array::BinaryArray::from(vec![Some(
            b"\x01\x01\x00\x00\x00".as_slice(),
        )]));
        let list = ListArray::new(
            input_item.clone(),
            OffsetBuffer::new(vec![0, 1].into()),
            values,
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("geoms", DataType::List(input_item), true).with_metadata(outer_meta),
            ])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let err = table.add(batch).execute().await.unwrap_err();
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if
                message.contains("conflicting Arrow extension for field 'geoms.item'")),
            "expected InvalidInput for conflicting nested extension metadata, got: {err}"
        );
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_table_add_rejects_cross_list_conflicting_extension_metadata_on_cast() {
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

        let ext = |name: &str, meta: Option<&str>| {
            let mut m = HashMap::from([(EXTENSION_TYPE_NAME_KEY.to_string(), name.to_string())]);
            if let Some(meta) = meta {
                m.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), meta.to_string());
            }
            m
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let outer_meta = ext("my.geometry_list", None);
        let table_item = Arc::new(
            Field::new("item", DataType::LargeBinary, true)
                .with_metadata(ext("geoarrow.wkb", Some(r#"{"crs":"EPSG:4326"}"#))),
        );
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("geoms", DataType::List(table_item), true).with_metadata(outer_meta.clone()),
        ]));
        let table = db
            .create_empty_table("cross_list_geo_table", table_schema)
            .execute()
            .await
            .unwrap();

        let input_item = Arc::new(
            Field::new("item", DataType::Binary, true)
                .with_metadata(ext("geoarrow.wkb", Some(r#"{"crs":"EPSG:3857"}"#))),
        );
        let values = Arc::new(arrow_array::BinaryArray::from(vec![Some(
            b"\x01\x01\x00\x00\x00".as_slice(),
        )]));
        let list = arrow_array::LargeListArray::new(
            input_item.clone(),
            OffsetBuffer::new(vec![0, 1].into()),
            values,
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("geoms", DataType::LargeList(input_item), true)
                    .with_metadata(outer_meta),
            ])),
            vec![Arc::new(list)],
        )
        .unwrap();

        let err = table.add(batch).execute().await.unwrap_err();
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if
                message.contains("conflicting Arrow extension for field 'geoms.item'")),
            "expected InvalidInput for conflicting cross-list extension metadata, got: {err}"
        );
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_table_add_rejects_map_with_renamed_value_conflicting_extension_metadata() {
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

        let ext = |name: &str, crs: &str| {
            HashMap::from([
                (EXTENSION_TYPE_NAME_KEY.to_string(), name.to_string()),
                (EXTENSION_TYPE_METADATA_KEY.to_string(), crs.to_string()),
            ])
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let table_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::LargeBinary, true)
                        .with_metadata(ext("geoarrow.wkb", r#"{"crs":"EPSG:4326"}"#)),
                ]
                .into(),
            ),
            false,
        ));
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "m",
            DataType::Map(table_entries, false),
            true,
        )]));
        let table = db
            .create_empty_table("map_geo_table", table_schema)
            .execute()
            .await
            .unwrap();

        let input_key = Field::new("k", DataType::Utf8, false);
        let input_val = Field::new("v", DataType::Binary, true)
            .with_metadata(ext("geoarrow.wkb", r#"{"crs":"EPSG:3857"}"#));
        let input_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(vec![input_key.clone(), input_val.clone()].into()),
            false,
        ));
        let entries_struct = StructArray::from(vec![
            (
                Arc::new(input_key),
                Arc::new(StringArray::from(vec!["p1"])) as _,
            ),
            (
                Arc::new(input_val),
                Arc::new(arrow_array::BinaryArray::from(vec![Some(
                    b"\x01\x01\x00\x00\x00".as_slice(),
                )])) as _,
            ),
        ]);
        let map_array = arrow_array::MapArray::new(
            input_entries.clone(),
            OffsetBuffer::new(vec![0, 1].into()),
            entries_struct,
            None,
            false,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "m",
                DataType::Map(input_entries, false),
                true,
            )])),
            vec![Arc::new(map_array)],
        )
        .unwrap();

        let err = table.add(batch).execute().await.unwrap_err();
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if
                message.contains("conflicting Arrow extension for field 'm.entries.value'")),
            "expected InvalidInput for conflicting map value extension metadata, got: {err}"
        );
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_table_add_rejects_list_struct_json_sibling_conflicting_extension_metadata() {
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

        let ext = |name: &str, crs: &str| {
            HashMap::from([
                (EXTENSION_TYPE_NAME_KEY.to_string(), name.to_string()),
                (EXTENSION_TYPE_METADATA_KEY.to_string(), crs.to_string()),
            ])
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let db = crate::connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let table_doc =
            Field::new("doc", DataType::LargeBinary, true).with_metadata(HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "lance.json".to_string(),
            )]));
        let table_geom = Field::new("geom", DataType::LargeBinary, true)
            .with_metadata(ext("geoarrow.wkb", r#"{"crs":"EPSG:4326"}"#));
        let table_item = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![table_doc, table_geom].into()),
            true,
        ));
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "items",
            DataType::List(table_item),
            true,
        )]));
        let table = db
            .create_empty_table("list_json_geo_table", table_schema)
            .execute()
            .await
            .unwrap();

        let input_doc = Field::new("doc", DataType::Utf8, true);
        let input_geom = Field::new("geom", DataType::Binary, true)
            .with_metadata(ext("geoarrow.wkb", r#"{"crs":"EPSG:3857"}"#));
        let input_item = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![input_doc.clone(), input_geom.clone()].into()),
            true,
        ));
        let struct_arr = StructArray::from(vec![
            (
                Arc::new(input_doc),
                Arc::new(StringArray::from(vec![Some(r#"{"a":1}"#)])) as _,
            ),
            (
                Arc::new(input_geom),
                Arc::new(arrow_array::BinaryArray::from(vec![Some(
                    b"\x01\x01\x00\x00\x00".as_slice(),
                )])) as _,
            ),
        ]);
        let list_arr = ListArray::new(
            input_item.clone(),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::new(struct_arr),
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                DataType::List(input_item),
                true,
            )])),
            vec![Arc::new(list_arr)],
        )
        .unwrap();

        let err = table.add(batch).execute().await.unwrap_err();
        assert!(
            matches!(&err, crate::Error::InvalidInput { message } if
                message.contains("conflicting Arrow extension for field 'items.item.geom'")),
            "expected InvalidInput for conflicting json-sibling extension metadata, got: {err}"
        );
        assert_eq!(table.count_rows(None).await.unwrap(), 0);
    }
}

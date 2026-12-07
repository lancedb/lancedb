// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Float16Type, Float32Type,
    Float64Type,
};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, OffsetSizeTrait, StructArray,
};
use arrow_buffer::i256;
use arrow_cast::can_cast_types;
use arrow_cast::display::array_value_to_string;
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema};
use datafusion::functions::core::{get_field, named_struct};
use datafusion_common::config::ConfigOptions;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::expressions::{CastExpr, Literal};
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::{ExecutionPlan, PhysicalExpr};
use lance_arrow::json::{ARROW_JSON_EXT_NAME, has_json_fields, is_arrow_json_field, is_json_field};
use lance_arrow::{ARROW_EXT_NAME_KEY, FieldExt};

use super::blob_coerce::{coerce_blob_expr, coerce_blob_list_expr};
use crate::{Error, Result};

pub fn cast_to_table_schema(
    input: Arc<dyn ExecutionPlan>,
    table_schema: &Schema,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();

    if input_schema.fields() == table_schema.fields() {
        return Ok(input);
    }

    let exprs = build_field_exprs(
        input_schema.fields(),
        table_schema.fields(),
        &|idx| Arc::new(Column::new(input_schema.field(idx).name(), idx)) as Arc<dyn PhysicalExpr>,
        &[],
    )?;

    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = exprs
        .into_iter()
        .map(|(expr, field)| (expr, field.name().clone()))
        .collect();

    let projection = ProjectionExec::try_new(exprs, input).map_err(crate::Error::from)?;

    Ok(Arc::new(projection))
}

/// Build expressions to project input fields to match the table schema.
///
/// For each table field that exists in the input, produce an expression that
/// reads from the input and casts if needed. Fields in the table but not in the
/// input are omitted (the storage layer handles missing columns).
/// `ancestors` carries validity for blob range validation without nullifying
/// non-nullable children hidden beneath a null parent.
pub(super) fn build_field_exprs(
    input_fields: &Fields,
    table_fields: &Fields,
    get_input_expr: &dyn Fn(usize) -> Arc<dyn PhysicalExpr>,
    ancestors: &[Arc<dyn PhysicalExpr>],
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

        // Keep JSON text labelled until the writer encodes it. Structs use the
        // field-by-field projection below, which also handles partial input.
        let json_target = match (input_field.data_type(), table_field.data_type()) {
            (DataType::Struct(_), DataType::Struct(_)) => None,
            _ => json_write_target(input_field, table_field)?,
        };
        if let Some(target) = json_target
            && can_cast_types(input_field.data_type(), target.data_type())
        {
            // The label goes on the cast's target field rather than the field returned
            // alongside it, because DataFusion derives the projection's output schema from
            // `PhysicalExpr::return_field`.
            let target: FieldRef = Arc::new(target);
            let mut expr: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new_with_target_field(
                input_expr.clone(),
                target.clone(),
                None,
            ));
            // The cast converts a whole list or map, numbers beside the JSON fields included.
            if may_drop_fraction(input_field.data_type(), target.data_type()) {
                expr = reject_fractions(expr, input_expr, target.clone(), config.clone());
            }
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
                let sub_exprs = build_field_exprs(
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
                )?;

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

                let ns_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                    &format!("named_struct({})", table_field.name()),
                    named_struct(),
                    ns_args,
                    output_field.clone(),
                    config.clone(),
                ));

                result.push((
                    restore_struct_validity(
                        ns_expr,
                        input_expr,
                        input_field,
                        &output_field,
                        config.clone(),
                    ),
                    output_field,
                ));
                continue;
            }
            // Types match: pass through.
            (inp, tbl) if inp == tbl => input_expr,
            // Types differ: cast.
            // safe: false (the default) means overflow errors surface at execution time;
            // `reject_fractions` does the same for a fractional part the cast would drop.
            (_, tbl) if can_cast_types(input_field.data_type(), tbl) => {
                // DataFusion refuses at planning time to cast a nullable struct child to a
                // non-nullable one, which rejects every list<struct> write whose input was
                // inferred as nullable (e.g. from Python dicts). Cast to the table type with
                // nested fields relaxed instead, then restore the declared nullability, which
                // Arrow checks against the actual values.
                let relaxed = relax_nested_nullability(tbl);
                let cast: Arc<dyn PhysicalExpr> =
                    Arc::new(CastExpr::new(input_expr.clone(), relaxed.clone(), None));
                let output_field: FieldRef = Arc::new(Field::new(
                    table_field.name(),
                    tbl.clone(),
                    table_field.is_nullable(),
                ));
                let cast: Arc<dyn PhysicalExpr> = if &relaxed == tbl {
                    cast
                } else {
                    Arc::new(ScalarFunctionExpr::new(
                        &format!("restore_nullability({})", table_field.name()),
                        RESTORE_NULLABILITY_UDF.clone(),
                        vec![cast],
                        output_field.clone(),
                        config.clone(),
                    ))
                };
                if may_drop_fraction(input_field.data_type(), tbl) {
                    reject_fractions(cast, input_expr, output_field, config.clone())
                } else {
                    cast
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

        let output_field = Arc::new(Field::new(
            table_field.name(),
            table_field.data_type().clone(),
            table_field.is_nullable(),
        ));
        result.push((expr, output_field));
    }

    Ok(result)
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
    config: Arc<ConfigOptions>,
) -> Arc<dyn PhysicalExpr> {
    if !input_field.is_nullable() {
        return rebuilt;
    }

    Arc::new(ScalarFunctionExpr::new(
        &format!("restore_validity({})", output_field.name()),
        RESTORE_VALIDITY_UDF.clone(),
        vec![rebuilt, input_expr],
        output_field.clone(),
        config,
    ))
}

static RESTORE_VALIDITY_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> =
    LazyLock::new(|| Arc::new(datafusion_expr::ScalarUDF::from(RestoreValidityUdf::new())));

/// Returns its first argument, a struct, carrying the null buffer of its second.
///
/// Selecting a typed null for the null rows instead would nullify their children too, which
/// Lance rejects outright for a non-nullable child, even where the parent masks it. Children
/// therefore have to survive the round trip byte for byte.
#[derive(Debug, Hash, PartialEq, Eq)]
struct RestoreValidityUdf {
    signature: Signature,
}

impl RestoreValidityUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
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
        let nulls_from = args.args[1].to_array(rows)?;

        let rebuilt = rebuilt.as_struct_opt().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "restore_validity expects a struct, got {}",
                rebuilt.data_type()
            ))
        })?;

        let nulls = nulls_from.logical_nulls();
        let (fields, columns, _) = rebuilt.clone().into_parts();
        let restored = StructArray::try_new_with_length(fields, columns, nulls, rows)?;
        Ok(ColumnarValue::Array(Arc::new(restored)))
    }
}

/// Whether a `from` → `to` cast can drop a fractional part. Arrow casts a float or decimal to an
/// integer by truncating it toward zero and reports only overflow, so 2.7 would become 2. The walk
/// follows Arrow's casts: list items, struct fields by name, map keys and values by position, and
/// dictionary values.
pub(super) fn may_drop_fraction(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Dictionary(_, from), to) => may_drop_fraction(from, to),
        (from, DataType::Dictionary(_, to)) => may_drop_fraction(from, to),
        (
            DataType::List(from) | DataType::LargeList(from) | DataType::FixedSizeList(from, _),
            DataType::List(to) | DataType::LargeList(to) | DataType::FixedSizeList(to, _),
        ) => may_drop_fraction(from.data_type(), to.data_type()),
        (DataType::Struct(from), DataType::Struct(to)) => to.iter().any(|to| {
            from.find(to.name())
                .is_some_and(|(_, from)| may_drop_fraction(from.data_type(), to.data_type()))
        }),
        (DataType::Map(from, _), DataType::Map(to, _)) => {
            match (from.data_type(), to.data_type()) {
                (DataType::Struct(from), DataType::Struct(to)) => from
                    .iter()
                    .zip(to.iter())
                    .any(|(from, to)| may_drop_fraction(from.data_type(), to.data_type())),
                _ => false,
            }
        }
        _ => (from.is_floating() || from.is_decimal()) && to.is_integer(),
    }
}

// Wraps a cast that `may_drop_fraction`, so that a fractional value fails the write the way an
// overflowing one does instead of being stored truncated. `output_field` is the cast's.
pub(super) fn reject_fractions(
    cast_expr: Arc<dyn PhysicalExpr>,
    input_expr: Arc<dyn PhysicalExpr>,
    output_field: FieldRef,
    config: Arc<ConfigOptions>,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(ScalarFunctionExpr::new(
        &format!("reject_fractions({})", output_field.name()),
        REJECT_FRACTIONS_UDF.clone(),
        vec![cast_expr, input_expr],
        output_field,
        config,
    ))
}

static REJECT_FRACTIONS_UDF: LazyLock<Arc<datafusion_expr::ScalarUDF>> =
    LazyLock::new(|| Arc::new(datafusion_expr::ScalarUDF::from(RejectFractionsUdf::new())));

/// Returns its first argument, the cast of its second, unless the second holds a value that is
/// not a whole number.
#[derive(Debug, Hash, PartialEq, Eq)]
struct RejectFractionsUdf {
    signature: Signature,
}

impl RejectFractionsUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RejectFractionsUdf {
    fn name(&self) -> &str {
        "reject_fractions"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let input = args.args[1].to_array(args.number_rows)?;
        if let Some((value, to)) = first_fraction(input.as_ref(), args.return_type())? {
            return Err(ArrowError::CastError(format!(
                "Can't cast value {value} in column '{}' to {to} without losing its fractional part",
                args.return_field.name(),
            ))
            .into());
        }
        Ok(args.args[0].clone())
    }
}

/// The first value in `array` that a cast to `to` would truncate, with the integer type it was
/// bound for. Walks the types like `may_drop_fraction`, reads the values in place, and skips list
/// child values outside the array's offsets, which belong to no row.
fn first_fraction(
    array: &dyn Array,
    to: &DataType,
) -> std::result::Result<Option<(String, DataType)>, ArrowError> {
    if let DataType::Dictionary(_, to) = to {
        return first_fraction(array, to);
    }
    if let Some(dictionary) = array.as_any_dictionary_opt() {
        let values = dictionary.values().as_ref();
        // A value no key points at is not written, so recheck a hit against the used values.
        if first_fraction(values, to)?.is_none() {
            return Ok(None);
        }
        let used = arrow_select::take::take(values, dictionary.keys(), None)?;
        return first_fraction(used.as_ref(), to);
    }
    let found = match (array.data_type(), to) {
        (
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..),
            DataType::List(to) | DataType::LargeList(to) | DataType::FixedSizeList(to, _),
        ) => return first_fraction(list_items(array).as_ref(), to.data_type()),
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let array = array.as_struct();
            for field in fields {
                if let Some(column) = array.column_by_name(field.name())
                    && let Some(found) = first_fraction(column.as_ref(), field.data_type())?
                {
                    return Ok(Some(found));
                }
            }
            return Ok(None);
        }
        (DataType::Map(..), DataType::Map(entries, _)) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return Ok(None);
            };
            let map = array.as_map();
            let (start, len) = item_range(map.value_offsets());
            for (column, field) in [map.keys(), map.values()].into_iter().zip(fields.iter()) {
                let column = column.slice(start, len);
                if let Some(found) = first_fraction(column.as_ref(), field.data_type())? {
                    return Ok(Some(found));
                }
            }
            return Ok(None);
        }
        (_, to) if !to.is_integer() => None,
        (DataType::Float16, _) => position::<Float16Type>(array, |v| v.to_f32().fract() != 0.0),
        (DataType::Float32, _) => position::<Float32Type>(array, |v| v.fract() != 0.0),
        (DataType::Float64, _) => position::<Float64Type>(array, |v| v.fract() != 0.0),
        (DataType::Decimal32(_, scale), _) => decimal_position::<Decimal32Type>(array, *scale, 10),
        (DataType::Decimal64(_, scale), _) => decimal_position::<Decimal64Type>(array, *scale, 10),
        (DataType::Decimal128(_, scale), _) => {
            decimal_position::<Decimal128Type>(array, *scale, 10)
        }
        (DataType::Decimal256(_, scale), _) => {
            decimal_position::<Decimal256Type>(array, *scale, i256::from_i128(10))
        }
        _ => None,
    };
    found
        .map(|i| Ok((array_value_to_string(array, i)?, to.clone())))
        .transpose()
}

// The child values of a list array's rows.
fn list_items(array: &dyn Array) -> ArrayRef {
    fn items<O: OffsetSizeTrait>(array: &dyn Array) -> ArrayRef {
        let list = array.as_list::<O>();
        let (start, len) = item_range(list.value_offsets());
        list.values().slice(start, len)
    }
    match array.data_type() {
        DataType::List(_) => items::<i32>(array),
        DataType::LargeList(_) => items::<i64>(array),
        // Slicing a fixed-size list slices its values.
        _ => array.as_fixed_size_list().values().clone(),
    }
}

fn item_range<O: OffsetSizeTrait>(offsets: &[O]) -> (usize, usize) {
    let start = offsets[0].as_usize();
    (start, offsets[offsets.len() - 1].as_usize() - start)
}

// The index of the first valid value that `is_fraction` holds for.
fn position<T: ArrowPrimitiveType>(
    array: &dyn Array,
    is_fraction: impl Fn(T::Native) -> bool,
) -> Option<usize> {
    let array = array.as_primitive::<T>();
    let values = array.values();
    match array.nulls() {
        None => values.iter().position(|v| is_fraction(*v)),
        Some(nulls) => (0..values.len()).find(|&i| nulls.is_valid(i) && is_fraction(values[i])),
    }
}

fn decimal_position<T: ArrowPrimitiveType>(
    array: &dyn Array,
    scale: i8,
    ten: T::Native,
) -> Option<usize> {
    if scale <= 0 {
        return None;
    }
    // When 10^scale does not fit the type, every value is smaller than one unit.
    let unit = ten.pow_checked(scale as u32).ok();
    position::<T>(array, |v| match unit {
        Some(unit) => !v.mod_wrapping(unit).is_zero(),
        None => !v.is_zero(),
    })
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
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(relax_field(item), *size),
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
    use arrow_array::types::{Float32Type, Float64Type, Int32Type};
    use arrow_array::{
        Array, ArrayRef, Decimal128Array, DictionaryArray, FixedSizeListArray, Float32Array,
        Float64Array, Int32Array, Int64Array, ListArray, MapArray, RecordBatch, StringArray,
        StructArray, UInt32Array, UInt64Array, new_empty_array,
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

    fn batch_of(column: ArrayRef) -> RecordBatch {
        let field = Field::new("a", column.data_type().clone(), true);
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap()
    }

    fn f64s(values: &[f64]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    fn i32s(values: &[i32]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    fn struct_of(fields: Vec<(&str, ArrayRef)>) -> StructArray {
        StructArray::from(
            fields
                .into_iter()
                .map(|(name, values)| {
                    let field = Field::new(name, values.data_type().clone(), true);
                    (Arc::new(field), values)
                })
                .collect::<Vec<_>>(),
        )
    }

    // One row holding every item.
    fn list_of(items: StructArray) -> ArrayRef {
        let field = Arc::new(Field::new_list_field(items.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths([items.len()]);
        Arc::new(ListArray::new(field, offsets, Arc::new(items), None))
    }

    fn fixed_size_list_of(items: StructArray) -> ArrayRef {
        let field = Arc::new(Field::new_list_field(items.data_type().clone(), true));
        let size = items.len() as i32;
        Arc::new(FixedSizeListArray::new(field, size, Arc::new(items), None))
    }

    // One row mapping "k" to each value.
    fn map_of(values: ArrayRef) -> ArrayRef {
        let keys: ArrayRef = Arc::new(StringArray::from(vec!["k"; values.len()]));
        let entries = StructArray::from(vec![
            (Arc::new(Field::new("key", DataType::Utf8, false)), keys),
            (
                Arc::new(Field::new("value", values.data_type().clone(), true)),
                values,
            ),
        ]);
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let offsets = OffsetBuffer::from_lengths([entries.len()]);
        Arc::new(MapArray::new(field, offsets, entries, None, false))
    }

    fn dictionary_of(keys: Vec<i32>, values: ArrayRef) -> ArrayRef {
        let keys = Int32Array::from(keys);
        Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap())
    }

    // Order lines: a JSON payload beside each quantity.
    fn order_items(quantities: &[f64]) -> StructArray {
        let payloads = StringArray::from(vec![r#"{"sku": "a-1"}"#; quantities.len()]);
        struct_of(vec![
            ("payload", Arc::new(payloads) as ArrayRef),
            ("quantity", f64s(quantities)),
        ])
    }

    // The table type for `order_items`, with a lance.json payload.
    fn order_item_type() -> DataType {
        DataType::Struct(
            vec![
                lance_arrow::json::json_field("payload", true),
                Field::new("quantity", DataType::Int32, true),
            ]
            .into(),
        )
    }

    // Arrow casts a float or decimal to an integer by truncating it toward zero and reports
    // only overflow, so without a check 2.7 would be written as 2.
    #[rstest::rstest]
    #[case::float_to_int(
        Arc::new(Float64Array::from(vec![Some(4.0), None, Some(2.7)])) as ArrayRef,
        DataType::Int32,
        "2.7"
    )]
    #[case::float_vector_to_uint8_vector(
        Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            vec![Some(vec![Some(1.0), Some(2.0)]), Some(vec![Some(0.5), Some(1.75)])],
            2,
        )) as ArrayRef,
        DataType::new_fixed_size_list(DataType::UInt8, 2, true),
        "0.5"
    )]
    #[case::decimal_to_int(
        Arc::new(
            Decimal128Array::from(vec![200, 275])
                .with_precision_and_scale(5, 2)
                .unwrap(),
        ) as ArrayRef,
        DataType::Int64,
        "2.75"
    )]
    #[case::struct_field_in_list(
        list_of(struct_of(vec![("q", f64s(&[2.7])), ("f", f64s(&[0.5]))])),
        list_of(struct_of(vec![("q", i32s(&[0])), ("f", f64s(&[0.0]))])).data_type().clone(),
        "2.7"
    )]
    #[case::struct_field_in_fixed_size_list(
        fixed_size_list_of(struct_of(vec![("q", f64s(&[2.7]))])),
        fixed_size_list_of(struct_of(vec![("q", i32s(&[0]))])).data_type().clone(),
        "2.7"
    )]
    // A non-nullable child takes the cast that restores nullability afterwards.
    #[case::non_nullable_struct_field_in_list(
        list_of(struct_of(vec![("q", f64s(&[2.7]))])),
        DataType::new_list(
            DataType::Struct(vec![Field::new("q", DataType::Int32, false)].into()),
            true
        ),
        "2.7"
    )]
    #[case::map_value(map_of(f64s(&[2.7])), map_of(i32s(&[0])).data_type().clone(), "2.7")]
    #[case::dictionary(dictionary_of(vec![0], f64s(&[2.7])), DataType::Int32, "2.7")]
    // A null row's child values are checked too, as Arrow's cast checks them for overflow.
    #[case::fraction_under_null_fixed_size_list_row(
        Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new_list_field(DataType::Float64, true)),
            2,
            f64s(&[0.5, 0.5, 1.0, 2.0]),
            Some(arrow::buffer::NullBuffer::from(vec![false, true])),
        )) as ArrayRef,
        DataType::new_fixed_size_list(DataType::UInt8, 2, true),
        "0.5"
    )]
    #[case::fraction_under_null_list_row(
        Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(DataType::Float64, true)),
            OffsetBuffer::from_lengths([1, 2]),
            f64s(&[0.5, 1.0, 2.0]),
            Some(arrow::buffer::NullBuffer::from(vec![false, true])),
        )) as ArrayRef,
        DataType::new_list(DataType::Int32, true),
        "0.5"
    )]
    // Labelling a JSON field casts its whole list or map, numbers beside it included.
    #[case::json_sibling_in_list(
        list_of(order_items(&[4.0, 2.7])),
        DataType::new_list(order_item_type(), true),
        "2.7"
    )]
    #[case::json_sibling_in_fixed_size_list(
        fixed_size_list_of(order_items(&[2.7])),
        DataType::new_fixed_size_list(order_item_type(), 1, true),
        "2.7"
    )]
    #[case::json_sibling_in_map_value(
        map_of(Arc::new(order_items(&[2.7]))),
        map_of(new_empty_array(&order_item_type())).data_type().clone(),
        "2.7"
    )]
    #[case::json_sibling_in_list_in_struct(
        Arc::new(struct_of(vec![("items", list_of(order_items(&[2.7])))])) as ArrayRef,
        DataType::Struct(
            vec![Field::new("items", DataType::new_list(order_item_type(), true), true)].into()
        ),
        "2.7"
    )]
    #[tokio::test]
    async fn test_cast_dropping_fraction_errors(
        #[case] input: ArrayRef,
        #[case] table_type: DataType,
        #[case] value: &str,
    ) {
        let plan = plan_from_batch(batch_of(input)).await;
        let table_schema = Schema::new(vec![Field::new("a", table_type, true)]);
        let casted = cast_to_table_schema(plan, &table_schema).unwrap();

        let ctx = SessionContext::new();
        let stream = casted.execute(0, ctx.task_ctx()).unwrap();
        let result: Result<Vec<RecordBatch>, _> = stream.try_collect().await;
        let err = result.expect_err("expected a truncation error").to_string();
        assert!(err.contains(value), "unexpected error: {err}");
    }

    // Whole values cast exactly as Arrow casts them.
    #[rstest::rstest]
    #[case::whole_floats(
        Arc::new(Float64Array::from(vec![Some(4.0), Some(-0.0), None])) as ArrayRef,
        DataType::Int32
    )]
    #[case::whole_vectors(
        Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            vec![Some(vec![Some(1.0), Some(255.0)]), None, Some(vec![Some(0.0), None])],
            2,
        )) as ArrayRef,
        DataType::new_fixed_size_list(DataType::UInt8, 2, true)
    )]
    // The slice leaves out the row holding 0.5, though its child values still do.
    #[case::sliced_list(
        Arc::new(
            ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
                Some(vec![Some(0.5)]),
                Some(vec![Some(1.0), Some(2.0)]),
            ])
            .slice(1, 1),
        ) as ArrayRef,
        DataType::new_list(DataType::Int32, true)
    )]
    #[case::double_beside_int_in_list_struct(
        list_of(struct_of(vec![("q", f64s(&[2.0])), ("f", f64s(&[0.5]))])),
        list_of(struct_of(vec![("q", i32s(&[0])), ("f", f64s(&[0.0]))])).data_type().clone()
    )]
    // No key points at the 2.7.
    #[case::unused_dictionary_value(dictionary_of(vec![1], f64s(&[2.7, 3.0])), DataType::Int32)]
    #[tokio::test]
    async fn test_cast_whole_values(#[case] input: ArrayRef, #[case] table_type: DataType) {
        let expected = arrow_cast::cast(input.as_ref(), &table_type).unwrap();
        let plan = plan_from_batch(batch_of(input)).await;
        let table_schema = Schema::new(vec![Field::new("a", table_type, true)]);
        let result = collect(cast_to_table_schema(plan, &table_schema).unwrap()).await;
        assert_eq!(result.column(0).as_ref(), expected.as_ref());
    }

    // Checking the numbers beside a JSON field keeps the arrow.json label the cast gives it.
    #[tokio::test]
    async fn test_json_sibling_whole_values_keep_json_label() {
        use lance_arrow::json::is_arrow_json_field;

        let input = batch_of(list_of(order_items(&[4.0, 2.0])));
        let input_field = input.schema().field(0).clone();
        let table_field = Field::new("a", DataType::new_list(order_item_type(), true), true);
        let table_schema = Schema::new(vec![table_field.clone()]);
        let projected = cast_to_table_schema(plan_from_batch(input).await, &table_schema).unwrap();

        let out_field = projected.schema().field(0).clone();
        assert_eq!(
            Some(out_field.clone()),
            super::json_write_target(&input_field, &table_field).unwrap()
        );
        let DataType::List(item) = out_field.data_type() else {
            panic!("expected a list, got {}", out_field.data_type());
        };
        let DataType::Struct(children) = item.data_type() else {
            panic!("expected a struct, got {}", item.data_type());
        };
        assert!(is_arrow_json_field(&children[0]), "{:?}", children[0]);

        let result = collect(projected).await;
        let items = result.column(0).as_list::<i32>().values().as_struct();
        let quantities = items.column(1).as_primitive::<Int32Type>();
        assert_eq!(quantities.values(), &[4, 2]);
        let payloads = items.column(0).as_string::<i32>();
        assert_eq!(payloads.value(0), r#"{"sku": "a-1"}"#);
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
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use lance_arrow::json::lance_json_to_arrow_json;
use lance_core::datatypes::{Field as LanceField, Schema as LanceSchema};
use lance_core::{
    ROW_ADDR, ROW_ADDR_FIELD, ROW_CREATED_AT_VERSION, ROW_ID, ROW_ID_FIELD,
    ROW_LAST_UPDATED_AT_VERSION, ROW_OFFSET, ROW_OFFSET_FIELD,
};
use std::collections::HashSet;
use std::sync::Arc;

use crate::error::Result;
use crate::query::Select;

/// Options controlling how [`build_direct_projection`] places system columns.
#[derive(Debug, Clone, Copy)]
pub struct DirectProjectionOptions {
    /// Whether `_rowoffset` may be synthesized (true for offset takes only).
    pub allow_row_offset: bool,
    /// Whether an explicit `_rowid` selection moves to the end when
    /// `with_row_id` is also set (matches `TakeQuery::prepare_take_lookup` for
    /// `take_row_ids`, whereas `take_offsets` keeps `_rowid` in place).
    pub move_row_id_to_end: bool,
}

/// Physical and logical projection metadata shared by `DirectTakeExec` and
/// `PermutationReader`.
#[derive(Debug)]
pub struct DirectProjection {
    /// Schema passed to `Dataset::take` or `Dataset::take_rows` (never includes `_rowoffset`).
    pub physical_schema: Arc<LanceSchema>,
    /// Logical Arrow schema after `lance_json_to_arrow_json` conversion, with
    /// `ROW_OFFSET_FIELD` (`nullable: true`) spliced at `row_offset_index` when requested.
    pub output_schema: SchemaRef,
    /// Output column names in exact order.
    pub output_names: Vec<String>,
    /// Index in the final output batch where synthesized `_rowoffset` values are inserted.
    pub row_offset_index: Option<usize>,
    /// Whether `_rowid` is already included in `physical_schema`.
    pub has_row_id: bool,
}

/// Whether `field` or any nested descendant is a blob field whose storage
/// schema differs from the descriptor struct returned during take.
pub fn field_has_blob(field: &LanceField) -> bool {
    if field.is_blob() || field.is_blob_v2() {
        return true;
    }
    field.children.iter().any(field_has_blob)
}

/// Restrict identity `Select::Dynamic` pairs to plain ASCII identifiers so
/// SQL parsing, quoting, dotted paths, wildcards, and score columns always fall
/// back to the planner.
pub fn is_safe_identity_identifier(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return false;
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return false;
    }
    !name.eq_ignore_ascii_case("_distance") && !name.eq_ignore_ascii_case("_score")
}

/// Build a [`DirectProjection`] directly from top-level schema fields (avoiding
/// SQL/path parsing), preserving exact requested column order and
/// `with_row_id` / `with_row_address` / `_rowoffset` placement semantics.
pub fn build_direct_projection(
    dataset_schema: &LanceSchema,
    select: &Select,
    with_row_id: bool,
    with_row_address: bool,
    opts: DirectProjectionOptions,
) -> Result<Option<DirectProjection>> {
    let mut has_row_id = false;
    let mut has_row_addr = false;
    let mut row_offset_index = None;

    let mut physical_fields = match select {
        Select::All => {
            if dataset_schema.fields.is_empty() {
                return Ok(None);
            }
            if dataset_schema.fields.iter().any(field_has_blob) {
                return Ok(None);
            }
            dataset_schema.fields.clone()
        }
        Select::Columns(columns) => {
            let names: Vec<&str> = columns.iter().map(String::as_str).collect();
            let Some(resolved) = resolve_named_columns(dataset_schema, &names, with_row_id, opts)?
            else {
                return Ok(None);
            };
            has_row_id = resolved.has_row_id;
            has_row_addr = resolved.has_row_addr;
            row_offset_index = resolved.row_offset_index;
            resolved.fields
        }
        Select::Dynamic(pairs) => {
            if pairs.is_empty()
                || !pairs
                    .iter()
                    .all(|(alias, expr)| alias == expr && is_safe_identity_identifier(alias))
            {
                return Ok(None);
            }
            let names: Vec<&str> = pairs.iter().map(|(alias, _)| alias.as_str()).collect();
            let Some(resolved) = resolve_named_columns(dataset_schema, &names, with_row_id, opts)?
            else {
                return Ok(None);
            };
            has_row_id = resolved.has_row_id;
            has_row_addr = resolved.has_row_addr;
            row_offset_index = resolved.row_offset_index;
            resolved.fields
        }
        Select::Expr(_) => return Ok(None),
    };

    if with_row_id && !has_row_id {
        physical_fields.push(LanceField::try_from(ROW_ID_FIELD.clone())?);
        has_row_id = true;
    }
    if with_row_address && !has_row_addr {
        physical_fields.push(LanceField::try_from(ROW_ADDR_FIELD.clone())?);
    }

    let physical_schema = Arc::new(LanceSchema {
        fields: physical_fields,
        metadata: dataset_schema.metadata.clone(),
    });
    let arrow_schema = ArrowSchema::from(physical_schema.as_ref());
    let mut logical_fields: Vec<Arc<arrow_schema::Field>> = arrow_schema
        .fields()
        .iter()
        .map(|field| Arc::new(lance_json_to_arrow_json(field)))
        .collect();
    if let Some(index) = row_offset_index {
        logical_fields.insert(index, Arc::new(ROW_OFFSET_FIELD.clone()));
    }
    let output_schema: SchemaRef = Arc::new(ArrowSchema::new_with_metadata(
        logical_fields,
        arrow_schema.metadata().clone(),
    ));
    let output_names = output_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();

    Ok(Some(DirectProjection {
        physical_schema,
        output_schema,
        output_names,
        row_offset_index,
        has_row_id,
    }))
}

pub struct NamedColumns {
    fields: Vec<LanceField>,
    has_row_id: bool,
    has_row_addr: bool,
    row_offset_index: Option<usize>,
}

pub fn resolve_named_columns(
    dataset_schema: &LanceSchema,
    names: &[&str],
    with_row_id: bool,
    opts: DirectProjectionOptions,
) -> Result<Option<NamedColumns>> {
    if names.is_empty() {
        return Ok(None);
    }
    let mut seen = HashSet::with_capacity(names.len());
    let mut selected = Vec::with_capacity(names.len());
    let mut has_row_id = false;
    let mut has_row_addr = false;
    let mut row_offset_index = None;
    let mut output_pos = 0usize;

    for &col in names {
        if !seen.insert(col) {
            return Ok(None);
        }
        if col == ROW_ID {
            if opts.move_row_id_to_end && with_row_id {
                continue;
            }
            selected.push(LanceField::try_from(ROW_ID_FIELD.clone())?);
            has_row_id = true;
            output_pos += 1;
        } else if col == ROW_ADDR {
            selected.push(LanceField::try_from(ROW_ADDR_FIELD.clone())?);
            has_row_addr = true;
            output_pos += 1;
        } else if col == ROW_OFFSET {
            if !opts.allow_row_offset {
                return Ok(None);
            }
            row_offset_index = Some(output_pos);
            output_pos += 1;
        } else if col == ROW_CREATED_AT_VERSION || col == ROW_LAST_UPDATED_AT_VERSION {
            return Ok(None);
        } else {
            let Some(field) = dataset_schema.fields.iter().find(|f| f.name == col) else {
                return Ok(None);
            };
            if field_has_blob(field) {
                return Ok(None);
            }
            selected.push(field.clone());
            output_pos += 1;
        }
    }

    Ok(Some(NamedColumns {
        fields: selected,
        has_row_id,
        has_row_addr,
        row_offset_index,
    }))
}

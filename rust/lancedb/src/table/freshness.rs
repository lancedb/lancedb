// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Source-change detection for computed columns.
//!
//! A refresh fills nulls, so once a value is durable nothing recomputes it and
//! a later write to one of its inputs leaves it stale forever. The column's
//! field metadata records the definition it was computed under, a
//! per-fragment signature of the input storage it was computed from, and the
//! rows whose retained values are not current for that signature. A refresh
//! compares the stamps with the manifest and recomputes what disagrees.
//! Signatures are read from manifests, never from data.
//!
//! The map is not stored in the manifest: it is one entry per fragment per
//! column, which would dominate the manifest of a large table with many
//! computed columns. It lives in an immutable sidecar object under
//! `_computed/`, named by its content digest, and the field metadata holds
//! only the reference. The sidecar also carries row-level exceptions and the
//! accepted repair basis, so old readers reject the newer format and
//! conservatively recompute. Sidecars no retained version references are
//! removed by [`prune_sidecars`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::io::{Cursor, Read};
use std::ops::{Range, RangeInclusive};

use arrow_schema::{DataType, Schema as ArrowSchema};
use futures::{Stream, StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::refs::Ref;
use lance::dataset::transaction::{Operation, UpdateMode};
use lance::index::DatasetIndexExt;
use lance::index::frag_reuse::load_frag_reuse_index_details;
use lance_core::datatypes::{Field as LanceField, Schema as LanceSchema};
use lance_io::storage::Path;
use lance_io::storage::{Storage, uri_to_url};
use lance_table::format::{DataFile, Fragment};
use lance_table::system_index::frag_reuse::{
    FRAG_REUSE_INDEX_NAME,
    ledger::{FragReuseLedger, Mapping},
};
use roaring::{RoaringBitmap, RoaringTreemap};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::table::computed_columns::{
    DEFINITION_VERSION_META_KEY, FUNCTION_BINDINGS_META_KEY, PENDING_FILL_SIGNATURE_META_KEY,
    RECORDED_AT_VERSION_META_KEY, SOURCE_SIGNATURE_META_KEY, field_root, function_bindings,
};
use crate::{Error, Result};

/// A map recorded further back than this carries nothing through the
/// compactions since: the fragments they produced are recomputed instead.
pub const MAX_CARRY_FORWARD_VERSIONS: u64 = 1024;
pub const CARRY_FORWARD_READ_CONCURRENCY: usize = 16;

/// `{fragment id -> input signature}`.
pub type SignatureMap = BTreeMap<u32, String>;

/// Rows whose retained values are not current for the fragment signature.
///
/// `AllExcept` represents a fragment whose basis changed after a partial
/// refresh: every physical row is dirty except the offsets recorded as clean.
/// It avoids materializing a full bitmap while preserving a partially filled
/// fragment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirtyRows {
    /// The listed physical offsets are dirty.
    Rows(RoaringBitmap),
    /// Every physical offset is dirty except the listed clean offsets.
    AllExcept(RoaringBitmap),
}

impl DirtyRows {
    fn mark_dirty(&mut self, rows: &RoaringBitmap) {
        match self {
            Self::Rows(dirty) => *dirty |= rows,
            Self::AllExcept(clean) => *clean -= rows,
        }
    }

    fn mark_clean(&mut self, rows: &RoaringBitmap) {
        match self {
            Self::Rows(dirty) => *dirty -= rows,
            Self::AllExcept(clean) => *clean |= rows,
        }
    }

    fn is_explicitly_empty(&self) -> bool {
        matches!(self, Self::Rows(rows) if rows.is_empty())
    }

    /// Materialize the dirty offsets among `live_rows`.
    pub fn live_dirty_rows(&self, live_rows: &RoaringBitmap) -> RoaringBitmap {
        match self {
            Self::Rows(dirty) => dirty & live_rows,
            Self::AllExcept(clean) => live_rows - clean,
        }
    }
}

/// `{fragment id -> row-level dirty state}`. A missing fragment is clean.
pub type RowStateMap = BTreeMap<u32, DirtyRows>;

/// Physical rows whose latest Function outcome is an unresolved failure.
pub type FailureRows = BTreeMap<u32, RoaringBitmap>;

/// Evidence for rows whose latest Function outcome is known.
///
/// `known_rows` includes observed outcomes and rows known to have no failure
/// under the current signature, such as rows whose prior input basis changed.
/// `failed_rows` is the failure subset. A missing row has no failure evidence.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FailureEvidence {
    pub known_rows: FailureRows,
    pub failed_rows: FailureRows,
}

impl FailureEvidence {
    fn is_empty(&self) -> bool {
        self.known_rows.is_empty() && self.failed_rows.is_empty()
    }

    fn validate(&self) -> Result<()> {
        if self.failed_rows.iter().any(|(fragment_id, failed)| {
            !self
                .known_rows
                .get(fragment_id)
                .is_some_and(|known| failed.is_subset(known))
        }) {
            return Err(invalid(
                "failed rows are not covered by the failure evidence update".to_string(),
            ));
        }
        Ok(())
    }

    fn for_fragments(&self, fragments: &HashSet<u32>) -> Self {
        Self {
            known_rows: self
                .known_rows
                .iter()
                .filter(|(fragment_id, _)| fragments.contains(fragment_id))
                .map(|(fragment_id, rows)| (*fragment_id, rows.clone()))
                .collect(),
            failed_rows: self
                .failed_rows
                .iter()
                .filter(|(fragment_id, _)| fragments.contains(fragment_id))
                .map(|(fragment_id, rows)| (*fragment_id, rows.clone()))
                .collect(),
        }
    }
}

/// The single owning value of the freshness sidecar.
///
/// `SignatureMap` remains the public facade for callers that only need input
/// signatures. The row state and accepted basis live here so a reader can
/// never observe one half of a mixed-generation freshness record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FreshnessState {
    signatures: SignatureMap,
    row_state: RowStateMap,
    /// Physical offsets with a known current-generation failure status.
    failure_coverage: FailureRows,
    /// The failed subset of `failure_coverage`.
    failed_rows: FailureRows,
    /// Whether the decoded source used the v3 sidecar format that carries
    /// failure evidence. Older formats leave failure rows unclassified.
    failure_evidence_recorded: bool,
    basis: String,
    // A fresh identity for each begin, even when the basis and dirty rows repeat.
    intent_id: Uuid,
}

impl FreshnessState {
    fn inherit(
        &mut self,
        signatures: SignatureMap,
        mut row_state: RowStateMap,
        mut failures: FailureEvidence,
    ) {
        for (id, signature) in signatures {
            if let std::collections::btree_map::Entry::Vacant(entry) = self.signatures.entry(id) {
                entry.insert(signature);
                if let Some(rows) = row_state.remove(&id) {
                    self.row_state.insert(id, rows);
                }
                if let Some(rows) = failures.known_rows.remove(&id) {
                    self.failure_coverage.insert(id, rows);
                }
                if let Some(rows) = failures.failed_rows.remove(&id) {
                    self.failed_rows.insert(id, rows);
                }
            }
        }
    }

    fn normalize(mut self) -> Result<Self> {
        self.row_state.retain(|_, rows| !rows.is_explicitly_empty());
        self.failure_coverage.retain(|_, rows| !rows.is_empty());
        self.failed_rows.retain(|_, rows| !rows.is_empty());
        if self
            .row_state
            .keys()
            .any(|fragment_id| !self.signatures.contains_key(fragment_id))
        {
            return Err(invalid(
                "row state names a fragment without a signature".to_string(),
            ));
        }
        if self
            .failure_coverage
            .keys()
            .chain(self.failed_rows.keys())
            .any(|fragment_id| !self.signatures.contains_key(fragment_id))
        {
            return Err(invalid(
                "failure evidence names a fragment without a signature".to_string(),
            ));
        }
        if self.failed_rows.iter().any(|(fragment_id, failed)| {
            !self
                .failure_coverage
                .get(fragment_id)
                .is_some_and(|covered| failed.is_subset(covered))
        }) {
            return Err(invalid(
                "failed rows are not covered by failure evidence".to_string(),
            ));
        }
        if self
            .signatures
            .values()
            .any(|signature| !is_signature_hex(signature))
        {
            return Err(invalid(
                "freshness signature is not a 64-bit hex digest".to_string(),
            ));
        }
        if self.basis.len() > u16::MAX as usize {
            return Err(invalid("freshness basis exceeds u16 bytes".to_string()));
        }
        Ok(self)
    }

    fn invalidate_failure_evidence(&mut self, fragments: impl IntoIterator<Item = u32>) {
        for fragment_id in fragments {
            self.failure_coverage.remove(&fragment_id);
            self.failed_rows.remove(&fragment_id);
        }
    }

    fn invalidate_failure_rows(&mut self, rows: &BTreeMap<u32, RoaringBitmap>) {
        for (fragment_id, rows) in rows {
            if let Some(covered) = self.failure_coverage.get_mut(fragment_id) {
                *covered -= rows;
            }
            if self
                .failure_coverage
                .get(fragment_id)
                .is_some_and(RoaringBitmap::is_empty)
            {
                self.failure_coverage.remove(fragment_id);
            }
            if let Some(failed) = self.failed_rows.get_mut(fragment_id) {
                *failed -= rows;
            }
            if self
                .failed_rows
                .get(fragment_id)
                .is_some_and(RoaringBitmap::is_empty)
            {
                self.failed_rows.remove(fragment_id);
            }
        }
    }
}

/// Opaque accepted-basis evidence returned by [`begin_row_repair`] and required by
/// [`finish_row_repair`].
///
/// The digest identifies the unified freshness state established before
/// publication, and the selected-row bitmaps bound which rows finalization
/// may change. One accepted wave can finalize disjoint fragments together;
/// later serialized waves preserve clean rows from earlier accepted waves.
/// Each begin persists a fresh intent identity in the sidecar, so repeating
/// the same basis and rows still fences stale non-noop finalization. There is
/// no per-row lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowStateToken {
    pub basis: String,
    pub intent_digest: String,
    pub selected_rows: BTreeMap<u32, RoaringBitmap>,
}

/// Every field an input covers, keyed by column path: the field's own id
/// first, then its ancestors', because a packed file records the physical
/// column under an ancestor's id.
pub type InputFields = BTreeMap<Vec<String>, Vec<i32>>;

pub fn invalid(message: String) -> Error {
    Error::InvalidInput { message }
}

/// FNV-1a over the text, as hex. Stable across processes and versions, which
/// a signature compared against a stored one has to be.
pub fn short_hash(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

/// Digest of the definition a column is computed under.
pub fn definition_version(definition: &str) -> String {
    short_hash(definition)
}

/// The fields the named input column paths cover, children included. Paths,
/// not ids, pair one schema with another: a rewrite renumbers fields. The key
/// is the path's components, so a field named `a.b` and a nested `a` -> `b`
/// are different columns.
pub fn fields_for_paths(schema: &LanceSchema, paths: &[String]) -> Result<InputFields> {
    fn collect(field: &LanceField, path: Vec<String>, ancestors: &[i32], out: &mut InputFields) {
        let mut ids = vec![field.id];
        ids.extend_from_slice(ancestors);
        for child in &field.children {
            let mut child_path = path.clone();
            child_path.push(child.name.clone());
            collect(child, child_path, &ids, out);
        }
        out.insert(path, ids);
    }
    let mut out = InputFields::new();
    for field_path in paths {
        let parts = lance_core::datatypes::parse_field_path(field_path)?;
        let (root, rest) = parts
            .split_first()
            .ok_or_else(|| invalid("computed column input path is empty".to_string()))?;
        let mut field = schema
            .field(root)
            .ok_or_else(|| invalid(format!("unknown computed column input '{field_path}'")))?;
        let mut ancestors = Vec::new();
        for name in rest {
            ancestors.insert(0, field.id);
            field = field
                .children
                .iter()
                .find(|child| child.name == *name)
                .ok_or_else(|| invalid(format!("unknown computed column input '{field_path}'")))?;
        }
        collect(field, parts, &ancestors, &mut out);
    }
    Ok(out)
}

/// Where one field's values come from in a fragment: the files and physical
/// columns storing it, and the overlays overriding cells of it, newest last
/// with the physical column and the cells each covers. A file stores the
/// field under its own id or, packed, under an ancestor's; `ids` is the
/// field's id followed by its ancestors'. Object identity is the resolved
/// location and path (see [`Bases`]); field ids are left out, since a
/// sibling column's rewrite re-labels them without touching a value.
#[derive(Debug, PartialEq, Eq)]
pub struct InputBasis {
    files: Vec<(String, String, i32)>,
    overlays: Vec<(String, String, i32, RoaringBitmap, u64)>,
}

/// Where each storage base's data lives, as the store resolves it. A file
/// signs the same on the table that wrote it and on a branch or shallow
/// clone reading it through a base, while files under different bases
/// stay distinct.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bases {
    own: String,
    registered: HashMap<u32, String>,
}

impl Bases {
    pub fn of(dataset: &Dataset) -> Result<Self> {
        let registered = dataset
            .manifest()
            .base_paths
            .values()
            .map(|base| Ok((base.id, location(&base.path, base.is_dataset_root)?)))
            .collect::<Result<_>>()?;
        Ok(Self {
            own: location(dataset.uri(), true)?,
            registered,
        })
    }

    fn location(&self, base_id: Option<u32>) -> Result<&str> {
        match base_id {
            None => Ok(&self.own),
            Some(id) => self
                .registered
                .get(&id)
                .map(String::as_str)
                .ok_or_else(|| invalid(format!("base path id {id} not found"))),
        }
    }
}

/// `uri` as its store resolves it, with the data directory under a dataset
/// root. The query part only selects a commit handler, so it is left out.
pub fn location(uri: &str, is_dataset_root: bool) -> Result<String> {
    let url = uri_to_url(uri)?;
    let mut location = url[..url::Position::BeforeQuery]
        .trim_end_matches('/')
        .to_string();
    if is_dataset_root {
        location.push_str("/data");
    }
    Ok(location)
}

pub fn input_basis(bases: &Bases, metadata: &Fragment, ids: &[i32]) -> Result<InputBasis> {
    let column_of = |file: &DataFile| {
        file.fields
            .iter()
            .position(|id| ids.contains(id))
            .map(|pos| (pos, file.column_indices.get(pos).copied().unwrap_or(-1)))
    };
    let mut files = Vec::new();
    for file in &metadata.files {
        if let Some((_, column)) = column_of(file) {
            files.push((
                bases.location(file.base_id)?.to_string(),
                file.path.clone(),
                column,
            ));
        }
    }
    let mut overlays = Vec::new();
    for overlay in &metadata.overlays {
        let Some((pos, column)) = column_of(&overlay.data_file) else {
            continue;
        };
        overlays.push((
            bases.location(overlay.data_file.base_id)?.to_string(),
            overlay.data_file.path.clone(),
            column,
            overlay.coverage_for_field(pos)?.as_ref().clone(),
            overlay.committed_version,
        ));
    }
    Ok(InputBasis { files, overlays })
}

/// Identity of the input data a fragment currently holds: per input field,
/// its storage basis. Deletions are left out: a deleted row is never
/// computed, and the rows that stay keep their values. Physical identity,
/// not content, so a rewrite that preserves values still reads as a change;
/// compaction is followed separately.
pub fn fragment_input_signature(
    bases: &Bases,
    fragment: &Fragment,
    inputs: &InputFields,
) -> Result<String> {
    let mut parts = Vec::new();
    for (path, ids) in inputs {
        let basis = input_basis(bases, fragment, ids)?;
        parts.push(format!("{}={basis:?}", path.join(".")));
    }
    Ok(short_hash(&parts.join("|")))
}

pub fn signature_of(
    dataset: &Dataset,
    fragment_id: u32,
    inputs: &InputFields,
) -> Result<Option<String>> {
    let bases = Bases::of(dataset)?;
    dataset
        .get_fragment(fragment_id as usize)
        .map(|fragment| fragment_input_signature(&bases, fragment.metadata(), inputs))
        .transpose()
}

/// Signatures for `fragment_ids` as `dataset` currently holds them.
pub fn signatures_for(
    dataset: &Dataset,
    fragment_ids: &[u32],
    inputs: &InputFields,
) -> Result<SignatureMap> {
    let wanted: HashSet<u32> = fragment_ids.iter().copied().collect();
    let bases = Bases::of(dataset)?;
    dataset
        .get_fragments()
        .iter()
        .filter(|fragment| wanted.contains(&(fragment.id() as u32)))
        .map(|fragment| {
            Ok((
                fragment.id() as u32,
                fragment_input_signature(&bases, fragment.metadata(), inputs)?,
            ))
        })
        .collect()
}

pub fn field_meta(dataset: &Dataset, column: &str, key: &str) -> Option<String> {
    dataset
        .schema()
        .field(column)
        .and_then(|field| field.metadata.get(key))
        .cloned()
}

/// What the column's stored map says. The three cases are distinct and the
/// callers act differently on each: see [`staleness_against`].
#[derive(Debug)]
pub enum StoredSignatures {
    /// No map has ever been written for this column.
    Absent,
    Present(SignatureMap),
    /// A map exists but cannot be read.
    Unreadable,
}

/// What the column's stored row-level state says.
#[derive(Debug, PartialEq, Eq)]
pub enum StoredRowStates {
    /// No row-level state has been written; every live value is clean.
    Absent,
    /// Explicit dirty state for the fragments named in the map.
    Present(RowStateMap),
    /// The owning freshness sidecar cannot be read.
    Unreadable,
}

/// Directory of freshness sidecars, under the dataset root.
pub const SIDECAR_DIR: &str = "_computed";
/// Metadata value prefix referencing a sidecar by its content digest.
pub const SIDECAR_REF: &str = "sidecar:";
pub const SIDECAR_MAGIC: &[u8; 4] = b"CSIG";
pub const SIDECAR_FORMAT_V1: u8 = 1;
pub const SIDECAR_FORMAT_V2: u8 = 2;
pub const SIDECAR_FORMAT: u8 = 3;
/// How long an unreferenced sidecar is presumed to be a stamp in flight:
/// lance's own threshold for unverified files, independent of how much
/// version history a cleanup keeps.
pub const SIDECAR_UNVERIFIED_THRESHOLD_DAYS: i64 = 7;

/// The table's root: one `_computed/` per table, shared by main and its
/// branches, so a branch reads the stamps it was taken with.
pub fn dataset_root(dataset: &Dataset) -> Result<Path> {
    Ok(dataset.branch_location().find_main()?.path)
}

#[cfg(test)]
pub fn sidecar_path(dataset: &Dataset, digest: &str) -> Result<Path> {
    computed_path(dataset, &format!("{digest}.sig"))
}

pub fn computed_path(dataset: &Dataset, filename: &str) -> Result<Path> {
    Ok(dataset_root(dataset)?.join(SIDECAR_DIR).join(filename))
}

pub(super) fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn is_signature_hex(value: &str) -> bool {
    value.len() == 16 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
pub fn encode_legacy_sidecar(map: &SignatureMap) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(9 + map.len() * 12);
    bytes.extend_from_slice(SIDECAR_MAGIC);
    bytes.push(SIDECAR_FORMAT_V1);
    bytes.extend_from_slice(
        &u32::try_from(map.len())
            .map_err(|_| invalid("too many fragments for a signature sidecar".to_string()))?
            .to_le_bytes(),
    );
    for (fragment_id, signature) in map {
        let hash = u64::from_str_radix(signature, 16).map_err(|_| {
            invalid(format!(
                "signature '{signature}' is not a 64-bit hex digest"
            ))
        })?;
        bytes.extend_from_slice(&fragment_id.to_le_bytes());
        bytes.extend_from_slice(&hash.to_le_bytes());
    }
    Ok(bytes)
}

#[cfg(test)]
pub fn encode_v2_sidecar(state: &FreshnessState) -> Result<Vec<u8>> {
    let state = state.clone().normalize()?;
    let basis_len = u16::try_from(state.basis.len())
        .map_err(|_| invalid("freshness basis exceeds u16 bytes".to_string()))?;
    let fragment_count = u32::try_from(state.signatures.len())
        .map_err(|_| invalid("too many fragments for a freshness sidecar".to_string()))?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(SIDECAR_MAGIC);
    bytes.push(SIDECAR_FORMAT_V2);
    bytes.extend_from_slice(state.intent_id.as_bytes());
    bytes.extend_from_slice(&basis_len.to_le_bytes());
    bytes.extend_from_slice(state.basis.as_bytes());
    bytes.extend_from_slice(&fragment_count.to_le_bytes());
    for (fragment_id, signature) in &state.signatures {
        let hash = u64::from_str_radix(signature, 16).map_err(|_| {
            invalid(format!(
                "signature '{signature}' is not a 64-bit hex digest"
            ))
        })?;
        let rows = state
            .row_state
            .get(fragment_id)
            .cloned()
            .unwrap_or_else(|| DirtyRows::Rows(RoaringBitmap::new()));
        let (kind, bitmap) = match rows {
            DirtyRows::Rows(bitmap) => (0u8, bitmap),
            DirtyRows::AllExcept(clean) => (1u8, clean),
        };
        bytes.extend_from_slice(&fragment_id.to_le_bytes());
        bytes.extend_from_slice(&hash.to_le_bytes());
        bytes.push(kind);
        encode_bitmap(&mut bytes, Some(&bitmap))?;
    }
    Ok(bytes)
}

pub fn encode_bitmap(bytes: &mut Vec<u8>, bitmap: Option<&RoaringBitmap>) -> Result<()> {
    let Some(bitmap) = bitmap.filter(|bitmap| !bitmap.is_empty()) else {
        bytes.extend_from_slice(&0u32.to_le_bytes());
        return Ok(());
    };
    let mut encoded = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut encoded)
        .map_err(|error| invalid(format!("encoding freshness bitmap: {error}")))?;
    let bitmap_len = u32::try_from(encoded.len())
        .map_err(|_| invalid("freshness bitmap exceeds u32 bytes".to_string()))?;
    bytes.extend_from_slice(&bitmap_len.to_le_bytes());
    bytes.extend_from_slice(&encoded);
    Ok(())
}

pub fn decode_bitmap(
    cursor: &mut Cursor<&[u8]>,
    malformed: &impl Fn() -> Error,
) -> Result<Option<RoaringBitmap>> {
    let mut bitmap_len = [0u8; 4];
    cursor
        .read_exact(&mut bitmap_len)
        .map_err(|_| malformed())?;
    let bitmap_len = u32::from_le_bytes(bitmap_len) as usize;
    if bitmap_len == 0 {
        return Ok(None);
    }
    let mut encoded = vec![0u8; bitmap_len];
    cursor.read_exact(&mut encoded).map_err(|_| malformed())?;
    let mut bitmap_reader = Cursor::new(encoded.as_slice());
    let bitmap = RoaringBitmap::deserialize_from(&mut bitmap_reader).map_err(|_| malformed())?;
    if bitmap_reader.position() != bitmap_len as u64 {
        return Err(malformed());
    }
    Ok(Some(bitmap))
}

/// `CSIG`, format byte, 16-byte intent UUID, basis, entry count, then for each fragment its id,
/// 8-byte signature, dirty-row mode and serialized bitmap. Format 3 appends
/// failure-coverage and failed-row bitmaps. All integers are little-endian.
/// Format 1 remains readable as clean row state.
pub fn encode_sidecar(state: &FreshnessState) -> Result<Vec<u8>> {
    let state = state.clone().normalize()?;
    let basis_len = u16::try_from(state.basis.len())
        .map_err(|_| invalid("freshness basis exceeds u16 bytes".to_string()))?;
    let fragment_count = u32::try_from(state.signatures.len())
        .map_err(|_| invalid("too many fragments for a freshness sidecar".to_string()))?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(SIDECAR_MAGIC);
    bytes.push(SIDECAR_FORMAT);
    bytes.extend_from_slice(state.intent_id.as_bytes());
    bytes.extend_from_slice(&basis_len.to_le_bytes());
    bytes.extend_from_slice(state.basis.as_bytes());
    bytes.extend_from_slice(&fragment_count.to_le_bytes());
    for (fragment_id, signature) in &state.signatures {
        let hash = u64::from_str_radix(signature, 16).map_err(|_| {
            invalid(format!(
                "signature '{signature}' is not a 64-bit hex digest"
            ))
        })?;
        let rows = state
            .row_state
            .get(fragment_id)
            .cloned()
            .unwrap_or_else(|| DirtyRows::Rows(RoaringBitmap::new()));
        let (kind, bitmap) = match rows {
            DirtyRows::Rows(bitmap) => (0u8, bitmap),
            DirtyRows::AllExcept(clean) => (1u8, clean),
        };
        bytes.extend_from_slice(&fragment_id.to_le_bytes());
        bytes.extend_from_slice(&hash.to_le_bytes());
        bytes.push(kind);
        encode_bitmap(&mut bytes, Some(&bitmap))?;
        encode_bitmap(&mut bytes, state.failure_coverage.get(fragment_id))?;
        encode_bitmap(&mut bytes, state.failed_rows.get(fragment_id))?;
    }
    Ok(bytes)
}

pub fn decode_legacy_sidecar(bytes: &[u8]) -> Result<FreshnessState> {
    let malformed = || invalid("signature sidecar is malformed".to_string());
    if bytes.len() < 9 || &bytes[..4] != SIDECAR_MAGIC || bytes[4] != SIDECAR_FORMAT_V1 {
        return Err(malformed());
    }
    let count = u32::from_le_bytes(bytes[5..9].try_into().map_err(|_| malformed())?) as usize;
    let body = &bytes[9..];
    if body.len() != count * 12 {
        return Err(malformed());
    }
    let signatures = body
        .as_chunks::<12>()
        .0
        .iter()
        .map(|entry| {
            let fragment_id = u32::from_le_bytes(entry[..4].try_into().unwrap());
            let hash = u64::from_le_bytes(entry[4..].try_into().unwrap());
            (fragment_id, format!("{hash:016x}"))
        })
        .collect();
    Ok(FreshnessState {
        signatures,
        ..Default::default()
    })
}

pub fn decode_sidecar(bytes: &[u8]) -> Result<FreshnessState> {
    if bytes.len() >= 5 && &bytes[..4] == SIDECAR_MAGIC && bytes[4] == SIDECAR_FORMAT_V1 {
        return decode_legacy_sidecar(bytes);
    }
    let malformed = || invalid("freshness sidecar is malformed".to_string());
    let mut cursor = Cursor::new(bytes);
    let mut magic = [0u8; 4];
    cursor.read_exact(&mut magic).map_err(|_| malformed())?;
    let mut format = [0u8; 1];
    cursor.read_exact(&mut format).map_err(|_| malformed())?;
    if &magic != SIDECAR_MAGIC || !matches!(format[0], SIDECAR_FORMAT_V2 | SIDECAR_FORMAT) {
        return Err(malformed());
    }
    let mut intent_id = [0u8; 16];
    cursor.read_exact(&mut intent_id).map_err(|_| malformed())?;
    let mut basis_len = [0u8; 2];
    cursor.read_exact(&mut basis_len).map_err(|_| malformed())?;
    let mut basis = vec![0u8; u16::from_le_bytes(basis_len) as usize];
    cursor.read_exact(&mut basis).map_err(|_| malformed())?;
    let basis = String::from_utf8(basis).map_err(|_| malformed())?;
    let mut count = [0u8; 4];
    cursor.read_exact(&mut count).map_err(|_| malformed())?;
    let count = u32::from_le_bytes(count) as usize;
    let mut state = FreshnessState {
        basis,
        intent_id: Uuid::from_bytes(intent_id),
        failure_evidence_recorded: format[0] == SIDECAR_FORMAT,
        ..Default::default()
    };
    for _ in 0..count {
        let mut fragment_id = [0u8; 4];
        cursor
            .read_exact(&mut fragment_id)
            .map_err(|_| malformed())?;
        let fragment_id = u32::from_le_bytes(fragment_id);
        let mut signature = [0u8; 8];
        cursor.read_exact(&mut signature).map_err(|_| malformed())?;
        let mut kind = [0u8; 1];
        cursor.read_exact(&mut kind).map_err(|_| malformed())?;
        let bitmap = decode_bitmap(&mut cursor, &malformed)?.unwrap_or_default();
        let dirty = match kind[0] {
            0 => DirtyRows::Rows(bitmap),
            1 => DirtyRows::AllExcept(bitmap),
            _ => return Err(malformed()),
        };
        if state.signatures.contains_key(&fragment_id) {
            return Err(malformed());
        }
        state.signatures.insert(
            fragment_id,
            format!("{:016x}", u64::from_le_bytes(signature)),
        );
        if !dirty.is_explicitly_empty() {
            state.row_state.insert(fragment_id, dirty);
        }
        if format[0] == SIDECAR_FORMAT {
            if let Some(covered) = decode_bitmap(&mut cursor, &malformed)? {
                state.failure_coverage.insert(fragment_id, covered);
            }
            if let Some(failed) = decode_bitmap(&mut cursor, &malformed)? {
                state.failed_rows.insert(fragment_id, failed);
            }
        }
    }
    if cursor.position() != bytes.len() as u64 {
        return Err(malformed());
    }
    state.normalize()
}

pub fn digest_of(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

async fn store(dataset: &Dataset) -> Result<std::sync::Arc<Storage>> {
    Ok(dataset.storage(None).await?)
}

/// Write `state` as a sidecar and return the metadata value referencing it.
/// The object is named by its digest, so two columns with the same state
/// share one object and a rewrite is idempotent.
async fn write_sidecar(dataset: &Dataset, state: &FreshnessState) -> Result<String> {
    write_sidecar_bytes(dataset, encode_sidecar(state)?).await
}

async fn write_sidecar_bytes(dataset: &Dataset, bytes: Vec<u8>) -> Result<String> {
    let digest = write_computed_object(dataset, &bytes, "sig").await?;
    Ok(format!("{SIDECAR_REF}{digest}"))
}

pub(super) async fn write_computed_object(
    dataset: &Dataset,
    bytes: &[u8],
    extension: &str,
) -> Result<String> {
    let digest = digest_of(bytes);
    let path = computed_path(dataset, &format!("{digest}.{extension}"))?;
    store(dataset).await?.put(&path, bytes).await?;
    Ok(digest)
}

/// A sidecar is read from the table's own directory, then through the bases a
/// shallow clone reads its data from, where the source stamped it. A copy
/// found through a base is put in the table's own directory so it outlives
/// the source's pruning; a failed copy only costs the next lookup.
pub(super) async fn read_computed_object(
    dataset: &Dataset,
    digest: &str,
    extension: &str,
) -> Result<bytes::Bytes> {
    if !is_sha256_hex(digest) {
        return Err(invalid("invalid computed sidecar digest".into()));
    }
    let filename = format!("{digest}.{extension}");
    let own = computed_path(dataset, &filename)?;
    let store = store(dataset).await?;
    let bytes = match store.read_one_all(&own).await {
        Ok(bytes) => bytes,
        Err(lance_io::storage::Error::NotFound { .. }) => {
            let bytes = read_sidecar_through_bases(dataset, &filename).await?;
            if let Err(error) = store.put(&own, &bytes).await {
                log::warn!(
                    "computed column sidecar {filename} could not be copied to {own}: {error}"
                );
            }
            bytes
        }
        Err(error) => return Err(error.into()),
    };
    if digest_of(&bytes) != digest {
        return Err(invalid(format!(
            "computed sidecar {filename} does not match its digest"
        )));
    }
    Ok(bytes)
}

async fn read_sidecar(dataset: &Dataset, digest: &str) -> Result<FreshnessState> {
    decode_sidecar(&read_computed_object(dataset, digest, "sig").await?)
}

async fn read_sidecar_through_bases(dataset: &Dataset, filename: &str) -> Result<bytes::Bytes> {
    let registry = dataset.session().store_registry();
    for base in dataset.manifest().base_paths.values() {
        if !base.is_dataset_root {
            continue;
        }
        let path = base.extract_path(registry.clone())?;
        // A base cloned from a branch is named after it and sits at
        // `<root>/tree/<branch>`; the stamps are at that root.
        let below_root = base
            .name
            .as_deref()
            .map_or(0, |branch| 1 + branch.split('/').count());
        let count = path.parts().count();
        let root = Path::from_iter(path.parts().take(count.saturating_sub(below_root)));
        let location = root.join(SIDECAR_DIR).join(filename);
        match dataset
            .storage(Some(base.id))
            .await?
            .read_one_all(&location)
            .await
        {
            Ok(bytes) => return Ok(bytes),
            Err(lance_io::storage::Error::NotFound { .. }) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(invalid(format!(
        "computed sidecar {filename} is in neither the table's directory nor a base's"
    )))
}

/// Remove freshness and provenance sidecars that no retained version references,
/// the counterpart of lance's version cleanup for `_computed/`, with the
/// same protection for objects still being published: a sidecar is put
/// before the commit that references it, so one younger than
/// [`SIDECAR_UNVERIFIED_THRESHOLD_DAYS`] is left alone unless
/// `delete_unverified`. Returns how many were removed.
pub async fn prune_sidecars(dataset: &Dataset, delete_unverified: bool) -> Result<usize> {
    // The directory serves main and every branch, so the references are
    // collected across all of them whichever handle prunes.
    let main;
    let dataset = if dataset.manifest().branch.is_some() {
        main = dataset.checkout_version(Ref::Version(None, None)).await?;
        &main
    } else {
        dataset
    };
    let store = store(dataset).await?;
    let dir = dataset_root(dataset)?.join(SIDECAR_DIR);
    let unmodified_since = (!delete_unverified)
        .then(|| chrono::Utc::now() - chrono::Duration::days(SIDECAR_UNVERIFIED_THRESHOLD_DAYS));
    let present: Vec<String> = match store
        .read_dir_all(&dir, unmodified_since)
        .try_collect::<Vec<_>>()
        .await
    {
        Ok(objects) => objects
            .into_iter()
            .filter_map(|object| {
                object
                    .location
                    .filename()
                    .filter(|name| name.ends_with(".sig") || name.ends_with(".prov"))
                    .map(str::to_string)
            })
            .collect(),
        Err(_) => return Ok(0),
    };
    if present.is_empty() {
        return Ok(0);
    }
    let mut referenced = HashSet::new();
    referenced_objects(dataset, &mut referenced).await?;
    for branch in dataset.list_branches().await?.keys() {
        referenced_objects(&dataset.checkout_branch(branch).await?, &mut referenced).await?;
    }
    let mut removed = 0;
    for filename in present {
        if !referenced.contains(&filename) {
            store.delete(&computed_path(dataset, &filename)?).await?;
            removed += 1;
        }
    }
    Ok(removed)
}

/// The sidecars every retained version of `dataset` references.
async fn referenced_objects(dataset: &Dataset, into: &mut HashSet<String>) -> Result<()> {
    for version in dataset.versions().await? {
        let at = dataset.checkout_version(version.version).await?;
        for field in at.schema().fields_pre_order() {
            for key in [SOURCE_SIGNATURE_META_KEY, PENDING_FILL_SIGNATURE_META_KEY] {
                if let Some(digest) = field
                    .metadata
                    .get(key)
                    .and_then(|value| value.strip_prefix(SIDECAR_REF))
                {
                    into.insert(format!("{digest}.sig"));
                }
            }
            if let Some(reference) = field.metadata.get(super::function_provenance::METADATA_KEY) {
                super::function_provenance::mark_referenced(&at, reference, into).await?;
            }
        }
    }
    Ok(())
}

pub enum StoredFreshnessState {
    Absent,
    Present {
        state: FreshnessState,
        digest: Option<String>,
    },
    Unreadable,
}

async fn load_freshness_state(
    dataset: &Dataset,
    column: &str,
) -> Result<Option<(FreshnessState, Option<String>)>> {
    let Some(encoded) = field_meta(dataset, column, SOURCE_SIGNATURE_META_KEY) else {
        return Ok(None);
    };
    // Inline JSON is the declaration's empty seed and the pre-sidecar form.
    let read = match encoded.strip_prefix(SIDECAR_REF) {
        Some(digest) => (
            read_sidecar(dataset, digest).await,
            Some(digest.to_string()),
        ),
        None => (
            serde_json::from_str::<SignatureMap>(&encoded)
                .map(|signatures| FreshnessState {
                    signatures,
                    ..Default::default()
                })
                .map_err(|e| invalid(e.to_string())),
            None,
        ),
    };
    let (state, digest) = read;
    Ok(Some((state?, digest)))
}

async fn stored_freshness_state(dataset: &Dataset, column: &str) -> StoredFreshnessState {
    match load_freshness_state(dataset, column).await {
        Ok(Some((state, digest))) => StoredFreshnessState::Present { state, digest },
        Ok(None) => StoredFreshnessState::Absent,
        Err(error) => {
            log::warn!(
                "computed column '{column}' freshness state is unreadable ({error}); every fragment will be recomputed"
            );
            StoredFreshnessState::Unreadable
        }
    }
}

/// Read the column's stored signature map through the versioned freshness
/// state. An unreadable sidecar remains a distinct fail-closed state.
pub async fn stored_signatures(dataset: &Dataset, column: &str) -> StoredSignatures {
    match stored_freshness_state(dataset, column).await {
        StoredFreshnessState::Absent => StoredSignatures::Absent,
        StoredFreshnessState::Present { state, .. } => StoredSignatures::Present(state.signatures),
        StoredFreshnessState::Unreadable => StoredSignatures::Unreadable,
    }
}

/// Read the explicit row-level dirty state associated with the column's
/// current signature map.
pub async fn stored_row_states(dataset: &Dataset, column: &str) -> StoredRowStates {
    match stored_freshness_state(dataset, column).await {
        StoredFreshnessState::Absent => StoredRowStates::Absent,
        StoredFreshnessState::Present { state, .. } => StoredRowStates::Present(state.row_state),
        StoredFreshnessState::Unreadable => StoredRowStates::Unreadable,
    }
}

/// What a refresh must recompute beyond the null rows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StalenessPlan {
    /// The definition changed, so every row is stale whatever its signature.
    pub recompute_all: bool,
    /// Fragments whose inputs moved since they were computed, or that were
    /// never recorded.
    pub dirty: HashSet<u32>,
    /// Current-signature fragments with only some rows dirty.
    pub row_dirty: RowStateMap,
    /// Retained values are current, but unassigned inserted rows need filling.
    /// These signatures become completed stamps only after a full null-fill.
    #[serde(default)]
    pub pending_fill: SignatureMap,
    /// Output fragments whose current signature was established by a rewrite.
    /// The seal records these signatures together with any entries in `row_dirty`.
    pub inherited: SignatureMap,
}

impl StalenessPlan {
    pub fn is_dirty(&self, fragment_id: u32) -> bool {
        self.recompute_all || self.dirty.contains(&fragment_id)
    }

    /// Whether any retained row in the fragment is known to be non-current.
    pub fn has_dirty_rows(&self, fragment_id: u32) -> bool {
        !self.recompute_all
            && self
                .row_dirty
                .get(&fragment_id)
                .is_some_and(|rows| !rows.is_explicitly_empty())
    }

    /// Whether the fragment requires any recomputation, whole or row-level.
    pub fn needs_recompute(&self, fragment_id: u32) -> bool {
        self.is_dirty(fragment_id) || self.has_dirty_rows(fragment_id)
    }
}

/// Strict, internally consistent evidence for a Function-column status read.
///
/// Unlike [`staleness_against`], this value never converts an unreadable
/// sidecar into a conservative recompute plan. Failure coverage may be
/// partial: the caller combines it with live-row freshness and value evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrictFreshness {
    /// No freshness certificate is recorded on this dataset version.
    ///
    /// This does not prove that no refresh was ever attempted; older failed
    /// attempts may be untracked. Assignment and value evidence still decide
    /// stale versus never computed.
    Absent,
    /// The sidecar predates failure evidence. Its staleness plan is still
    /// usable; row classification may use freshness, values, and assignment
    /// evidence outside this sidecar.
    Uncertified { staleness: StalenessPlan },
    /// Exact staleness and current-generation failed rows.
    Certified {
        staleness: StalenessPlan,
        failures: FailureEvidence,
    },
}

pub fn incomplete_certificate(column: &str, reason: impl fmt::Display) -> Error {
    Error::Runtime {
        message: format!(
            "computed column '{column}' has no complete freshness certificate: {reason}"
        ),
    }
}

/// Changes that can carry freshness through the retained history.
pub enum Step {
    Append,
    Compaction {
        after: Box<Dataset>,
        groups: Vec<Rewrite>,
    },
}

pub struct Rewrite {
    consumed: Vec<u32>,
    produced: Vec<u32>,
    ordered: bool,
}

impl Rewrite {
    fn matches(
        &self,
        consumed: impl Iterator<Item = u64>,
        produced: impl Iterator<Item = u64>,
    ) -> bool {
        consumed.eq(self.consumed.iter().copied().map(u64::from))
            && produced.eq(self.produced.iter().copied().map(u64::from))
    }
}

/// Only ordered mappings belonging to this rewrite can establish row order.
/// The transaction does not serialize its FRI entry, so read the entry from
/// the rewrite's own manifest, before any later trim.
async fn read_rewrite_order(after: &Dataset, rewrites: &mut [Rewrite]) -> Result<()> {
    let Some(index) = after.load_index_by_name(FRAG_REUSE_INDEX_NAME).await? else {
        return Ok(());
    };
    match index.index_version {
        0 => {
            let details = load_frag_reuse_index_details(after, &index).await?;
            for rewrite in rewrites {
                rewrite.ordered = details
                    .versions
                    .iter()
                    .flat_map(|version| &version.groups)
                    .any(|group| {
                        rewrite.matches(
                            group.old_frags.iter().map(|frag| frag.id),
                            group.new_frags.iter().map(|frag| frag.id),
                        )
                    });
            }
        }
        1 => {
            let Some(details) = index.index_details.as_ref() else {
                return Ok(());
            };
            let ledger = if index.base_id.is_none() {
                let base = after.indices_dir().join(index.uuid.to_string());
                FragReuseLedger::decode(index.index_version, details, |file| async move {
                    let end = file.offset.checked_add(file.size).ok_or_else(|| {
                        lance_core::Error::corrupt_file_named(
                            "FRI details",
                            "external FRI range overflow",
                        )
                    })?;
                    let path = base.join(file.path.as_str());
                    Ok(after
                        .storage(None)
                        .await?
                        .open(&path)
                        .await?
                        .get_range_u64(file.offset..end)
                        .await?)
                })
                .await?
            } else if let Some(ledger) =
                FragReuseLedger::decode_inline(index.index_version, details)?
            {
                ledger
            } else {
                // An external ledger at another base is not evidence here.
                return Ok(());
            };
            for rewrite in rewrites {
                let transition = rewrite
                    .produced
                    .first()
                    .and_then(|id| ledger.producer(*id))
                    .map(|position| &ledger.transitions()[position]);
                rewrite.ordered = transition.is_some_and(|transition| {
                    matches!(transition.mapping(), Mapping::OrderedCompaction(_))
                        && rewrite.matches(
                            transition.sources().iter().map(|frag| frag.id),
                            transition.destinations().iter().map(|frag| frag.id),
                        )
                });
            }
        }
        _ => {}
    }
    Ok(())
}

/// A compaction transaction can name new fragments before their IDs are
/// assigned. Resolve the committed IDs by the identity of their data files.
async fn step_at(dataset: &Dataset, version: u64) -> Result<Option<Step>> {
    let Some(transaction) = retained(dataset.read_transaction_by_version(version).await)?.flatten()
    else {
        return Ok(None);
    };
    let groups = match &transaction.operation {
        Operation::Append { .. } => return Ok(Some(Step::Append)),
        Operation::Rewrite { groups, .. } => groups,
        _ => return Ok(None),
    };
    let Some(after) = retained(dataset.checkout_version(version).await)? else {
        return Ok(None);
    };
    let bases = Bases::of(&after)?;
    let identity = |file: &DataFile| -> Result<(String, String)> {
        Ok((bases.location(file.base_id)?.to_string(), file.path.clone()))
    };
    let mut by_file = BTreeMap::new();
    for fragment in after.get_fragments() {
        for file in &fragment.metadata().files {
            by_file.insert(identity(file)?, fragment.id() as u32);
        }
    }
    let mut rewrites = Vec::with_capacity(groups.len());
    for group in groups {
        let mut produced = Vec::with_capacity(group.new_fragments.len());
        for fragment in &group.new_fragments {
            let mut found = None;
            for file in &fragment.files {
                if let Some(id) = by_file.get(&identity(file)?) {
                    found = Some(*id);
                    break;
                }
            }
            produced.push(found.ok_or_else(|| {
                invalid(format!(
                    "a fragment added in version {version} is not in that version's manifest"
                ))
            })?);
        }
        rewrites.push(Rewrite {
            consumed: group
                .old_fragments
                .iter()
                .map(|fragment| fragment.id as u32)
                .collect(),
            produced,
            ordered: false,
        });
    }
    read_rewrite_order(&after, &mut rewrites).await?;
    Ok(Some(Step::Compaction {
        after: Box::new(after),
        groups: rewrites,
    }))
}

/// Whether `version` is a compaction that left every row at the same scan
/// position. Anything that cannot be confirmed counts as a change.
///
/// Only `version` is read, so the one before it may already be cleaned up.
pub(crate) async fn compaction_keeps_row_order(dataset: &Dataset, version: u64) -> Result<bool> {
    let Some(Step::Compaction { after, groups }) = step_at(dataset, version).await? else {
        return Ok(false);
    };
    // Only a version 1 fragment reuse index can record a stable partition,
    // which moves rows between the fragments of one group.
    let may_be_partitioned = after
        .load_index_by_name(FRAG_REUSE_INDEX_NAME)
        .await?
        .is_some_and(|index| index.index_version > 0);
    if may_be_partitioned && groups.iter().any(|group| !group.ordered) {
        return Ok(false);
    }
    let fragments: Vec<u32> = after
        .get_fragments()
        .iter()
        .map(|fragment| fragment.id() as u32)
        .collect();
    Ok(keeps_fragment_order(&fragments, &groups))
}

/// Whether each group's new fragments sit where its old ones were.
///
/// A manifest lists its fragments by ID and a rewritten fragment gets a new,
/// higher ID, so rewriting a fragment moves its rows behind every later
/// fragment that was left alone. Groups get their IDs in the order their tasks
/// finish, so they can also swap places with each other.
pub fn keeps_fragment_order(after: &[u32], groups: &[Rewrite]) -> bool {
    let produced: HashSet<u32> = groups
        .iter()
        .flat_map(|group| group.produced.iter().copied())
        .collect();
    let mut before: Vec<u32> = after
        .iter()
        .copied()
        .filter(|id| !produced.contains(id))
        .chain(
            groups
                .iter()
                .flat_map(|group| group.consumed.iter().copied()),
        )
        .collect();
    before.sort_unstable();
    let by_first_consumed: HashMap<u32, &Rewrite> = groups
        .iter()
        .filter_map(|group| Some((*group.consumed.first()?, group)))
        .collect();

    let mut same_order = Vec::with_capacity(after.len());
    let mut rest = before.as_slice();
    while let [first, others @ ..] = rest {
        if let Some(group) = by_first_consumed.get(first) {
            let Some(others) = rest.strip_prefix(group.consumed.as_slice()) else {
                return false;
            };
            same_order.extend_from_slice(&group.produced);
            rest = others;
        } else {
            same_order.push(*first);
            rest = others;
        }
    }
    same_order == after
}

pub fn retained<T>(read: lance_core::Result<T>) -> Result<Option<T>> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(lance_core::Error::DatasetNotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The window can prefetch while replay still applies steps in version order.
pub fn buffered_history<T, F: Future<Output = T>>(
    versions: RangeInclusive<u64>,
    read: impl FnMut(u64) -> F,
) -> impl Stream<Item = T> {
    stream::iter(versions)
        .map(read)
        .buffered(CARRY_FORWARD_READ_CONCURRENCY)
}

/// Historical manifests loaded during replay, including snapshots that cleanup
/// removed before this read.
pub struct Manifests<'a> {
    dataset: &'a Dataset,
    loaded: BTreeMap<u64, Option<Dataset>>,
}

impl Manifests<'_> {
    async fn at(&mut self, version: u64) -> Result<Option<&Dataset>> {
        if let std::collections::btree_map::Entry::Vacant(entry) = self.loaded.entry(version) {
            entry.insert(retained(self.dataset.checkout_version(version).await)?);
        }
        Ok(self.loaded[&version].as_ref())
    }
}

/// Appended rows with no published value still need the normal fill scan.
/// Check the source directly, before its offsets disappear in a compaction.
async fn appended_unfilled(
    manifests: &mut Manifests<'_>,
    appends: &[u64],
    fragment_id: u32,
    current: &str,
    before: &Dataset,
    column: &str,
    inputs: &InputFields,
) -> Result<bool> {
    for &version in appends.iter().rev() {
        let Some(at) = manifests.at(version).await? else {
            return Ok(false);
        };
        let Some(born) = signature_of(at, fragment_id, inputs)? else {
            continue;
        };
        let Some(previous) = manifests.at(version - 1).await? else {
            return Ok(false);
        };
        if previous.get_fragment(fragment_id as usize).is_some() {
            continue;
        }
        if born != current {
            return Ok(false);
        }
        let Some(fragment) = before.get_fragment(fragment_id as usize) else {
            return Ok(false);
        };
        let schema = ArrowSchema::from(before.schema());
        let bindings = function_bindings(&schema)?;
        let assignment = bindings.iter().find_map(|binding| {
            binding
                .outputs()
                .iter()
                .any(|output| output.output_name == column)
                .then(|| binding.assignment())
                .flatten()
        });
        let populated =
            |name: &str| format!("{} IS NOT NULL", super::refresh::quote_identifier(name));
        let mut filter = populated(column);
        if let Some(assignment) = assignment {
            filter.push_str(" OR ");
            filter.push_str(&populated(&assignment.output_name));
        }
        return Ok(fragment.count_rows(Some(filter)).await? == 0);
    }
    Ok(false)
}

#[derive(Default)]
pub struct CarriedForward {
    inherited: SignatureMap,
    row_state: RowStateMap,
    failures: FailureEvidence,
}

pub fn offsets_in_destination(ranks: &RoaringTreemap, range: Range<u64>) -> RoaringBitmap {
    if ranks.range_cardinality(range.clone()) == range.end - range.start {
        let mut offsets = RoaringBitmap::new();
        offsets.insert_range(0..(range.end - range.start) as u32);
        return offsets;
    }
    let mut offsets = ranks.iter();
    offsets.advance_to(range.start);
    offsets
        .take_while(|offset| *offset < range.end)
        .map(|offset| (offset - range.start) as u32)
        .collect()
}

/// Replay retained ordered compactions. Every unproven source is dirty, but
/// its neighbors can still carry their freshness when the row layout is known.
async fn carried_forward(
    dataset: &Dataset,
    column: &str,
    stored: &FreshnessState,
    inputs: &InputFields,
) -> Result<CarriedForward> {
    let Some(recorded_at) = field_meta(dataset, column, RECORDED_AT_VERSION_META_KEY)
        .and_then(|version| version.parse::<u64>().ok())
    else {
        return Ok(CarriedForward::default());
    };
    let to = dataset.version().version;
    if to <= recorded_at || to - recorded_at > MAX_CARRY_FORWARD_VERSIONS {
        return Ok(CarriedForward::default());
    }
    let mut carried = CarriedForward::default();
    let mut appends = Vec::new();
    let mut manifests = Manifests {
        dataset,
        loaded: BTreeMap::new(),
    };
    let steps = buffered_history((recorded_at + 1)..=to, |version| async move {
        step_at(dataset, version).await.map(|step| (version, step))
    });
    futures::pin_mut!(steps);
    while let Some((version, step)) = steps.try_next().await? {
        let (after, groups) = match step {
            None => continue,
            Some(Step::Append) => {
                appends.push(version);
                continue;
            }
            Some(Step::Compaction { after, groups }) => (after, groups),
        };
        let Some(before) = manifests.at(version - 1).await?.cloned() else {
            continue;
        };
        let before_bases = Bases::of(&before)?;
        let after_bases = Bases::of(&after)?;
        'group: for group in groups {
            if group.consumed.is_empty() {
                continue;
            }
            let mut dirty = RoaringTreemap::new();
            let mut known = RoaringTreemap::new();
            let mut failed = RoaringTreemap::new();
            let mut source_end = 0;
            for id in group.consumed {
                let fragment = before.get_fragment(id as usize).ok_or_else(|| {
                    invalid(format!(
                        "compaction source fragment {id} is missing before version {version}"
                    ))
                })?;
                let signature =
                    fragment_input_signature(&before_bases, fragment.metadata(), inputs)?;
                let recorded = stored
                    .signatures
                    .get(&id)
                    .or_else(|| carried.inherited.get(&id));
                let current = recorded == Some(&signature);
                let unfilled = !current
                    && appended_unfilled(
                        &mut manifests,
                        &appends,
                        id,
                        &signature,
                        &before,
                        column,
                        inputs,
                    )
                    .await?;
                let state = stored
                    .row_state
                    .get(&id)
                    .or_else(|| carried.row_state.get(&id));
                if !group.ordered {
                    // A permutation keeps an entirely fresh group fresh. Any
                    // mixture requires positive evidence of destination order.
                    if !(unfilled || current && state.is_none()) {
                        continue 'group;
                    }
                    continue;
                }
                let start = source_end;
                source_end += fragment.count_rows(None).await? as u64;
                if !current {
                    // Previous failures describe another input generation.
                    // These rows start with no failure in the current one.
                    known.insert_range(start..source_end);
                    if !unfilled {
                        dirty.insert_range(start..source_end);
                    }
                    continue;
                }
                let covered = stored
                    .failure_coverage
                    .get(&id)
                    .or_else(|| carried.failures.known_rows.get(&id));
                let failures = stored
                    .failed_rows
                    .get(&id)
                    .or_else(|| carried.failures.failed_rows.get(&id));
                if state.is_none() && covered.is_none() {
                    continue;
                }
                let physical_rows = fragment.physical_rows().await? as u64;
                let covered_all = covered.is_some_and(|covered| {
                    covered.len() == physical_rows
                        && covered
                            .max()
                            .is_some_and(|offset| u64::from(offset) < physical_rows)
                });
                if covered_all {
                    known.insert_range(start..source_end);
                    if state.is_none() && failures.is_none() {
                        continue;
                    }
                }
                let deleted = fragment
                    .get_deletion_vector()
                    .await?
                    .map(|deleted| RoaringBitmap::from(deleted.as_ref()))
                    .unwrap_or_default();
                let live_rank = |offset: u32| {
                    let offset_u64 = u64::from(offset);
                    (offset_u64 < physical_rows && !deleted.contains(offset))
                        .then(|| start + offset_u64 - deleted.rank(offset))
                };
                if let Some(state) = state {
                    match state {
                        DirtyRows::Rows(offsets) => {
                            dirty.extend(offsets.iter().filter_map(live_rank))
                        }
                        DirtyRows::AllExcept(clean) => {
                            dirty.insert_range(start..source_end);
                            for rank in clean.iter().filter_map(live_rank) {
                                dirty.remove(rank);
                            }
                        }
                    }
                }
                if !covered_all && let Some(covered) = covered {
                    known.extend(covered.iter().filter_map(live_rank));
                }
                if let Some(failures) = failures {
                    failed.extend(failures.iter().filter_map(live_rank));
                }
            }
            if !group.ordered {
                carried
                    .inherited
                    .extend(signatures_for(&after, &group.produced, inputs)?);
                continue;
            }
            let mut destination_end = 0;
            let mut inherited = Vec::with_capacity(group.produced.len());
            for id in group.produced {
                let fragment = after
                    .get_fragment(id as usize)
                    .expect("resolved by step_at");
                let start = destination_end;
                let rows = fragment.physical_rows().await? as u64;
                destination_end += rows;
                if fragment.metadata().deletion_file.is_some()
                    || rows > u64::from(u32::MAX)
                    || destination_end > source_end
                {
                    continue 'group;
                }
                let signature =
                    fragment_input_signature(&after_bases, fragment.metadata(), inputs)?;
                inherited.push((id, signature, start..destination_end));
            }
            if destination_end != source_end {
                continue;
            }
            for (id, signature, range) in inherited {
                carried.inherited.insert(id, signature);
                let dirty_rows = offsets_in_destination(&dirty, range.clone());
                if !dirty_rows.is_empty() {
                    carried.row_state.insert(id, DirtyRows::Rows(dirty_rows));
                }
                let known_rows = offsets_in_destination(&known, range.clone());
                if !known_rows.is_empty() {
                    carried.failures.known_rows.insert(id, known_rows);
                }
                let failed_rows = offsets_in_destination(&failed, range);
                if !failed_rows.is_empty() {
                    carried.failures.failed_rows.insert(id, failed_rows);
                }
            }
        }
    }
    Ok(carried)
}

/// Decide what is stale based on input signatures and retained rewrite history.
///
/// A column with no map at all was declared before signatures existed. It
/// keeps its null-fill behavior until its first stamp enrolls it (see
/// [`record_freshness`]). A map that omits a fragment is authoritative: the
/// fragment's input state is unknown, and unknown recomputes -- unless a
/// compaction of fresh fragments produced it, which is followed. Lineage is
/// read only when a live fragment has no entry, so a plan over a recorded
/// table costs no transaction reads.
pub async fn staleness_against(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
) -> Result<StalenessPlan> {
    let stored = match stored_freshness_state(dataset, column).await {
        StoredFreshnessState::Absent => return Ok(StalenessPlan::default()),
        StoredFreshnessState::Unreadable => {
            return Ok(StalenessPlan {
                recompute_all: true,
                ..Default::default()
            });
        }
        StoredFreshnessState::Present { state: stored, .. } => stored,
    };
    Ok(
        staleness_from_state(dataset, column, definition_version, inputs, &stored)
            .await?
            .0,
    )
}

/// Evaluate freshness with the outcome evidence translated to inherited fragments.
async fn staleness_from_state(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    stored: &FreshnessState,
) -> Result<(StalenessPlan, FailureEvidence)> {
    let stored_version = field_meta(dataset, column, DEFINITION_VERSION_META_KEY);
    if stored_version.is_some_and(|version| version != definition_version) {
        return Ok((
            StalenessPlan {
                recompute_all: true,
                ..Default::default()
            },
            FailureEvidence::default(),
        ));
    }
    let unrecorded = dataset
        .get_fragments()
        .iter()
        .any(|fragment| !stored.signatures.contains_key(&(fragment.id() as u32)));
    let carried = if unrecorded {
        carried_forward(dataset, column, stored, inputs).await?
    } else {
        CarriedForward::default()
    };
    let CarriedForward {
        mut inherited,
        row_state: carried_rows,
        mut failures,
    } = carried;
    let FreshnessState {
        signatures: stored,
        row_state,
        ..
    } = stored;
    let mut dirty = HashSet::new();
    let mut row_dirty = RowStateMap::new();
    let pending = match field_meta(dataset, column, PENDING_FILL_SIGNATURE_META_KEY) {
        Some(reference) if unrecorded => {
            let state = match reference.strip_prefix(SIDECAR_REF) {
                Some(digest) => read_sidecar(dataset, digest).await.ok(),
                None => None,
            };
            state
                .filter(|state| state.row_state.is_empty() && state.basis.is_empty())
                .map(|state| state.signatures)
                .unwrap_or_default()
        }
        _ => SignatureMap::new(),
    };
    let mut pending_fill = SignatureMap::new();
    let mut live = HashSet::new();
    let bases = Bases::of(dataset)?;
    for fragment in dataset.get_fragments() {
        let id = fragment.id() as u32;
        live.insert(id);
        let current = fragment_input_signature(&bases, fragment.metadata(), inputs)?;
        if !stored.contains_key(&id) && pending.get(&id) == Some(&current) {
            pending_fill.insert(id, current);
        } else if stored.get(&id).or_else(|| inherited.get(&id)) != Some(&current) {
            dirty.insert(id);
        } else if let Some(rows) = row_state.get(&id).or_else(|| carried_rows.get(&id)) {
            row_dirty.insert(id, rows.clone());
        }
    }
    inherited.retain(|id, _| {
        live.contains(id)
            && !stored.contains_key(id)
            && !dirty.contains(id)
            && !pending_fill.contains_key(id)
    });
    row_dirty.retain(|id, _| live.contains(id) && !dirty.contains(id));
    failures
        .known_rows
        .retain(|id, _| inherited.contains_key(id));
    failures
        .failed_rows
        .retain(|id, _| inherited.contains_key(id));
    Ok((
        StalenessPlan {
            recompute_all: false,
            dirty,
            row_dirty,
            pending_fill,
            inherited,
        },
        failures,
    ))
}

/// Read exact status evidence without the planner's conservative fallback.
///
/// A missing metadata key returns [`StrictFreshness::Absent`]. A referenced
/// sidecar that cannot be read or decoded propagates the existing error. The
/// returned plan is certified when the sidecar records a definition and can be
/// decoded. Failure coverage is returned only for live fragments whose stored
/// input signature still matches; stale evidence is omitted. The status
/// provider remains responsible for classifying uncovered live rows as fresh,
/// stale, or never computed, and for reporting an error only when a row is
/// genuinely ambiguous.
pub async fn strict_freshness_against(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
) -> Result<StrictFreshness> {
    let Some((stored, _)) = load_freshness_state(dataset, column).await? else {
        return Ok(StrictFreshness::Absent);
    };
    let Some(stored_definition) = field_meta(dataset, column, DEFINITION_VERSION_META_KEY) else {
        return Err(incomplete_certificate(
            column,
            "the recorded definition is missing",
        ));
    };
    let (staleness, mut failures) =
        staleness_from_state(dataset, column, definition_version, inputs, &stored).await?;
    if !stored.failure_evidence_recorded {
        return Ok(StrictFreshness::Uncertified { staleness });
    }
    if stored_definition != definition_version {
        return Ok(StrictFreshness::Certified {
            staleness,
            failures: FailureEvidence::default(),
        });
    }
    for fragment in dataset.get_fragments() {
        let fragment_id = fragment.id() as u32;
        let current = signature_of(dataset, fragment_id, inputs)?.ok_or_else(|| {
            incomplete_certificate(column, format!("fragment {fragment_id} is not live"))
        })?;
        if stored.signatures.get(&fragment_id) != Some(&current) {
            // The old generation's failure evidence no longer describes this
            // fragment. Its live rows are stale or never computed, not
            // ambiguously failed.
            continue;
        }
        if let Some(covered) = stored.failure_coverage.get(&fragment_id)
            && !covered.is_empty()
        {
            failures.known_rows.insert(fragment_id, covered.clone());
        }
        if let Some(failed) = stored.failed_rows.get(&fragment_id)
            && !failed.is_empty()
        {
            failures.failed_rows.insert(fragment_id, failed.clone());
        }
    }
    Ok(StrictFreshness::Certified {
        staleness,
        failures,
    })
}

/// What [`record_freshness`] wrote: the table version the stamp landed at,
/// if it wrote one, and the entries recorded and dropped for having moved.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct FreshnessRecord {
    pub version: Option<u64>,
    pub recorded: usize,
    pub moved: usize,
}

/// Record, on `column`, the input state its fragments were computed from.
///
/// `computed` is what this refresh computed in full, signed at the version
/// the values were read from. A column with no map yet was declared before
/// signatures existed; `pinned`, the version the refresh planned against,
/// is then the baseline: every fragment live there is trusted as it stood,
/// the null-fill contract its values were written under. Otherwise the
/// staleness decided on `pinned` supplies what compactions since the last
/// stamp carried forward. Either
/// way an entry is recorded only if `latest` still holds that input state --
/// an input write can rebase under the output commit -- so a fragment whose
/// inputs moved stays unrecorded and is recomputed by the next refresh.
///
/// Written once per refresh, after its data commit.
pub async fn record_freshness(
    latest: &mut Dataset,
    pinned: Option<(&Dataset, &StalenessPlan)>,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    computed: SignatureMap,
) -> Result<FreshnessRecord> {
    record_freshness_impl(
        latest,
        pinned,
        column,
        definition_version,
        inputs,
        computed,
        None,
    )
    .await
}

/// Record signatures and an explicit current-generation failure outcome in one
/// immutable sidecar transition.
///
/// `failures.known_rows` must include only physical offsets whose final
/// outcome is known. `failures.failed_rows` is the failed subset. Rows omitted
/// from coverage remain unknown to failure classification; freshness, values,
/// and assignment evidence may still classify them.
pub async fn record_freshness_with_failures(
    latest: &mut Dataset,
    pinned: Option<(&Dataset, &StalenessPlan)>,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    computed: SignatureMap,
    failures: &FailureEvidence,
) -> Result<FreshnessRecord> {
    record_freshness_impl(
        latest,
        pinned,
        column,
        definition_version,
        inputs,
        computed,
        Some(failures),
    )
    .await
}

async fn record_freshness_impl(
    latest: &mut Dataset,
    pinned: Option<(&Dataset, &StalenessPlan)>,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    computed: SignatureMap,
    failures: Option<&FailureEvidence>,
) -> Result<FreshnessRecord> {
    let absent = matches!(
        stored_signatures(latest, column).await,
        StoredSignatures::Absent
    );
    let mut entries = SignatureMap::new();
    let mut inherited = None;
    if let Some((pinned, staleness)) = pinned {
        if absent {
            let all: Vec<u32> = pinned
                .get_fragments()
                .iter()
                .map(|fragment| fragment.id() as u32)
                .collect();
            entries = signatures_for(pinned, &all, inputs)?;
        } else {
            inherited = Some(&staleness.inherited);
        }
    }
    entries.extend(computed);
    if entries.is_empty()
        && inherited.is_none_or(SignatureMap::is_empty)
        && !absent
        && failures.is_none_or(FailureEvidence::is_empty)
    {
        return Ok(FreshnessRecord::default());
    }
    let fragments: Vec<u32> = entries.keys().copied().collect();
    let current = signatures_for(latest, &fragments, inputs)?;
    let verified: SignatureMap = entries
        .into_iter()
        .filter(|(fragment_id, signature)| current.get(fragment_id) == Some(signature))
        .collect();
    let recorded = verified.len();
    let verified_fragments: HashSet<u32> = verified.keys().copied().collect();
    let scoped_failures = failures
        .map(|failures| failures.for_fragments(&verified_fragments))
        .filter(|failures| !failures.is_empty());
    let state = merge_signatures(
        latest,
        column,
        definition_version,
        Some(inputs),
        verified,
        scoped_failures.as_ref(),
    )
    .await?;
    let mut carried_count = 0;
    let mut carried_moved = 0;
    for (id, signature) in inherited.into_iter().flatten() {
        if fragments.binary_search(id).is_err() {
            if state.signatures.get(id) == Some(signature) {
                carried_count += 1;
            } else {
                carried_moved += 1;
            }
        }
    }
    let write =
        write_freshness_state(latest, column, definition_version, state, false, None).await?;
    Ok(FreshnessRecord {
        version: Some(write.version),
        recorded: recorded + carried_count,
        moved: fragments.len() - recorded + carried_moved,
    })
}

/// The source of a just-committed write whose retained Function values may
/// still be fresh. The fields must describe the actual write, including its
/// join keys; they must not be inferred from a later table snapshot.
pub enum FunctionWrite<'a> {
    /// Assignments executed by Lance's update builder.
    Update { columns: &'a [String] },
    /// The source schema and join columns executed by Lance's merge builder.
    Merge {
        source_schema: &'a ArrowSchema,
        on: &'a [String],
        /// The insertion count from the same committed merge result.
        num_inserted_rows: u64,
    },
}

impl FunctionWrite<'_> {
    fn writes_root(&self, root: &str) -> Result<bool> {
        match self {
            Self::Update { columns } => columns.iter().try_fold(false, |found, column| {
                Ok(found || field_root(column)? == root)
            }),
            Self::Merge { source_schema, .. } => Ok(source_schema.field_with_name(root).is_ok()),
        }
    }

    fn preserves_input(&self, path: &str, schema: &ArrowSchema) -> Result<bool> {
        let parts = lance_core::datatypes::parse_field_path(path)?;
        let root = field_root(path)?;
        if !self.writes_root(&root)? {
            return Ok(true);
        }
        let Self::Merge {
            source_schema, on, ..
        } = self
        else {
            return Ok(false);
        };
        if parts.len() != 1 || !on.contains(&root) {
            return Ok(false);
        }
        let target = schema.field_with_name(&root)?;
        let source = source_schema.field_with_name(&root)?;
        // Join equality must preserve the Function's exact input. In particular,
        // floating-point joins can equate different signed zeros or NaN payloads.
        // Extension types can also define equality over a decoded representation.
        Ok(source.data_type() == target.data_type()
            && !source
                .metadata()
                .contains_key(lance_arrow::ARROW_EXT_NAME_KEY)
            && !target
                .metadata()
                .contains_key(lance_arrow::ARROW_EXT_NAME_KEY)
            && matches!(
                target.data_type(),
                DataType::Boolean
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::FixedSizeBinary(_)
            ))
    }
}

/// Preserve Function freshness after an input-preserving update or merge.
///
/// Call this on the exact dataset returned by the write, before any subsequent
/// operation. `write` must describe that write's real assignments or source.
/// The successful transaction's read version supplies the source freshness,
/// including when the write retried. Only fresh source fragments are carried;
/// partial repairs and unknown input equality remain stale. Inserted rows keep
/// NULL outputs and carry a pending-fill signature instead of a completed stamp.
///
/// All siblings are stamped in one version-fenced metadata commit. Failure is
/// an optimization miss: callers must retain the successful data-write result,
/// rather than report a failed write that a client might repeat.
///
/// ```
/// use lance::Dataset;
/// use lancedb::table::freshness::{FunctionWrite, preserve_function_freshness};
/// # async fn after_label_update(dataset: &mut Dataset) {
/// let columns = vec!["label".to_string()];
/// if let Err(error) = preserve_function_freshness(
///     dataset, FunctionWrite::Update { columns: &columns },
/// ).await {
///     log::warn!("freshness preservation skipped: {error}");
/// }
/// # }
/// ```
pub async fn preserve_function_freshness(
    dataset: &mut Dataset,
    write: FunctionWrite<'_>,
) -> Result<()> {
    let schema = ArrowSchema::from(dataset.schema());
    let bindings = function_bindings(&schema)?;
    if bindings.is_empty() {
        return Ok(());
    }
    let committed_version = dataset.version().version;
    let Some(transaction) = dataset
        .read_transaction_by_version(committed_version)
        .await?
    else {
        return Ok(());
    };
    let Operation::Update {
        removed_fragment_ids,
        updated_fragments,
        new_fragments,
        update_mode: Some(UpdateMode::RewriteRows),
        ..
    } = &transaction.operation
    else {
        return Ok(());
    };
    if new_fragments.is_empty() {
        return Ok(());
    }
    let before = dataset.checkout_version(transaction.read_version).await?;
    if before.schema().metadata.get(FUNCTION_BINDINGS_META_KEY)
        != dataset.schema().metadata.get(FUNCTION_BINDINGS_META_KEY)
    {
        return Ok(());
    }
    let before_schema = ArrowSchema::from(before.schema());
    let sources = removed_fragment_ids
        .iter()
        .copied()
        .chain(updated_fragments.iter().map(|fragment| fragment.id))
        .collect::<HashSet<_>>();
    // Commit assigns fragment IDs. Match only this transaction's files, not
    // unrelated appends that may have committed while it was being written.
    let live_fragments = dataset.get_fragments();
    let produced = new_fragments
        .iter()
        .map(|fragment| {
            live_fragments
                .iter()
                .find(|live| live.metadata().files == fragment.files)
                .map(|live| live.id() as u32)
                .ok_or_else(|| {
                    invalid("written Function fragment is missing from its commit".into())
                })
        })
        .collect::<Result<Vec<_>>>()?;
    let live = live_fragments
        .iter()
        .map(|fragment| fragment.id() as u32)
        .collect::<HashSet<_>>();
    let mut pending = Vec::new();
    for binding in bindings {
        let paths = binding.input_columns();
        let mut preserved = true;
        for path in &paths {
            preserved &= write.preserves_input(path, &before_schema)?;
        }
        // Even a join-key output can supply a non-NULL value to an insert.
        // Those values were not computed under this binding.
        for name in binding
            .outputs()
            .iter()
            .map(|output| output.output_name.as_str())
            .chain(
                binding
                    .assignment()
                    .map(|assignment| assignment.output_name.as_str()),
            )
        {
            preserved &= !write.writes_root(name)?;
        }
        if !preserved {
            continue;
        }
        let old_inputs = fields_for_paths(before.schema(), &paths)?;
        let new_inputs = fields_for_paths(dataset.schema(), &paths)?;
        for output in binding.outputs() {
            let column = &output.output_name;
            let (Some(old_field), Some(new_field)) = (
                before.schema().field(column),
                dataset.schema().field(column),
            ) else {
                continue;
            };
            if old_field.metadata != new_field.metadata {
                continue;
            }
            let StoredFreshnessState::Present { mut state, .. } =
                stored_freshness_state(&before, column).await
            else {
                continue;
            };
            let (stale, failures) =
                staleness_from_state(&before, column, binding.binding_id(), &old_inputs, &state)
                    .await?;
            if stale.recompute_all
                || sources.iter().any(|id| {
                    before.get_fragment(*id as usize).is_none() || stale.needs_recompute(*id as u32)
                })
            {
                continue;
            }
            // Advance recorded_at with the untouched rewrite products' exact
            // row state. An input-preserving write can leave those groups alone.
            let mut inherited = SignatureMap::new();
            for (id, signature) in stale.inherited {
                if signature_of(dataset, id, &new_inputs)?.as_ref() == Some(&signature) {
                    inherited.insert(id, signature);
                }
            }
            state.inherit(inherited, stale.row_dirty, failures);
            let needs_fill = matches!(write, FunctionWrite::Merge { num_inserted_rows, .. } if num_inserted_rows > 0)
                || sources
                    .iter()
                    .any(|id| stale.pending_fill.contains_key(&(*id as u32)));
            let mut pending_fill = stale.pending_fill;
            let produced_signatures = signatures_for(dataset, &produced, &new_inputs)?;
            if needs_fill {
                pending_fill.extend(produced_signatures);
            } else {
                state.signatures.extend(produced_signatures);
            }
            pending_fill.retain(|id, _| live.contains(id));
            state.signatures.retain(|id, _| live.contains(id));
            state.row_state.retain(|id, _| live.contains(id));
            state.failure_coverage.retain(|id, _| live.contains(id));
            state.failed_rows.retain(|id, _| live.contains(id));
            state.basis.clear();
            let reference = write_sidecar(dataset, &state.normalize()?).await?;
            let fill_reference = if pending_fill.is_empty() {
                None
            } else {
                Some(
                    write_sidecar(
                        dataset,
                        &FreshnessState {
                            signatures: pending_fill,
                            ..Default::default()
                        },
                    )
                    .await?,
                )
            };
            pending.push((
                column.clone(),
                binding.binding_id().to_string(),
                reference,
                fill_reference,
            ));
        }
    }
    if pending.is_empty() {
        return Ok(());
    }
    let mut metadata = dataset.update_field_metadata();
    for (column, definition, reference, fill_reference) in pending {
        metadata = metadata.update(
            &column,
            [
                (SOURCE_SIGNATURE_META_KEY.to_string(), Some(reference)),
                (PENDING_FILL_SIGNATURE_META_KEY.to_string(), fill_reference),
                (DEFINITION_VERSION_META_KEY.to_string(), Some(definition)),
                (
                    RECORDED_AT_VERSION_META_KEY.to_string(),
                    Some(committed_version.to_string()),
                ),
            ],
        )?;
    }
    metadata
        .with_expected_latest_version(committed_version)
        .await?;
    Ok(())
}

/// Merge `entries` into the column's stored map and stamp the definition and
/// the version the map now describes. Merges rather than replaces: the
/// entries cover only the fragments this refresh wrote, and every fragment it
/// skipped keeps the entry an earlier one left. Entries for fragments no
/// longer in the manifest are dropped, so compaction cannot grow the map
/// without bound. When the definition changes, only the newly computed entries
/// are trusted. Returns the version the stamp landed at.
pub async fn write_signatures(
    dataset: &mut Dataset,
    column: &str,
    definition_version: &str,
    entries: SignatureMap,
) -> Result<u64> {
    let state = merge_signatures(dataset, column, definition_version, None, entries, None).await?;
    Ok(
        write_freshness_state(dataset, column, definition_version, state, false, None)
            .await?
            .version,
    )
}

async fn merge_signatures(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    inputs: Option<&InputFields>,
    entries: SignatureMap,
    failures: Option<&FailureEvidence>,
) -> Result<FreshnessState> {
    if let Some(failures) = failures {
        failures.validate()?;
        if inputs.is_none() {
            return Err(invalid(
                "failure evidence requires input fields for signature validation".to_string(),
            ));
        }
    }
    let definition_changed = field_meta(dataset, column, DEFINITION_VERSION_META_KEY)
        .is_some_and(|version| version != definition_version);
    let live: HashSet<u32> = dataset
        .get_fragments()
        .iter()
        .map(|fragment| fragment.id() as u32)
        .collect();
    // An unreadable state is discarded rather than merged: nothing in it can
    // be trusted, and its fragments recompute until a later refresh records
    // them.
    let stored = stored_freshness_state(dataset, column).await;
    let state_unreadable = matches!(&stored, StoredFreshnessState::Unreadable);
    let mut state = match stored {
        StoredFreshnessState::Present { state, .. } => state,
        StoredFreshnessState::Absent | StoredFreshnessState::Unreadable => {
            FreshnessState::default()
        }
    };
    if definition_changed {
        state = FreshnessState::default();
    } else if !state_unreadable && let Some(inputs) = inputs {
        let (plan, inherited_failures) =
            staleness_from_state(dataset, column, definition_version, inputs, &state).await?;
        state.inherit(plan.inherited, plan.row_dirty, inherited_failures);
    }
    let recomputed: HashSet<u32> = entries.keys().copied().collect();
    let signatures_changed = entries
        .iter()
        .any(|(fragment_id, signature)| state.signatures.get(fragment_id) != Some(signature));
    if state_unreadable
        && !live
            .iter()
            .all(|fragment_id| recomputed.contains(fragment_id))
    {
        return Err(invalid(
            "cannot replace an unreadable freshness state from a partial signature stamp"
                .to_string(),
        ));
    }
    // A signature entry written through this API means the fragment was
    // recomputed in full. Whole callers keep their old semantics while
    // clearing any partial retry state left by a previous publication. The
    // old failure outcome is also unknown unless the failure-aware wrapper
    // supplies it below.
    for fragment_id in &recomputed {
        state.row_state.remove(fragment_id);
    }
    state.invalidate_failure_evidence(recomputed.iter().copied());
    state.signatures.extend(
        entries
            .iter()
            .map(|(fragment_id, signature)| (*fragment_id, signature.clone())),
    );
    state
        .signatures
        .retain(|fragment_id, _| live.contains(fragment_id));
    state
        .row_state
        .retain(|fragment_id, _| live.contains(fragment_id));
    state
        .failure_coverage
        .retain(|fragment_id, _| live.contains(fragment_id));
    state
        .failed_rows
        .retain(|fragment_id, _| live.contains(fragment_id));
    if let Some(failures) = failures {
        apply_failure_evidence(
            dataset,
            inputs.expect("failure evidence requires input fields"),
            &entries,
            &mut state,
            failures,
        )
        .await?;
    }
    if state.row_state.is_empty() || state_unreadable || signatures_changed {
        state.basis.clear();
    }
    Ok(state)
}

pub struct FreshnessWrite {
    version: u64,
    intent_digest: Option<String>,
}

async fn apply_failure_evidence(
    dataset: &Dataset,
    inputs: &InputFields,
    accepted: &SignatureMap,
    state: &mut FreshnessState,
    update: &FailureEvidence,
) -> Result<()> {
    update.validate()?;
    let physical_rows: BTreeMap<u32, u64> = {
        let mut rows = BTreeMap::new();
        for fragment in dataset.get_fragments() {
            rows.insert(fragment.id() as u32, fragment.physical_rows().await? as u64);
        }
        rows
    };
    let mut applied = HashSet::new();
    for (fragment_id, covered) in &update.known_rows {
        let Some(rows) = physical_rows.get(fragment_id) else {
            continue;
        };
        let Some(current) = signature_of(dataset, *fragment_id, inputs)? else {
            continue;
        };
        // Evidence belongs to the attempt that produced this accepted
        // signature. A concurrent attempt may have stamped a newer signature
        // into `state`; that does not make this attempt's rows valid for it.
        if accepted.get(fragment_id) != Some(&current) {
            continue;
        }
        if state.signatures.get(fragment_id) != Some(&current) {
            continue;
        }
        if covered
            .max()
            .is_some_and(|offset| u64::from(offset) >= *rows)
        {
            return Err(invalid(format!(
                "failure evidence for fragment {fragment_id} exceeds its {rows} physical rows"
            )));
        }
        if let Some(failed) = state.failed_rows.get_mut(fragment_id) {
            *failed -= covered;
        }
        let coverage = state.failure_coverage.entry(*fragment_id).or_default();
        *coverage |= covered;
        applied.insert(*fragment_id);
    }
    for (fragment_id, failed) in &update.failed_rows {
        if !applied.contains(fragment_id) {
            continue;
        }
        if !update.known_rows.contains_key(fragment_id) {
            return Err(invalid(format!(
                "failed rows for fragment {fragment_id} have no coverage update"
            )));
        }
        let current = state.failed_rows.entry(*fragment_id).or_default();
        *current |= failed;
    }
    state.failed_rows.retain(|_, rows| !rows.is_empty());
    state.failure_coverage.retain(|_, rows| !rows.is_empty());
    Ok(())
}

async fn write_freshness_state(
    dataset: &mut Dataset,
    column: &str,
    definition_version: &str,
    state: FreshnessState,
    retain_empty_sidecar: bool,
    expected_latest_version: Option<u64>,
) -> Result<FreshnessWrite> {
    let describes = dataset.version().version;
    let (updates, intent_digest) = prepare_freshness_metadata(
        dataset,
        column,
        definition_version,
        state,
        retain_empty_sidecar,
        describes,
    )
    .await?;
    let builder = dataset.update_field_metadata().update(column, updates)?;
    match expected_latest_version {
        Some(expected) => builder.with_expected_latest_version(expected).await?,
        None => builder.await?,
    };
    Ok(FreshnessWrite {
        version: dataset.version().version,
        intent_digest,
    })
}

async fn prepare_freshness_metadata(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    state: FreshnessState,
    retain_empty_sidecar: bool,
    describes: u64,
) -> Result<(Vec<(String, Option<String>)>, Option<String>)> {
    let state = state.normalize()?;
    let inline_empty = state.signatures.is_empty()
        && state.row_state.is_empty()
        && state.failure_coverage.is_empty()
        && state.failed_rows.is_empty()
        && state.basis.is_empty()
        && !retain_empty_sidecar;
    // The sidecar is durable before the metadata commit references it.
    // Unreferenced objects are removed by `prune_sidecars`.
    let (signature_ref, intent_digest) = if inline_empty {
        ("{}".to_string(), None)
    } else {
        let reference = write_sidecar(dataset, &state).await?;
        let digest = reference
            .strip_prefix(SIDECAR_REF)
            .expect("sidecar reference has its prefix")
            .to_string();
        (reference, Some(digest))
    };
    let mut updates = vec![
        (SOURCE_SIGNATURE_META_KEY.to_string(), Some(signature_ref)),
        (
            DEFINITION_VERSION_META_KEY.to_string(),
            Some(definition_version.to_string()),
        ),
        (
            RECORDED_AT_VERSION_META_KEY.to_string(),
            Some(describes.to_string()),
        ),
    ];
    // Pending-fill proofs vouch for retained outputs under the old definition.
    // A partial publication must not make them valid under its new stamp.
    if field_meta(dataset, column, DEFINITION_VERSION_META_KEY)
        .is_some_and(|version| version != definition_version)
    {
        updates.push((PENDING_FILL_SIGNATURE_META_KEY.to_string(), None));
    }
    Ok((updates, intent_digest))
}

/// Field metadata for a refresh whose data and freshness share a commit.
/// The sidecar is durable when preparation returns. Install these updates
/// in the data transaction, conditional on the exact dataset snapshot given
/// to the preparation API.
#[doc(hidden)]
pub struct PreparedFreshness {
    pub updates: Vec<(String, Option<String>)>,
    /// Refreshed fragments with the accepted signature and no dirty rows.
    pub clean_fragments: HashSet<u32>,
}

/// Prepare whole-fragment signatures for an in-place refresh. `computed` is
/// signed at the original input snapshot and checked against `dataset`.
/// The metadata describes the next version of that same snapshot.
#[doc(hidden)]
pub async fn prepare_fragment_freshness(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    computed: SignatureMap,
) -> Result<PreparedFreshness> {
    for (fragment, signature) in &computed {
        if signature_of(dataset, *fragment, inputs)?.as_ref() != Some(signature) {
            return Err(invalid(format!(
                "refresh fragment {fragment} input basis changed before publication"
            )));
        }
    }
    let computed_fragments = computed.keys().copied().collect();
    let state = merge_signatures(
        dataset,
        column,
        definition_version,
        Some(inputs),
        computed,
        None,
    )
    .await?;
    prepare_refresh_metadata(
        dataset,
        column,
        definition_version,
        state,
        computed_fragments,
    )
    .await
}

async fn prepare_refresh_metadata(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    state: FreshnessState,
    mut clean_fragments: HashSet<u32>,
) -> Result<PreparedFreshness> {
    clean_fragments.retain(|id| !state.row_state.contains_key(id));
    let (updates, _) = prepare_freshness_metadata(
        dataset,
        column,
        definition_version,
        state,
        false,
        dataset.version().version + 1,
    )
    .await?;
    Ok(PreparedFreshness {
        updates,
        clean_fragments,
    })
}

/// One fragment's rows selected by an accepted refresh request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowRepair {
    /// Input signature of the request's pinned source.
    pub signature: String,
    /// Selected physical offsets. They become dirty before publication.
    pub rows: RoaringBitmap,
}

/// Durably mark every selected row dirty before its data publication.
///
/// The returned token binds the subsequent filled-row clear to the accepted
/// input basis and selected rows. This function checks the accepted
/// signatures against the latest manifest and does not retry a concurrent
/// metadata conflict with stale state.
///
/// `basis` identifies the request's accepted input snapshot. It may be reused
/// when retrying the same inputs: each successful begin records a new intent
/// identity independently of that basis.
///
/// Publication and verification belong to the caller. In this example,
/// `publish_values` writes the selected computed values and retains a receipt;
/// `verify_survival` checks that receipt against the latest snapshot, including
/// any intervening Restore. These two helpers are application-defined.
///
/// ```
/// use std::collections::BTreeMap;
/// use lance::Dataset;
/// use lancedb::Result;
/// use lancedb::table::freshness::{
///     begin_row_repair, finish_row_repair, InputFields, RowRepair, RowStateToken,
/// };
/// use roaring::RoaringBitmap;
/// # struct Publication {
/// #     filled: BTreeMap<u32, RoaringBitmap>,
/// #     skipped: BTreeMap<u32, RoaringBitmap>,
/// # }
/// # async fn publish_values(_: &mut Dataset, _: &RowStateToken) -> Result<Publication> {
/// #     unimplemented!()
/// # }
/// # async fn verify_survival(_: &Dataset, _: &Publication) -> Result<()> {
/// #     unimplemented!()
/// # }
/// async fn repair(
///     dataset: &mut Dataset,
///     inputs: &InputFields,
///     selected: &BTreeMap<u32, RowRepair>,
/// ) -> Result<u64> {
///     let token = begin_row_repair(
///         dataset, "embedding", "definition-v1", inputs,
///         "accepted-input-snapshot", selected,
///     ).await?;
///     let publication = publish_values(dataset, &token).await?;
///     dataset.checkout_latest().await?;
///     verify_survival(dataset, &publication).await?;
///     let verified_version = dataset.version().version;
///     finish_row_repair(
///         dataset, "embedding", "definition-v1", inputs, &token,
///         &publication.filled, &publication.skipped, Some(verified_version),
///     ).await
/// }
/// ```
///
/// `verified_version` is the snapshot just checked for publication survival,
/// not the version returned by begin or the original publication. Passing it
/// to [`finish_row_repair`] prevents a later version change from silently
/// rebasing the clean-row update. `None` omits that version fence.
pub async fn begin_row_repair(
    dataset: &mut Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    basis: impl Into<String>,
    repairs: &BTreeMap<u32, RowRepair>,
) -> Result<RowStateToken> {
    let basis = basis.into();
    if basis.is_empty() {
        return Err(invalid("row repair basis must not be empty".to_string()));
    }
    dataset.checkout_latest().await?;
    let mut freshness =
        row_repair_state(dataset, column, definition_version, inputs, repairs).await?;
    freshness.basis.clone_from(&basis);
    freshness.intent_id = Uuid::new_v4();

    let write =
        write_freshness_state(dataset, column, definition_version, freshness, true, None).await?;
    let intent_digest = write
        .intent_digest
        .ok_or_else(|| invalid("row repair dirty intent produced no sidecar".to_string()))?;
    Ok(RowStateToken {
        basis,
        intent_digest,
        selected_rows: repairs
            .iter()
            .map(|(fragment_id, repair)| (*fragment_id, repair.rows.clone()))
            .collect(),
    })
}

async fn row_repair_state(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    repairs: &BTreeMap<u32, RowRepair>,
) -> Result<FreshnessState> {
    if repairs.is_empty() {
        return Err(invalid("row repair has no fragments".to_string()));
    }
    for repair in repairs.values() {
        if !is_signature_hex(&repair.signature) {
            return Err(invalid(
                "row repair signature is not a 64-bit hex digest".to_string(),
            ));
        }
    }
    let live: HashSet<u32> = dataset
        .get_fragments()
        .iter()
        .map(|fragment| fragment.id() as u32)
        .collect();
    if let Some(missing) = repairs.keys().find(|id| !live.contains(id)) {
        return Err(invalid(format!(
            "row repair names fragment {missing}, which is not live"
        )));
    }

    let stored_version = field_meta(dataset, column, DEFINITION_VERSION_META_KEY);
    let definition_changed = stored_version.is_some_and(|version| version != definition_version);
    let stored = stored_freshness_state(dataset, column).await;
    let was_absent = matches!(&stored, StoredFreshnessState::Absent);
    let state_unreadable = matches!(&stored, StoredFreshnessState::Unreadable);
    let mut freshness = match stored {
        StoredFreshnessState::Present { state, .. } => state,
        StoredFreshnessState::Absent | StoredFreshnessState::Unreadable => {
            FreshnessState::default()
        }
    };

    if was_absent && !state_unreadable {
        freshness.signatures =
            signatures_for(dataset, &live.iter().copied().collect::<Vec<_>>(), inputs)?;
        freshness.row_state.clear();
        freshness.failure_coverage.clear();
        freshness.failed_rows.clear();
        freshness.basis.clear();
    }
    if state_unreadable || definition_changed {
        freshness.signatures =
            signatures_for(dataset, &live.iter().copied().collect::<Vec<_>>(), inputs)?;
        freshness.row_state = live
            .iter()
            .map(|id| (*id, DirtyRows::AllExcept(RoaringBitmap::new())))
            .collect();
        freshness.failure_coverage.clear();
        freshness.failed_rows.clear();
    } else if !was_absent {
        // The next stamp becomes the start of history replay. Record all
        // verified rewrite products, including groups outside this wave.
        let (plan, failures) =
            staleness_from_state(dataset, column, definition_version, inputs, &freshness).await?;
        freshness.inherit(plan.inherited, plan.row_dirty, failures);
    }

    for (fragment_id, repair) in repairs {
        let current = signature_of(dataset, *fragment_id, inputs)?.ok_or_else(|| {
            invalid(format!(
                "row repair fragment {fragment_id} disappeared from the latest manifest"
            ))
        })?;
        if current != repair.signature {
            return Err(invalid(format!(
                "row repair fragment {fragment_id} input basis changed before dirty intent"
            )));
        }
        let preserve = !state_unreadable
            && !definition_changed
            && freshness.signatures.get(fragment_id) == Some(&current);
        if !preserve {
            freshness.invalidate_failure_evidence([*fragment_id]);
        }
        let dirty = if preserve {
            freshness
                .row_state
                .entry(*fragment_id)
                .or_insert_with(|| DirtyRows::Rows(RoaringBitmap::new()))
        } else {
            freshness
                .row_state
                .insert(*fragment_id, DirtyRows::AllExcept(RoaringBitmap::new()));
            freshness
                .row_state
                .get_mut(fragment_id)
                .expect("row state was just inserted")
        };
        dirty.mark_dirty(&repair.rows);
        freshness.signatures.insert(*fragment_id, current);
    }
    freshness
        .signatures
        .retain(|fragment_id, _| live.contains(fragment_id));
    freshness
        .row_state
        .retain(|fragment_id, _| live.contains(fragment_id));
    freshness
        .failure_coverage
        .retain(|fragment_id, _| live.contains(fragment_id));
    freshness
        .failed_rows
        .retain(|fragment_id, _| live.contains(fragment_id));
    Ok(freshness)
}

pub fn apply_row_repair(
    rows: &mut RowStateMap,
    selections: &BTreeMap<u32, RoaringBitmap>,
    filled_rows: &BTreeMap<u32, RoaringBitmap>,
    skipped_rows: &BTreeMap<u32, RoaringBitmap>,
) -> Result<()> {
    if filled_rows
        .keys()
        .chain(skipped_rows.keys())
        .any(|fragment_id| !selections.contains_key(fragment_id))
    {
        return Err(invalid(
            "row repair result names a fragment outside its token".to_string(),
        ));
    }
    for (fragment_id, selected) in selections {
        if filled_rows
            .get(fragment_id)
            .zip(skipped_rows.get(fragment_id))
            .is_some_and(|(filled, skipped)| !(filled & skipped).is_empty())
        {
            return Err(invalid(format!(
                "row repair fragment {fragment_id} marks a row both filled and skipped"
            )));
        }
        if filled_rows
            .get(fragment_id)
            .is_some_and(|filled| !filled.is_subset(selected))
            || skipped_rows
                .get(fragment_id)
                .is_some_and(|skipped| !skipped.is_subset(selected))
        {
            return Err(invalid(format!(
                "row repair fragment {fragment_id} changes a row outside its selected set"
            )));
        }
        let state = rows
            .entry(*fragment_id)
            .or_insert_with(|| DirtyRows::Rows(RoaringBitmap::new()));
        if let Some(filled) = filled_rows.get(fragment_id) {
            state.mark_clean(filled);
        }
        if let Some(skipped) = skipped_rows.get(fragment_id) {
            state.mark_dirty(skipped);
        }
    }
    rows.retain(|_, state| !state.is_explicitly_empty());
    Ok(())
}

/// Selection and final row outcomes from a single publication.
#[doc(hidden)]
pub struct RowRepairPublication<'a> {
    pub repairs: &'a BTreeMap<u32, RowRepair>,
    pub filled: &'a BTreeMap<u32, RoaringBitmap>,
    pub skipped: &'a BTreeMap<u32, RoaringBitmap>,
    pub failures: &'a FailureEvidence,
}

/// Prepare the final row freshness without committing a separate dirty intent.
/// Install the result with the data at exactly `dataset.version() + 1`.
#[doc(hidden)]
pub async fn prepare_row_repair_publication(
    dataset: &Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    publication: &RowRepairPublication<'_>,
) -> Result<PreparedFreshness> {
    let RowRepairPublication {
        repairs,
        filled,
        skipped,
        failures,
    } = *publication;
    let selected = repairs
        .iter()
        .map(|(id, repair)| (*id, repair.rows.clone()))
        .collect();
    validate_row_repair_outcomes(&selected, filled, skipped, Some(failures))?;
    let mut state = row_repair_state(dataset, column, definition_version, inputs, repairs).await?;
    let mut outcomes = filled.clone();
    for (id, rows) in skipped {
        *outcomes.entry(*id).or_default() |= rows;
    }
    state.invalidate_failure_rows(&outcomes);
    apply_row_repair(&mut state.row_state, &selected, filled, skipped)?;
    for id in outcomes.keys() {
        let Some(dirty) = state.row_state.get(id) else {
            continue;
        };
        let fragment = dataset
            .get_fragment(*id as usize)
            .ok_or_else(|| invalid(format!("row repair fragment {id} disappeared")))?;
        let physical_rows = u32::try_from(fragment.physical_rows().await?)
            .map_err(|_| invalid(format!("row repair fragment {id} has too many rows")))?;
        let mut live = RoaringBitmap::new();
        live.insert_range(0..physical_rows);
        if let Some(deleted) = fragment.get_deletion_vector().await? {
            live -= RoaringBitmap::from(deleted.as_ref());
        }
        // AllExcept remains symbolic after marking its last live row clean.
        // Remove that state so a fully repaired fragment can be certified.
        if dirty.live_dirty_rows(&live).is_empty() {
            state.row_state.remove(id);
        }
    }
    let signatures = repairs
        .iter()
        .map(|(id, repair)| (*id, repair.signature.clone()))
        .collect();
    apply_failure_evidence(dataset, inputs, &signatures, &mut state, failures).await?;
    // There is no dirty intent to resume. An older completion token must not
    // apply to the new sidecar.
    state.basis.clear();
    state.intent_id = Uuid::nil();
    let published_fragments = outcomes.keys().copied().collect();
    prepare_refresh_metadata(
        dataset,
        column,
        definition_version,
        state,
        published_fragments,
    )
    .await
}

/// Clear rows whose publication was accepted and keep every skipped row dirty.
///
/// The token names the accepted input basis and the exact rows it may change.
/// One accepted wave can finalize disjoint fragments together, and later
/// serialized waves preserve clean rows from earlier accepted waves. A newer
/// dirty intent fences a stale non-noop finalization; exact replay of the
/// accepted transition is idempotent. This API deliberately does not invent a
/// second per-row lease.
///
/// `verified_version` is the latest version whose publication survival the
/// caller verified. With `Some`, finalization commits field metadata
/// conditionally from that exact version, so a Restore before or during the
/// commit fails instead of being rebased underneath the verified publication;
/// with `None`, it uses ordinary metadata-commit semantics and provides no
/// version fence.
#[allow(clippy::too_many_arguments)]
pub async fn finish_row_repair(
    dataset: &mut Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    token: &RowStateToken,
    filled_rows: &BTreeMap<u32, RoaringBitmap>,
    skipped_rows: &BTreeMap<u32, RoaringBitmap>,
    verified_version: Option<u64>,
) -> Result<u64> {
    finish_row_repair_impl(
        dataset,
        column,
        definition_version,
        inputs,
        token,
        filled_rows,
        skipped_rows,
        None,
        verified_version,
    )
    .await
}

/// Finalize a row repair together with the exact failure evidence observed for
/// those rows.
///
/// `failures.known_rows` must be a subset of the rows assigned either a
/// value or an explicit skipped outcome. This permits a deferral to become
/// known non-failed without turning it into a failure. `failed_rows` must be a
/// subset of `known_rows`. The same token, input-signature and version
/// fences as [`finish_row_repair`] apply.
#[allow(clippy::too_many_arguments)]
pub async fn finish_row_repair_with_failures(
    dataset: &mut Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    token: &RowStateToken,
    filled_rows: &BTreeMap<u32, RoaringBitmap>,
    skipped_rows: &BTreeMap<u32, RoaringBitmap>,
    failures: &FailureEvidence,
    verified_version: Option<u64>,
) -> Result<u64> {
    finish_row_repair_impl(
        dataset,
        column,
        definition_version,
        inputs,
        token,
        filled_rows,
        skipped_rows,
        Some(failures),
        verified_version,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finish_row_repair_impl(
    dataset: &mut Dataset,
    column: &str,
    definition_version: &str,
    inputs: &InputFields,
    token: &RowStateToken,
    filled_rows: &BTreeMap<u32, RoaringBitmap>,
    skipped_rows: &BTreeMap<u32, RoaringBitmap>,
    failures: Option<&FailureEvidence>,
    verified_version: Option<u64>,
) -> Result<u64> {
    if !is_sha256_hex(&token.intent_digest) {
        return Err(invalid("row repair token is malformed".to_string()));
    }
    validate_row_repair_outcomes(&token.selected_rows, filled_rows, skipped_rows, failures)?;
    dataset.checkout_latest().await?;
    if verified_version.is_some_and(|version| dataset.version().version != version) {
        return Err(invalid(
            "row repair latest version changed after publication verification".to_string(),
        ));
    }
    let (mut state, current_digest) = match stored_freshness_state(dataset, column).await {
        StoredFreshnessState::Present {
            state,
            digest: Some(digest),
        } => (state, digest),
        StoredFreshnessState::Present { digest: None, .. } => {
            return Err(invalid(
                "row repair token cannot name an inline freshness state".to_string(),
            ));
        }
        StoredFreshnessState::Absent | StoredFreshnessState::Unreadable => {
            return Err(invalid(
                "row repair freshness state disappeared before finalization".to_string(),
            ));
        }
    };
    if field_meta(dataset, column, DEFINITION_VERSION_META_KEY).as_deref()
        != Some(definition_version)
    {
        return Err(invalid(
            "row repair definition version changed before finalization".to_string(),
        ));
    }
    if state.basis != token.basis {
        return Err(invalid(
            "row repair token does not match the current dirty intent".to_string(),
        ));
    }
    for fragment_id in token.selected_rows.keys() {
        let expected = state.signatures.get(fragment_id).ok_or_else(|| {
            invalid(format!(
                "row repair fragment {fragment_id} lost its signature"
            ))
        })?;
        let current = signature_of(dataset, *fragment_id, inputs)?.ok_or_else(|| {
            invalid(format!(
                "row repair fragment {fragment_id} disappeared before finalization"
            ))
        })?;
        if expected != &current {
            return Err(invalid(format!(
                "row repair fragment {fragment_id} input basis changed before finalization"
            )));
        }
    }
    let before = state.clone();
    state.invalidate_failure_rows(&token.selected_rows);
    apply_row_repair(
        &mut state.row_state,
        &token.selected_rows,
        filled_rows,
        skipped_rows,
    )?;
    if let Some(failures) = failures {
        let accepted = token
            .selected_rows
            .keys()
            .map(|fragment_id| {
                state
                    .signatures
                    .get(fragment_id)
                    .cloned()
                    .map(|signature| (*fragment_id, signature))
            })
            .collect::<Option<SignatureMap>>()
            .ok_or_else(|| {
                invalid("row repair failure evidence lost an accepted signature".to_string())
            })?;
        apply_failure_evidence(dataset, inputs, &accepted, &mut state, failures).await?;
    }
    if state == before {
        return Ok(dataset.version().version);
    }
    if current_digest != token.intent_digest.as_str() {
        return Err(invalid(
            "row repair dirty intent changed before finalization".to_string(),
        ));
    }
    let (plan, failures) =
        staleness_from_state(dataset, column, definition_version, inputs, &state).await?;
    state.inherit(plan.inherited, plan.row_dirty, failures);
    state.basis = token.basis.clone();
    let write = write_freshness_state(
        dataset,
        column,
        definition_version,
        state,
        true,
        verified_version,
    )
    .await?;
    Ok(write.version)
}

pub fn validate_row_repair_outcomes(
    selection: &BTreeMap<u32, RoaringBitmap>,
    filled_rows: &BTreeMap<u32, RoaringBitmap>,
    skipped_rows: &BTreeMap<u32, RoaringBitmap>,
    failures: Option<&FailureEvidence>,
) -> Result<()> {
    if filled_rows
        .keys()
        .chain(skipped_rows.keys())
        .any(|fragment_id| !selection.contains_key(fragment_id))
    {
        return Err(invalid(
            "row repair result names a fragment outside its token".to_string(),
        ));
    }
    if let Some(failures) = failures {
        failures.validate()?;
        for (fragment_id, covered) in &failures.known_rows {
            let selected = selection.get(fragment_id).ok_or_else(|| {
                invalid(format!(
                    "failure evidence names fragment {fragment_id} outside its token"
                ))
            })?;
            let mut known = filled_rows.get(fragment_id).cloned().unwrap_or_default();
            if let Some(skipped) = skipped_rows.get(fragment_id) {
                known |= skipped;
            }
            if !covered.is_subset(selected) || !covered.is_subset(&known) {
                return Err(invalid(format!(
                    "failure evidence for fragment {fragment_id} covers rows without a final outcome"
                )));
            }
        }
        for (fragment_id, failed) in &failures.failed_rows {
            if !failures.known_rows.contains_key(fragment_id)
                || skipped_rows
                    .get(fragment_id)
                    .is_none_or(|skipped| !failed.is_subset(skipped))
            {
                return Err(invalid(format!(
                    "failed rows for fragment {fragment_id} must be an explicit skipped subset"
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::{Array, RecordBatchIterator, UInt64Array};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance::dataset::{
        MergeInsertBuilder, MergeInsertWriteMode, NewColumnTransform, WhenMatched, WhenNotMatched,
        WriteMode, WriteParams,
    };
    use lance_core::ROW_ADDR;
    use lance_file::version::ConcreteFileVersion;
    use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};

    use crate::table::computed_columns::test_support::{stamp_bindings, text_features_binding};

    const COLUMN: &str = "doubled";
    const EXPRESSION: &str = "value * 2";

    async fn fresh_function_table() -> crate::Table {
        use crate::table::computed_columns::test_support::{stamp_bindings, text_features_binding};

        let batch = arrow_array::record_batch!(
            ("title", Utf8, ["a", "b", "c", "d"]),
            ("body", Utf8, [Some("x"), None, Some("z"), Some("w")]),
            ("search_text", Utf8, ["a x", "b", "c z", "d w"]),
            ("search_token_count", Int64, [2, 1, 2, 2]),
            ("spare", Int32, [0, 0, 0, 0])
        )
        .unwrap();
        let table = crate::connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table("fresh_functions", batch)
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(WriteParams {
                    max_rows_per_file: 2,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let binding = text_features_binding("");
        stamp_bindings(&table, std::slice::from_ref(&binding)).await;
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        let inputs = fields_for_paths(dataset.schema(), &["title".into(), "body".into()]).unwrap();
        let signatures = signatures_for(&dataset, &[0, 1], &inputs).unwrap();
        for output in binding.outputs() {
            write_signatures(
                &mut dataset,
                &output.output_name,
                binding.binding_id(),
                signatures.clone(),
            )
            .await
            .unwrap();
        }
        native.dataset.update(dataset);
        table
    }

    async fn function_plan(dataset: &Dataset, column: &str) -> StalenessPlan {
        staleness_against(
            dataset,
            column,
            "fb_01K3TEXT",
            &fields_for_paths(dataset.schema(), &["title".into(), "body".into()]).unwrap(),
        )
        .await
        .unwrap()
    }

    #[rstest::rstest]
    #[case::nullable_text("text")]
    #[case::nested_text("nested")]
    #[case::blob("blob")]
    #[tokio::test]
    async fn function_write_preserves_complex_omitted_inputs(
        #[case] kind: &str,
        #[values(false, true)] merge: bool,
    ) {
        use arrow_array::{
            ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
        };

        use crate::table::computed_columns::test_support::{stamp_bindings, text_features_binding};

        let texts = Arc::new(StringArray::from(vec![
            Some("alpha"),
            None,
            Some(""),
            Some("delta"),
        ]));
        let (body_field, body): (ArrowField, ArrayRef) = match kind {
            "text" => (ArrowField::new("body", DataType::Utf8, true), texts),
            "nested" => {
                let fields = vec![ArrowField::new("text", DataType::Utf8, true)].into();
                let body = StructArray::new(
                    fields,
                    vec![texts],
                    Some(arrow_buffer::NullBuffer::from(vec![
                        true, false, true, true,
                    ])),
                );
                (
                    ArrowField::new("body", body.data_type().clone(), true),
                    Arc::new(body),
                )
            }
            "blob" => {
                let mut builder = lance::blob::BlobArrayBuilder::new(4);
                builder.push_bytes(b"alpha").unwrap();
                builder.push_null().unwrap();
                builder.push_bytes(b"").unwrap();
                builder.push_bytes(b"delta").unwrap();
                (
                    lance::blob::blob_field("body", true),
                    builder.finish().unwrap(),
                )
            }
            _ => unreachable!(),
        };
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("title", DataType::Utf8, false),
                body_field.clone(),
                ArrowField::new("search_text", DataType::Utf8, true),
                ArrowField::new("search_token_count", DataType::Int64, true),
                ArrowField::new("spare", DataType::Int32, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
                body,
                Arc::new(StringArray::from(vec!["alpha", "null", "empty", "delta"])),
                Arc::new(Int64Array::from(vec![5, 0, 0, 5])),
                Arc::new(Int32Array::from(vec![0; 4])),
            ],
        )
        .unwrap();
        let table = crate::connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table("complex_function_inputs", batch)
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(WriteParams {
                    max_rows_per_file: 2,
                    data_storage_version: Some(lance_file::version::LanceFileVersion::V2_2),
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let mut raw = serde_json::to_value(text_features_binding("")).unwrap();
        let json_field =
            lance_namespace::schema::arrow_schema_to_json(&ArrowSchema::new(vec![body_field]))
                .unwrap()
                .fields
                .remove(0);
        raw["input_schema"]["fields"][1] = serde_json::to_value(&json_field).unwrap();
        raw["inputs"][1]["arrow_type"] = serde_json::Value::String(match kind {
            "text" => "utf8".into(),
            "blob" => crate::function::FUNCTION_BLOB_V2_TYPE.into(),
            _ => serde_json::to_string(&json_field.r#type).unwrap(),
        });
        let binding = serde_json::from_value(raw).unwrap();
        stamp_bindings(&table, std::slice::from_ref(&binding)).await;
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        let inputs = fields_for_paths(dataset.schema(), &["title".into(), "body".into()]).unwrap();
        let signatures = signatures_for(&dataset, &[0, 1], &inputs).unwrap();
        for output in binding.outputs() {
            write_signatures(
                &mut dataset,
                &output.output_name,
                binding.binding_id(),
                signatures.clone(),
            )
            .await
            .unwrap();
        }
        native.dataset.update(dataset);
        if merge {
            let source = arrow_array::record_batch!(
                ("title", Utf8, ["a", "b", "c", "d"]),
                ("spare", Int32, [1, 1, 1, 1])
            )
            .unwrap();
            let mut merge = table.merge_insert(&["title"]);
            merge.when_matched_update_all(None);
            merge
                .execute(Box::new(RecordBatchIterator::new(
                    [Ok(source.clone())],
                    source.schema(),
                )))
                .await
                .unwrap();
        } else {
            table.update().column("spare", "1").execute().await.unwrap();
        }
        let dataset = native.dataset.get().await.unwrap();
        for column in ["search_text", "search_token_count"] {
            let plan = function_plan(&dataset, column).await;
            assert!(
                !plan.recompute_all && plan.dirty.is_empty() && plan.pending_fill.is_empty(),
                "{plan:?}"
            );
        }
        let mut scan = dataset.scan();
        scan.with_row_address();
        scan.project(&["title", "search_text", "search_token_count", "body"])
            .unwrap();
        let mut actual = BTreeMap::new();
        for batch in scan
            .try_into_stream()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
        {
            let titles = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let text = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let lengths = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                assert!(!text.is_null(row) && !lengths.is_null(row));
                let body = batch.column_by_name("body").unwrap();
                let input = if kind == "blob" {
                    let addresses = batch
                        .column_by_name(ROW_ADDR)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .unwrap();
                    match dataset
                        .take_blobs_by_addresses(&[addresses.value(row)], "body")
                        .await
                        .unwrap()
                        .pop()
                        .unwrap()
                    {
                        Some(file) => Some(file.read().await.unwrap().to_vec()),
                        None => None,
                    }
                } else {
                    let leaf = if kind == "nested" {
                        body.as_any()
                            .downcast_ref::<StructArray>()
                            .unwrap()
                            .column(0)
                    } else {
                        body
                    };
                    let leaf = leaf.as_any().downcast_ref::<StringArray>().unwrap();
                    (!body.is_null(row) && !leaf.is_null(row))
                        .then(|| leaf.value(row).as_bytes().to_vec())
                };
                let expected_input = match titles.value(row) {
                    "a" => Some(b"alpha".to_vec()),
                    "b" => None,
                    "c" => Some(vec![]),
                    "d" => Some(b"delta".to_vec()),
                    _ => unreachable!(),
                };
                assert_eq!(input, expected_input);
                actual.insert(
                    titles.value(row).to_string(),
                    (text.value(row).to_string(), lengths.value(row)),
                );
            }
        }
        assert_eq!(
            actual,
            BTreeMap::from([
                ("a".into(), ("alpha".into(), 5)),
                ("b".into(), ("null".into(), 0)),
                ("c".into(), ("empty".into(), 0)),
                ("d".into(), ("delta".into(), 5)),
            ])
        );
    }

    #[rstest::rstest]
    #[case::label_update(false, 1, false)]
    #[case::label_merge(true, 1, false)]
    #[case::identical_merge(true, 0, false)]
    #[case::mixed_update_insert(true, 1, true)]
    #[tokio::test]
    async fn function_write_preserves_unchanged_inputs(
        #[case] merge: bool,
        #[case] spare: i32,
        #[case] insert: bool,
    ) {
        use crate::query::ExecutableQuery;

        let table = fresh_function_table().await;
        let version = if merge {
            let titles = if insert {
                vec!["a", "c", "e"]
            } else {
                vec!["a", "c"]
            };
            let batch = arrow_array::record_batch!(
                ("title", Utf8, titles.clone()),
                ("spare", Int32, vec![spare; titles.len()])
            )
            .unwrap();
            let mut merge = table.merge_insert(&["title"]);
            merge.when_matched_update_all(None);
            if insert {
                merge.when_not_matched_insert_all();
            }
            merge
                .execute(Box::new(RecordBatchIterator::new(
                    [Ok(batch.clone())],
                    batch.schema(),
                )))
                .await
                .unwrap()
                .version
        } else {
            table
                .update()
                .only_if("title IN ('a', 'c')")
                .column("spare", spare.to_string())
                .execute()
                .await
                .unwrap()
                .version
        };
        assert_eq!(version, table.version().await.unwrap());
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        for column in ["search_text", "search_token_count"] {
            let stale = function_plan(&dataset, column).await;
            assert!(
                !stale.recompute_all && stale.dirty.is_empty() && stale.row_dirty.is_empty(),
                "{stale:?}"
            );
            assert_eq!(stale.pending_fill.is_empty(), !insert, "{stale:?}");
        }
        let batches = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut values = BTreeMap::new();
        for batch in batches {
            let titles = batch
                .column_by_name("title")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            let outputs = batch
                .column_by_name("search_text")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                values.insert(
                    titles.value(i).to_string(),
                    (!outputs.is_null(i)).then(|| outputs.value(i).to_string()),
                );
            }
        }
        for (title, output) in [("a", "a x"), ("b", "b"), ("c", "c z"), ("d", "d w")] {
            assert_eq!(values[title].as_deref(), Some(output));
        }
        assert_eq!(values.len(), if insert { 5 } else { 4 });
        if insert {
            assert_eq!(values["e"], None, "new rows still need Function evaluation");
            prune_sidecars(&dataset, true).await.unwrap();
            assert!(
                !function_plan(&dataset, "search_text")
                    .await
                    .pending_fill
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn function_write_prunes_outcomes_for_replaced_fragments() {
        let table = fresh_function_table().await;
        let mut dataset = table
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .as_ref()
            .clone();
        let inputs = fields_for_paths(dataset.schema(), &["title".into(), "body".into()]).unwrap();
        let signatures = signatures_for(&dataset, &[0, 1], &inputs).unwrap();
        let failures = FailureEvidence {
            known_rows: BTreeMap::from([
                (0, RoaringBitmap::from_iter([0, 1])),
                (1, RoaringBitmap::from_iter([0, 1])),
            ]),
            failed_rows: BTreeMap::from([(1, RoaringBitmap::from_iter([1]))]),
        };
        for column in ["search_text", "search_token_count"] {
            record_freshness_with_failures(
                &mut dataset,
                None,
                column,
                "fb_01K3TEXT",
                &inputs,
                signatures.clone(),
                &failures,
            )
            .await
            .unwrap();
        }

        // Replace all of fragment 0, insert one uncomputed row, and leave
        // fragment 1 (including its retained failure evidence) untouched.
        let source = arrow_array::record_batch!(
            ("title", Utf8, ["a", "b", "e"]),
            ("spare", Int32, [1, 1, 1])
        )
        .unwrap();
        let mut merge =
            MergeInsertBuilder::try_new(Arc::new(dataset), vec!["title".into()]).unwrap();
        merge.when_matched(WhenMatched::UpdateAll);
        merge.when_not_matched(WhenNotMatched::InsertAll);
        let (merged, stats) = merge
            .try_build()
            .unwrap()
            .execute_reader(Box::new(RecordBatchIterator::new(
                [Ok(source.clone())],
                source.schema(),
            )))
            .await
            .unwrap();
        let mut dataset = merged.as_ref().clone();
        assert!(!dataset.get_fragments().iter().any(|f| f.id() == 0));
        assert!(dataset.get_fragments().iter().any(|f| f.id() == 1));
        preserve_function_freshness(
            &mut dataset,
            FunctionWrite::Merge {
                source_schema: &source.schema(),
                on: &["title".into()],
                num_inserted_rows: stats.num_inserted_rows,
            },
        )
        .await
        .unwrap();

        let reopened = dataset
            .checkout_version(dataset.version().version)
            .await
            .unwrap();
        for column in ["search_text", "search_token_count"] {
            let StrictFreshness::Certified {
                staleness,
                failures,
            } = strict_freshness_against(&reopened, column, "fb_01K3TEXT", &inputs)
                .await
                .unwrap()
            else {
                panic!("the preserved sidecar should retain failure evidence");
            };
            assert_eq!(
                failures.known_rows,
                BTreeMap::from([(1, RoaringBitmap::from_iter([0, 1]))])
            );
            assert_eq!(
                failures.failed_rows,
                BTreeMap::from([(1, RoaringBitmap::from_iter([1]))])
            );
            assert_eq!(staleness.pending_fill.len(), 1);
        }
    }

    #[tokio::test]
    async fn input_update_dirties_only_the_updated_rows_and_retains_outputs() {
        let table = fresh_function_table().await;
        let result = table
            .update()
            .only_if("title = 'a'")
            .column("body", "'changed'")
            .execute()
            .await
            .unwrap();
        assert_eq!(result.rows_updated, 1);
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        for output in ["search_text", "search_token_count"] {
            let stale = function_plan(&dataset, output).await;
            let mut dirty_rows = 0;
            for fragment in dataset.get_fragments() {
                if stale.needs_recompute(fragment.id() as u32) {
                    let batch = fragment
                        .scan()
                        .project(&["title"])
                        .unwrap()
                        .try_into_batch()
                        .await
                        .unwrap();
                    let titles = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap();
                    assert!(titles.iter().all(|title| title == Some("a")), "{stale:?}");
                    dirty_rows += batch.num_rows();
                }
            }
            assert_eq!(dirty_rows, 1, "{stale:?}");
        }
        assert_eq!(table.count_rows(Some("title = 'a' AND body = 'changed' AND search_text = 'a x' AND search_token_count = 2".into())).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn input_update_keeps_an_independent_function_binding_fresh() {
        let batch = arrow_array::record_batch!(
            ("title", Utf8, ["a", "b", "c", "d"]),
            ("body", Utf8, ["x", "y", "z", "w"]),
            ("search_text", Utf8, ["a x", "b y", "c z", "d w"]),
            ("search_token_count", Int64, [2, 2, 2, 2]),
            ("search_text_other", Utf8, ["a a", "b b", "c c", "d d"]),
            ("search_token_count_other", Int64, [2, 2, 2, 2])
        )
        .unwrap();
        let table = crate::connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table("independent_functions", batch)
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(WriteParams {
                    max_rows_per_file: 2,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let mut other = serde_json::to_value(text_features_binding("_other")).unwrap();
        other["inputs"][1]["field_path"] = serde_json::json!("title");
        other["inputs"][1]["field_id"] = other["inputs"][0]["field_id"].clone();
        let bindings = [
            text_features_binding(""),
            serde_json::from_value(other).unwrap(),
        ];
        stamp_bindings(&table, &bindings).await;
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        for binding in &bindings {
            let paths = binding
                .inputs()
                .iter()
                .map(|input| input.field_path.clone())
                .collect::<Vec<_>>();
            let inputs = fields_for_paths(dataset.schema(), &paths).unwrap();
            let signatures = signatures_for(&dataset, &[0, 1], &inputs).unwrap();
            for output in binding.outputs() {
                write_signatures(
                    &mut dataset,
                    &output.output_name,
                    binding.binding_id(),
                    signatures.clone(),
                )
                .await
                .unwrap();
            }
        }
        native.dataset.update(dataset);
        table
            .update()
            .only_if("title = 'a'")
            .column("body", "'changed'")
            .execute()
            .await
            .unwrap();
        let dataset = native.dataset.get().await.unwrap();
        assert!(
            function_plan(&dataset, "search_text")
                .await
                .needs_recompute(2)
        );
        let other = &bindings[1];
        let inputs = fields_for_paths(dataset.schema(), &["title".into()]).unwrap();
        for output in other.outputs() {
            let stale =
                staleness_against(&dataset, &output.output_name, other.binding_id(), &inputs)
                    .await
                    .unwrap();
            assert!(
                !stale.recompute_all && stale.dirty.is_empty() && stale.row_dirty.is_empty(),
                "{stale:?}"
            );
        }
    }

    #[tokio::test]
    async fn input_merge_dirties_only_the_updated_rows_and_retains_outputs() {
        let table = fresh_function_table().await;
        let source =
            arrow_array::record_batch!(("title", Utf8, ["a"]), ("body", Utf8, ["changed"]))
                .unwrap();
        let mut merge = table.merge_insert(&["title"]);
        merge.when_matched_update_all(None);
        let result = merge
            .execute(Box::new(RecordBatchIterator::new(
                [Ok(source.clone())],
                source.schema(),
            )))
            .await
            .unwrap();
        assert_eq!(result.num_updated_rows, 1);
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        for output in ["search_text", "search_token_count"] {
            let stale = function_plan(&dataset, output).await;
            let mut dirty_rows = 0;
            for fragment in dataset.get_fragments() {
                if stale.needs_recompute(fragment.id() as u32) {
                    let batch = fragment
                        .scan()
                        .project(&["title"])
                        .unwrap()
                        .try_into_batch()
                        .await
                        .unwrap();
                    let titles = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap();
                    assert!(titles.iter().all(|title| title == Some("a")), "{stale:?}");
                    dirty_rows += batch.num_rows();
                }
            }
            assert_eq!(dirty_rows, 1, "{stale:?}");
        }
        assert_eq!(table.count_rows(Some("title = 'a' AND body = 'changed' AND search_text = 'a x' AND search_token_count = 2".into())).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn input_merge_keeps_an_independent_function_binding_fresh() {
        let batch = arrow_array::record_batch!(
            ("title", Utf8, ["a", "b", "c", "d"]),
            ("body", Utf8, ["x", "y", "z", "w"]),
            ("search_text", Utf8, ["a x", "b y", "c z", "d w"]),
            ("search_token_count", Int64, [2, 2, 2, 2]),
            ("search_text_other", Utf8, ["a a", "b b", "c c", "d d"]),
            ("search_token_count_other", Int64, [2, 2, 2, 2])
        )
        .unwrap();
        let table = crate::connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_table("independent_merge", batch)
            .write_options(crate::table::WriteOptions {
                lance_write_params: Some(WriteParams {
                    max_rows_per_file: 2,
                    ..Default::default()
                }),
            })
            .execute()
            .await
            .unwrap();
        let mut other = serde_json::to_value(text_features_binding("_other")).unwrap();
        other["inputs"][1]["field_path"] = serde_json::json!("title");
        other["inputs"][1]["field_id"] = other["inputs"][0]["field_id"].clone();
        let bindings = [
            text_features_binding(""),
            serde_json::from_value(other).unwrap(),
        ];
        stamp_bindings(&table, &bindings).await;
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        for binding in &bindings {
            let paths = binding
                .inputs()
                .iter()
                .map(|input| input.field_path.clone())
                .collect::<Vec<_>>();
            let inputs = fields_for_paths(dataset.schema(), &paths).unwrap();
            let signatures = signatures_for(&dataset, &[0, 1], &inputs).unwrap();
            for output in binding.outputs() {
                write_signatures(
                    &mut dataset,
                    &output.output_name,
                    binding.binding_id(),
                    signatures.clone(),
                )
                .await
                .unwrap();
            }
        }
        native.dataset.update(dataset);
        let source =
            arrow_array::record_batch!(("title", Utf8, ["a"]), ("body", Utf8, ["changed"]))
                .unwrap();
        let mut merge = table.merge_insert(&["title"]);
        merge.when_matched_update_all(None);
        merge
            .execute(Box::new(RecordBatchIterator::new(
                [Ok(source.clone())],
                source.schema(),
            )))
            .await
            .unwrap();
        let dataset = native.dataset.get().await.unwrap();
        assert!(
            function_plan(&dataset, "search_text")
                .await
                .needs_recompute(2)
        );
        let other = &bindings[1];
        let inputs = fields_for_paths(dataset.schema(), &["title".into()]).unwrap();
        for output in other.outputs() {
            let stale =
                staleness_against(&dataset, &output.output_name, other.binding_id(), &inputs)
                    .await
                    .unwrap();
            assert!(
                !stale.recompute_all && stale.dirty.is_empty() && stale.row_dirty.is_empty(),
                "{stale:?}"
            );
        }
    }

    #[rstest::rstest]
    #[case::same_definition(false)]
    #[case::changed_definition(true)]
    #[tokio::test]
    async fn partial_refresh_preserves_only_current_definition(#[case] changed: bool) {
        let table = fresh_function_table().await;
        let batch =
            arrow_array::record_batch!(("title", Utf8, ["a", "e"]), ("spare", Int32, [1, 1]))
                .unwrap();
        let mut merge = table.merge_insert(&["title"]);
        merge.when_matched_update_all(None);
        merge.when_not_matched_insert_all();
        merge
            .execute(Box::new(RecordBatchIterator::new(
                [Ok(batch.clone())],
                batch.schema(),
            )))
            .await
            .unwrap();
        let mut dataset = table
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap()
            .as_ref()
            .clone();
        let inputs = fields_for_paths(dataset.schema(), &["title".into(), "body".into()]).unwrap();
        let before = function_plan(&dataset, "search_text").await;
        assert!(!before.pending_fill.is_empty());
        assert!(before.dirty.is_empty());
        // Refresh only the untouched fragment. Retained values elsewhere
        // still belong to the old definition, even though their inputs match.
        let definition = if changed {
            "new-function-version"
        } else {
            "fb_01K3TEXT"
        };
        let pinned = dataset.clone();
        let stale = staleness_against(&pinned, "search_text", definition, &inputs)
            .await
            .unwrap();
        let computed = signatures_for(&dataset, &[1], &inputs).unwrap();
        assert_eq!(computed.len(), 1);
        record_freshness(
            &mut dataset,
            Some((&pinned, &stale)),
            "search_text",
            definition,
            &inputs,
            computed,
        )
        .await
        .unwrap();
        let after = staleness_against(&dataset, "search_text", definition, &inputs)
            .await
            .unwrap();
        assert!(!after.is_dirty(1), "{after:?}");
        if changed {
            for fragment in dataset.get_fragments().iter().filter(|f| f.id() != 1) {
                assert!(after.is_dirty(fragment.id() as u32), "{after:?}");
            }
            assert!(after.pending_fill.is_empty(), "{after:?}");
        } else {
            assert_eq!(after.pending_fill, before.pending_fill);
            assert!(after.dirty.is_empty(), "{after:?}");
        }
    }

    #[tokio::test]
    async fn function_write_retains_pending_fill_across_another_update() {
        let table = fresh_function_table().await;
        let batch =
            arrow_array::record_batch!(("title", Utf8, ["e"]), ("spare", Int32, [1])).unwrap();
        let mut merge = table.merge_insert(&["title"]);
        merge.when_not_matched_insert_all();
        merge
            .execute(Box::new(RecordBatchIterator::new(
                [Ok(batch.clone())],
                batch.schema(),
            )))
            .await
            .unwrap();
        table
            .update()
            .only_if("title = 'e'")
            .column("spare", "2")
            .execute()
            .await
            .unwrap();
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        let stale = function_plan(&dataset, "search_text").await;
        assert!(stale.dirty.is_empty(), "{stale:?}");
        assert_eq!(
            stale.pending_fill.keys().copied().collect::<Vec<_>>(),
            vec![3]
        );

        write_signatures(
            &mut dataset,
            "search_text",
            "fb_01K3TEXT",
            stale.pending_fill,
        )
        .await
        .unwrap();
        assert!(
            function_plan(&dataset, "search_text")
                .await
                .pending_fill
                .is_empty()
        );
        // An older pending-fill reference must not override a later completed
        // stamp or make a genuinely changed input fresh.
        let changed = lance::dataset::UpdateBuilder::new(Arc::new(dataset))
            .update_where("title = 'e'")
            .unwrap()
            .set("body", "'changed'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        assert!(
            function_plan(&changed.new_dataset, "search_text")
                .await
                .is_dirty(4)
        );
    }

    #[rstest::rstest]
    #[case::dirty_source("a", true)]
    #[case::unrelated_dirty_fragment("c", false)]
    #[tokio::test]
    async fn function_write_preserves_pending_repairs(
        #[case] title: &str,
        #[case] dirty_product: bool,
    ) {
        let table = fresh_function_table().await;
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        let inputs = fields_for_paths(dataset.schema(), &["title".into(), "body".into()]).unwrap();
        let signature = signatures_for(&dataset, &[0], &inputs).unwrap()[&0].clone();
        begin_row_repair(
            &mut dataset,
            "search_text",
            "fb_01K3TEXT",
            &inputs,
            "pending-refresh",
            &BTreeMap::from([(
                0,
                RowRepair {
                    signature,
                    rows: RoaringBitmap::from_iter([0]),
                },
            )]),
        )
        .await
        .unwrap();
        let prior = stored_row_states(&dataset, "search_text").await;
        native.dataset.update(dataset);
        table
            .update()
            .only_if(format!("title = '{title}'"))
            .column("spare", "1")
            .execute()
            .await
            .unwrap();
        let dataset = native.dataset.get().await.unwrap();
        let stale = function_plan(&dataset, "search_text").await;
        assert_eq!(stale.is_dirty(2), dirty_product, "{stale:?}");
        assert_eq!(stored_row_states(&dataset, "search_text").await, prior);
    }

    #[rstest::rstest]
    #[case::input("body", "'changed'")]
    #[case::output("search_text", "'uncomputed'")]
    #[tokio::test]
    async fn function_write_does_not_certify_changed_values(
        #[case] column: &str,
        #[case] value: &str,
    ) {
        let table = fresh_function_table().await;
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        let result = lance::dataset::UpdateBuilder::new(dataset)
            .update_where("title = 'a'")
            .unwrap()
            .set(column, value)
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        let mut after = result.new_dataset.as_ref().clone();
        let version = after.version().version;
        preserve_function_freshness(
            &mut after,
            FunctionWrite::Update {
                columns: &[column.into()],
            },
        )
        .await
        .unwrap();
        assert_eq!(after.version().version, version);
        assert!(function_plan(&after, "search_text").await.is_dirty(2));
    }

    #[rstest::rstest]
    #[case::input_same_rows("body", "a", true, 1)]
    #[case::input_other_rows("body", "c", false, 1)]
    #[case::input_no_rows("body", "missing", false, 0)]
    #[case::output_same_rows("search_text", "a", true, 1)]
    #[case::output_other_rows("search_text", "c", false, 1)]
    #[case::output_no_rows("search_text", "missing", false, 0)]
    #[tokio::test]
    async fn function_write_preserves_prior_invalidation(
        #[case] changed_column: &str,
        #[case] title: &str,
        #[case] dirty_product: bool,
        #[case] expected_updated_rows: u64,
    ) {
        let table = fresh_function_table().await;
        let native = table.as_native().unwrap();
        let result = lance::dataset::UpdateBuilder::new(native.dataset.get().await.unwrap())
            .update_where("title = 'a'")
            .unwrap()
            .set(changed_column, "'changed'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        assert!(
            function_plan(&result.new_dataset, "search_text")
                .await
                .is_dirty(2)
        );
        native.dataset.update(result.new_dataset.as_ref().clone());

        let before_version = table.version().await.unwrap();
        let update = table
            .update()
            .only_if(format!("title = '{title}'"))
            .column("spare", "1")
            .execute()
            .await
            .unwrap();
        assert_eq!(update.rows_updated, expected_updated_rows);
        let dataset = native.dataset.get().await.unwrap();
        if expected_updated_rows == 0 {
            assert_eq!(update.version, before_version);
            assert_eq!(dataset.version().version, before_version);
        }
        let stale = function_plan(&dataset, "search_text").await;
        assert_eq!(stale.is_dirty(3), dirty_product, "{stale:?}");
        if !dirty_product {
            assert!(
                stale.is_dirty(2),
                "the earlier invalidation was lost: {stale:?}"
            );
        }
    }

    #[tokio::test]
    async fn function_write_keeps_a_changed_definition_stale() {
        let table = fresh_function_table().await;
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        dataset
            .update_field_metadata()
            .update(
                "search_text",
                [(DEFINITION_VERSION_META_KEY, Some("old-function-version"))],
            )
            .unwrap()
            .await
            .unwrap();
        native.dataset.update(dataset);
        table.update().column("spare", "1").execute().await.unwrap();
        assert!(
            function_plan(native.dataset.get().await.unwrap().as_ref(), "search_text")
                .await
                .recompute_all
        );
    }

    #[rstest::rstest]
    #[case::delete(false)]
    #[case::restore(true)]
    #[tokio::test]
    async fn function_write_cannot_stamp_over_a_concurrent_commit(#[case] restore: bool) {
        let table = fresh_function_table().await;
        let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
        let before_version = dataset.version().version;
        let result = lance::dataset::UpdateBuilder::new(dataset)
            .update_where("title = 'a'")
            .unwrap()
            .set("spare", "1")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        let mut staged = result.new_dataset.as_ref().clone();
        let mut concurrent = staged.clone();
        if restore {
            concurrent = concurrent.checkout_version(before_version).await.unwrap();
            concurrent.restore().await.unwrap();
        } else {
            concurrent.delete("title = 'd'").await.unwrap();
        }
        let current_version = concurrent.version().version;
        let before = field_meta(&concurrent, "search_text", SOURCE_SIGNATURE_META_KEY);
        assert!(
            preserve_function_freshness(
                &mut staged,
                FunctionWrite::Update {
                    columns: &["spare".into()]
                }
            )
            .await
            .is_err()
        );
        concurrent.checkout_latest().await.unwrap();
        assert_eq!(concurrent.version().version, current_version);
        assert_eq!(
            field_meta(&concurrent, "search_text", SOURCE_SIGNATURE_META_KEY),
            before
        );
    }

    #[tokio::test]
    async fn function_write_retains_inherited_compaction_freshness() {
        let table = fresh_function_table().await;
        let native = table.as_native().unwrap();
        let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
        compact(&mut dataset).await;
        assert!(
            !function_plan(&dataset, "search_text")
                .await
                .inherited
                .is_empty()
        );
        native.dataset.update(dataset);
        table
            .update()
            .only_if("title = 'a'")
            .column("spare", "1")
            .execute()
            .await
            .unwrap();
        let dataset = native.dataset.get().await.unwrap();
        let stale = function_plan(&dataset, "search_text").await;
        assert!(stale.dirty.is_empty(), "{stale:?}");
        assert_eq!(dataset.get_fragments().len(), 2);
    }

    /// Two fragments of 50 rows, `id` and `value`, with `doubled` declared
    /// all-null against `value`, tracked from birth.
    async fn table(uri: &str) -> Dataset {
        let batch = arrow_array::record_batch!(
            ("id", Int32, (0..100).collect::<Vec<i32>>()),
            ("value", Int32, (0..100).collect::<Vec<i32>>())
        )
        .unwrap();
        let schema = batch.schema();
        let mut dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            uri,
            Some(WriteParams {
                mode: WriteMode::Create,
                max_rows_per_file: 50,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let mut metadata = std::collections::HashMap::from([
            (
                crate::table::computed_columns::COMPUTED_COLUMN_META_KEY.to_string(),
                "true".to_string(),
            ),
            (
                crate::table::computed_columns::EXPRESSION_META_KEY.to_string(),
                EXPRESSION.to_string(),
            ),
        ]);
        metadata.insert(SOURCE_SIGNATURE_META_KEY.to_string(), "{}".to_string());
        dataset
            .add_columns(
                NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(vec![
                    ArrowField::new(COLUMN, DataType::Int64, true).with_metadata(metadata),
                ]))),
                None,
                None,
            )
            .await
            .unwrap();
        dataset
    }

    fn inputs(dataset: &Dataset) -> InputFields {
        fields_for_paths(dataset.schema(), &["value".to_string()]).unwrap()
    }

    async fn plan(dataset: &Dataset) -> StalenessPlan {
        staleness_against(
            dataset,
            COLUMN,
            &definition_version(EXPRESSION),
            &inputs(dataset),
        )
        .await
        .unwrap()
    }

    async fn stamp_all(dataset: &mut Dataset) {
        let ids = inputs(dataset);
        let frags: Vec<u32> = dataset
            .get_fragments()
            .iter()
            .map(|f| f.id() as u32)
            .collect();
        let entries = signatures_for(dataset, &frags, &ids).unwrap();
        write_signatures(dataset, COLUMN, &definition_version(EXPRESSION), entries)
            .await
            .unwrap();
    }

    async fn stamp_v2(
        dataset: &mut Dataset,
        column: &str,
        definition: &str,
        entries: SignatureMap,
    ) {
        let reference = write_sidecar_bytes(
            dataset,
            encode_v2_sidecar(&FreshnessState {
                signatures: entries,
                ..Default::default()
            })
            .unwrap(),
        )
        .await
        .unwrap();
        let describes = dataset.version().version.to_string();
        dataset
            .update_field_metadata()
            .update(
                column,
                [
                    (SOURCE_SIGNATURE_META_KEY.to_string(), reference),
                    (
                        DEFINITION_VERSION_META_KEY.to_string(),
                        definition.to_string(),
                    ),
                    (RECORDED_AT_VERSION_META_KEY.to_string(), describes),
                ],
            )
            .unwrap()
            .await
            .unwrap();
    }

    fn fragment_signature(dataset: &Dataset, fragment_id: u32) -> String {
        signature_of(dataset, fragment_id, &inputs(dataset))
            .unwrap()
            .unwrap()
    }

    fn repair(dataset: &Dataset, fragment_id: u32, rows: RoaringBitmap) -> RowRepair {
        RowRepair {
            signature: fragment_signature(dataset, fragment_id),
            rows,
        }
    }

    #[test]
    fn unified_sidecar_round_trips_partial_clean_exceptions() {
        let state = FreshnessState {
            signatures: SignatureMap::from([
                (3, "0000000000000003".to_string()),
                (7, "0000000000000007".to_string()),
            ]),
            basis: "job-generation".to_string(),
            intent_id: Uuid::from_u128(7),
            row_state: RowStateMap::from([
                (3, DirtyRows::Rows(RoaringBitmap::from_iter([1, 4, 9]))),
                (7, DirtyRows::AllExcept(RoaringBitmap::from_iter([0, 2]))),
            ]),
            failure_coverage: FailureRows::from([
                (3, RoaringBitmap::from_iter([1, 2, 4, 9])),
                (7, RoaringBitmap::from_iter([0, 1, 2, 3])),
            ]),
            failed_rows: FailureRows::from([
                (3, RoaringBitmap::from_iter([1])),
                (7, RoaringBitmap::from_iter([1, 3])),
            ]),
            failure_evidence_recorded: true,
        };
        let encoded = encode_sidecar(&state).unwrap();
        assert_eq!(encoded[4], SIDECAR_FORMAT);
        assert!(
            decode_legacy_sidecar(&encoded).is_err(),
            "an old reader must reject the row-aware format"
        );
        assert_eq!(decode_sidecar(&encoded).unwrap(), state);
    }

    #[test]
    fn legacy_sidecar_is_read_as_clean_rows() {
        let signatures = SignatureMap::from([
            (1, "0000000000000001".to_string()),
            (2, "0000000000000002".to_string()),
        ]);
        let state = decode_sidecar(&encode_legacy_sidecar(&signatures).unwrap()).unwrap();
        assert_eq!(state.signatures, signatures);
        assert!(state.row_state.is_empty());
        assert!(state.failure_coverage.is_empty());
        assert!(state.failed_rows.is_empty());
        assert!(!state.failure_evidence_recorded);
        assert!(state.basis.is_empty());
    }

    #[test]
    fn v2_sidecar_decodes_with_unknown_failure_evidence() {
        let state = FreshnessState {
            signatures: SignatureMap::from([(1, "0000000000000001".to_string())]),
            row_state: RowStateMap::from([(1, DirtyRows::Rows(RoaringBitmap::from_iter([2, 3])))]),
            basis: "legacy-intent".to_string(),
            intent_id: Uuid::from_u128(1),
            ..Default::default()
        };
        let decoded = decode_sidecar(&encode_v2_sidecar(&state).unwrap()).unwrap();
        assert_eq!(decoded, state);
        assert!(decoded.failure_coverage.is_empty());
        assert!(decoded.failed_rows.is_empty());
        assert!(!decoded.failure_evidence_recorded);
    }

    #[tokio::test]
    async fn a_first_partial_write_keeps_untouched_legacy_rows_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let entries = signatures_for(&dataset, &[0, 1], &ids).unwrap();
        stamp_v2(&mut dataset, COLUMN, &definition, entries).await;

        let StrictFreshness::Uncertified { staleness } =
            strict_freshness_against(&dataset, COLUMN, &definition, &ids)
                .await
                .unwrap()
        else {
            panic!("the v2 sidecar should yield a readable uncertified plan");
        };
        assert_eq!(staleness, StalenessPlan::default());

        let selected = RoaringBitmap::from_iter([1, 2]);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, selected.clone()))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "legacy-partial",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair_with_failures(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([2]))]),
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            &FailureEvidence {
                known_rows: BTreeMap::from([(0, selected)]),
                failed_rows: BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            },
            None,
        )
        .await
        .unwrap();

        let StrictFreshness::Certified {
            staleness,
            failures,
        } = strict_freshness_against(&dataset, COLUMN, &definition, &ids)
            .await
            .unwrap()
        else {
            panic!("partial v3 evidence is still readable");
        };
        assert_eq!(
            staleness.row_dirty.get(&0),
            Some(&DirtyRows::Rows(RoaringBitmap::from_iter([1])))
        );
        assert_eq!(
            failures.known_rows.get(&0),
            Some(&RoaringBitmap::from_iter([1, 2])),
            "only the rows this partial publication observed are covered"
        );
        assert_eq!(
            failures.failed_rows.get(&0),
            Some(&RoaringBitmap::from_iter([1]))
        );
        assert!(
            !failures.known_rows.contains_key(&1),
            "the untouched legacy fragment remains unknown"
        );
    }

    #[tokio::test]
    async fn a_successful_retry_clears_only_its_failed_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let signatures = signatures_for(&dataset, &[0, 1], &ids).unwrap();
        stamp_v2(&mut dataset, COLUMN, &definition, signatures).await;

        let first_selected = RoaringBitmap::from_iter([1, 2]);
        let first_repairs = BTreeMap::from([(0, repair(&dataset, 0, first_selected.clone()))]);
        let first = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "failed-wave",
            &first_repairs,
        )
        .await
        .unwrap();
        finish_row_repair_with_failures(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &first,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([2]))]),
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            &FailureEvidence {
                known_rows: BTreeMap::from([(0, first_selected)]),
                failed_rows: BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            },
            None,
        )
        .await
        .unwrap();

        let retry_selected = RoaringBitmap::from_iter([1]);
        let retry_repairs = BTreeMap::from([(0, repair(&dataset, 0, retry_selected.clone()))]);
        let retry = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "successful-retry",
            &retry_repairs,
        )
        .await
        .unwrap();
        finish_row_repair_with_failures(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &retry,
            &BTreeMap::from([(0, retry_selected.clone())]),
            &BTreeMap::new(),
            &FailureEvidence {
                known_rows: BTreeMap::from([(0, retry_selected)]),
                failed_rows: BTreeMap::new(),
            },
            None,
        )
        .await
        .unwrap();

        let StrictFreshness::Certified { failures, .. } =
            strict_freshness_against(&dataset, COLUMN, &definition, &ids)
                .await
                .unwrap()
        else {
            panic!("status should remain readable");
        };
        assert!(!failures.failed_rows.contains_key(&0));
        assert_eq!(
            failures.known_rows.get(&0),
            Some(&RoaringBitmap::from_iter([1, 2]))
        );
    }

    #[tokio::test]
    async fn an_old_attempt_cannot_rewrite_a_newer_signature_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let old = dataset.clone();
        let old_inputs = ids.clone();
        let old_signature = signature_of(&old, 0, &old_inputs).unwrap().unwrap();

        rewrite_value(&mut dataset, 0).await;
        let new_signature = signature_of(&dataset, 0, &inputs(&dataset))
            .unwrap()
            .unwrap();
        assert_ne!(old_signature, new_signature);

        let current_entries = signatures_for(&dataset, &[0, 1], &inputs(&dataset)).unwrap();
        write_signatures(&mut dataset, COLUMN, &definition, current_entries.clone())
            .await
            .unwrap();
        let StoredFreshnessState::Present {
            state: mut current_state,
            ..
        } = stored_freshness_state(&dataset, COLUMN).await
        else {
            panic!("new attempt state");
        };
        current_state
            .failure_coverage
            .insert(0, RoaringBitmap::from_iter([3, 4]));
        current_state
            .failed_rows
            .insert(0, RoaringBitmap::from_iter([4]));
        let write = write_freshness_state(
            &mut dataset,
            COLUMN,
            &definition,
            current_state.clone(),
            false,
            None,
        )
        .await
        .unwrap();
        assert!(write.version > 0);
        let new_evidence = FailureEvidence {
            known_rows: current_state.failure_coverage.clone(),
            failed_rows: current_state.failed_rows.clone(),
        };

        let record = record_freshness_with_failures(
            &mut dataset,
            None,
            COLUMN,
            &definition,
            &old_inputs,
            SignatureMap::from([(0, old_signature)]),
            &FailureEvidence {
                known_rows: BTreeMap::from([(0, RoaringBitmap::from_iter([1, 2]))]),
                failed_rows: BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            },
        )
        .await
        .unwrap();
        assert_eq!((record.recorded, record.moved), (0, 1));

        let StrictFreshness::Certified { failures, .. } =
            strict_freshness_against(&dataset, COLUMN, &definition, &inputs(&dataset))
                .await
                .unwrap()
        else {
            panic!("current signature evidence should remain readable");
        };
        assert_eq!(failures.known_rows, new_evidence.known_rows);
        assert_eq!(failures.failed_rows, new_evidence.failed_rows);
        assert_eq!(
            failures.failed_rows.get(&0),
            Some(&RoaringBitmap::from_iter([4])),
            "old S1 failure must not replace the S2 failure"
        );
        assert!(!failures.known_rows.contains_key(&1));
    }

    #[test]
    fn failure_evidence_must_be_a_subset_of_coverage() {
        let state = FreshnessState {
            signatures: SignatureMap::from([(3, "0000000000000003".to_string())]),
            failure_coverage: FailureRows::from([(3, RoaringBitmap::from_iter([1]))]),
            failed_rows: FailureRows::from([(3, RoaringBitmap::from_iter([2]))]),
            ..Default::default()
        };
        let error = encode_sidecar(&state).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("failed rows are not covered by failure evidence"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn prepared_row_freshness_is_only_visible_in_its_publishing_version() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut dataset = table(uri).await;
        stamp_all(&mut dataset).await;
        let before = dataset.version().version;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let selected = RoaringBitmap::from_iter([1, 2]);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, selected.clone()))]);
        let failed = BTreeMap::from([(0, RoaringBitmap::from_iter([2]))]);
        let prepared = prepare_row_repair_publication(
            &dataset,
            COLUMN,
            &definition,
            &ids,
            &RowRepairPublication {
                repairs: &repairs,
                filled: &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
                skipped: &failed,
                failures: &FailureEvidence {
                    known_rows: BTreeMap::from([(0, selected.clone())]),
                    failed_rows: failed.clone(),
                },
            },
        )
        .await
        .unwrap();
        assert!(prepared.clean_fragments.is_empty());
        let reader = Dataset::open(uri).await.unwrap();
        assert_eq!(reader.version().version, before);
        assert!(!plan(&reader).await.needs_recompute(0));

        dataset
            .update_field_metadata()
            .update(COLUMN, prepared.updates)
            .unwrap()
            .with_expected_latest_version(before)
            .await
            .unwrap();
        let reader = Dataset::open(uri)
            .await
            .unwrap()
            .checkout_version(before + 1)
            .await
            .unwrap();
        let StrictFreshness::Certified {
            staleness,
            failures,
        } = strict_freshness_against(&reader, COLUMN, &definition, &ids)
            .await
            .unwrap()
        else {
            panic!("the existing reader should see a complete failure certificate");
        };
        assert_eq!(failures.known_rows[&0], selected);
        assert_eq!(failures.failed_rows, failed);
        assert_eq!(
            staleness.row_dirty[&0].live_dirty_rows(&selected),
            failed[&0]
        );
        assert_eq!(
            field_meta(&reader, COLUMN, RECORDED_AT_VERSION_META_KEY),
            Some((before + 1).to_string())
        );
    }

    #[tokio::test]
    async fn prepared_row_repair_certifies_a_fragment_when_its_last_live_rows_are_filled() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut dataset = table(uri).await;
        dataset.delete("id = 2").await.unwrap();
        let definition = definition_version(EXPRESSION);
        let first = RoaringBitmap::from_iter([0, 1]);
        let mut tail = RoaringBitmap::new();
        tail.insert_range(3..50);
        for (rows, complete) in [(first, false), (tail, true)] {
            let version = dataset.version().version;
            let prepared = prepare_row_repair_publication(
                &dataset,
                COLUMN,
                &definition,
                &inputs(&dataset),
                &RowRepairPublication {
                    repairs: &BTreeMap::from([(0, repair(&dataset, 0, rows.clone()))]),
                    filled: &BTreeMap::from([(0, rows)]),
                    skipped: &BTreeMap::new(),
                    failures: &FailureEvidence::default(),
                },
            )
            .await
            .unwrap();
            assert_eq!(prepared.clean_fragments.contains(&0), complete);
            dataset
                .update_field_metadata()
                .update(COLUMN, prepared.updates)
                .unwrap()
                .with_expected_latest_version(version)
                .await
                .unwrap();
            let reader = Dataset::open(uri).await.unwrap();
            assert_eq!(plan(&reader).await.needs_recompute(0), !complete);
            assert!(plan(&reader).await.needs_recompute(1));
        }
    }

    #[tokio::test]
    async fn a_row_repair_clears_filled_rows_and_retains_skipped_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1, 2])))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-job-generation-a",
            &repairs,
        )
        .await
        .unwrap();

        let before = plan(&dataset).await;
        assert!(before.dirty.is_empty());
        assert_eq!(
            before.row_dirty.get(&0),
            Some(&DirtyRows::Rows(RoaringBitmap::from_iter([1, 2])))
        );

        let version = finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            &BTreeMap::from([(0, RoaringBitmap::from_iter([2]))]),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            stored_row_states(&dataset, COLUMN).await,
            StoredRowStates::Present(RowStateMap::from([(
                0,
                DirtyRows::Rows(RoaringBitmap::from_iter([2])),
            )]))
        );
        assert_eq!(
            plan(&dataset).await.row_dirty.get(&0),
            Some(&DirtyRows::Rows(RoaringBitmap::from_iter([2])))
        );

        // Replaying the accepted transition changes nothing.
        assert_eq!(
            finish_row_repair(
                &mut dataset,
                COLUMN,
                &definition,
                &ids,
                &token,
                &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
                &BTreeMap::from([(0, RoaringBitmap::from_iter([2]))]),
                None,
            )
            .await
            .unwrap(),
            version
        );
    }

    #[tokio::test]
    async fn a_definition_change_preserves_filled_clean_exceptions() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let ids = inputs(&dataset);
        let definition = "definition-generation-b";
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([0])))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            definition,
            &ids,
            "accepted-job-generation-b",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair(
            &mut dataset,
            COLUMN,
            definition,
            &ids,
            &token,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([0]))]),
            &BTreeMap::new(),
            None,
        )
        .await
        .unwrap();

        let plan = staleness_against(&dataset, COLUMN, definition, &ids)
            .await
            .unwrap();
        assert!(plan.dirty.is_empty());
        assert_eq!(
            plan.row_dirty.get(&0),
            Some(&DirtyRows::AllExcept(RoaringBitmap::from_iter([0])))
        );
        assert_eq!(
            plan.row_dirty.get(&1),
            Some(&DirtyRows::AllExcept(RoaringBitmap::new()))
        );
    }

    #[tokio::test]
    async fn one_token_finishes_disjoint_fragments_without_clearing_other_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([
            (0, repair(&dataset, 0, RoaringBitmap::from_iter([1]))),
            (1, repair(&dataset, 1, RoaringBitmap::from_iter([2]))),
        ]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            &BTreeMap::from([(1, RoaringBitmap::from_iter([2]))]),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            stored_row_states(&dataset, COLUMN).await,
            StoredRowStates::Present(RowStateMap::from([(
                1,
                DirtyRows::Rows(RoaringBitmap::from_iter([2])),
            )]))
        );
    }

    #[tokio::test]
    async fn a_new_intent_blocks_a_stale_non_noop_finish() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let first_repair =
            BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let first = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &first_repair,
        )
        .await
        .unwrap();
        let second_repair =
            BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([3])))]);
        begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &second_repair,
        )
        .await
        .unwrap();
        let before = stored_row_states(&dataset, COLUMN).await;
        let error = finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &first,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            &BTreeMap::new(),
            None,
        )
        .await
        .expect_err("a newer dirty intent must fence a non-noop finish");
        assert!(
            error.to_string().contains("dirty intent changed"),
            "{error}"
        );
        assert_eq!(stored_row_states(&dataset, COLUMN).await, before);
    }

    #[tokio::test]
    async fn repeated_row_repair_intent_fences_old_completion() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut dataset = table(uri).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let selected = BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]);
        let first = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &first,
            &selected,
            &BTreeMap::new(),
            None,
        )
        .await
        .unwrap();

        let second = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        let verified = dataset.version().version;
        finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &second,
            &BTreeMap::new(),
            &selected,
            Some(verified),
        )
        .await
        .unwrap();

        let expected = StoredRowStates::Present(RowStateMap::from([(
            0,
            DirtyRows::Rows(RoaringBitmap::from_iter([1])),
        )]));
        let mut reopened = Dataset::open(uri).await.unwrap();
        assert_eq!(stored_row_states(&reopened, COLUMN).await, expected);
        let verified = reopened.version().version;
        let error = finish_row_repair(
            &mut reopened,
            COLUMN,
            &definition,
            &ids,
            &first,
            &selected,
            &BTreeMap::new(),
            Some(verified),
        )
        .await
        .expect_err("an old completion must not clear a newer skipped repair of the same rows");
        assert!(
            error.to_string().contains("dirty intent changed"),
            "{error}"
        );
        assert_eq!(reopened.version().version, verified);
        let reopened = Dataset::open(uri).await.unwrap();
        assert_eq!(stored_row_states(&reopened, COLUMN).await, expected);
    }

    #[tokio::test]
    async fn finish_row_repair_rejects_changed_definition_version() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let def_v1 = definition_version(EXPRESSION);
        let def_v2 = definition_version("value * 3");
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let selected = BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &def_v1,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();

        dataset
            .update_field_metadata()
            .update(
                COLUMN,
                [(DEFINITION_VERSION_META_KEY, Some(def_v2.as_str()))],
            )
            .unwrap()
            .await
            .unwrap();
        let version_after_def_change = dataset.version().version;
        let row_states_before = stored_row_states(&dataset, COLUMN).await;

        let error = finish_row_repair(
            &mut dataset,
            COLUMN,
            &def_v1,
            &ids,
            &token,
            &selected,
            &BTreeMap::new(),
            None,
        )
        .await
        .expect_err(
            "finish_row_repair must reject finalization when stored definition version changed",
        );
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains("definition version changed")),
            "{error}"
        );
        let noop_error = finish_row_repair(
            &mut dataset,
            COLUMN,
            &def_v1,
            &ids,
            &token,
            &BTreeMap::new(),
            &selected,
            None,
        )
        .await
        .expect_err("no-op replay must also reject when stored definition version changed");
        assert!(
            matches!(noop_error, Error::InvalidInput { ref message } if message.contains("definition version changed")),
            "{noop_error}"
        );
        assert_eq!(dataset.version().version, version_after_def_change);
        assert_eq!(
            field_meta(&dataset, COLUMN, DEFINITION_VERSION_META_KEY).as_deref(),
            Some(def_v2.as_str())
        );
        assert_eq!(stored_row_states(&dataset, COLUMN).await, row_states_before);
    }

    #[tokio::test]
    async fn finish_row_repair_rejects_mismatched_caller_definition_version() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let def_v1 = definition_version(EXPRESSION);
        let def_v2 = definition_version("value * 3");
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let selected = BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &def_v1,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        let version_before = dataset.version().version;
        let row_states_before = stored_row_states(&dataset, COLUMN).await;

        let error = finish_row_repair(
            &mut dataset,
            COLUMN,
            &def_v2,
            &ids,
            &token,
            &selected,
            &BTreeMap::new(),
            None,
        )
        .await
        .expect_err("finish_row_repair must not promote a token to a different definition version");
        assert!(
            matches!(error, Error::InvalidInput { ref message } if message.contains("definition version changed")),
            "{error}"
        );
        assert_eq!(dataset.version().version, version_before);
        assert_eq!(
            field_meta(&dataset, COLUMN, DEFINITION_VERSION_META_KEY).as_deref(),
            Some(def_v1.as_str())
        );
        assert_eq!(stored_row_states(&dataset, COLUMN).await, row_states_before);
    }

    #[tokio::test]
    async fn recovery_rejects_a_restore_after_publication_verification() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        let intent_version = dataset.version().version;
        let mut publication = dataset.clone();
        publication
            .update_field_metadata()
            .update(COLUMN, [("fixture.publication", "1")])
            .unwrap()
            .await
            .unwrap();
        let verified = publication.version().version;

        let mut intent = dataset.checkout_version(intent_version).await.unwrap();
        intent.restore().await.unwrap();
        let before = stored_row_states(&dataset, COLUMN).await;
        let error = finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            &BTreeMap::new(),
            Some(verified),
        )
        .await
        .expect_err("a restore after verification must fence recovery finalization");

        assert!(
            error
                .to_string()
                .contains("latest version changed after publication verification"),
            "{error}"
        );
        assert_eq!(stored_row_states(&dataset, COLUMN).await, before);
        assert_eq!(
            plan(&dataset).await.row_dirty.get(&0),
            Some(&DirtyRows::Rows(RoaringBitmap::from_iter([1]))),
            "the recovered row must remain retryable"
        );
    }

    #[tokio::test]
    async fn an_all_success_finish_replays_without_a_legacy_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        let filled = BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]);
        let version = finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &filled,
            &BTreeMap::new(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            stored_row_states(&dataset, COLUMN).await,
            StoredRowStates::Present(RowStateMap::new()),
            "an accepted all-success transition keeps an empty freshness sidecar for replay"
        );
        assert_eq!(
            finish_row_repair(
                &mut dataset,
                COLUMN,
                &definition,
                &ids,
                &token,
                &filled,
                &BTreeMap::new(),
                None,
            )
            .await
            .unwrap(),
            version
        );

        corrupt_current_sidecar(&dataset).await;
        let error = finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &filled,
            &BTreeMap::new(),
            None,
        )
        .await
        .expect_err("legacy absence cannot prove an accepted generation");
        assert!(
            error
                .to_string()
                .contains("disappeared before finalization"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn finish_rejects_rows_outside_the_token_selection() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        let before = stored_row_states(&dataset, COLUMN).await;
        let error = finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &BTreeMap::from([(0, RoaringBitmap::from_iter([2]))]),
            &BTreeMap::new(),
            None,
        )
        .await
        .expect_err("a token must not clear rows it did not select");
        assert!(
            error
                .to_string()
                .contains("changes a row outside its selected set"),
            "{error}"
        );
        assert_eq!(stored_row_states(&dataset, COLUMN).await, before);
    }

    #[tokio::test]
    async fn unreadable_row_state_keeps_unselected_fragments_dirty() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let stale = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &stale,
            &BTreeMap::new(),
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            None,
        )
        .await
        .unwrap();
        corrupt_current_sidecar(&dataset).await;

        let retry = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([2])))]);
        begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "retry-input-basis",
            &retry,
        )
        .await
        .unwrap();
        let plan = plan(&dataset).await;
        assert_eq!(
            plan.row_dirty.get(&0),
            Some(&DirtyRows::AllExcept(RoaringBitmap::new()))
        );
        assert_eq!(
            plan.row_dirty.get(&1),
            Some(&DirtyRows::AllExcept(RoaringBitmap::new())),
            "unreadable state outside the selected fragment must stay dirty"
        );
    }

    #[tokio::test]
    async fn write_signatures_fails_closed_for_unreadable_row_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let stale = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &stale,
            &BTreeMap::new(),
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            None,
        )
        .await
        .unwrap();
        corrupt_current_sidecar(&dataset).await;

        let partial = SignatureMap::from([(0, fragment_signature(&dataset, 0))]);
        let error = write_signatures(&mut dataset, COLUMN, &definition, partial)
            .await
            .expect_err("a partial stamp cannot replace unreadable state");
        assert!(
            error.to_string().contains("partial signature stamp"),
            "{error}"
        );
        assert!(plan(&dataset).await.recompute_all);
    }

    #[tokio::test]
    async fn concurrent_writes_to_the_same_freshness_key_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let dataset = table(dir.path().to_str().unwrap()).await;
        let mut left = dataset.clone();
        let mut right = dataset.clone();
        let left_write = async {
            left.update_field_metadata()
                .update(COLUMN, [(DEFINITION_VERSION_META_KEY, "left")])
                .unwrap()
                .await
        };
        let right_write = async {
            right
                .update_field_metadata()
                .update(COLUMN, [(DEFINITION_VERSION_META_KEY, "right")])
                .unwrap()
                .await
        };
        let (left_result, right_result) = tokio::join!(left_write, right_write);
        assert!(
            matches!(
                (&left_result, &right_result),
                (Ok(_), Err(lance::Error::IncompatibleTransaction { .. }))
                    | (Err(lance::Error::IncompatibleTransaction { .. }), Ok(_))
            ),
            "same-key metadata writes must conflict: {left_result:?} {right_result:?}"
        );
    }

    #[tokio::test]
    async fn pruning_tracks_unified_freshness_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-input-basis",
            &repairs,
        )
        .await
        .unwrap();
        assert_eq!(sidecar_names(&dataset).await.len(), 2);
        assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 0);

        dataset
            .update_field_metadata()
            .update(
                COLUMN,
                [(SOURCE_SIGNATURE_META_KEY.to_string(), "{}".to_string())],
            )
            .unwrap()
            .await
            .unwrap();
        dataset
            .cleanup_old_versions(chrono::Duration::zero(), Some(true), None)
            .await
            .unwrap();
        assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 2);
        assert!(sidecar_names(&dataset).await.is_empty());
    }

    #[tokio::test]
    async fn corrupt_unified_freshness_state_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-job-generation-a",
            &repairs,
        )
        .await
        .unwrap();
        corrupt_current_sidecar(&dataset).await;
        assert!(plan(&dataset).await.recompute_all);
    }

    #[tokio::test]
    async fn compaction_from_a_partially_dirty_source_recomputes_the_product() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let ids = inputs(&dataset);
        let repairs = BTreeMap::from([(0, repair(&dataset, 0, RoaringBitmap::from_iter([1])))]);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            "accepted-job-generation-a",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &ids,
            &token,
            &BTreeMap::new(),
            &BTreeMap::from([(0, RoaringBitmap::from_iter([1]))]),
            None,
        )
        .await
        .unwrap();
        let product = compact(&mut dataset).await;
        let plan = plan(&dataset).await;
        assert!(plan.dirty.contains(&product), "{plan:?}");
        assert!(!plan.row_dirty.contains_key(&product), "{plan:?}");
    }

    #[tokio::test]
    async fn ordered_compaction_carries_live_dirty_ranks_across_destinations_and_repair() {
        use lance::dataset::UpdateBuilder;
        use lance::dataset::index::DatasetIndexRemapperOptions;
        use lance::dataset::optimize::{
            CompactionOptions, CompactionTask, TaskData, commit_compaction,
        };
        use lance_core::utils::address::RowAddress;

        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let definition = definition_version(EXPRESSION);
        let input_fields = inputs(&dataset);
        let initially_dirty = BTreeMap::from([
            (0, RoaringBitmap::from_iter([0, 1, 17, 46])),
            (1, RoaringBitmap::from_iter([2, 29])),
        ]);
        let repairs = initially_dirty
            .iter()
            .map(|(&id, rows)| (id, repair(&dataset, id, rows.clone())))
            .collect();
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &input_fields,
            "initial-intent",
            &repairs,
        )
        .await
        .unwrap();
        let prior_outcomes = FailureEvidence {
            known_rows: initially_dirty.clone(),
            failed_rows: BTreeMap::from([(0, RoaringBitmap::from_iter([1, 46]))]),
        };
        finish_row_repair_with_failures(
            &mut dataset,
            COLUMN,
            &definition,
            &input_fields,
            &token,
            &BTreeMap::new(),
            &initially_dirty,
            &prior_outcomes,
            None,
        )
        .await
        .unwrap();
        let update = UpdateBuilder::new(Arc::new(dataset))
            .update_where("id IN (1, 4, 78)")
            .unwrap()
            .set("value", "value + 100")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        dataset = update.new_dataset.as_ref().clone();
        let options = CompactionOptions {
            target_rows_per_fragment: 50,
            defer_index_remap: true,
            ..Default::default()
        };
        let task = CompactionTask {
            task: TaskData::rewrite_fragments(dataset.manifest().fragments.as_ref().clone()),
            read_version: dataset.version_id(),
            options: options.clone(),
        };
        let rewrite = task.execute(&dataset).await.unwrap();
        commit_compaction(
            &mut dataset,
            vec![rewrite],
            Arc::new(DatasetIndexRemapperOptions::default()),
            &options,
        )
        .await
        .unwrap();
        let expected = [0, 1, 4, 17, 46, 52, 78, 79];
        let StrictFreshness::Certified {
            staleness: carried,
            failures,
        } = strict_freshness_against(&dataset, COLUMN, &definition, &input_fields)
            .await
            .unwrap()
        else {
            panic!("expected current failure evidence");
        };
        assert!(carried.dirty.is_empty(), "{carried:?}");
        assert!(
            carried.row_dirty.len() > 1,
            "expected mixed products on both sides of a boundary: {carried:?}"
        );
        let batch = dataset
            .scan()
            .project(&["id"])
            .unwrap()
            .with_row_address()
            .try_into_batch()
            .await
            .unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        let addresses = batch
            .column_by_name(ROW_ADDR)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let mut actual = Vec::new();
        let mut failed = Vec::new();
        for (id, address) in ids.values().iter().zip(addresses.values()) {
            let address = RowAddress::from(*address);
            if failures
                .failed_rows
                .get(&address.fragment_id())
                .is_some_and(|rows| rows.contains(address.row_offset()))
            {
                failed.push(*id);
            }
            if carried
                .row_dirty
                .get(&address.fragment_id())
                .is_some_and(|rows| {
                    rows.live_dirty_rows(&RoaringBitmap::from_iter([address.row_offset()]))
                        .contains(address.row_offset())
                })
            {
                actual.push(*id);
            }
        }
        actual.sort_unstable();
        assert_eq!(actual, expected);
        assert_eq!(
            failed,
            [46],
            "a rewritten row loses its former failure outcome"
        );

        // A wave completes only one of the dirty rows. Its new sidecar must
        // retain all other dirty rows and only those rows, across both products.
        let (&id, DirtyRows::Rows(dirty)) = carried.row_dirty.first_key_value().unwrap() else {
            panic!("expected individual dirty offsets");
        };
        let filled = RoaringBitmap::from_iter([dirty.min().unwrap()]);
        let repairs = BTreeMap::from([(id, repair(&dataset, id, filled.clone()))]);
        let mut expected_dirty = carried.row_dirty;
        expected_dirty.get_mut(&id).unwrap().mark_clean(&filled);
        let token = begin_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &input_fields,
            "partial-wave",
            &repairs,
        )
        .await
        .unwrap();
        finish_row_repair(
            &mut dataset,
            COLUMN,
            &definition,
            &input_fields,
            &token,
            &BTreeMap::from([(id, filled)]),
            &BTreeMap::new(),
            None,
        )
        .await
        .unwrap();
        let StrictFreshness::Certified {
            staleness: after,
            failures: after_failures,
        } = strict_freshness_against(&dataset, COLUMN, &definition, &input_fields)
            .await
            .unwrap()
        else {
            panic!("expected retained failure evidence");
        };
        assert!(after.dirty.is_empty(), "{after:?}");
        assert_eq!(after.row_dirty, expected_dirty);
        assert_eq!(after_failures.failed_rows, failures.failed_rows);
        assert!(
            after.inherited.is_empty(),
            "inherited state should be persisted: {after:?}"
        );
    }

    #[tokio::test]
    async fn a_rewrite_whose_predecessor_was_cleaned_up_is_dirty() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut dataset = table(uri).await;
        stamp_all(&mut dataset).await;
        let product = compact(&mut dataset).await;
        let predecessor = dataset
            .checkout_version(dataset.version_id() - 1)
            .await
            .unwrap();
        let path = predecessor.manifest_location().path.clone();
        let store = dataset.storage(None).await.unwrap();
        store.delete(&path).await.unwrap();
        let dataset = Dataset::open(uri).await.unwrap();
        assert!(matches!(
            dataset.checkout_version(predecessor.version_id()).await,
            Err(lance_core::Error::DatasetNotFound { .. })
        ));
        assert_eq!(plan(&dataset).await.dirty, HashSet::from([product]));
    }

    #[tokio::test]
    async fn a_rewrite_beyond_the_history_window_is_dirty() {
        let mut dataset = table("memory://freshness_history_window").await;
        stamp_all(&mut dataset).await;
        let recorded = dataset.version_id();
        let product = compact(&mut dataset).await;
        assert!(plan(&dataset).await.inherited.contains_key(&product));
        for ordinal in 0..MAX_CARRY_FORWARD_VERSIONS {
            dataset
                .update_field_metadata()
                .update("value", [("test_history".to_string(), ordinal.to_string())])
                .unwrap()
                .await
                .unwrap();
        }
        assert!(dataset.version_id() - recorded > MAX_CARRY_FORWARD_VERSIONS);
        assert_eq!(plan(&dataset).await.dirty, HashSet::from([product]));
    }

    #[tokio::test]
    async fn history_reads_have_a_bounded_window_and_replay_in_version_order() {
        use futures::channel::oneshot;
        use std::cell::RefCell;

        let last = CARRY_FORWARD_READ_CONCURRENCY as u64 + 2;
        let started = RefCell::new(Vec::new());
        let (release, first) = oneshot::channel();
        let mut first = Some(first);
        let reads = buffered_history(1..=last, |version| {
            let wait = if version == 1 { first.take() } else { None };
            let started = &started;
            async move {
                started.borrow_mut().push(version);
                if let Some(wait) = wait {
                    wait.await.unwrap();
                }
                version
            }
        });
        futures::pin_mut!(reads);
        assert!(futures::poll!(reads.next()).is_pending());
        assert_eq!(started.borrow().len(), CARRY_FORWARD_READ_CONCURRENCY);
        release.send(()).unwrap();
        assert_eq!(
            reads.collect::<Vec<_>>().await,
            (1..=last).collect::<Vec<_>>()
        );
    }

    /// Strip the refresh's own keys: a column from before signatures existed.
    async fn make_legacy(dataset: &mut Dataset) {
        let declaration = dataset
            .schema()
            .field(COLUMN)
            .unwrap()
            .metadata
            .iter()
            .filter(|(key, _)| !key.starts_with("computed_refresh."))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Vec<_>>();
        dataset
            .update_field_metadata()
            .replace(COLUMN, declaration)
            .unwrap()
            .await
            .unwrap();
        assert!(matches!(
            stored_signatures(dataset, COLUMN).await,
            StoredSignatures::Absent
        ));
    }

    /// Rewrite `value` of the row with `id` in place: a partial merge-insert
    /// attaches a new column file to the row's fragment, keeping its id.
    async fn rewrite_value(dataset: &mut Dataset, id: i32) {
        let batch =
            arrow_array::record_batch!(("id", Int32, [id]), ("value", Int32, [1000])).unwrap();
        let schema = batch.schema();
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".to_string()]).unwrap();
        builder
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::DoNothing)
            .write_mode(MergeInsertWriteMode::RewriteColumns);
        let (updated, _) = builder
            .try_build()
            .unwrap()
            .execute_reader(RecordBatchIterator::new([Ok(batch)], schema))
            .await
            .unwrap();
        *dataset = (*updated).clone();
    }

    async fn compact(dataset: &mut Dataset) -> u32 {
        lance::dataset::optimize::compact_files(
            dataset,
            lance::dataset::optimize::CompactionOptions {
                target_rows_per_fragment: 1000,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
        dataset.checkout_latest().await.unwrap();
        dataset.get_fragments()[0].id() as u32
    }

    /// `a.b` under `root` and a nested `a` -> `b` are different columns with
    /// two bases; a dotted-string key would fold them into one.
    #[test]
    fn a_dotted_field_name_is_not_a_nested_path() {
        let leaf = |name: &str| ArrowField::new(name, DataType::Int32, true);
        let root = ArrowField::new(
            "root",
            DataType::Struct(
                vec![
                    ArrowField::new("a", DataType::Struct(vec![leaf("b")].into()), true),
                    leaf("a.b"),
                ]
                .into(),
            ),
            true,
        );
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![root])).unwrap();
        let ids = fields_for_paths(&schema, &["root".to_string()]).unwrap();
        let path = |parts: &[&str]| parts.iter().map(|p| p.to_string()).collect::<Vec<_>>();
        let nested = &ids[&path(&["root", "a", "b"])];
        let dotted = &ids[&path(&["root", "a.b"])];
        assert_ne!(nested[0], dotted[0], "{ids:?}");
        assert_eq!(ids.len(), 4, "{ids:?}");
    }

    /// A packed file records the physical column under an ancestor's id, so a
    /// nested input's basis is found through its ancestors.
    #[test]
    fn a_packed_nested_input_has_a_file_basis() {
        let word_count = ArrowField::new("word_count", DataType::Int32, true);
        let metrics = ArrowField::new("metrics", DataType::Struct(vec![word_count].into()), true);
        let analysis = ArrowField::new("analysis", DataType::Struct(vec![metrics].into()), true);
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![analysis])).unwrap();
        let ids = fields_for_paths(&schema, &["analysis.metrics.word_count".to_string()]).unwrap();
        let word_count = &ids[&["analysis", "metrics", "word_count"]
            .map(String::from)
            .to_vec()];
        let analysis = schema.field("analysis").unwrap().id;
        assert_eq!(word_count.last(), Some(&analysis), "{word_count:?}");
        let mut fragment = Fragment::new(0);
        fragment.files.push(DataFile::new(
            "packed.lance",
            vec![analysis],
            vec![3],
            ConcreteFileVersion::V2_2,
            None,
            None,
        ));
        let basis = input_basis(&bases("memory://t"), &fragment, word_count).unwrap();
        assert_eq!(
            basis.files,
            vec![("memory://t/data".to_string(), "packed.lance".to_string(), 3)]
        );
    }

    fn bases(root: &str) -> Bases {
        Bases {
            own: location(root, true).unwrap(),
            registered: HashMap::new(),
        }
    }

    /// A file is identified by where its store resolves it: the table that
    /// wrote it and a clone reading it through a base agree, however the
    /// root was spelled, and a different root is a different file.
    #[test]
    fn a_file_signs_by_its_resolved_location() {
        let file = |base_id| {
            let mut fragment = Fragment::new(0);
            fragment.files.push(DataFile::new(
                "a.lance",
                vec![7],
                vec![0],
                ConcreteFileVersion::V2_2,
                None,
                base_id,
            ));
            fragment
        };
        let source = bases("/t/source/");
        let mut clone = bases("/t/clone");
        clone
            .registered
            .insert(1, location("/t/source", true).unwrap());
        let written = input_basis(&source, &file(None), &[7]).unwrap();
        assert_eq!(written, input_basis(&clone, &file(Some(1)), &[7]).unwrap());
        assert_ne!(written, input_basis(&clone, &file(None), &[7]).unwrap());
        assert_ne!(
            written,
            input_basis(&bases("/t/other"), &file(None), &[7]).unwrap()
        );
        assert!(input_basis(&source, &file(Some(1)), &[7]).is_err());
    }

    /// An overlay that stores the input in another physical column of the
    /// same object is a different basis.
    #[test]
    fn an_overlay_column_remap_changes_the_basis() {
        let overlay = |column: i32| {
            let mut fragment = Fragment::new(0);
            fragment.overlays.push(DataOverlayFile {
                data_file: DataFile::new(
                    "overlay.lance",
                    vec![7],
                    vec![column],
                    ConcreteFileVersion::V2_2,
                    None,
                    None,
                ),
                coverage: OverlayCoverage::dense(RoaringBitmap::from_iter([0u32])),
                committed_version: 2,
            });
            input_basis(&bases("memory://t"), &fragment, &[7]).unwrap()
        };
        assert_ne!(overlay(0), overlay(1));
        assert_eq!(overlay(0), overlay(0));
    }

    async fn sidecar_names(dataset: &Dataset) -> Vec<String> {
        let mut names = store(dataset)
            .await
            .unwrap()
            .read_dir(dataset_root(dataset).unwrap().join(SIDECAR_DIR))
            .await
            .unwrap_or_default();
        names.sort();
        names
    }

    fn signature_ref(dataset: &Dataset, column: &str) -> String {
        field_meta(dataset, column, SOURCE_SIGNATURE_META_KEY).unwrap()
    }

    async fn corrupt_current_sidecar(dataset: &Dataset) {
        let digest = signature_ref(dataset, COLUMN)
            .strip_prefix(SIDECAR_REF)
            .unwrap()
            .to_string();
        store(dataset)
            .await
            .unwrap()
            .put(&sidecar_path(dataset, &digest).unwrap(), b"CSIG garbage")
            .await
            .unwrap();
    }

    /// The manifest carries only a digest; the map itself is a sidecar the
    /// reader fetches and verifies. The declaration's empty seed stays inline.
    #[tokio::test]
    async fn a_stamp_is_a_sidecar_the_manifest_only_references() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        assert_eq!(signature_ref(&dataset, COLUMN), "{}");
        stamp_all(&mut dataset).await;
        let reference = signature_ref(&dataset, COLUMN);
        let digest = reference.strip_prefix(SIDECAR_REF).unwrap();
        assert_eq!(reference.len(), SIDECAR_REF.len() + 64, "{reference}");
        assert_eq!(sidecar_names(&dataset).await, vec![format!("{digest}.sig")]);
        let StoredSignatures::Present(stored) = stored_signatures(&dataset, COLUMN).await else {
            panic!("sidecar unreadable");
        };
        assert_eq!(
            stored,
            signatures_for(&dataset, &[0, 1], &inputs(&dataset)).unwrap()
        );
    }

    /// Two columns with the same inputs share one sidecar, and a rewrite of
    /// the same map is idempotent.
    #[tokio::test]
    async fn identical_maps_share_one_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        stamp_all(&mut dataset).await;
        let ids = inputs(&dataset);
        let entries = signatures_for(&dataset, &[0, 1], &ids).unwrap();
        write_signatures(
            &mut dataset,
            "value",
            &definition_version(EXPRESSION),
            entries,
        )
        .await
        .unwrap();
        assert_eq!(sidecar_names(&dataset).await.len(), 1);
        assert_eq!(
            signature_ref(&dataset, COLUMN),
            signature_ref(&dataset, "value")
        );
    }

    /// A sidecar that is missing or whose bytes do not match the digest is
    /// unreadable: everything recomputes and the next stamp replaces it.
    #[tokio::test]
    async fn a_missing_or_corrupt_sidecar_recomputes_everything() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let digest = signature_ref(&dataset, COLUMN)
            .strip_prefix(SIDECAR_REF)
            .unwrap()
            .to_string();
        let path = sidecar_path(&dataset, &digest).unwrap();
        let object_store = store(&dataset).await.unwrap();
        object_store.put(&path, b"CSIG garbage").await.unwrap();
        assert!(plan(&dataset).await.recompute_all);
        object_store.delete(&path).await.unwrap();
        assert!(plan(&dataset).await.recompute_all);
        stamp_all(&mut dataset).await;
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
    }

    /// A map written inline, the pre-sidecar form, is still read.
    #[tokio::test]
    async fn an_inline_map_is_still_read() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let ids = inputs(&dataset);
        let entries = signatures_for(&dataset, &[0, 1], &ids).unwrap();
        dataset
            .update_field_metadata()
            .update(
                COLUMN,
                [
                    (
                        SOURCE_SIGNATURE_META_KEY.to_string(),
                        serde_json::to_string(&entries).unwrap(),
                    ),
                    (
                        DEFINITION_VERSION_META_KEY.to_string(),
                        definition_version(EXPRESSION),
                    ),
                ],
            )
            .unwrap()
            .await
            .unwrap();
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
    }

    /// Pruning removes only sidecars no version still present references:
    /// an older stamp survives while its version does, and goes with it.
    #[tokio::test]
    async fn pruning_follows_version_retention() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let ids = inputs(&dataset);
        let first = signatures_for(&dataset, &[0], &ids).unwrap();
        write_signatures(&mut dataset, COLUMN, &definition_version(EXPRESSION), first)
            .await
            .unwrap();
        stamp_all(&mut dataset).await;
        assert_eq!(sidecar_names(&dataset).await.len(), 2);
        // Orphan from a stamp that never committed.
        store(&dataset)
            .await
            .unwrap()
            .put(&sidecar_path(&dataset, "orphan").unwrap(), b"CSIG")
            .await
            .unwrap();
        assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 1);
        assert_eq!(sidecar_names(&dataset).await.len(), 2);

        dataset
            .cleanup_old_versions(chrono::Duration::zero(), Some(true), None)
            .await
            .unwrap();
        assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 1);
        let remaining = sidecar_names(&dataset).await;
        let current = signature_ref(&dataset, COLUMN);
        assert_eq!(
            remaining,
            vec![format!(
                "{}.sig",
                current.strip_prefix(SIDECAR_REF).unwrap()
            )]
        );
    }

    /// The gate's reproducer: a sidecar is put before the commit that
    /// references it, so a prune that interleaves must leave a recent,
    /// as yet unreferenced object alone whatever version retention the
    /// caller chose; only an unverified prune takes it.
    #[tokio::test]
    async fn pruning_does_not_collect_an_in_flight_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let ids = inputs(&dataset);
        let entries = signatures_for(&dataset, &[0, 1], &ids).unwrap();
        let reference = write_sidecar(
            &dataset,
            &FreshnessState {
                signatures: entries,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let removed = prune_sidecars(&dataset, false).await.unwrap();
        assert_eq!(removed, 0);
        dataset
            .update_field_metadata()
            .update(COLUMN, [(SOURCE_SIGNATURE_META_KEY.to_string(), reference)])
            .unwrap()
            .await
            .unwrap();
        assert!(matches!(
            stored_signatures(&dataset, COLUMN).await,
            StoredSignatures::Present(_)
        ));

        let orphan = write_sidecar(
            &dataset,
            &FreshnessState {
                signatures: SignatureMap::from([(9, "0".repeat(16))]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            prune_sidecars(&dataset, false).await.unwrap(),
            0,
            "a recent orphan waits for its window"
        );
        assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 1);
        assert!(!sidecar_names(&dataset).await.contains(&format!(
            "{}.sig",
            orphan.strip_prefix(SIDECAR_REF).unwrap()
        )));
    }

    /// A freshly declared column is tracked from birth: every fragment is
    /// unrecorded, so every fragment is stale until a refresh records it.
    #[tokio::test]
    async fn a_declared_column_is_stale_until_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        assert_eq!(plan(&dataset).await.dirty, HashSet::from([0, 1]));
        stamp_all(&mut dataset).await;
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
    }

    /// The signature answers "did my inputs move": a write to any other
    /// column, the computed column included, leaves it alone.
    #[tokio::test]
    async fn an_unrelated_column_rewrite_leaves_the_signature_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let ids = inputs(&dataset);
        let before = signatures_for(&dataset, &[0, 1], &ids).unwrap();
        dataset
            .add_columns(
                NewColumnTransform::SqlExpressions(vec![("extra".into(), "id * 3".into())]),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(before, signatures_for(&dataset, &[0, 1], &ids).unwrap());
    }

    /// An in-place write to one fragment's input keeps every fragment id, so
    /// only the signature can notice -- and on that fragment alone.
    #[tokio::test]
    async fn an_in_place_input_change_dirties_only_its_own_fragment() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        rewrite_value(&mut dataset, 60).await;
        let stale = plan(&dataset).await;
        assert_eq!(stale.dirty, HashSet::from([1]), "{stale:?}");
    }

    /// A deleted row is never computed and the rows that stay keep their
    /// values, so a delete dirties nothing.
    #[tokio::test]
    async fn a_delete_dirties_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        dataset.delete("id >= 60 AND id < 70").await.unwrap();
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
    }

    /// A definition change makes every row stale whatever the signatures say.
    #[tokio::test]
    async fn a_definition_change_recomputes_every_row() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let rebound = staleness_against(&dataset, COLUMN, "other", &inputs(&dataset))
            .await
            .unwrap();
        assert!(rebound.recompute_all);
    }

    /// A column declared before signatures existed carries no map, and keeps
    /// null-fill behavior until its first stamp enrolls it -- at the pinned
    /// state, not the latest: an input that moved in between is left out.
    #[tokio::test]
    async fn a_first_stamp_enrolls_an_older_column_as_it_stood() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        make_legacy(&mut dataset).await;
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
        let ids = inputs(&dataset);
        let pinned = dataset.clone();
        let staleness = plan(&pinned).await;
        rewrite_value(&mut dataset, 60).await;
        let record = record_freshness(
            &mut dataset,
            Some((&pinned, &staleness)),
            COLUMN,
            &definition_version(EXPRESSION),
            &ids,
            SignatureMap::new(),
        )
        .await
        .unwrap();
        assert_eq!((record.recorded, record.moved), (1, 1));
        assert_eq!(record.version, Some(dataset.version().version));
        assert_eq!(plan(&dataset).await.dirty, HashSet::from([1]));
    }

    /// Append `count` rows after `first_id`, the computed column null as a
    /// write must leave it; returns the new fragment's id.
    async fn append_rows(dataset: &mut Dataset, first_id: i32, count: i32) -> u32 {
        let batch = arrow_array::record_batch!(
            (
                "id",
                Int32,
                (first_id..first_id + count).collect::<Vec<i32>>()
            ),
            (
                "value",
                Int32,
                (first_id..first_id + count).collect::<Vec<i32>>()
            ),
            ("doubled", Int64, vec![None::<i64>; count as usize])
        )
        .unwrap();
        let schema = batch.schema();
        *dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            dataset.uri(),
            Some(WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        dataset.get_fragments().last().unwrap().id() as u32
    }

    /// A fragment an append created since the stamp holds no computed value,
    /// so a compaction folding it into recorded fragments produces a fresh
    /// fragment: nothing recomputes, and the null fill covers the new rows.
    #[tokio::test]
    async fn a_compaction_folding_an_untouched_appended_fragment_carries_freshness_forward() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let appended = append_rows(&mut dataset, 100, 10).await;
        assert_eq!(plan(&dataset).await.dirty, HashSet::from([appended]));
        let compacted = compact(&mut dataset).await;
        let stale = plan(&dataset).await;
        assert!(stale.dirty.is_empty(), "{stale:?}");
        assert_eq!(
            stale.inherited.keys().copied().collect::<Vec<u32>>(),
            vec![compacted]
        );
    }

    /// The same fragment with an input rewritten after the append is not
    /// neutral: what it holds may have been computed from the older input.
    #[tokio::test]
    async fn a_compaction_folding_an_appended_fragment_whose_input_moved_recomputes() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        append_rows(&mut dataset, 100, 10).await;
        rewrite_value(&mut dataset, 105).await;
        let compacted = compact(&mut dataset).await;
        let stale = plan(&dataset).await;
        assert_eq!(stale.dirty, HashSet::from([compacted]), "{stale:?}");
        assert!(stale.inherited.is_empty());
    }

    /// A raw append can supply a computed value LanceDB's own writes never
    /// do. The product holds it where the appended rows landed, so the
    /// compaction is not carried: the value is recomputed, not certified.
    #[tokio::test]
    async fn a_compaction_folding_an_appended_fragment_with_values_recomputes() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let batch = arrow_array::record_batch!(
            ("id", Int32, [100, 101]),
            ("value", Int32, [100, 101]),
            ("doubled", Int64, [None, Some(999_i64)])
        )
        .unwrap();
        let schema = batch.schema();
        dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            dataset.uri(),
            Some(WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let compacted = compact(&mut dataset).await;
        let stale = plan(&dataset).await;
        assert_eq!(stale.dirty, HashSet::from([compacted]), "{stale:?}");
        assert!(stale.inherited.is_empty());
    }

    /// Compaction copies inputs unchanged: a fragment it produced from
    /// recorded, unmoved fragments is fresh, and the seal records it. One
    /// produced from a fragment whose inputs had moved is not.
    #[tokio::test]
    async fn a_compaction_of_fresh_fragments_carries_freshness_forward() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let compacted = compact(&mut dataset).await;
        let stale = plan(&dataset).await;
        assert!(stale.dirty.is_empty(), "{stale:?}");
        assert_eq!(
            stale.inherited.keys().copied().collect::<Vec<u32>>(),
            vec![compacted]
        );
        let ids = inputs(&dataset);
        let pinned = dataset.clone();
        let record = record_freshness(
            &mut dataset,
            Some((&pinned, &stale)),
            COLUMN,
            &definition_version(EXPRESSION),
            &ids,
            SignatureMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(record.recorded, 1);
        let StoredSignatures::Present(stored) = stored_signatures(&dataset, COLUMN).await else {
            panic!("stamped");
        };
        assert_eq!(
            stored.keys().copied().collect::<Vec<u32>>(),
            vec![compacted]
        );

        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        rewrite_value(&mut dataset, 60).await;
        let compacted = compact(&mut dataset).await;
        let stale = plan(&dataset).await;
        assert_eq!(stale.dirty, HashSet::from([compacted]), "{stale:?}");
        assert!(stale.inherited.is_empty());
    }

    /// A recorded fragment whose signature no longer matches, or a fragment
    /// the map omits without a compaction to explain it, is stale.
    #[tokio::test]
    async fn a_fragment_missing_from_the_stored_map_is_stale() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        let ids = inputs(&dataset);
        let partial = signatures_for(&dataset, &[0], &ids).unwrap();
        write_signatures(
            &mut dataset,
            COLUMN,
            &definition_version(EXPRESSION),
            partial,
        )
        .await
        .unwrap();
        assert_eq!(plan(&dataset).await.dirty, HashSet::from([1]));
    }

    /// An unreadable map recomputes everything rather than failing the
    /// refresh, and the next stamp replaces it.
    #[tokio::test]
    async fn an_unreadable_stored_map_recomputes_rather_than_failing() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        dataset
            .update_field_metadata()
            .update(
                COLUMN,
                [(SOURCE_SIGNATURE_META_KEY.to_string(), "{".to_string())],
            )
            .unwrap()
            .await
            .unwrap();
        assert!(plan(&dataset).await.recompute_all);
        stamp_all(&mut dataset).await;
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
    }
    async fn names_under(dataset: &Dataset, dir: Path) -> Vec<String> {
        let mut names = store(dataset)
            .await
            .unwrap()
            .read_dir(dir.join(SIDECAR_DIR))
            .await
            .unwrap_or_default();
        names.sort();
        names
    }

    /// A branch starts with main's freshness, and its stamps join the
    /// table's one sidecar directory rather than the branch's tree.
    #[tokio::test]
    async fn a_branch_starts_with_mains_freshness() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let mut branch = dataset
            .create_branch("exp", dataset.version().version, None)
            .await
            .unwrap();
        assert_eq!(plan(&branch).await, StalenessPlan::default());
        rewrite_value(&mut branch, 3).await;
        assert_eq!(plan(&branch).await.dirty, HashSet::from([0]));
        stamp_all(&mut branch).await;
        assert_eq!(plan(&branch).await, StalenessPlan::default());
        assert_eq!(sidecar_names(&dataset).await.len(), 2);
        assert!(
            names_under(&branch, branch.branch_location().path)
                .await
                .is_empty()
        );
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
    }

    /// A branch taken after an append main never stamped: the versions
    /// before the branch are not in its tree, so the walk skips them and
    /// the appended fragment is simply stale.
    #[tokio::test]
    async fn a_branch_walks_only_the_history_it_holds() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let appended = append_rows(&mut dataset, 100, 10).await;
        let mut branch = dataset
            .create_branch("exp", dataset.version().version, None)
            .await
            .unwrap();
        let staleness = plan(&branch).await;
        assert_eq!(staleness.dirty, HashSet::from([appended]));
        assert!(staleness.inherited.is_empty());
        let product = compact(&mut branch).await;
        assert_eq!(plan(&branch).await.dirty, HashSet::from([product]));
    }

    /// A shallow clone reads the map through the base it was cloned from
    /// and keeps its own copy from then on.
    #[tokio::test]
    async fn a_shallow_clone_starts_with_its_sources_freshness() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().join("source").to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let target = dir.path().join("clone");
        let mut clone = dataset
            .shallow_clone(target.to_str().unwrap(), dataset.version().version, None)
            .await
            .unwrap();
        assert_eq!(plan(&clone).await, StalenessPlan::default());
        assert_eq!(sidecar_names(&clone).await, sidecar_names(&dataset).await);
        rewrite_value(&mut clone, 3).await;
        assert_eq!(plan(&clone).await.dirty, HashSet::from([0]));
        stamp_all(&mut clone).await;
        assert_eq!(plan(&clone).await, StalenessPlan::default());
        assert_eq!(plan(&dataset).await, StalenessPlan::default());
    }

    /// A sidecar only a branch references survives a prune from either
    /// handle until the branch is gone.
    #[tokio::test]
    async fn pruning_keeps_what_a_branch_references() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(dir.path().to_str().unwrap()).await;
        stamp_all(&mut dataset).await;
        let mains = signature_ref(&dataset, COLUMN);
        let mut branch = dataset
            .create_branch("exp", dataset.version().version, None)
            .await
            .unwrap();
        rewrite_value(&mut branch, 3).await;
        stamp_all(&mut branch).await;
        assert_ne!(signature_ref(&branch, COLUMN), mains);
        assert_eq!(sidecar_names(&dataset).await.len(), 2);
        assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 0);
        assert_eq!(prune_sidecars(&branch, true).await.unwrap(), 0);
        assert_eq!(plan(&branch).await, StalenessPlan::default());
        dataset.delete_branch("exp").await.unwrap();
        assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 1);
        assert_eq!(
            sidecar_names(&dataset).await,
            vec![format!("{}.sig", mains.strip_prefix(SIDECAR_REF).unwrap())]
        );
    }

    /// Each group is `(old fragments, new fragments)`.
    #[rstest::rstest]
    #[case::nothing_rewritten(&[0, 1], vec![], true)]
    #[case::all_into_one(&[3], vec![(vec![0, 1, 2], vec![3])], true)]
    #[case::all_into_several(&[3, 4], vec![(vec![0, 1, 2], vec![3, 4])], true)]
    #[case::last_fragments(&[0, 1, 4], vec![(vec![2, 3], vec![4])], true)]
    #[case::groups_in_order(&[0, 5, 6], vec![(vec![1, 2], vec![5]), (vec![3, 4], vec![6])], true)]
    #[case::groups_listed_backwards(&[5, 6], vec![(vec![2, 3], vec![6]), (vec![0, 1], vec![5])], true)]
    #[case::group_without_rows_left(&[1, 2], vec![(vec![0], vec![])], true)]
    #[case::first_fragment(&[1, 2], vec![(vec![0], vec![2])], false)]
    #[case::middle_fragments(&[0, 3, 4], vec![(vec![1, 2], vec![4])], false)]
    #[case::later_group_got_lower_id(&[4, 5], vec![(vec![0, 1], vec![5]), (vec![2, 3], vec![4])], false)]
    #[case::fragment_between_groups_kept(&[2, 5, 6], vec![(vec![0, 1], vec![5]), (vec![3, 4], vec![6])], false)]
    #[case::group_skips_a_fragment(&[1, 3], vec![(vec![0, 2], vec![3])], false)]
    #[case::group_merged_backwards(&[2], vec![(vec![1, 0], vec![2])], false)]
    #[case::new_fragments_backwards(&[1, 2], vec![(vec![0], vec![2, 1])], false)]
    fn fragment_order_after_compaction(
        #[case] after: &[u32],
        #[case] groups: Vec<(Vec<u32>, Vec<u32>)>,
        #[case] keeps_order: bool,
    ) {
        let groups: Vec<Rewrite> = groups
            .into_iter()
            .map(|(consumed, produced)| Rewrite {
                consumed,
                produced,
                ordered: false,
            })
            .collect();
        assert_eq!(keeps_fragment_order(after, &groups), keeps_order);
    }

    /// The answer matches what a scan returns.
    #[rstest::rstest]
    #[tokio::test]
    async fn compaction_row_order_matches_scan(
        #[values(false, true)] stable_row_ids: bool,
        #[values(false, true)] defer_index_remap: bool,
        #[values(0, 1)] rewritten: i32,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let batch = arrow_array::record_batch!((
            "id",
            Int32,
            [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
        ))
        .unwrap();
        let schema = batch.schema();
        let mut dataset = Dataset::write(
            RecordBatchIterator::new([Ok(batch)], schema),
            dir.path().to_str().unwrap(),
            Some(WriteParams {
                max_rows_per_file: 8,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        // Only the fragment that lost rows is worth rewriting.
        let first = rewritten * 8;
        dataset
            .delete(&format!("id IN ({first}, {})", first + 1))
            .await
            .unwrap();
        let keeps_order = compaction_keeps_row_order(&dataset, dataset.version_id())
            .await
            .unwrap();
        assert!(!keeps_order, "a delete is not a compaction");

        let before = dataset.scan().try_into_batch().await.unwrap();
        let options = lance::dataset::optimize::CompactionOptions {
            target_rows_per_fragment: 6,
            defer_index_remap,
            ..Default::default()
        };
        lance::dataset::optimize::compact_files(&mut dataset, options, None)
            .await
            .unwrap();
        let after = dataset.scan().try_into_batch().await.unwrap();
        assert_eq!(before == after, rewritten == 1);
        let keeps_order = compaction_keeps_row_order(&dataset, dataset.version_id())
            .await
            .unwrap();
        assert_eq!(keeps_order, rewritten == 1);
    }
}

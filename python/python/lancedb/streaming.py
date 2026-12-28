# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Elastic streaming dataloader for PyTorch.

Provides StreamingDataset, a PyTorch IterableDataset that guarantees:

- **Elastic determinism**: for a fixed (num_splits, shuffle_seed, epoch) the set
  of samples that forms each global training step is identical regardless of
  world_size or num_workers.
- **Resumability**: state_dict / load_state_dict capture per-split consumption
  counts so training can resume from an exact mid-epoch position even when the
  distributed topology changes between runs.

Transform failures on bad rows (e.g. nulls or NaNs from incomplete data) can
be tolerated with ``on_transform_error="skip"`` or ``"fill"``; see the parameter
documentation on StreamingDataset for how this interacts with the guarantees
above.
"""

import contextlib
import ctypes
import hashlib
import heapq
import json
import logging
import math
import operator
import os
import pickle
import random
import re
import sys
import tempfile
import threading
import time
import warnings
from collections import deque
from collections.abc import Iterable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from copy import deepcopy
from dataclasses import dataclass
from multiprocessing import RawArray, get_all_start_methods, get_context
from typing import Any, Callable, cast, Iterator, Literal, NamedTuple, Optional, Union
from urllib.parse import urlsplit

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import torch
from torch.utils.data import DataLoader, IterableDataset, get_worker_info

from ._lancedb import _parse_field_path
from .permutation import (
    Permutation,
    PermutationBuilder,
    Transforms,
    WindowBatch,
    permutation_builder,
    _ensure_tables_open,
    _extract_plan_base_pin,
    _extract_plan_base_snapshot,
    _is_persisted_plan,
    _is_window_plan,
    _rebase_plan,
    _table_from_pickle_state,
    _table_to_pickle_state,
)
from ._table_snapshot import _identify_snapshot, _require_snapshot
from .arrow import AsyncRecordBatchReader
from .background_loop import LOOP
from .exceptions import (
    BlobSourceChangedError,
    BlobSourceNotFoundError,
    SnapshotVerificationError,
)
from .query import _U32_MAX
from .schema import row_addressable_blob_paths, schema_has_blob_field
from .table import LanceTable, Table
from .util import _format_field_path

logger = logging.getLogger(__name__)


def _uses_session_store_provider(table) -> bool:
    """Whether ``table``'s URI scheme resolves through a provider registered
    on its connection's ``Session``.

    pylance's own ``lance.dataset()`` (what ``to_lance()`` uses) only knows
    its built-in schemes, so such a table is readable only through its own
    LanceDB connection.
    """
    conn = getattr(table, "_conn", None)
    session = getattr(conn, "session", None)
    if session is None:
        return False
    uri = getattr(table, "uri", None) or getattr(conn, "uri", "") or ""
    scheme = urlsplit(uri).scheme
    if len(scheme) <= 1:
        # No scheme is a local path, and one letter is a Windows drive.
        scheme = "file"
    return scheme in session.store_registry.registered_schemes


# Multiplier used to combine shuffle_seed and epoch into a single permutation
# seed.  Chosen to be a large prime so different (seed, epoch) pairs produce
# distinct seeds for any practically encountered epoch count.
_EPOCH_PRIME = 100003

# Offsets added when seeding each split's 2-phase bounded shuffle
# permutation (distinct from _EPOCH_PRIME and from each other so they
# can't collide).  _SIGMA_PRIME also seeds the 1-phase shuffle of fixed splits.
_SIGMA_PRIME = 1000003
_SIGMA_SPLIT_PRIME = 3000017

DEFAULT_READ_BATCH_SIZE = 64
DEFAULT_PREFETCH_BATCHES = 4
DEFAULT_METRICS_HISTORY_SIZE = 1024
# 8 blocks of the recommended block_size=512 give max_shuffle_distance 4,096,
# which matched 1-phase validation loss in GPT-2 pretraining; S3 throughput
# was flat across window sizes.
DEFAULT_WINDOW_BLOCKS = 8
_UNSET = object()
# Shared-memory slot layout for StreamingDataset._worker_stats.
# Slots 0..2 are per-worker pipeline snapshots; slots 3..6 are cumulative
# counters updated under _worker_stats.get_lock(); slots 7.. hold per-split
# consumed row counts, indexed by global split.
_STAT_UNSCANNED = 0
_STAT_RAW = 1
_STAT_COOKED = 2
_STAT_BYTES_LOADED = 3
_STAT_FETCH_NS = 4
_STAT_TRANSFORM_NS = 5
_STAT_ROWS_SKIPPED = 6
_STAT_CONSUMED_BASE = 7
# Checkpoint schema version emitted by StreamingDataset.state_dict().
# Version 1 refers to legacy checkpoints saved before provenance metadata was
# added; load_state_dict() and merge_state_dicts() remain backward-compatible
# with v1 checkpoints.
CHECKPOINT_VERSION = 2
# Emitted only with reshuffle_splits_per_epoch=False. Readers that predate the
# option ignore its field, so they need a version that they already reject.
_FIXED_SPLITS_CHECKPOINT_VERSION = 3
_SUPPORTED_CHECKPOINT_VERSIONS = (
    1,
    CHECKPOINT_VERSION,
    _FIXED_SPLITS_CHECKPOINT_VERSION,
)

# Checkpoint keys pinning the 2-phase read order; absent in 1-phase checkpoints.
# block_size comes first so a 1-phase/2-phase mix reports the mode setting.
_TWO_PHASE_CHECKPOINT_KEYS = (
    "block_size",
    "max_shuffle_distance",
    "reshuffle_blocks_per_epoch",
)
_EXTERNAL_PLAN_CHECKPOINT_KEYS = (
    "plan_base_version",
    "plan_base_branch",
)
_CHECKPOINT_PROVENANCE_KEYS = (
    "table_id",
    "table_uri_fingerprint",
    "table_branch",
    "table_version",
    "table_generation",
    "filter",
    "columns",
    "output_schema_fingerprint",
    "shuffle",
    "shuffle_clump_size",
    "plan_mode",
    "on_transform_error",
    "policy_fingerprint",
)
# Lance operation names (``Operation::name()``) that never change table rows.
# Compaction (``Rewrite``) and index builds still have to keep the row count.
_ROW_PRESERVING_MAINTENANCE_OPERATIONS = frozenset({"Rewrite", "CreateIndex"})
# Bookkeeping operations that must also leave every summary count unchanged.
_SUMMARY_PRESERVING_MAINTENANCE_OPERATIONS = frozenset(
    {"ReserveFragments", "UpdateBases"}
)
# Physical row-identity columns. Compaction rewrites row addresses (and row
# ids, unless the table uses stable row ids), so a filter on them can select
# different rows after a Rewrite.
_PHYSICAL_ROW_ID_COLUMN = re.compile(r"\b_row(?:id|addr)\b", re.IGNORECASE)
# What ``load_state_dict`` replaces to read another version of the table.
_PLAN_ATTRIBUTES = (
    "_perm_table",
    "_table_version",
    "_table_generation",
    "_blocks_per_epoch",
)
# What changes between the iterations of a persistent DataLoader worker, besides
# the row order. The worker keeps the rest, such as its open tables.
_WORKER_ASSIGNMENT_ATTRIBUTES = (
    "_epoch",
    "_rank",
    "_world_size",
    "_rank_splits",
    "_blocks_per_epoch",
    "_resume_offset",
    "_resume_samples",
    "_resume_positions",
    "_pack_consumed",
    "_pack_blocks_emitted",
    "_pack_buffers",
)
_COMPACTION_NOOP_METADATA_KEYS = (
    "total_rows",
    "total_data_file_rows",
    "total_deletion_file_rows",
    "total_fragments",
    "total_data_files",
    "total_files_size",
)


def _strip_field_metadata(field: pa.Field) -> pa.Field:
    """Return a copy of ``field`` with metadata stripped recursively."""
    field_type = field.type
    if pa.types.is_struct(field_type):
        field_type = pa.struct(
            [
                _strip_field_metadata(field_type.field(i))
                for i in range(field_type.num_fields)
            ]
        )
    elif pa.types.is_list(field_type):
        field_type = pa.list_(_strip_field_metadata(field_type.value_field))
    elif pa.types.is_large_list(field_type):
        field_type = pa.large_list(_strip_field_metadata(field_type.value_field))
    elif pa.types.is_fixed_size_list(field_type):
        field_type = pa.list_(
            _strip_field_metadata(field_type.value_field), field_type.list_size
        )
    return pa.field(field.name, field_type, nullable=field.nullable)


def _schema_fingerprint(schema: pa.Schema) -> str:
    """Compute a deterministic SHA-256 fingerprint for an output Arrow schema."""
    canonical = pa.schema([_strip_field_metadata(field) for field in schema])
    return hashlib.sha256(canonical.serialize().to_pybytes()).hexdigest()


def _normalize_checkpoint_columns(
    columns: Optional[list[str] | dict[str, str]],
) -> Optional[list[str] | dict[str, str]]:
    """Return a JSON/pickle-safe copy of the column projection specification."""
    if columns is None:
        return None
    if isinstance(columns, dict):
        return dict(columns)
    return list(columns)


def _resolve_output_schema(
    table, columns: Optional[list[str] | dict[str, str]], *, base_only: bool = False
) -> pa.Schema:
    """Resolve the projected Arrow schema."""
    if columns is None:
        return table.schema
    if not isinstance(columns, dict):
        try:
            schema = table.schema
            return pa.schema([schema.field(name) for name in columns])
        except KeyError:
            pass
    query = table.search().select(columns).limit(1)
    if base_only:
        query = query.use_rte(False)
    return query.output_schema()


# Maps a blob column to the (offset, length) columns of its byte range, or to
# None to fetch the whole blob.
_BlobColumns = dict[str, Optional[tuple[str, str]]]


def _normalize_blob_columns(
    blob_columns: Optional[list[str] | dict[str, Optional[tuple[str, str]]]],
) -> _BlobColumns:
    if blob_columns is None:
        return {}
    if isinstance(blob_columns, dict):
        items = list(blob_columns.items())
    elif isinstance(blob_columns, (list, tuple)):
        items = [(name, None) for name in blob_columns]
    else:
        raise TypeError(
            "blob_columns must be a list of column names or a dict, "
            f"got {type(blob_columns).__name__}"
        )
    if not items:
        raise ValueError("blob_columns must name at least one column")
    normalized: _BlobColumns = {}
    for name, byte_range in items:
        if not isinstance(name, str):
            raise TypeError(f"blob_columns names must be strings, got {name!r}")
        if byte_range is not None:
            if (
                not isinstance(byte_range, (list, tuple))
                or len(byte_range) != 2
                or not all(isinstance(part, str) for part in byte_range)
            ):
                raise ValueError(
                    f"blob_columns[{name!r}] must be None or an "
                    f"(offset_column, length_column) pair, got {byte_range!r}"
                )
            byte_range = (byte_range[0], byte_range[1])
        normalized[name] = byte_range
    return normalized


def _check_blob_columns(schema: pa.Schema, blob_columns: _BlobColumns) -> None:
    """Raise unless each name, quoted or not, is a blob fetchable by row id."""
    fetchable = row_addressable_blob_paths(schema, quote_paths=True)
    for name in blob_columns:
        try:
            path = _format_field_path(_parse_field_path(name))
        except ValueError:
            path = None
        if path is None or path not in fetchable:
            raise ValueError(
                f"blob_columns: {name!r} is not a blob column that can be fetched "
                f"by row; this table has {fetchable}"
            )


def _plan_blob_read(
    schema: pa.Schema,
    columns: Optional[list[str] | dict[str, str]],
    blob_columns: _BlobColumns,
) -> tuple[list[str] | dict[str, str], list[str]]:
    """Return the projection to read and the column names of the final batch.

    Blob columns are left out of the read, which only needs their row ids. The
    fetched bytes take the place of a selected blob column, and are appended
    when the blob column is not selected.
    """
    selected = schema.names if columns is None else list(columns)
    if isinstance(columns, dict):
        for name in blob_columns:
            if columns.get(name, name) != name:
                raise ValueError(
                    f"columns maps {name!r} to {columns[name]!r}, but blob_columns "
                    "returns the bytes under that name; rename the output"
                )
        # Blobs are fetched by the row id that this column holds.
        if columns.get("_rowid", "_rowid") != "_rowid":
            raise ValueError(
                f"columns maps '_rowid' to {columns['_rowid']!r}, but blob_columns "
                "needs the real row id under that name; rename the output"
            )
    read = [name for name in selected if name not in blob_columns]
    for name, byte_range in blob_columns.items():
        for part in byte_range or ():
            if part not in read:
                raise ValueError(
                    f"blob_columns[{name!r}] reads its range from {part!r}, which is "
                    "not among the columns this dataset reads; add it to columns"
                )
    output = selected + [name for name in blob_columns if name not in selected]
    if "_rowid" not in read:
        read.append("_rowid")
    if isinstance(columns, dict):
        return {name: columns.get(name, name) for name in read}, output
    return read, output


def _fetch_blob_column(
    table, batch: pa.RecordBatch, column: str, byte_range: Optional[tuple[str, str]]
) -> pa.Array:
    """Fetch one blob value per row of ``batch``, in row order, with one call."""
    row_ids = batch.column("_rowid")
    if byte_range is None:
        return table.fetch_blobs(column, row_ids)
    offsets, lengths = (batch.column(name) for name in byte_range)
    # A row without a range has nothing to fetch.
    has_range = pc.and_(offsets.is_valid(), lengths.is_valid())
    requests = list(
        zip(
            row_ids.filter(has_range).to_pylist(),
            offsets.filter(has_range).to_pylist(),
            lengths.filter(has_range).to_pylist(),
        )
    )
    if not requests:
        return pa.nulls(batch.num_rows, pa.large_binary())
    values = table.fetch_blob_ranges(column, requests)
    if len(requests) == batch.num_rows:
        return values
    ranks = iter(range(len(requests)))
    return values.take(
        pa.array(
            [next(ranks) if present else None for present in has_range.to_pylist()],
            pa.int64(),
        )
    )


def _validate_packing_field(field: pa.Field, role: str = "token") -> None:
    if not (
        pa.types.is_list(field.type)
        or pa.types.is_large_list(field.type)
        or pa.types.is_fixed_size_list(field.type)
    ):
        raise ValueError(
            f"pack_sequences requires a list-typed {role} column; "
            f"{field.name} has type {field.type}"
        )
    if not pa.types.is_integer(field.type.value_type):
        raise ValueError(
            f"pack_sequences requires a {role} column with integer values; "
            f"{field.name} has value type {field.type.value_type}"
        )


def _copy_pack_buffer(buffer: dict, *, labeled: bool) -> dict[str, list[int]]:
    copied = {"tokens": list(buffer["tokens"]), "starts": list(buffer["starts"])}
    if labeled:
        labels = buffer.get("labels")
        if labels is None or len(labels) != len(copied["tokens"]):
            raise ValueError(
                "packed checkpoint must contain one label per buffered token"
            )
        copied["labels"] = list(labels)
    return copied


def _owned_split_progress(
    states: list[dict],
    num_splits: int,
    get_progress: Callable[[dict, int], dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return each split's progress from its owners, which must all agree."""
    owners: dict[int, tuple[dict[str, Any], int]] = {}
    for state in states:
        rank = state["rank"]
        for split in state["owned_splits"]:
            if not 0 <= split < num_splits:
                raise ValueError(f"invalid owned split {split} for rank {rank}")
            progress = get_progress(state, split)
            previous, previous_rank = owners.setdefault(split, (progress, rank))
            if progress != previous:
                differences = ", ".join(
                    name
                    if name == "pack buffer"
                    else f"{name} {previous[name]} != {progress[name]}"
                    for name in progress
                    if progress[name] != previous[name]
                )
                raise ValueError(
                    f"checkpoint progress disagrees for split {split} "
                    f"between ranks {previous_rank} and {rank}: {differences}"
                )
    for split in range(num_splits):
        if split not in owners:
            ranks = [state["rank"] for state in states]
            raise ValueError(
                f"no owner for split {split} in checkpoints from ranks {ranks}"
            )
    return [owners[split][0] for split in range(num_splits)]


class _PackedTokenBuffer:
    """A queue of immutable token slices; only emitted blocks are materialized.

    A snapshot owns its queue, but can retain the immutable slices. This avoids
    boxing or copying the remainder of a long document after every block.
    """

    def __init__(self) -> None:
        self._chunks: deque[np.ndarray | int] = deque()
        self._length = 0

    def __len__(self) -> int:
        return self._length

    def extend(self, values: Iterable[int] | np.ndarray) -> None:
        if isinstance(values, np.ndarray):
            # Arrow views are read-only. A repair callback may instead return
            # its own writable array; don't retain a mutable shared buffer.
            if values.dtype == np.uint64:
                # Preserve the int64 conversion used by packed Torch tensors.
                # A NumPy unsigned-to-signed assignment would wrap instead.
                array = np.asarray(values.tolist(), dtype=np.int64)
            else:
                array = values.copy() if values.flags.writeable else values
        else:
            array = np.asarray(list(values), dtype=np.int64)
        if len(array):
            self._chunks.append(array)
            self._length += len(array)

    def append(self, value: int) -> None:
        self._chunks.append(value)
        self._length += 1

    def pad(self, value: int, count: int) -> None:
        if count:
            self._chunks.append(np.full(count, value, dtype=np.int64))
            self._length += count

    def take(self, length: int) -> torch.Tensor:
        out = np.empty(length, dtype=np.int64)
        written = 0
        while written < length:
            chunk = self._chunks.popleft()
            if isinstance(chunk, np.ndarray):
                count = min(len(chunk), length - written)
                out[written : written + count] = chunk[:count]
                if count < len(chunk):
                    self._chunks.appendleft(chunk[count:])
                written += count
            else:
                out[written] = chunk
                written += 1
        self._length -= length
        return torch.from_numpy(out)

    def snapshot(self) -> "_PackedTokenBuffer":
        result = _PackedTokenBuffer()
        result._chunks = self._chunks.copy()
        result._length = self._length
        return result

    def to_list(self) -> list[int]:
        result: list[int] = []
        for chunk in self._chunks:
            if isinstance(chunk, np.ndarray):
                result.extend(chunk.tolist())
            else:
                result.append(chunk)
        return result


@dataclass
class _PackedBuffer:
    tokens: _PackedTokenBuffer
    starts: list[int]
    labels: Optional[_PackedTokenBuffer]

    @classmethod
    def empty(cls, *, labeled: bool) -> "_PackedBuffer":
        return cls(_PackedTokenBuffer(), [], _PackedTokenBuffer() if labeled else None)

    @classmethod
    def from_checkpoint(cls, checkpoint: dict, *, labeled: bool) -> "_PackedBuffer":
        checkpoint = _copy_pack_buffer(checkpoint, labeled=labeled)
        result = cls.empty(labeled=labeled)
        result.tokens.extend(checkpoint["tokens"])
        result.starts = checkpoint["starts"]
        if result.labels is not None:
            result.labels.extend(checkpoint["labels"])
        return result

    def snapshot(self) -> "_PackedBuffer":
        return _PackedBuffer(
            self.tokens.snapshot(),
            self.starts.copy(),
            self.labels.snapshot() if self.labels is not None else None,
        )

    def to_checkpoint(self) -> dict[str, list[int]]:
        result = {"tokens": self.tokens.to_list(), "starts": self.starts.copy()}
        if self.labels is not None:
            result["labels"] = self.labels.to_list()
        return result


def _packed_rows(column: pa.Array) -> list[np.ndarray]:
    """Get read-only integer views of each row, retaining its Arrow owner."""
    # The selected column is validated as an integer list at construction.
    if isinstance(column, pa.FixedSizeListArray):
        width = column.type.list_size
        offsets = np.arange(len(column) + 1, dtype=np.int64) * width
    else:
        column = cast(Union[pa.ListArray, pa.LargeListArray], column)
        offsets = column.offsets.to_numpy(zero_copy_only=True)
        offsets = offsets - offsets[0]
    # Use only this array's child range; the backing array may also contain
    # values outside the slice. Null validation is likewise scoped to this range.
    values = column.flatten().to_numpy(zero_copy_only=True)
    return [values[start:end] for start, end in zip(offsets[:-1], offsets[1:])]


def _sanitize_uri_for_identity(uri: str) -> str:
    """Normalize a database/backend URI without embedding credentials or queries."""
    parsed = urlsplit(uri)
    if not parsed.scheme or parsed.scheme == "file":
        local_path = parsed.path if parsed.scheme == "file" else uri
        return os.path.realpath(local_path)
    if parsed.scheme == "memory":
        return "memory://"
    host = parsed.hostname or ""
    port = f":{parsed.port}" if parsed.port is not None else ""
    return f"{parsed.scheme}://{host}{port}{parsed.path}"


def _is_memory_table(table) -> bool:
    conn_uri = getattr(getattr(table, "_conn", None), "uri", None) or ""
    return str(conn_uri).startswith("memory://")


def _version_transaction(table, version: int) -> Optional[dict]:
    """Return the transaction recorded for ``version``, or None.

    None means the version recorded no transaction or it could not be read,
    for example on Enterprise tables or after the version was cleaned up.
    """
    try:
        return table.version_transaction(version).get("transaction")
    except Exception:
        return None


def _timestamp_generation_for_version(table, version: int) -> Optional[str]:
    """Return the ``ts:`` generation token for ``version`` from its commit time."""
    try:
        for entry in table.list_versions():
            if entry.get("version") == version:
                ts = entry.get("timestamp")
                if ts is not None:
                    # list_versions() exposes naive local datetimes; convert to
                    # UTC epoch microseconds so generation is timezone-agnostic.
                    utc_us = int(round(ts.timestamp() * 1_000_000))
                    return f"ts:{version}:{utc_us}"
                break
    except Exception:
        return None
    return None


def _generation_for_version(table, version: int) -> Optional[str]:
    """Return an immutable generation token for ``version`` on ``table``.

    On Embedded tables (non-``memory://``), uses the UUID of the transaction
    that produced ``version`` (``tx:``), read with
    ``Table.version_transaction``. It survives retention cleanup of older
    manifests. On ``memory://`` and Enterprise tables, or when ``version``
    recorded no transaction, uses the commit time for ``version`` from
    ``table.list_versions()`` (``ts:``).
    """
    if isinstance(table, LanceTable) and not _is_memory_table(table):
        transaction = _version_transaction(table, version)
        if transaction is not None and transaction.get("uuid"):
            return f"tx:{version}:{transaction['uuid']}"
    return _timestamp_generation_for_version(table, version)


def _compute_table_identity(
    table, pinned_version: int, *, generation_table=None
) -> tuple[Optional[str], Optional[str]]:
    """Compute a credential-free backend URI fingerprint and snapshot generation.

    ``table_uri_fingerprint`` binds the checkpoint to the database/backend and
    table identifier without embedding credentials. ``table_generation`` binds
    it to ``pinned_version``'s own transaction UUID (or manifest timestamp) so
    dropping and recreating a table is detected while normal retention cleanup
    of older versions preserves the current snapshot's generation.
    """
    table_id = getattr(table, "id", table.name)
    backend_coord: Optional[str] = None
    if isinstance(table, LanceTable):
        conn = getattr(table, "_conn", None)
        raw_uri = getattr(conn, "uri", None) or getattr(table, "_dataset_uri", "") or ""
        if str(raw_uri).startswith("memory://"):
            backend_coord = f"memory:{id(conn)}"
        elif raw_uri:
            backend_coord = f"embedded:{_sanitize_uri_for_identity(str(raw_uri))}"
    else:
        db_name = getattr(table, "db_name", None) or ""
        db_url = ""
        region = ""
        host_override = ""
        raw_conn_state = getattr(table, "_connection_state", None)
        conn_obj = (
            getattr(raw_conn_state, "__self__", None)
            if callable(raw_conn_state)
            else None
        )
        if conn_obj is not None:
            raw_db_url = getattr(conn_obj, "db_url", None)
            if raw_db_url:
                db_url = _sanitize_uri_for_identity(str(raw_db_url))
            region = str(getattr(conn_obj, "region", None) or "")
            raw_host = getattr(conn_obj, "host_override", None)
            if raw_host:
                host_override = _sanitize_uri_for_identity(str(raw_host))
        else:
            serialized: Optional[str] = None
            if isinstance(raw_conn_state, str):
                serialized = raw_conn_state
            else:
                conn_state_fn = getattr(table, "_serialized_connection_state", None)
                if callable(conn_state_fn):
                    try:
                        serialized = conn_state_fn()
                    except Exception:
                        serialized = None
            if isinstance(serialized, str):
                try:
                    parsed_state = json.loads(serialized)
                    if isinstance(parsed_state, dict):
                        raw_db_url = parsed_state.get("db_url")
                        if raw_db_url:
                            db_url = _sanitize_uri_for_identity(str(raw_db_url))
                        region = str(parsed_state.get("region") or "")
                        raw_host = parsed_state.get("host_override")
                        if raw_host:
                            host_override = _sanitize_uri_for_identity(str(raw_host))
                except Exception:
                    pass
        has_db = bool(db_name or db_url)
        has_endpoint = bool(host_override or region)
        if has_db and has_endpoint:
            backend_coord = json.dumps(
                ["enterprise", db_name, db_url, region, host_override],
                separators=(",", ":"),
            )

    uri_fp: Optional[str] = None
    if backend_coord is not None:
        uri_fp = hashlib.sha256(
            json.dumps([backend_coord, table_id], separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    generation = _generation_for_version(
        generation_table if generation_table is not None else table,
        pinned_version,
    )
    return uri_fp, generation


def _checkout_private_snapshot(
    table, version: Optional[int], branch: Optional[str], *, strict: bool = False
):
    """Return a private table handle pinned to ``(version, branch)`` without
    mutating the caller's ``table`` handle.
    """
    if version is None:
        return table
    if strict:
        return table.branches.checkout(branch or "main", version)
    conn_uri = getattr(getattr(table, "_conn", None), "uri", "")
    if str(conn_uri).startswith("memory://"):
        return table
    if isinstance(table, LanceTable):
        if branch != table.current_branch():
            # Do not fall back to the caller's handle across branches: reading
            # generation or schema from the wrong branch would poison saved
            # checkpoints.
            return type(table)._open_from_pickle_state(
                table._conn,
                {
                    **table._reopen_state(),
                    "branch": branch,
                    "tracking_branch": branch,
                    "tracking_branch_identifier": None,
                    "checkout_version": version,
                    "namespace_client": table._table_namespace_client(),
                },
            )
        try:
            handle = table._private_copy()
            handle.checkout(version)
            return handle
        except Exception:
            return table

    current_branch_fn = getattr(table, "current_branch", None)
    current_branch = current_branch_fn() if callable(current_branch_fn) else None
    if branch != current_branch:
        return table.branches.checkout(branch or "main", version)
    try:
        handle = deepcopy(table)
        handle.checkout(version)
        return handle
    except Exception:
        return table


def _parse_checkpoint_version(state: dict, source: str) -> int:
    """Validate and return the checkpoint schema version (defaulting to legacy v1)."""
    if "checkpoint_version" not in state:
        return 1
    version = state["checkpoint_version"]
    if isinstance(version, bool) or not isinstance(version, int):
        raise ValueError(
            f"Unsupported checkpoint_version in {source}: {version!r}; "
            f"supported versions are {list(_SUPPORTED_CHECKPOINT_VERSIONS)}"
        )
    if version not in _SUPPORTED_CHECKPOINT_VERSIONS:
        raise ValueError(
            f"Unsupported checkpoint_version in {source}: {version}; "
            f"supported versions are {list(_SUPPORTED_CHECKPOINT_VERSIONS)}"
        )
    if (
        version == _FIXED_SPLITS_CHECKPOINT_VERSION
        and state.get("reshuffle_splits_per_epoch") is not False
    ):
        raise ValueError(
            f"{source} with checkpoint_version {version} must have "
            "reshuffle_splits_per_epoch=False"
        )
    return version


def _filter_uses_physical_row_ids(filter) -> bool:
    """Whether a dataset filter references ``_rowid`` or ``_rowaddr``.

    Such a filter may select different rows after compaction, so a saved
    position would no longer point at the same samples.
    """
    return isinstance(filter, str) and bool(_PHYSICAL_ROW_ID_COLUMN.search(filter))


def _compaction_keeps_row_order(table, version: int) -> bool:
    """Whether the compaction in ``version`` left every row in its scan position.

    False if that cannot be read, because reading the saved version is always safe.
    """
    try:
        return table._table._inner._compaction_keeps_row_order_sync(version)
    except Exception:
        return False


def _cleaned_up_error(saved_version: int, current_version: int) -> ValueError:
    return ValueError(
        f"table_version mismatch: checkpoint has {saved_version}, current dataset "
        f"has {current_version}. Version {saved_version} can no longer be opened. It "
        "may have been cleaned up"
    )


def _is_compaction_only_version_advance(
    table,
    saved_version: int,
    current_version: int,
    compactions: Optional[list[int]] = None,
) -> bool:
    """Return True if every version in (saved_version, current_version] on an
    Embedded, non-``memory://`` LanceTable is a non-data-mutating maintenance
    operation (compaction, index creation, or fragment reservation).

    Each version's operation is read with ``Table.version_transaction``. A
    version with no recorded transaction, or one that cannot be read, counts
    as a data change. Compaction versions are appended to ``compactions``.

    Raises ``ValueError`` if ``saved_version`` and some of the versions after it
    were cleaned up and the remaining ones are maintenance.
    """
    if not isinstance(table, LanceTable) or not 0 < saved_version < current_version:
        return False
    if _is_memory_table(table):
        return False
    try:
        version_meta = {
            entry["version"]: entry.get("metadata") or {}
            for entry in table.list_versions()
        }
    except Exception:
        return False

    saved_rows = version_meta.get(saved_version, {}).get("total_rows")
    cleaned_up = False
    for version in range(saved_version + 1, current_version + 1):
        if saved_version not in version_meta and version not in version_meta:
            cleaned_up = True
            continue
        transaction = _version_transaction(table, version)
        if transaction is None:
            # No recorded (or readable) transaction: treat it as a data change.
            return False
        operation = transaction.get("operation")
        cur_meta = version_meta.get(version, {})
        if operation in _ROW_PRESERVING_MAINTENANCE_OPERATIONS:
            if saved_rows is not None and cur_meta.get("total_rows") != saved_rows:
                return False
            if operation == "Rewrite" and compactions is not None:
                compactions.append(version)
            continue
        if operation in _SUMMARY_PRESERVING_MAINTENANCE_OPERATIONS:
            prev_meta = version_meta.get(version - 1)
            if prev_meta is None:
                return False
            if all(
                cur_meta.get(key) == prev_meta.get(key)
                for key in _COMPACTION_NOOP_METADATA_KEYS
            ):
                continue
        return False
    if cleaned_up:
        raise _cleaned_up_error(saved_version, current_version)
    return True


def _plan_entries(schema: pa.Schema) -> tuple[list[str], bytes]:
    """The columns that say what each entry of a plan reads, and the windows' shape."""
    metadata = schema.metadata or {}
    if "window_anchor" in schema.names:
        columns = ["window_anchor", "run_start", "run_end"]
        return columns, metadata.get(b"window_offsets", b"")
    if _is_window_plan(schema):
        return ["window_start"], metadata.get(b"window_length", b"")
    return ["row_id"], b""


def _validate_external_plan(
    plan_table: LanceTable,
    requested_num_splits: Optional[int],
) -> tuple[int, str, Optional[int], Optional[str]]:
    """Validate a caller-supplied permutation table and compute its identity.

    Reads only the permutation table (never the base table) in a single
    streaming pass over its entries and ``split_id``, verifying:

    - Required columns ``row_id``, or those that locate a window (``uint64``,
      non-null), and ``split_id`` (integer, non-null) are present.
    - Optional ``base_version``, ``base_branch``, and ``split_names`` schema
      metadata entries are well-formed when present.
    - The plan is non-empty, contains exactly contiguous split IDs
      ``0..num_splits - 1``, and every split has the same row count.

    Returns ``(num_splits, fingerprint, base_version, base_branch)``.
    """
    schema = plan_table.schema
    entry_columns, window_shape = _plan_entries(schema)
    columns = [*entry_columns, "split_id"]
    for name in columns:
        if name not in schema.names:
            raise ValueError(f"permutation_table must contain a '{name}' column")

    for entry_column in entry_columns:
        entry_type = schema.field(entry_column).type
        if not pa.types.is_uint64(entry_type):
            raise ValueError(
                f"permutation_table '{entry_column}' column must have type uint64, "
                f"got {entry_type}"
            )
    split_id_type = schema.field("split_id").type
    if not pa.types.is_integer(split_id_type):
        raise ValueError(
            "permutation_table 'split_id' column must have an integer type, "
            f"got {split_id_type}"
        )

    metadata = dict(schema.metadata or {})
    raw_base_version = metadata.get(b"base_version")
    base_version: Optional[int] = None
    if raw_base_version is not None:
        try:
            base_version = int(raw_base_version.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ValueError(
                "permutation_table has invalid base_version metadata: "
                f"{raw_base_version!r}"
            ) from exc
        if base_version < 0:
            raise ValueError(
                "permutation_table has invalid base_version metadata: "
                f"{raw_base_version!r}"
            )

    raw_base_branch = metadata.get(b"base_branch")
    base_branch: Optional[str] = None
    if raw_base_branch is not None:
        try:
            base_branch = raw_base_branch.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(
                "permutation_table has invalid base_branch metadata: "
                f"{raw_base_branch!r}"
            ) from exc
        if not base_branch:
            raise ValueError("permutation_table has invalid empty base_branch metadata")

    raw_split_names = metadata.get(b"split_names")
    split_names: Optional[list[str]] = None
    if raw_split_names is not None:
        try:
            parsed_split_names = json.loads(raw_split_names.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(
                "permutation_table has invalid split_names metadata: "
                f"{raw_split_names!r}"
            ) from exc
        if not isinstance(parsed_split_names, list) or not all(
            isinstance(name, str) for name in parsed_split_names
        ):
            raise ValueError(
                "permutation_table split_names metadata must be a JSON list of strings"
            )
        split_names = parsed_split_names

    counts_by_split: dict[int, int] = {}
    total_rows = 0
    hashers = {name: hashlib.sha256() for name in columns}

    for batch in plan_table.search().select(columns).limit(None).to_batches():
        if batch.num_rows == 0:
            continue
        for name in columns:
            if batch.column(name).null_count:
                raise ValueError(
                    f"permutation_table '{name}' column must not contain null values"
                )
        split_col = batch.column("split_id")

        total_rows += batch.num_rows
        vc = pc.value_counts(split_col)
        for split_val, count in zip(
            vc.field("values").to_pylist(), vc.field("counts").to_pylist()
        ):
            split_int = int(split_val)
            if split_int < 0:
                raise ValueError(
                    "permutation_table 'split_id' column must contain non-negative "
                    f"integers, got {split_int}"
                )
            counts_by_split[split_int] = counts_by_split.get(split_int, 0) + int(count)

        for name, column_hasher in hashers.items():
            values = batch.column(name).to_numpy(zero_copy_only=False)
            column_hasher.update(np.asarray(values, dtype="<u8").tobytes())

    if total_rows == 0:
        raise ValueError("permutation_table is empty")

    effective_num_splits = (
        len(counts_by_split) if requested_num_splits is None else requested_num_splits
    )
    expected_splits = set(range(effective_num_splits))
    if set(counts_by_split) != expected_splits:
        raise ValueError(
            f"permutation_table has split ids {sorted(counts_by_split)}, "
            f"but num_splits={effective_num_splits} requires exactly "
            f"{{0, ..., {effective_num_splits - 1}}}. Pass num_splits matching "
            "the plan's split count (e.g. `fixed=num_splits`)."
        )
    if len(set(counts_by_split.values())) > 1:
        raise ValueError(
            f"permutation_table has unequal split sizes "
            f"{dict(sorted(counts_by_split.items()))} (split id -> row count). "
            "Every split must have the same row count; build the plan with "
            "`fixed=num_splits` rather than `ratios`/`counts`/weighted `split_hash`."
        )
    if split_names is not None and len(split_names) != effective_num_splits:
        raise ValueError(
            f"permutation_table split_names metadata defines {len(split_names)} "
            f"split(s), expected {effective_num_splits}"
        )

    hasher = hashlib.sha256()
    hasher.update(f"plan:v1:{total_rows}:{base_version}:{base_branch}:".encode("utf-8"))
    for column_hasher in hashers.values():
        hasher.update(column_hasher.digest())
    hasher.update(window_shape)
    return effective_num_splits, hasher.hexdigest(), base_version, base_branch


def _build_bounded_permutation(n: int, max_distance: int, seed: int) -> np.ndarray:
    """Build a permutation of ``[0, n)`` with ``|sigma(k) - k| < max_distance``.

    Partitions ``[0, n)`` into consecutive chunks of ``max_distance`` entries
    (the last chunk may be shorter) and fully shuffles each chunk
    independently.  Since ``k`` and ``sigma(k)`` always fall in the same
    chunk, this trivially satisfies the displacement bound.  Vectorized
    (one random key matrix, sorted per row) so it stays cheap even sized to
    an entire split's live-row count.
    """
    if n == 0:
        return np.array([], dtype=np.int64)
    rng = np.random.default_rng(seed)
    sigma = np.arange(n, dtype=np.int64)
    num_full = n // max_distance
    full_len = num_full * max_distance
    if num_full:
        # Sorting i.i.d. random keys within each row of a
        # (num_full, max_distance) matrix gives, per row, a uniformly
        # random permutation of that row's column indices -- i.e. one
        # independent shuffled chunk per row, all at once.
        keys = rng.random((num_full, max_distance))
        chunk_perms = np.argsort(keys, axis=1)
        bases = (np.arange(num_full, dtype=np.int64) * max_distance)[:, None]
        sigma[:full_len] = (chunk_perms + bases).reshape(-1)
    if full_len < n:
        tail = np.arange(full_len, n, dtype=np.int64)
        tail_perm = np.argsort(rng.random(n - full_len))
        sigma[full_len:] = tail[tail_perm]
    return sigma


class _BlockSlice(NamedTuple):
    """Rows ``[start, stop)`` of one 2-phase block, by position within the block."""

    block_id: int
    start: int
    stop: int


class _UnshuffledBlockSlices(Sequence[_BlockSlice]):
    """Block slices for a contiguous range of live row positions."""

    def __init__(self, rows: range, block_size: int):
        self.rows = rows
        self.block_size = block_size
        self.ids = range(rows.start // block_size, -(-rows.stop // block_size))

    def __len__(self) -> int:
        return len(self.ids)

    def __getitem__(self, index: int) -> _BlockSlice:
        block_id = self.ids[index]
        start = block_id * self.block_size
        return _BlockSlice(
            block_id,
            max(self.rows.start - start, 0),
            min(self.rows.stop - start, self.block_size),
        )


class _TwoPhaseSplitReader:
    """Sequential-only stand-in for ``Permutation`` driving 2-phase reads.

    Duck-types ``Permutation.__getitems__`` so 2-phase's shuffled reads flow
    through the same stage-1 I/O machinery (``io_queue_depth`` prefetch,
    ``Future``-based fetches) used by 1-phase, instead of a separate ad hoc
    path.

    This split's assigned blocks, concatenated in order and restricted to
    live rows, give every row a dense natural rank in ``[0, num_rows)``.  A
    single permutation ``sigma`` of that rank space -- built once, with
    ``|sigma(rank) - rank| < max_shuffle_distance`` for every rank -- decides
    each row's output position.  A row may move anywhere within that bound,
    including into a different block's range entirely; the only restriction
    is the distance from its own natural rank, not which block it started
    in.  A block is evicted, and the next block assigned to this split read
    in to replace it, as soon as every one of its rows has been read past
    in the output order -- which happens naturally once ``sigma`` has been
    applied, without any extra bookkeeping about "generations" or "slots".
    Unshuffled reads derive block slices and offsets as each batch is fetched.

    Only one ``__getitems__`` call executes its own gather/evict logic at a
    time (serialized by ``_lock``): the block cache and read plan are
    shared, mutable state, and letting ``io_queue_depth`` submit multiple
    concurrent calls for the same split would race on them.  The actual
    block *fetches* do run concurrently with each other and with whichever
    call holds ``_lock``, though: each call, after satisfying its own rows,
    schedules background prefetches (on a small private executor, sized by
    ``prefetch_depth``) for the next few not-yet-loaded blocks the read
    plan is about to need, up to ``prefetch_depth`` blocks in flight or
    already fetched but not yet consumed at once.  By the time a later call
    actually needs one of those blocks, its fetch has often already
    completed, so the call just picks up the finished result instead of
    blocking on storage -- overlapping this split's own I/O with whatever
    is consuming its previous blocks, the same way ``io_queue_depth``
    overlaps I/O for 1-phase.
    """

    def __init__(
        self,
        block_ids: list[Any] | _UnshuffledBlockSlices,
        block_live_counts: Optional[list[int]],
        shuffle: bool,
        max_shuffle_distance: int,
        seed: int,
        read_block_fn: Callable[[Any], pa.Table],
        columns: Optional[list[str]],
        skip: int = 0,
        prefetch_depth: int = 1,
    ):
        self._block_ids = block_ids
        self._read_block_fn = read_block_fn
        self._columns = columns
        self._lock = threading.Lock()
        self._loaded: dict[int, pa.Table] = {}
        self._pending: dict[int, Future] = {}
        self._prefetch_depth = max(1, prefetch_depth)
        self._served_prefix = 0
        # Avoid rescanning blocks whose last use is behind the read watermark.
        self._visit_cursor = 0
        self._unshuffled_blocks = (
            block_ids if isinstance(block_ids, _UnshuffledBlockSlices) else None
        )
        if isinstance(block_ids, _UnshuffledBlockSlices):
            rows = block_ids.rows
            if not 0 <= skip <= len(rows):
                raise ValueError(f"skip ({skip}) out of range for {len(rows)} row(s)")
            self.num_rows = len(rows) - skip
            self._unshuffled_start = rows.start + skip
            first = self._unshuffled_start // block_ids.block_size - block_ids.ids.start
            self._block_visit_order = range(first, len(block_ids))
            self._served_batches: dict[int, int] = {}
            self._executor = ThreadPoolExecutor(max_workers=self._prefetch_depth)
            return

        counts = np.asarray(block_live_counts, dtype=np.int64)
        total_rows = int(counts.sum())
        num_blocks = len(block_ids)
        if not 0 <= skip <= total_rows:
            raise ValueError(f"skip ({skip}) out of range for {total_rows} row(s)")

        # Natural (block, then row) order: block_pos[k]/local_offset[k]
        # describe the row whose dense natural rank is exactly k.  These two
        # arrays are retained for the reader's whole lifetime, one entry per
        # row in the *entire* split (not just the resident window -- see the
        # whole-split-memory review thread, still open) -- so their dtype is
        # the full per-row memory cost, not a rounding choice.  block_pos
        # values are block indices (bounded by num_blocks) and local_offset
        # values are in-block row offsets (bounded by this split's largest
        # block), both far smaller than the row-rank range sigma/order below
        # need int64 for, so int32 halves that cost in the realistic case;
        # falls back to int64 only if a single split's block count or block
        # size itself exceeds what int32 can represent.
        max_count = int(counts.max()) if num_blocks else 0
        pos_dtype = np.int32 if num_blocks < 2**31 else np.int64
        local_dtype = np.int32 if max_count < 2**31 else np.int64
        block_pos = np.repeat(np.arange(num_blocks, dtype=pos_dtype), counts)
        local_offset = (
            np.concatenate([np.arange(c, dtype=local_dtype) for c in counts])
            if num_blocks
            else np.array([], dtype=local_dtype)
        )

        if shuffle and total_rows:
            sigma = _build_bounded_permutation(total_rows, max_shuffle_distance, seed)
        else:
            sigma = np.arange(total_rows, dtype=np.int64)

        # sigma is itself a permutation of dense ranks, so inverting it
        # (argsort) directly gives, for each output position, which
        # natural rank -- and thus which (block, local offset) -- to draw.
        # Slicing off the first `skip` entries resumes at a saved absolute
        # position: those rows were already consumed in an earlier run, so
        # blocks that only appear before `skip` are simply never
        # referenced and never loaded.
        order = np.argsort(sigma, kind="stable")[skip:]
        self._plan_block_pos = block_pos[order]
        self._plan_local_offset = local_offset[order]
        self.num_rows = total_rows - skip

        # Last plan position (inclusive) at which each block is still
        # needed, so it can be evicted as soon as we've read past it.
        # Computed with numpy (first occurrence in the reversed plan) rather
        # than a per-row Python loop: materializing the whole split's plan
        # as a Python list briefly costs about twice the plan arrays' memory.
        plan_len = len(self._plan_block_pos)
        if plan_len:
            visited, rev_first = np.unique(
                self._plan_block_pos[::-1], return_index=True
            )
            last_pos = plan_len - 1 - rev_first
            self._block_last_pos: dict[int, int] = dict(
                zip(visited.tolist(), last_pos.tolist())
            )
        else:
            self._block_last_pos = {}

        # Distinct blocks in the order the plan first needs them. Prefetch
        # walks this (one entry per block) instead of rescanning raw plan
        # positions, which costs one Python step per *row* scanned and
        # dominates read time once max_shuffle_distance is large.
        if plan_len:
            _, first_pos = np.unique(self._plan_block_pos, return_index=True)
            self._block_visit_order = self._plan_block_pos[np.sort(first_pos)].tolist()
        else:
            self._block_visit_order = []
        # io_queue_depth submits several calls at once and they may take
        # _lock out of order, so a later call's max index is not a safe
        # eviction point: an earlier, still-waiting call can need a block
        # whose last use precedes it, and evicting it forces a re-read.
        # Evict only behind _served_prefix, the first plan position not yet
        # returned by any call.
        self._served = np.zeros(self.num_rows, dtype=bool)
        # Created last so a failed construction leaves no threads behind.
        self._executor = ThreadPoolExecutor(max_workers=self._prefetch_depth)

    def _load_block(self, block_id: Any) -> pa.Table:
        # A block read can arrive as several record batches. Table.take on a
        # multi-chunk column concatenates the whole column first, so every
        # later gather from this block would copy all of it; combining once
        # here pays that copy a single time per block instead of per call.
        return self._read_block_fn(block_id).combine_chunks()

    def _last_block_position(self, block_pos: int) -> int:
        if self._unshuffled_blocks is None:
            return self._block_last_pos.get(block_pos, -1)
        blocks = self._unshuffled_blocks
        block_end = (blocks.ids[block_pos] + 1) * blocks.block_size
        return min(block_end - self._unshuffled_start, self.num_rows) - 1

    def _advance_served_prefix(self, idx_arr: np.ndarray) -> int:
        """Mark ``idx_arr`` served; return the last position of the served prefix."""
        if self._unshuffled_blocks is not None:
            # The I/O pipeline submits consecutive batches of positions, but
            # threads can acquire the reader lock out of order.
            self._served_batches[int(idx_arr[0])] = int(idx_arr[-1]) + 1
            while self._served_prefix in self._served_batches:
                self._served_prefix = self._served_batches.pop(self._served_prefix)
            return self._served_prefix - 1

        self._served[idx_arr] = True
        n = self.num_rows
        while self._served_prefix < n:
            window = self._served[self._served_prefix : self._served_prefix + 4096]
            if window.all():
                self._served_prefix += len(window)
            else:
                self._served_prefix += int(window.argmin())
                break
        return self._served_prefix - 1

    def __getitems__(self, indices) -> pa.RecordBatch:
        idx_arr = np.asarray(indices, dtype=np.int64)
        with self._lock:
            if self._unshuffled_blocks is None:
                block_pos_slice = self._plan_block_pos[idx_arr]
                local_off_slice = self._plan_local_offset[idx_arr]
            else:
                blocks = self._unshuffled_blocks
                block_pos_slice, local_off_slice = np.divmod(
                    idx_arr + self._unshuffled_start, blocks.block_size
                )
                block_pos_slice -= blocks.ids.start
                local_off_slice[block_pos_slice == 0] -= (
                    blocks.rows.start % blocks.block_size
                )
            for bp in np.unique(block_pos_slice).tolist():
                if bp not in self._loaded:
                    if bp in self._pending:
                        # Prefetched by an earlier call: block on it only if
                        # it hasn't finished yet -- often it already has.
                        self._loaded[bp] = self._pending.pop(bp).result()
                    else:
                        # read_block_fn already returns only this block's
                        # live rows, in natural (ascending) order -- no
                        # further filtering or reordering needed here.
                        self._loaded[bp] = self._load_block(self._block_ids[bp])

            # Group by source block (stable, so each block's rows keep
            # their relative order), gather from each, then invert the
            # grouping to restore this chunk's actual priority order.
            group_order = np.argsort(block_pos_slice, kind="stable")
            grouped_block_pos = block_pos_slice[group_order]
            grouped_local_off = local_off_slice[group_order]
            run_starts = np.flatnonzero(np.diff(grouped_block_pos)) + 1
            bounds = [0, *run_starts.tolist(), len(grouped_block_pos)]
            tables = [
                self._loaded[int(grouped_block_pos[start])].take(
                    grouped_local_off[start:end]
                )
                for start, end in zip(bounds[:-1], bounds[1:])
            ]
            combined = pa.concat_tables(tables)
            inverse = np.argsort(group_order)
            result = combined.take(inverse)

            watermark = self._advance_served_prefix(idx_arr)
            for bp in list(self._loaded):
                if self._last_block_position(bp) <= watermark:
                    del self._loaded[bp]

            # Top up the prefetch queue: scan forward from this call's end
            # for blocks the plan is about to need that aren't already
            # loaded or already being fetched, and hand them to the
            # background executor so a later call can often just pick up
            # the (by then finished) result above instead of blocking.
            room = self._prefetch_depth - len(self._pending)
            if room > 0:
                visit_order = self._block_visit_order
                while (
                    self._visit_cursor < len(visit_order)
                    and self._last_block_position(visit_order[self._visit_cursor])
                    <= watermark
                ):
                    self._visit_cursor += 1
                for i in range(self._visit_cursor, len(visit_order)):
                    if room == 0:
                        break
                    bp = visit_order[i]
                    if bp in self._loaded or bp in self._pending:
                        continue
                    if self._last_block_position(bp) <= watermark:
                        # Already read past: never needed again.
                        continue
                    self._pending[bp] = self._executor.submit(
                        self._load_block, self._block_ids[bp]
                    )
                    room -= 1

        if self._columns is not None:
            result = result.select(self._columns)
        return result.combine_chunks().to_batches()[0]

    def close(self) -> None:
        """Release this reader's background prefetch executor."""
        self._executor.shutdown(wait=False, cancel_futures=True)


def _default_process_group() -> Optional[tuple[int, int]]:
    """This process's rank and world size in the default process group, if any."""
    dist = torch.distributed
    if not (dist.is_available() and dist.is_initialized()):
        return None
    return dist.get_rank(), dist.get_world_size()


def _infer_rank() -> Optional[tuple[int, int]]:
    """The rank and world size to use when the caller passed neither."""
    group = _default_process_group()
    # Accelerator.prepare() shards an iterable dataset itself, so inferring a rank
    # here would drop rows. Whether the loader will be prepared is not knowable.
    accelerate_state = sys.modules.get("accelerate.state")
    if (
        group is not None
        and group[1] > 1
        and accelerate_state is not None
        and accelerate_state.is_initialized()
    ):
        raise ValueError(
            "StreamingDataset cannot infer rank and world_size while an Accelerate "
            "Accelerator is active, because Accelerator.prepare() also splits the "
            "data among ranks. If the DataLoader is prepared (the Hugging Face "
            "Trainer always prepares it), pass rank=0, world_size=1. Otherwise pass "
            "rank=accelerator.process_index, world_size=accelerator.num_processes."
        )
    return group


def _check_rank_pair(rank: Optional[int], world_size: Optional[int]) -> None:
    """Reject a lone rank or world size in a job with more than one rank."""
    if (rank is None) == (world_size is None):
        return
    group = _default_process_group()
    if (rank or 0) > 0 or (world_size or 1) > 1 or (group is not None and group[1] > 1):
        raise ValueError(
            "rank and world_size must be passed together in a job with more "
            "than one rank; omit both to use the default torch.distributed "
            "process group"
        )


def _splits_for_rank(
    rank: int, world_size: int, num_splits: int, split_ranks: Optional[tuple[int, ...]]
) -> list[int]:
    """The split indices ``rank`` reads, in ascending order."""
    if split_ranks is None:
        if num_splits % world_size != 0:
            sizes = [n for n in range(1, num_splits + 1) if num_splits % n == 0]
            if world_size > num_splits:
                remedy = f"pass a larger num_splits, such as {world_size}"
            else:
                remedy = "pass split_ranks to choose which rank reads each split"
            raise ValueError(
                f"num_splits ({num_splits}) must be divisible by world_size "
                f"({world_size}). This num_splits supports world sizes "
                f"{', '.join(map(str, sizes))}. To use {world_size} ranks, {remedy}"
            )
        share = num_splits // world_size
        return list(range(rank * share, (rank + 1) * share))
    if len(split_ranks) != num_splits:
        raise ValueError(
            f"split_ranks must name one rank per split: got {len(split_ranks)} "
            f"entries for {num_splits} splits"
        )
    if set(split_ranks) != set(range(world_size)):
        raise ValueError(
            f"split_ranks must give every rank from 0 to {world_size - 1} at least "
            f"one split and name no other rank, got {list(split_ranks)}"
        )
    return [split for split, owner in enumerate(split_ranks) if owner == rank]


def _default_worker_start_method() -> str:
    """Return the worker start method used when the caller omits a context."""
    if "forkserver" in get_all_start_methods():
        return "forkserver"
    return "spawn"


class _RawBatch(NamedTuple):
    """A fetched batch on its way to the transform stage."""

    batch: pa.RecordBatch | WindowBatch
    fetch_ms: float
    # Samples whose blob_columns bytes could not be fetched, by position in batch.
    blob_errors: dict[int, list[Exception]]


@dataclass(frozen=True, slots=True)
class BatchLatencyObservation:
    """Per-emission steady-state latency and queue-occupancy observation.

    All durations are in milliseconds. Because Stage 1 (I/O fetch), Stage 2
    (transform), and DataLoader prefetch run concurrently across threads and
    worker processes, ``fetch_ms``, ``transform_ms``, ``queue_wait_ms``, and
    ``consumer_wait_ms`` can overlap and their sum may exceed wall-clock step
    time. Setup time (dataset construction / plan building) is excluded.
    """

    rank: int
    worker_id: int
    step: int
    fetch_ms: float
    transform_ms: float
    queue_wait_ms: float
    consumer_wait_ms: float
    raw_queue_depth: int
    prefetch_queue_depth: int
    batch_size: int


@dataclass(frozen=True, slots=True)
class LatencyDistribution:
    """Percentile summary (in milliseconds) for a single latency metric."""

    count: int
    mean_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


@dataclass(frozen=True, slots=True)
class StageLatencySummary:
    """Latency distributions and peak queue depths for one scope."""

    count: int
    fetch_ms: LatencyDistribution
    transform_ms: LatencyDistribution
    queue_wait_ms: LatencyDistribution
    consumer_wait_ms: LatencyDistribution
    max_raw_queue_depth: int
    max_prefetch_queue_depth: int


@dataclass(frozen=True, slots=True)
class LatencySummary:
    """Post-warmup latency distributions overall, per worker, and per rank."""

    count: int
    warmup_skipped: int
    overall: StageLatencySummary
    by_worker: dict[int, StageLatencySummary]
    by_rank: dict[int, StageLatencySummary]


def _empty_distribution() -> LatencyDistribution:
    return LatencyDistribution(
        count=0,
        mean_ms=0.0,
        p50_ms=0.0,
        p95_ms=0.0,
        p99_ms=0.0,
        max_ms=0.0,
    )


def _compute_distribution(values: list[float]) -> LatencyDistribution:
    if not values:
        return _empty_distribution()
    arr = np.asarray(values, dtype=np.float64)
    p50, p95, p99 = np.percentile(arr, [50.0, 95.0, 99.0])
    return LatencyDistribution(
        count=len(values),
        mean_ms=float(np.mean(arr)),
        p50_ms=float(p50),
        p95_ms=float(p95),
        p99_ms=float(p99),
        max_ms=float(np.max(arr)),
    )


def _summarize_stage_group(
    observations: list[BatchLatencyObservation],
) -> StageLatencySummary:
    if not observations:
        empty = _empty_distribution()
        return StageLatencySummary(
            count=0,
            fetch_ms=empty,
            transform_ms=empty,
            queue_wait_ms=empty,
            consumer_wait_ms=empty,
            max_raw_queue_depth=0,
            max_prefetch_queue_depth=0,
        )
    return StageLatencySummary(
        count=len(observations),
        fetch_ms=_compute_distribution([o.fetch_ms for o in observations]),
        transform_ms=_compute_distribution([o.transform_ms for o in observations]),
        queue_wait_ms=_compute_distribution([o.queue_wait_ms for o in observations]),
        consumer_wait_ms=_compute_distribution(
            [o.consumer_wait_ms for o in observations]
        ),
        max_raw_queue_depth=max(o.raw_queue_depth for o in observations),
        max_prefetch_queue_depth=max(o.prefetch_queue_depth for o in observations),
    )


def summarize_latency_observations(
    observations: Iterable[BatchLatencyObservation],
    *,
    warmup: int = 0,
) -> LatencySummary:
    """Compute post-warmup p50/p95/p99 summaries overall, per worker, and per rank.

    When observations from multiple ranks are supplied, ``warmup`` skips the
    first ``warmup`` steady-state emissions (ordered by ``step``) on **each**
    rank independently.
    """
    if isinstance(warmup, bool) or not isinstance(warmup, int) or warmup < 0:
        raise ValueError(f"warmup must be a non-negative integer, got {warmup!r}")

    by_rank_raw: dict[int, list[BatchLatencyObservation]] = {}
    for obs in observations:
        by_rank_raw.setdefault(obs.rank, []).append(obs)

    kept: list[BatchLatencyObservation] = []
    warmup_skipped = 0
    by_rank_kept: dict[int, list[BatchLatencyObservation]] = {}
    by_worker_kept: dict[int, list[BatchLatencyObservation]] = {}

    for rank in sorted(by_rank_raw):
        rank_obs = sorted(by_rank_raw[rank], key=lambda o: o.step)
        steady = [o for o in rank_obs if o.step >= warmup]
        warmup_skipped += len(rank_obs) - len(steady)
        if steady:
            by_rank_kept[rank] = steady
            kept.extend(steady)
            for obs in steady:
                by_worker_kept.setdefault(obs.worker_id, []).append(obs)

    return LatencySummary(
        count=len(kept),
        warmup_skipped=warmup_skipped,
        overall=_summarize_stage_group(kept),
        by_worker={
            wid: _summarize_stage_group(by_worker_kept[wid])
            for wid in sorted(by_worker_kept)
        },
        by_rank={
            rank: _summarize_stage_group(by_rank_kept[rank])
            for rank in sorted(by_rank_kept)
        },
    )


class _WorkerSample(NamedTuple):
    data: Any
    dataset: "StreamingDataset"
    # (worker_id, fetch_ms, transform_ms, queue_wait_ms, raw_q, prefetch_q)
    metrics: Optional[tuple[int, float, float, float, int, int]] = None


class _WorkerBatch(NamedTuple):
    data: Any
    state: dict
    # (worker_id, fetch_ms, transform_ms, queue_wait_ms, raw_q, prefetch_q, batch_size)
    metrics: Optional[tuple[int, float, float, float, int, int, int]] = None


class _ConsumerIteratorLease(NamedTuple):
    owner_token: int
    owner_thread: int


class _CheckpointCollate:
    """Attach the worker's post-fetch state to a collated batch."""

    def __init__(self, collate_fn: Callable):
        self._collate_fn = collate_fn

    def __call__(self, samples):
        try:
            if isinstance(samples, list):
                if not samples:
                    return _WorkerBatch(self._collate_fn(samples), {}, None)
                worker_samples = samples
                data = self._collate_fn([sample.data for sample in worker_samples])
                dataset = worker_samples[-1].dataset
                sample_metrics = [
                    sample.metrics
                    for sample in worker_samples
                    if sample.metrics is not None
                ]
                if sample_metrics:
                    last = sample_metrics[-1]
                    batch_metrics: Optional[
                        tuple[int, float, float, float, int, int, int]
                    ] = (
                        last[0],
                        max(m[1] for m in sample_metrics),
                        max(m[2] for m in sample_metrics),
                        max(m[3] for m in sample_metrics),
                        last[4],
                        last[5],
                        len(worker_samples),
                    )
                else:
                    batch_metrics = None
            else:
                data = self._collate_fn(samples.data)
                dataset = samples.dataset
                if samples.metrics is not None:
                    m = samples.metrics
                    batch_metrics = (m[0], m[1], m[2], m[3], m[4], m[5], 1)
                else:
                    batch_metrics = None
        except StopIteration as exc:
            raise RuntimeError(
                "collate_fn raised StopIteration before returning a batch"
            ) from exc
        state = (
            dataset._checkpoint_snapshot(packed_buffer_snapshots=True)
            if dataset._pack_sequences is not None
            else dataset._checkpoint_snapshot()
        )
        return _WorkerBatch(data, state, batch_metrics)


class _WorkerAssignments:
    """Tells persistent workers what to read, through files in a directory.

    A worker starts with the dataset state it was pickled with. Before each later
    iteration the parent publishes the new state under the next number, and every
    worker applies the latest one when it starts to iterate. Applying a state
    replaces the previous one, so a worker still busy with an iteration that the
    trainer abandoned cannot affect the next.

    Files, unlike queues, need no file descriptors per worker, of which
    ``forkserver`` can only pass a limited number.
    """

    def __init__(self, directory: str):
        self._directory = directory
        self._published = 0

    def publish(self, dataset: "StreamingDataset") -> None:
        self._published += 1
        path = os.path.join(self._directory, str(self._published))
        # Renamed once complete, so that a worker never reads a partial file.
        with open(f"{path}.tmp", "wb") as f:
            pickle.dump(dataset._worker_assignment(), f, pickle.HIGHEST_PROTOCOL)
        os.rename(f"{path}.tmp", path)
        # A worker can still be reading the previous file, but not older ones.
        with contextlib.suppress(OSError):
            os.remove(os.path.join(self._directory, str(self._published - 2)))

    def apply_latest(self, dataset: "StreamingDataset") -> None:
        published = [int(n) for n in os.listdir(self._directory) if n.isdigit()]
        if published:
            path = os.path.join(self._directory, str(max(published)))
            with open(path, "rb") as f:
                dataset._apply_worker_assignment(pickle.load(f))


class _StreamingDatasetAdapter(IterableDataset):
    """Yield private sample wrappers for :class:`StreamingDataLoader`."""

    def __init__(self, dataset: "StreamingDataset"):
        super().__init__()
        self.dataset = dataset
        self.assignments: Optional[_WorkerAssignments] = None

    def __iter__(self):
        if self.assignments is not None and get_worker_info() is not None:
            self.assignments.apply_latest(self.dataset)
        samples = self.dataset._iter(consumer_checkpoint_transport=True)
        # Python 3.12 does not close the inner generator along with this one.
        with contextlib.closing(samples):
            for sample in samples:
                metrics = self.dataset._last_sample_metrics
                yield _WorkerSample(sample, self.dataset, metrics)

    def __getattr__(self, name):
        dataset = self.__dict__.get("dataset")
        if dataset is None:
            raise AttributeError(name)
        return getattr(dataset, name)


class _ConsumerCommitIterator:
    def __init__(
        self,
        iterator,
        dataset: "StreamingDataset",
        *,
        owner_token: int,
        require_uniform: bool,
        persistent_loader: Optional["StreamingDataLoader"] = None,
    ):
        self._iterator = iterator
        self._dataset = dataset
        self._owner_token = owner_token
        self._require_uniform = require_uniform
        # Set when the workers outlive this iterator.
        self._persistent_loader = persistent_loader
        self._failed = False
        self._released = False
        self._terminal = False

    def __iter__(self):
        return self

    def __next__(self):
        if self._terminal:
            raise StopIteration
        t_wait_start = time.perf_counter()
        try:
            batch = next(self._iterator)
        except StopIteration:
            self._terminal = True
            if self._persistent_loader is not None and self._failed:
                self._persistent_loader._stop_persistent_workers()
            self._release()
            raise
        except BaseException as exc:
            self._failed = True
            self._dataset._invalidate_checkpoint(
                f"a DataLoader batch failed before it was returned: {exc}"
            )
            raise
        consumer_wait_ms = (time.perf_counter() - t_wait_start) * 1000.0
        try:
            if not isinstance(batch, _WorkerBatch):
                raise RuntimeError(
                    "StreamingDataLoader did not receive worker checkpoint metadata"
                )
            self._dataset._commit_worker_state(
                batch.state, require_uniform=self._require_uniform
            )
        except BaseException as exc:
            self._failed = True
            self._dataset._invalidate_checkpoint(
                f"a DataLoader batch failed before it was returned: {exc}"
            )
            raise
        if batch.metrics is not None:
            (
                worker_id,
                fetch_ms,
                transform_ms,
                queue_wait_ms,
                raw_q,
                prefetch_q,
                batch_size,
            ) = batch.metrics
            self._dataset._record_latency_observation(
                worker_id=worker_id,
                fetch_ms=fetch_ms,
                transform_ms=transform_ms,
                queue_wait_ms=queue_wait_ms,
                consumer_wait_ms=consumer_wait_ms,
                raw_queue_depth=raw_q,
                prefetch_queue_depth=prefetch_q,
                batch_size=batch_size,
            )
        return batch.data

    def _release(self) -> None:
        if self.__dict__.get("_released", True):
            return
        self._released = True
        dataset = self.__dict__.get("_dataset")
        if dataset is not None:
            dataset._release_consumer_iterator(self._owner_token)

    def _shutdown_workers(self):
        if self.__dict__.get("_released", True):
            return None
        self._terminal = True
        iterator = self.__dict__.get("_iterator")
        shutdown = getattr(iterator, "_shutdown_workers", None)
        if self._persistent_loader is not None:
            shutdown = self._persistent_loader._stop_persistent_workers
        try:
            if shutdown is not None:
                shutdown()
            else:
                fetcher = getattr(iterator, "_dataset_fetcher", None)
                dataset_iterator = getattr(fetcher, "dataset_iter", None)
                close = getattr(dataset_iterator, "close", None)
                if close is None:
                    raise RuntimeError(
                        "StreamingDataLoader could not close its inner iterator"
                    )
                close()
        except BaseException as exc:
            self._dataset._invalidate_checkpoint(
                f"a DataLoader iterator could not be shut down safely: {exc}"
            )
            raise
        else:
            self._release()

    def __del__(self):
        try:
            if self._persistent_loader is not None and not self._failed:
                # The next iteration resumes from the last batch returned here.
                self._terminal = True
                self._release()
            else:
                self._shutdown_workers()
        except BaseException:
            pass

    def __getattr__(self, name):
        return getattr(self._iterator, name)


def sample_seed(shuffle_seed: int, epoch: int, position: int) -> int:
    """Derive the random seed of one sample.

    The seed is a hash of the three arguments and nothing else, so a restarted
    run computes the same seeds without storing any random state. It is the BLAKE2b
    digest of ``"{shuffle_seed}:{epoch}:{position}"``, computed with
    ``digest_size=8``, read as a big-endian integer and shifted right by one bit.

    [StreamingDataset][lancedb.streaming.StreamingDataset] calls this for every
    sample when ``pass_sample_info=True``. Call it directly to seed samples from
    another run seed or epoch, for example when ``permutation_table`` is set.

    Parameters
    ----------
    shuffle_seed:
        Seed of the training run.
    epoch:
        Training epoch.
    position:
        The sample's position in the epoch, from
        [SampleInfo.positions][lancedb.streaming.SampleInfo].

    Returns
    -------
    int
        A seed from 0 to ``2**63 - 1``, which ``torch.manual_seed``,
        ``random.seed`` and ``numpy.random.default_rng`` accept. The older
        ``numpy.random.seed`` needs ``seed % 2**32``.

    Examples
    --------
    >>> from lancedb.streaming import sample_seed
    >>> sample_seed(42, 0, 7) == sample_seed(42, 0, 7)
    True
    >>> sample_seed(42, 0, 7) == sample_seed(42, 1, 7)
    False
    """
    key = f"{int(shuffle_seed)}:{int(epoch)}:{int(position)}".encode()
    digest = hashlib.blake2b(key, digest_size=8).digest()
    return int.from_bytes(digest, "big") >> 1


@dataclass(frozen=True)
class SampleInfo:
    """The seed and position of each row in a transform's batch.

    [StreamingDataset][lancedb.streaming.StreamingDataset] passes this as the
    second argument of ``transform`` when ``pass_sample_info=True``. Both lists
    have one entry per row of the batch, in row order. With a plan of windows,
    each window is one row.

    Attributes
    ----------
    seeds:
        Random seed of each sample, from
        [sample_seed][lancedb.streaming.sample_seed].
    positions:
        Position of each sample in the epoch's global order, counted from 0
        across all splits. It does not depend on the rank, the number of ranks
        or the number of DataLoader workers. ``position % num_splits`` is the
        split, and ``position // num_splits`` is the row within the split.
    """

    seeds: list[int]
    positions: list[int]


class StreamingDataset(IterableDataset):
    """An elastic, resumable PyTorch IterableDataset backed by a LanceDB table.

    The table is partitioned into ``num_splits`` fixed splits using a
    deterministic random shuffle controlled by ``shuffle_seed`` and ``epoch``.
    By default each rank is assigned a contiguous block of splits (see
    ``split_ranks`` to choose the assignment), and within a rank each
    DataLoader worker is assigned a contiguous sub-block.  Samples are yielded
    by round-robining over the assigned splits, one sample per split per cycle.

    Internally ``__iter__`` runs a two-stage pipeline:

    - **Stage 1 (I/O)**: one thread pool with ``num_splits * io_queue_depth``
      workers fetches raw ``RecordBatch`` objects from LanceDB in parallel
      across all splits and places them in a per-split raw-batch queue.
    - **Stage 2 (transform)**: a second thread pool with
      ``transform_parallelism`` workers picks up raw batches, applies the
      transform, and places the results in a per-split cooked-row queue.  By
      default, the number of workers is determined by ``os.cpu_count()``.

    The main thread round-robins over the cooked queues, yielding one row per
    split per cycle.

    Parameters
    ----------
    table:
        LanceDB table to stream from. Row-level plans on RTE tables read
        one published base snapshot. Pending WAL writes become visible to a new
        plan once they reach the base table. When ingest is active, ranks should
        reuse the same persisted plan or build against the same explicit checkout.
        To use an RTE table with spawned workers, use reopenable storage.
    num_splits:
        Number of fixed splits to partition the table into.  Must be divisible
        by ``world_size`` unless ``split_ranks`` is passed.  When used with
        DataLoader workers it must also be divisible by
        ``world_size * num_workers``, or meet the worker rule in
        ``split_ranks`` when that is passed.  Defaults to the plan's split
        count when ``permutation_table`` is provided, otherwise to
        ``world_size``.  ``split_ranks`` needs one of the two to be passed.
        If the row count (after any ``filter``) is not evenly divisible by
        ``num_splits``, the surplus rows — at most ``num_splits - 1`` per epoch
        — are silently dropped to keep all splits the same length.
    permutation_table:
        Optional prebuilt or persisted permutation ``LanceTable`` (for example,
        produced by ``permutation_builder(table).split_random(fixed=num_splits,
        seed=42).persist(plan_db, "plan_v1").execute()``).  When supplied,
        construction skips building a new permutation and performs no
        base-table planning scan.  The plan table and base table may live on
        different connections (such as a local NVMe plan table paired with an
        Embedded object-store or Enterprise base table).  Persisted plans are
        pinned to their current snapshot at construction and reopened by
        reference in spawned DataLoader workers without copying the plan as
        Arrow data.  The plan must contain non-null ``row_id`` (``uint64``) and
        ``split_id`` (integer) columns with contiguous split IDs
        ``0..num_splits - 1`` and equal row counts across all splits.  A plan
        of windows has a ``window_start`` column in place of ``row_id``, or
        ``window_anchor``, ``run_start`` and ``run_end`` columns.  Cannot be
        combined with ``filter``, ``shuffle``, ``shuffle_seed``, ``epoch``,
        ``shuffle_clump_size``, ``reshuffle_splits_per_epoch``,
        ``split_strategy``, or ``block_size``; passing any of those alongside
        ``permutation_table`` raises ``ValueError``.
        With more than one rank, every rank must use the same plan; see ``rank``.
        Enterprise permutation tables are not supported.

        ```python
        plan = (
            permutation_builder(table)
            .split_random(fixed=4, seed=42)
            .persist(plan_db, "train_plan")
            .execute()
        )
        ds = StreamingDataset(table, permutation_table=plan, num_splits=4)
        ```

        The plan can also be made of windows of rows, for training on time series
        or robot episodes (see
        [PermutationBuilder.windows][lancedb.permutation.PermutationBuilder.windows]).
        Each sample is then one window: a row whose columns are lists of the
        window's values. In windows built with ``offsets``, only the columns with
        offsets are lists. Every count (``read_batch_size``, checkpoints, metrics) is
        in windows. Lower ``read_batch_size`` for long windows, since a fetch holds
        that many windows in memory. Not compatible with ``pack_sequences``.

        ```python
        plan = (
            permutation_builder(frames)
            .windows(16, stride=4, key="episode_id")
            .split_random(fixed=4, seed=42)
            .execute()
        )
        # Each column becomes a tensor of shape (batch_size, 16, ...).
        ds = StreamingDataset(
            frames,
            columns=["state", "action"],
            permutation_table=plan,
            transform=batch_to_tensor_dict,
        )
        ```
    shuffle:
        Whether to randomly assign rows to splits.  When ``True`` (the
        default) rows are shuffled using ``shuffle_seed`` and ``epoch``.
        When ``False`` rows are divided into splits sequentially in storage
        order, which can be useful for deterministic debugging or evaluation.
        Ignored when ``split_strategy`` is provided; cannot be passed with
        ``permutation_table``.
    split_strategy:
        Escape hatch for any ``PermutationBuilder`` split strategy this class
        doesn't otherwise expose a dedicated parameter for -- ``split_hash``,
        ``split_calculated``, ``bootstrap_sample`` (uniform sampling with
        replacement), ``weighted_sample`` (sampling in proportion to a weight), or
        any strategy added later.  A callable that receives a
        fresh ``PermutationBuilder`` for ``table`` and returns a configured one;
        it is called and ``.execute()``'d directly, taking over permutation
        construction entirely.  When provided, ``shuffle``, ``shuffle_seed``,
        ``epoch``, and ``shuffle_clump_size`` do not affect the plan -- the
        callable is solely responsible for how rows are split and ordered.
        (``shuffle_seed`` and ``epoch`` still set the per-sample seeds; see
        ``pass_sample_info``.)  For example,
        ``split_strategy=lambda b: b.bootstrap_sample(10_000, fixed=num_splits,
        seed=42)`` draws 10,000 samples with replacement, divided evenly across
        ``num_splits`` splits.
        With more than one rank, the callable must build the same plan on every
        rank, so pass a fixed ``seed`` to any random strategy; see ``rank``.
        Cannot be combined with ``block_size``.
    shuffle_seed:
        Base seed for the random permutation.  Combined with ``epoch`` so
        each epoch produces a different ordering.  Pass ``None`` to generate
        a random seed at construction time.  Each rank would generate its own
        seed, so with more than one rank pass the same integer on every rank;
        see ``rank``.
    epoch:
        Current training epoch.  Combined with ``shuffle_seed`` so that each
        epoch produces a different sample ordering.  By default the epoch also
        changes which rows each split holds; see ``reshuffle_splits_per_epoch``.
    rank:
        This process's data-parallel rank: which share of the splits it reads.
        Pass ``rank`` and ``world_size`` together, or omit both to use the
        default ``torch.distributed`` process group.  Passing only a ``rank``
        above 0 or only a ``world_size`` above 1 raises ``ValueError``, as does
        passing only one of them when the default group has more than one rank.
        Without an initialized group, omitting both reads the whole table in one
        process.  A group initialized after construction is picked up when
        iteration starts: passing only one of them is then checked again, and
        omitting both requires ``num_splits``.  A ``split_ranks`` that names
        more than one rank needs the group, or an explicit ``rank`` and
        ``world_size``, at construction.

        Pass both explicitly when the default group is not the data-parallel
        group.  With tensor or pipeline parallelism, ranks that share a batch
        must pass the same ``rank``.  Pass ``rank=0, world_size=1`` to read the
        whole table on every rank or on a single one, such as when only rank 0
        evaluates.  Pass it too when something else splits the data among
        ranks, as Accelerate's ``Accelerator.prepare()`` and the Hugging Face
        ``Trainer`` do.  Omitting both while an ``Accelerator`` is active on
        more than one rank raises ``ValueError``.

        Ranks only read different rows if they shuffle with the same seed.
        When shuffling with ``shuffle_seed=None`` on more than one rank, an
        omitted rank raises ``ValueError`` and an explicit one emits a warning.
        Accelerate also needs the same integer ``shuffle_seed`` on every rank.
        With ``split_strategy`` or ``permutation_table``, every rank must use
        the same plan: pass a fixed seed to each random step that builds it, or
        share one persisted plan.  Differing plans are not detected.
    world_size:
        Total number of data-parallel ranks.  See ``rank``.

        The dataset has no length, so trainers that derive the number of steps
        from ``len()`` need it set explicitly, such as ``max_steps`` in the
        Hugging Face ``TrainingArguments``.
    split_ranks:
        Which rank reads each split: entry ``i`` is the rank that reads split
        ``i``.  Pass the same value on every rank.  By default each rank reads an
        equal, contiguous block of splits, which needs a ``num_splits`` divisible
        by ``world_size``.  Pass this to run on any other number of ranks up to
        ``num_splits``, for example to resume a job with 8 splits on 6 ranks:
        ``split_ranks=[0, 0, 1, 1, 2, 3, 4, 5]``.  Every rank needs at least one
        split.

        Every split serves the same number of rows, so ranks that read more
        splits read more rows.  Give each rank a batch size proportional to its
        number of splits.  Every rank then takes the same number of steps, and
        global steps hold the same rows as on a world size that divides
        ``num_splits``.  With equal batch sizes, ranks finish at different steps,
        which can hang synchronous training.  When gradients are averaged across
        ranks, scale each rank's mean loss by its number of splits times
        ``world_size / num_splits``.  With DataLoader workers, use the same
        ``num_workers`` on every rank, and make sure it divides every rank's
        number of splits.  A different ``num_workers`` per rank can also make
        ranks finish at different steps.
    read_batch_size:
        Number of rows fetched from each split in a single ``take_offsets``
        call.  Larger values amortise per-request overhead (critical on object
        storage) at the cost of higher memory usage per split buffer.  Defaults
        to ``DEFAULT_READ_BATCH_SIZE`` (64).
    io_queue_depth:
        Number of fetched batches to keep ahead of the transform stage per
        split: this bounds the combined count of in-flight fetches and
        already-fetched batches still waiting for a transform slot.  Higher
        values overlap storage latency with transform and training compute
        at the cost of more memory and threads, but I/O stops running ahead
        once this many batches are buffered, applying backpressure when the
        transform stage (or ``transform_queue_depth``) is the bottleneck.
        Must be greater than zero.  Defaults to ``DEFAULT_PREFETCH_BATCHES``
        (4).  In 2-phase mode (``block_size`` set) this also sizes each split's
        background block-prefetch depth.
    columns:
        Column names to read, or a dictionary mapping output names to SQL
        expressions over the table, such as ``{"total": "price * quantity"}``.
        The reader evaluates these expressions before passing the resulting
        columns to ``transform``. The default reads every column.
    blob_columns:
        Experimental; may change in a future release. Blob columns to fetch as
        bytes. Without it, a blob column reaches ``transform`` as descriptors.
        With it, each named column is a ``large_binary`` column, fetched with one
        call per read batch in the I/O stage, so ``transform`` doesn't have to
        fetch blobs row by row.

        Backticks can quote parts of a nested path, as in `` `photo data`.image ``.
        The output keeps the spelling given in ``blob_columns``, as ``columns``
        does for selected paths. Use the same spelling in ``columns`` to replace
        that projection with bytes.

        A list fetches whole blobs. A dictionary maps each blob column to
        ``None`` for the whole blob, or to the names of two integer columns
        holding the byte offset and length to read for each row:

        ```python
        ds = StreamingDataset(
            clips,
            columns=["label", "clip_offset", "clip_length"],
            blob_columns={"video": ("clip_offset", "clip_length")},
            transform=decode_clips,
        )
        ```

        The offset and length columns must be among the columns read, and can be
        expressions when ``columns`` is a dictionary. The blob column itself does
        not have to be in ``columns``, and ``columns`` can't use the name
        ``_rowid`` for another expression. Null blobs, and rows with a null offset
        or length, are null.

        With windows, each column uses its own span or the anchor row. Each
        distinct row's bytes are fetched once per column per read batch, even
        when windows overlap. At the ends of a run, the first or last row stands in
        for each missing row, as for other columns. Select ``pad.time.<column>`` to
        get the mask of those places. With ``shared_rows=True``, a row that only
        other columns' windows use has a null blob in the transform's input.

        Bytes come from the same table version as the rows. A
        ``permutation_table`` must therefore record its base version, as plans
        built with ``permutation_builder`` do. Rebuild an older or hand-made plan
        that doesn't.

        If a fetch fails, ``on_transform_error`` applies to the rows that can't be
        fetched, as if ``transform`` had raised for them. In every mode but
        ``"raise"`` the rows of a failed fetch are retried one at a time to find
        those rows, and ``repair`` receives null for the missing bytes. An outage
        fails every row it touches, so ``"skip"`` drops them; pass a callable to
        re-raise such errors. With windows, the policy applies to each window
        that needs the failed bytes, and ``repair`` receives a one-window batch.
        To stop when a blob's file was deleted, see ``stop_on_missing_file``. A
        [SnapshotVerificationError][lancedb.exceptions.SnapshotVerificationError]
        is raised in every mode.

        For large blobs, lower ``read_batch_size`` to fetch fewer blobs at a
        time. Lower ``io_queue_depth`` to buffer fewer batches before the
        transform and ``transform_queue_depth`` to buffer fewer results when
        the transform returns blob bytes.
        There is no byte cap. For a blob column with a span of ``L`` positions,
        a read batch fetches at most ``read_batch_size * L`` values for that column
        (fewer if windows overlap). The window transform may materialize one
        value per position. Shared-row transforms can process the distinct
        bytes before that expansion.

        Checkpoints don't record this option; use ``policy_fingerprint`` to bind
        them to it. Not compatible with ``pack_sequences``.
    shuffle_clump_size:
        When set, rows are shuffled in contiguous groups of this size rather
        than individually.  Larger clumps improve I/O locality (important on
        object storage) at the cost of reduced randomness.  ``None`` (the
        default) shuffles rows individually.  Cannot be combined with
        ``block_size`` (2-phase mode has its own locality/randomness knobs,
        below).
    block_size:
        Enables 2-phase shuffled reads: rows are shuffled at the granularity
        of contiguous blocks of exactly this many live rows, and each split
        reads a rolling window of nearby blocks instead of taking individual
        rows by row-id.  This trades some randomness
        for I/O that is mostly contiguous range scans (or, when ``filter``
        is set, sparse takes of just the live rows) rather than one row-id
        take per row, which is far cheaper on object storage.  ``None`` (the
        default) uses 1-phase shuffling, which permutes every row
        individually up front.  512 is a good starting point: 128-2,048
        matched 1-phase validation loss in GPT-2 pretraining, and S3
        throughput was flat from 128 to 65,536.  Throughput comes from
        reading many splits in parallel, so use DataLoader workers (and
        ``num_splits`` of at least the worker count); with no workers,
        2-phase can be slower than 1-phase.  Each split serves the same
        number of (live) rows, so a split may start or end partway through
        a block; as in 1-phase, fewer than ``num_splits`` rows are dropped
        per epoch.
    window_blocks:
        Sets the default shuffle distance in units of blocks in 2-phase mode.
        Larger windows shuffle across more rows at the cost of more memory.
        Each split may also hold blocks fetched ahead of its current window.
        Must be at least 1.  Requires ``block_size``.  Defaults to
        ``DEFAULT_WINDOW_BLOCKS`` (8).
    max_shuffle_distance:
        Bounds how far, in rows, 2-phase shuffling may displace a row from
        its position in unshuffled (block, then row) order.  Requires
        ``block_size``.  Smaller values shuffle less but let a block's RAM
        be reclaimed and refilled with the next block sooner; larger values
        shuffle more but hold blocks in RAM longer.  Defaults to
        ``window_blocks * block_size``. Pass this explicitly to set the
        shuffle distance in rows.
    reshuffle_blocks_per_epoch:
        Whether ``epoch`` feeds into which blocks are assigned to which
        split, in addition to the row-level shuffle within each split's
        blocks (which always varies by epoch).  Requires ``block_size``.
        ``True`` (the default) reassigns blocks every epoch, matching
        1-phase's per-epoch row reassignment.  ``False`` keeps each
        split's blocks fixed across epochs -- only the row order within
        them changes -- which keeps a block's on-disk location, and thus
        its read locality, stable across an entire training run.
    reshuffle_splits_per_epoch:
        Whether ``epoch`` feeds into which rows are assigned to which split
        in 1-phase mode, in addition to the row order within each split
        (which always varies by epoch).  ``True`` (the default) reassigns
        rows every epoch.  ``False`` assigns rows from ``shuffle_seed``
        alone, so datasets that differ only in ``epoch`` have the same rows
        in each split, in a different order.  The surplus rows dropped when
        the row count is not divisible by ``num_splits`` are then the same
        in every epoch.  With ``shuffle_clump_size``, some clumps are broken
        up unless both the row count and the rows per split are multiples of
        the clump size.  Has no effect when ``shuffle`` is ``False``.  Cannot
        be combined with ``block_size`` (use ``reshuffle_blocks_per_epoch``),
        ``split_strategy``, or ``permutation_table``.
    filter:
        Optional SQL filter expression (e.g. ``"label = 'dog'"``).  Only rows
        that satisfy the predicate are included in the permutation.  The filter
        is applied during permutation construction so split sizes reflect the
        filtered row count.
    use_scalar_index:
        Whether ``filter`` may be evaluated with scalar indexes.  ``None``
        (the default) uses a scalar index on a filtered column when one is
        available.  ``False`` evaluates the filter by scanning the column data
        instead, which can be faster for filters that select a large share of
        the table.  The selected rows are the same either way.  LanceDB
        Enterprise tables do not support ``False`` yet and raise an error.
    transform:
        Optional callable applied to each ``pyarrow.RecordBatch`` before rows
        are yielded.  Receives one batch at a time and must return an iterable
        whose length equals the number of rows in the batch.  When ``None``
        (the default) rows are returned as plain Python dicts.  With
        ``pass_sample_info=True`` it is called as ``transform(batch, samples)``.
    pass_sample_info:
        Whether to pass each sample's random seed and position to
        ``transform``, as a second argument of type
        [SampleInfo][lancedb.streaming.SampleInfo].  Seed random augmentations
        from it so that a run resumed from a checkpoint augments the remaining
        samples exactly as the interrupted run would have.  Requires
        ``transform``, and cannot be combined with ``shared_rows``, where one row
        can belong to several samples.  ``False`` (the default) passes only the
        batch.

        A seed depends only on ``shuffle_seed``, ``epoch`` and the sample's
        position, so it is the same for any ``world_size`` or number of
        DataLoader workers as long as ``num_splits`` is the same.  Rows dropped
        by ``on_transform_error`` do not shift the positions of later rows.

        ``shuffle_seed`` and ``epoch`` set the seeds even when they do not set
        the order, as with ``shuffle=False`` or ``split_strategy``; pass a new
        ``epoch`` each epoch to get new augmentations.  With
        ``permutation_table``, which accepts neither, both count as 0, so every
        epoch that reuses a plan gets the same seeds.  In that case, call
        [sample_seed][lancedb.streaming.sample_seed] in the transform with your
        own seed and epoch and the given positions.

        ```python
        def add_noise(batch, samples):
            rows = []
            for vector, seed in zip(batch["vector"].to_pylist(), samples.seeds):
                rng = torch.Generator().manual_seed(seed)
                vector = torch.tensor(vector)
                rows.append(vector + torch.randn(vector.shape, generator=rng))
            return rows

        ds = StreamingDataset(
            table, shuffle_seed=42, transform=add_noise, pass_sample_info=True
        )
        ```

        Transforms run in several threads, which share PyTorch's global random
        state.  Use a generator per sample, as above.  For a library that only
        reads the global state, call ``torch.manual_seed(seed)`` before each
        sample, with ``transform_parallelism=1`` and at least one DataLoader
        worker so that nothing else draws from that state.
    shared_rows:
        For a plan made of windows of rows, whether ``transform`` runs once per
        distinct row instead of once per window.  Overlapping windows share rows,
        so by default a transform that decodes images decodes a frame again for
        each window it is in.  With ``True``, each fetch of ``read_batch_size``
        windows reads their distinct rows once and passes them to ``transform``
        as an ordinary batch of rows.  It must return one dict per row.  The
        dataset then builds each window from those dicts.  It stacks a column if
        its values in the window are all tensors or all NumPy arrays, and collects
        them in a list otherwise, so the samples are the ones that an equivalent
        transform of whole windows returns.  Columns with windows of their own, their
        ``pad.time`` masks and what ``transform`` must return for them work as in
        [Permutation.with_shared_rows][lancedb.permutation.Permutation.with_shared_rows].
        Tensors and
        arrays are copied.  Other Python objects are not, including any tensors and
        arrays in them, so windows that share a row share its objects.  A window
        fails if the transform of any of its rows fails, or if its rows cannot be
        combined, such as arrays of different shapes or dicts with different keys.
        If several of its rows fail, a callable ``on_transform_error`` gets each
        error, and the window is skipped only if it returns ``True`` for all of
        them.  ``repair`` gets the first one.  Checkpoints do not
        depend on this setting.  Rows are only shared within a fetch, so it helps
        when windows next to each other in the plan overlap.  ``split_random``
        scatters them unless it gets a ``clump_size``, such as
        ``read_batch_size``.  Experimental, and may change.
    transform_parallelism:
        Maximum number of transforms to run concurrently.  Must be greater
        than zero.  When ``None`` (the default), uses ``os.cpu_count()`` or 1
        when the CPU count is unavailable.
    pack_sequences:
        Sequence-packing mode: token lists from consecutive documents are
        joined with ``eos_id`` and sliced into blocks of this many tokens.
        By default each item is a dict of two ``(pack_sequences,)`` LongTensors —
        ``input_ids`` and ``doc_ids`` (per-position document index within
        the block, for block-diagonal masks or position-id resets).
        * Packing happens independently per owned split and preserves per-split
        resume state.
        * When a split cannot fill a real block for a cycle but an owned sibling
        still can, or when only a short tail remains at epoch end, the short buffer
        is padded to ``pack_sequences`` with ``pad_id`` so every local cycle emits
        one block per owned split.
        * ``eos_id``, ``pad_id``, and ``columns`` naming a single integer-list
        column are required (two columns with ``pack_label_column``); incompatible
        with ``transform``.
    pack_label_column:
        Optional name of the projected column containing unshifted per-token
        training labels. Select it alongside the token column, for example
        ``columns=["tokens", "targets"], pack_label_column="targets"``. Its
        integer lists must align one-to-one with the tokens. Packed blocks
        then also include a ``labels`` LongTensor. Supplied labels, including
        ignored prompt positions, are copied unchanged. Separators inserted by
        the loader and padding receive -100 (ignored by standard causal LM loss).
    eos_id:
        Separator token id between packed documents.  Required with
        ``pack_sequences``, ignored otherwise.
    pad_id:
        Padding token id used to complete blocks when a split runs out of
        real tokens mid-cycle or at epoch end.  Required with
        ``pack_sequences``, ignored otherwise. It must be reserved for padding:
        padding positions retain the preceding document's ``doc_id`` (or zero
        in an all-padding block), so callers must mask them separately using
        ``input_ids == pad_id``.
    blocks_per_epoch:
        Total number of packed blocks emitted globally per epoch. Required with
        ``pack_sequences``. An integer must be divisible by ``num_splits``.
        Every logical split emits exactly ``blocks_per_epoch / num_splits``
        blocks: exhausted splits emit padding, while tokens beyond the budget
        are left out of the epoch. This fixed per-split budget keeps packed
        iteration and checkpoints independent of rank topology.
        Pass ``"auto"`` to estimate a corpus-level budget from a bounded sample
        of token lists. The estimate may be inaccurate. With
        ``on_transform_error="fill"`` it assumes that a replaced null list is
        as long as an average one.
    on_transform_error:
        What to do when the transform raises an exception, or when
        ``blob_columns`` can't fetch a row's bytes:

        - ``"raise"`` (the default): the exception propagates and iteration
          aborts.
        - ``"skip"``: the failing rows are dropped and iteration continues.
        - ``"warn"``: like ``"skip"``, but a warning is logged for each
          failing batch.
        - ``"fill"``: replace each failing row with ``fill_value`` or the
          result of ``repair(exc, row_batch)``.  Exactly one of these must be
          provided.  Filled rows retain their original positions, so split
          lengths, elastic determinism, and checkpoint offsets are preserved.
        - a callable ``handler(exc) -> bool``: called with the exception;
          return ``True`` to skip the failing rows or ``False`` to re-raise.
          Useful to skip only expected error types (compatible with
          ``webdataset.handlers`` style handlers).

        When a batch fails, the transform is re-invoked on each single-row
        slice of the batch so that only the rows that actually fail are
        skipped or filled.  Transforms should therefore be deterministic and
        accept batches of any size (including one row).  Skipped and filled
        rows are counted in ``rows_skipped`` and ``rows_filled`` respectively.

        A [BlobSourceChangedError][lancedb.exceptions.BlobSourceChangedError]
        always propagates and aborts iteration, in every mode and without calling
        the callable or ``repair``. It means that a file changed after the table
        was built, so all rows that use the file are out of date. A
        [SnapshotVerificationError][lancedb.exceptions.SnapshotVerificationError]
        does the same, because no later row could be trusted to come from the
        table that the dataset was planned for.

        A changed file needs a check in ``transform`` that raises the error, and it runs
        only on bytes that could be read.  If a file was overwritten by a shorter
        one, a ``blob_columns`` range can end past the end of the file.  The
        fetch then fails with an ordinary error before ``transform`` runs, so
        ``"skip"``, ``"warn"``, ``"fill"`` or a callable that accepts the error
        drops or replaces those rows.  To stop on such failures too, raise your
        own error type for clips that don't decode, and pass a callable that
        returns ``True`` only for that type:

        ```python
        class ClipDecodeError(ValueError):
            pass


        def skip_bad_clips(exc):
            return isinstance(exc, ClipDecodeError)
        ```

        Define the callable at module level, so that DataLoader workers can
        unpickle it.  Every other failure then stops iteration.  A failed read is
        retried once per row, and iteration stops if the retry fails too, even
        when the failure is temporary.

        Skipping weakens the elastic-determinism guarantee at the end of the
        epoch: splits that lose more rows than others run dry earlier, and
        each rank's iterator ends at the last cycle where every split *it
        owns* still has a row.  Because bad rows are not distributed evenly
        across splits, this means one rank's iterator can yield noticeably
        fewer or more steps than another rank's *in the same run* — there is
        no cross-rank coordination that stops every rank at the same global
        step.  This is generally safe for asynchronous or single-rank use,
        but synchronous distributed training (e.g. ranks that call
        ``all_reduce`` every step) can hang or deadlock if one rank's
        iterator is exhausted while others are still stepping; callers doing
        synchronous multi-rank training with ``on_transform_error="skip"`` or
        ``"warn"`` (or a skipping callable) are responsible for their own
        cross-rank stopping mechanism (e.g.
        broadcasting a stop signal on ``StopIteration``).  The final few
        global steps can also differ across topologies (bounded by the skew
        in bad-row counts across splits).  The sequence of samples yielded
        from each split remains deterministic.  Mid-epoch
        checkpoints remain exact provided the transform fails
        deterministically; in multi-rank training each rank must save its
        own ``state_dict`` and the states must be combined with
        ``merge_state_dicts`` before resuming on a different topology.
        When ranks read the same data, use ``"raise"`` or ``"fill"``.
        With ``"skip"``, ``"warn"``, or a callable that skips, those ranks
        can train on different samples even when their saved cursors agree.
        Prefer the ``filter`` parameter when bad rows can be expressed as a
        SQL predicate (e.g. ``"col IS NOT NULL"``) — filtering happens before
        splits are built, so every guarantee is fully preserved.
    fill_value:
        Constant output row used with ``on_transform_error="fill"``.  A copy
        is made for each failed row so mutable placeholders are independent.
        For example, ``fill_value={"vector": [0.0, 0.0]}``.  Pass exactly one
        of ``fill_value`` or ``repair`` in fill mode.
    repair:
        Optional function ``repair(exc, row_batch) -> row`` used with
        ``on_transform_error="fill"``.  ``row_batch`` is a one-row
        ``pyarrow.RecordBatch``.  The returned value replaces that row's
        transformed output.  Replacements should have the same structure as
        successful transform outputs.  The repair must be deterministic for
        reproducible checkpoints and elastic steps.
    stop_on_missing_file:
        Whether a missing file always aborts iteration, as a changed file does.
        ``False`` (the default) applies ``on_transform_error`` to it like any
        other failure, so ``"skip"`` drops the rows of a deleted file.  Use
        ``True`` to keep ``"skip"``, ``"warn"``, ``"fill"`` or a callable that
        accepts most errors, but still stop on a deleted file.  A callable that
        accepts only your own decode error, as shown in ``on_transform_error``,
        doesn't need it.

        Covers ``blob_columns`` and transforms that raise
        [BlobSourceNotFoundError][lancedb.exceptions.BlobSourceNotFoundError], as
        ``fetch_blobs`` and ``fetch_blob_ranges`` do, or ``FileNotFoundError``.
        Reading a handle from ``fetch_blob_files`` can raise a plain
        ``RuntimeError`` instead, which isn't covered.  The store must report the
        file as missing, and S3 does so only if your credentials can list the
        bucket.

        On ``db://`` tables, the server doesn't report which reads failed because
        of a missing file.  ``True`` with ``blob_columns`` therefore raises an
        error.  The fetch methods raise an HTTP error for a missing file, not
        ``BlobSourceNotFoundError``, so a transform must raise
        ``BlobSourceNotFoundError`` or ``FileNotFoundError`` itself.
    transform_queue_depth:
        Number of transform-result batches to buffer per split in the
        post-transform queue before backpressure is applied to the transform
        stage.  When the combined count of in-flight transform futures and
        already-buffered rows for a split reaches
        ``transform_queue_depth * read_batch_size``, no new transforms are
        submitted for that split until there is room for another batch.
        A small explicit value also limits how many transforms run at once.
        If omitted, each DataLoader worker (or the main process without
        workers) uses ``max(4, ceil(transform_parallelism / owned_splits) + 1)``,
        where ``owned_splits`` is the number of splits it reads.  This lets every
        transform thread stay busy, but buffers more on hosts with many cores:
        with 32 transform threads and one split, up to 33 batches, or 2,112
        samples at the default ``read_batch_size``.  Use a smaller positive value
        for large rows or windows, or a larger value if training waits for data
        and memory allows.  This limit counts samples per split.  With a window
        plan, each window is one sample.  Pass ``None`` explicitly to allow
        unlimited transform read-ahead.
    connection_factory:
        Optional picklable function that takes the table name and returns an
        open LanceDB table.  When set, pickling the dataset (as DataLoader
        workers do under the ``spawn`` and ``forkserver`` start methods)
        replaces the table's reopen state with its name, and each worker calls
        the factory with that name to reopen the table.  The factory itself is
        pickled too, so credentials stay out of the pickle only if the factory
        loads them in the worker, for example from the environment, instead of
        capturing them.  ``None`` (the default) pickles the table's own reopen
        state instead.
    strict_snapshot:
        Whether every read has to confirm that it reached the snapshot of the
        table that the dataset was planned for.  Reads always use one version
        of the table, and raise
        [SnapshotVerificationError][lancedb.exceptions.SnapshotVerificationError]
        if the table is found to have been dropped and created again, or to be
        stored at a different location.  With ``False`` (the default), a server
        that does not report which snapshot it read, for example during a rolling
        upgrade, is trusted to have read that version.  With ``True``, that is an
        error too, and so is a table or ``permutation_table`` that does not
        identify its snapshot, such as a table in memory or a permutation built
        by an earlier release, or a plan made from a table opened directly and
        read through a server, or the other way round.  Workers use the same
        setting.  Neither setting notices when a namespace that runs the queries
        points the table name at different storage while the old files are kept.
        After such a change, reopen the table and rebuild the dataset.
    worker_info_override:
        If set, used in place of ``torch.utils.data.get_worker_info()`` to
        determine the DataLoader worker assignment.  Intended for unit tests
        that need to simulate multiple workers without spawning real processes.
        If both this and the real worker info are non-None a warning is logged
        and the override takes precedence.
    policy_fingerprint:
        Optional caller-provided non-empty string recorded in
        ``state_dict()`` and verified by ``load_state_dict()`` and
        ``merge_state_dicts()``.  Use this to bind checkpoints to
        application-level settings that ``StreamingDataset`` cannot derive
        itself, such as transform versions, duration boundaries, tail/padding
        policy, gradient accumulation steps, or strict worker/topology pinning.
    metrics_history_size:
        Maximum number of steady-state :class:`BatchLatencyObservation` records
        retained in the parent process's bounded ring buffer (default ``1024``).
        Set to ``0`` to disable retaining raw history (``metrics_callback``
        still fires if configured).
    metrics_callback:
        Optional callable invoked in the consumer/parent process with each
        :class:`BatchLatencyObservation` as batches are emitted.  Not pickled
        into DataLoader worker processes, so closures and non-picklable sinks
        work with ``StreamingDataLoader(..., num_workers > 0)``.  If the
        callback raises, checkpointing is invalidated for this dataset
        instance; recover by loading the last valid checkpoint into a fresh
        dataset.
    """

    def __init__(
        self,
        table,
        *,
        num_splits: Optional[int] = None,
        permutation_table: Optional[Table] = None,
        shuffle: bool = cast(Any, _UNSET),
        split_strategy: Optional[
            Callable[[PermutationBuilder], PermutationBuilder]
        ] = None,
        shuffle_seed: Optional[int] = cast(Any, _UNSET),
        epoch: int = cast(Any, _UNSET),
        rank: Optional[int] = None,
        world_size: Optional[int] = None,
        split_ranks: Optional[Sequence[int]] = None,
        read_batch_size: int = DEFAULT_READ_BATCH_SIZE,
        io_queue_depth: int = DEFAULT_PREFETCH_BATCHES,
        columns: Optional[list[str] | dict[str, str]] = None,
        blob_columns: Optional[list[str] | dict[str, Optional[tuple[str, str]]]] = None,
        shuffle_clump_size: Optional[int] = None,
        block_size: Optional[int] = None,
        window_blocks: Optional[int] = None,
        max_shuffle_distance: Optional[int] = None,
        reshuffle_blocks_per_epoch: Optional[bool] = None,
        reshuffle_splits_per_epoch: Optional[bool] = None,
        filter: Optional[str] = None,
        use_scalar_index: Optional[bool] = None,
        transform: Optional[Callable] = None,
        pass_sample_info: bool = False,
        shared_rows: bool = False,
        transform_parallelism: Optional[int] = None,
        pack_sequences: Optional[int] = None,
        pack_label_column: Optional[str] = None,
        eos_id: Optional[int] = None,
        pad_id: Optional[int] = None,
        blocks_per_epoch: Optional[Union[int, Literal["auto"]]] = None,
        on_transform_error: Union[str, Callable[[Exception], bool]] = "raise",
        fill_value: Any = _UNSET,
        repair: Optional[Callable[[Exception, pa.RecordBatch], Any]] = None,
        stop_on_missing_file: bool = False,
        transform_queue_depth: Optional[int] = cast(Any, _UNSET),
        connection_factory: Optional[Callable[[str], Any]] = None,
        strict_snapshot: bool = False,
        worker_info_override=None,
        policy_fingerprint: Optional[str] = None,
        metrics_history_size: int = DEFAULT_METRICS_HISTORY_SIZE,
        metrics_callback: Optional[Callable[[BatchLatencyObservation], None]] = None,
        # Deprecated; use io_queue_depth instead.
        prefetch_batches: Optional[int] = None,
    ):
        super().__init__()
        if prefetch_batches is not None:
            logger.warning(
                "prefetch_batches is deprecated and will be removed in a future "
                "version; use io_queue_depth instead"
            )
            io_queue_depth = prefetch_batches

        _check_rank_pair(rank, world_size)
        # Checked again once a process group exists; see _refresh_rank.
        self._passed_rank_pair = (rank, world_size)
        self._rank_omitted = rank is None and world_size is None
        if self._rank_omitted:
            rank, world_size = _infer_rank() or (0, 1)
        else:
            rank = 0 if rank is None else rank
            world_size = 1 if world_size is None else world_size
        if not 0 <= rank < world_size:
            raise ValueError(
                f"rank ({rank}) must be at least 0 and less than "
                f"world_size ({world_size})"
            )

        self._split_ranks = (
            None if split_ranks is None else tuple(map(operator.index, split_ranks))
        )
        if (
            self._rank_omitted
            and self._split_ranks is not None
            and any(self._split_ranks)
            and _default_process_group() is None
        ):
            raise ValueError(
                "split_ranks names more than one rank, but rank and world_size were "
                "omitted and torch.distributed is not initialized. Initialize it "
                "before creating the StreamingDataset, or pass rank and world_size"
            )

        pinned_external_plan: Optional[LanceTable] = None
        plan_version: Optional[int] = None
        plan_branch: Optional[str] = None
        plan_fingerprint: Optional[str] = None
        plan_base_version: Optional[int] = None
        plan_base_branch: Optional[str] = None

        if permutation_table is not None:
            if not isinstance(permutation_table, Table):
                raise TypeError(
                    "permutation_table must be a LanceDB Table, "
                    f"got {type(permutation_table).__name__}"
                )
            if not isinstance(permutation_table, LanceTable):
                raise NotImplementedError(
                    "Enterprise permutation tables are not supported; "
                    "persist the permutation plan to a LanceDB Embedded table "
                    "(local disk or object storage) instead"
                )
            if split_strategy is not None:
                raise ValueError(
                    "permutation_table cannot be combined with split_strategy"
                )
            if block_size is not None:
                raise ValueError("permutation_table cannot be combined with block_size")
            if filter is not None:
                raise ValueError(
                    "permutation_table cannot be combined with filter; apply the "
                    "filter when building the permutation table instead"
                )
            if shuffle_clump_size is not None:
                raise ValueError(
                    "permutation_table cannot be combined with shuffle_clump_size"
                )
            if shuffle is not _UNSET:
                raise ValueError(
                    "permutation_table cannot be combined with shuffle; row order "
                    "is defined by the permutation table"
                )
            if shuffle_seed is not _UNSET:
                raise ValueError(
                    "permutation_table cannot be combined with shuffle_seed; row "
                    "order is defined by the permutation table"
                )
            if epoch is not _UNSET:
                raise ValueError(
                    "permutation_table cannot be combined with epoch; build a "
                    "separate permutation table per epoch instead"
                )
            if reshuffle_splits_per_epoch is not None:
                raise ValueError(
                    "permutation_table cannot be combined with "
                    "reshuffle_splits_per_epoch; splits are defined by the "
                    "permutation table"
                )
            if num_splits is not None and num_splits <= 0:
                raise ValueError("num_splits must be greater than 0")

            # Pin before validating metadata or reading rows so this dataset,
            # its checkpoint identity, and every worker pickle share one
            # immutable plan snapshot.
            if _is_persisted_plan(permutation_table):
                pinned_external_plan = permutation_table._pin_current_snapshot()
                plan_version = pinned_external_plan.version
                plan_branch = pinned_external_plan.current_branch()
            else:
                pinned_external_plan = permutation_table

            (
                num_splits,
                plan_fingerprint,
                plan_base_version,
                plan_base_branch,
            ) = _validate_external_plan(pinned_external_plan, num_splits)
            shuffle = False
            shuffle_seed = 0
            epoch = 0
        else:
            shuffle = True if shuffle is _UNSET else shuffle
            shuffle_seed = 0 if shuffle_seed is _UNSET else shuffle_seed
            epoch = 0 if epoch is _UNSET else epoch
            if num_splits is None:
                if self._split_ranks is not None:
                    raise ValueError(
                        "split_ranks requires num_splits or a permutation_table"
                    )
                num_splits = world_size
        random_seed = shuffle_seed is None
        if random_seed:
            shuffle_seed = random.randrange(2**32)
        # Reject an unsupported topology before reading the table.
        _splits_for_rank(rank, world_size, num_splits, self._split_ranks)
        if io_queue_depth <= 0:
            raise ValueError("io_queue_depth must be greater than 0")
        if block_size is not None and block_size <= 1:
            raise ValueError("block_size must be greater than 1")
        if block_size is None:
            if window_blocks is not None:
                raise ValueError("window_blocks requires block_size to be set")
            if max_shuffle_distance is not None:
                raise ValueError("max_shuffle_distance requires block_size to be set")
            if reshuffle_blocks_per_epoch is not None:
                raise ValueError(
                    "reshuffle_blocks_per_epoch requires block_size to be set"
                )
        else:
            if window_blocks is not None and window_blocks < 1:
                raise ValueError("window_blocks must be at least 1")
            if max_shuffle_distance is not None and max_shuffle_distance <= 0:
                raise ValueError("max_shuffle_distance must be greater than 0")
            if split_strategy is not None:
                raise ValueError("split_strategy cannot be combined with block_size")
            if shuffle_clump_size is not None:
                raise ValueError(
                    "shuffle_clump_size cannot be combined with block_size "
                    "(2-phase mode uses window_blocks/max_shuffle_distance "
                    "instead); remove one of them"
                )
            if reshuffle_splits_per_epoch is not None:
                raise ValueError(
                    "reshuffle_splits_per_epoch cannot be combined with block_size; "
                    "use reshuffle_blocks_per_epoch instead"
                )
        if split_strategy is not None and reshuffle_splits_per_epoch is not None:
            raise ValueError(
                "reshuffle_splits_per_epoch cannot be combined with split_strategy; "
                "the strategy defines the splits"
            )
        if transform_parallelism is not None and transform_parallelism <= 0:
            raise ValueError("transform_parallelism must be greater than 0")
        if pass_sample_info and transform is None:
            raise ValueError("pass_sample_info requires transform")
        if pass_sample_info and shared_rows:
            raise ValueError(
                "pass_sample_info cannot be combined with shared_rows; a shared row "
                "can belong to several samples, so it has no single seed or position"
            )
        if isinstance(columns, dict) and not columns:
            raise ValueError("Must select at least one column")
        normalized_blob_columns = _normalize_blob_columns(blob_columns)
        if normalized_blob_columns and pack_sequences is not None:
            raise ValueError("blob_columns cannot be combined with pack_sequences")
        token_index = 0
        if pack_label_column is not None:
            if pack_sequences is None:
                raise ValueError("pack_label_column requires pack_sequences")
            if (
                not columns
                or len(columns) != 2
                or len(set(columns)) != 2
                or pack_label_column not in columns
            ):
                raise ValueError(
                    "select the token column and pack_label_column in columns"
                )
            token_index = 1 - list(columns).index(pack_label_column)
        if pack_sequences is not None:
            if pack_sequences <= 0:
                raise ValueError("pack_sequences must be greater than 0")
            if eos_id is None:
                raise ValueError("eos_id is required when pack_sequences is set")
            if pad_id is None:
                raise ValueError("pad_id is required when pack_sequences is set")
            if blocks_per_epoch is None:
                raise ValueError(
                    "blocks_per_epoch is required when pack_sequences is set"
                )
            if blocks_per_epoch != "auto":
                if not isinstance(blocks_per_epoch, int) or isinstance(
                    blocks_per_epoch, bool
                ):
                    raise ValueError(
                        "blocks_per_epoch must be a positive integer or 'auto'"
                    )
                if blocks_per_epoch <= 0:
                    raise ValueError("blocks_per_epoch must be greater than 0")
                if blocks_per_epoch % num_splits != 0:
                    raise ValueError(
                        f"blocks_per_epoch ({blocks_per_epoch}) must be divisible by "
                        f"num_splits ({num_splits})"
                    )
            if transform is not None:
                raise ValueError("transform cannot be combined with pack_sequences")
            if columns is None or (pack_label_column is None and len(columns) != 1):
                raise ValueError(
                    "pack_sequences requires columns to name exactly one "
                    "list-typed column of token ids"
                )
            if block_size is not None or (
                pinned_external_plan is not None and plan_base_version is None
            ):
                schema = _resolve_output_schema(table, columns)
                _validate_packing_field(schema.field(token_index))
                if pack_label_column is not None:
                    _validate_packing_field(schema.field(pack_label_column), "label")
        elif blocks_per_epoch is not None:
            raise ValueError("blocks_per_epoch requires pack_sequences")
        if on_transform_error not in ("raise", "skip", "warn", "fill") and not callable(
            on_transform_error
        ):
            raise ValueError(
                "on_transform_error must be 'raise', 'skip', 'warn', 'fill', or a "
                f"callable, got {on_transform_error!r}"
            )
        if on_transform_error == "fill":
            if (fill_value is _UNSET) == (repair is None):
                raise ValueError(
                    "fill mode requires exactly one of fill_value or repair"
                )
        elif fill_value is not _UNSET or repair is not None:
            raise ValueError("fill_value and repair require on_transform_error='fill'")
        if stop_on_missing_file and normalized_blob_columns:
            from .remote.table import RemoteTable

            if isinstance(table, RemoteTable):
                raise NotImplementedError(
                    "stop_on_missing_file does not support blob_columns on a db:// "
                    "table: the server does not report which reads failed because "
                    "of a missing file"
                )
        if transform_queue_depth is _UNSET:
            transform_queue_depth = cast(Any, "auto")
        elif transform_queue_depth is not None and transform_queue_depth <= 0:
            raise ValueError("transform_queue_depth must be greater than 0")
        if policy_fingerprint is not None:
            if not isinstance(policy_fingerprint, str):
                raise TypeError(
                    "policy_fingerprint must be a str or None, "
                    f"got {type(policy_fingerprint).__name__}"
                )
            if not policy_fingerprint:
                raise ValueError("policy_fingerprint must be a non-empty string")
        if (
            isinstance(metrics_history_size, bool)
            or not isinstance(metrics_history_size, int)
            or metrics_history_size < 0
        ):
            raise ValueError(
                "metrics_history_size must be a non-negative integer, "
                f"got {metrics_history_size!r}"
            )
        if metrics_callback is not None and not callable(metrics_callback):
            raise TypeError(
                "metrics_callback must be callable or None, "
                f"got {type(metrics_callback).__name__}"
            )

        self._table = table
        self._num_splits = num_splits
        self._shuffle = shuffle
        self._shuffle_seed = shuffle_seed
        self._uses_random_seed = random_seed and shuffle and split_strategy is None
        self._epoch = epoch
        self._assign_rank(rank, world_size)
        self._read_batch_size = read_batch_size
        self._io_queue_depth = io_queue_depth
        self._columns = columns.copy() if isinstance(columns, dict) else columns
        self._blob_columns = normalized_blob_columns
        # What the I/O stage reads, and the columns it hands to the transform.
        # They differ from `columns` only with blob_columns (set below).
        self._read_columns = self._columns
        self._batch_columns: Optional[list[str]] = None
        self._shuffle_clump_size = shuffle_clump_size
        # Unshuffled splits never depend on the epoch, so the setting is moot.
        self._reshuffle_splits_per_epoch = (
            not shuffle
            or reshuffle_splits_per_epoch is None
            or bool(reshuffle_splits_per_epoch)
        )
        self._block_size = block_size
        self._filter = filter
        self._use_scalar_index = use_scalar_index
        self._strict_snapshot = strict_snapshot
        self._transform = transform
        self._pass_sample_info = pass_sample_info
        self._shared_rows = bool(shared_rows)
        self._transform_parallelism = transform_parallelism
        self._pack_sequences = pack_sequences
        self._pack_label_column = pack_label_column
        self._pack_token_index = token_index
        self._eos_id = eos_id
        self._pad_id = pad_id
        self._blocks_per_epoch = blocks_per_epoch
        self._on_transform_error = on_transform_error
        self._fill_value = None if fill_value is _UNSET else fill_value
        self._repair = repair
        self._stop_on_missing_file = stop_on_missing_file
        self._transform_queue_depth = transform_queue_depth
        self._connection_factory = connection_factory
        self._worker_info_override = worker_info_override
        self._policy_fingerprint = policy_fingerprint
        self._metrics_history_size = metrics_history_size
        self._metrics_callback = metrics_callback
        self._latency_observations: deque[BatchLatencyObservation] = deque(
            maxlen=metrics_history_size
        )
        self._latency_step: int = 0
        self._worker_queue_depths: dict[int, tuple[int, int]] = {}
        self._last_sample_metrics: Optional[
            tuple[int, float, float, float, int, int]
        ] = None
        self._table_id: str = getattr(table, "id", table.name)
        self._checkpoint_columns = _normalize_checkpoint_columns(self._columns)
        self._checkpoint_on_transform_error: str = (
            on_transform_error if isinstance(on_transform_error, str) else "callable"
        )

        # Packing resume state: permutation positions and partial-block buffers.
        self._pack_consumed: list[int] = [0] * num_splits
        self._pack_buffers: dict[int, _PackedBuffer] = {}
        self._pack_blocks_emitted: list[int] = [0] * num_splits

        # Live references to pipeline state, set only while __iter__ is running
        # in the same process.  Used by the observability properties when the
        # DataLoader runs with num_workers=0.
        self._raw_batches_ref: Optional[list[deque]] = None
        self._cooked_ref: Optional[list[deque]] = None
        self._fetch_head_ref: Optional[list[int]] = None
        self._split_sizes_ref: Optional[list[int]] = None

        # Shared-memory counters written by __iter__ (which may run in a
        # DataLoader worker process) and read by the observability properties
        # in the main process.  The spawn-context Array carries a lock shared
        # across threads and worker processes (like _filled_count) so
        # cumulative slots never lose updates or overwrite one another, while
        # per-split consumed slots let each worker report its own splits.
        self._worker_stats = get_context("spawn").Array(
            ctypes.c_int64, _STAT_CONSUMED_BASE + num_splits
        )
        # A locked shared counter keeps fills from separate DataLoader workers
        # from overwriting one another's totals.
        self._filled_count = get_context("spawn").Value(ctypes.c_int64, 0)

        # A standard multi-process DataLoader cannot report which prefetched
        # batches were actually returned to its consumer.  Workers set this
        # shared flag so state_dict() can reject a stale parent checkpoint
        # unless StreamingDataLoader installed the consumer-commit transport.
        self._untracked_worker_iteration: RawArray = RawArray(ctypes.c_int64, 1)

        # Parent-side checkpoint lifecycle.  A failed DataLoader task creates
        # a permanent hole in that iterator's delivery stream, while a
        # multi-worker checkpoint is safe to restore only after all splits
        # reach the same logical step boundary.
        self._checkpoint_invalid_reason: Optional[str] = None
        self._consumer_checkpoint_requires_uniform = False
        self._consumer_iterator_lock = threading.Lock()
        self._consumer_iterator_generation = 0
        self._consumer_iterator_lease: Optional[_ConsumerIteratorLease] = None

        # Number of samples each split has already been consumed.  At global
        # step boundaries all splits have consumed this many samples, so a
        # single scalar captures the topology-independent checkpoint state.
        self._resume_offset: int = 0
        # Exact yielded-sample counts for splits this process has advanced.
        # Missing entries use _resume_offset, which remains the lower-bound
        # checkpoint inherited from an earlier uniform/global state.
        self._resume_samples: dict[int, int] = {}
        # Permutation position each split has consumed through, keyed by
        # global split index.  Equal to _resume_offset for every split unless
        # on_transform_error skipped rows, in which case skipped positions
        # push the watermark of the affected splits further ahead.  Splits
        # this instance has never iterated have no entry.
        self._resume_positions: dict[int, int] = {}

        base_only = False
        if pinned_external_plan is not None:
            self._perm_table = pinned_external_plan
            self._uses_split_strategy = False
            self._uses_external_plan = True
            self._plan_mode = "external"
            self._table_version: int = (
                plan_base_version if plan_base_version is not None else table.version
            )
            self._table_branch: Optional[str] = (
                plan_base_branch
                if plan_base_version is not None
                else table.current_branch()
            )
            base_only = plan_base_version is not None
            provenance_table = _checkout_private_snapshot(
                table, self._table_version, self._table_branch, strict=base_only
            )
            self._perm_fingerprint_cache: Optional[str] = plan_fingerprint
            self._plan_version: Optional[int] = plan_version
            self._plan_branch: Optional[str] = plan_branch
            self._plan_base_version: Optional[int] = plan_base_version
            self._plan_base_branch: Optional[str] = plan_base_branch
        elif block_size is not None:
            # 2-phase shuffled read: the source dataset is never given a
            # row-level permutation.  Instead we only shuffle at the
            # granularity of contiguous row blocks; _perm_table (and its
            # row-by-row index mapping) is not built at all in this mode.
            #
            # block_size counts LIVE rows (rows passing `filter`), not raw
            # rows.
            #
            # Pin the exact version/branch the block plan below is computed
            # against, so a write to the table between construction and a
            # later iteration (or between epochs) cannot shift which rows a
            # block refers to.  Read paths in _read_block always reopen a
            # private handle checked out to this pin (see
            # _open_pinned_table) rather than reading the table's live,
            # possibly-since-mutated state.  Branch pinning isn't
            # implemented yet -- the reopened handle always lands on the
            # default branch (see _table_from_pickle_state) -- so a table
            # checked out to a non-default branch is rejected below rather
            # than silently pinning the wrong branch.
            self._pinned_branch = table.current_branch()
            if self._pinned_branch is not None:
                raise ValueError(
                    "block_size does not yet support a table checked out to "
                    f"a non-default branch ({self._pinned_branch!r}); check "
                    "out the default branch before constructing StreamingDataset"
                )
            # An RTE write spec means some acknowledged writes only exist in
            # the MemWAL, not yet flushed into the base table that the native
            # scanner/take paths below read; a version pin can't see them, so
            # block reads here could omit them. The row-level permutation
            # path explicitly reads a published base snapshot.
            if table.get_rte_spec() is not None:
                raise ValueError(
                    "block_size does not yet support a table with an RTE "
                    "write spec set; unflushed MemWAL rows are not visible "
                    "to a version-pinned read, so block reads could "
                    "silently miss acknowledged writes. Call "
                    "table.checkpoint_rte() and table.disable_rte() "
                    "first, or construct StreamingDataset without block_size"
                )
            _ensure_tables_open(table)
            # A table created again under the same name reuses version numbers, so
            # also record the commit, and have every reader check it.
            self._pinned_version, self._pinned_snapshot = _identify_snapshot(
                table, strict=strict_snapshot
            )
            # Captured once, now, rather than recomputed on every
            # _open_pinned_table() call: for a memory table, the "pickle
            # state" below IS the row data (to_arrow()), not just reopen
            # coordinates, so recomputing it later would silently capture
            # whatever the live table looks like *then* instead of the
            # snapshot this pin is supposed to mean.  Not used for a
            # RemoteTable -- see _open_pinned_table, which deep-copies it
            # directly instead.
            from .remote.table import RemoteTable as _RemoteTable

            self._pinned_table_state: Optional[dict] = (
                _table_to_pickle_state(table, preserve_memory_row_ids=True)
                if self._connection_factory is None
                and not isinstance(table, _RemoteTable)
                else None
            )

            pinned_for_setup = self._open_pinned_table()
            # An ordered take needs explicit output names to hide its internal
            # ordering column. Resolve the default projection once per dataset.
            setup_schema = pinned_for_setup.schema
            self._all_columns = setup_schema.names if columns is None else None
            # Unfiltered blocks of a table without blob columns skip the sync query
            # builder's per-call preparation (see _read_block). Blob columns need
            # that preparation, so those tables keep the builder.
            self._native_block_read = filter is None and not schema_has_blob_field(
                setup_schema
            )
            self._live_offsets: Optional[np.ndarray] = None
            if filter is None:
                num_rows = pinned_for_setup.count_rows()
            else:
                self._live_offsets = self._scan_live_offsets(pinned_for_setup)
                num_rows = int(self._live_offsets.size)

            # Every block holds exactly block_size live rows except a
            # trailing runt, so no per-block range or count list is kept:
            # anything sized by the block count also inflates the pickle
            # shipped to each DataLoader worker (see __getstate__).
            self._num_rows = num_rows
            self._num_blocks = -(-num_rows // block_size)
            full_blocks = num_rows // block_size
            if full_blocks < num_splits:
                raise ValueError(
                    f"block_size={block_size} yields only {full_blocks} "
                    f"block(s) from {num_rows} row(s), fewer than num_splits "
                    f"({num_splits}); use a smaller block_size or fewer splits"
                )
            # Whether the epoch feeds into the block shuffle (so which
            # blocks a split owns changes every epoch, same as 1-phase's
            # row assignment) or only into the row-level shuffle within
            # each split's fixed blocks (so blocks stay pinned to the same
            # split/location across epochs, and only their row order
            # varies).  Defaults to True: matches the pre-existing
            # behavior of using epoch for both.
            self._reshuffle_blocks_per_epoch = (
                reshuffle_blocks_per_epoch
                if reshuffle_blocks_per_epoch is not None
                else True
            )
            self._block_perm = self._shuffled_block_order()
            self._perm_table = None
            # Block mode has no PermutationBuilder output to fingerprint.
            # These fields still drive common checkpoint code.
            self._uses_split_strategy = False
            self._uses_external_plan = False
            self._plan_mode = "two_phase"
            self._table_version = self._pinned_version
            self._table_branch = self._pinned_branch
            provenance_table = pinned_for_setup
            self._perm_fingerprint_cache: Optional[str] = None
            self._plan_version = None
            self._plan_branch = None
            self._plan_base_version = None
            self._plan_base_branch = None

            # window_blocks is the primary residency knob: by default,
            # max_shuffle_distance (the displacement bound that actually
            # drives which blocks stay resident -- see
            # _TwoPhaseSplitReader) is derived from it. A split can also hold
            # blocks prefetched ahead of the window (io_queue_depth). Passing
            # max_shuffle_distance explicitly overrides that derivation.
            self._window_blocks = (
                window_blocks if window_blocks is not None else DEFAULT_WINDOW_BLOCKS
            )
            self._max_shuffle_distance = (
                max_shuffle_distance
                if max_shuffle_distance is not None
                else self._window_blocks * block_size
            )
        else:  # 1-phase shuffled read
            pre_plan_version = table.version
            pre_plan_branch = table.current_branch()
            # Build the permutation table once, deterministically.
            self._perm_table = self._build_plan(table, split_strategy)
            if split_strategy is not None:
                if _is_persisted_plan(self._perm_table):
                    # Pin before validating or fingerprinting so live reads,
                    # checkpoints, and reopened workers stay on one snapshot.
                    self._perm_table = self._perm_table._pin_current_snapshot()
                    plan_version = self._perm_table.version
                    plan_branch = self._perm_table.current_branch()
                # _rank_splits assumes split ids are exactly 0..num_splits-1.
                split_value_counts = (
                    self._perm_table.to_arrow().column("split_id").value_counts()
                )
                counts_by_split = dict(
                    zip(
                        split_value_counts.field("values").to_pylist(),
                        split_value_counts.field("counts").to_pylist(),
                    )
                )
                expected_splits = set(range(num_splits))
                if set(counts_by_split) != expected_splits:
                    raise ValueError(
                        f"split_strategy produced split ids {sorted(counts_by_split)}, "
                        f"but num_splits={num_splits} requires exactly "
                        f"{{0, ..., {num_splits - 1}}}. Pass num_splits matching the "
                        "strategy's own split count (e.g. `fixed=num_splits` on "
                        "bootstrap_sample/split_random/etc.)."
                    )
                # Round-robin iteration assumes every split has the same row count.
                if len(set(counts_by_split.values())) > 1:
                    raise ValueError(
                        f"split_strategy produced unequal split sizes "
                        f"{counts_by_split} (split id -> row count). Every split must "
                        "have the same row count. Use `fixed=num_splits` rather than "
                        "`ratios`/`counts`/weighted `split_hash`, which can produce "
                        "unequal sizes, or split unevenly-sized groups into separate "
                        "StreamingDatasets instead."
                    )
            # Only split_strategy needs a fingerprint: the built-in strategies
            # are pinned by shuffle_seed/num_splits, while row ids can change
            # across compaction.
            self._uses_split_strategy = split_strategy is not None
            self._uses_external_plan = False
            self._plan_mode = (
                "split_strategy" if split_strategy is not None else "default"
            )
            # Derive the snapshot version and branch from the built permutation
            # plan's pinned metadata so a concurrent write during construction
            # cannot mislabel a v1 plan as v2.
            pinned_plan_version, pinned_plan_branch = _extract_plan_base_pin(
                self._perm_table
            )
            base_only = pinned_plan_version is not None
            if pinned_plan_version is not None:
                self._table_version = pinned_plan_version
                self._table_branch = pinned_plan_branch
            else:
                self._table_version = pre_plan_version
                self._table_branch = pre_plan_branch
            provenance_table = _checkout_private_snapshot(
                table, self._table_version, self._table_branch, strict=base_only
            )
            self._perm_fingerprint_cache: Optional[str] = None
            self._plan_version = plan_version
            self._plan_branch = plan_branch
            self._plan_base_version = None
            self._plan_base_branch = None

        if (
            pack_sequences is not None
            and self._perm_table is not None
            and _is_window_plan(self._perm_table.schema)
        ):
            raise ValueError(
                "pack_sequences cannot be combined with a permutation of windows; "
                "a window is already one fixed sample"
            )
        if self._blob_columns:
            if self._perm_table is not None and not base_only:
                # Rows and blobs would be read from the live table, so a write
                # between the two reads could pair a row with newer bytes.
                raise ValueError(
                    "blob_columns requires a permutation plan that records its "
                    "base_version, and this plan has none. Rebuild the plan with "
                    "permutation_builder(table)."
                )
            self._plan_blob_columns(provenance_table.schema)
            self._check_blob_range_types(provenance_table, base_only)
        if self._shared_rows and (
            self._perm_table is None or not _is_window_plan(self._perm_table.schema)
        ):
            raise ValueError("shared_rows requires a permutation of windows")

        # Keep the original connection identity and use the selected snapshot
        # for generation and projected schema.
        # Block reads can reconstruct a memory table from Arrow, which gives
        # that copy a new generation. Use the original handle for that mode.
        generation_table = provenance_table
        if (
            not base_only
            and isinstance(table, LanceTable)
            and table._conn.uri.startswith("memory://")
        ):
            generation_table = table
        self._table_uri_fingerprint, self._table_generation = _compute_table_identity(
            table, self._table_version, generation_table=generation_table
        )
        self._output_schema_fingerprint: Optional[str] = None
        try:
            output_schema = self._projected_schema(provenance_table, base_only)
            fingerprint = _schema_fingerprint(output_schema)
        except Exception:
            if pack_sequences is not None and (
                base_only or pack_label_column is not None
            ):
                raise
            # Defer invalid-column errors to iteration or checkpointing.
        else:
            if pack_sequences is not None and (
                base_only or pack_label_column is not None
            ):
                _validate_packing_field(output_schema.field(token_index))
                if pack_label_column is not None:
                    _validate_packing_field(
                        output_schema.field(pack_label_column), "label"
                    )
            self._output_schema_fingerprint = fingerprint

        self._estimates_blocks = blocks_per_epoch == "auto"
        if self._estimates_blocks:
            self._blocks_per_epoch = self._estimate_blocks_per_epoch()

    def _assign_rank(self, rank: int, world_size: int) -> None:
        """Give this rank its global split indices."""
        if self._uses_random_seed and world_size > 1:
            message = (
                "shuffle_seed=None draws a different random seed on every rank, so "
                "ranks can read the same rows and skip others. Pass the same integer "
                "shuffle_seed on every rank"
            )
            if self._rank_omitted:
                raise ValueError(message)
            warnings.warn(message, stacklevel=3)
        rank_splits = _splits_for_rank(
            rank, world_size, self._num_splits, self._split_ranks
        )
        self._rank = rank
        self._world_size = world_size
        self._rank_splits = rank_splits

    def _refresh_rank(self) -> None:
        """Follow the default process group when the caller omitted the rank.

        The group may be initialized after construction, so a lone rank or world
        size is checked again too. Without a group, as in a spawned DataLoader
        worker, keep the assignment made in the parent.
        """
        _check_rank_pair(*self._passed_rank_pair)
        inferred = _infer_rank() if self._rank_omitted else None
        if inferred is None or inferred == (self._rank, self._world_size):
            return
        try:
            self._assign_rank(*inferred)
        except ValueError as error:
            raise ValueError(
                f"{error}. torch.distributed was initialized after this "
                "StreamingDataset was created"
            ) from error

    def _plan_blob_columns(self, schema: pa.Schema) -> None:
        columns = self._columns
        if (
            columns is None
            and self._perm_table is not None
            and "window_anchor" in self._perm_table.schema.names
        ):
            config = json.loads(_plan_entries(self._perm_table.schema)[1])
            if config["at_ends"] == "pad":
                masks = [f"pad.time.{name}" for name in config["offsets"]]
                columns = [*schema.names, *masks]
        _check_blob_columns(schema, self._blob_columns)
        self._read_columns, self._batch_columns = _plan_blob_read(
            schema, columns, self._blob_columns
        )

    def _check_blob_range_types(self, table, base_only: bool) -> None:
        range_columns = {
            name: self._read_columns[name]
            if isinstance(self._read_columns, dict)
            else name
            for byte_range in self._blob_columns.values()
            for name in byte_range or ()
        }
        if not range_columns:
            return
        schema = _resolve_output_schema(
            table,
            range_columns if isinstance(self._read_columns, dict) else [*range_columns],
            base_only=base_only,
        )
        for name in range_columns:
            if not pa.types.is_integer(schema.field(name).type):
                raise ValueError(
                    "blob_columns requires integer offset and length columns; "
                    f"{name!r} has type {schema.field(name).type}"
                )

    def _always_stops(self, exc: Exception) -> bool:
        """Whether ``exc`` aborts iteration whatever ``on_transform_error`` says."""
        # A changed file or a recreated table is no fault of the row that met it.
        if isinstance(exc, (BlobSourceChangedError, SnapshotVerificationError)):
            return True
        return self._stop_on_missing_file and isinstance(
            exc, (BlobSourceNotFoundError, FileNotFoundError)
        )

    def _fetch_blob_values(
        self, table, batch, name, byte_range, errors: dict[int, Exception]
    ) -> pa.Array:
        try:
            return _fetch_blob_column(table, batch, name, byte_range)
        except Exception as exc:
            if self._on_transform_error == "raise" or self._always_stops(exc):
                raise
        # One bad row rejects the whole call, so find it row by row.
        values = []
        for j in range(batch.num_rows):
            # A row that failed in another column can still have a fatal error here.
            try:
                value = _fetch_blob_column(table, batch.slice(j, 1), name, byte_range)
            except Exception as exc:
                if self._always_stops(exc):
                    raise
                errors.setdefault(j, exc)
                value = pa.nulls(1, pa.large_binary())
            values.append(value)
        return pa.concat_arrays(values)

    def _attach_blobs(
        self, table, batch: pa.RecordBatch
    ) -> tuple[pa.RecordBatch, dict[int, list[Exception]]]:
        """Add the bytes of ``blob_columns`` to a batch read with row ids.

        Returns the batch and the error of each row whose bytes can't be fetched.
        Those rows hold null, and the transform stage applies
        ``on_transform_error`` to them. Errors that always stop iteration are
        raised instead.
        """
        errors: dict[int, Exception] = {}
        fetched = {
            name: self._fetch_blob_values(table, batch, name, byte_range, errors)
            for name, byte_range in self._blob_columns.items()
        }
        return self._blob_batch(batch, fetched), {j: [exc] for j, exc in errors.items()}

    def _blob_batch(self, batch, fetched, *, masks=()) -> pa.RecordBatch:
        arrays = []
        fields = []
        for name in cast(list[str], self._batch_columns):
            if name in masks:
                continue
            if name in fetched:
                arrays.append(fetched[name])
                fields.append(pa.field(name, pa.large_binary()))
            else:
                index = batch.schema.get_field_index(name)
                arrays.append(batch.column(index))
                fields.append(batch.schema.field(index))
        schema = pa.schema(fields, metadata=batch.schema.metadata)
        return pa.RecordBatch.from_arrays(arrays, schema=schema)

    def _read_window_blobs(self, perm, indices, table):
        selection = perm.selection.copy()
        names = cast(list[str], self._batch_columns)
        fixed = "window_start" in perm.permutation_table.schema.names
        if not fixed and "_rowid" not in names:
            del selection["_rowid"]

        async def read():
            return await perm.reader.take_window_rows(
                indices, selection=selection, _positions=list(self._blob_columns)
            )

        rows, positions = LOOP.run(read())
        windows = WindowBatch._from_arrow(rows, positions, fixed)
        fetched = {}
        errors: dict[int, list[Exception]] = {}
        for name, byte_range in self._blob_columns.items():
            at = windows.indices["_rowid"] if fixed else windows.indices[name]
            windows.indices[name] = at
            # Some of the distinct rows only supply other columns.
            used = np.unique(at)
            column_errors: dict[int, Exception] = {}
            if len(used) == rows.num_rows:
                values = self._fetch_blob_values(
                    table, rows, name, byte_range, column_errors
                )
            else:
                values = self._fetch_blob_values(
                    table, rows.take(used), name, byte_range, column_errors
                )
                ranks = np.zeros(rows.num_rows, dtype=np.int64)
                ranks[used] = np.arange(len(used))
                unused = np.ones(rows.num_rows, dtype=bool)
                unused[used] = False
                values = values.take(pa.array(ranks, mask=unused))
            fetched[name] = values
            if column_errors:
                failed = {used[j]: exc for j, exc in column_errors.items()}
                for j, wanted in enumerate(at.reshape(len(windows), -1)):
                    for row in dict.fromkeys(wanted):
                        if row in failed:
                            errors.setdefault(j, []).append(failed[row])

        masks = windows.masks
        return WindowBatch(
            self._blob_batch(rows, fetched, masks=masks),
            {name: windows.indices[name] for name in names if name not in masks},
            masks,
            tuple(names),
        ), errors

    def _build_plan(self, table, split_strategy=None):
        """Build the 1-phase permutation table over ``table``'s current version."""
        builder = permutation_builder(table).strict_snapshot(self._strict_snapshot)
        if self._filter is not None:
            builder = builder.filter(self._filter)
        if self._use_scalar_index is not None:
            builder = builder.use_scalar_index(self._use_scalar_index)
        if split_strategy is not None:
            # Escape hatch: lets any PermutationBuilder split strategy drive
            # this dataset without a bespoke parameter for each strategy.
            return split_strategy(builder).execute()
        if not self._shuffle:
            return builder.split_sequential(fixed=self._num_splits).execute()
        perm_seed = self._shuffle_seed + self._epoch * _EPOCH_PRIME
        if self._reshuffle_splits_per_epoch:
            return builder.split_random(
                fixed=self._num_splits,
                seed=perm_seed,
                clump_size=self._shuffle_clump_size,
            ).execute()
        return (
            builder.split_random(
                fixed=self._num_splits,
                seed=self._shuffle_seed,
                clump_size=self._shuffle_clump_size,
            )
            # Offset so epoch 0 does not repeat the split's permutation.
            .shuffle(seed=perm_seed + _SIGMA_PRIME, clump_size=self._shuffle_clump_size)
            .execute()
        )

    def _require_planned_snapshot(self, table, version: Optional[int]) -> None:
        """Have reads of ``table``, checked out to ``version``, fail if they reach
        another commit than the current plan was built from."""
        snapshot = _extract_plan_base_snapshot(self._perm_table)
        if version is not None and snapshot is not None:
            _require_snapshot(table, version, snapshot, strict=self._strict_snapshot)

    def _start_epoch(self, epoch: int) -> None:
        """Read from the start of ``epoch``, as a new dataset over the same rows would.

        Does nothing if this is already the current epoch, which keeps the
        position of a loaded checkpoint.
        """
        if epoch == self._epoch:
            return
        if self._consumer_iterator_active or self._raw_batches_ref is not None:
            raise RuntimeError(
                "cannot change the epoch while an iterator is running. Exhaust or "
                "close the iterator first"
            )
        attributes = (*_PLAN_ATTRIBUTES, "_constructed_plan", "_epoch", "_block_perm")
        previous = {k: getattr(self, k) for k in attributes if hasattr(self, k)}
        # Only the epoch of a resumed checkpoint reads the version it was saved on.
        self.__dict__.update(self._constructed_plan or {})
        self._constructed_plan = None
        self._epoch = epoch
        try:
            if self._block_size is not None:
                self._block_perm = self._shuffled_block_order()
            elif self._plan_mode == "default" and self._shuffle:
                base_version, _ = _extract_plan_base_pin(self._perm_table)
                snapshot = _checkout_private_snapshot(
                    self._table,
                    self._table_version,
                    self._table_branch,
                    strict=base_version is not None,
                )
                # Otherwise the new plan could describe another table's rows.
                self._require_planned_snapshot(snapshot, base_version)
                self._perm_table = self._build_plan(snapshot)
            if self._estimates_blocks:
                self._blocks_per_epoch = self._estimate_blocks_per_epoch()
        except BaseException:
            self.__dict__.update(previous)
            raise
        self._consumer_checkpoint_requires_uniform = False
        self._resume_offset = 0
        self._resume_samples = {}
        self._resume_positions = {}
        self._pack_consumed = [0] * self._num_splits
        self._pack_blocks_emitted = [0] * self._num_splits
        self._pack_buffers = {}

    def _worker_assignment(self) -> tuple[dict, Optional[tuple[str, pa.Table]]]:
        """What a persistent worker needs to read this dataset's next rows."""
        state = {k: getattr(self, k) for k in _WORKER_ASSIGNMENT_ATTRIBUTES}
        # Other plans never change: workers keep the one they started with.
        plan = None
        if self._plan_mode == "default":
            plan = (self._perm_table.name, self._perm_table.to_arrow())
        return state, plan

    def _apply_worker_assignment(
        self, assignment: tuple[dict, Optional[tuple[str, pa.Table]]]
    ) -> None:
        state, plan = assignment
        self.__dict__.update(state)
        if plan is not None:
            self._perm_table = self._open_inline_plan(*plan)
        if self._block_size is not None:
            self._block_perm = self._shuffled_block_order()

    # Whether ``_table`` was rebuilt in this process from the rows of an in-memory
    # table, so that it lacks the version recorded in a plan.
    _base_rebuilt = False

    def _open_inline_plan(self, name: str, data: pa.Table) -> LanceTable:
        """Open a plan that the parent process sent as Arrow data."""
        from . import connect as _connect

        if self._base_rebuilt:
            data = _rebase_plan(data, self._table)
        return _connect("memory://").create_table(name, data)

    def _open_pinned_table(self):
        """Open a private table handle checked out to this dataset's pin.

        A fresh handle so checking it out to the pinned version never
        mutates ``self._table``, which the caller may still be using
        elsewhere.  Goes through ``Table.checkout``/``take_offsets``/
        ``search`` -- the same backend-agnostic interface ``RemoteTable``
        implements -- instead of pylance's ``to_lance()``, which only
        works against a local table.

        Three cases, each independent of ``self._table`` by construction:

        - ``connection_factory`` set: call it fresh every time (the
          documented way to get an unrelated handle; e.g. a worker
          reconnect).
        - A ``RemoteTable``: ``_table_to_pickle_state``/
          ``_table_from_pickle_state`` (used below for the other two cases)
          special-case "remote" by returning ``self._table`` itself --
          correct for their original purpose (cross-process pickling, where
          the unpickled copy necessarily lives in a different process), but
          wrong here, since this runs in the *same* process: calling
          ``checkout()`` on that result would pin (and, since LanceDB Cloud
          rejects writes through a version-pinned handle, effectively make
          read-only) the caller's own table object.  ``deepcopy`` instead
          round-trips through ``RemoteTable.__getstate__``/``__setstate__``,
          which carries only reopen coordinates (connection state, branch,
          checkout version) and clears the live connection handle, so the
          copy reconnects independently on first real use.
        - Local or memory: ``self._pinned_table_state`` (captured once at
          construction -- see ``__init__``) is replayed here instead of
          recomputing ``_table_to_pickle_state(self._table)`` fresh each
          call.  For a local (on-disk) table this would barely matter (the
          state is just reopen coordinates, not data), but for a memory
          table the "pickle state" the helper returns *is* the row data
          (``to_arrow()``); recomputing it on every call would silently
          capture whatever the live table looks like at that later moment
          instead of the snapshot construction actually pinned.  A reopened
          memory table is always a fresh version-1 table, so there is
          nothing meaningful to additionally ``checkout()`` -- it already
          is exactly the pinned snapshot by construction.
        """
        if self._connection_factory is not None:
            # The factory may hand back a cached, caller-owned handle, and
            # checkout() pins whatever handle it is called on, so pin a copy.
            # Copy over the live connection rather than through pickle state:
            # the factory exists so workers can hold unpicklable connections
            # (e.g. with a Session), and an in-memory table must keep its
            # version history for the checkout to find the snapshot.
            handle = self._connection_factory(self._table.name)
            if isinstance(handle, LanceTable):
                pinned = handle._private_copy()
            else:
                pinned = deepcopy(handle)
            return self._checkout_pin(pinned)

        if self._pinned_table_state is None:
            # Only a RemoteTable skips capturing _pinned_table_state (see
            # __init__) -- anything else reaching here is a construction
            # bug, not a runtime condition callers can hit.
            return self._checkout_pin(deepcopy(self._table))

        pinned = _table_from_pickle_state(self._pinned_table_state)
        if self._pinned_table_state["kind"] == "memory":
            return pinned
        return self._checkout_pin(pinned)

    def _checkout_pin(self, table):
        """Check ``table`` out to the pinned version, and have its reads fail if
        that version is now from another table."""
        table.checkout(self._pinned_version)
        # Absent from datasets pickled before the commit was recorded.
        snapshot = getattr(self, "_pinned_snapshot", None)
        if snapshot is not None:
            _require_snapshot(
                table, self._pinned_version, snapshot, strict=self._strict_snapshot
            )
        return table

    # The pinned table of a DataLoader worker process.
    _worker_pinned_table: Any = None

    def _pinned_lance_dataset(self, pinned_table):
        """Native pylance handle for ``pinned_table``, if it's an on-disk table.

        Only filtered block reads use it, for pylance's ordered ``take()``;
        unfiltered blocks of an Embedded table read through the table's own
        ordered scan instead (see ``_read_block``).

        ``to_lance()`` raises ``NotImplementedError`` on ``RemoteTable`` and
        ``ImportError`` when the optional pylance package is not installed;
        both fall back to the query builder. It also fails,
        for a different reason, on a reopened ``memory://``
        table: ``_open_pinned_table`` rebuilds it as an isolated store (see
        its docstring), which pylance's raw ``lance.dataset()`` open (what
        ``to_lance()`` uses) cannot resolve; only the table's own connection
        handle can see its data. The same holds for a table whose URI scheme
        is served by a provider registered on its connection's ``Session``.
        These cases are excluded here up front
        rather than only via the ``except``, since the memory failure is a
        ``ValueError`` indistinguishable from a real error. Cached per
        dataset instance (keyed by nothing -- there's only ever one pin per
        instance) so the conversion runs at most once rather than once per
        block read. ``None`` means callers must use the backend-agnostic
        query builder instead.
        """
        if not hasattr(self, "_pinned_lance_ds_cache"):
            conn_uri = getattr(getattr(pinned_table, "_conn", None), "uri", "")
            if conn_uri.startswith("memory://") or _uses_session_store_provider(
                pinned_table
            ):
                self._pinned_lance_ds_cache = None
            else:
                try:
                    self._pinned_lance_ds_cache = pinned_table.to_lance()
                except (NotImplementedError, ImportError):
                    self._pinned_lance_ds_cache = None
                else:
                    # This opened the table again, by version number only.
                    if getattr(self, "_pinned_snapshot", None) is not None:
                        _, snapshot = _identify_snapshot(pinned_table)
                        identity = getattr(
                            self._pinned_lance_ds_cache, "snapshot_identity", None
                        )
                        if snapshot is None or identity != snapshot[0]:
                            self._pinned_lance_ds_cache = None
        return self._pinned_lance_ds_cache

    def _scan_live_offsets(self, pinned_table) -> np.ndarray:
        """Ascending ``_rowoffset`` of every row matching ``filter``.

        Lance evaluates the filter natively and returns only each live row's
        dataset-wide position, without materializing column data. Blocks are
        contiguous chunks of this array, so a block read is a sparse take of
        exactly its live rows. Goes through the table's own query builder
        rather than pylance, so this also works against a remote table.
        """
        query = pinned_table.search().where(self._filter).select(["_rowoffset"])
        if self._use_scalar_index is not None:
            query = query.use_scalar_index(self._use_scalar_index)
        live_offsets = query.to_arrow().column("_rowoffset").to_numpy()
        # Block and row semantics assume ascending order, which scan
        # execution order doesn't guarantee.
        if live_offsets.size and not np.all(live_offsets[:-1] <= live_offsets[1:]):
            live_offsets = np.sort(live_offsets)
        return live_offsets

    def _read_block(
        self,
        pinned_table,
        block: _BlockSlice,
        columns: Optional[list[str] | dict[str, str]],
    ) -> pa.Table:
        """Read one 2-phase block slice's live rows, in natural (ascending) order."""
        block_start = block.block_id * self._block_size
        row_start = block_start + block.start
        row_end = block_start + block.stop
        if self._filter is None:
            if isinstance(pinned_table, LanceTable) and row_start <= _U32_MAX:
                # Embedded table: an ordered offset/limit scan of the pinned
                # version. Lance pushes the range down to a metadata-pruned scan
                # of only this block's rows, in storage order, which is the
                # _rowoffset order the block plan counts in. use_rte(False) reads
                # the base table, which is all a version pin can see (block mode
                # rejects RTE tables up front anyway). Keeping the scan here is
                # intended: a range read returns exactly the same rows but costs
                # more, because it expands the range into row offsets.
                if self._native_block_read:
                    return self._read_block_native(
                        pinned_table, columns, row_start, row_end - row_start
                    )
                query = (
                    pinned_table.search()
                    .offset(row_start)
                    .limit(row_end - row_start)
                    .scan_in_order(True)
                    .use_rte(False)
                )
                if columns is not None:
                    query = query.select(columns)
                return query.to_arrow()
            # Range reads serve the blocks that cannot be scanned in order.
            # Offset/limit pages of a remote table don't guarantee a consistent row
            # order across requests, so independent pages can overlap or skip
            # rows; a range read names exactly this block's rows, and raises if
            # one is missing. Embedded offsets beyond the query builder's u32
            # bound take this path too.
            if self._native_block_read:
                return self._read_block_range(
                    pinned_table, columns, row_start, row_end - row_start
                )
            # Remote tables with blob columns still use offset takes: blob columns
            # need the sync query builder's preparation, which the internal range
            # read skips.
            offsets = np.arange(row_start, row_end, dtype=np.int64)
        else:
            offsets = self._live_offsets[row_start:row_end]
            # pylance's take() returns a path such as "meta.a" as a struct column
            # instead of a column with that name, and doesn't find a quoted name
            # such as "`user name`", so the query builder reads those.
            has_path = isinstance(columns, (list, tuple)) and any(
                "." in name or "`" in name for name in columns
            )
            lance_ds = None if has_path else self._pinned_lance_dataset(pinned_table)
            if lance_ds is not None:
                # Local table: pylance's native take() preserves the requested
                # offset order already, so no sort-and-rebuild pass is needed.
                return lance_ds.take(offsets.tolist(), columns=columns)

        return (
            pinned_table.take_offsets(offsets.tolist(), preserve_order=True)
            .select(self._all_columns if columns is None else columns)
            .to_arrow()
        )

    @staticmethod
    def _read_block_native(
        pinned_table: LanceTable,
        columns: Optional[list[str] | dict[str, str]],
        offset: int,
        limit: int,
    ) -> pa.Table:
        """Read one unfiltered block of a blob-free Embedded table.

        Runs the same ordered offset/limit scan as ``search().to_arrow()`` but
        builds the native query directly. The sync builder spends roughly
        0.1-0.15 ms per call on preparation a block read doesn't need (reading
        the schema to look for blob columns, validating and translating its own
        query object, finalising blob output), which is 10-15% of a 512-row
        block. The table was checked for blob columns once at construction, so
        that work can be skipped. Each block starts from a fresh native query
        rather than reusing one, because query objects are mutable and block
        reads run concurrently on the prefetch threads.
        """
        query = pinned_table._table.query()
        if columns is not None:
            query = query.select(columns)
        query = query.scan_in_order(True).use_rte(False).offset(offset).limit(limit)
        # No blob columns, so there is no blob row id to add.
        query._blob_row_id_prepared = True
        return query._execute_eager_sync()

    def _read_block_range(
        self,
        pinned_table,
        columns: Optional[list[str] | dict[str, str]],
        offset: int,
        length: int,
    ) -> pa.Table:
        """Read one unfiltered block of a blob-free table by its row range."""
        if columns is None:
            columns = self._all_columns

        async def read():
            stream = await pinned_table._table._inner._take_ranges(
                [(offset, length)], columns
            )
            reader = AsyncRecordBatchReader(stream)
            return pa.Table.from_batches(await reader.read_all(), reader.schema)

        return LOOP.run(read())

    def _shuffled_block_order(self) -> list[int] | range:
        """The epoch's block permutation, derived only from scalar config."""
        if not self._shuffle:
            return range(self._num_blocks)
        block_order = list(range(self._num_blocks))
        block_seed = self._shuffle_seed
        if self._reshuffle_blocks_per_epoch:
            block_seed += self._epoch * _EPOCH_PRIME
        random.Random(block_seed).shuffle(block_order)
        return block_order

    def _split_blocks(
        self, split_idx: int
    ) -> list[_BlockSlice] | _UnshuffledBlockSlices:
        """Block slices assigned to one split, in the split's read order.

        The epoch's shuffled blocks, laid end to end, form one row stream;
        split k owns rows ``[k * n, (k + 1) * n)`` of it, where
        ``n = num_rows // num_splits``. Cutting by rows rather than whole
        blocks drops fewer than ``num_splits`` rows per epoch, like 1-phase,
        so a split's first and last blocks may be partial.
        """
        rows_per_split = self._num_rows // self._num_splits
        split_start = split_idx * rows_per_split
        split_end = split_start + rows_per_split
        if not self._shuffle:
            return _UnshuffledBlockSlices(
                range(split_start, split_end), self._block_size
            )

        block_perm = np.asarray(self._block_perm, dtype=np.int64)
        block_rows = np.full(len(block_perm), self._block_size, dtype=np.int64)
        runt = self._num_rows - (self._num_blocks - 1) * self._block_size
        block_rows[block_perm == self._num_blocks - 1] = runt
        block_ends = np.cumsum(block_rows)

        first = int(np.searchsorted(block_ends, split_start, side="right"))
        last = int(np.searchsorted(block_ends, split_end, side="left"))
        blocks = []
        for pos in range(first, last + 1):
            block_start = int(block_ends[pos] - block_rows[pos])
            blocks.append(
                _BlockSlice(
                    block_id=int(block_perm[pos]),
                    start=max(split_start, block_start) - block_start,
                    stop=min(split_end, int(block_ends[pos])) - block_start,
                )
            )
        return blocks

    def _make_two_phase_reader(
        self,
        split_idx: int,
        pinned_table,
        columns: Optional[list[str] | dict[str, str]],
        skip: int = 0,
    ) -> "_TwoPhaseSplitReader":
        """Build the 2-phase reader for one split's assigned blocks.

        ``skip`` resumes from a saved absolute position within the split's
        own deterministic read order (see ``_TwoPhaseSplitReader``).
        """
        blocks = self._split_blocks(split_idx)
        sigma_seed = (
            self._shuffle_seed
            + self._epoch * _EPOCH_PRIME
            + _SIGMA_PRIME
            + split_idx * _SIGMA_SPLIT_PRIME
        )
        return _TwoPhaseSplitReader(
            block_ids=blocks,
            block_live_counts=(
                [block.stop - block.start for block in blocks]
                if self._shuffle
                else None
            ),
            shuffle=self._shuffle,
            max_shuffle_distance=self._max_shuffle_distance,
            seed=sigma_seed,
            read_block_fn=lambda block: self._read_block(pinned_table, block, columns),
            columns=list(columns) if columns is not None else None,
            skip=skip,
            prefetch_depth=self._io_queue_depth,
        )

    def _estimate_blocks_per_epoch(self) -> int:
        """Estimate a fixed packed-block budget from a bounded token sample."""
        # TODO: Replace this fallback with Lance's dedicated exact token-count
        # estimation API once it is available.
        if self._pack_sequences is None or not self._columns:
            raise RuntimeError(
                "packing must be configured before estimating its budget"
            )

        pack_len = self._pack_sequences
        sample_cap_per_split = max(1, 100_000 // self._num_splits)
        sampled_tokens = 0
        total_sampled = 0
        total_rows = 0
        rng = random.Random(self._shuffle_seed)

        warnings.warn(
            "blocks_per_epoch='auto' uses an approximate token-count sample; "
            "pass an explicit value for exact epoch sizing",
        )

        def _add_sample(column: Union[pa.Array, pa.ChunkedArray]) -> None:
            nonlocal sampled_tokens, total_sampled
            lengths = pc.list_value_length(column)
            if lengths.null_count and self._on_transform_error == "raise":
                raise ValueError("pack_sequences does not support null token lists")
            # Each document contributes one EOS token.
            documents = len(lengths) - lengths.null_count
            sampled_tokens += (pc.sum(lengths).as_py() or 0) + documents
            # A filled row counts as an average one, and a skipped row as empty.
            filling = self._on_transform_error == "fill"
            total_sampled += documents if filling else len(lengths)

        def _sample_size(split_rows: int) -> int:
            # Sample roughly 1% from each logical split, with at least one row
            # per split and a global target cap of 100,000 rows.
            return min(
                split_rows,
                max(1, min((split_rows + 99) // 100, sample_cap_per_split)),
            )

        if self._block_size is not None:
            # Sample whole blocks rather than scattered rows: a row sample
            # spread over a split touches nearly every block, so it would
            # read the entire token column just to estimate it.  Only a
            # split's first and last blocks can be partial, so a uniform
            # sample of the split's own blocks still gives a near-unbiased
            # per-row mean over exactly the rows that split will serve.
            pinned_table = self._open_pinned_table()
            for split in range(self._num_splits):
                split_blocks = self._split_blocks(split)
                split_rows = sum(block.stop - block.start for block in split_blocks)
                num_sample_blocks = min(
                    len(split_blocks),
                    -(-_sample_size(split_rows) // self._block_size),
                )
                for block in rng.sample(split_blocks, num_sample_blocks):
                    table = self._read_block(pinned_table, block, self._columns)
                    _add_sample(table.column(self._pack_token_index))
                total_rows += split_rows
        else:
            for split in range(self._num_splits):
                permutation = Permutation.from_tables(
                    self._table,
                    self._perm_table,
                    split=split,
                    strict_snapshot=self._strict_snapshot,
                )
                permutation = permutation.select_columns(self._columns)
                permutation = permutation.with_transform(Transforms.arrow2arrow)
                split_rows = permutation.num_rows
                if split_rows == 0:
                    raise ValueError(
                        "blocks_per_epoch='auto' cannot estimate an empty dataset"
                    )

                sample_rows = _sample_size(split_rows)
                sample_offsets = sorted(rng.sample(range(split_rows), sample_rows))
                sample_batch_size = max(1, self._read_batch_size)
                for start in range(0, sample_rows, sample_batch_size):
                    batch = permutation.__getitems__(
                        sample_offsets[start : start + sample_batch_size]
                    )
                    _add_sample(batch.column(self._pack_token_index))

                total_rows += split_rows

        # Pool the samples into one global average.
        estimated_tokens = sampled_tokens * total_rows // max(1, total_sampled)
        blocks = estimated_tokens // pack_len
        return max(
            self._num_splits,
            blocks - blocks % self._num_splits,
        )

    def _resolve_my_splits(self) -> list[int]:
        """Return the split indices this instance should read in __iter__."""
        self._refresh_rank()
        torch_worker_info = get_worker_info()
        if self._worker_info_override is not None:
            if torch_worker_info is not None:
                logger.warning(
                    "worker_info_override is set but get_worker_info() also returned a "
                    "non-None value; ignoring the real torch worker info and using the "
                    "override instead.  This may lead to duplicated or incorrect data "
                    "from the dataset."
                )
            worker_info = self._worker_info_override
        else:
            worker_info = torch_worker_info

        if worker_info is None:
            return self._rank_splits

        num_workers: int = worker_info.num_workers
        worker_id: int = worker_info.id
        n_rank_splits = len(self._rank_splits)
        if n_rank_splits % num_workers != 0:
            raise ValueError(
                f"Number of rank splits ({n_rank_splits}) must be divisible by "
                f"num_workers ({num_workers})"
            )
        splits_per_worker = n_rank_splits // num_workers
        start = worker_id * splits_per_worker
        return self._rank_splits[start : start + splits_per_worker]

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return self._iter()

    def _iter(
        self, *, consumer_checkpoint_transport: bool = False
    ) -> Iterator[dict[str, Any]]:
        owner_token = None
        previous_lease = self._consumer_iterator_lease
        if consumer_checkpoint_transport:
            if not self._consumer_iterator_active:
                raise RuntimeError(
                    "StreamingDataLoader worker transport requires an active "
                    "parent iterator reservation"
                )
        else:
            try:
                owner_token = self._acquire_consumer_iterator()
            except BaseException:
                self._release_consumer_iterator_after_failed_acquire(previous_lease)
                raise
        try:
            yield from self._iter_owned(
                consumer_checkpoint_transport=consumer_checkpoint_transport
            )
        finally:
            if owner_token is not None:
                self._release_consumer_iterator(owner_token)

    def _iter_owned(
        self, *, consumer_checkpoint_transport: bool
    ) -> Iterator[dict[str, Any]]:
        if self._raw_batches_ref is not None:
            raise RuntimeError(
                "StreamingDataset does not support concurrent iteration. "
                "Only one active iterator per dataset instance is allowed."
            )
        real_worker = get_worker_info() is not None
        if real_worker and not consumer_checkpoint_transport:
            self._untracked_worker_iteration[0] = 1

        my_splits = self._resolve_my_splits()
        if not my_splits:
            return
        active_worker_info = (
            self._worker_info_override
            if self._worker_info_override is not None
            else get_worker_info()
        )
        current_worker_id = (
            active_worker_info.id if active_worker_info is not None else 0
        )

        window_blobs = (
            self._blob_columns
            and self._perm_table is not None
            and _is_window_plan(self._perm_table.schema)
        )
        if self._block_size is None:
            # 1-phase: set identity transform on each Permutation so
            # __getitems__ returns the raw RecordBatch.  Stage 2 applies the
            # real transform.
            permutations: list[Permutation] = []
            initial_samples: list[int] = []
            initial_positions: list[int] = []
            for split_idx in my_splits:
                perm = Permutation.from_tables(
                    self._table,
                    self._perm_table,
                    split=split_idx,
                    strict_snapshot=self._strict_snapshot,
                )
                if self._read_columns is not None:
                    perm = perm.select_columns(self._read_columns)
                perm = perm.with_transform(Transforms.arrow2arrow).with_shared_rows(
                    self._shared_rows
                )
                sample_count = self._resume_samples.get(split_idx, self._resume_offset)
                # Both modes resume from absolute permutation positions. Packing
                # stores them separately because it also checkpoints partial blocks.
                start_pos = (
                    self._pack_consumed[split_idx]
                    if self._pack_sequences is not None
                    else self._resume_positions.get(split_idx, sample_count)
                )
                if start_pos > 0:
                    perm = perm.with_skip(start_pos)
                initial_samples.append(sample_count)
                initial_positions.append(start_pos)
                permutations.append(perm)

            n = len(permutations)
            split_sizes = [perm.num_rows for perm in permutations]
            blob_table = None
            if self._blob_columns:
                # Row ids are only valid in the snapshot the readers use.
                base_version, base_branch = _extract_plan_base_pin(self._perm_table)
                blob_table = _checkout_private_snapshot(
                    self._table, base_version, base_branch, strict=True
                )
                self._require_planned_snapshot(blob_table, base_version)
        else:
            # 2-phase: each split owns an equal, contiguous run of rows from
            # the epoch's shuffled block order (see _split_blocks); the
            # fewer than num_splits leftover rows are dropped, as in 1-phase.
            #
            # Each split's blocks are wrapped in a _TwoPhaseSplitReader,
            # which duck-types Permutation.__getitems__ -- so from here on,
            # 2-phase flows through the exact same stage-1 I/O machinery
            # (_fill_io/_submit_io/_drain_io, io_queue_depth prefetch) as
            # 1-phase.  No 2-phase-specific code exists past this point.
            pinned_table = self._worker_pinned_table
            if pinned_table is None:
                pinned_table = self._open_pinned_table()
                if real_worker:
                    # Persistent workers keep its connection and caches.
                    self._worker_pinned_table = pinned_table

            permutations: list[_TwoPhaseSplitReader] = []
            initial_samples = []
            initial_positions = []
            for split_idx in my_splits:
                # Same absolute-position resume convention as 1-phase: a
                # loaded checkpoint's positions_consumed_per_split (falling
                # back to the sample count, then to the global offset) is
                # this split's saved absolute position in its own
                # deterministic read order.  Packing stores its own cursor
                # separately (it also checkpoints partial blocks), so it
                # must be consulted here too, exactly as the 1-phase branch
                # above does -- otherwise a packed resume silently ignores
                # _pack_consumed and replays already-consumed documents.
                sample_count = self._resume_samples.get(split_idx, self._resume_offset)
                start_pos = (
                    self._pack_consumed[split_idx]
                    if self._pack_sequences is not None
                    else self._resume_positions.get(split_idx, sample_count)
                )
                try:
                    reader = self._make_two_phase_reader(
                        split_idx, pinned_table, self._read_columns, skip=start_pos
                    )
                except BaseException:
                    # The consumer loop's finally, which closes the readers'
                    # prefetch executors, hasn't been entered yet.
                    for built in permutations:
                        built.close()
                    raise
                permutations.append(reader)
                initial_samples.append(sample_count)
                initial_positions.append(start_pos)

            n = len(permutations)
            split_sizes = [reader.num_rows for reader in permutations]
            blob_table = pinned_table
        local_consumed = [0] * n
        stats_raw = self._worker_stats.get_obj()
        split_stat_slots = [_STAT_CONSUMED_BASE + split_idx for split_idx in my_splits]
        for slot in split_stat_slots:
            stats_raw[slot] = 0
        # Permutation position each split has consumed through (absolute,
        # i.e. counted from the start of the unskipped split).  Runs ahead of
        # initial + local_consumed when rows are skipped.
        pos_consumed = list(initial_positions)

        batch_size = self._read_batch_size
        io_queue_depth = self._io_queue_depth
        transform_workers = (
            self._transform_parallelism
            if self._transform_parallelism is not None
            else (os.cpu_count() or 1)
        )
        final_transform: Callable[..., Any]
        if self._pack_sequences is not None:
            # Packing consumes raw token lists, one per document.
            def arrow_tokens(batch: pa.RecordBatch) -> list[np.ndarray]:
                token_column = batch.column(self._pack_token_index)
                if token_column.null_count or token_column.flatten().null_count:
                    raise ValueError(
                        "pack_sequences does not support null token lists or values"
                    )
                return _packed_rows(token_column)

            if self._pack_label_column is None:
                final_transform = arrow_tokens
            else:

                def arrow_labeled_tokens(batch: pa.RecordBatch):
                    tokens = arrow_tokens(batch)
                    labels = batch.column(1 - self._pack_token_index)
                    if labels.null_count or labels.flatten().null_count:
                        raise ValueError("pack_sequences does not support null labels")
                    rows = list(zip(tokens, _packed_rows(labels)))
                    if any(len(ids) != len(targets) for ids, targets in rows):
                        raise ValueError(
                            "pack_sequences requires one label per input token"
                        )
                    return rows

                final_transform = arrow_labeled_tokens
        else:
            final_transform = (
                self._transform
                if self._transform is not None
                else Transforms.arrow2python
            )
        # None means no limit; otherwise cap rows per split to
        # transform_queue_depth batches worth (including in-flight transforms).
        transform_queue_depth = self._transform_queue_depth
        if transform_queue_depth == "auto":
            transform_queue_depth = max(4, math.ceil(transform_workers / n) + 1)
        max_cooked_rows = (
            transform_queue_depth * batch_size
            if transform_queue_depth is not None
            else None
        )

        # Per-split pipeline state.  Batches are paired with the absolute
        # permutation position of their first row so that skipped rows can be
        # accounted for in pos_consumed.
        fetch_head = [0] * n
        io_pending = [deque() for _ in range(n)]  # (abs_start, Future[_RawBatch])
        raw_batches = [deque() for _ in range(n)]  # (abs_start, _RawBatch)
        tx_pending = [deque() for _ in range(n)]  # Future[list[(abs_pos, row)]]
        cooked = [deque() for _ in range(n)]  # (abs_pos, row) ready to yield

        # Limit simultaneous transforms to transform_workers across all splits.
        tx_semaphore = threading.Semaphore(transform_workers)

        # ── Stage 1 helpers ───────────────────────────────────────────────────

        def _io_call(perm, indices):
            t0 = time.perf_counter()
            blob_errors: dict[int, list[Exception]] = {}
            if window_blobs:
                batch, blob_errors = self._read_window_blobs(perm, indices, blob_table)
            else:
                batch = perm.__getitems__(indices)
                if self._blob_columns:
                    batch, blob_errors = self._attach_blobs(blob_table, batch)
            fetch_dt = time.perf_counter() - t0
            rows = batch.rows if isinstance(batch, WindowBatch) else batch
            nbytes = rows.nbytes
            fetch_ns = round(fetch_dt * 1_000_000_000)
            with self._worker_stats.get_lock():
                stats_raw[_STAT_BYTES_LOADED] += nbytes
                stats_raw[_STAT_FETCH_NS] += fetch_ns
            return _RawBatch(batch, fetch_dt * 1000.0, blob_errors)

        def _submit_io(i: int) -> None:
            remaining = split_sizes[i] - fetch_head[i]
            if remaining <= 0:
                return
            fetch = min(batch_size, remaining)
            start = fetch_head[i]
            fetch_head[i] += fetch
            perm_i = permutations[i]
            indices = list(range(start, start + fetch))
            abs_start = initial_positions[i] + start
            io_pending[i].append((abs_start, io_pool.submit(_io_call, perm_i, indices)))

        def _fill_io(i: int) -> None:
            # Budget covers both in-flight fetches (io_pending) and batches
            # that have already landed but are still waiting for a transform
            # slot (raw_batches).  Without raw_batches in the count, a slow
            # transform stage never applies backpressure to Stage 1: each
            # completed fetch is drained into raw_batches and immediately
            # replaced by a new one, so I/O keeps racing arbitrarily far
            # ahead of the transform stage instead of merely overlapping
            # storage latency with it.
            while (
                len(io_pending[i]) + len(raw_batches[i]) < io_queue_depth
                and fetch_head[i] < split_sizes[i]
            ):
                _submit_io(i)

        def _drain_io(i: int) -> None:
            """Move completed I/O futures into raw_batches non-blockingly."""
            while io_pending[i] and io_pending[i][0][1].done():
                abs_start, fut = io_pending[i].popleft()
                raw_batches[i].append((abs_start, fut.result()))

        # ── Stage 2 helpers ───────────────────────────────────────────────────

        on_error = self._on_transform_error

        def _should_continue(exc: Exception) -> bool:
            if on_error == "raise" or self._always_stops(exc):
                return False
            if callable(on_error):
                return bool(on_error(exc))
            return True  # "skip", "warn", or "fill"

        def _check_row_count(rows: list, num_rows: int) -> None:
            if len(rows) != num_rows:
                raise ValueError(
                    f"transform returned {len(rows)} rows for a batch of "
                    f"{num_rows}; transforms must return exactly one output "
                    "row per input row.  To drop bad rows, raise inside the "
                    "transform and pass on_transform_error='skip'."
                )

        def _apply_transform(split_idx, abs_start, batch) -> list:
            if not self._pass_sample_info:
                return list(final_transform(batch))
            # Splits are read round-robin, so row r of split s is sample
            # r * num_splits + s of the epoch on every topology.
            positions = [
                (abs_start + j) * self._num_splits + split_idx
                for j in range(batch.num_rows)
            ]
            seeds = [
                sample_seed(self._shuffle_seed, self._epoch, position)
                for position in positions
            ]
            return list(final_transform(batch, SampleInfo(seeds, positions)))

        def _check_rows(rows: list, num_rows: int) -> None:
            _check_row_count(rows, num_rows)
            if self._shared_rows and not all(isinstance(row, dict) for row in rows):
                raise TypeError(
                    "shared_rows requires a transform that returns one dict per row"
                )

        def _row_outcomes(split_idx, abs_start, batch, blob_errors, positions=None):
            """Transform one row at a time, yielding (input, output, errors).

            Rows in ``blob_errors`` have already failed and are not transformed.
            """
            if positions is None:
                positions = range(batch.num_rows)
            for j in positions:
                row_batch = batch.slice(j, 1)
                if j in blob_errors:
                    yield row_batch, None, blob_errors[j]
                    continue
                try:
                    rows = _apply_transform(split_idx, abs_start + j, row_batch)
                except Exception as exc:
                    yield row_batch, None, [exc]
                    continue
                _check_rows(rows, 1)
                yield row_batch, rows[0], []

        def _window_outcomes(split_idx, abs_start, batch, blob_errors):
            """Like _row_outcomes, for windows that share rows.

            Each distinct row is transformed once. A window fails with the errors of
            all of its rows that failed, or because its rows cannot be combined.
            """
            windows = [batch._window(j) for j in range(len(batch))]
            used_rows = [window._used_rows() for window in windows]
            positions = sorted(
                {
                    i
                    for j, used in enumerate(used_rows)
                    if j not in blob_errors
                    for i in used
                }
            )
            outcomes = _row_outcomes(split_idx, abs_start, batch.rows, {}, positions)
            results = {
                i: (row, errors) for i, (_, row, errors) in zip(positions, outcomes)
            }
            for j in range(len(batch)):
                window = windows[j]
                used = used_rows[j]
                errors = blob_errors.get(j) or [
                    exc for i in used for exc in results[i][1]
                ]
                row = None
                if not errors:
                    good = [results[i][0] for i in used]
                    compact = window._map_indices(
                        lambda idx, used=used: np.searchsorted(used, idx)
                    )
                    compact = compact._with_rows(good)
                    try:
                        row = compact.assemble()[0]
                    except Exception as exc:
                        errors = [exc]
                if errors:
                    yield window.assemble(), None, errors
                else:
                    yield None, row, []

        def _transform_isolated(split_idx, abs_start, batch, batch_exc, blob_errors):
            """Re-run the transform on single rows to isolate failures."""
            out = []
            skipped = 0
            filled = 0
            first_exc = None
            outcomes = (
                _window_outcomes(split_idx, abs_start, batch, blob_errors)
                if isinstance(batch, WindowBatch)
                else _row_outcomes(split_idx, abs_start, batch, blob_errors)
            )
            for j, (row_batch, row, errors) in enumerate(outcomes):
                if errors:
                    for exc in errors:
                        if not _should_continue(exc):
                            raise exc
                    if on_error == "fill":
                        row = (
                            self._repair(errors[0], row_batch)
                            if self._repair is not None
                            else deepcopy(self._fill_value)
                        )
                        out.append((abs_start + j, row))
                        filled += 1
                        continue
                    skipped += 1
                    if first_exc is None:
                        first_exc = errors[0]
                    continue
                out.append((abs_start + j, row))
            if filled:
                with self._filled_count.get_lock():
                    self._filled_count.value += filled
            if skipped and on_error == "warn":
                logger.warning(
                    "Skipped %d of %d rows whose %s failed (first error: %r)",
                    skipped,
                    len(batch),
                    "blob fetch or transform" if blob_errors else "transform",
                    first_exc if first_exc is not None else batch_exc,
                )
            return out, skipped

        def _transform_batch(split_idx, abs_start, batch, blob_errors):
            """Apply the transform, returning ([(abs_pos, row), ...], skipped)."""
            if isinstance(batch, WindowBatch) and not self._shared_rows:
                batch = batch.assemble()
            if blob_errors:
                return _transform_isolated(
                    split_idx, abs_start, batch, None, blob_errors
                )
            shared = isinstance(batch, WindowBatch)
            source = batch.rows if shared else batch
            try:
                rows = _apply_transform(split_idx, abs_start, source)
            except Exception as exc:
                if not _should_continue(exc):
                    raise
                return _transform_isolated(split_idx, abs_start, batch, exc, {})
            _check_rows(rows, source.num_rows)
            if shared:
                # Not an error of these rows if it fails: the names are wrong.
                windows = batch._with_rows(rows)
                try:
                    rows = windows.assemble()
                except Exception as exc:
                    if not _should_continue(exc):
                        raise
                    return _transform_isolated(split_idx, abs_start, batch, exc, {})
            return [(abs_start + j, row) for j, row in enumerate(rows)], 0

        def _tx_call_guarded(split_idx, abs_start, raw: _RawBatch):
            batch, fetch_ms, blob_errors = raw
            t0 = time.perf_counter()
            tx_dt: Optional[float] = None
            skipped = 0
            try:
                result, skipped = _transform_batch(
                    split_idx, abs_start, batch, blob_errors
                )
                tx_dt = time.perf_counter() - t0
                ready_ts = time.perf_counter()
                return result, fetch_ms, tx_dt * 1000.0, ready_ts
            finally:
                tx_semaphore.release()
                if tx_dt is None:
                    tx_dt = time.perf_counter() - t0
                tx_ns = round(tx_dt * 1_000_000_000)
                with self._worker_stats.get_lock():
                    stats_raw[_STAT_TRANSFORM_NS] += tx_ns
                    if skipped:
                        stats_raw[_STAT_ROWS_SKIPPED] += skipped

        def _try_submit_tx(i: int) -> None:
            """Submit transforms for raw_batches[i] up to available capacity."""
            while raw_batches[i]:
                # Backpressure: only submit a new transform when there is room
                # for a full batch in the post-transform queue.  Checking for
                # a full batch prevents submitting a transform that would
                # overflow the limit mid-batch (e.g. 990 rows queued with a
                # capacity of 1000 and a batch_size of 128 must wait until
                # 128 rows have been consumed, not just 1).
                if max_cooked_rows is not None:
                    in_pipeline = len(cooked[i]) + len(tx_pending[i]) * batch_size
                    if in_pipeline + batch_size > max_cooked_rows:
                        break
                if not tx_semaphore.acquire(blocking=False):
                    break
                abs_start, raw = raw_batches[i].popleft()
                tx_pending[i].append(
                    tx_pool.submit(_tx_call_guarded, my_splits[i], abs_start, raw)
                )

        def _drain_tx(i: int) -> None:
            """Move completed transform futures into cooked non-blockingly."""
            while tx_pending[i] and tx_pending[i][0].done():
                rows, fetch_ms, tx_ms, ready_ts = tx_pending[i].popleft().result()
                cooked[i].extend(
                    (abs_pos, row, fetch_ms, tx_ms, ready_ts) for abs_pos, row in rows
                )

        # ── Combined advance ──────────────────────────────────────────────────

        def _advance(i: int) -> None:
            """Non-blocking pipeline pump for split i."""
            _drain_io(i)
            _drain_tx(i)
            _try_submit_tx(i)
            _fill_io(i)

        def _ensure_cooked(i: int) -> None:
            """Ensure cooked[i] has at least one row, blocking if necessary."""
            _advance(i)
            while not cooked[i]:
                if tx_pending[i]:
                    # Wait for the oldest in-flight transform.
                    rows, fetch_ms, tx_ms, ready_ts = tx_pending[i].popleft().result()
                    cooked[i].extend(
                        (abs_pos, row, fetch_ms, tx_ms, ready_ts)
                        for abs_pos, row in rows
                    )
                    _advance(i)
                elif raw_batches[i]:
                    # Acquire a transform slot (may block briefly if all
                    # transform_workers are busy with other splits).
                    tx_semaphore.acquire()
                    abs_start, raw = raw_batches[i].popleft()
                    tx_pending[i].append(
                        tx_pool.submit(_tx_call_guarded, my_splits[i], abs_start, raw)
                    )
                elif io_pending[i]:
                    # Block on the oldest in-flight I/O fetch.
                    abs_start, fut = io_pending[i].popleft()
                    raw_batches[i].append((abs_start, fut.result()))
                    _advance(i)
                else:
                    break  # split exhausted

        def _current_queue_depths() -> tuple[int, int]:
            raw_q = sum(len(raw.batch) for q in raw_batches for _, raw in q)
            cooked_q = sum(len(q) for q in cooked)
            return raw_q, cooked_q

        def _update_stats(*, idle: bool = False) -> None:
            """Refresh pipeline statistics visible to the parent process."""
            stats_raw[_STAT_UNSCANNED] = sum(
                split_sizes[j] - fetch_head[j] for j in range(n)
            )
            if idle:
                stats_raw[_STAT_RAW] = 0
                stats_raw[_STAT_COOKED] = 0
            else:
                raw_q, cooked_q = _current_queue_depths()
                stats_raw[_STAT_RAW] = raw_q
                stats_raw[_STAT_COOKED] = cooked_q

        # Sequence-packing helpers
        pack_len = cast(int, self._pack_sequences)
        eos_id = cast(int, self._eos_id)
        pad_id = cast(int, self._pad_id)
        blocks_per_split = (
            cast(int, self._blocks_per_epoch) // self._num_splits
            if self._pack_sequences is not None
            else 0
        )
        pack_consumed = list(self._pack_consumed)
        pack_buffers = {
            split: buffer.snapshot() for split, buffer in self._pack_buffers.items()
        }
        pack_blocks_emitted = list(self._pack_blocks_emitted)

        def _pack_buffer(i: int) -> _PackedBuffer:
            split = my_splits[i]
            if split not in pack_buffers:
                pack_buffers[split] = _PackedBuffer.empty(
                    labeled=self._pack_label_column is not None
                )
            return pack_buffers[split]

        def _fill_block(i: int) -> tuple[float, float, float]:
            """Fill split i's buffer to one block or exhaust the split."""
            buf = _pack_buffer(i)
            max_fetch_ms = 0.0
            max_tx_ms = 0.0
            max_queue_wait_ms = 0.0
            while len(buf.tokens) < pack_len:
                _ensure_cooked(i)
                if not cooked[i]:
                    return max_fetch_ms, max_tx_ms, max_queue_wait_ms
                buf.starts.append(len(buf.tokens))
                pos, tokens, fetch_ms, tx_ms, ready_ts = cooked[i].popleft()
                q_wait_ms = max(0.0, (time.perf_counter() - ready_ts) * 1000.0)
                if fetch_ms > max_fetch_ms:
                    max_fetch_ms = fetch_ms
                if tx_ms > max_tx_ms:
                    max_tx_ms = tx_ms
                if q_wait_ms > max_queue_wait_ms:
                    max_queue_wait_ms = q_wait_ms
                if buf.labels is not None:
                    tokens, labels = tokens
                    buf.labels.extend(labels)
                    buf.labels.append(-100)
                buf.tokens.extend(tokens)
                buf.tokens.append(eos_id)
                # Fill values and repair callbacks bypass the Arrow row checks.
                if buf.labels is not None and len(buf.tokens) != len(buf.labels):
                    raise ValueError(
                        "pack_sequences requires one label per input token"
                    )
                pack_consumed[my_splits[i]] = pos + 1
                local_consumed[i] += 1
                stats_raw[split_stat_slots[i]] = local_consumed[i]
                _advance(i)
            return max_fetch_ms, max_tx_ms, max_queue_wait_ms

        def _emit_block(i: int) -> dict[str, Any]:
            buf = _pack_buffer(i)
            starts = buf.starts
            # doc_ids label document segments within the block; 0 also covers
            # the continuation of a document begun in a prior block.
            doc_ids = torch.zeros(pack_len, dtype=torch.int64)
            doc_starts = [s for s in starts if 0 < s < pack_len]
            doc_ids[doc_starts] = 1
            doc_ids.cumsum_(dim=0)  # cumulative sum marks document boundaries
            block = {
                "input_ids": buf.tokens.take(pack_len),
                "doc_ids": doc_ids,
            }
            if buf.labels is not None:
                block["labels"] = buf.labels.take(pack_len)
            # Shift start boundaries for the next call.
            buf.starts = [s - pack_len for s in starts if s >= pack_len]
            return block

        committed_buffers: dict[int, _PackedBuffer] = {}

        def _commit_pack_state(i: int) -> None:
            # Filling a cycle can change every split. After the first yield,
            # only the split that just emitted a block has changed.
            changed = pack_buffers.keys() if i == 0 else (my_splits[i],)
            for split in changed:
                buffer = pack_buffers[split]
                committed_buffers[split] = buffer.snapshot()
            self._pack_consumed = list(pack_consumed)
            self._pack_buffers = committed_buffers.copy()
            self._pack_blocks_emitted = list(pack_blocks_emitted)

        # ── Main loop ─────────────────────────────────────────────────────────

        with ThreadPoolExecutor(max_workers=n * io_queue_depth) as io_pool:
            with ThreadPoolExecutor(max_workers=transform_workers) as tx_pool:
                self._raw_batches_ref = raw_batches
                self._cooked_ref = cooked
                self._fetch_head_ref = fetch_head
                self._split_sizes_ref = split_sizes

                try:
                    for i in range(n):
                        _fill_io(i)

                    def _yield_row(i: int):
                        pos, row, fetch_ms, tx_ms, ready_ts = cooked[i].popleft()
                        queue_wait_ms = max(
                            0.0, (time.perf_counter() - ready_ts) * 1000.0
                        )
                        # Surface any completed prefetched failure before the
                        # current row becomes durable checkpoint progress.
                        _advance(i)
                        local_consumed[i] += 1
                        stats_raw[split_stat_slots[i]] = local_consumed[i]
                        pos_consumed[i] = pos + 1
                        split_idx = my_splits[i]
                        self._resume_samples[split_idx] = (
                            initial_samples[i] + local_consumed[i]
                        )
                        self._resume_positions[split_idx] = pos_consumed[i]
                        return row, fetch_ms, tx_ms, queue_wait_ms

                    def _emit_sample_metrics(
                        fetch_ms: float,
                        tx_ms: float,
                        queue_wait_ms: float,
                        t_consumer_start: float,
                    ) -> None:
                        raw_q, cooked_q = _current_queue_depths()
                        if consumer_checkpoint_transport:
                            self._last_sample_metrics = (
                                current_worker_id,
                                fetch_ms,
                                tx_ms,
                                queue_wait_ms,
                                raw_q,
                                cooked_q,
                            )
                        else:
                            consumer_wait_ms = max(
                                0.0, (time.perf_counter() - t_consumer_start) * 1000.0
                            )
                            self._record_latency_observation(
                                worker_id=current_worker_id,
                                fetch_ms=fetch_ms,
                                transform_ms=tx_ms,
                                queue_wait_ms=queue_wait_ms,
                                consumer_wait_ms=consumer_wait_ms,
                                raw_queue_depth=raw_q,
                                prefetch_queue_depth=cooked_q,
                                batch_size=1,
                            )

                    def _update_progress_stats() -> None:
                        if not real_worker:
                            self._resume_offset = min(
                                initial_samples[j] + local_consumed[j] for j in range(n)
                            )
                        _update_stats()

                    t_consumer_start = time.perf_counter()

                    if self._pack_sequences is not None:
                        first_count = pack_blocks_emitted[my_splits[0]]
                        if any(
                            pack_blocks_emitted[split] != first_count
                            for split in my_splits[1:]
                        ):
                            raise ValueError(
                                "Packed checkpoint is not aligned across the splits "
                                "owned by this iterator; merge every rank "
                                "state with merge_state_dicts before resuming on a "
                                "different topology"
                            )

                        while pack_blocks_emitted[my_splits[0]] < blocks_per_split:
                            # Each logical split gets one block per cycle. Exhausted
                            # splits are padded through the fixed global budget.
                            block_timings = [_fill_block(i) for i in range(n)]

                            for i in range(n):
                                buf = _pack_buffer(i)
                                if len(buf.tokens) < pack_len:
                                    padding = pack_len - len(buf.tokens)
                                    buf.tokens.pad(pad_id, padding)
                                    if buf.labels is not None:
                                        buf.labels.pad(-100, padding)
                                block = _emit_block(i)
                                pack_blocks_emitted[my_splits[i]] += 1
                                # Checkpoint state must advance before yielding so
                                # StreamingDataLoader can attach the exact state to
                                # the batch it transports to the parent process.
                                _commit_pack_state(i)
                                if i == n - 1:
                                    _update_stats()
                                b_fetch, b_tx, b_qwait = block_timings[i]
                                _emit_sample_metrics(
                                    b_fetch, b_tx, b_qwait, t_consumer_start
                                )
                                yield block
                                t_consumer_start = time.perf_counter()
                        return

                    # A checkpoint taken between round-robin split turns has
                    # non-uniform counts.  Resume lagging splits first so the
                    # exact canonical sequence continues without replaying
                    # already-consumed rows.
                    if len(set(initial_samples)) > 1:
                        catch_up_to = max(initial_samples)
                        pending = [
                            (initial_samples[i], my_splits[i], i)
                            for i in range(n)
                            if initial_samples[i] < catch_up_to
                        ]
                        heapq.heapify(pending)
                        while pending:
                            consumed, _, i = heapq.heappop(pending)
                            _ensure_cooked(i)
                            if not cooked[i]:
                                return
                            row, fetch_ms, tx_ms, queue_wait_ms = _yield_row(i)
                            if consumed + 1 < catch_up_to:
                                heapq.heappush(pending, (consumed + 1, my_splits[i], i))
                            _update_progress_stats()
                            _emit_sample_metrics(
                                fetch_ms, tx_ms, queue_wait_ms, t_consumer_start
                            )
                            yield row
                            t_consumer_start = time.perf_counter()

                    while True:
                        # A cycle only runs if every split can still produce a
                        # row.  Without skips all splits exhaust simultaneously
                        # (equal split sizes + round-robin); when
                        # on_transform_error drops rows a split can run dry
                        # early, ending the epoch at the last complete cycle.
                        # This check only sees splits owned by this rank/worker
                        # (my_splits) — there is no cross-rank coordination, so
                        # a different rank with fewer skipped rows keeps going;
                        # see the on_transform_error docstring.
                        exhausted = False
                        for i in range(n):
                            _ensure_cooked(i)
                            if not cooked[i]:
                                exhausted = True
                                break
                        if exhausted:
                            break

                        for i in range(n):
                            row, fetch_ms, tx_ms, queue_wait_ms = _yield_row(i)

                            # After the last split in each cycle: update the
                            # global offset and refresh the shared-memory stats
                            # so the main process can observe pipeline depth
                            # even when __iter__ runs in a worker process.
                            if i == n - 1:
                                _update_progress_stats()

                            _emit_sample_metrics(
                                fetch_ms, tx_ms, queue_wait_ms, t_consumer_start
                            )
                            yield row
                            t_consumer_start = time.perf_counter()
                finally:
                    # Final stats flush: the per-cycle write above never runs
                    # when iteration ends mid-cycle (e.g. a split whose rows
                    # were all skipped before completing a single cycle), so
                    # unscanned_rows would otherwise be stale.
                    _update_stats(idle=True)
                    self._raw_batches_ref = None
                    self._cooked_ref = None
                    self._fetch_head_ref = None
                    self._split_sizes_ref = None
                    if self._block_size is not None:
                        # Each _TwoPhaseSplitReader owns a private prefetch
                        # executor; a fresh set is built on every
                        # _iter_owned call, so these must be shut down here
                        # or their threads leak across epochs/iterations.
                        for reader in permutations:
                            reader.close()

    @property
    def bytes_loaded(self) -> int:
        """Cumulative bytes of raw Arrow buffer data fetched from storage.

        Measured on the ``RecordBatch`` before any transform is applied, so
        the value reflects actual I/O rather than the size of transformed
        output.  Accumulates across multiple iterations of the same dataset
        instance and is never reset automatically.
        """
        return int(self._worker_stats.get_obj()[_STAT_BYTES_LOADED])

    @property
    def fetch_time(self) -> float:
        """Cumulative seconds spent waiting for data from LanceDB.

        Measured per batch in the Stage 1 I/O threads as the total elapsed
        time of the ``take_offsets`` call and any ``blob_columns`` fetches.
        Accumulates across all splits and all iterations.
        """
        return self._worker_stats.get_obj()[_STAT_FETCH_NS] / 1_000_000_000

    @property
    def transform_time(self) -> float:
        """Cumulative seconds spent applying the transform.

        Measured per batch in the Stage 2 transform threads as the elapsed
        time inside the transform callable (or the default ``arrow2python``
        conversion when no transform is set).  Accumulates across all splits
        and all iterations.
        """
        return self._worker_stats.get_obj()[_STAT_TRANSFORM_NS] / 1_000_000_000

    @property
    def raw_queue_depth(self) -> int:
        """Number of raw rows waiting for a transform thread across all splits.

        A persistently non-zero value means Stage 2 (transform) is the
        bottleneck: I/O is completing faster than transforms can consume
        batches.  Returns 0 when not iterating.
        """
        if self._raw_batches_ref is not None:
            return sum(len(raw.batch) for q in self._raw_batches_ref for _, raw in q)
        return int(self._worker_stats.get_obj()[_STAT_RAW])

    @property
    def prefetch_queue_depth(self) -> int:
        """Number of rows transformed and ready to yield across all splits.

        Counts rows whose transform has completed and are sitting in memory
        waiting for the main thread — rows that can be handed off with no
        I/O or CPU wait.  Returns 0 when not iterating.
        """
        if self._cooked_ref is not None:
            return sum(len(q) for q in self._cooked_ref)
        return int(self._worker_stats.get_obj()[_STAT_COOKED])

    @property
    def unscanned_rows(self) -> int:
        """Number of rows not yet submitted to the I/O stage across all splits.

        Decreases as the I/O stage submits fetch requests.  When this reaches
        zero all data has been requested from storage (though it may not have
        arrived yet).  Returns 0 when not iterating.
        """
        if self._fetch_head_ref is not None:
            return sum(
                size - head
                for size, head in zip(self._split_sizes_ref, self._fetch_head_ref)
            )
        return int(self._worker_stats.get_obj()[_STAT_UNSCANNED])

    @property
    def rows_skipped(self) -> int:
        """Number of rows dropped because their transform or blob fetch failed.

        Only ever non-zero when ``on_transform_error`` is set to ``"skip"``,
        ``"warn"``, or a callable that returned ``True``.  Accumulates across
        multiple iterations of the same dataset instance and is never reset
        automatically.
        """
        return int(self._worker_stats.get_obj()[_STAT_ROWS_SKIPPED])

    def _record_latency_observation(
        self,
        *,
        worker_id: int,
        fetch_ms: float,
        transform_ms: float,
        queue_wait_ms: float,
        consumer_wait_ms: float,
        raw_queue_depth: int,
        prefetch_queue_depth: int,
        batch_size: int,
    ) -> None:
        obs = BatchLatencyObservation(
            rank=self._rank,
            worker_id=worker_id,
            step=self._latency_step,
            fetch_ms=fetch_ms,
            transform_ms=transform_ms,
            queue_wait_ms=queue_wait_ms,
            consumer_wait_ms=consumer_wait_ms,
            raw_queue_depth=raw_queue_depth,
            prefetch_queue_depth=prefetch_queue_depth,
            batch_size=batch_size,
        )
        self._latency_step += 1
        self._worker_queue_depths[worker_id] = (raw_queue_depth, prefetch_queue_depth)
        if self._metrics_history_size > 0:
            self._latency_observations.append(obs)
        if self._metrics_callback is not None:
            try:
                self._metrics_callback(obs)
            except StopIteration as exc:
                err = RuntimeError(
                    "metrics_callback raised StopIteration before batch delivery"
                )
                self._invalidate_checkpoint(str(err))
                raise err from exc
            except BaseException as exc:
                self._invalidate_checkpoint(
                    f"metrics_callback failed before batch delivery: {exc}"
                )
                raise

    @property
    def latency_observations(self) -> tuple[BatchLatencyObservation, ...]:
        """Bounded snapshot of steady-state per-emission latency observations.

        Retains up to ``metrics_history_size`` most recent observations in the
        parent process (including observations piggybacked from DataLoader
        workers when iterating through :class:`StreamingDataLoader`).
        """
        return tuple(self._latency_observations)

    @property
    def worker_queue_depths(self) -> dict[int, dict[str, int]]:
        """Latest reported raw and prefetch queue depths keyed by worker ID.

        Unlike :attr:`raw_queue_depth` and :attr:`prefetch_queue_depth` (which
        share one aggregate slot across workers), this reports each worker's
        most recently observed queue occupancy independently.
        """
        return {
            wid: {
                "raw_queue_depth": raw_q,
                "prefetch_queue_depth": cooked_q,
            }
            for wid, (raw_q, cooked_q) in sorted(self._worker_queue_depths.items())
        }

    def latency_summary(self, *, warmup: int = 0) -> LatencySummary:
        """Compute post-warmup p50/p95/p99 latency summaries for this dataset.

        Skips the first ``warmup`` steady-state emissions before computing
        per-stage distributions overall, per worker, and for this rank.
        """
        return summarize_latency_observations(self._latency_observations, warmup=warmup)

    def reset_latency_metrics(self) -> None:
        """Clear retained observations, step counter, and worker queue depths."""
        self._latency_observations.clear()
        self._latency_step = 0
        self._worker_queue_depths.clear()

    @property
    def rows_filled(self) -> int:
        """Number of rows replaced by fill mode after a failed transform or blob fetch.

        Accumulates across iterations of the same dataset instance and is
        never reset automatically.
        """
        return int(self._filled_count.value)

    @property
    def consumed_rows(self) -> int:
        """Number of rows already yielded to the caller across all splits.

        Monotonically increases throughout iteration.  Returns 0 when not
        iterating.
        """
        return int(sum(self._worker_stats.get_obj()[_STAT_CONSUMED_BASE:]))

    def _reset_consumed_rows(self) -> None:
        stats_raw = self._worker_stats.get_obj()
        for slot in range(_STAT_CONSUMED_BASE, len(stats_raw)):
            stats_raw[slot] = 0

    def __getstate__(self):
        """Support pickling for multi-worker DataLoader (forkserver / spawn).

        The live LanceDB table object contains non-picklable connection state
        (sockets, Rust-backed PyO3 objects).  If a ``connection_factory`` was
        supplied only the table name is serialised; the factory is called in
        the worker to reopen the connection without embedding any credentials.
        Without a factory the table's own picklable reopen state is captured
        via ``_table_to_pickle_state`` (mirrors the ``Permutation`` approach).

        A persisted ``permutation_table`` is serialised by reference to its
        pinned snapshot (``_perm_table_state``) rather than copying the full
        plan as Arrow data, unless the base table itself is an in-memory table
        rebuilt from Arrow.
        """
        # A spawned worker has no process group, so it reads the splits resolved here.
        self._refresh_rank()
        state = self.__dict__.copy()
        # _table: replace with reconnect info (credentials must not be embedded).
        state["_table_name"] = self._table.name
        if self._connection_factory is not None:
            table_state = None
        else:
            table_state = _table_to_pickle_state(
                self._table,
                permutation_table=self._perm_table,
                preserve_memory_row_ids=True,
            )
        state["_table"] = table_state

        base_is_memory = table_state is not None and table_state.get("kind") == "memory"
        # Drop the live _perm_table handle before choosing how to serialise it.
        state.pop("_perm_table", None)
        if (
            self._perm_table is not None
            and _is_persisted_plan(self._perm_table)
            and self._plan_version is not None
            and not base_is_memory
        ):
            plan_state = _table_to_pickle_state(self._perm_table)
            nested_state = plan_state["state"]
            nested_state["checkout_version"] = self._plan_version
            # None is the main branch; keep it explicit so a later checkout
            # on another handle cannot shift what workers reopen.
            nested_state["branch"] = self._plan_branch
            state["_perm_table_state"] = plan_state
        elif self._perm_table is not None:
            state["_perm_table"] = (
                self._perm_table.name,
                self._perm_table.to_arrow(),
            )
        else:
            # None in 2-phase mode, which never builds a permutation table.
            state["_perm_table"] = None
        for key in (
            "_raw_batches_ref",
            "_cooked_ref",
            "_fetch_head_ref",
            "_split_sizes_ref",
        ):
            state[key] = None
        state["_consumer_iterator_lock"] = None
        state["_constructed_plan"] = None
        # Parent-only observability state: drop callback and retained history so
        # worker pickles stay tiny and non-picklable callbacks work with spawn.
        state["_metrics_callback"] = None
        state["_latency_observations"] = None
        state["_worker_queue_depths"] = {}
        state["_last_sample_metrics"] = None
        # Rebuilt in __setstate__.  Spawn/forkserver workers receive this
        # pickle through a pipe; once it outgrows the 64 KiB pipe buffer,
        # each Popen blocks until its child has imported torch and read it,
        # so a payload that scales with the block count serializes worker
        # startup (minutes at 128 workers with small blocks).
        if state.get("_block_perm") is not None:
            state["_block_perm"] = None
        # One entry per live row, so it would grow the pickle the same way;
        # each worker rescans it from the pinned snapshot in __setstate__.
        if state.get("_live_offsets") is not None:
            state["_live_offsets"] = None
        # Non-picklable Rust-backed handle (see _pinned_lance_dataset);
        # dropped rather than set to None so the worker's first _read_block
        # call recomputes it fresh against its own reconnected table instead
        # of permanently misreading an absent cache as "confirmed remote".
        state.pop("_pinned_lance_ds_cache", None)
        return state

    def __setstate__(self, state):
        """Reconnect to LanceDB after unpickling in a worker process."""
        state = dict(state)
        table_name = state.pop("_table_name")
        table_state = state.pop("_table")
        perm_table_state = state.pop("_perm_table_state", None)
        perm_table_inline = state.pop("_perm_table", None)
        self.__dict__.update(state)
        self._rank_omitted = getattr(self, "_rank_omitted", False)
        self._passed_rank_pair = getattr(self, "_passed_rank_pair", (None, None))
        self._split_ranks = getattr(self, "_split_ranks", None)
        self._uses_random_seed = getattr(self, "_uses_random_seed", False)
        self._uses_external_plan = getattr(self, "_uses_external_plan", False)
        self._plan_version = getattr(self, "_plan_version", None)
        self._plan_branch = getattr(self, "_plan_branch", None)
        self._plan_base_version = getattr(self, "_plan_base_version", None)
        self._plan_base_branch = getattr(self, "_plan_base_branch", None)
        self._use_scalar_index = getattr(self, "_use_scalar_index", None)
        self._strict_snapshot = getattr(self, "_strict_snapshot", False)
        self._blob_columns = getattr(self, "_blob_columns", {})
        self._read_columns = getattr(self, "_read_columns", self._columns)
        self._pass_sample_info = getattr(self, "_pass_sample_info", False)
        self._shared_rows = getattr(self, "_shared_rows", False)
        self._stop_on_missing_file = getattr(self, "_stop_on_missing_file", False)
        self._consumer_iterator_lock = threading.Lock()
        self._metrics_callback = getattr(self, "_metrics_callback", None)
        self._metrics_history_size = getattr(
            self, "_metrics_history_size", DEFAULT_METRICS_HISTORY_SIZE
        )
        if getattr(self, "_latency_observations", None) is None:
            self._latency_observations = deque(maxlen=self._metrics_history_size)
        self._latency_step = getattr(self, "_latency_step", 0)
        self._worker_queue_depths = getattr(self, "_worker_queue_depths", {})
        self._last_sample_metrics = None
        if "_block_perm" in state:
            self._block_perm = self._shuffled_block_order()
        self._base_rebuilt = False
        if self._connection_factory is not None:
            self._table = self._connection_factory(table_name)
        else:
            self._base_rebuilt = (
                table_state is not None and table_state.get("kind") == "memory"
            )
            self._table = _table_from_pickle_state(table_state)
        if perm_table_state is not None:
            self._perm_table = _table_from_pickle_state(perm_table_state)
            nested_state = perm_table_state.get("state", {})
            self._plan_version = nested_state.get("checkout_version")
            self._plan_branch = nested_state.get("branch")
        elif perm_table_inline is not None:
            self._perm_table = self._open_inline_plan(*perm_table_inline)
        else:
            # 2-phase mode never builds a permutation table.
            self._perm_table = None
        if self._block_size is not None and self._filter is not None:
            self._live_offsets = self._scan_live_offsets(self._open_pinned_table())

    def state_dict(self) -> dict:
        """Snapshot the dataset's consumption state.

        When using DataLoader workers, construct a
        [StreamingDataLoader][lancedb.streaming.StreamingDataLoader].  It
        commits worker state only when a prefetched batch is returned to the
        trainer.  A standard multi-process ``DataLoader`` cannot expose that
        boundary, so calling this method after one has started raises
        ``RuntimeError`` instead of returning stale producer state.

        The dict records this reader's ``rank`` and ``owned_splits``
        (including splits with no progress). In row mode,
        ``positions_consumed_per_split`` records how far each split's
        permutation has advanced, which can differ from the sample count
        when ``on_transform_error`` skips rows.

        Entries for unowned splits are estimates, not recorded progress. One
        rank's state can be right for the other ranks only if all ranks have taken
        the same number of steps. The estimates can also lag behind after
        ``load_state_dict`` or when using
        [StreamingDataLoader][lancedb.streaming.StreamingDataLoader], which
        replays rows on the other ranks. The safe way to resume is to combine the
        state dicts from every rank with
        [merge_state_dicts][lancedb.streaming.StreamingDataset.merge_state_dicts],
        which takes each split only from its owners.

        Packed state includes partial token buffers and emitted block counts
        for every logical split. When packing is sharded, merge every rank
        state with ``merge_state_dicts`` before loading it.
        """
        if self._untracked_worker_iteration[0] and get_worker_info() is None:
            raise RuntimeError(
                "StreamingDataset cannot checkpoint a standard DataLoader with "
                "num_workers > 0 because prefetched worker progress is not "
                "consumer-committed. Use StreamingDataLoader instead."
            )
        if self._checkpoint_invalid_reason is not None:
            raise RuntimeError(
                "StreamingDataset checkpointing is invalid because "
                f"{self._checkpoint_invalid_reason}. Load the last valid "
                "checkpoint into a fresh dataset before continuing."
            )
        if not self._consumer_iterator_active:
            self._refresh_rank()
        state = self._checkpoint_snapshot()
        if self._pack_sequences is not None:
            rank_blocks = [
                state["blocks_emitted_per_split"][split] for split in self._rank_splits
            ]
            if len(set(rank_blocks)) > 1:
                raise RuntimeError(
                    "Packed StreamingDataset checkpointing is only safe at a "
                    "complete logical step boundary, when every split assigned "
                    "to this rank has emitted the same block count. Consume more "
                    "batches before calling state_dict()."
                )
        elif self._consumer_checkpoint_requires_uniform:
            samples = state["samples_consumed_per_split"]
            rank_samples = [samples[split] for split in self._rank_splits]
            if len(set(rank_samples)) > 1:
                raise RuntimeError(
                    "StreamingDataLoader checkpointing with multiple workers is "
                    "only safe at a complete logical step boundary, when every "
                    "split assigned to this rank has the same consumed-sample "
                    "count. Consume more batches before calling state_dict()."
                )
        return dict(
            state,
            rank=self._rank,
            owned_splits=list(self._rank_splits),
        )

    @property
    def _perm_fingerprint(self) -> str:
        """Cheap identity check for the built permutation, computed once and cached
        (``_perm_table`` never changes after construction for a ``split_strategy``).

        Only meaningful -- and only recorded in a checkpoint -- for the
        ``split_strategy`` path (see ``_checkpoint_snapshot``): ``num_splits``/
        ``shuffle_seed`` alone cannot detect a `load_state_dict` resuming saved
        per-split progress against a *different* permutation than the one that
        produced it, since a ``split_strategy`` callable ignores ``shuffle_seed``
        entirely -- e.g. a ``bootstrap_sample`` with no seed (or any changed
        callable) can rebuild a completely different permutation on the next run
        while ``shuffle_seed`` keeps its same default value and the existing check
        passes anyway. ``split_random``/``split_sequential`` are already fully
        pinned by ``shuffle_seed``/``num_splits`` and must *not* additionally be
        fingerprinted: this hashes physical row ids, which are not stable across
        compaction by default, so checking it on those paths would reject an
        otherwise-valid resume after the table gets compacted between save and
        load even though the seeded permutation itself is unchanged.
        """
        if self._perm_fingerprint_cache is None:
            arrow_tbl = self._perm_table.to_arrow()
            hasher = hashlib.sha256()
            hasher.update(str(arrow_tbl.num_rows).encode())
            entry_columns, window_shape = _plan_entries(arrow_tbl.schema)
            hasher.update(window_shape)
            for name in (*entry_columns, "split_id"):
                column = arrow_tbl.column(name).combine_chunks()
                hasher.update(column.to_numpy(zero_copy_only=False).tobytes())
            self._perm_fingerprint_cache = hasher.hexdigest()
        return self._perm_fingerprint_cache

    def _two_phase_checkpoint_config(self) -> dict:
        """The 2-phase settings a saved position is only meaningful under."""
        if self._block_size is None:
            return {}
        return {key: getattr(self, f"_{key}") for key in _TWO_PHASE_CHECKPOINT_KEYS}

    def _fixed_splits_checkpoint_config(self) -> dict:
        """Recorded only when splits are fixed across epochs.

        Checkpoints without the key were saved with splits that change per epoch.
        """
        if self._reshuffle_splits_per_epoch:
            return {}
        return {"reshuffle_splits_per_epoch": False}

    def _check_fixed_splits_checkpoint_config(self, state: dict, source: str) -> None:
        saved = state.get("reshuffle_splits_per_epoch", True)
        if saved != self._reshuffle_splits_per_epoch:
            raise ValueError(
                f"reshuffle_splits_per_epoch mismatch: {source} has {saved}, "
                f"current dataset has {self._reshuffle_splits_per_epoch}"
            )

    def _check_two_phase_checkpoint_config(self, state: dict, source: str) -> None:
        ours = self._two_phase_checkpoint_config()
        for key in _TWO_PHASE_CHECKPOINT_KEYS:
            if state.get(key) != ours.get(key):
                raise ValueError(
                    f"{key} mismatch: {source} has {state.get(key)}, "
                    f"current dataset has {ours.get(key)}; saved positions "
                    "index a different 2-phase read order"
                )

    def _plan_checkpoint_metadata(self) -> dict:
        """Identity fields pinning an external or custom permutation plan."""
        if self._uses_external_plan:
            return {
                "perm_fingerprint": self._perm_fingerprint,
                "plan_base_version": self._plan_base_version,
                "plan_base_branch": self._plan_base_branch,
            }
        if self._uses_split_strategy:
            return {"perm_fingerprint": self._perm_fingerprint}
        return {}

    def _check_plan_checkpoint_identity(self, state: dict, source: str) -> None:
        checkpoint_fingerprint = state.get("perm_fingerprint")
        has_external_plan_keys = any(
            key in state for key in _EXTERNAL_PLAN_CHECKPOINT_KEYS
        )
        if self._uses_external_plan:
            if checkpoint_fingerprint is None or not all(
                key in state for key in _EXTERNAL_PLAN_CHECKPOINT_KEYS
            ):
                raise ValueError(
                    f"permutation mismatch: {source} does not carry external "
                    "permutation_table identity metadata, but the current "
                    "dataset uses a permutation_table"
                )
            if state["plan_base_version"] != self._plan_base_version:
                raise ValueError(
                    f"permutation mismatch: {source} has plan_base_version "
                    f"{state['plan_base_version']}, current dataset has "
                    f"{self._plan_base_version}"
                )
            if state["plan_base_branch"] != self._plan_base_branch:
                raise ValueError(
                    f"permutation mismatch: {source} has plan_base_branch "
                    f"{state['plan_base_branch']!r}, current dataset has "
                    f"{self._plan_base_branch!r}"
                )
            if checkpoint_fingerprint != self._perm_fingerprint:
                raise ValueError(
                    f"permutation mismatch: {source} was saved against a "
                    "different permutation_table than the current dataset"
                )
            return

        if has_external_plan_keys:
            raise ValueError(
                f"permutation mismatch: {source} was saved from a "
                "permutation_table dataset, but the current dataset was not"
            )
        if checkpoint_fingerprint is not None and self._perm_table is None:
            raise ValueError(
                f"permutation mismatch: {source} records a split_strategy "
                "fingerprint, but this block_size dataset has no permutation table"
            )
        if (
            checkpoint_fingerprint is not None
            and checkpoint_fingerprint != self._perm_fingerprint
        ):
            raise ValueError(
                f"permutation mismatch: {source} was saved against a "
                "different permutation (e.g. a split_strategy that resamples "
                "differently between runs, such as bootstrap_sample with no "
                "seed, or a changed callable) than the current dataset built. "
                "Resuming would apply saved per-split positions to the wrong "
                "rows."
            )

    def _projected_schema(self, provenance_table, base_only: bool) -> pa.Schema:
        """The schema that identifies this dataset's columns in a checkpoint.

        Windows with offsets have mask columns that the base table does not, so
        their schema comes from the permutation. Other plans use the base table's.
        """
        if (
            self._perm_table is None
            or "window_anchor" not in self._perm_table.schema.names
        ):
            return _resolve_output_schema(
                provenance_table, self._columns, base_only=base_only
            )
        windows = Permutation.from_tables(
            self._table, self._perm_table, strict_snapshot=self._strict_snapshot
        )
        if self._columns is not None:
            windows = windows.select_columns(self._columns)
        return windows.schema

    def _ensure_output_schema_fingerprint(self) -> str:
        if self._output_schema_fingerprint is None:
            base_version, _ = _extract_plan_base_pin(self._perm_table)
            base_only = base_version is not None
            provenance_table = _checkout_private_snapshot(
                self._table, self._table_version, self._table_branch, strict=base_only
            )
            self._output_schema_fingerprint = _schema_fingerprint(
                self._projected_schema(provenance_table, base_only)
            )
        return self._output_schema_fingerprint

    def _timestamp_generation(self, version: Optional[int]) -> Optional[str]:
        """Return the ``ts:`` generation of ``version`` on this dataset's table.

        ``None`` selects the pinned snapshot, read on its own branch.
        """
        if version is not None:
            return _timestamp_generation_for_version(self._table, version)
        base_version, _ = _extract_plan_base_pin(self._perm_table)
        snapshot = _checkout_private_snapshot(
            self._table,
            self._table_version,
            self._table_branch,
            strict=base_version is not None,
        )
        return _timestamp_generation_for_version(snapshot, self._table_version)

    def _checkpoint_provenance(self) -> dict:
        """Versioned provenance metadata binding a checkpoint to its dataset."""
        return {
            "checkpoint_version": (
                CHECKPOINT_VERSION
                if self._reshuffle_splits_per_epoch
                else _FIXED_SPLITS_CHECKPOINT_VERSION
            ),
            "table_id": self._table_id,
            "table_uri_fingerprint": self._table_uri_fingerprint,
            "table_generation": self._table_generation,
            "table_version": self._table_version,
            "table_branch": self._table_branch,
            "filter": self._filter,
            "columns": _normalize_checkpoint_columns(self._checkpoint_columns),
            "output_schema_fingerprint": self._ensure_output_schema_fingerprint(),
            "shuffle": self._shuffle,
            "shuffle_clump_size": self._shuffle_clump_size,
            "plan_mode": self._plan_mode,
            "on_transform_error": self._checkpoint_on_transform_error,
            "policy_fingerprint": self._policy_fingerprint,
        }

    def _validate_checkpoint_provenance(
        self,
        state: dict,
        source: str,
        *,
        allow_compaction: bool,
        require_identity: bool = True,
    ) -> list[int]:
        """Validate schema version and provenance fields without mutating self.

        Returns the compaction versions between the checkpoint and this dataset.
        """
        checkpoint_version = _parse_checkpoint_version(state, source)
        for key in ("num_splits", "shuffle_seed"):
            if key not in state:
                raise ValueError(f"{source} is missing required field {key!r}")
        if state["num_splits"] != self._num_splits:
            raise ValueError(
                f"num_splits mismatch: {source} has {state['num_splits']}, "
                f"current dataset has {self._num_splits}"
            )
        self._check_plan_checkpoint_identity(state, source)
        if state["shuffle_seed"] != self._shuffle_seed:
            raise ValueError(
                f"shuffle_seed mismatch: {source} has {state['shuffle_seed']}, "
                f"current dataset has {self._shuffle_seed}"
            )
        self._check_two_phase_checkpoint_config(state, source)
        if "epoch" in state or checkpoint_version >= 2:
            if "epoch" not in state:
                raise ValueError(
                    f"{source} is missing required provenance field 'epoch'"
                )
            if state["epoch"] != self._epoch:
                raise ValueError(
                    f"epoch mismatch: {source} has {state['epoch']}, "
                    f"current dataset has {self._epoch}"
                )

        ours = self._checkpoint_provenance()
        compaction_advanced = False
        compactions: list[int] = []
        for key in _CHECKPOINT_PROVENANCE_KEYS:
            if key not in state:
                if checkpoint_version >= 2:
                    raise ValueError(
                        f"{source} is missing required provenance field {key!r}"
                    )
                continue
            saved_val = state[key]
            cur_val = ours[key]
            if key == "table_uri_fingerprint":
                if require_identity and (saved_val is None or cur_val is None):
                    raise ValueError(
                        "table_uri_fingerprint is unavailable; cannot verify "
                        "dataset backend identity on resume"
                    )
                if saved_val != cur_val:
                    raise ValueError(
                        f"table_uri_fingerprint mismatch: {source} has {saved_val!r}, "
                        f"current dataset has {cur_val!r}"
                    )
                continue
            if key == "table_version":
                if saved_val == cur_val:
                    continue
                if (
                    allow_compaction
                    and self._plan_mode == "default"
                    and isinstance(saved_val, int)
                    and not isinstance(saved_val, bool)
                    # Whether the table uses stable row ids is not readable
                    # through the table API, so a filter on physical row ids
                    # always blocks a resume across compaction.
                    and not _filter_uses_physical_row_ids(self._filter)
                    and _is_compaction_only_version_advance(
                        self._table, saved_val, cur_val, compactions
                    )
                ):
                    compaction_advanced = True
                    continue
                raise ValueError(
                    f"table_version mismatch: {source} has {saved_val}, "
                    f"current dataset has {cur_val}"
                )
            if key == "table_generation":
                expected_gen = (
                    _generation_for_version(self._table, state["table_version"])
                    if compaction_advanced
                    else cur_val
                )
                if (
                    isinstance(saved_val, str)
                    and saved_val.startswith("ts:")
                    and isinstance(expected_gen, str)
                    and expected_gen.startswith("tx:")
                ):
                    # Checkpoints saved before transaction-based generations
                    # (or where they were unavailable) carry commit-time
                    # tokens; compare those in the same form.
                    expected_gen = self._timestamp_generation(
                        state["table_version"] if compaction_advanced else None
                    )
                if compaction_advanced and expected_gen is None:
                    # Raises a clearer error if the version was cleaned up.
                    self._open_saved_version(state["table_version"])
                if require_identity and (saved_val is None or expected_gen is None):
                    raise ValueError(
                        "table_generation is unavailable; cannot verify "
                        "dataset generation on resume"
                    )
                if saved_val != expected_gen:
                    raise ValueError(
                        f"table_generation mismatch: {source} has {saved_val!r}, "
                        f"current dataset has {expected_gen!r}"
                    )
                continue
            if saved_val != cur_val:
                raise ValueError(
                    f"{key} mismatch: {source} has {saved_val!r}, "
                    f"current dataset has {cur_val!r}"
                )
        self._check_fixed_splits_checkpoint_config(state, source)
        return compactions

    def _checkpoint_snapshot(self, *, packed_buffer_snapshots: bool = False) -> dict:
        # Only recorded for external plans and split_strategy: split_random /
        # split_sequential are already pinned by shuffle_seed/num_splits below,
        # and row ids are not stable across compaction by default, so
        # fingerprinting them unconditionally would reject an otherwise-valid
        # resume after the table got compacted.
        provenance = self._checkpoint_provenance()
        plan_identity = self._plan_checkpoint_metadata()
        if self._pack_sequences is not None:
            return {
                **provenance,
                "shuffle_seed": self._shuffle_seed,
                "num_splits": self._num_splits,
                **plan_identity,
                **self._two_phase_checkpoint_config(),
                **self._fixed_splits_checkpoint_config(),
                "epoch": self._epoch,
                "pack_sequences": self._pack_sequences,
                **(
                    {"pack_label_column": self._pack_label_column}
                    if self._pack_label_column is not None
                    else {}
                ),
                "eos_id": self._eos_id,
                "pad_id": self._pad_id,
                "blocks_per_epoch": self._blocks_per_epoch,
                "samples_consumed_per_split": list(self._pack_consumed),
                "blocks_emitted_per_split": list(self._pack_blocks_emitted),
                # Worker transport is private and can keep numeric buffers.
                # Public checkpoints always retain the existing list format.
                "pack_buffers": {
                    split: (
                        buffer.snapshot()
                        if packed_buffer_snapshots
                        else buffer.to_checkpoint()
                    )
                    for split, buffer in self._pack_buffers.items()
                },
            }
        samples = [
            self._resume_samples.get(split, self._resume_offset)
            for split in range(self._num_splits)
        ]
        positions = [
            self._resume_positions.get(split, samples[split])
            for split in range(self._num_splits)
        ]
        return {
            **provenance,
            "shuffle_seed": self._shuffle_seed,
            "num_splits": self._num_splits,
            **plan_identity,
            **self._two_phase_checkpoint_config(),
            **self._fixed_splits_checkpoint_config(),
            "epoch": self._epoch,
            "samples_consumed_per_split": samples,
            "positions_consumed_per_split": positions,
        }

    def _invalidate_checkpoint(self, reason: str) -> None:
        if self._checkpoint_invalid_reason is None:
            self._checkpoint_invalid_reason = reason

    @property
    def _consumer_iterator_active(self) -> bool:
        return self._consumer_iterator_lease is not None

    @property
    def _consumer_iterator_owner(self) -> Optional[int]:
        lease = self._consumer_iterator_lease
        return lease.owner_token if lease is not None else None

    @property
    def _consumer_iterator_owner_thread(self) -> Optional[int]:
        lease = self._consumer_iterator_lease
        return lease.owner_thread if lease is not None else None

    def _acquire_consumer_iterator(self) -> int:
        """Reserve this parent dataset for one checkpoint-aware iterator."""
        with self._consumer_iterator_lock:
            if self._consumer_iterator_active or self._raw_batches_ref is not None:
                raise RuntimeError(
                    "StreamingDataset does not support concurrent iteration. "
                    "Only one active iterator per dataset instance is allowed."
                )
            owner_thread = threading.get_ident()
            owner_token = self._consumer_iterator_generation + 1
            lease = _ConsumerIteratorLease(owner_token, owner_thread)
            self._consumer_iterator_generation = owner_token
            self._consumer_iterator_lease = lease
            return owner_token

    def _release_consumer_iterator(self, owner_token: int) -> None:
        with self._consumer_iterator_lock:
            lease = self._consumer_iterator_lease
            if lease is not None and lease.owner_token == owner_token:
                self._consumer_iterator_lease = None

    def _release_consumer_iterator_after_failed_acquire(
        self, previous_lease: Optional[_ConsumerIteratorLease]
    ) -> None:
        """Clean up when an interrupted acquire set a lease but did not return it."""
        owner_thread = threading.current_thread().ident
        with self._consumer_iterator_lock:
            lease = self._consumer_iterator_lease
            if (
                lease is not None
                and lease is not previous_lease
                and lease.owner_thread == owner_thread
            ):
                self._consumer_iterator_lease = None

    def _commit_worker_state(self, state: dict, *, require_uniform: bool) -> None:
        """Merge one trainer-consumed worker batch into parent state."""
        self._validate_checkpoint_provenance(
            state,
            "worker checkpoint",
            allow_compaction=False,
            require_identity=False,
        )
        packed = "pack_buffers" in state
        if packed != (self._pack_sequences is not None):
            raise ValueError("worker checkpoint mode does not match the dataset")
        if packed:
            for key in (
                "pack_sequences",
                "pack_label_column",
                "eos_id",
                "pad_id",
                "blocks_per_epoch",
            ):
                expected = getattr(self, f"_{key}")
                if state.get(key) != expected:
                    raise ValueError(
                        f"{key} mismatch in worker checkpoint: "
                        f"{state.get(key)} != {expected}"
                    )
            samples = state["samples_consumed_per_split"]
            emitted = state["blocks_emitted_per_split"]
            if len(samples) != self._num_splits or len(emitted) != self._num_splits:
                raise ValueError(
                    "packed worker checkpoint must contain one entry per split"
                )
            buffers = state["pack_buffers"]
            for split, (count, blocks) in enumerate(zip(samples, emitted)):
                incoming = (int(blocks), int(count))
                current = (
                    self._pack_blocks_emitted[split],
                    self._pack_consumed[split],
                )
                if incoming > current:
                    self._pack_blocks_emitted[split] = incoming[0]
                    self._pack_consumed[split] = incoming[1]
                    buffer = buffers.get(split, buffers.get(str(split)))
                    if buffer is None:
                        self._pack_buffers.pop(split, None)
                    elif isinstance(buffer, _PackedBuffer):
                        self._pack_buffers[split] = buffer.snapshot()
                    else:
                        self._pack_buffers[split] = _PackedBuffer.from_checkpoint(
                            buffer, labeled=self._pack_label_column is not None
                        )
            self._consumer_checkpoint_requires_uniform |= require_uniform
            return

        samples = state["samples_consumed_per_split"]
        positions = state.get("positions_consumed_per_split", samples)
        for split, count in enumerate(samples):
            current = self._resume_samples.get(split, self._resume_offset)
            self._resume_samples[split] = max(current, int(count))
        for split, position in enumerate(positions):
            current = self._resume_positions.get(
                split, self._resume_samples.get(split, self._resume_offset)
            )
            self._resume_positions[split] = max(current, int(position))
        self._resume_offset = min(
            self._resume_samples.get(split, self._resume_offset)
            for split in range(self._num_splits)
        )
        self._consumer_checkpoint_requires_uniform |= require_uniform

    # The plan as built by the constructor, while another version is read.
    _constructed_plan: Optional[dict] = None

    def _open_saved_version(self, version: int):
        try:
            return _checkout_private_snapshot(
                self._table, version, self._table_branch, strict=True
            )
        except Exception as e:
            raise _cleaned_up_error(version, self._table_version) from e

    def _read_saved_version(self, version: int) -> None:
        """Rebuild the plan on ``version``, where the rows have their old order.

        Reads follow the version recorded in the plan, so ``self._table``,
        which the caller may still be using, stays where it is.
        """
        self._constructed_plan = {k: getattr(self, k) for k in _PLAN_ATTRIBUTES}
        snapshot = self._open_saved_version(version)
        self._perm_table = self._build_plan(snapshot)
        self._table_version = version
        self._table_generation = _generation_for_version(snapshot, version)
        if self._estimates_blocks:
            self._blocks_per_epoch = self._estimate_blocks_per_epoch()

    def load_state_dict(self, state: dict) -> None:
        """Resume from a previously snapshotted state.

        Checkpoints emitted by ``state_dict()`` carry
        ``checkpoint_version == 2`` (``3`` with
        ``reshuffle_splits_per_epoch=False``, so that readers limited to
        version 2 reject it) along with dataset provenance metadata:
        base-table identity (``table_id``, ``table_uri_fingerprint``,
        ``table_generation``, ``table_version``, ``table_branch``),
        ``filter``, ``columns``, ``output_schema_fingerprint``, ``shuffle``,
        ``shuffle_seed``, ``epoch``, ``shuffle_clump_size``, ``num_splits``,
        ``on_transform_error``, and optional caller-supplied
        ``policy_fingerprint``.

        Raises ``ValueError`` (without mutating this dataset's cursor) if any
        provenance or mode-specific field mismatches, or if
        ``checkpoint_version`` is unsupported. For built-in 1-phase plans
        (``split_random`` / ``split_sequential``) on an Embedded table,
        non-data-mutating maintenance versions (such as ``table.optimize()``
        compaction or index creation) are accepted while data mutations
        (``add``, ``delete``, ``update``, ``overwrite``, or older checkouts)
        are rejected. Maintenance versions are also rejected when ``filter``
        references ``_rowid`` or ``_rowaddr``, because compaction can
        renumber them.

        Compaction can also change the row order. If it did, this dataset reads
        the version the checkpoint was saved on, which has the same rows in the
        old order. This includes a checkpoint from the start of an epoch. The
        table passed to the constructor does not change version. Keep the saved
        version until the epoch ends: ``ValueError`` is raised if it was cleaned
        up. ``RuntimeError`` is raised if this would change the version under a
        running iterator.

        Legacy v1 checkpoints (saved without ``checkpoint_version``) remain
        backward-compatible: fields present in the legacy dict are validated,
        while newly added v2 provenance fields are not required.

        Checkpoints built with ``permutation_table`` or ``split_strategy``
        also pin their permutation identity (``perm_fingerprint``, and for
        external plans ``plan_base_version`` and ``plan_base_branch``).
        Packed checkpoints pin ``pack_sequences``, ``eos_id``, ``pad_id``,
        ``blocks_per_epoch``, and ``epoch``. Checkpoints from a ``block_size``
        dataset pin ``block_size``, ``shuffle``, ``max_shuffle_distance``, and
        ``reshuffle_blocks_per_epoch``, and are rejected by a 1-phase dataset
        and vice versa. Checkpoints saved with
        ``reshuffle_splits_per_epoch=False`` pin that setting; those without
        the field were saved with the default.
        """
        previous = {
            k: getattr(self, k) for k in (*_PLAN_ATTRIBUTES, "_constructed_plan")
        }
        self.__dict__.update(self._constructed_plan or {})
        try:
            compactions = self._validate_checkpoint_provenance(
                state, "checkpoint", allow_compaction=True
            )
            # Also at the start and the end of an epoch: ``state`` may come from
            # one of several ranks, and the others can be part way through.
            keeps_order = all(
                _compaction_keeps_row_order(self._table, version)
                for version in compactions
            )
            version = self._table_version if keeps_order else state["table_version"]
            if version != previous["_table_version"] and self._consumer_iterator_active:
                raise RuntimeError(
                    f"this checkpoint needs table version {version}, but a running "
                    f"iterator reads version {previous['_table_version']}. Close the "
                    "iterator, then call load_state_dict() again"
                )
            if not keeps_order:
                self._read_saved_version(version)
            self._load_progress(state)
        except BaseException:
            self.__dict__.update(previous)
            raise

    def _load_progress(self, state: dict) -> None:
        """Replace the read positions with those in ``state``."""
        if "pack_buffers" in state or self._pack_sequences is not None:
            for key in (
                "pack_sequences",
                "pack_label_column",
                "eos_id",
                "pad_id",
                "blocks_per_epoch",
                "epoch",
            ):
                ours = getattr(self, f"_{key}")
                if state.get(key) != ours:
                    raise ValueError(
                        f"{key} mismatch: checkpoint has {state.get(key)}, "
                        f"current dataset has {ours}"
                    )
            samples = state["samples_consumed_per_split"]
            emitted = state["blocks_emitted_per_split"]
            if len(samples) != self._num_splits or len(emitted) != self._num_splits:
                raise ValueError("packed checkpoint must contain one entry per split")
            new_pack_consumed = [int(c) for c in samples]
            new_pack_emitted = [int(c) for c in emitted]
            new_pack_buffers = {
                int(g): _PackedBuffer.from_checkpoint(
                    b, labeled=self._pack_label_column is not None
                )
                for g, b in state["pack_buffers"].items()
            }
            self._consumer_checkpoint_requires_uniform = False
            self._pack_consumed = new_pack_consumed
            self._pack_blocks_emitted = new_pack_emitted
            self._pack_buffers = new_pack_buffers
            return

        consumed = state["samples_consumed_per_split"]
        if isinstance(consumed, list):
            if len(consumed) != self._num_splits:
                raise ValueError(
                    "samples_consumed_per_split must contain one entry per split"
                )
            new_resume_offset = min(consumed) if consumed else 0
            new_resume_samples = {
                split: int(count) for split, count in enumerate(consumed)
            }
        else:
            new_resume_offset = int(consumed)
            new_resume_samples = {}
        # Older checkpoints predate positions_consumed_per_split; without
        # skipped rows positions equal sample counts, so falling back to
        # the per-split sample count (the .get default in __iter__) is exact.
        positions = state.get("positions_consumed_per_split")
        if positions is None:
            new_resume_positions = {}
        else:
            if len(positions) != self._num_splits:
                raise ValueError(
                    "positions_consumed_per_split must contain one entry per split"
                )
            new_resume_positions = {
                split: int(pos) for split, pos in enumerate(positions)
            }

        self._consumer_checkpoint_requires_uniform = False
        self._resume_offset = new_resume_offset
        self._resume_samples = new_resume_samples
        self._resume_positions = new_resume_positions

    @staticmethod
    def merge_state_dicts(states: list[dict]) -> dict:
        """Combine per-rank checkpoints for resuming on any supported topology.

        Take each split's progress from its owners. Every split must have an
        owner, and readers that share a split must agree on its progress. Save
        the dataset states at the same trainer checkpoint as the model and
        optimizer. The merge compares data cursors and cannot verify the
        trainer step.

        In row mode, progress is the sample count and permutation position.
        Distinct splits can have different progress. In packed mode, progress
        is the emitted-block count, consumed-sample count, and partial token
        buffer. The emitted-block counts must also agree across splits.

        Raises ``ValueError`` for empty input, incompatible checkpoints,
        missing split coverage, or conflicting progress. Merging only legacy
        checkpoints without ownership keeps the furthest progress for each
        split, with a warning. Mixing legacy and ownership-aware checkpoints
        raises ``ValueError``.

        Collect the ``state_dict()`` from every rank of the previous run in
        one list, then pass the result to ``load_state_dict()`` on every rank
        of the resumed run. An ownership-aware result represents the entire
        checkpoint and carries no individual rank assignment.

        Examples
        --------
        For example, checkpointing 8 ranks and resuming on 4 (the same
        pattern applies when growing, e.g. 4 ranks resuming on 8):

        ```python
        states = [ds.state_dict() for ds in previous_run_datasets]  # 8
        merged = StreamingDataset.merge_state_dicts(states)
        for ds in resumed_datasets:  # now only 4 ranks
            ds.load_state_dict(merged)  # same dict on every rank
        ```

        Here rank 0 owned split 0 (and skipped two rows there) while rank 1
        owned split 1 (and skipped one row):

        >>> rank0 = {
        ...     "shuffle_seed": 0, "num_splits": 2, "epoch": 0,
        ...     "rank": 0, "owned_splits": [0],
        ...     "samples_consumed_per_split": [3, 3],
        ...     "positions_consumed_per_split": [5, 3],
        ... }
        >>> rank1 = {
        ...     "shuffle_seed": 0, "num_splits": 2, "epoch": 0,
        ...     "rank": 1, "owned_splits": [1],
        ...     "samples_consumed_per_split": [3, 3],
        ...     "positions_consumed_per_split": [3, 4],
        ... }
        >>> merged = StreamingDataset.merge_state_dicts([rank0, rank1])
        >>> merged["positions_consumed_per_split"]
        [5, 4]
        """
        if not states:
            raise ValueError("merge_state_dicts requires at least one state dict")
        first = states[0]
        first_version = _parse_checkpoint_version(first, "state dict")
        if first_version >= 2:
            for key in _CHECKPOINT_PROVENANCE_KEYS:
                if key not in first:
                    raise ValueError(
                        f"state dict is missing required provenance field {key!r}"
                    )
        packed = "pack_buffers" in first
        config_keys = ["shuffle_seed", "num_splits", "epoch"]
        if packed:
            config_keys.extend(
                [
                    "pack_sequences",
                    "pack_label_column",
                    "eos_id",
                    "pad_id",
                    "blocks_per_epoch",
                ]
            )

        for state in states[1:]:
            state_version = _parse_checkpoint_version(state, "state dict")
            # Absent on purpose in some states, so compare presence too.
            for key in (*_TWO_PHASE_CHECKPOINT_KEYS, "reshuffle_splits_per_epoch"):
                if (key in state) != (key in first) or state.get(key) != first.get(key):
                    raise ValueError(
                        f"{key} mismatch across state dicts: "
                        f"{state.get(key)} != {first.get(key)}"
                    )
            if state_version != first_version:
                raise ValueError(
                    "checkpoint_version mismatch across state dicts: "
                    f"{state_version} != {first_version}"
                )
            if state_version >= 2:
                for key in _CHECKPOINT_PROVENANCE_KEYS:
                    if key not in state:
                        raise ValueError(
                            f"state dict is missing required provenance field {key!r}"
                        )
            if ("pack_buffers" in state) != packed:
                raise ValueError("cannot merge packed and unpacked state dicts")
            for key in ("perm_fingerprint", *_EXTERNAL_PLAN_CHECKPOINT_KEYS):
                if (key in state) != (key in first) or state.get(key) != first.get(key):
                    raise ValueError(
                        f"{key} mismatch across state dicts: "
                        f"{state.get(key)!r} != {first.get(key)!r}"
                    )
            for key in config_keys:
                if (key in state) != (key in first) or state.get(key) != first.get(key):
                    raise ValueError(
                        f"{key} mismatch across state dicts: "
                        f"{state.get(key)} != {first.get(key)}"
                    )
            for key in _CHECKPOINT_PROVENANCE_KEYS:
                if (key in state) != (key in first) or state.get(key) != first.get(key):
                    raise ValueError(
                        f"{key} mismatch across state dicts: "
                        f"{state.get(key)!r} != {first.get(key)!r}"
                    )

        ownership_aware = "owned_splits" in first
        if any(("owned_splits" in state) != ownership_aware for state in states):
            raise ValueError(
                "cannot merge legacy checkpoints with ownership-aware checkpoints"
            )
        merged = dict(first)
        if ownership_aware:
            if any(state["owned_splits"] is None for state in states):
                if len(states) == 1:
                    return merged
                raise ValueError("an already merged checkpoint must be loaded directly")
            merged.pop("rank", None)
            merged["owned_splits"] = None
        else:
            warnings.warn(
                "Merging legacy StreamingDataset checkpoints without split "
                "ownership using the legacy merge rules. Ownership cannot be verified.",
                stacklevel=2,
            )

        if packed:
            num_splits = first["num_splits"]
            for state in states:
                for key in (
                    "samples_consumed_per_split",
                    "blocks_emitted_per_split",
                ):
                    if len(state[key]) != num_splits:
                        raise ValueError(
                            f"{key} must contain one entry per logical split"
                        )

            def packed_progress(state: dict, split: int) -> dict[str, Any]:
                buffers = state["pack_buffers"]
                return {
                    "blocks emitted": state["blocks_emitted_per_split"][split],
                    "samples consumed": state["samples_consumed_per_split"][split],
                    "pack buffer": buffers.get(split, buffers.get(str(split))),
                }

            if ownership_aware:
                progress_by_split = _owned_split_progress(
                    states, num_splits, packed_progress
                )
            else:
                progress_by_split = [
                    max(
                        (packed_progress(state, split) for state in states),
                        key=lambda progress: (
                            progress["blocks emitted"],
                            progress["samples consumed"],
                        ),
                    )
                    for split in range(num_splits)
                ]

            merged_consumed = []
            merged_emitted = []
            merged_buffers = {}
            for split, progress in enumerate(progress_by_split):
                merged_consumed.append(progress["samples consumed"])
                merged_emitted.append(progress["blocks emitted"])
                buffer = progress["pack buffer"]
                if buffer is not None:
                    merged_buffers[split] = deepcopy(buffer)

            if len(set(merged_emitted)) > 1:
                raise ValueError(
                    "packed state dicts were not captured at the same global "
                    "step or do not cover every rank"
                )

            merged["samples_consumed_per_split"] = merged_consumed
            merged["blocks_emitted_per_split"] = merged_emitted
            merged["pack_buffers"] = merged_buffers
            return merged

        num_splits = first["num_splits"]
        for state in states:
            if len(state["samples_consumed_per_split"]) != num_splits:
                raise ValueError(
                    "samples_consumed_per_split must contain one entry "
                    "per logical split"
                )
            positions = state.get("positions_consumed_per_split")
            if positions is not None and len(positions) != num_splits:
                raise ValueError(
                    "positions_consumed_per_split must contain one entry "
                    "per logical split"
                )

        if ownership_aware:

            def row_progress(state: dict, split: int) -> dict[str, Any]:
                samples = state["samples_consumed_per_split"]
                positions = state.get("positions_consumed_per_split", samples)
                return {
                    "samples consumed": samples[split],
                    "position": positions[split],
                }

            progress_by_split = _owned_split_progress(states, num_splits, row_progress)
            merged["samples_consumed_per_split"] = [
                progress["samples consumed"] for progress in progress_by_split
            ]
            merged["positions_consumed_per_split"] = [
                progress["position"] for progress in progress_by_split
            ]
            return merged

        all_positions = [
            state.get(
                "positions_consumed_per_split", state["samples_consumed_per_split"]
            )
            for state in states
        ]
        merged["samples_consumed_per_split"] = [
            max(per_split)
            for per_split in zip(
                *(state["samples_consumed_per_split"] for state in states)
            )
        ]
        merged["positions_consumed_per_split"] = [
            max(per_split) for per_split in zip(*all_positions)
        ]
        return merged


class StreamingDataLoader(DataLoader):
    """A PyTorch DataLoader with consumer-committed dataset checkpoints.

    PyTorch workers prefetch batches ahead of the trainer, so worker-local
    producer progress is not a safe checkpoint.  This loader carries a state
    snapshot alongside every internal batch and applies it to the parent
    [StreamingDataset][lancedb.streaming.StreamingDataset] only when that batch
    is returned by ``next()``.
    The trainer receives the same collated batch it would receive from a
    standard ``torch.utils.data.DataLoader``.

    With more than one worker, row-mode ``state_dict()`` is available only at
    complete logical step boundaries, when every split assigned to the rank has
    the same consumed-sample count. Packed checkpoints require equal emitted-block
    counts across the rank's splits for any worker count. If batch collation
    raises, checkpointing remains invalid for that dataset instance; restore the
    last valid checkpoint into a fresh dataset before continuing.
    Only one active iterator may own a dataset at a time, including when worker
    processes are used. Exhausting or explicitly shutting down the iterator
    releases that ownership. ``drop_last=True`` is not supported because worker
    replicas discard incomplete tails independently, which cannot produce a
    topology-independent checkpoint.

    To train for several epochs with one loader, call
    [set_epoch][lancedb.streaming.StreamingDataLoader.set_epoch] before each one.
    Iterating again without it continues from the last batch returned, so a
    finished epoch yields nothing. With ``persistent_workers=True`` the worker
    processes keep running between epochs, with their open tables and caches.
    Each iteration sends them the row order and position to read from, so the
    batches and checkpoints are the same as with new workers. After an error, the
    next iteration starts new workers.

    Parameters are the same as ``torch.utils.data.DataLoader`` except that
    ``dataset`` must be a
    [StreamingDataset][lancedb.streaming.StreamingDataset].
    Subclasses that override ``StreamingDataset.__iter__`` are not supported
    because the custom iterator cannot provide the exact per-yield checkpoint
    snapshots required by this loader.

    When ``num_workers > 0`` and ``multiprocessing_context`` is omitted or
    ``None``, workers default to the ``forkserver`` start method when the
    platform provides it, and to ``spawn`` otherwise. Explicit start-method
    names and context objects are used unchanged. With ``num_workers == 0``,
    no context is selected, leaving PyTorch's single-process behavior intact.
    Callbacks and worker state must be picklable under the selected start
    method, following PyTorch's DataLoader rules.

    Examples
    --------
    >>> # dataset = StreamingDataset(table, num_splits=2)
    >>> # loader = StreamingDataLoader(dataset, batch_size=8, num_workers=2)
    >>> # batch = next(iter(loader))
    >>> # checkpoint = dataset.state_dict()
    """

    def __init__(self, dataset: StreamingDataset, *args, **kwargs):
        if not isinstance(dataset, StreamingDataset):
            raise TypeError("StreamingDataLoader requires a StreamingDataset")
        if type(dataset).__iter__ is not StreamingDataset.__iter__:
            raise TypeError(
                "StreamingDataLoader does not support StreamingDataset subclasses "
                "that override __iter__ because they cannot provide exact "
                "per-yield checkpoint state"
            )
        if kwargs.get("in_order", True) is False:
            raise ValueError(
                "StreamingDataLoader requires in_order=True for deterministic "
                "consumer checkpoints"
            )
        self._streaming_dataset = dataset
        super().__init__(_StreamingDatasetAdapter(dataset), *args, **kwargs)
        # Fill the default only after DataLoader has handled an explicit context;
        # num_workers=0 keeps whatever PyTorch decided.
        if self.num_workers > 0 and self.multiprocessing_context is None:
            self.multiprocessing_context = _default_worker_start_method()
        if self.drop_last:
            raise ValueError(
                "StreamingDataLoader does not support drop_last=True because "
                "discarded worker tails cannot be checkpointed "
                "topology-independently"
            )
        self.collate_fn = _CheckpointCollate(self.collate_fn)
        self._assignment_dir: Optional[tempfile.TemporaryDirectory] = None
        self._worker_table_version: Optional[int] = None

    def set_epoch(self, epoch: int) -> None:
        """Move the dataset to the start of ``epoch``.

        The next iteration yields the same batches as a new
        [StreamingDataset][lancedb.streaming.StreamingDataset] created with this
        ``epoch`` on the same table version. Rows added to the table since the
        dataset was created are not read. If ``permutation_table`` or
        ``split_strategy`` defines the row order, every epoch has the same order.

        Setting the current epoch does nothing, so a training loop can call this
        before every epoch, including the one it resumes from a checkpoint.
        Rows left over from the previous epoch are skipped.

        To resume from a checkpoint, call ``set_epoch(state["epoch"])`` before
        ``dataset.load_state_dict(state)``, then start the loop at that epoch.

        Raises ``RuntimeError`` if an iterator is still running.

        Parameters
        ----------
        epoch:
            The epoch to read next, combined with the dataset's ``shuffle_seed``.

        Examples
        --------
        >>> # loader = StreamingDataLoader(
        >>> #     dataset, batch_size=8, num_workers=2, persistent_workers=True
        >>> # )
        >>> # for epoch in range(3):
        >>> #     loader.set_epoch(epoch)
        >>> #     for batch in loader:
        >>> #         train_step(batch)
        """
        self._streaming_dataset._start_epoch(epoch)

    def _prepare_persistent_workers(self) -> None:
        """Send running workers their next assignment, or get ready to start some."""
        dataset = self._streaming_dataset
        # Workers opened the tables for the version that they were started with.
        if self._worker_table_version != dataset._table_version:
            self._stop_persistent_workers()
        adapter = cast(_StreamingDatasetAdapter, self.dataset)
        if self._iterator is None:
            self._assignment_dir = tempfile.TemporaryDirectory(
                prefix="lancedb-workers-", ignore_cleanup_errors=True
            )
            self._worker_table_version = dataset._table_version
            adapter.assignments = _WorkerAssignments(self._assignment_dir.name)
        else:
            cast(_WorkerAssignments, adapter.assignments).publish(dataset)

    def _stop_persistent_workers(self) -> None:
        iterator, self._iterator = self._iterator, None
        if iterator is not None:
            iterator._shutdown_workers()

    def __iter__(self):
        dataset = self._streaming_dataset
        previous_lease = dataset._consumer_iterator_lease
        owner_token = None
        try:
            owner_token = dataset._acquire_consumer_iterator()
            dataset._refresh_rank()
            state = dataset._checkpoint_snapshot()
            packed = dataset._pack_sequences is not None
            if packed:
                blocks = state["blocks_emitted_per_split"]
                rank_blocks = [blocks[split] for split in dataset._rank_splits]
                if len(set(rank_blocks)) > 1:
                    raise RuntimeError(
                        "StreamingDataLoader cannot start from a partial packed "
                        "logical step; resume from a checkpoint whose splits "
                        "assigned to this rank have equal emitted-block counts"
                    )
            elif self.num_workers > 1:
                samples = state["samples_consumed_per_split"]
                rank_samples = [samples[split] for split in dataset._rank_splits]
                if len(set(rank_samples)) > 1:
                    raise RuntimeError(
                        "StreamingDataLoader cannot start multiple workers from a "
                        "partial logical step; resume from a checkpoint whose "
                        "splits assigned to this rank have equal consumed-sample "
                        "counts"
                    )
            dataset._reset_consumed_rows()
            if self.persistent_workers:
                try:
                    self._prepare_persistent_workers()
                    iterator = super().__iter__()
                except BaseException:
                    self._stop_persistent_workers()
                    raise
            else:
                iterator = super().__iter__()
            return _ConsumerCommitIterator(
                iterator,
                dataset,
                owner_token=owner_token,
                require_uniform=self.num_workers > 1 or packed,
                persistent_loader=self if self.persistent_workers else None,
            )
        except BaseException:
            if owner_token is not None:
                dataset._release_consumer_iterator(owner_token)
            else:
                dataset._release_consumer_iterator_after_failed_acquire(previous_lease)
            raise

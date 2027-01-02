# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Serializable references to versioned LanceDB training inputs."""

from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast
from urllib.parse import urlsplit, urlunsplit
from urllib.request import url2pathname

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .._table_snapshot import _embedded_generation, _query_snapshot_metadata
from ..background_loop import LOOP
from ..permutation import Permutation
from ..remote.db import RemoteDBConnection
from ..remote.table import RemoteTable
from ..schema import blob_v2_column_paths
from ..table import LanceTable, Table

if TYPE_CHECKING:
    import pyarrow as pa

    from ..db import DBConnection
    from ..streaming import StreamingDataset


_FUNCTION_BINDINGS = b"lancedb::function_bindings"
_BINDING_ID = b"computed_column.function.binding_id"
_OUTPUT_ORDINAL = b"computed_column.function.output_ordinal"
_PRODUCER_VERSIONS = b"computed_refresh.producer_versions"
_ASSIGNMENT_ORDINAL = 2**32 - 1
_MAIN = "main"
_UNSAFE_TAG_FRAGMENT = re.compile(r"(?:[^A-Za-z0-9._-]+|\.{2,})+")

_MAX_U64 = 2**64 - 1
_Version = Annotated[int, Field(strict=True, gt=0, le=_MAX_U64)]
_RowOffset = Annotated[int, Field(strict=True, ge=0, le=_MAX_U64)]
_Selection = tuple[str, ...] | tuple[tuple[str, str], ...]


def _json(value: Any) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def _public_uri(uri: str) -> str:
    if "://" not in uri:
        return os.path.realpath(uri)
    parts = urlsplit(uri)
    authority = parts.netloc.rsplit("@", 1)[-1]
    if parts.scheme == "file" and authority in ("", "localhost"):
        return os.path.realpath(url2pathname(parts.path))
    if parts.scheme == "memory":
        raise ValueError(
            "A TableRef requires persisted tables; memory:// cannot be reopened"
        )
    return urlunsplit((parts.scheme, authority, parts.path.rstrip("/"), "", ""))


def _remote_location(
    db_url: str, host_override: str | None, region: str | None
) -> dict[str, str]:
    if host_override:
        endpoint = (
            host_override if "://" in host_override else f"https://{host_override}"
        )
        return {"uri": _public_uri(db_url), "endpoint": _public_uri(endpoint)}
    location = {"uri": _public_uri(db_url)}
    if region:
        location["region"] = region
    return location


def _db_location(db: DBConnection) -> dict[str, str]:
    if isinstance(db, RemoteDBConnection):
        return _remote_location(db.db_url, db.host_override, db.region)
    return {"uri": _public_uri(db.uri)}


def _table_location(table: Table) -> dict[str, str]:
    if isinstance(table, LanceTable):
        location = _db_location(table._conn)
        # Namespace connections report the implementation, e.g. namespace://dir,
        # as their URI. The table location identifies the actual data in that case.
        if location["uri"].startswith("namespace://"):
            location["table_uri"] = _public_uri(table.uri)
        return location
    if isinstance(table, RemoteTable):
        state = table._connection_state
        db = getattr(state, "__self__", None)
        if isinstance(db, RemoteDBConnection):
            return _db_location(db)
        if isinstance(state, str):
            # Read only the location fields from the connection state of an
            # unpickled handle. The serialized credentials never enter the ref.
            state = json.loads(state)
            return _remote_location(
                state["db_url"], state.get("host_override"), state.get("region")
            )
        return {"uri": _public_uri(f"db://{table.db_name}")}
    raise TypeError(f"Unsupported Table type: {type(table).__name__}")


class _Coordinates(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    uri: str
    endpoint: str | None = None
    region: str | None = None
    table_uri: str | None = None
    namespace: tuple[str, ...] = ()
    name: str
    branch: str = _MAIN
    version: _Version
    snapshot_identity: Annotated[str, Field(min_length=1)]

    @field_validator("uri", "endpoint", "table_uri")
    @classmethod
    def _normalize_uri(cls, value: str | None) -> str | None:
        return _public_uri(value) if value is not None else None

    def open(self, db: DBConnection) -> Table:
        location = self.model_dump(
            include={"uri", "endpoint", "region"}, exclude_none=True
        )
        if _db_location(db) != location:
            raise ValueError(
                f"The connection does not match the TableRef for {self.name!r}"
            )
        table = db.open_table(
            self.name,
            namespace_path=list(self.namespace),
            branch=None if self.branch == _MAIN else self.branch,
            version=self.version,
        )
        if self.table_uri is not None and (
            not isinstance(table, LanceTable)
            or _public_uri(table.uri) != self.table_uri
        ):
            raise ValueError(
                f"The opened table does not match the location for {self.name!r}"
            )
        self.verify_snapshot(table)
        return table

    def verify_snapshot(self, table: Table) -> None:
        if (table.current_branch() or _MAIN) != self.branch or (
            _snapshot_identity(table, self.version) != self.snapshot_identity
        ):
            raise ValueError(
                f"TableRef snapshot identity mismatch for {self.name!r} "
                f"on branch {self.branch!r} at version {self.version}; "
                "the recorded snapshot may have been replaced"
            )


class _PermutationCoordinates(_Coordinates):
    split: _RowOffset | None = None


class _StreamingOptions(BaseModel):
    model_config = _Coordinates.model_config

    num_splits: _Version
    rank: _RowOffset = 0
    world_size: _Version = 1
    shuffle: bool | None = None
    shuffle_seed: int | None = None
    epoch: int | None = None
    shuffle_clump_size: _Version | None = None
    block_size: _Version | None = None
    max_shuffle_distance: _RowOffset | None = None
    reshuffle_blocks_per_epoch: bool | None = None
    reshuffle_splits_per_epoch: bool | None = None
    split_ranks: tuple[_RowOffset, ...] | None = None


class _Spec(_Coordinates):
    kind: Literal["table", "permutation", "streaming"]
    permutation: _PermutationCoordinates | None = None
    selection: _Selection | None = None
    filter: str | None = None
    offset: _RowOffset | None = None
    limit: _RowOffset | None = None
    streaming: _StreamingOptions | None = None

    @model_validator(mode="after")
    def _check_source(self) -> _Spec:
        if self.kind == "table":
            if any(
                value is not None
                for value in (
                    self.permutation,
                    self.selection,
                    self.filter,
                    self.offset,
                    self.limit,
                    self.streaming,
                )
            ):
                raise ValueError("A table ref accepts only table coordinates")
        elif self.kind == "permutation":
            if self.filter is not None or self.streaming is not None:
                raise ValueError(
                    "A permutation ref cannot include filter or streaming options"
                )
            if self.permutation is not None and self.permutation.split is None:
                raise ValueError("A persisted permutation ref requires a split")
        else:
            self._check_streaming_source()
        if self.selection is not None:
            names = {
                column if isinstance(column, str) else column[0]
                for column in self.selection
            }
            if len(names) != len(self.selection):
                raise ValueError("Selection aliases must be unique")
        return self

    def _check_streaming_source(self) -> None:
        options = self.streaming
        if options is None:
            raise ValueError(
                "Streaming options are required for a StreamingDataset ref"
            )
        if self.offset is not None or self.limit is not None:
            raise ValueError("A StreamingDataset ref cannot include offset or limit")
        if self.permutation is not None:
            plan_options = options.model_dump(
                exclude_none=True,
                exclude={"num_splits", "rank", "world_size", "split_ranks"},
            )
            if (
                self.permutation.split is not None
                or self.filter is not None
                or plan_options
            ):
                raise ValueError(
                    "A persisted streaming plan defines the filter, shuffle and splits"
                )
            return
        if options.shuffle is None:
            raise ValueError(
                "A built-in streaming plan requires an explicit shuffle setting"
            )
        block_options = (
            options.max_shuffle_distance,
            options.reshuffle_blocks_per_epoch,
        )
        if options.block_size is None and any(
            value is not None for value in block_options
        ):
            raise ValueError("Block shuffle options require block_size")
        if options.block_size is not None and options.shuffle_clump_size is not None:
            raise ValueError("A block plan cannot include shuffle_clump_size")
        if (
            options.block_size is not None
            and options.reshuffle_splits_per_epoch is not None
        ):
            raise ValueError("A block plan cannot include reshuffle_splits_per_epoch")
        if not options.shuffle and any(
            value is not None
            for value in (
                options.shuffle_seed,
                options.epoch,
                options.shuffle_clump_size,
                options.reshuffle_splits_per_epoch,
                *block_options,
            )
        ):
            raise ValueError("Shuffle options require shuffle=True")


def _snapshot(
    table: Table, version: int | None = None, branch: str | None = None
) -> Table:
    if isinstance(table, LanceTable):
        pinned = table._pin_current_snapshot()
        if version is None or (
            pinned.version == version
            and (pinned.current_branch() or _MAIN) == (branch or _MAIN)
        ):
            return pinned
    if version is not None:
        return table.branches.checkout(branch or _MAIN, version)
    if isinstance(table, RemoteTable):
        pinned = LOOP.run(table._table._checkout_current())
        return table._wrap_branch_handle(pinned, LOOP.run(pinned.version()))
    raise TypeError(f"Unsupported Table type: {type(table).__name__}")


def _snapshot_identity(table: Table, version: int) -> str:
    """Identify a persisted snapshot using the handle that will read it."""
    if isinstance(table, LanceTable):
        generation = _embedded_generation(table, version)
        if generation is None:
            raise NotImplementedError(
                f"TableRef requires an immutable snapshot identity for {table.name!r}; "
                "the Embedded manifest has no commit UUID for the requested version"
            )
        return generation
    if isinstance(table, RemoteTable):
        # The response binds the version and commit identity to one snapshot.
        # Keep the default projection because Lance scans need a physical column.
        query = table.search().where("false").limit(1)
        with query.to_batches() as reader:
            query_version, identity = _query_snapshot_metadata(reader.schema)
        if query_version != version or identity is None:
            raise NotImplementedError(
                f"TableRef requires an immutable snapshot identity for {table.name!r}; "
                "the Enterprise server must return matching x-lancedb-query-version "
                "and x-lancedb-query-snapshot headers for the requested version"
            )
        return identity
    raise TypeError(f"Unsupported Table type: {type(table).__name__}")


def _coordinates(table: Table) -> dict[str, Any]:
    version = table.version
    return {
        **_table_location(table),
        "namespace": table.namespace,
        "name": table.name,
        "branch": table.current_branch() or _MAIN,
        "version": version,
        "snapshot_identity": _snapshot_identity(table, version),
    }


def _is_tag_safe_branch(branch: str) -> bool:
    return (
        bool(branch)
        and ".." not in branch
        and all(ch.isalnum() or ch in "._-" for ch in branch)
    )


def _default_pin_tag(branch: str, version: int) -> str:
    if _is_tag_safe_branch(branch):
        return f"_pin-{branch}-v{version}"
    sanitized = _UNSAFE_TAG_FRAGMENT.sub("-", branch).strip("-.")[:64].rstrip("-.")
    digest = hashlib.sha256(branch.encode("utf-8")).hexdigest()[:12]
    prefix = f"{sanitized}-{digest}" if sanitized else digest
    return f"_pin_b-{prefix}-v{version}"


def _pin_version(table: Table, coords: _Coordinates, pin: bool | str) -> str:
    tag = _default_pin_tag(coords.branch, coords.version) if pin is True else pin
    assert isinstance(tag, str)
    tags = table.tags
    existing = tags.list().get(tag)
    create_error = None
    if existing is None:
        try:
            tags.create(tag, coords.version)
        except Exception as exc:
            # A concurrent create or a lost response can still leave a valid pin.
            try:
                existing = tags.list().get(tag)
            except Exception:
                raise exc from None
            if existing is None:
                raise
            create_error = exc
    try:
        if existing is None or existing["version"] == coords.version:
            # Tags.list() exposes version numbers but omits their branches.
            # Resolve the tag on an independent handle to check both.
            tagged = _snapshot(table)
            tagged.checkout(tag)
            if (tagged.current_branch() or _MAIN, tagged.version) == (
                coords.branch,
                coords.version,
            ):
                coords.verify_snapshot(tagged)
                return tag
        raise ValueError(
            f"Tag {tag!r} already names a different table version or branch"
        )
    except Exception as exc:
        if create_error is not None:
            raise exc from create_error
        raise


def _function_ref(ref: dict[str, Any]) -> dict[str, Any]:
    result = {
        key: ref[key] for key in ("name", "object_id", "version", "manifest_digest")
    }
    location = ref["location"]
    result["location"] = _public_uri(location) if "://" in location else location
    if ref.get("namespace_path"):
        result["namespace_path"] = ref["namespace_path"]
    return result


def _function_columns(schema: pa.Schema) -> dict[str, Any]:
    metadata = schema.metadata or {}
    envelope = json.loads(metadata.get(_FUNCTION_BINDINGS, b'{"bindings":[]}'))
    bindings = {binding["binding_id"]: binding for binding in envelope["bindings"]}
    columns = {}
    for field in schema:
        field_metadata = field.metadata or {}
        if _BINDING_ID not in field_metadata:
            continue
        ordinal = int(field_metadata[_OUTPUT_ORDINAL])
        if ordinal == _ASSIGNMENT_ORDINAL:
            continue
        binding_id = field_metadata[_BINDING_ID].decode("utf-8")
        binding = {"binding_id": binding_id, "output_ordinal": ordinal}
        if binding_id in bindings:
            binding["function"] = _function_ref(bindings[binding_id]["function"])
        column: dict[str, Any] = {"binding": binding}
        if _PRODUCER_VERSIONS in field_metadata:
            producers = json.loads(field_metadata[_PRODUCER_VERSIONS])
            if not isinstance(producers, list):
                raise ValueError(f"Expected a producer version list for {field.name!r}")
            column["producer_versions"] = [_function_ref(ref) for ref in producers]
        columns[field.name] = column
    return columns


def _selection(columns: list[str] | dict[str, str] | None) -> _Selection | None:
    if columns is None:
        return None
    if isinstance(columns, dict):
        return tuple(columns.items())
    return tuple(columns)


def _columns(selection: _Selection | None) -> list[str] | dict[str, str] | None:
    if selection is None:
        return None
    if not selection or isinstance(selection[0], str):
        return list(cast(tuple[str, ...], selection))
    return dict(cast(tuple[tuple[str, str], ...], selection))


def _plan_base_pin(plan: Table) -> tuple[str, int]:
    metadata = plan.schema.metadata or {}
    version = metadata.get(b"base_version")
    if version is None:
        raise ValueError(
            "The persisted permutation plan does not record a base version. "
            "Rebuild and persist the plan to create a TableRef."
        )
    branch = metadata.get(b"base_branch", b"").decode("utf-8") or _MAIN
    return branch, int(version)


def _capture_permutation(source: Permutation) -> tuple[_Spec, Table, int, Table | None]:
    plan = source.permutation_table
    coordinates = None
    if plan is None:
        base = _snapshot(source.base_table)
        available = base.count_rows()
    else:
        _table_location(plan)
        plan = _snapshot(plan)
        branch, version = _plan_base_pin(plan)
        base = _snapshot(source.base_table, version, branch)
        coordinates = _PermutationCoordinates(**_coordinates(plan), split=source.split)
        available = plan.count_rows(f"split_id = {source.split}")
    count = available - (source.offset or 0)
    if count < 0 or (source.limit is not None and count < source.limit):
        raise ValueError("The permutation slice exceeds the captured table snapshot")
    if source.limit is not None:
        count = source.limit
    if plan is None and count != source.num_rows:
        raise ValueError(
            "The identity permutation row count differs from the captured table "
            "snapshot. Rebuild the permutation before creating a TableRef."
        )
    spec = _Spec(
        **_coordinates(base),
        kind="permutation",
        permutation=coordinates,
        selection=_selection(source.selection),
        offset=source.offset,
        limit=source.limit,
    )
    return spec, base, count, plan


def _capture_streaming(
    source: StreamingDataset,
) -> tuple[_Spec, Table, int, Table | None]:
    source._refresh_rank()
    plan = source._perm_table
    coordinates = None
    options = _StreamingOptions(
        num_splits=source._num_splits,
        rank=source._rank,
        world_size=source._world_size,
        split_ranks=source._split_ranks,
    )
    if source._uses_external_plan or source._uses_split_strategy:
        # A custom plan cannot be reconstructed from a seed. Keep its exact
        # version in shared storage, just as when capturing a Permutation.
        assert plan is not None
        _table_location(plan)
        plan = _snapshot(plan)
        if _plan_base_pin(plan) != (
            source._table_branch or _MAIN,
            source._table_version,
        ):
            raise ValueError(
                "The StreamingDataset base snapshot differs from its permutation plan"
            )
        coordinates = _PermutationCoordinates(**_coordinates(plan))
    else:
        options = _StreamingOptions(
            **options.model_dump(exclude_none=True),
            shuffle=source._shuffle,
            shuffle_seed=source._shuffle_seed if source._shuffle else None,
            epoch=source._epoch if source._shuffle else None,
            shuffle_clump_size=(
                source._shuffle_clump_size
                if source._shuffle and source._block_size is None
                else None
            ),
            block_size=source._block_size,
            max_shuffle_distance=(
                getattr(source, "_max_shuffle_distance", None)
                if source._shuffle
                else None
            ),
            reshuffle_blocks_per_epoch=(
                getattr(source, "_reshuffle_blocks_per_epoch", None)
                if source._shuffle
                else None
            ),
            # Recorded only when set, so other refs keep their digest.
            reshuffle_splits_per_epoch=(
                None if source._reshuffle_splits_per_epoch else False
            ),
        )
    if plan is None:
        count = source._num_rows // source._num_splits * len(source._rank_splits)
    else:
        split_ids = ", ".join(map(str, source._rank_splits))
        count = plan.count_rows(f"split_id IN ({split_ids})")
    base = _snapshot(source._table, source._table_version, source._table_branch)
    spec = _Spec(
        **_coordinates(base),
        kind="streaming",
        permutation=coordinates,
        selection=_selection(source._columns),
        filter=source._filter if coordinates is None else None,
        streaming=options,
    )
    return spec, base, count, plan if coordinates is not None else None


@dataclass(frozen=True)
class TableRef:
    """A portable reference to a versioned LanceDB training input.

    Use [from_source][lancedb.integrations.TableRef.from_source] to capture a
    Table, Permutation, or StreamingDataset, or
    [from_dict][lancedb.integrations.TableRef.from_dict] to read a saved ref.
    Supply authenticated connections when opening a ref. A ref carries no
    connection credentials and never copies table data. The base table and
    any persisted permutation must expose an immutable snapshot identity.
    Embedded manifests provide a commit UUID. Enterprise servers must report
    authoritative snapshot headers for queries at the requested version.

    Examples
    --------
    ```python
    from lancedb.integrations import TableRef

    ref = TableRef.from_source(db.open_table("training"), pin=True)
    payload = ref.to_dict()
    training = TableRef.from_dict(payload).open_table(db=db)
    ```
    """

    _spec: _Spec
    _retention_json: str
    _provenance_json: str

    @classmethod
    def from_source(
        cls, source: Table | Permutation | StreamingDataset, *, pin: bool | str = False
    ) -> TableRef:
        """Capture one immutable snapshot of the source and its selection.

        ``pin=True`` tags each referenced table version using
        ``_pin-{branch}-v{version}`` when ``branch`` is already tag-safe
        (alphanumeric characters plus ``.``, ``-``, and ``_``, without
        ``..``), and otherwise uses
        ``_pin_b-{sanitized}-{sha256}-v{version}`` so sanitized branch pin
        tags cannot collide with tag-safe branch names. A string selects a
        tag name. An existing tag is reused when it points to the same branch
        and version. By default, ordinary table retention applies.

        A Permutation ref captures its projection and slice. Any Python
        transforms and output formatting remain with the caller. Persisted
        plans must record the base version they were built against.

        A StreamingDataset ref describes the selected rows and their logical
        split order for that rank, starting at the beginning of the epoch.
        Checkpoints, Python transforms, packing, and DataLoader worker state
        belong to the training application. Custom permutation plans must
        already be persisted. Built-in plans are regenerated from their
        recorded parameters and base table version.
        """
        if not isinstance(pin, (bool, str)) or pin == "":
            raise ValueError("pin must be a bool or a non-empty tag name")
        if isinstance(source, Table):
            _table_location(source)
            table = _snapshot(source)
            spec = _Spec(**_coordinates(table), kind="table")
            count = table.count_rows()
            plan = None
        elif isinstance(source, Permutation):
            _table_location(source.base_table)
            spec, table, count, plan = _capture_permutation(source)
        else:
            try:
                from ..streaming import StreamingDataset
            except ModuleNotFoundError as exc:
                if exc.name != "torch":
                    raise
                raise TypeError(
                    "Expected a Table, Permutation, or StreamingDataset"
                ) from exc
            if not isinstance(source, StreamingDataset):
                raise TypeError("Expected a Table, Permutation, or StreamingDataset")
            _table_location(source._table)
            spec, table, count, plan = _capture_streaming(source)

        schema = table.schema
        provenance = {
            "num_rows": count,
            "function_columns": _function_columns(schema),
            "may_reference_external_blobs": bool(blob_v2_column_paths(schema)),
        }
        retention = {}
        if pin:
            retention["tag"] = _pin_version(table, spec, pin)
            if plan is not None and spec.permutation is not None:
                retention["permutation_tag"] = _pin_version(plan, spec.permutation, pin)
        return cls(spec, _json(retention), _json(provenance))

    @property
    def spec(self) -> dict[str, Any]:
        """Copy of the coordinates, snapshot identity, and selection."""
        return self._spec.model_dump(mode="json", exclude_none=True)

    @property
    def digest(self) -> str:
        """Hex SHA-256 of the normalized spec as compact, sorted-key UTF-8 JSON."""
        return hashlib.sha256(_json(self.spec).encode("utf-8")).hexdigest()

    @property
    def retention(self) -> dict[str, Any]:
        """Copy of the recorded retention tags."""
        return json.loads(self._retention_json)

    @property
    def provenance(self) -> dict[str, Any]:
        """Copy of row counts and Function and blob provenance.

        Per-column ``producer_versions`` lists a conservative set of Function
        version references. A missing key means the table version did not
        record the set. A blob v2 column may refer to external bytes whose
        contents can change independently of the table version.
        """
        return json.loads(self._provenance_json)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable copy of the spec, observations, and digest."""
        return {
            "spec": self.spec,
            "retention": self.retention,
            "provenance": self.provenance,
            "digest": self.digest,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> TableRef:
        """Load a ref with snapshot identities and verify its spec digest."""
        retention = value["retention"]
        provenance = value["provenance"]
        if not isinstance(retention, dict) or not isinstance(provenance, dict):
            raise ValueError("TableRef retention and provenance must be JSON objects")
        ref = cls(
            _Spec.model_validate(value["spec"]), _json(retention), _json(provenance)
        )
        if value.get("digest") != ref.digest:
            raise ValueError("TableRef digest does not match its spec")
        return ref

    def open_table(self, *, db: DBConnection) -> Table:
        """Open the pinned base table, with its full schema and all rows."""
        return self._spec.open(db)

    def _open_plan(
        self, db: DBConnection, permutation_db: DBConnection | None
    ) -> Table | None:
        if self._spec.permutation is None:
            return None
        plan = self._spec.permutation.open(
            db if permutation_db is None else permutation_db
        )
        if _plan_base_pin(plan) != (self._spec.branch, self._spec.version):
            raise ValueError(
                "The TableRef base version differs from the permutation plan"
            )
        return plan

    def open_permutation(
        self, *, db: DBConnection, permutation_db: DBConnection | None = None
    ) -> Permutation:
        """Reopen the referenced permutation with its projection and slice.

        Supply ``permutation_db`` when the plan is stored in a different
        database. For example, the base table can be in LanceDB Enterprise
        and the plan in an Embedded database on shared object storage.
        """
        if self._spec.kind != "permutation":
            raise ValueError("This TableRef does not describe a Permutation")
        base = self.open_table(db=db)
        plan = self._open_plan(db, permutation_db)
        split = (
            self._spec.permutation.split if self._spec.permutation is not None else None
        )
        permutation = Permutation.from_tables(base, plan, split)
        columns = _columns(self._spec.selection)
        if columns is not None:
            permutation = permutation.select_columns(columns)
        if self._spec.offset is not None:
            permutation = permutation.with_skip(self._spec.offset)
        if self._spec.limit is not None:
            permutation = permutation.with_take(self._spec.limit)
        return permutation

    def _open_streaming(
        self, *, db: DBConnection, permutation_db: DBConnection | None
    ) -> StreamingDataset:
        from ..streaming import StreamingDataset

        options = self._spec.streaming
        assert options is not None
        plan = self._open_plan(db, permutation_db)
        return StreamingDataset(
            self.open_table(db=db),
            permutation_table=plan,
            columns=_columns(self._spec.selection),
            filter=self._spec.filter,
            **options.model_dump(exclude_none=True),
        )

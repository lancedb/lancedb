# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


"""Schema helpers for Lance column types."""

import ctypes
import importlib
import operator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Iterable, NamedTuple, Optional

import numpy as np
import pyarrow as pa
import pyarrow.ipc

from .util import _format_field_path

if TYPE_CHECKING:
    from lance.blob import BlobType as BlobType

_BLOB_EXTENSION_NAME = "lance.blob.v2"
_BLOB_V1_KEY = "lance-encoding:blob"
_ARROW_EXT_NAME_KEY = "ARROW:extension:name"
_MAX_RUST_USIZE = ctypes.c_size_t(-1).value
_BLOB_V2_STORAGE_TYPE = pa.struct(
    [
        pa.field("data", pa.large_binary(), nullable=True),
        pa.field("uri", pa.utf8(), nullable=True),
        pa.field("position", pa.uint64(), nullable=True),
        pa.field("size", pa.uint64(), nullable=True),
    ]
)
_resolved_blob_type = None
_INT32_MAX = 0x7FFF_FFFF
_UINT32_MAX = 0xFFFF_FFFF
_UINT64_MAX = 0xFFFF_FFFF_FFFF_FFFF


def _validate_nullable(value, name: str = "nullable") -> bool:
    if not isinstance(value, (bool, np.bool_)):
        raise TypeError(f"{name} must be a bool, got {type(value).__name__}")
    return bool(value)


@dataclass(frozen=True)
class BasePath:
    """A storage base registered on a table.

    Use ``initial_bases`` on [create_table][lancedb.db.DBConnection.create_table]
    or [add_bases][lancedb.table.Table.add_bases] to register a prefix for
    external blob URIs. Descriptors under a registered non-root prefix store
    paths relative to that prefix.

    This is a lightweight stand-in for ``lance.DatasetBasePath`` that does
    not require pylance. Both classes and equivalent dictionaries are accepted.

    Parameters
    ----------
    path:
        Full URI of the base (for example ``s3://bucket/prefix`` or a
        ``file://`` URI). A blob URI under this prefix is stored relative to
        it.
    name:
        Optional human-readable name for the base.
    is_dataset_root:
        Whether the base uses the dataset-root layout. Defaults to ``False``.
        Use ``False`` to register a prefix for external blob URIs.
    id:
        Base ID used by scoped storage options such as ``base_<id>.region``.
        ``None`` lets Lance assign a non-zero ID. ``0`` is reserved for
        absolute (unregistered) URIs and is rejected.

        When supplying IDs for multiple bases, use distinct explicit non-zero
        IDs. The pinned Lance release can collide when one base uses automatic
        allocation and another supplies an explicit ID; the create fails, the
        table name can remain listed but unopenable, and retrying with distinct
        explicit IDs succeeds. Automatic allocation for every base is
        supported. Bases listed from a snapshot can report zero when the
        manifest uses it for a data-file base, such as a shallow clone root.
    """

    path: str
    name: Optional[str] = None
    is_dataset_root: bool = False
    id: Optional[int] = None

    def __post_init__(self) -> None:
        if not isinstance(self.path, str):
            raise TypeError(f"path must be a string, got {type(self.path).__name__}")
        if not self.path:
            raise ValueError("path must not be empty")
        if self.name is not None and not isinstance(self.name, str):
            raise TypeError(f"name must be a string, got {type(self.name).__name__}")
        if not isinstance(self.is_dataset_root, bool):
            raise TypeError(
                "is_dataset_root must be a bool, got "
                f"{type(self.is_dataset_root).__name__}"
            )
        if self.id is None:
            return
        if isinstance(self.id, bool) or not isinstance(self.id, int):
            raise TypeError(f"id must be an int or None, got {type(self.id).__name__}")
        if self.id == 0:
            raise ValueError(
                "id=0 is reserved for unregistered blob URIs; "
                "pass id=None to let Lance assign an ID"
            )
        if self.id < 0:
            raise ValueError("id must be a positive integer")
        if self.id > _UINT32_MAX:
            raise ValueError("id must fit in a 32-bit unsigned integer")

    @classmethod
    def _from_manifest(
        cls, path: str, name: Optional[str], is_dataset_root: bool, id: int
    ) -> "BasePath":
        base = cls(path, name, is_dataset_root, id or None)
        if id == 0:
            # Snapshot metadata can contain base ID zero for data files.
            # Registration reserves zero, so the public constructor rejects it.
            object.__setattr__(base, "id", id)
        return base


class _FallbackBlobType(pa.ExtensionType):
    """lance.blob.v2 extension type used when pylance is not installed."""

    def __init__(self, storage_type: pa.DataType = _BLOB_V2_STORAGE_TYPE) -> None:
        pa.ExtensionType.__init__(self, storage_type, _BLOB_EXTENSION_NAME)

    def __arrow_ext_serialize__(self) -> bytes:
        return b""

    @classmethod
    def __arrow_ext_deserialize__(
        cls, storage_type: pa.DataType, serialized: bytes
    ) -> "_FallbackBlobType":
        return cls(storage_type)

    def __reduce__(self):
        return type(self).__arrow_ext_deserialize__, (
            self.storage_type,
            self.__arrow_ext_serialize__(),
        )


def _metadata_value(metadata: dict, key: str):
    return metadata.get(key.encode()) or metadata.get(key)


def _field_extension_name(field: pa.Field) -> Optional[str]:
    extension_name = getattr(field.type, "extension_name", None)
    if extension_name is not None:
        return extension_name

    extension_name = _metadata_value(field.metadata or {}, _ARROW_EXT_NAME_KEY)
    if isinstance(extension_name, bytes):
        return extension_name.decode()
    return extension_name


def _is_json_field(field: pa.Field) -> bool:
    return _field_extension_name(field) in ("arrow.json", "lance.json")


def _metadata_marks_blob_v2(metadata: dict) -> bool:
    if not metadata:
        return False

    extension_name = _metadata_value(metadata, _ARROW_EXT_NAME_KEY)
    return extension_name in (_BLOB_EXTENSION_NAME, _BLOB_EXTENSION_NAME.encode())


def _metadata_marks_legacy_blob(metadata: dict) -> bool:
    if not metadata:
        return False

    return _metadata_value(metadata, _BLOB_V1_KEY) in ("true", b"true")


def is_blob_v2_field(field: pa.Field) -> bool:
    """Return True if `field` declares a blob v2 extension column."""
    field_type = field.type
    if (
        isinstance(field_type, pa.ExtensionType)
        and field_type.extension_name == _BLOB_EXTENSION_NAME
    ):
        return True
    return _metadata_marks_blob_v2(field.metadata or {})


def is_blob_like_field(field: pa.Field) -> bool:
    """Blob detection for ``to_pandas(blob_mode=...)`` and scanner paths only.

    Matches v2 extension fields on table schema, legacy ``lance-encoding:blob``
    storage columns, and v2 query descriptor fields (the engine tags those with
    the same metadata). Not used for fetch or auto ``_rowid``.
    """
    return is_blob_v2_field(field) or _metadata_marks_legacy_blob(field.metadata or {})


class _SchemaBlobPaths(NamedTuple):
    """Blob field paths of one schema, each with whether a list contains it."""

    # (path, has_list_ancestor) for is_blob_like_field
    blob_like: tuple[tuple[str, bool], ...]
    # (path, has_list_ancestor) for is_blob_v2_field
    blob_v2: tuple[tuple[str, bool], ...]
    # (path, has_list_ancestor) for v2 fields still missing their extension type
    unrestored_v2: tuple[tuple[str, bool], ...]


_NO_BLOB_PATHS = _SchemaBlobPaths((), (), ())

# Blob paths of recently seen schemas, keyed by object identity. One query
# reads the blob layout of the same schema object several times (preparing the
# query, deciding on row ids, finalising the result). Each entry keeps its
# schema alive so the id cannot be reused while the entry exists, and
# ``pa.Schema`` is immutable, so a hit is always current.
_BLOB_PATHS_CACHE: dict[int, tuple[pa.Schema, _SchemaBlobPaths]] = {}
_BLOB_PATHS_CACHE_SIZE = 32
# A table returns a new schema object on every call, so a miss also compares
# against the most recent entries. The comparison includes field metadata at
# every nesting level, which is all the walk reads besides names and types.
_BLOB_PATHS_EQUALITY_PROBES = 4


def _walk_blob_paths(
    schema: Iterable[pa.Field], *, quote_paths: bool = False
) -> _SchemaBlobPaths:
    """Collect all three blob path lists in one pass over the schema.

    For each list, a matching field is recorded and not descended into, while
    other struct, list, and map fields are walked for nested matches.
    """
    blob_like: list[tuple[str, bool]] = []
    blob_v2: list[tuple[str, bool]] = []
    unrestored_v2: list[tuple[str, bool]] = []

    def walk(fields, prefix, has_list_ancestor, want_like, want_v2, want_unrestored):
        for field in fields:
            name = _format_field_path([field.name]) if quote_paths else field.name
            path = f"{prefix}.{name}" if prefix else name
            field_type = field.type
            metadata = field.metadata
            is_extension = isinstance(field_type, pa.ExtensionType)
            if metadata:
                v2_metadata = _metadata_marks_blob_v2(metadata)
                legacy_metadata = _metadata_marks_legacy_blob(metadata)
            else:
                v2_metadata = legacy_metadata = False
            is_v2 = (
                is_extension and field_type.extension_name == _BLOB_EXTENSION_NAME
            ) or v2_metadata
            is_like = is_v2 or legacy_metadata
            is_unrestored = not is_extension and v2_metadata
            entry = (path, has_list_ancestor)
            if want_like and is_like:
                blob_like.append(entry)
            if want_v2 and is_v2:
                blob_v2.append(entry)
            if want_unrestored and is_unrestored:
                unrestored_v2.append(entry)
            child_like = want_like and not is_like
            child_v2 = want_v2 and not is_v2
            child_unrestored = want_unrestored and not is_unrestored
            if not (child_like or child_v2 or child_unrestored):
                continue
            if pa.types.is_struct(field_type):
                walk(
                    field_type,
                    path,
                    has_list_ancestor,
                    child_like,
                    child_v2,
                    child_unrestored,
                )
            elif (
                pa.types.is_list(field_type)
                or pa.types.is_large_list(field_type)
                or pa.types.is_fixed_size_list(field_type)
            ):
                walk(
                    [field_type.value_field],
                    path,
                    True,
                    child_like,
                    child_v2,
                    child_unrestored,
                )
            elif pa.types.is_map(field_type):
                # Like list children, map entries have no single blob per
                # row, so they are not row-addressable.
                walk(
                    [field_type.key_field, field_type.item_field],
                    path,
                    True,
                    child_like,
                    child_v2,
                    child_unrestored,
                )

    walk(schema, "", False, True, True, True)
    if not (blob_like or blob_v2 or unrestored_v2):
        return _NO_BLOB_PATHS
    return _SchemaBlobPaths(tuple(blob_like), tuple(blob_v2), tuple(unrestored_v2))


def _remember_blob_paths(schema: pa.Schema, paths: _SchemaBlobPaths) -> None:
    cache = _BLOB_PATHS_CACHE
    while len(cache) >= _BLOB_PATHS_CACHE_SIZE:
        try:
            del cache[next(iter(cache))]
        except (KeyError, RuntimeError, StopIteration):
            # Another thread changed the cache; it only has to stay bounded.
            break
    cache[id(schema)] = (schema, paths)


def _equal_schema_blob_paths(schema: pa.Schema) -> Optional[_SchemaBlobPaths]:
    try:
        recent = list(_BLOB_PATHS_CACHE.values())[-_BLOB_PATHS_EQUALITY_PROBES:]
    except RuntimeError:
        # Another thread changed the cache while it was copied.
        return None
    for other, paths in reversed(recent):
        if other.equals(schema, check_metadata=True):
            return paths
    return None


def _schema_blob_paths(schema: pa.Schema) -> _SchemaBlobPaths:
    if not isinstance(schema, pa.Schema):
        return _walk_blob_paths(schema)
    cached = _BLOB_PATHS_CACHE.get(id(schema))
    if cached is not None and cached[0] is schema:
        return cached[1]
    paths = _equal_schema_blob_paths(schema)
    if paths is None:
        paths = _walk_blob_paths(schema)
    _remember_blob_paths(schema, paths)
    return paths


def blob_column_paths(schema: pa.Schema) -> list[str]:
    """Dotted paths of blob-like columns (v2 extension or legacy metadata)."""
    return [path for path, _ in _schema_blob_paths(schema).blob_like]


def blob_v2_column_paths(schema: pa.Schema) -> list[str]:
    return [path for path, _ in _schema_blob_paths(schema).blob_v2]


def row_addressable_blob_paths(
    schema: pa.Schema, *, quote_paths: bool = False
) -> list[str]:
    """Blob v1 and v2 paths with one blob addressable by table row id.

    Set ``quote_paths`` to quote field names that contain anything other than
    letters, digits and underscores.
    """
    paths = (
        _walk_blob_paths(schema, quote_paths=True)
        if quote_paths
        else _schema_blob_paths(schema)
    )
    return [
        path for path, has_list_ancestor in paths.blob_like if not has_list_ancestor
    ]


def row_addressable_blob_v2_paths(schema: pa.Schema) -> list[str]:
    """Blob v2 paths with one blob addressable by table row id.

    ``fetch_blobs`` and the descriptor row-id ride-along address one blob per
    row, so a blob inside a list or map container has no row-id slot and no
    fetch path. List-nested columns still store and query as raw descriptors;
    map-nested blobs are rejected by the pinned Lance release.
    """
    return [
        path
        for path, has_list_ancestor in _schema_blob_paths(schema).blob_v2
        if not has_list_ancestor
    ]


def struct_field_names(struct_type: pa.StructType) -> list[str]:
    """The field names of a struct type. PyArrow 16 has no ``StructType.names``."""
    return [field.name for field in struct_type]


def _type_contains_blob_v2(arrow_type: pa.DataType) -> bool:
    """Whether `arrow_type` is a blob v2 extension type or contains one."""
    if (
        isinstance(arrow_type, pa.ExtensionType)
        and arrow_type.extension_name == _BLOB_EXTENSION_NAME
    ):
        return True
    if pa.types.is_struct(arrow_type):
        return any(_type_contains_blob_v2(field.type) for field in arrow_type)
    if (
        pa.types.is_list(arrow_type)
        or pa.types.is_large_list(arrow_type)
        or pa.types.is_fixed_size_list(arrow_type)
    ):
        return _type_contains_blob_v2(arrow_type.value_type)
    if pa.types.is_map(arrow_type):
        return _type_contains_blob_v2(arrow_type.key_type) or _type_contains_blob_v2(
            arrow_type.item_type
        )
    return False


def type_contains_map(arrow_type: pa.DataType) -> bool:
    """Whether `arrow_type` is a map or has a map in a struct field or list item."""
    if pa.types.is_map(arrow_type):
        return True
    if pa.types.is_struct(arrow_type):
        return any(type_contains_map(field.type) for field in arrow_type)
    if (
        pa.types.is_list(arrow_type)
        or pa.types.is_large_list(arrow_type)
        or pa.types.is_fixed_size_list(arrow_type)
    ):
        return type_contains_map(arrow_type.value_type)
    return False


def schema_has_blob_field(schema: pa.Schema) -> bool:
    return bool(_schema_blob_paths(schema).blob_like)


def _deserialize_registered_type(extension_type: pa.ExtensionType) -> pa.DataType:
    """Return the type Arrow reconstructs for this extension name."""
    schema = pa.schema([pa.field("value", extension_type)])
    restored = pa.ipc.read_schema(schema.serialize())
    return restored.field("value").type


def _resolve_blob_type():
    """Return the BlobType class this process should use.

    pylance's class when it owns the lance.blob.v2 registry entry,
    otherwise LanceDB's fallback. A different registered class is an error.
    """
    global _resolved_blob_type
    if _resolved_blob_type is not None:
        return _resolved_blob_type
    try:
        blob_module = importlib.import_module("lance.blob")
    except ModuleNotFoundError as err:
        if err.name not in ("lance", "lance.blob"):
            raise
    else:
        blob_type = getattr(blob_module, "BlobType", None)
        if blob_type is not None:
            registered_type = _deserialize_registered_type(blob_type())
            if type(registered_type) is not blob_type:
                registered_cls = type(registered_type)
                raise ValueError(
                    "lance.blob.v2 is already registered by "
                    f"{registered_cls.__module__}.{registered_cls.__qualname__}"
                )
            _resolved_blob_type = blob_type
            return blob_type
    try:
        pa.register_extension_type(_FallbackBlobType())  # type: ignore[arg-type]
    except pa.ArrowKeyError as err:
        raise ValueError(
            "lance.blob.v2 is already registered by another extension class"
        ) from err
    _resolved_blob_type = _FallbackBlobType
    return _resolved_blob_type


def _restore_blob_extensions(schema: pa.Schema) -> pa.Schema:
    """Restore blob fields read before their extension type was registered."""
    # The cached blob paths answer this and, when nothing needs restoring, every
    # later blob question about the returned schema object.
    if not _schema_blob_paths(schema).unrestored_v2:
        return schema

    _resolve_blob_type()
    # Arrow's deserializer uses the registered class and preserves nested fields,
    # storage layouts, nullability, and unrelated metadata. Only the schema is read.
    return pa.ipc.read_schema(schema.serialize())


def blob(
    name: str,
    nullable: bool = True,
    *,
    inline_size_threshold: Optional[int] = None,
    dedicated_size_threshold: Optional[int] = None,
    pack_file_size_threshold: Optional[int] = None,
) -> pa.Field:
    """Create a Lance blob v2 column field.

    When pylance is installed this is ``lance.blob.BlobType``.

    Parameters
    ----------
    name:
        Field name.
    nullable:
        Whether the column accepts null values.
    inline_size_threshold:
        Maximum payload size in bytes to keep inline in the data file
        before using packed blob storage. Zero is allowed.
    dedicated_size_threshold:
        Maximum payload size in bytes to store in packed blob storage
        before using dedicated blob storage. Must be positive.
    pack_file_size_threshold:
        Maximum size in bytes of a single packed blob sidecar file before
        a new one is started. Must be positive.

    Raises
    ------
    TypeError
        If ``nullable`` is neither ``bool`` nor ``numpy.bool_``.

    Notes
    -----
    Thresholds are validated and stored as Arrow field metadata, with the
    same format as ``lance.blob_field``. They do not require pylance.

    The extension's storage is a struct with nullable fields ``data``
    (large_binary), ``uri`` (string), ``position`` (uint64), and ``size``
    (uint64). Each non-null blob must set exactly one of ``data`` and ``uri``:

    - Inline bytes use ``data``, leaving all other fields null. ``b""`` is a
      valid empty blob; use a null struct for a null blob.
    - External blobs use ``uri``, leaving ``data`` null. Set both ``position``
      and ``size`` to select a byte range, or leave both null for the whole
      object. A range's ``size`` must be greater than zero.

    Use [blob_array][lancedb.schema.blob_array] to build inline blob arrays
    for Arrow record batches. For external descriptors, build the struct
    array with ``field.type.storage_type`` and wrap it with
    ``pa.ExtensionArray.from_storage(field.type, storage)``.

    ``create_table(..., schema=...)`` casts plain binary values into blob
    columns declared by this field, and ``table.add(...)`` does the same
    using the table's schema. PyArrow's ``RecordBatch.from_pylist`` does not
    perform this conversion; construct blob arrays explicitly instead.

    """
    nullable = _validate_nullable(nullable)
    metadata = {}
    for threshold, value, allow_zero, key in (
        (
            "inline_size_threshold",
            inline_size_threshold,
            True,
            "lance-encoding:blob-inline-size-threshold",
        ),
        (
            "dedicated_size_threshold",
            dedicated_size_threshold,
            False,
            "lance-encoding:blob-dedicated-size-threshold",
        ),
        (
            "pack_file_size_threshold",
            pack_file_size_threshold,
            False,
            "lance-encoding:blob-pack-file-size-threshold",
        ),
    ):
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"{threshold} must be an int, got {type(value).__name__}")
        if value < 0 or (value == 0 and not allow_zero):
            bound = "non-negative" if allow_zero else "positive"
            raise ValueError(f"{threshold} must be {bound}")
        if value > _MAX_RUST_USIZE:
            raise OverflowError(f"{threshold} must fit in a Rust usize")
        metadata[key] = str(value)

    blob_type = _resolve_blob_type()
    field = pa.field(name, blob_type(), nullable=nullable)
    return field.with_metadata(metadata) if metadata else field


def blob_array(payloads: Iterable[Optional[bytes]]) -> pa.ExtensionArray:
    """Build a Lance blob v2 extension array from inline bytes.

    Uses the same extension type as [blob][lancedb.schema.blob], with or
    without pylance installed.

    Parameters
    ----------
    payloads:
        An iterable of ``bytes`` or ``None``. ``None`` creates a null blob;
        ``b""`` creates a valid empty blob.

    Returns
    -------
    pa.ExtensionArray
        Inline blob values ready to use in Arrow tables or record batches.

    Raises
    ------
    TypeError
        If a payload is neither ``bytes`` nor ``None``.

    Examples
    --------
    >>> import pyarrow as pa
    >>> from lancedb.schema import blob, blob_array
    >>> schema = pa.schema([blob("video")])
    >>> videos = blob_array([b"abc", None, b""])
    >>> batch = pa.RecordBatch.from_arrays([videos], schema=schema)
    >>> batch.num_rows
    3
    """
    blob_type = _resolve_blob_type()()
    descriptors = []
    for payload in payloads:
        if payload is not None and not isinstance(payload, bytes):
            raise TypeError(
                f"payloads must contain bytes or None, got {type(payload).__name__}"
            )
        descriptors.append(None if payload is None else {"data": payload})
    storage = pa.array(descriptors, type=blob_type.storage_type)
    return pa.ExtensionArray.from_storage(blob_type, storage)


def _blob_uint64(value: Any, what: str) -> int:
    type_error = f"{what} must be an int, got {type(value).__name__}"
    if isinstance(value, (bool, np.bool_, np.timedelta64)):
        raise TypeError(type_error)
    try:
        parsed = operator.index(value)
    except TypeError:
        raise TypeError(type_error) from None
    if parsed < 0:
        raise ValueError(f"{what} must be non-negative")
    if parsed > _UINT64_MAX:
        raise OverflowError(f"{what} must fit in a uint64")
    return parsed


def blob_uri_array(
    uris: Iterable[Optional[str]],
    *,
    positions: Optional[Iterable[Optional[int]]] = None,
    sizes: Optional[Iterable[Optional[int]]] = None,
) -> pa.ExtensionArray:
    """Build a Lance blob v2 extension array from external URIs.

    Produces the standard four-field blob v2 storage (``data=None``, ``uri``,
    nullable ``position`` and ``size``) without requiring pylance, so the
    result can be used directly in Arrow record batches and combined with
    field metadata such as ``lancedb:logical_type="mp4"``.

    A row without ``position`` and ``size`` references the whole object; a
    row with both reads exactly that byte range. Register the object prefix
    with [BasePath][lancedb.schema.BasePath] at table creation to store a
    matched URI relative to a base, or enable
    ``allow_external_blob_outside_bases`` on the write that inserts the row to
    keep the absolute URI when no base matches. The opt-in covers that one
    write; a later ``add()`` must enable it again.

    Parameters
    ----------
    uris:
        An iterable of absolute URI strings or ``None`` for a null blob. A
        URI under a registered base is matched and stored in the descriptor
        relative to that base. An unmatched URI requires the write that
        inserts the row to opt in with
        ``allow_external_blob_outside_bases``, and must always be a valid
        absolute URI.
    positions:
        Optional byte offsets, one per URI. Provide together with ``sizes``;
        each entry is an ``int`` or ``None``. A range requires both fields.
    sizes:
        Optional range lengths in bytes, one per URI. Must be positive when
        ``position`` is set.

    Returns
    -------
    pa.ExtensionArray
        external blob values ready to use in Arrow tables or record batches.

    Raises
    ------
    TypeError
        If a URI, position, or size has the wrong type.
    ValueError
        If lengths differ, only one of ``positions``/``sizes`` is given, a
        range is incomplete, a size is not positive, or a range is given for
        a null URI.
    OverflowError
        If a position or size does not fit in a uint64.

    Examples
    --------
    >>> import pyarrow as pa
    >>> from lancedb.schema import blob, blob_uri_array
    >>> schema = pa.schema([blob("video")])
    >>> videos = blob_uri_array(
    ...     ["s3://bucket/a.mp4", "hf://datasets/org/repo@abc/b.mp4"],
    ...     positions=[0, 8],
    ...     sizes=[4, 4],
    ... )
    >>> batch = pa.RecordBatch.from_arrays([videos], schema=schema)
    >>> batch.num_rows
    2
    """
    uri_list = list(uris)
    if positions is None and sizes is None:
        ranges = [(None, None)] * len(uri_list)
    elif positions is None or sizes is None:
        raise ValueError("positions and sizes must be provided together")
    else:
        position_list = list(positions)
        size_list = list(sizes)
        if len(position_list) != len(uri_list):
            raise ValueError(
                "positions must have the same length as uris, got "
                f"{len(position_list)} and {len(uri_list)}"
            )
        if len(size_list) != len(uri_list):
            raise ValueError(
                "sizes must have the same length as uris, got "
                f"{len(size_list)} and {len(uri_list)}"
            )
        ranges = list(zip(position_list, size_list, strict=True))

    descriptors = []
    for index, (uri, (position, size)) in enumerate(zip(uri_list, ranges, strict=True)):
        if uri is None:
            if position is not None or size is not None:
                raise ValueError(
                    f"uris[{index}] is None but a position or size was provided"
                )
            descriptors.append(None)
            continue
        if not isinstance(uri, str):
            raise TypeError(f"uris[{index}] must be a string, got {type(uri).__name__}")
        if position is None and size is None:
            descriptors.append({"uri": uri})
            continue
        if position is None or size is None:
            raise ValueError(
                f"uris[{index}] must set both position and size or neither"
            )
        position = _blob_uint64(position, f"positions[{index}]")
        size = _blob_uint64(size, f"sizes[{index}]")
        if size == 0:
            raise ValueError(f"sizes[{index}] must be positive to read a byte range")
        descriptors.append({"uri": uri, "position": position, "size": size})

    blob_type = _resolve_blob_type()()
    storage = pa.array(descriptors, type=blob_type.storage_type)
    return pa.ExtensionArray.from_storage(blob_type, storage)


def _validate_vector_dimension(dimension: int, name: str = "dimension") -> int:
    type_error = f"{name} must be an int, got {type(dimension).__name__}"
    # Older NumPy versions give np.bool_ a (deprecated) __index__.
    if isinstance(dimension, (bool, np.bool_)):
        raise TypeError(type_error)
    try:
        # Also accepts NumPy integers, e.g. from `df["vector"].map(len).max()`.
        dimension = operator.index(dimension)
    except TypeError:
        raise TypeError(type_error) from None
    if dimension <= 0:
        raise ValueError(f"{name} must be a positive integer, got {dimension}")
    if dimension > _INT32_MAX:
        raise OverflowError(f"{name} must fit in a 32-bit signed integer")
    return dimension


def vector(dimension: int, value_type: pa.DataType = pa.float32()) -> pa.DataType:
    """A help function to create a vector type.

    Parameters
    ----------
    dimension: The dimension of the vector. Must be a positive integer.
    value_type: pa.DataType, optional
        The type of the value in the vector.

    Returns
    -------
    A PyArrow DataType for vectors.

    Examples
    --------

    >>> import pyarrow as pa
    >>> import lancedb
    >>> schema = pa.schema([
    ...     pa.field("id", pa.int64()),
    ...     pa.field("vector", lancedb.vector(756)),
    ... ])
    """
    dimension = _validate_vector_dimension(dimension, "dimension")
    return pa.list_(value_type, dimension)


def __getattr__(name: str):
    if name == "BlobType":
        blob_type = _resolve_blob_type()
        globals()["BlobType"] = blob_type
        return blob_type
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

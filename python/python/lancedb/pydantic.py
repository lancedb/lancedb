# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Pydantic adapter for LanceDB."""

from __future__ import annotations

import copy
import inspect
import sys
import types
import uuid
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    List,
    Literal,
    Type,
    Union,
    _GenericAlias,
    GenericAlias,
    get_args,
    get_origin,
)

import pyarrow as pa
import pydantic
from pydantic_core import CoreSchema, core_schema

from .schema import _validate_nullable, _validate_vector_dimension

if TYPE_CHECKING:
    from pydantic.fields import FieldInfo

    from .embeddings import EmbeddingFunctionConfig


class FixedSizeListMixin(ABC):
    @staticmethod
    @abstractmethod
    def dim() -> int:
        raise NotImplementedError

    @staticmethod
    @abstractmethod
    def value_arrow_type() -> pa.DataType:
        raise NotImplementedError


def vector(dim: int, value_type: pa.DataType = pa.float32()):
    # TODO: remove in future release
    from warnings import warn

    warn(
        "lancedb.pydantic.vector() is deprecated, use lancedb.pydantic.Vector instead."
        "This function will be removed in future release",
        DeprecationWarning,
    )
    return Vector(dim, value_type)


def Vector(
    dim: int, value_type: pa.DataType = pa.float32(), nullable: bool = True
) -> Type[FixedSizeListMixin]:
    """Pydantic Vector Type.

    !!! warning
        Experimental feature.

    Parameters
    ----------
    dim : int
        The dimension of the vector.
    value_type : pyarrow.DataType, optional
        The value type of the vector, by default pa.float32()
    nullable : bool, optional
        Whether the vector is nullable, by default it is True.

    Raises
    ------
    TypeError
        If ``dim`` is a boolean or cannot be interpreted as an integer, or if
        ``nullable`` is neither ``bool`` nor ``numpy.bool_``.
    ValueError
        If ``dim`` is not positive.
    OverflowError
        If ``dim`` does not fit in a 32-bit signed integer.

    Examples
    --------

    >>> import pydantic
    >>> from lancedb.pydantic import Vector
    ...
    >>> class MyModel(pydantic.BaseModel):
    ...     id: int
    ...     url: str
    ...     embeddings: Vector(768)
    >>> schema = pydantic_to_schema(MyModel)
    >>> assert schema == pa.schema([
    ...     pa.field("id", pa.int64(), False),
    ...     pa.field("url", pa.utf8(), False),
    ...     pa.field("embeddings", pa.list_(pa.float32(), 768))
    ... ])

    Notes
    -----
    ``Vector`` creates a type dynamically, so calls such as ``Vector(768)`` are
    not valid static type annotations. For an embedding field, use the standard
    ``list[float]`` annotation when running mypy; ``VectorField`` supplies the
    fixed dimension to LanceDB::

        class MyModel(LanceModel):
            text: str = embeddings.SourceField()
            vector: list[float] = embeddings.VectorField()

    """

    # TODO: make a public parameterized type.
    dim = _validate_vector_dimension(dim, "dim")
    nullable = _validate_nullable(nullable)

    class FixedSizeList(list, FixedSizeListMixin):
        def __repr__(self):
            return f"FixedSizeList(dim={dim})"

        @staticmethod
        def nullable() -> bool:
            return nullable

        @staticmethod
        def dim() -> int:
            return dim

        @staticmethod
        def value_arrow_type() -> pa.DataType:
            return value_type

        @classmethod
        def __get_pydantic_core_schema__(
            cls, _source_type: Any, _handler: pydantic.GetCoreSchemaHandler
        ) -> CoreSchema:
            return core_schema.no_info_after_validator_function(
                cls,
                core_schema.list_schema(
                    min_length=dim,
                    max_length=dim,
                    items_schema=(
                        core_schema.int_schema()
                        if pa.types.is_integer(value_type)
                        else core_schema.float_schema()
                    ),
                ),
            )

    return FixedSizeList


def _raise_bare_vector_error(*_args):
    raise TypeError("Vector must be parameterized with a dimension, e.g. Vector(128).")


# Pydantic otherwise inspects the bare factory as a field type and produces
# misleading errors about its internal annotations.
setattr(Vector, "__get_pydantic_core_schema__", _raise_bare_vector_error)


def MultiVector(
    dim: int, value_type: pa.DataType = pa.float32(), nullable: bool = True
) -> Type:
    """Pydantic MultiVector Type for multi-vector embeddings.

    This type represents a list of vectors, each with the same dimension.
    Useful for models that produce multiple embeddings per input, like ColPali.

    Parameters
    ----------
    dim : int
        The dimension of each vector in the multi-vector.
    value_type : pyarrow.DataType, optional
        The value type of the vectors, by default pa.float32()
    nullable : bool, optional
        Whether the multi-vector is nullable, by default it is True.

    Raises
    ------
    TypeError
        If ``dim`` is a boolean or cannot be interpreted as an integer, or if
        ``nullable`` is neither ``bool`` nor ``numpy.bool_``.
    ValueError
        If ``dim`` is not positive.
    OverflowError
        If ``dim`` does not fit in a 32-bit signed integer.

    Examples
    --------

    >>> import pydantic
    >>> from lancedb.pydantic import MultiVector
    ...
    >>> class MyModel(pydantic.BaseModel):
    ...     id: int
    ...     text: str
    ...     embeddings: MultiVector(128)  # List of 128-dimensional vectors
    >>> schema = pydantic_to_schema(MyModel)
    >>> assert schema == pa.schema([
    ...     pa.field("id", pa.int64(), False),
    ...     pa.field("text", pa.utf8(), False),
    ...     pa.field("embeddings", pa.list_(pa.list_(pa.float32(), 128)))
    ... ])

    """

    dim = _validate_vector_dimension(dim, "dim")
    nullable = _validate_nullable(nullable)

    class MultiVectorList(list, FixedSizeListMixin):
        def __repr__(self):
            return f"MultiVector(dim={dim})"

        @staticmethod
        def nullable() -> bool:
            return nullable

        @staticmethod
        def dim() -> int:
            return dim

        @staticmethod
        def value_arrow_type() -> pa.DataType:
            return value_type

        @staticmethod
        def is_multi_vector() -> bool:
            return True

        @classmethod
        def __get_pydantic_core_schema__(
            cls, _source_type: Any, _handler: pydantic.GetCoreSchemaHandler
        ) -> CoreSchema:
            return core_schema.no_info_after_validator_function(
                cls,
                core_schema.list_schema(
                    items_schema=core_schema.list_schema(
                        min_length=dim,
                        max_length=dim,
                        items_schema=(
                            core_schema.int_schema()
                            if pa.types.is_integer(value_type)
                            else core_schema.float_schema()
                        ),
                    ),
                ),
            )

    return MultiVectorList


def _decimal_arrow_type(py_type: Any, field: FieldInfo) -> pa.DataType:
    """Convert a ``Decimal`` field to the Arrow decimal type of its constraints.

    The precision and scale come from ``Field(max_digits=..., decimal_places=...)``,
    since a bare ``Decimal`` has neither.
    """
    max_digits = None
    decimal_places = None
    for meta in field.metadata:
        max_digits = getattr(meta, "max_digits", max_digits)
        decimal_places = getattr(meta, "decimal_places", decimal_places)
    if max_digits is None or decimal_places is None:
        raise TypeError(
            "Converting Pydantic type to Arrow Type: unsupported type "
            f"{py_type}. Set both max_digits and decimal_places, e.g. "
            "Annotated[Decimal, Field(max_digits=10, decimal_places=2)]."
        )
    if max_digits <= 38:
        return pa.decimal128(max_digits, decimal_places)
    if max_digits <= 76:
        return pa.decimal256(max_digits, decimal_places)
    raise TypeError(
        "Converting Pydantic type to Arrow Type: unsupported type "
        f"{py_type}. Arrow decimals hold at most 76 digits, "
        f"got max_digits={max_digits}."
    )


def _raise_bare_multivector_error(*_args):
    raise TypeError(
        "MultiVector must be parameterized with a dimension, e.g. MultiVector(128)."
    )


setattr(MultiVector, "__get_pydantic_core_schema__", _raise_bare_multivector_error)


def _py_type_to_arrow_type(py_type: Type[Any], field: FieldInfo) -> pa.DataType:
    """Convert a field with native Python type to Arrow data type.

    Raises
    ------
    TypeError
        If the type is not supported.
    """
    if py_type is int:
        return pa.int64()
    elif py_type is float:
        return pa.float64()
    elif py_type is str:
        return pa.utf8()
    elif py_type is bool:
        return pa.bool_()
    elif py_type is bytes:
        return pa.binary()
    elif py_type in (date, pydantic.PastDate, pydantic.FutureDate):
        return pa.date32()
    elif py_type in (datetime, pydantic.PastDatetime, pydantic.FutureDatetime):
        # PastDatetime/FutureDatetime only constrain the value and accept naive and
        # aware values alike, so they are stored like a plain datetime.
        tz = get_extras(field, "tz")
        return pa.timestamp("us", tz=tz)
    elif py_type is pydantic.NaiveDatetime:
        if get_extras(field, "tz") is not None:
            raise ValueError(
                "NaiveDatetime fields cannot specify a non-None 'tz' in "
                "json_schema_extra. Remove the 'tz' setting or use AwareDatetime."
            )
        return pa.timestamp("us")
    elif py_type is pydantic.AwareDatetime:
        tz = get_extras(field, "tz") or "UTC"
        return pa.timestamp("us", tz=tz)
    elif py_type is time:
        return pa.time64("us")
    elif py_type is timedelta:
        return pa.duration("us")
    elif py_type is Decimal:
        return _decimal_arrow_type(py_type, field)
    elif py_type is uuid.UUID:
        # Stored as its canonical string: pyarrow cannot yet convert a UUID nested in
        # a list, a struct or a map to the Arrow uuid extension type.
        return pa.utf8()
    elif get_origin(py_type) is Literal:
        # Store a Literal as the type of its values, e.g. Literal["a", "b"] as utf8.
        # A None value makes the field nullable and has no type of its own.
        value_types = {type(value) for value in _literal_values_without_none(py_type)}
        if len(value_types) != 1:
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. All values of a Literal must have the same type."
            )
        if uuid.UUID in value_types:
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. A Literal of UUID values cannot be read back, because "
                "a UUID is stored as a string; use a UUID field instead."
            )
        return _pydantic_type_to_arrow_type(value_types.pop(), field)
    elif getattr(py_type, "__origin__", None) in (set, frozenset):
        # Stored as a list of its elements.
        args = getattr(py_type, "__args__", None)
        if not args:
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. Specify the element type, e.g. set[int] instead "
                "of a bare set."
            )
        if _contains_model(args[0]):
            # model_dump() turns each model into a dict, which cannot go in a set.
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. Pydantic cannot dump a set of models, so it cannot "
                "be written. Use a List of the model instead."
            )
        return _pydantic_list_child_to_arrow(args[0], field)
    elif getattr(py_type, "__origin__", None) in (list, tuple, Sequence):
        # A bare, unparameterised ``typing.List`` / ``typing.Tuple`` matches this
        # branch (its ``__origin__`` is ``list`` / ``tuple``) but has no
        # ``__args__``, so we cannot infer the element type. Raise a clear
        # ``TypeError`` instead of crashing with an opaque ``AttributeError``.
        args = getattr(py_type, "__args__", None)
        if not args:
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. Specify the element type, e.g. List[int] instead "
                "of a bare List."
            )
        # An Arrow list has a single element type, so a tuple such as
        # Tuple[int, str] cannot be stored as one. Tuple[int, ...] is homogeneous.
        element_types = {arg for arg in args if arg is not Ellipsis}
        if len(element_types) > 1:
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. All tuple elements must have the same type; use a "
                "nested LanceModel for a fixed set of fields with different types."
            )
        child = args[0]
        return _pydantic_list_child_to_arrow(child, field)
    elif py_type is dict or get_origin(py_type) in (dict, Mapping):
        args = get_args(py_type)
        if len(args) != 2:
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. Specify the key and value types, e.g. dict[str, int] "
                "instead of a bare dict."
            )
        key_type, value_type = args
        if _unwrap_optional_annotation(key_type) is not None:
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{py_type}. Map keys cannot be null."
            )
        # Map values are always nullable in Arrow, so Optional values unwrap.
        unwrapped = _unwrap_optional_annotation(value_type)
        return pa.map_(
            _pydantic_type_to_arrow_type(key_type, field),
            _pydantic_type_to_arrow_type(
                value_type if unwrapped is None else unwrapped, field
            ),
        )
    raise TypeError(
        f"Converting Pydantic type to Arrow Type: unsupported type {py_type}."
    )


def _contains_uuid(tp: Any) -> bool:
    """Whether ``uuid.UUID`` appears anywhere in a type annotation."""
    return tp is uuid.UUID or any(_contains_uuid(arg) for arg in get_args(tp))


def _has_strict_marker(tp: Any) -> bool:
    """Whether a ``Strict`` marker appears anywhere in a type annotation."""
    return any(
        isinstance(arg, pydantic.Strict) or _has_strict_marker(arg)
        for arg in get_args(tp)
    )


def _uuid_items_are_strict(model: pydantic.BaseModel, field: FieldInfo) -> bool:
    """Whether the UUIDs inside a container of ``field`` are validated strictly.

    ``Field(strict=False)`` on a container does not relax its items: they keep the
    strict setting of the model and any ``Strict`` marker on them. A UUID that is
    the whole field (or an ``Optional`` of it) is covered by ``_is_strict``.
    """
    unwrapped = _unwrap_optional_annotation(field.annotation)
    if (field.annotation if unwrapped is None else unwrapped) is uuid.UUID:
        return False
    return bool(model.model_config.get("strict")) or _has_strict_marker(
        field.annotation
    )


def _is_strict(model: pydantic.BaseModel, field: FieldInfo) -> bool:
    """Whether Pydantic validates ``field`` in strict mode.

    A ``Strict`` marker on the field overrides the strict setting of the model.
    """
    strict = bool(model.model_config.get("strict"))
    for meta in field.metadata:
        if isinstance(meta, pydantic.Strict):
            strict = meta.strict
    return strict


def _pydantic_model_to_fields(model: pydantic.BaseModel) -> List[pa.Field]:
    fields = []
    for name, field in model.model_fields.items():
        if field.exclude is True:
            continue
        if _contains_uuid(field.annotation) and (
            _is_strict(model, field) or _uuid_items_are_strict(model, field)
        ):
            # A UUID is stored as a string, which strict validation does not turn
            # back into a UUID.
            raise TypeError(
                "Converting Pydantic type to Arrow Type: unsupported type "
                f"{field.annotation} in strict field {name!r}. A strict UUID "
                "cannot be read back, because a UUID is stored as a string; "
                "remove strict from the model or the field."
            )
        fields.append(_pydantic_to_field(name, field))
    return fields


def _pydantic_type_to_arrow_type(tp: Any, field: FieldInfo) -> pa.DataType:
    def _safe_issubclass(candidate: Any, base: type) -> bool:
        try:
            return issubclass(candidate, base)
        except TypeError:
            return False

    tp = _resolve_named_type(tp)
    if get_origin(tp) is Annotated:
        # Pydantic keeps Annotated on a constrained type nested in an Optional or a
        # container, e.g. Optional[Annotated[Decimal, Field(max_digits=10, ...)]].
        # Its constraints, which a Decimal needs for its precision and scale, are
        # not on the field then, so add them to it. Other Annotated types stay
        # unsupported there, as before.
        inner, *annotations = get_args(tp)
        unwrapped = _unwrap_optional_annotation(inner)
        if (inner if unwrapped is None else unwrapped) is Decimal:
            constraints = []
            for annotation in annotations:
                constraints.extend(getattr(annotation, "metadata", [annotation]))
            if constraints:
                field = copy.copy(field)
                field.metadata = [*field.metadata, *constraints]
            return _pydantic_type_to_arrow_type(Decimal, field)
    if inspect.isclass(tp):
        if _safe_issubclass(tp, pydantic.RootModel):
            return _pydantic_to_arrow_type(tp.model_fields["root"])
        if _safe_issubclass(tp, pydantic.BaseModel):
            # Struct
            fields = _pydantic_model_to_fields(tp)
            return pa.struct(fields)
        if _safe_issubclass(tp, FixedSizeListMixin):
            if getattr(tp, "is_multi_vector", lambda: False)():
                return pa.list_(pa.list_(tp.value_arrow_type(), tp.dim()))
            # For regular Vector
            return pa.list_(tp.value_arrow_type(), tp.dim())
        if _safe_issubclass(tp, Enum):
            # Map Enum to the Arrow type of its value.
            # For string-valued enums, use dictionary encoding for efficiency.
            # For integer enums, use the native type.
            value_types = {type(m.value) for m in tp}
            if len(value_types) > 1:
                raise TypeError(
                    f"Converting Pydantic Enum {tp.__name__} to Arrow Type: "
                    "all enum values must have the same type."
                )
            if len(value_types) == 1:
                value_type = value_types.pop()
                if value_type is str:
                    # Use dictionary encoding for string enums
                    return pa.dictionary(pa.int32(), pa.utf8())
                if value_type is uuid.UUID:
                    raise TypeError(
                        f"Converting Pydantic Enum {tp.__name__} to Arrow Type: "
                        "UUID values cannot be read back, because a UUID is stored "
                        "as a string; use a UUID field instead."
                    )
                return _py_type_to_arrow_type(value_type, field)
            return pa.utf8()
    return _py_type_to_arrow_type(tp, field)


def _is_recursive_alias(alias: Any) -> bool:
    """Whether a type alias refers to itself, as in ``type Tree = list[Tree]``."""
    pending = [alias.__value__]
    seen = []
    while pending:
        tp = pending.pop()
        if tp is alias:
            return True
        if hasattr(tp, "__value__") and not any(tp is other for other in seen):
            seen.append(tp)
            pending.append(tp.__value__)
        pending.extend(get_args(tp))
    return False


def _resolve_named_type(tp: Any) -> Any:
    """Return the type that a ``NewType`` or a type alias stands for.

    Both validate and store as their underlying type. A type alias is created by
    the ``type`` statement or ``TypeAliasType``. Recursive aliases, which have no
    Arrow equivalent, and parameterized generic aliases are returned unchanged.
    """
    while get_origin(tp) is None and not inspect.isclass(tp):
        if hasattr(tp, "__supertype__"):
            tp = tp.__supertype__
        elif hasattr(tp, "__value__") and not _is_recursive_alias(tp):
            tp = tp.__value__
        else:
            break
    return tp


def _pydantic_list_child_to_arrow(child: Any, field: FieldInfo) -> pa.DataType:
    unwrapped = _unwrap_optional_annotation(child)
    if unwrapped is not None:
        return pa.list_(
            pa.field("item", _pydantic_type_to_arrow_type(unwrapped, field), True)
        )
    return pa.list_(_pydantic_type_to_arrow_type(child, field))


def _contains_model(tp: Any) -> bool:
    """Whether a Pydantic model appears anywhere in a type annotation."""
    tp = _resolve_named_type(tp)
    if get_origin(tp) is None and inspect.isclass(tp):
        if issubclass(tp, pydantic.BaseModel):
            return True
    return any(_contains_model(arg) for arg in get_args(tp))


def _literal_values_without_none(literal: Any) -> tuple:
    """Return the values of a Literal, dropping None, which makes it nullable.

    A plain Enum member is stored as its value and does not equal it, so a
    nullable Literal of one could not be read back. Its None is kept, and the
    Literal is rejected for mixing value types, as it was before None counted
    as nullability.
    """
    values = get_args(literal)
    non_none = tuple(value for value in values if value is not None)
    if any(isinstance(v, Enum) and not isinstance(v, type(v.value)) for v in non_none):
        return values
    return non_none


def _unwrap_optional_annotation(annotation: Any) -> Any | None:
    """Return the non-null type of an optional annotation, or None if not optional."""
    unwrapped = _unwrap_optional_layer(_resolve_named_type(annotation))
    if unwrapped is None:
        return None
    # Python flattens Optional[Optional[str]], but not an Optional of a type alias
    # that is optional itself.
    inner = _unwrap_optional_annotation(unwrapped)
    return unwrapped if inner is None else inner


def _unwrap_optional_layer(annotation: Any) -> Any | None:
    if get_origin(annotation) is Literal:
        # Literal["a", None] is the same type as Optional[Literal["a"]] (PEP 586).
        values = get_args(annotation)
        non_none = _literal_values_without_none(annotation)
        if non_none and len(non_none) != len(values):
            return Literal[non_none]
        return None
    if isinstance(annotation, (_GenericAlias, GenericAlias)):
        origin = annotation.__origin__
        args = annotation.__args__
        if origin == Union:
            non_none = [arg for arg in args if arg is not type(None)]
            if len(non_none) == 1 and len(non_none) != len(args):
                return non_none[0]
    elif sys.version_info >= (3, 10) and isinstance(annotation, types.UnionType):
        args = annotation.__args__
        non_none = [arg for arg in args if arg is not type(None)]
        if len(non_none) == 1 and len(non_none) != len(args):
            return non_none[0]
    return None


def _pydantic_to_arrow_type(field: FieldInfo) -> pa.DataType:
    """Convert a Pydantic FieldInfo to Arrow DataType"""
    embedding_vector_type = _embedding_vector_to_arrow_type(field)
    if embedding_vector_type is not None:
        return embedding_vector_type

    unwrapped = _unwrap_optional_annotation(field.annotation)
    if unwrapped is not None:
        return _pydantic_type_to_arrow_type(unwrapped, field)
    if isinstance(field.annotation, (_GenericAlias, GenericAlias)):
        origin = field.annotation.__origin__
        args = field.annotation.__args__

        if origin is list:
            child = args[0]
            return _pydantic_list_child_to_arrow(child, field)
    return _pydantic_type_to_arrow_type(field.annotation, field)


def _embedding_vector_to_arrow_type(field: FieldInfo) -> pa.DataType | None:
    """Infer a fixed-size vector type from ``VectorField`` metadata."""
    if not _is_embedding_vector_annotation(field):
        return None

    function = get_extras(field, "vector_column_for")
    return pa.list_(pa.float32(), function.ndims())


def _is_embedding_vector_annotation(field: FieldInfo) -> bool:
    if get_extras(field, "vector_column_for") is None:
        return False

    annotation = _unwrap_optional_annotation(field.annotation)
    if annotation is None:
        annotation = field.annotation
    annotation = _resolve_named_type(annotation)

    origin = getattr(annotation, "__origin__", None)
    args = getattr(annotation, "__args__", ())
    return origin in (list, Sequence) and args == (float,)


def is_nullable(field: FieldInfo) -> bool:
    """Check if a Pydantic FieldInfo is nullable."""
    if _is_embedding_vector_annotation(field):
        return True
    annotation = _resolve_named_type(field.annotation)
    if inspect.isclass(annotation) and issubclass(annotation, pydantic.RootModel):
        return is_nullable(annotation.model_fields["root"])
    if _unwrap_optional_annotation(annotation) is not None:
        return True
    if isinstance(annotation, (_GenericAlias, GenericAlias)):
        origin = annotation.__origin__
        args = annotation.__args__
        if origin == Union:
            if any(typ is type(None) for typ in args):
                return True
    elif sys.version_info >= (3, 10) and isinstance(annotation, types.UnionType):
        args = annotation.__args__
        for typ in args:
            if typ is type(None):
                return True
    elif inspect.isclass(annotation):
        try:
            if issubclass(annotation, FixedSizeListMixin):
                return annotation.nullable()
        except TypeError:
            return False
    return False


def _pydantic_to_field(name: str, field: FieldInfo) -> pa.Field:
    """Convert a Pydantic field to a PyArrow Field."""
    dt = _pydantic_to_arrow_type(field)
    return pa.field(name, dt, is_nullable(field))


def pydantic_to_schema(model: Type[pydantic.BaseModel]) -> pa.Schema:
    """Convert a [Pydantic Model][pydantic.BaseModel] to a
       [PyArrow Schema][pyarrow.Schema].

    A ``NewType`` or a type alias (the ``type`` statement or ``TypeAliasType``) is
    converted like the type it stands for. Recursive and parameterized generic
    aliases are not supported.

    Parameters
    ----------
    model : Type[pydantic.BaseModel]
        The Pydantic BaseModel to convert to Arrow Schema.

    Returns
    -------
    pyarrow.Schema
        The Arrow Schema

    Raises
    ------
    TypeError
        If a field has a type with no Arrow equivalent. A ``Tuple`` field becomes
        an Arrow list, so all its elements must have the same type, as in
        ``Tuple[int, int]`` or ``Tuple[float, ...]``; for a fixed set of fields
        with different types, such as ``Tuple[int, str]``, use a nested
        ``LanceModel`` (an Arrow struct) instead. Enum values must also all
        have the same type.
    ValueError
        If a ``NaiveDatetime`` field specifies a non-``None`` ``tz`` in
        ``json_schema_extra``.

    Examples
    --------

    >>> from typing import List, Optional
    >>> import pydantic
    >>> from lancedb.pydantic import pydantic_to_schema, Vector
    >>> class FooModel(pydantic.BaseModel):
    ...     id: int
    ...     s: str
    ...     vec: Vector(1536)  # fixed_size_list<item: float32>[1536]
    ...     li: List[int]
    ...
    >>> schema = pydantic_to_schema(FooModel)
    >>> assert schema == pa.schema([
    ...     pa.field("id", pa.int64(), False),
    ...     pa.field("s", pa.utf8(), False),
    ...     pa.field("vec", pa.list_(pa.float32(), 1536)),
    ...     pa.field("li", pa.list_(pa.int64()), False),
    ... ])
    """
    fields = _pydantic_model_to_fields(model)
    return pa.schema(fields)


class LanceModel(pydantic.BaseModel):
    """
    A Pydantic Model base class that can be converted to a LanceDB Table.

    Examples
    --------
    >>> import lancedb
    >>> from lancedb.pydantic import LanceModel, Vector
    >>>
    >>> class TestModel(LanceModel):
    ...     name: str
    ...     vector: Vector(2)
    ...
    >>> db = lancedb.connect("./example")
    >>> table = db.create_table("test", schema=TestModel)
    >>> table.add([
    ...     TestModel(name="test", vector=[1.0, 2.0])
    ... ])
    AddResult(version=2)
    >>> table.search([0., 0.]).limit(1).to_pydantic(TestModel)
    [TestModel(name='test', vector=FixedSizeList(dim=2))]
    """

    @classmethod
    def to_arrow_schema(cls):
        """
        Get the Arrow Schema for this model.
        """
        schema = pydantic_to_schema(cls)
        functions = cls.parse_embedding_functions()
        if len(functions) > 0:
            # Prevent circular import
            from .embeddings import EmbeddingFunctionRegistry

            metadata = EmbeddingFunctionRegistry.get_instance().get_table_metadata(
                functions
            )
            schema = schema.with_metadata(metadata)
        return schema

    @classmethod
    def field_names(cls) -> List[str]:
        """
        Get the field names of this model.
        """
        return list(cls.safe_get_fields().keys())

    @classmethod
    def safe_get_fields(cls):
        return cls.model_fields

    @classmethod
    def parse_embedding_functions(cls) -> List["EmbeddingFunctionConfig"]:
        """
        Parse the embedding functions from this model.
        """
        from .embeddings import EmbeddingFunctionConfig

        vec_and_function = []
        for name, field_info in cls.safe_get_fields().items():
            if field_info.exclude is True:
                continue

            func = get_extras(field_info, "vector_column_for")
            if func is not None:
                vec_and_function.append([name, func])

        configs = []
        for vec, func in vec_and_function:
            for source, field_info in cls.safe_get_fields().items():
                if field_info.exclude is True:
                    continue
                src_func = get_extras(field_info, "source_column_for")
                if src_func is func:
                    # note we can't use == here since the function is a pydantic
                    # model so two instances of the same function are ==, so if you
                    # have multiple vector columns from multiple sources, both will
                    # be mapped to the same source column
                    # GH594
                    configs.append(
                        EmbeddingFunctionConfig(
                            source_column=source, vector_column=vec, function=func
                        )
                    )
        return configs


def get_extras(field_info: FieldInfo, key: str) -> Any:
    """Read LanceDB metadata from the mapping form of Pydantic's JSON Schema extras."""
    extras = field_info.json_schema_extra
    return extras.get(key) if isinstance(extras, Mapping) else None


def model_to_dict(
    model: pydantic.BaseModel, *, by_alias: bool | None = None
) -> dict[str, Any]:
    """Convert a Pydantic model to a dictionary.

    Parameters
    ----------
    model : pydantic.BaseModel
        The model instance to convert.
    by_alias : bool, optional
        Passed through to ``model.model_dump(by_alias=...)`` when explicitly
        provided; defaults to ``model.model_dump()`` (respecting the model's
        configured ``serialize_by_alias`` setting).

    Raises
    ------
    ValueError
        If a ``datetime.time`` value has a non-null ``tzinfo``. LanceDB stores
        times as timezone-naive wall-clock values and cannot preserve the offset.
    """
    dumped = (
        model.model_dump() if by_alias is None else model.model_dump(by_alias=by_alias)
    )
    return _model_value_to_arrow_compatible(dumped)


def _model_value_to_arrow_compatible(value: Any) -> Any:
    # model_dump() keeps Enum members, and Arrow cannot convert a member of a
    # plain Enum (one without a str or int mixin). Write its value instead,
    # which is what the Arrow type of the field is derived from.
    if isinstance(value, Enum):
        value = value.value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, time):
        if value.tzinfo is not None:
            raise ValueError(
                "LanceDB supports timezone-naive wall-clock datetime.time values "
                "only; time values with tzinfo cannot be written losslessly. Remove "
                "the timezone offset or store it in a separate field."
            )
        return value
    if isinstance(value, (set, frozenset)):
        # A set is written as a list. Sort it when the elements allow, so that the
        # stored order does not depend on hashing.
        try:
            value = sorted(value)
        except TypeError:
            value = list(value)
    if isinstance(value, dict):
        # Keys of dict fields, which are stored as maps, need the same conversion.
        return {
            _model_value_to_arrow_compatible(k): _model_value_to_arrow_compatible(v)
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)) and value:
        # Skip lists of plain scalars, such as vectors, without walking them.
        if isinstance(value[0], (int, float, str, bytes)):
            return value
        return [_model_value_to_arrow_compatible(v) for v in value]
    return value

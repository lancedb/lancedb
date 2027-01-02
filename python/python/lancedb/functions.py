# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Canonical Function values exchanged with LanceDB Enterprise services.

These immutable models contain client/wire state only. Catalog persistence,
environment bake, secret resolution, and execution are owned by LanceDB Enterprise.
``RefreshColumnResult`` is also the backend-neutral result of a local
expression-backed refresh job.
"""

from __future__ import annotations

import ast
import builtins
import base64
import collections.abc
import copy
import dataclasses
import dis
import enum
import functools
import hashlib
import importlib.metadata
import importlib.util
import inspect
import symtable
import json
import keyword
import linecache
import math
import os
import re
import sys
import types
import typing
import warnings
from collections import ChainMap, Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from threading import Lock
from typing import (
    Annotated,
    Any,
    Callable,
    Generic,
    Literal,
    NamedTuple,
    Optional,
    TYPE_CHECKING,
    TypeVar,
    TypedDict,
    Union,
    Unpack,
    cast,
    get_args,
    get_origin,
    get_type_hints,
    overload,
)

import pyarrow as pa
from packaging.requirements import Requirement
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    conint,
    field_validator,
    model_validator,
)
from pydantic import networks as pydantic_networks
from pydantic import types as pydantic_types
from pydantic.dataclasses import dataclass as pydantic_dataclass
from pydantic.fields import FieldInfo
from pydantic_core import PydanticUndefined

from ._function_dry_run import (
    FunctionDryRunEnvironment,
    FunctionDryRunError,
    FunctionDryRunResult,
    FunctionDryRunRowError,
    _dry_run,
)
from .schema import blob as _blob_field
from .schema import is_blob_v2_field as _is_blob_v2_field
from ._blob_reader import MCAP, BlobReader, MCAPClip, Video, VideoClip
from ._blob_writer import BlobWriter, _BLOB_WRITER_METADATA_KEY, _mark_blob_writer
from ._lancedb import _validate_conda_requirement
from .secrets import EnvVarSecret
from .resources import _validate_gpu_class_name

_Int32 = conint(strict=True, ge=-(2**31), le=2**31 - 1)
_UInt32 = conint(strict=True, ge=0, le=2**32 - 1)
_PositiveUInt32 = conint(strict=True, ge=1, le=2**32 - 1)
_UInt64 = conint(strict=True, ge=0, le=2**64 - 1)
_PositiveUInt64 = conint(strict=True, ge=1, le=2**64 - 1)
_InlineInitTimeoutSeconds = conint(strict=True, ge=1, le=1200)
_FunctionResultStability = Literal["per_call", "input_and_context"]
_UNSET_RESULT_STABILITY = object()
_WORKER_MODULE_SOURCE = False


def _validate_gpu_wire_marker(value: Any) -> bool:
    if value is not True:
        raise ValueError("runtime.gpu must be true")
    return True


def _normalize_gpu_request(
    gpu: Optional[bool], gpu_class: Optional[str], gpu_count: Optional[int]
) -> tuple[Optional[bool], Optional[str], Optional[int]]:
    if gpu is not None and not isinstance(gpu, bool):
        raise ValueError("gpu must be a boolean")
    if gpu is not True:
        if gpu_class is not None or gpu_count is not None:
            raise ValueError("gpu_class and gpu_count require gpu=True")
        return None, None, None
    if gpu_class is not None:
        gpu_class = _validate_gpu_class_name(gpu_class)
    if gpu_count is None:
        return True, gpu_class, None
    if isinstance(gpu_count, bool) or not isinstance(gpu_count, int):
        raise ValueError("gpu_count must be a positive integer")
    if not 1 <= gpu_count <= 2**32 - 1:
        raise ValueError("gpu_count must be between 1 and 4294967295")
    return True, gpu_class, gpu_count


def _validate_batch_size(value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("batch_size must be an integer")
    if not 1 <= value <= 2**32 - 1:
        raise ValueError("batch_size must be between 1 and 4294967295")
    return value


def _validate_refresh_lock(value: Any) -> bool:
    if not isinstance(value, bool):
        raise ValueError("refresh_lock must be a boolean")
    return value


def _validate_max_concurrency(value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("max_concurrency must be an integer")
    if not 1 <= value <= 2**32 - 1:
        raise ValueError("max_concurrency must be between 1 and 4294967295")
    return value


def _validate_row_timeout(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("row_timeout_seconds must be a number")
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("row_timeout_seconds must be positive and finite")
    return value


class _FrozenDict(dict):
    def _immutable(self, *args, **kwargs):
        raise TypeError("remote canonical values are immutable")

    __setitem__ = _immutable
    __delitem__ = _immutable
    clear = _immutable
    pop = _immutable
    popitem = _immutable
    setdefault = _immutable
    update = _immutable

    def __ior__(self, other):
        self._immutable()


def _freeze_value(value):
    if isinstance(value, Mapping):
        return _FrozenDict({key: _freeze_value(child) for key, child in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_value(child) for child in value)
    return value


def _validate_literal(value):
    if isinstance(value, float):
        raise ValueError(
            "floating-point Function literals are not part of the Slice 1 "
            "canonical wire contract"
        )
    if isinstance(value, int) and not isinstance(value, bool):
        if not -(2**63) <= value <= 2**64 - 1:
            raise ValueError(
                "Function integer literal is outside the canonical JSON range"
            )
    elif isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise TypeError("Function literal object keys must be strings")
        for child in value.values():
            _validate_literal(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            _validate_literal(child)
    elif value is not None and not isinstance(value, (bool, str)):
        raise TypeError(f"unsupported Function literal type: {type(value).__name__}")
    return value


def _known_wire_value(value):
    if isinstance(value, _RemoteValue):
        return value._known_dict()
    if isinstance(value, Mapping):
        return {key: _known_wire_value(child) for key, child in value.items()}
    if isinstance(value, (list, tuple)):
        return [_known_wire_value(child) for child in value]
    return value


class _RemoteValue(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    @model_validator(mode="after")
    def _freeze_mappings(self):
        for name, value in self.__dict__.items():
            object.__setattr__(self, name, _freeze_value(value))
        return self

    @classmethod
    def from_json(cls, payload: str):
        return cls.model_validate_json(payload)

    def _known_dict(self) -> dict[str, Any]:
        known = {}
        for name, field in self.__class__.model_fields.items():
            value = getattr(self, name)
            if value is None and not field.is_required():
                continue
            if not field.is_required():
                default_factory = field.default_factory
                if default_factory is not None and value == default_factory():
                    continue
                if default_factory is None and value == field.default:
                    continue
            known[name] = _known_wire_value(value)
        return known

    def _copy(self, *, update: Mapping[str, Any]):
        update = {name: _freeze_value(value) for name, value in update.items()}
        return self.model_copy(update=update)

    def to_canonical_json(self) -> str:
        return json.dumps(
            self._known_dict(),
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )


class _OpenRemoteValue(_RemoteValue):
    """Forward-readable value whose extras stay out of canonical encoding."""

    model_config = ConfigDict(extra="allow", frozen=True)

    def _unknown_field_names(self) -> set[str]:
        return set((self.__pydantic_extra__ or {}).keys())


class FunctionRetryPolicy(_RemoteValue):
    """Bound retries of selected errors inside one Enterprise Function call.

    ``max_attempts`` includes the first call. Matchers are alternatives;
    ``transient=True`` selects connection/timeouts, HTTP 429/503 and the
    provider codes ``SlowDown`` and ``ServiceUnavailable``. Exception names
    may be qualified, and subclasses and wrapped causes also match.

    Backoff doubles with full jitter, bounded by ``max_backoff_seconds``.
    Retry-After above that bound ends retries. A failed batch is retried as
    one call: under ``skip``, exhaustion nulls every row in that call.
    Completed calls are never repeated. Only opt in when repeating partial
    work is safe; this does not make external side effects exactly once.

    >>> policy = FunctionRetryPolicy(transient=True, max_attempts=3)
    >>> policy.max_attempts
    3
    >>> disabled = FunctionRetryPolicy(max_attempts=1)
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    max_attempts: Annotated[int, Field(strict=True)] = 3
    initial_backoff_seconds: Annotated[float, Field(strict=True)] = 0.2
    max_backoff_seconds: Annotated[float, Field(strict=True)] = 30.0
    exception_types: tuple[str, ...] = ()
    message_pattern: Optional[str] = None
    error_codes: tuple[str, ...] = ()
    transient: Annotated[bool, Field(strict=True)] = False
    honor_retry_after: Annotated[bool, Field(strict=True)] = True

    @model_validator(mode="after")
    def _validate_policy(self):
        from ._lancedb import validate_function_retry_policy

        validate_function_retry_policy(self.model_dump_json())
        return self


class FunctionErrorRule(_RemoteValue):
    """Match a qualified exception class, a literal message substring, or both."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    exception_type: Optional[str] = None
    message_contains: Optional[str] = None


class FunctionErrorClassification(_RemoteValue):
    """Select the errors eligible for platform-managed Function retries.

    Rules within a list are alternatives. The selectors in a rule must match
    the same exception. The matcher follows explicit causes or unsuppressed
    contexts. It can match an ``ExceptionGroup`` on that chain by the group's
    own class or message. Inspection of group members is reserved for control
    failures, such as cancellation and infrastructure errors. A non-retryable
    match anywhere on the chain wins. Omitting all rules selects the platform
    transient preset.

    Under ``skip``, a terminal exception raised by a vectorized call records a
    failure for every row in that call. Return exception markers for individual
    rows to retain the other results. Only apply retries to Functions whose
    partial work is safe to repeat.

    >>> rules = FunctionErrorClassification(
    ...     retryable=[FunctionErrorRule(message_contains="temporarily rate limited")],
    ...     non_retryable=[FunctionErrorRule(exception_type="provider.InvalidKey")],
    ... )
    >>> rules.non_retryable[0].exception_type
    'provider.InvalidKey'
    """

    model_config = ConfigDict(extra="forbid", frozen=True)
    retryable: tuple[FunctionErrorRule, ...] = ()
    non_retryable: tuple[FunctionErrorRule, ...] = ()

    @model_validator(mode="after")
    def _validate_classification(self):
        from ._lancedb import validate_function_error_classification

        validate_function_error_classification(self.model_dump_json(exclude_none=True))
        return self


class FunctionArtifact(_RemoteValue):
    """Content-addressed Python artifact identity."""

    kind: str
    digest: str
    entrypoint: str


class FunctionArtifactContent(_RemoteValue):
    """Encoded artifact bytes uploaded during remote registration."""

    encoding: str
    data: str


class PythonAdapterSpec(_RemoteValue):
    """Internal scalar-callable to Arrow-batch adapter selection."""

    kind: str
    version: _UInt32


class FunctionArtifactRequest(_RemoteValue):
    """Source artifact uploaded while registering a Function."""

    kind: str
    digest: str
    entrypoint: str
    content: FunctionArtifactContent
    adapter: PythonAdapterSpec


class FunctionParameter(_RemoteValue):
    name: str
    arrow_type: str
    nullable: bool
    blob_access: Optional[Literal["bytes", "reader"]] = None


class FunctionResultField(_OpenRemoteValue):
    name: str
    arrow_type: str
    nullable: bool


class _BlobWriterFieldStep(_RemoteValue):
    field: str


_BlobWriterPath = tuple[Union[_BlobWriterFieldStep, Literal["item"]], ...]


class FunctionOutput(_OpenRemoteValue):
    """Scalar, ordered named-struct or table output; unknown kinds remain
    decodable. A ``table`` output's ``fields`` are the columns of its rows.

    A scalar output may be nullable. A named-struct output has no top-level
    nullability; its fields carry their own flags. Writer-capable outputs
    carry the paths of the declared Blob v2 leaves and use the corresponding
    ``scalar_blob_writer`` or ``named_struct_blob_writer`` kind.
    """

    kind: str
    arrow_type: Optional[str] = None
    nullable: Optional[bool] = None
    fields: tuple[FunctionResultField, ...] = ()
    blob_writer_paths: tuple[_BlobWriterPath, ...] = ()


class SecretReference(_RemoteValue):
    """Where a Secret lives, carried as its parts rather than as one string.

    A joined id would need a delimiter, and a delimiter has to be excluded from
    every name and segment forever, agreed on by both sides, and re-agreed each
    time either grows a new way to be configured. Naming the parts settles all
    of that: nothing here is parsed, so nothing can parse two ways.
    """

    name: str
    namespace_path: tuple[str, ...] = ()


class SecretBinding(_RemoteValue):
    """How a Secret reaches the Function that binds it.

    One list rather than a field per delivery mode: a binding is the concept,
    and how it arrives is a property of one. ``kind`` is open, so a binding a
    newer service introduces decodes here instead of failing the whole
    FunctionVersion.
    """

    kind: str
    variable: Optional[str] = None
    secret_ref: Optional[SecretReference] = None


class FixedInitialization(_RemoteValue):
    """One typed constructor argument fixed for the lifetime of a Function version."""

    field: FunctionParameter
    value: Any


class FunctionSignature(_RemoteValue):
    """Ordered inputs, output, and initialization fields of a Function.

    ``initialization`` lists the fields that each binding can supply.
    ``fixed_initialization`` contains values shared by every instance of this
    version. Both collections follow the constructor's parameter order.
    """

    inputs: tuple[FunctionParameter, ...]
    output: FunctionOutput
    initialization: tuple[FunctionParameter, ...] = ()
    fixed_initialization: tuple[FixedInitialization, ...] = ()

    def _fixed_values(self) -> dict[str, Any]:
        return {
            item.field.name: _known_wire_value(item.value)
            for item in self.fixed_initialization
        }


class PythonEnvironmentSpec(_RemoteValue):
    """One LanceDB Enterprise-managed Python environment source."""

    kind: str
    packages: tuple[str, ...] = ()
    channels: tuple[str, ...] = ()
    path: Optional[str] = None
    modules: tuple[str, ...] = ()
    image: Optional[str] = None
    system_packages: tuple[str, ...] = ()

    @model_validator(mode="before")
    @classmethod
    def _validate_registration_build(cls, value):
        if isinstance(value, Mapping):
            build = value.get("build")
            if build is not None and (not isinstance(build, Mapping) or build):
                raise TypeError(
                    "runtime.environment.build is unsupported "
                    "in typed Function registration"
                )
        return value


class PythonEnvironmentBuild(_RemoteValue):
    """Explicit primary package index URL reported on a Function version."""

    index_url: str


class RequestedPythonEnvironment(PythonEnvironmentSpec):
    """Python environment metadata reported on a Function version.

    ``build`` contains only the explicitly requested primary package index URL.
    An omitted ``build`` can still accompany extra indexes, other sources, or
    service defaults. See
    [ResolvedEnvironmentProvenance][lancedb.functions.ResolvedEnvironmentProvenance]
    for the sources reported by the build.
    """

    build: Optional[PythonEnvironmentBuild] = None

    @model_validator(mode="before")
    @classmethod
    def _validate_registration_build(cls, value):
        # Inspection accepts an authored model or a wire document with a build field.
        if isinstance(value, PythonEnvironmentSpec) and not isinstance(value, cls):
            return value._known_dict()
        return value

    @field_validator("build", mode="before")
    @classmethod
    def _read_primary_index(cls, build):
        if isinstance(build, PythonEnvironmentBuild):
            return build
        if isinstance(build, Mapping) and isinstance(build.get("index_url"), str):
            return {"index_url": build["index_url"]}
        return None


_HUGGING_FACE_MODEL_REPO = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$"
)
_HUGGING_FACE_REVISION = re.compile(r"^[0-9a-f]{40}$")


class HuggingFaceModel(_RemoteValue):
    """One immutable Hugging Face model snapshot required by a Function.

    ``revision`` is a full 40-character lowercase commit SHA, not a branch or
    tag. A Function may declare each repository once; separate versions of the
    same repository use separate Function versions. The service prepares the
    snapshot before initialization, so the model can load without a revision
    argument or a Hugging Face Hub request::

        @function(
            pip=["sentence-transformers==3.3.1"],
            models=[HuggingFaceModel(
                repo="sentence-transformers/all-MiniLM-L6-v2",
                revision="1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
            )],
        )
        class Embed:
            def __init__(self):
                from sentence_transformers import SentenceTransformer

                self.model = SentenceTransformer(
                    "sentence-transformers/all-MiniLM-L6-v2", device="cpu"
                )

            def __call__(self, text: str) -> list[float]:
                return self.model.encode(text).tolist()
    """

    repo: str = Field(
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$"
    )
    revision: str

    @field_validator("repo")
    @classmethod
    def _validate_repo(cls, value: str) -> str:
        if not _HUGGING_FACE_MODEL_REPO.fullmatch(value) or any(
            part in {".", ".."} for part in value.split("/")
        ):
            raise ValueError("model repo must be a Hugging Face owner/name")
        return value

    @field_validator("revision", mode="before")
    @classmethod
    def _validate_revision(cls, value: Any) -> str:
        if not isinstance(value, str) or not _HUGGING_FACE_REVISION.fullmatch(value):
            raise ValueError(
                "model revision must be a full 40-character lowercase commit SHA"
            )
        return value


class PythonRuntimeSpec(_RemoteValue):
    """Remote runtime definition with environment values.

    V1 supports ``kind="python"``. Newer runtime kinds remain readable, while
    their unknown payload fields are intentionally not retained by the client.
    ``kind="python_v2"`` requires ``gpu=True``. Its ``gpu_class`` records the
    requested operator-defined class or ``"any"`` for any eligible class;
    omitting it also accepts any eligible class. It does not identify the
    hardware selected for execution.
    """

    kind: str
    python_version: Optional[str] = None
    environment: Optional[PythonEnvironmentSpec] = None
    env: Optional[Mapping[str, str]] = None
    gpu: Optional[bool] = None
    gpu_class: Optional[str] = None
    gpus_per_worker: Optional[_PositiveUInt32] = None

    @model_validator(mode="before")
    @classmethod
    def _discard_unknown_runtime_payload(cls, value):
        if isinstance(value, Mapping):
            kind = value.get("kind")
            if isinstance(kind, str) and kind not in {"python", "python_v2"}:
                return {"kind": kind}
        return value

    @field_validator("gpu", mode="before")
    @classmethod
    def _validate_gpu_marker(cls, value):
        if value is None:
            return None
        return _validate_gpu_wire_marker(value)

    @field_validator("gpu_class", mode="before")
    @classmethod
    def _validate_gpu_class(cls, value):
        if value is None:
            return None
        return _validate_gpu_class_name(value)

    @model_validator(mode="after")
    def _validate_runtime_kind(self):
        if self.kind == "python":
            if self.python_version is None:
                raise ValueError("python runtime requires python_version")
            if self.environment is None:
                raise ValueError("python runtime requires environment")
            if self.gpu is not None:
                raise ValueError("python runtime with gpu requires kind='python_v2'")
            if self.gpu_class is not None:
                raise ValueError(
                    "python runtime with gpu_class requires kind='python_v2'"
                )
            if self.gpus_per_worker is not None:
                raise ValueError("gpus_per_worker requires kind='python_v2'")
        elif self.kind == "python_v2":
            if self.python_version is None:
                raise ValueError("python_v2 runtime requires python_version")
            if self.environment is None:
                raise ValueError("python_v2 runtime requires environment")
            if self.gpu is None:
                raise ValueError("python_v2 runtime requires gpu")
        else:
            object.__setattr__(self, "python_version", None)
            object.__setattr__(self, "environment", None)
            object.__setattr__(self, "env", None)
            object.__setattr__(self, "gpu", None)
            object.__setattr__(self, "gpu_class", None)
            object.__setattr__(self, "gpus_per_worker", None)
        return self

    @property
    def digest(self) -> str:
        """SHA-256 identity of the declared runtime, before building an image.

        Covers Python version, environment sources, environment variables, and
        GPU settings. Package and system-package order is ignored; conda channel
        order is preserved. Compare an authored runtime's digest with
        ``runtime_digest`` on [FunctionVersion][lancedb.functions.FunctionVersion].
        A version's projected runtime fields can omit inputs from that digest.
        This identity covers declared inputs; the installed contents of unpinned
        dependencies and the deployment's default base image can vary.
        """
        if self.kind not in {"python", "python_v2"}:
            raise ValueError(f"cannot digest unknown runtime kind {self.kind!r}")
        value = self._known_dict()
        if not value.get("env"):
            value.pop("env", None)
        environment = value["environment"]
        for field in ("packages", "system_packages"):
            if field in environment:
                environment[field] = sorted(environment[field])
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


class RequestedPythonRuntime(PythonRuntimeSpec):
    """Requested runtime metadata available during Function version inspection.

    The build view contains only an explicit primary package index URL. Other
    sources can be present even when the build view is absent. Compare the
    server's ``FunctionVersion.runtime_digest`` with the digest of an authored
    runtime. The inspection view can omit inputs needed to reproduce that digest.
    """

    environment: Optional[RequestedPythonEnvironment] = None

    @model_validator(mode="before")
    @classmethod
    def _discard_unknown_runtime_payload(cls, value):
        if isinstance(value, PythonRuntimeSpec) and not isinstance(value, cls):
            value = value._known_dict()
        return super()._discard_unknown_runtime_payload(value)


class FunctionImage(_RemoteValue):
    """A complete OCI Function image identified by its exact manifest digest.

    ``describe()`` and the concise representation inspect the descriptor without
    walking Pydantic model internals. Missing metadata is ``None`` (unknown).
    The current service does not report image platforms, base image or byte size;
    these cannot be inferred from the client's platform or the manifest digest.
    The full descriptor remains available through ``descriptor``.
    """

    manifest_digest: str
    descriptor: Mapping[str, Any]
    source: bool
    models: tuple[HuggingFaceModel, ...] = ()

    def describe(self) -> dict[str, Any]:
        """Return concise image details without fetching registry content.

        ``requires_gpu`` reflects a ``lance.cuda`` requirement in a v1
        descriptor, rather than promising compatibility with every GPU.
        ``platforms``, ``base_image`` and ``size_bytes`` are unavailable from
        the current wire contract and return ``None``.

        Examples
        --------
        >>> print(fn.image.describe())  # doctest: +SKIP
        """
        python = self.descriptor.get("python")
        requires = self.descriptor.get("requires")
        capabilities = (
            requires.get("capabilities") if isinstance(requires, Mapping) else None
        )
        known_capabilities = (
            self.descriptor.get("format_version") == 1
            and isinstance(capabilities, (list, tuple))
            and all(isinstance(item, Mapping) for item in capabilities)
        )
        cuda = (
            next(
                (item for item in capabilities if item.get("type") == "lance.cuda"),
                None,
            )
            if known_capabilities
            else None
        )
        python_version = python.get("version") if isinstance(python, Mapping) else None
        cuda_toolkit = cuda.get("cuda_toolkit") if cuda is not None else None
        return {
            "manifest_digest": self.manifest_digest,
            "python_version": python_version
            if isinstance(python_version, str)
            else None,
            "requires_gpu": cuda is not None if known_capabilities else None,
            "cuda_toolkit": cuda_toolkit if isinstance(cuda_toolkit, str) else None,
            "platforms": None,
            "base_image": None,
            "size_bytes": None,
        }

    def __repr_args__(self):
        for name, value in self.describe().items():
            if isinstance(value, str) and len(value) > 80:
                value = value[:77] + "..."
            yield name, value


class ResolvedPackage(_RemoteValue):
    """One installed Python distribution measured from a baked environment.

    ``version`` is the complete version reported by package metadata,
    including local labels such as ``+cu130``. ``source`` is present only when
    the submitted lock retained a per-package source; absent means unknown, not
    an inferred index.
    """

    name: str
    version: str
    source: Optional[str] = None


class ResolvedEnvironmentProvenance(_RemoteValue):
    """Sanitized source and accelerator provenance for a resolved environment.

    ``configured_index_urls`` and ``configured_find_links`` record build
    inputs. ``resolved_indexes`` records indexes visible in the submitted lock,
    so a configured source is not by itself evidence that a package came from
    it. Empty lists and absent fields remain absent; the client does not
    synthesize them.
    """

    configured_index_urls: tuple[str, ...] = ()
    configured_find_links: tuple[str, ...] = ()
    resolved_indexes: tuple[str, ...] = ()
    cuda_toolkit: Optional[str] = None
    torch_version: Optional[str] = None


class ResolvedEnvironment(_RemoteValue):
    """Actual installed distributions and registration warnings for one platform.

    A missing value means its measurement is unknown, not an empty
    installed-package list. Versions are retained verbatim, including local
    labels; package ``source`` is retained only when the producer recorded it.
    """

    packages: tuple[ResolvedPackage, ...]
    provenance: Optional[ResolvedEnvironmentProvenance] = None
    warnings: tuple[str, ...] = ()


class FunctionEnvironment(NamedTuple):
    """Requested and measured environment view for a Function version.

    This is a view over
    [FunctionVersion.runtime][lancedb.functions.FunctionVersion.runtime]
    and
    [FunctionVersion.resolved_environment][lancedb.functions.FunctionVersion.resolved_environment].
    It adds no wire field and performs no second parse. ``requested`` is the
    server's view of the runtime requested at registration. ``resolved`` is
    measured data and is ``None`` when unknown. For per-platform multiarchitecture
    measurements, use ``FunctionVersion.environment_report``.
    """

    requested: Optional[RequestedPythonRuntime]
    resolved: Optional[ResolvedEnvironment]


def _validate_object_version(value: str) -> str:
    if int(value) > 2**64 - 1:
        raise ValueError("Function version exceeds uint64")
    return value


_ObjectVersion = Annotated[
    str,
    Field(strict=True, pattern=r"^[1-9][0-9]*$"),
    AfterValidator(_validate_object_version),
]


class FunctionVersion(_RemoteValue):
    """A pinned object revision, independent of its executable image digest.

    Unknown top-level fields from newer servers are accepted for forward
    decoding, but they are not exposed on this value and are omitted from
    ``to_canonical_json()``. Known fields retain their complete values, while
    unknown fields inside the open ``image.descriptor`` mapping remain
    available.

    ``name`` and ``namespace_path`` identify the Function. Pass them to
    [get_function][lancedb.db.DBConnection.get_function] to look up the Function.
    An empty ``namespace_path`` is the root namespace.

    ``git_commit`` is the caller-supplied Git object ID, or ``None`` if unknown.
    Registering the same content again can update or clear this value without
    changing the version.

    ``source_digest`` identifies the registered source artifact, independently
    of the built ``image``. Compare it with
    ``definition.registration_request.artifact.digest`` to check whether a local
    [FunctionDefinition][lancedb.functions.FunctionDefinition] has the same source.
    It does not cover dependencies, environment variables, Python version, or
    GPU settings. Equal source digests alone do not mean a version can be reused.
    It is ``None`` when the server does not provide a source digest.

    ``runtime_digest`` identifies the declared environment inputs. Compare it
    with ``definition.registration_request.runtime.digest`` to check whether
    the local runtime matches. It is ``None`` for images built before runtime
    identity was exposed. A missing digest cannot establish a match. Reusing a
    version also requires matching the source and all other registration inputs,
    including signature, Secret bindings, models, and execution controls.

    ``input_storage`` describes the Storage Integration and effective input
    scope pinned at registration. Unbound versions have no input storage.

    ``gpu_class`` records the default GPU pool for this Function version.
    Column/MV creation and refresh can override it independently of the
    per-worker ``gpu_count`` in the requested runtime.

    ``batch_size``, ``max_concurrency``, ``row_timeout_seconds``,
    ``inline_init_timeout_seconds``, and ``result_stability`` retain the
    execution controls reported by the catalog. Missing settings are ``None``.

    ``runtime`` contains the requested runtime fields exposed by the SDK.
    The canonical runtime identity comes from ``runtime_digest``.
    ``resolved_environment`` is measured data for a single-platform image:
    actual package names and complete versions, optional per-package source,
    provenance, and registration warnings. ``resolved_environments`` is the
    corresponding map for a multiarchitecture image, keyed by OCI
    ``os/architecture``. It is never flattened into an aggregate package list.
    ``None`` or an empty map means the measurement is unknown. ``environment``
    is a convenience view with ``requested`` and ``resolved`` members over the
    same fields.
    """

    name: str
    namespace_path: tuple[str, ...] = ()
    object_id: str
    location: str
    version: _ObjectVersion
    image: FunctionImage
    source_digest: Optional[str] = None
    git_commit: Optional[str] = None
    runtime_digest: Optional[str] = None
    signature: FunctionSignature
    secret_bindings: tuple[SecretBinding, ...] = ()
    input_storage: Optional[Mapping[str, Any]] = None
    created_at_millis: int
    metadata: Mapping[str, str]
    disabled: bool
    gpu_class: Optional[str] = None
    batch_size: Optional[int] = None
    max_concurrency: Optional[int] = None
    total_cpu_millis: Optional[_PositiveUInt64] = None
    total_memory_bytes: Optional[_PositiveUInt64] = None
    total_gpu_count: Optional[_UInt32] = None
    row_timeout_seconds: Optional[float] = None
    inline_init_timeout_seconds: Optional[_InlineInitTimeoutSeconds] = None
    result_stability: Optional[str] = None
    runtime: Optional[RequestedPythonRuntime] = None
    resolved_environment: Optional[ResolvedEnvironment] = None
    resolved_environments: Mapping[str, ResolvedEnvironment] = Field(
        default_factory=dict
    )

    @field_validator("batch_size", mode="before")
    @classmethod
    def _validate_batch_size(cls, value):
        return _validate_batch_size(value)

    @field_validator("max_concurrency", mode="before")
    @classmethod
    def _validate_max_concurrency(cls, value):
        return _validate_max_concurrency(value)

    @field_validator("row_timeout_seconds", mode="before")
    @classmethod
    def _validate_row_timeout(cls, value):
        return _validate_row_timeout(value)

    @property
    def environment(self) -> FunctionEnvironment:
        """Requested and measured environment without adding a second parser."""
        return FunctionEnvironment(
            requested=self.runtime,
            resolved=self.resolved_environment,
        )

    @property
    def environment_report(self) -> Mapping[str, ResolvedEnvironment]:
        """Per-platform measured reports, keyed by OCI ``os/architecture``.

        This is the same map as ``resolved_environments`` and is never
        flattened. Single-platform images use ``resolved_environment`` instead;
        an absent platform means its measurement is unknown.
        """
        return self.resolved_environments

    def __call__(self, **arguments: Any) -> FunctionApplication:
        """Bind this exact version to named table columns and constant inputs.

        Every input must be a direct [lancedb.col][lancedb.expr.col]
        reference or [lancedb.lit][lancedb.expr.lit] constant. Constants support
        integers, strings, booleans, and null; floating-point, binary and
        temporal literals are not in the canonical Function input contract.
        The Enterprise service must support literal bindings and validates
        constants against this exact version's input signature. To change a
        constant, redeclare the column using the same Function version.

        A Function that declares initialization fields takes their
        values as further keyword arguments; they are constants of this
        binding, fixed for every row, and every instance the binding runs is
        created with them. A non-nullable field without a default must be
        given; an omitted nullable field is null, and the Function's own
        default applies to a null value.

        The returned application is immutable and retains a named-struct
        output as one binding, so every row's sibling values come from one
        logical Function evaluation. Map result fields to table columns with
        [FunctionApplication.rename][lancedb.functions.FunctionApplication.rename],
        then pass the application to
        [Table.add_columns][lancedb.table.Table.add_columns].

        Examples
        --------
        >>> from lancedb import col
        >>> application = function(  # doctest: +SKIP
        ...     title=col("title"),
        ...     body=col("body"),
        ... ).rename(columns={
        ...     "normalized_text": "search_text",
        ...     "token_count": "search_token_count",
        ... })
        >>> table.add_columns(application)  # doctest: +SKIP
        >>> table.add_columns({  # doctest: +SKIP
        ...     "embedding": embed(text=col("body"), model="small", dimensions=512)
        ... })
        """
        from lancedb.expr import Expr, _NOT_LITERAL

        parameters = tuple(parameter.name for parameter in self.signature.inputs)
        fields = {field.name: field for field in self.signature.initialization}
        missing = [parameter for parameter in parameters if parameter not in arguments]
        missing_initialization = [
            name
            for name, field in fields.items()
            if not field.nullable and name not in arguments
        ]
        unknown = sorted(set(arguments) - set(parameters) - set(fields))
        if missing or missing_initialization or unknown:
            details = []
            if missing:
                details.append(f"missing inputs: {missing!r}")
            if missing_initialization:
                details.append(f"missing initialization: {missing_initialization!r}")
            if unknown:
                details.append(f"unknown arguments: {unknown!r}")
            raise TypeError("invalid Function arguments (" + "; ".join(details) + ")")

        bindings = []
        for parameter in parameters:
            value = arguments[parameter]
            if isinstance(value, Expr) and value._literal_value is not _NOT_LITERAL:
                bindings.append(
                    ApplicationInput(
                        parameter=parameter,
                        kind="literal",
                        value=value._literal_value,
                    )
                )
            elif isinstance(value, Expr) and value._column_path is not None:
                bindings.append(
                    ApplicationInput(
                        parameter=parameter,
                        kind="column",
                        value={"path": value._column_path},
                    )
                )
            else:
                raise TypeError(
                    f"Function input {parameter!r} must be a direct col(...) reference "
                    "or lit(...) constant"
                )
        initialization = {}
        for name in fields:
            if name in arguments:
                initialization[name] = _initialization_value(name, arguments[name])
        return FunctionApplication(
            function=FunctionVersionRef(
                name=self.name,
                namespace_path=self.namespace_path,
                object_id=self.object_id,
                location=self.location,
                version=self.version,
                manifest_digest=self.image.manifest_digest,
            ),
            inputs=tuple(bindings),
            output=self.signature.output,
            initialization=initialization,
        )


def _initialization_value(name: str, value: Any) -> Any:
    """One initialization value as plain JSON; the service checks its type."""
    from lancedb.expr import Expr

    def plain(value):
        if isinstance(value, Expr):
            raise TypeError(
                f"initialization field {name!r} takes a constant, not a column "
                "expression; every row of a binding shares one initialization"
            )
        if value is None or type(value) in (bool, int, str):
            return value
        if type(value) is float:
            if not math.isfinite(value):
                raise ValueError(
                    f"initialization field {name!r} must be finite, got {value!r}"
                )
            return value
        if isinstance(value, (list, tuple)):
            return [plain(child) for child in value]
        if isinstance(value, Mapping) and all(isinstance(key, str) for key in value):
            return {key: plain(child) for key, child in value.items()}
        raise TypeError(
            f"initialization field {name!r} takes booleans, numbers, strings, "
            f"lists, and string-keyed mappings, got {type(value).__name__}"
        )

    return plain(value)


class FunctionRegistrationRequest(_RemoteValue):
    """Stable remote registration envelope produced by :func:`function`.

    Credential values deliberately have no field here. The only secret-shaped
    thing a client sends is ``secret_bindings``: the name of a Secret the
    database already holds, which the remote service resolves at execution.
    ``refresh_lock`` is a per-registration action that leaves the Function's
    source and runtime identities unchanged. Its false default is omitted from
    canonical JSON. The typed registration API accepts authored runtimes and
    rejects nonempty ``runtime.environment.build`` settings.
    """

    name: str
    artifact: FunctionArtifactRequest
    signature: FunctionSignature
    runtime: PythonRuntimeSpec
    batch_size: Optional[int] = None
    max_concurrency: Optional[int] = None
    total_cpu_millis: Optional[_PositiveUInt64] = None
    total_memory_bytes: Optional[_PositiveUInt64] = None
    total_gpu_count: Optional[_UInt32] = None
    row_timeout_seconds: Optional[float] = None
    inline_init_timeout_seconds: Optional[_InlineInitTimeoutSeconds] = None
    retry_policy: Optional[FunctionRetryPolicy] = None
    error_classification: Optional[FunctionErrorClassification] = None
    result_stability: Optional[_FunctionResultStability] = None
    secret_bindings: tuple[SecretBinding, ...] = ()
    storage_integration: Optional[str] = None
    storage_integration_scope: Optional[str] = None
    storage_integration_kms_key_arn: Optional[str] = None
    models: tuple[HuggingFaceModel, ...] = ()
    refresh_lock: bool = False

    @model_validator(mode="after")
    def _validate_retry_mode(self):
        if self.retry_policy is not None and self.error_classification is not None:
            raise ValueError(
                "error_classification and retry_policy cannot be used together"
            )
        return self

    @field_validator("batch_size", mode="before")
    @classmethod
    def _validate_batch_size(cls, value):
        return _validate_batch_size(value)

    @field_validator("max_concurrency", mode="before")
    @classmethod
    def _validate_max_concurrency(cls, value):
        return _validate_max_concurrency(value)

    @field_validator("row_timeout_seconds", mode="before")
    @classmethod
    def _validate_row_timeout(cls, value):
        return _validate_row_timeout(value)

    @field_validator("refresh_lock", mode="before")
    @classmethod
    def _validate_refresh_lock(cls, value):
        return _validate_refresh_lock(value)

    @field_validator("runtime", mode="before")
    @classmethod
    def _require_authored_runtime(cls, runtime):
        if isinstance(runtime, RequestedPythonRuntime) or (
            isinstance(runtime, PythonRuntimeSpec)
            and isinstance(runtime.environment, RequestedPythonEnvironment)
        ):
            raise TypeError(
                "Function version runtime metadata is for inspection only; "
                "register an authored @function definition"
            )
        return runtime

    def to_canonical_json(self) -> str:
        """Encode the authored request for Function registration."""
        self._require_authored_runtime(self.runtime)
        return super().to_canonical_json()

    def _with_input_storage(
        self, options: Mapping[str, str]
    ) -> FunctionRegistrationRequest:
        if not options:
            return self
        return self._copy(update=options)

    def with_refresh_lock(self, refresh_lock: bool) -> FunctionRegistrationRequest:
        """Return this request with the registration-time refresh action set."""
        refresh_lock = _validate_refresh_lock(refresh_lock)
        if self.refresh_lock == refresh_lock:
            return self
        return self._copy(update={"refresh_lock": refresh_lock})


class FunctionVersionRef(_OpenRemoteValue):
    name: str
    namespace_path: tuple[str, ...] = ()
    object_id: str
    location: str
    version: _ObjectVersion
    manifest_digest: str


class ApplicationInput(_OpenRemoteValue):
    """One parameter value.

    Slice 1 freezes integers, strings, booleans, nulls, arrays, and objects.
    Floating-point literal encoding is deferred until Python authoring is
    introduced with a language-neutral numeric representation.
    """

    parameter: str
    kind: str
    value: Any

    @field_validator("value")
    @classmethod
    def _validate_value(cls, value):
        return _validate_literal(value)


class FunctionApplication(_OpenRemoteValue):
    """Immutable pre-declaration application of an exact Function version.

    A named-struct output remains one application through table
    declaration and execution.
    [FunctionApplication.rename][lancedb.functions.FunctionApplication.rename]
    records the result-field to table-column mapping without splitting sibling
    outputs into separate UDF calls.
    """

    function: FunctionVersionRef
    inputs: tuple[ApplicationInput, ...]
    output: FunctionOutput
    columns: Mapping[str, str] = Field(default_factory=dict)
    # Transport JSON: the service validates it against the Function's
    # initialization schema and persists the Arrow row in the binding, so it is
    # never hashed and floating-point values are allowed.
    initialization: Mapping[str, Any] = Field(default_factory=dict)

    def _known_dict(self) -> dict[str, Any]:
        value = super()._known_dict()
        for name in self._unknown_field_names():
            value.pop(name, None)
        return value

    def _ensure_declarable(self) -> None:
        unknown = {f"application.{name}" for name in self._unknown_field_names()}
        unknown.update(
            f"function.{name}" for name in self.function._unknown_field_names()
        )
        for index, input_value in enumerate(self.inputs):
            unknown.update(
                f"inputs[{index}].{name}" for name in input_value._unknown_field_names()
            )
        unknown.update(f"output.{name}" for name in self.output._unknown_field_names())
        for index, field in enumerate(self.output.fields):
            unknown.update(
                f"output.fields[{index}].{name}"
                for name in field._unknown_field_names()
            )
        if unknown:
            raise ValueError(
                "Function application contains fields from a newer contract: "
                f"{sorted(unknown)!r}"
            )

    def rename(self, *, columns: Mapping[str, str]) -> FunctionApplication:
        """Return a copy with result-field to table-column aliases."""
        if self.output.kind not in ("named_struct", "named_struct_blob_writer"):
            raise ValueError("rename(columns=...) requires a named-struct application")
        result_fields = {field.name for field in self.output.fields}
        unknown = set(columns) - result_fields
        if unknown:
            raise ValueError(f"unknown Function result fields: {sorted(unknown)!r}")
        merged = dict(self.columns)
        merged.update(columns)
        destinations = tuple(
            merged.get(field.name, field.name) for field in self.output.fields
        )
        if len(set(destinations)) != len(destinations):
            raise ValueError("FunctionApplication rename destinations must be unique")
        return self._copy(update={"columns": merged})


class InputBinding(_RemoteValue):
    parameter: str
    field_id: _Int32
    field_path: str
    arrow_type: str
    nullable: bool


class LiteralInputBinding(_RemoteValue):
    """Constant supplied to a Function parameter for every input row."""

    parameter: str
    value: Any

    @field_validator("value")
    @classmethod
    def _validate_value(cls, value):
        return _validate_literal(value)


class ExpressionInputBinding(_RemoteValue):
    """SQL expression over the row supplied to a Function parameter."""

    parameter: str
    expression: str
    columns: tuple[str, ...]
    """Canonical paths of the columns the expression reads."""


class OutputMapping(_RemoteValue):
    """One stable result-field mapping."""

    result_field: str
    output_name: str
    output_field_id: _Int32
    output_ordinal: _UInt32
    arrow_type: str
    nullable: bool


class AssignmentMapping(_RemoteValue):
    """Internal physical column preserving flattened struct validity."""

    output_name: str
    output_field_id: _Int32


class FunctionBinding(_RemoteValue):
    """Immutable Function binding persisted by the Enterprise table service."""

    binding_id: str
    function: FunctionVersionRef
    inputs: tuple[InputBinding, ...]
    literal_inputs: tuple[LiteralInputBinding, ...] = ()
    expression_inputs: tuple[ExpressionInputBinding, ...] = ()
    outputs: tuple[OutputMapping, ...]
    assignment: Optional[AssignmentMapping] = None
    input_schema: Optional[Mapping[str, Any]] = None
    output_schema: Optional[Mapping[str, Any]] = None
    initialization: Optional[str] = None
    """Standard base64 of the validated one-row Arrow IPC initialization stream."""

    @model_validator(mode="after")
    def _validate_input_parameters(self):
        parameters = [
            input.parameter
            for input in (*self.inputs, *self.literal_inputs, *self.expression_inputs)
        ]
        if len(parameters) != len(set(parameters)):
            raise ValueError("Function binding input parameters must be unique")
        return self

    def initialization_row(self) -> Optional[dict[str, Any]]:
        """The initialization values this binding creates instances with."""
        if self.initialization is None:
            return None
        reader = pa.ipc.open_stream(base64.b64decode(self.initialization))
        return reader.read_all().to_pylist()[0]


class FunctionErrorGroup(_RemoteValue):
    """A grouped cause among returned Function failures."""

    column: str
    error_type: str
    error_message: str
    rows_failed: _UInt64


class FunctionValueProvenance(_RemoteValue):
    """Stable row ID and status, with producer details for known values."""

    row_id: _UInt64
    status: Literal["known", "unknown", "row_not_found"]
    object_id: Optional[str] = None
    manifest_digest: Optional[str] = None
    version: Optional[str] = None
    job_id: Optional[str] = None
    source_version: Optional[_UInt64] = None
    published_version: Optional[_UInt64] = None

    @field_validator("row_id", mode="before")
    @classmethod
    def _parse_decimal_row_id(cls, value: Any) -> Any:
        if isinstance(value, str) and value.isascii() and value.isdecimal():
            return int(value)
        return value


class FunctionProvenance(_RemoteValue):
    """Complete answers for the selected rows at a table snapshot."""

    records: tuple[FunctionValueProvenance, ...]


class _FunctionErrors:
    """Current Function failures, with grouped causes and source-row lookup.

    Check ``truncated`` and ``fragments`` before treating a listing as complete.
    ``history=True`` on ``table.function_errors`` returns retained past records.
    """

    def __init__(self, raw: Any, table: Any, *, history: bool = False):
        self._raw = raw
        self._table = table
        self._history = history
        self.records = raw.records
        self.fragments = raw.fragments
        self.truncated = raw.truncated
        self.page_token = getattr(raw, "page_token", None)

    def __repr__(self) -> str:
        return repr(self._raw)

    def as_sync(self, table: Any) -> FunctionErrors:
        return FunctionErrors(self._raw, table, history=self._history)

    def summary(self) -> list[FunctionErrorGroup]:
        """Group returned failures by column, exception class, and message.

        Raises when records are incomplete, so sampled counts cannot be mistaken
        for totals. Narrow the request by column or job, or raise its limit.
        """
        if (getattr(self._raw, "workflow_version", None) or 0) < 1:
            raise NotImplementedError(
                "The server does not support the current Function failure workflow"
            )
        if (
            self.truncated
            or self.fragments
            or any(
                record.row_offset is None and record.input is None
                for record in self.records
            )
        ):
            raise ValueError(
                "Function errors are incomplete; narrow the request or raise limit"
            )
        groups: dict[tuple[str, str, str], int] = {}
        for record in self.records:
            if record.row_offset is None and record.input is None:
                continue
            message = record.error_message
            if record.input is not None:
                message = message.split("\nSource input: ", 1)[0].split(
                    "\nFunction input ", 1
                )[0]
            key = (record.column, record.error_type, message)
            groups[key] = groups.get(key, 0) + 1
        return [
            FunctionErrorGroup(
                column=column, error_type=kind, error_message=message, rows_failed=count
            )
            for (column, kind, message), count in sorted(groups.items())
        ]

    def _identities(self) -> dict[tuple[str, int], list[Any]]:
        if (getattr(self._raw, "workflow_version", None) or 0) < 1:
            raise NotImplementedError(
                "The server does not support the current Function failure workflow"
            )
        if self._history:
            raise ValueError(
                "Source-row lookup requires current failures; "
                "read retained history through records"
            )
        if self.truncated or self.fragments:
            raise ValueError(
                "Function errors are incomplete; narrow the request or raise limit"
            )
        result = {}
        for record in self.records:
            if record.input is not None or record.row_offset is None:
                raise ValueError(
                    "This error names a Function invocation; "
                    "inspect its input source identities"
                )
            identity = (
                record.row_id if record.row_id is not None else record.row_address
            )
            if identity is None:
                raise ValueError("This error has no source row identity")
            key = ("_rowid" if record.row_id is not None else "_rowaddr", identity)
            result.setdefault(key, []).append(record)
        return result

    def _predicate(self, identities: dict[tuple[str, int], list[Any]]) -> str:
        clauses = []
        for field in ("_rowid", "_rowaddr"):
            selected = [identity for (kind, identity) in identities if kind == field]
            if selected:
                clauses.append(field + " IN (" + ",".join(map(str, selected)) + ")")
        return " OR ".join(clauses) if clauses else "false"

    def _join_rows(
        self, rows: pa.Table, identities: dict[tuple[str, int], list[Any]]
    ) -> pa.Table:
        matches = []
        indices = []
        found = set()
        for index, (row_id, address) in enumerate(
            zip(rows.column("_rowid").to_pylist(), rows.column("_rowaddr").to_pylist())
        ):
            for key in (("_rowid", row_id), ("_rowaddr", address)):
                for record in identities.get(key, []):
                    found.add(key)
                    indices.append(index)
                    matches.append(record)
        if found != identities.keys():
            raise ValueError(
                "Some failed inputs are no longer addressable in this snapshot; "
                "refresh the error listing or use a historical snapshot"
            )
        rows = rows.take(pa.array(indices, type=pa.int64()))
        fields = [
            "column",
            "error_type",
            "error_message",
            "attempts",
            "function_version",
            "job_id",
            "first_seen_at_millis",
            "last_seen_at_millis",
            "quarantined",
        ]
        arrays = [
            pa.array([getattr(record, field) for record in matches]) for field in fields
        ]
        if "__function_error" in rows.column_names:
            raise ValueError("Source columns already contain __function_error")
        return rows.append_column(
            "__function_error", pa.StructArray.from_arrays(arrays, names=fields)
        )


class FunctionErrors(_FunctionErrors):
    """Current failures with grouped causes and synchronous source-row lookup."""

    def rows(self, columns: Optional[list[str]] = None) -> pa.Table:
        """Return current failing inputs with a ``__function_error`` struct.

        Row IDs come from the error records. The server joins stable identities
        correctly after compaction; callers need no physical-address arithmetic.
        """
        identities = self._identities()
        predicate = self._predicate(identities)
        query = (
            self._table.search()
            .where(predicate)
            .with_row_id(True)
            .with_row_address()
            .limit(max(1, len(identities)))
        )
        selected = list(self._table.schema.names if columns is None else columns)
        selected.extend(name for name in ("_rowid", "_rowaddr") if name not in selected)
        query = query.select(selected)
        return self._join_rows(query.to_arrow(), identities)


class AsyncFunctionErrors(_FunctionErrors):
    """Current Function failures returned by an asynchronous table."""

    async def rows(self, columns: Optional[list[str]] = None) -> pa.Table:
        """Return current failing inputs with their ``__function_error`` metadata."""
        identities = self._identities()
        predicate = self._predicate(identities)
        query = (
            self._table.query()
            .where(predicate)
            .with_row_id()
            .with_row_address()
            .limit(max(1, len(identities)))
        )
        selected = list(
            (await self._table.schema()).names if columns is None else columns
        )
        selected.extend(name for name in ("_rowid", "_rowaddr") if name not in selected)
        query = query.select(selected)
        return self._join_rows(await query.to_arrow(), identities)


class RefreshColumnResult(_RemoteValue):
    """Terminal result of an expression-backed or Function-backed refresh Job.

    LanceDB Embedded jobs produce this value in process. LanceDB Enterprise
    decodes the same value from the durable server-job terminal payload.

    Row counters describe logical rows planned for this refresh, not user-code
    calls or retry attempts. ``rows_assigned`` counts rows successfully written
    with an output value, ``rows_failed`` counts rows whose computation failed,
    and ``rows_remaining`` counts planned rows neither assigned nor terminally
    skipped. Rows already counted in ``rows_failed`` are covered and are not
    counted again in ``rows_remaining``.

    For example, a refresh over 2,001 logical rows that assigns 1,891 values and
    fails 110 rows reports ``rows_assigned=1,891``, ``rows_failed=110``, and
    ``rows_remaining=0``. Its failure-rate denominator is those 2,001 logical
    rows, not the number of execution attempts.
    """

    rows_assigned: _UInt64
    """Number of logical rows successfully assigned an output value by this
    refresh. Each row counts once, regardless of retry attempts, and failed rows
    are not included."""

    rows_failed: _UInt64
    """Number of logical rows whose computation failed. Rows deferred because
    an input was not ready are not failures."""

    rows_remaining: _UInt64
    """Number of planned logical rows neither assigned nor terminally skipped.
    Rows already counted in ``rows_failed`` are covered and are not counted
    again."""

    source_version: _UInt64
    """Exact table version the refresh read."""

    published_version: Optional[_UInt64] = None
    error_groups: tuple[FunctionErrorGroup, ...] = ()
    error_groups_truncated: bool = False
    """Table version made visible by the refresh, when one was published."""

    @property
    def rows_filled(self) -> int:
        """Deprecated compatibility alias for :attr:`rows_assigned`.

        The value is the same successful logical-row count; it does not count
        execution attempts.
        """
        return self.rows_assigned

    @property
    def version(self) -> Optional[int]:
        """Deprecated compatibility alias for :attr:`published_version`."""
        return self.published_version


_FUNCTION_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# Digest-pinned only; the server checks the host and repository grammar.
_IMAGE_REFERENCE = re.compile(r"^[^/@\s]+/[^@\s]+@sha256:[0-9a-f]{64}$")

_FUNCTION_BLOB_V2_TYPE = "blob_v2"


class _ReferenceType(NamedTuple):
    """An input-only parameter type the worker passes by reference."""

    #: The server parameter type the annotation declares.
    arrow_type: str
    #: The `lance_blob` class the worker passes for it.
    worker_class: str


# Input-only parameter types the worker passes by reference, keyed by the
# annotation that declares each.
_REFERENCE_TYPES = {
    Video: _ReferenceType("video", "FileRef"),
    MCAP: _ReferenceType("mcap", "FileRef"),
    VideoClip: _ReferenceType("video_clip", "Clip"),
    MCAPClip: _ReferenceType("mcap_clip", "Clip"),
}


def _reference_type(annotation: Any) -> Optional[_ReferenceType]:
    """The parameter type `annotation` declares, if the worker passes it by
    reference. Compared by identity: `annotation` may be any global value."""
    return next(
        (kind for cls, kind in _REFERENCE_TYPES.items() if annotation is cls),
        None,
    )


_ARROW_EXTENSION_NAME_KEY = "ARROW:extension:name"
_BLOB_V2_EXTENSION_NAME = "lance.blob.v2"
_NESTED_BLOB_COLLECTION_ERROR = (
    "unsupported Arrow type for Function signature: Blob v2 fields nested under "
    "collection types are not supported"
)


_GRAMMAR_PRIMITIVES = (
    (pa.bool_(), "bool"),
    (pa.int8(), "int8"),
    (pa.int16(), "int16"),
    (pa.int32(), "int32"),
    (pa.int64(), "int64"),
    (pa.uint8(), "uint8"),
    (pa.uint16(), "uint16"),
    (pa.uint32(), "uint32"),
    (pa.uint64(), "uint64"),
    (pa.float16(), "float16"),
    (pa.float32(), "float32"),
    (pa.float64(), "float64"),
    (pa.string(), "utf8"),
    (pa.large_string(), "large_utf8"),
    (pa.binary(), "binary"),
    (pa.large_binary(), "large_binary"),
    (pa.date32(), "date32"),
    (pa.date64(), "date64"),
)
_FUNCTION_TIMEUNITS = ("s", "ms", "us", "ns")


def _canonical_arrow_type(
    data_type: pa.DataType, *, collection_blobs: bool = False
) -> str:
    """The compact Function grammar, or canonical exact JSON for nested types."""
    grammar = _grammar_arrow_type(data_type)
    if grammar is not None:
        return grammar
    exact = _exact_arrow_type(data_type, collection_blobs=collection_blobs)
    return json.dumps(exact, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _grammar_arrow_type(data_type: pa.DataType) -> Optional[str]:
    for candidate, name in _GRAMMAR_PRIMITIVES:
        if data_type == candidate:
            return name
    if pa.types.is_list(data_type) or pa.types.is_large_list(data_type):
        item = _grammar_list_item(data_type)
        if item is None:
            return None
        prefix = "list" if pa.types.is_list(data_type) else "large_list"
        return f"{prefix}<{item}>"
    if pa.types.is_fixed_size_list(data_type) and data_type.list_size > 0:
        item = _grammar_list_item(data_type)
        if item is not None:
            return f"fixed_size_list<{item}, {data_type.list_size}>"
    return None


def _grammar_list_item(data_type: pa.DataType) -> Optional[str]:
    """The grammar names only the item type; it always means a non-nullable
    child called `item`, so other child properties require exact JSON."""
    child = data_type.value_field
    if child.name != "item" or child.nullable or child.metadata:
        return None
    return _grammar_arrow_type(child.type)


def _validate_exact_arrow_field(
    field: pa.Field, *, allow_blob_writer: bool = False
) -> None:
    if not field.name:
        raise TypeError(
            "unsupported Arrow type for Function signature: field names "
            "must not be empty"
        )
    metadata = field.metadata or {}
    is_blob = _is_blob_v2_field(field)
    if allow_blob_writer and _BLOB_WRITER_METADATA_KEY in metadata:
        if not is_blob or metadata[_BLOB_WRITER_METADATA_KEY] != b"true":
            raise TypeError("BlobWriter output requires a Blob v2 field marked true")
        metadata = {
            key: value
            for key, value in metadata.items()
            if key != _BLOB_WRITER_METADATA_KEY
        }
    if is_blob:
        if not _has_supported_blob_v2_layout(field):
            raise TypeError(
                "unsupported Arrow type for Function signature: lance.blob.v2 "
                f"requires a supported Blob storage layout, got {field}"
            )
        if metadata and metadata != {
            _ARROW_EXTENSION_NAME_KEY.encode(): _BLOB_V2_EXTENSION_NAME.encode()
        }:
            raise TypeError(
                "unsupported Arrow type for Function signature: lance.blob.v2 "
                "field metadata must contain only its canonical extension marker"
            )
    elif metadata:
        raise TypeError(
            "unsupported Arrow type for Function signature: field metadata "
            f"is not supported, got {field}"
        )


def _has_supported_blob_v2_layout(field: pa.Field) -> bool:
    data_type = field.type
    if isinstance(data_type, pa.ExtensionType):
        data_type = data_type.storage_type
    if not pa.types.is_struct(data_type):
        return False

    fields = tuple(data_type)

    def matches(spec, compare_nullable) -> bool:
        return len(fields) == len(spec) and all(
            actual.name == name
            and actual.type == expected_type
            and (not check_nullable or actual.nullable == nullable)
            for actual, (name, expected_type, nullable), check_nullable in zip(
                fields, spec, compare_nullable
            )
        )

    logical_minimal = (
        ("data", pa.large_binary(), True),
        ("uri", pa.utf8(), True),
    )
    logical_full = logical_minimal + (
        ("position", pa.uint64(), True),
        ("size", pa.uint64(), True),
    )
    prepared = (
        ("kind", pa.uint8(), True),
        ("data", pa.large_binary(), True),
        ("uri", pa.utf8(), True),
        ("blob_id", pa.uint32(), True),
        ("blob_size", pa.uint64(), True),
        ("position", pa.uint64(), True),
    )
    descriptor = (
        ("kind", pa.uint8(), False),
        ("position", pa.uint64(), False),
        ("size", pa.uint64(), False),
        ("blob_id", pa.uint32(), False),
        ("blob_uri", pa.utf8(), False),
    )
    return (
        matches(logical_minimal, (True, True))
        or matches(logical_full, (True, True, False, False))
        or matches(prepared, (True,) * len(prepared))
        or matches(descriptor, (False,) * len(descriptor))
    )


def _canonical_arrow_field(field: pa.Field, *, collection_blobs: bool = False) -> str:
    """``collection_blobs`` admits Blob v2 under a list, which only outputs support."""
    _validate_exact_arrow_field(field, allow_blob_writer=collection_blobs)
    if _is_blob_v2_field(field):
        return _FUNCTION_BLOB_V2_TYPE
    return _canonical_arrow_type(field.type, collection_blobs=collection_blobs)


def _blob_storage_type(field: pa.Field) -> pa.DataType:
    data_type = field.type
    if isinstance(data_type, pa.ExtensionType):
        return data_type.storage_type
    return data_type


def _exact_blob_storage_type(field: pa.Field) -> dict[str, Any]:
    storage = _blob_storage_type(field)
    if not pa.types.is_struct(storage):
        raise TypeError(
            "unsupported Arrow type for Function signature: lance.blob.v2 "
            "requires struct storage"
        )
    return {
        "type": "struct",
        "fields": [
            {
                "name": child.name,
                "nullable": child.nullable,
                "type": _exact_arrow_type(child.type),
            }
            for child in storage
        ],
    }


def _data_type_has_blob_v2(data_type: pa.DataType) -> bool:
    if pa.types.is_struct(data_type):
        return any(
            _is_blob_v2_field(field) or _data_type_has_blob_v2(field.type)
            for field in data_type
        )
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        field = data_type.value_field
        return _is_blob_v2_field(field) or _data_type_has_blob_v2(field.type)
    if pa.types.is_map(data_type):
        return any(
            _is_blob_v2_field(field) or _data_type_has_blob_v2(field.type)
            for field in (data_type.key_field, data_type.item_field)
        )
    return False


def _exact_arrow_field(
    field: pa.Field,
    *,
    inside_collection: bool = False,
    collection_blobs: bool = False,
) -> dict[str, Any]:
    is_blob = _is_blob_v2_field(field)
    if is_blob and inside_collection and not collection_blobs:
        raise TypeError(_NESTED_BLOB_COLLECTION_ERROR)
    _validate_exact_arrow_field(field, allow_blob_writer=collection_blobs)
    if is_blob:
        return {
            "name": field.name,
            "nullable": field.nullable,
            "type": _exact_blob_storage_type(field),
            "metadata": {
                _ARROW_EXTENSION_NAME_KEY: _BLOB_V2_EXTENSION_NAME,
            },
        }
    value = {
        "name": field.name,
        "nullable": field.nullable,
        "type": _exact_arrow_type(
            field.type,
            inside_collection=inside_collection,
            collection_blobs=collection_blobs,
        ),
    }
    return value


def _exact_arrow_type(
    data_type: pa.DataType,
    *,
    inside_collection: bool = False,
    collection_blobs: bool = False,
) -> dict[str, Any]:
    for candidate, name in _GRAMMAR_PRIMITIVES:
        if data_type == candidate:
            return {"type": name}
    if pa.types.is_decimal128(data_type) or pa.types.is_decimal256(data_type):
        return {
            "type": (
                "decimal128" if pa.types.is_decimal128(data_type) else "decimal256"
            ),
            "length": data_type.precision * 1000 + data_type.scale,
        }
    if pa.types.is_timestamp(data_type):
        unit = data_type.unit
        if unit not in _FUNCTION_TIMEUNITS:
            raise TypeError(f"unsupported Function timestamp unit: {unit!r}")
        timezone = data_type.tz
        if timezone == "-":
            raise TypeError(
                "unsupported Function timestamp timezone: '-' is reserved for "
                "no timezone"
            )
        if unit == "us" and timezone is None:
            return {"type": "timestamp"}
        return {"type": f"timestamp:{unit}:{timezone if timezone is not None else '-'}"}
    if pa.types.is_duration(data_type):
        unit = data_type.unit
        if unit not in _FUNCTION_TIMEUNITS:
            raise TypeError(f"unsupported Function duration unit: {unit!r}")
        if unit == "us":
            return {"type": "duration"}
        return {"type": f"duration:{unit}"}
    if pa.types.is_struct(data_type):
        fields = list(data_type)
        names = [field.name for field in fields]
        if not fields or len(set(names)) != len(names):
            raise TypeError(
                "unsupported Arrow type for Function signature: structs must have "
                "non-empty, uniquely named fields"
            )
        return {
            "type": "struct",
            "fields": [
                _exact_arrow_field(
                    field,
                    inside_collection=inside_collection,
                    collection_blobs=collection_blobs,
                )
                for field in fields
            ],
        }
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        if pa.types.is_fixed_size_list(data_type):
            if data_type.value_field.name != "item":
                raise TypeError(
                    "unsupported Arrow type for Function signature: fixed-size list "
                    "items must be named 'item'"
                )
            if data_type.list_size <= 0:
                raise TypeError(
                    f"unsupported Arrow type for Function signature: {data_type}"
                )
        value: dict[str, Any] = {
            "type": (
                "list"
                if pa.types.is_list(data_type)
                else "large_list"
                if pa.types.is_large_list(data_type)
                else "fixed_size_list"
            ),
            "fields": [
                _exact_arrow_field(
                    data_type.value_field,
                    inside_collection=True,
                    # Lance stores Blob v2 under list and large_list only.
                    collection_blobs=collection_blobs
                    and not pa.types.is_fixed_size_list(data_type),
                )
            ],
        }
        if pa.types.is_fixed_size_list(data_type):
            value["length"] = data_type.list_size
        return value
    if pa.types.is_map(data_type):
        if data_type.keys_sorted:
            raise TypeError(
                "unsupported Arrow type for Function signature: map keys_sorted=true "
                "is not supported"
            )
        key_field = data_type.key_field
        if key_field.nullable or key_field.type != pa.string():
            raise TypeError(
                "unsupported Arrow type for Function signature: map keys must be "
                "non-nullable utf8"
            )
        if _data_type_has_blob_v2(data_type):
            raise TypeError(_NESTED_BLOB_COLLECTION_ERROR)
        return {
            "type": "map",
            "fields": [
                _exact_arrow_field(
                    data_type.field(0),
                    inside_collection=True,
                )
            ],
        }
    raise TypeError(f"unsupported Arrow type for Function signature: {data_type}")


def _list_of(item: pa.DataType) -> pa.DataType:
    return pa.list_(pa.field("item", item, nullable=False))


def _unwrap_optional(annotation: Any) -> tuple[Any, bool]:
    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        arguments = get_args(annotation)
        non_none = tuple(
            argument for argument in arguments if argument is not type(None)
        )
        if len(non_none) != 1 or len(non_none) == len(arguments):
            raise TypeError(f"unsupported union annotation: {annotation!r}")
        return non_none[0], True
    return annotation, False


def _annotation_type(annotation: Any) -> tuple[pa.DataType, bool]:
    annotation, nullable = _unwrap_optional(annotation)

    origin = get_origin(annotation)
    if origin is Annotated:
        base, *metadata = get_args(annotation)
        arrow_types = [value for value in metadata if isinstance(value, pa.DataType)]
        if len(arrow_types) != 1:
            raise TypeError(
                "Annotated Function types require exactly one PyArrow DataType"
            )
        # A struct value is written as a dict, while Decimal and timedelta
        # carry no precision or unit of their own; the Annotated metadata
        # supplies those types.
        unwrapped_base, base_nullable = _unwrap_optional(base)
        if not (
            unwrapped_base is dict
            or get_origin(unwrapped_base) is dict
            or unwrapped_base is Decimal
            or unwrapped_base is timedelta
        ):
            _, base_nullable = _annotation_type(base)
        return arrow_types[0], nullable or base_nullable

    if isinstance(annotation, pa.DataType):
        return annotation, nullable
    if annotation is pa.Array or annotation is pa.RecordBatch:
        raise TypeError(
            f"cannot infer Arrow types from Function annotation {annotation!r}; "
            "provide input_schema and output_schema together for batch callables"
        )
    if annotation is bool:
        return pa.bool_(), nullable
    if annotation is int:
        return pa.int64(), nullable
    if annotation is float:
        return pa.float64(), nullable
    if annotation is str:
        return pa.string(), nullable
    if annotation is bytes:
        return pa.binary(), nullable
    if annotation is date:
        return pa.date32(), nullable
    if annotation is datetime:
        # Existing default: microsecond precision, no timezone. Other units
        # and timezones require Annotated or an explicit schema.
        return pa.timestamp("us"), nullable
    if annotation is Decimal:
        raise TypeError(
            "Decimal Function annotations require precision and scale; use "
            "Annotated[Decimal, pyarrow.decimal128(precision, scale)], "
            "Annotated[Decimal, pyarrow.decimal256(precision, scale)], or an "
            "explicit schema"
        )
    if annotation is timedelta:
        raise TypeError(
            "timedelta Function annotations require an explicit unit; use "
            "Annotated[timedelta, pyarrow.duration(unit)] or an explicit schema"
        )
    if get_origin(annotation) is list:
        arguments = get_args(annotation)
        if len(arguments) != 1:
            raise TypeError(f"unsupported list annotation: {annotation!r}")
        value_type, value_nullable = _annotation_type(arguments[0])
        if value_nullable:
            raise TypeError("nullable Function list elements are not supported")
        return _list_of(value_type), nullable
    if get_origin(annotation) is dict:
        arguments = get_args(annotation)
        if len(arguments) != 2:
            raise TypeError(f"unsupported dict annotation: {annotation!r}")
        key_type, value_annotation = arguments
        if key_type is not str:
            raise TypeError("Function map keys must be str")
        value_type, value_nullable = _annotation_type(value_annotation)
        return (
            pa.map_(
                pa.string(),
                pa.field("value", value_type, nullable=value_nullable),
            ),
            nullable,
        )
    raise TypeError(f"unsupported Function annotation: {annotation!r}")


def _validate_callable(function: Any, *, module_entry: bool = False) -> None:
    if not module_entry and hasattr(function, "__wrapped__"):
        raise TypeError(
            "decorated wrappers are not supported; put caching inside the function "
            "body or use a class Function with a cache in __init__"
        )
    if module_entry and hasattr(function, "__wrapped__"):
        # The worker calls the wrapper using the advertised signature. A
        # decorator may copy annotations while changing how it can be called.
        parameters = _callable_parameters(function)
        try:
            signature = inspect.signature(function, follow_wrapped=False)
        except (TypeError, ValueError):
            # Native wrappers such as functools.cache expose only the wrapped
            # signature. The worker still calls the exported object directly.
            pass
        else:
            positional = [None for p in parameters if p.kind == p.POSITIONAL_OR_KEYWORD]
            keywords = {p.name: None for p in parameters if p.kind == p.KEYWORD_ONLY}
            try:
                signature.bind(*positional, **keywords)
            except TypeError as exc:
                raise TypeError(
                    "Function decorator cannot accept the declared parameters"
                ) from exc
        wrapped = inspect.unwrap(function)
        if inspect.iscoroutinefunction(wrapped) or inspect.isasyncgenfunction(wrapped):
            raise TypeError("Module entries require a synchronous Function")
    if inspect.isasyncgenfunction(function):
        raise TypeError(
            "async generator Functions are not supported; use a synchronous "
            "generator to return a table"
        )
    if inspect.isfunction(function) and function.__name__ == "<lambda>":
        raise TypeError("lambda Functions are not supported; use a named def instead")


def _callable_parameters(function: Callable[..., Any]) -> tuple[inspect.Parameter, ...]:
    parameters = tuple(inspect.signature(function).parameters.values())
    for parameter in parameters:
        if parameter.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        ):
            raise TypeError("Function callables require named, non-variadic parameters")
        if parameter.default is not inspect.Parameter.empty:
            raise TypeError(
                f"Function callable defaults are not supported: {parameter.name!r}; "
                "move configuration parameters to a class Function's __init__ "
                "and pass them as binding-time initialization values"
            )
    return parameters


def _uses_blob_writer(annotation: Any) -> bool:
    return annotation is BlobWriter or any(
        _uses_blob_writer(argument) for argument in get_args(annotation)
    )


def _annotated_blob_writer_field(
    annotation: Any, name: str, field: Optional[pa.Field] = None
) -> pa.Field:
    """Infer a writer-bearing field or mark the matching leaf in an explicit field."""
    nullable = False
    arrow_type = None
    while True:
        origin = get_origin(annotation)
        if origin is Annotated:
            annotation, *metadata = get_args(annotation)
            types_ = [value for value in metadata if isinstance(value, pa.DataType)]
            if len(types_) != 1:
                raise TypeError(
                    "Annotated Function types require exactly one PyArrow DataType"
                )
            if arrow_type is None:
                arrow_type = types_[0]
        elif origin in (Union, types.UnionType):
            arguments = get_args(annotation)
            branches = tuple(arg for arg in arguments if arg is not type(None))
            nullable |= len(branches) != len(arguments)
            if len(branches) == 1:
                (annotation,) = branches
            elif frozenset(branches) == {BlobWriter, bytes}:
                annotation = BlobWriter
            else:
                raise TypeError(f"unsupported union annotation: {annotation!r}")
        else:
            break

    if field is None and arrow_type is not None:
        field = pa.field(name, arrow_type, nullable=nullable)
    if annotation is BlobWriter:
        if field is None:
            return BlobWriter.field(name, nullable=nullable)
        if not _is_blob_v2_field(field):
            raise TypeError("BlobWriter output requires a Blob v2 field")
        _validate_exact_arrow_field(field, allow_blob_writer=True)
        return _mark_blob_writer(field)
    if get_origin(annotation) is list:
        (element,) = get_args(annotation)
        if field is None:
            child = _annotated_blob_writer_field(element, "item")
            return pa.field(name, pa.list_(child), nullable=nullable)
        if not (pa.types.is_list(field.type) or pa.types.is_large_list(field.type)):
            raise TypeError("a list of BlobWriter values requires a list output field")
        child = field.type.value_field
        child = _annotated_blob_writer_field(element, child.name, child)
        list_type = pa.large_list if pa.types.is_large_list(field.type) else pa.list_
        return field.with_type(list_type(child))
    raise TypeError(
        "BlobWriter return annotations require a BlobWriter or list of BlobWriter "
        "values. Use BlobWriter.field in the output schema for named results."
    )


def _writer_annotation_output(annotation, output_schema, *, vectorized: bool):
    if vectorized:
        arguments = get_args(annotation)
        origin = get_origin(annotation)
        if origin is list and len(arguments) == 1:
            (annotation,) = arguments
        elif origin is tuple and len(arguments) == 2 and arguments[1] is Ellipsis:
            annotation = arguments[0]
        else:
            raise TypeError(
                "vectorized BlobWriter Functions must annotate a row-aligned list "
                "or tuple of results"
            )
    if output_schema is None:
        return _annotated_blob_writer_field(annotation, "result")
    if isinstance(output_schema, pa.DataType):
        output_schema = pa.field("result", output_schema, nullable=False)
    if not isinstance(output_schema, pa.Field):
        raise TypeError("use BlobWriter.field in the output schema for named results")
    return _annotated_blob_writer_field(annotation, output_schema.name, output_schema)


def _blob_writer_paths(field: pa.Field) -> tuple[_BlobWriterPath, ...]:
    if _is_blob_v2_field(field):
        return ((),) if _BLOB_WRITER_METADATA_KEY in (field.metadata or {}) else ()
    if pa.types.is_struct(field.type):
        return tuple(
            (_BlobWriterFieldStep(field=child.name), *path)
            for child in field.type
            for path in _blob_writer_paths(child)
        )
    if pa.types.is_list(field.type) or pa.types.is_large_list(field.type):
        return tuple(
            ("item", *path) for path in _blob_writer_paths(field.type.value_field)
        )
    return ()


def _function_output(output: pa.DataType | pa.Field | pa.Schema) -> FunctionOutput:
    if isinstance(output, pa.Schema):
        if output.metadata:
            raise TypeError("Function output schema metadata is not supported")
        fields = tuple(output)
    elif (
        isinstance(output, pa.Field)
        and not _is_blob_v2_field(output)
        and pa.types.is_struct(output.type)
    ):
        _validate_exact_arrow_field(output, allow_blob_writer=True)
        if output.nullable:
            raise ValueError("Function output must be non-nullable")
        fields = tuple(output.type)
    elif isinstance(output, pa.DataType) and pa.types.is_struct(output):
        fields = tuple(output)
    else:
        field = (
            output
            if isinstance(output, pa.Field)
            else pa.field("result", output, nullable=False)
        )
        if not isinstance(field, pa.Field):
            raise TypeError(
                "output_schema must be a PyArrow DataType, Field, or Schema"
            )
        arrow_type = _canonical_arrow_field(field, collection_blobs=True)
        if field.nullable and _is_blob_v2_field(field):
            raise ValueError("Blob v2 Function output must be non-nullable")
        paths = _blob_writer_paths(field)
        return FunctionOutput(
            kind="scalar_blob_writer" if paths else "scalar",
            arrow_type=arrow_type,
            nullable=field.nullable,
            blob_writer_paths=paths,
        )

    if not fields:
        raise ValueError("named-struct Function output must contain at least one field")
    names = [field.name for field in fields]
    if len(set(names)) != len(names):
        raise ValueError("Function output field names must be unique")
    results = tuple(
        FunctionResultField(
            name=field.name,
            arrow_type=_canonical_arrow_field(field, collection_blobs=True),
            nullable=field.nullable,
        )
        for field in fields
    )
    paths = tuple(
        (_BlobWriterFieldStep(field=field.name), *path)
        for field in fields
        for path in _blob_writer_paths(field)
    )
    return FunctionOutput(
        kind="named_struct_blob_writer" if paths else "named_struct",
        fields=results,
        blob_writer_paths=paths,
    )


_Row = TypeVar("_Row")

if TYPE_CHECKING:
    # A generator's declared return must be an iterator to a type checker.
    Table = Iterator
else:

    class Table(Generic[_Row]):
        """Return annotation of a table-returning Function.

        A generator Function annotated ``-> Table[Chunk]`` yields one ``Chunk``
        per output row. Bare ``-> Table`` takes its columns from
        ``output_schema``.
        """


def _is_table_annotation(annotation: Any) -> bool:
    return annotation is Table or get_origin(annotation) is Table


def _table_output(
    return_annotation: Any,
    output_schema: Optional[pa.DataType | pa.Field | pa.Schema],
) -> FunctionOutput:
    """Row schema of a generator Function: each yielded value is one row."""
    if _uses_blob_writer(return_annotation):
        raise TypeError("BlobWriter is not supported in a table-returning Function")
    if not _is_table_annotation(return_annotation):
        raise TypeError(
            "a generator Function returns a table: annotate it "
            "Table[<struct type>], or Table with output_schema as a pyarrow.Schema"
        )
    if output_schema is None:
        arguments = get_args(return_annotation)
        if not arguments:
            raise TypeError(
                "a table-returning Function needs its columns: annotate it "
                "Table[<struct type>] or pass output_schema as a pyarrow.Schema"
            )
        output_schema, nullable = _annotation_type(arguments[0])
        if nullable:
            raise TypeError("a table-returning Function cannot yield None rows")
    if isinstance(output_schema, pa.Field) or not (
        isinstance(output_schema, pa.Schema) or pa.types.is_struct(output_schema)
    ):
        raise TypeError(
            "a table-returning Function yields rows of a struct type or a "
            "pyarrow.Schema"
        )
    output = _function_output(output_schema)
    if output.blob_writer_paths:
        raise TypeError("BlobWriter is not supported in a table-returning Function")
    return output._copy(update={"kind": "table"})


def _check_module_annotations(annotations: Mapping[str, Any]) -> None:
    def requires_runtime(annotation):
        return (
            annotation is BlobReader
            or annotation is BlobWriter
            or _is_table_annotation(annotation)
            or any(requires_runtime(arg) for arg in get_args(annotation))
        )

    for name, annotation in annotations.items():
        if requires_runtime(annotation):
            raise TypeError(
                f"Module entry annotation {name!r} requires BlobReader, BlobWriter "
                "or Table. Use from_module(..., worker_api=True) with types from "
                "lancedb.worker, or use a thin @lancedb.function AST entry with "
                "code= to call your module."
            )


def _check_decorated_inputs(function, parameters, annotations) -> None:
    # A callable decorator can advertise its wrapped function's annotations
    # while the worker resolves strings in the decorator's own module.
    from ._function_adapter import _annotation_is, _resolved_annotations

    resolved = _resolved_annotations(function, parameters)
    for parameter, actual in zip(parameters, resolved):
        expected = annotations.get(parameter.name)
        if any(
            _annotation_is(expected, kind) != _annotation_is(actual, kind)
            for kind in (pa.Array, pa.RecordBatch)
        ):
            raise TypeError(
                "The worker cannot resolve the decorated Arrow input "
                f"{parameter.name!r} consistently. Use pyarrow.Array or "
                "pyarrow.RecordBatch directly instead of an alias."
            )


def _infer_signature(
    function: Callable[..., Any],
    input_schema: Optional[pa.Schema],
    output_schema: Optional[pa.DataType | pa.Field | pa.Schema],
    *,
    method: bool = False,
    module_entry: bool = False,
    worker_api: bool = False,
) -> FunctionSignature:
    parameters = _callable_parameters(function)
    if method:
        parameters = parameters[1:]

    try:
        annotations = get_type_hints(function, include_extras=True)
    except Exception as error:
        raise TypeError(f"failed to resolve Function annotations: {error}") from error

    if module_entry:
        if not worker_api:
            _check_module_annotations(annotations)
        if hasattr(function, "__wrapped__"):
            _check_decorated_inputs(function, parameters, annotations)

    def input_parameter(field):
        annotation = annotations.get(field.name)
        if _uses_blob_writer(annotation):
            raise TypeError("BlobWriter is only supported in Function outputs")
        if get_origin(annotation) in (Union, types.UnionType):
            choices = [
                value for value in get_args(annotation) if value is not type(None)
            ]
            if len(choices) == 1:
                annotation = choices[0]
        if _reference_type(annotation) is not None:
            raise TypeError(
                f"{getattr(annotation, '__name__', annotation)} input '{field.name}' "
                "is declared by its annotation; input_schema cannot describe it"
            )
        arrow_type = _canonical_arrow_field(field)
        if annotation is BlobReader:
            if arrow_type != _FUNCTION_BLOB_V2_TYPE:
                raise TypeError(
                    f"BlobReader input '{field.name}' requires a Blob V2 field"
                )
            access = "reader"
        elif annotation is bytes:
            if arrow_type != _FUNCTION_BLOB_V2_TYPE and not (
                pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type)
            ):
                raise TypeError(
                    f"bytes input '{field.name}' requires binary or Blob V2"
                )
            access = "bytes"
        else:
            access = "bytes" if arrow_type == _FUNCTION_BLOB_V2_TYPE else None
        return FunctionParameter(
            name=field.name,
            arrow_type=arrow_type,
            nullable=field.nullable,
            blob_access=access,
        )

    if input_schema is not None:
        if not isinstance(input_schema, pa.Schema):
            raise TypeError("input_schema must be a PyArrow Schema")
        if input_schema.metadata:
            raise TypeError("Function input schema metadata is not supported")
        for field in input_schema:
            _validate_exact_arrow_field(field)
        expected = tuple(parameter.name for parameter in parameters)
        actual = tuple(input_schema.names)
        if actual != expected:
            raise ValueError(
                "input_schema fields must exactly match callable parameters in order: "
                f"expected {expected!r}, got {actual!r}"
            )
        inputs = tuple(input_parameter(field) for field in input_schema)
    else:
        inputs = None

    missing = []
    if inputs is None:
        missing += [p.name for p in parameters if p.name not in annotations]
    if output_schema is None and "return" not in annotations:
        missing.append("return")
    if missing:
        raise TypeError(f"missing Function annotations: {missing!r}")
    return_annotation = annotations.get("return")
    if inspect.isgeneratorfunction(function):
        if _is_vectorized_callable(function, method=method):
            raise TypeError(
                "a table-returning Function takes one row per call, not "
                "pyarrow.Array or pyarrow.RecordBatch inputs"
            )
        output = _table_output(return_annotation, output_schema)
    elif _is_table_annotation(return_annotation):
        raise TypeError("a Function annotated Table must be a generator")
    elif _uses_blob_writer(return_annotation):
        output_schema = _writer_annotation_output(
            return_annotation,
            output_schema,
            vectorized=_is_vectorized_callable(function, method=method),
        )
        output = _function_output(output_schema)
    elif output_schema is not None:
        output = _function_output(output_schema)
    else:
        output_type, output_nullable = _annotation_type(return_annotation)
        output = _function_output(
            pa.field("result", output_type, nullable=output_nullable)
        )
    if inputs is not None:
        return FunctionSignature(inputs=inputs, output=output)

    inputs = []
    for parameter in parameters:
        annotation = annotations[parameter.name]
        base = annotation
        nullable = False
        if get_origin(base) in (Union, types.UnionType):
            choices = [value for value in get_args(base) if value is not type(None)]
            if len(choices) == 1:
                base, nullable = choices[0], True
        if base is BlobReader:
            inputs.append(
                input_parameter(_blob_field(parameter.name, nullable=nullable))
            )
            continue
        reference = _reference_type(base)
        if reference is not None:
            if module_entry:
                # The worker's lancedb.worker module provides only BlobReader,
                # BlobWriter and Table.
                raise TypeError(
                    f"{base.__name__} input {parameter.name!r} is not supported "
                    "in a module entry. Use a thin @lancedb.function AST entry "
                    "with code= to call your module."
                )
            # The worker reads these through a reader, as it does BlobReader.
            inputs.append(
                FunctionParameter(
                    name=parameter.name,
                    arrow_type=reference.arrow_type,
                    nullable=nullable,
                    blob_access="reader",
                )
            )
            continue
        data_type, nullable = _annotation_type(annotation)
        inputs.append(
            input_parameter(pa.field(parameter.name, data_type, nullable=nullable))
        )
    return FunctionSignature(inputs=tuple(inputs), output=output)


def _is_vectorized_callable(function: Callable[..., Any], *, method: bool) -> bool:
    parameters = _callable_parameters(function)
    if method:
        parameters = parameters[1:]
    annotations = get_type_hints(function, include_extras=True)
    annotated = tuple(annotations.get(parameter.name) for parameter in parameters)
    return (len(annotated) == 1 and annotated[0] is pa.RecordBatch) or (
        bool(annotated) and all(annotation is pa.Array for annotation in annotated)
    )


# Both spellings strip from packaged source; `udf` is the deprecated alias.
_DECORATOR_NAMES = frozenset({"function", "udf"})


def _is_function_decorator(node: ast.expr) -> bool:
    if isinstance(node, ast.Call):
        node = node.func
    return (isinstance(node, ast.Name) and node.id in _DECORATOR_NAMES) or (
        isinstance(node, ast.Attribute) and node.attr in _DECORATOR_NAMES
    )


# A captured value is inlined into the artifact source; larger data belongs in a
# table or a package resource.
_MAX_CAPTURED_SOURCE = 1024 * 1024
# Far below CPython's parser nesting limit.
_MAX_CAPTURED_DEPTH = 32
_CAPTURE_REMEDY = "Define this value inside the function or class body instead."


def _unsupported_capture(name: str, kind: str) -> TypeError:
    return TypeError(
        "Function source references an unsupported global value of type "
        f"{kind} in {name!r}. Captured globals can be None, bool, int, str, "
        "bytes, or finite float values; tuples, lists, dicts, sets, or frozensets "
        "of supported values; PyArrow data types, fields, or schemas; or NumPy "
        "arrays or scalars of bool, integer, float16, float32, or float64 dtypes. "
        + _CAPTURE_REMEDY
    )


def _python_extension_type(data_type: pa.DataType) -> Optional[pa.ExtensionType]:
    """The first extension type within `data_type` whose class is defined in
    Python. IPC carries only its name, so it deserializes as the storage type
    wherever that class is not registered."""
    if isinstance(data_type, pa.ExtensionType):
        return data_type
    if isinstance(data_type, pa.BaseExtensionType):
        return _python_extension_type(data_type.storage_type)
    if isinstance(data_type, pa.DictionaryType):
        return _python_extension_type(data_type.value_type)
    for index in range(data_type.num_fields):
        found = _python_extension_type(data_type.field(index).type)
        if found is not None:
            return found
    return None


_DYNAMIC_NAMESPACE_ACCESS = frozenset(
    {"globals", "locals", "vars", "eval", "exec", "compile", "__import__"}
)
# Static diagnostic operations the packager can reconstruct. Anything else that
# reaches through a namespace-access module remains unrepresentable.
_APPROVED_NAMESPACE_ATTRIBUTES = {
    "sys": frozenset({"stderr", "version_info"}),
    "importlib.metadata": frozenset({"version"}),
}
_APPROVED_NAMESPACE_OPERATIONS = (
    "sys.stderr",
    "sys.version_info",
    "importlib.metadata.version",
)
# Modules that hand out namespaces (`sys.modules`, `builtins`, importers,
# introspection). The artifact's module namespace holds only the names it was
# packaged with, so reaching around it cannot be represented.
_NAMESPACE_MODULES = frozenset(
    {"sys", "builtins", "importlib", "inspect", "gc", "ctypes", "types"}
)


_NAMESPACE_HELPER_HINT = (
    "Move this code into an importable helper module supplied with code=, pip=, "
    "or conda=, then import and call the helper from the Function."
)


_APPROVED_NAMESPACE_HINT = (
    "The supported diagnostic operations are "
    + ", ".join(_APPROVED_NAMESPACE_OPERATIONS)
    + ". "
)


def _namespace_operation_error(operations: Sequence[str]) -> ValueError:
    label = operations[0] if len(operations) == 1 else list(operations)
    return ValueError(
        f"@function cannot package namespace operation {label!r}. "
        "The artifact's module namespace holds only the names it was packaged "
        "with, so references that reach around it cannot be represented. "
        + _APPROVED_NAMESPACE_HINT
        + _NAMESPACE_HELPER_HINT
    )


def _namespace_import_error(modules: Sequence[str]) -> ValueError:
    return ValueError(
        f"@function cannot package imports from namespace-access modules: {modules!r}. "
        f"Imports of {', '.join(sorted(_NAMESPACE_MODULES))} (including submodules) "
        "are blocked because they can access names outside the packaged "
        "Function's reconstructed module namespace. "
        + _APPROVED_NAMESPACE_HINT
        + _NAMESPACE_HELPER_HINT
    )


def _namespace_import_bindings(
    definition: Union[ast.FunctionDef, ast.ClassDef],
) -> tuple[dict[str, frozenset[str]], list[str], list[str]]:
    """Return approved diagnostic bindings and rejected imports.

    A binding maps the local name an import creates to the attribute paths
    that may be read through it. Rejected modules and operations are kept
    separate so each error names the relevant rule.
    """
    bindings: dict[str, frozenset[str]] = {}
    blocked_modules: set[str] = set()
    blocked_operations: set[str] = set()
    for node in ast.walk(definition):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root not in _NAMESPACE_MODULES:
                    continue
                attributes = _APPROVED_NAMESPACE_ATTRIBUTES.get(alias.name)
                if attributes is None:
                    blocked_modules.add(alias.name)
                    continue
                if alias.asname:
                    name = alias.asname
                    bases = frozenset(f"{name}.{attribute}" for attribute in attributes)
                else:
                    name = root
                    module = alias.name if "." in alias.name else name
                    bases = frozenset(
                        f"{module}.{attribute}" for attribute in attributes
                    )
                bindings[name] = bindings.get(name, frozenset()) | bases
        elif (
            isinstance(node, ast.ImportFrom)
            and node.level == 0
            and node.module
            and node.module.split(".")[0] in _NAMESPACE_MODULES
        ):
            if node.module == "importlib":
                for alias in node.names:
                    if alias.name == "metadata":
                        name = alias.asname or "metadata"
                        bindings[name] = bindings.get(name, frozenset()) | frozenset(
                            {f"{name}.version"}
                        )
                    else:
                        blocked_modules.add("importlib")
                continue
            attributes = _APPROVED_NAMESPACE_ATTRIBUTES.get(node.module)
            if attributes is None:
                blocked_modules.add(node.module)
                continue
            for alias in node.names:
                if alias.name in attributes:
                    name = alias.asname or alias.name
                    bindings[name] = bindings.get(name, frozenset()) | frozenset({name})
                else:
                    blocked_operations.add(f"{node.module}.{alias.name}")
    return bindings, sorted(blocked_modules), sorted(blocked_operations)


def _namespace_binding_errors(
    definition: Union[ast.FunctionDef, ast.ClassDef],
    bindings: Mapping[str, frozenset[str]],
) -> list[str]:
    """Operations that read a diagnostic binding outside its approved paths."""
    if not bindings:
        return []
    parents: dict[ast.AST, ast.AST] = {}
    for node in ast.walk(definition):
        for child in ast.iter_child_nodes(node):
            parents[child] = node
    invalid: set[str] = set()
    for node in ast.walk(definition):
        if not isinstance(node, ast.Name):
            continue
        allowed = bindings.get(node.id)
        if allowed is None:
            continue
        if not isinstance(node.ctx, ast.Load):
            invalid.add(node.id)
            continue
        path = node.id
        current: ast.AST = node
        while True:
            parent = parents.get(current)
            if isinstance(parent, ast.Attribute) and parent.value is current:
                path = f"{path}.{parent.attr}"
                current = parent
                continue
            break
        if not any(path == base or path.startswith(f"{base}.") for base in allowed):
            invalid.add(path)
            continue
        if any(part.startswith("__") for part in path.split(".")[1:]):
            invalid.add(path)
    return sorted(invalid)


def _approved_global_namespace_binding(
    definition: Optional[Union[ast.FunctionDef, ast.ClassDef]],
    name: str,
    value: Any,
) -> Optional[str]:
    """The artifact import for an approved diagnostic global, if any."""
    if definition is None:
        return None
    if isinstance(value, types.ModuleType):
        if value is sys:
            bases = frozenset({f"{name}.stderr", f"{name}.version_info"})
            line = f"import sys as {name}"
        elif value is importlib.metadata:
            bases = frozenset({f"{name}.version"})
            line = f"import importlib.metadata as {name}"
        elif value is importlib and name == "importlib":
            # ``import importlib.metadata`` binds the top-level package name.
            bases = frozenset({"importlib.metadata.version"})
            line = "import importlib.metadata"
        else:
            return None
    elif value is sys.stderr:
        bases = frozenset({name})
        line = f"from sys import stderr as {name}"
    elif value is sys.version_info:
        bases = frozenset({name})
        line = f"from sys import version_info as {name}"
    elif value is importlib.metadata.version:
        bases = frozenset({name})
        line = f"from importlib.metadata import version as {name}"
    else:
        return None
    invalid = _namespace_binding_errors(definition, {name: bases})
    if invalid:
        raise _namespace_operation_error(invalid)
    return line


def _loaded_submodules(
    definition: Union[ast.FunctionDef, ast.ClassDef],
    name: str,
    module: types.ModuleType,
) -> set[str]:
    """Submodules that `definition` reads through the global `name`, which holds
    `module`. `import xml.etree.ElementTree` binds only `xml`, and importing that
    does not load the rest."""
    found: set[str] = set()
    if module.__name__.split(".")[0] in _NAMESPACE_MODULES:
        return found
    for node in ast.walk(definition):
        attributes = []
        while isinstance(node, ast.Attribute):
            attributes.append(node.attr)
            node = node.value
        if not (isinstance(node, ast.Name) and node.id == name):
            continue
        parent = module
        for attribute in reversed(attributes):
            path = f"{parent.__name__}.{attribute}"
            # Look only at what is loaded, since packages can import on access. A
            # package loads modules with another name itself, such as os.path.
            child = sys.modules.get(path)
            if (
                child is None
                or child.__name__ != path
                or vars(parent).get(attribute) is not child
            ):
                break
            found.add(path)
            parent = child
    return found


def _read_before_assigned(module_source: str) -> set[str]:
    """Names that a class body reads before it assigns them, as in
    `limit: int = limit`. The first of these is the value in the module."""
    found: set[str] = set()
    pending = [compile(module_source, "<function>", "exec", dont_inherit=True)]
    while pending:
        code = pending.pop()
        pending += [c for c in code.co_consts if isinstance(c, types.CodeType)]
        if code.co_flags & inspect.CO_OPTIMIZED or code.co_name == "<module>":
            continue  # not a class body
        read: set[str] = set()
        assigned: set[str] = set()
        for instruction in dis.get_instructions(code):
            if instruction.opname == "STORE_NAME":
                assigned.add(instruction.argval)
            elif instruction.opname == "LOAD_NAME" and (
                instruction.argval not in assigned
            ):
                read.add(instruction.argval)
        found |= read & assigned
    return found


def _module_references(module_source: str) -> set[str]:
    """Names `module_source` loads from module scope, by Python's own scope
    analysis on the exact text that ships: loads inside any definition, plus
    what the definition statement itself evaluates at module scope (bases,
    decorators, defaults). Free variables belong to an enclosing scope inside
    the definition, and postponed annotations are not runtime loads."""

    def visit(table: symtable.SymbolTable, found: set[str]) -> None:
        for symbol in table.get_symbols():
            if symbol.is_global() and (
                symbol.is_referenced() or symbol.is_declared_global()
            ):
                found.add(symbol.get_name())
        for child in table.get_children():
            visit(child, found)

    found = _read_before_assigned(module_source)
    module = symtable.symtable(module_source, "<function>", "exec")
    for symbol in module.get_symbols():
        if (
            symbol.is_referenced()
            and not symbol.is_assigned()
            and not symbol.is_imported()
        ):
            found.add(symbol.get_name())
    for table in module.get_children():
        visit(table, found)
    return found


# A quoted type never names a global that holds one of these.
_PLAIN_DATA = (str, bytes, int, float, tuple, list, dict, set, frozenset)


def _uses_type_adapter(
    definition: Union[ast.FunctionDef, ast.ClassDef], namespace: Mapping[str, Any]
) -> bool:
    """Whether the code names Pydantic's `TypeAdapter`, which reads the fields of
    dataclasses and typed dicts, also those that are in no model."""
    for node in ast.walk(definition):
        if isinstance(node, ast.Name):
            if namespace.get(node.id) is TypeAdapter:
                return True
        elif isinstance(node, (ast.Attribute, ast.alias)):
            name = node.attr if isinstance(node, ast.Attribute) else node.name
            if name == "TypeAdapter":
                return True
    return False


def _strings_are_types(generic: Any) -> bool:
    """Whether Python reads a string in ``generic[...]`` as a quoted type.

    Any class or metaclass can give strings a meaning of its own, so this only
    holds for typing, plain generics, InitVar and Pydantic."""
    if type(generic).__module__ == "typing":
        return True
    if isinstance(generic, type) and hasattr(type(generic), "__getitem__"):
        return False
    getter = getattr(generic, "__class_getitem__", None)
    return (
        isinstance(getter, types.BuiltinMethodType)
        or getattr(getter, "__func__", None) is types.GenericAlias
        or getattr(getter, "__module__", None)
        in ("typing", "dataclasses", "pydantic.main")
    )


def _class_annotation_names(cls: type, definition: ast.ClassDef) -> dict[str, Any]:
    """Names that Pydantic looks up in `cls` before the module when it resolves
    the annotations of `cls`."""
    # Models take field defaults off the class after resolving annotations.
    fields = getattr(cls, "model_fields", {})
    names = {
        statement.target.id: None
        for statement in definition.body
        if isinstance(statement, ast.AnnAssign)
        and statement.value is not None
        and isinstance(statement.target, ast.Name)
        and statement.target.id in fields
    }
    for parameter in getattr(cls, "__type_params__", ()):
        names[parameter.__name__] = parameter
    return {**names, **vars(cls), cls.__name__: cls}


def _has_typed_fields(cls: Any) -> bool:
    """Whether Pydantic reads the annotations of `cls` in a field of a model."""
    if inspect.isfunction(cls):
        return True  # it may serialize the field, and then gives the type of that
    return inspect.isclass(cls) and (
        dataclasses.is_dataclass(cls)
        or hasattr(cls, "__total__")  # a typed dict
        or (issubclass(cls, tuple) and hasattr(cls, "_fields"))
    )


def _field_annotations(
    cls: Any, definition: Union[ast.FunctionDef, ast.ClassDef]
) -> list[ast.expr]:
    """The annotations of fields, and of what computed fields and serializers return."""
    if isinstance(definition, ast.FunctionDef):
        return [definition.returns] if definition.returns else []
    decorators = vars(cls).get("__pydantic_decorators__")
    computed: set[str] = set()
    if decorators is not None:
        computed.update(decorators.computed_fields)
        computed.update(decorators.field_serializers)
        computed.update(decorators.model_serializers)
    annotations = []
    for statement in definition.body:
        if isinstance(statement, ast.AnnAssign):
            annotations.append(statement.annotation)
        elif (
            isinstance(statement, ast.FunctionDef)
            and statement.returns
            and _class_attribute(statement.name, definition) in computed
        ):
            annotations.append(statement.returns)
    return annotations


def _field_type_references(
    cls: Any,
    definition: Union[ast.FunctionDef, ast.ClassDef],
    namespace: Mapping[str, Any],
    *,
    in_model: bool = False,
) -> set[str]:
    """Global names that creating `cls` needs from its field annotations.

    The artifact postpones annotations, but Pydantic resolves them all, also those
    of other classes in a field of a model (`in_model`), and dataclasses look up the
    markers that change what a field means.

    Only a string in the place of a type is read as code. Other strings are
    data, and the name of a global in them must not add its value, which may be
    a credential, to the artifact."""
    pydantic = in_model or hasattr(cls, "__pydantic_validator__")
    class_names = _class_annotation_names(cls, definition) if pydantic else {}
    names = {**vars(builtins), **namespace, **class_names}
    annotations = _field_annotations(cls, definition)
    found = _annotation_references(annotations, names, class_names)[0]
    found &= namespace.keys()
    if pydantic:
        return found
    return {name for name in found if _is_field_marker(namespace[name])}


def _annotation_references(
    annotations: Iterable[ast.expr],
    names: Mapping[str, Any],
    class_names: Mapping[str, Any],
) -> tuple[set[str], set[str]]:
    """Names that `annotations` load from outside their class, which provides
    `class_names`, and the names in them of types that Pydantic looks into."""
    found: set[str] = set()
    field_types: set[str] = set()

    def resolve(node: ast.AST) -> Any:
        if isinstance(node, ast.Name):
            return names.get(node.id)
        if isinstance(node, ast.Attribute):
            owner = resolve(node.value)
            if isinstance(owner, types.ModuleType):
                return getattr(owner, node.attr, None)
        return None

    def visit_value(node: ast.AST) -> None:
        if isinstance(node, (ast.Tuple, ast.Slice)):
            for child in ast.iter_child_nodes(node):
                visit_value(child)
        elif isinstance(node, ast.expr):
            # Assign the names the class provides, so that only nested scopes,
            # which cannot see the class, still load them from the module.
            provided = {
                name.id
                for name in ast.walk(node)
                if isinstance(name, ast.Name) and name.id in class_names
            }
            assigned = "".join(f"{name} = None\n" for name in sorted(provided))
            found.update(_module_references(assigned + ast.unparse(node)))

    def visit_type(node: ast.AST, quoted: bool = False, opened: bool = True) -> None:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            try:
                node = ast.parse(node.value.strip(), mode="eval").body
                visit_type(node, True, opened)
            except (SyntaxError, ValueError):
                pass
        elif isinstance(node, (ast.BinOp, ast.List, ast.Starred, ast.Tuple)):
            for child in ast.iter_child_nodes(node):
                visit_type(child, quoted, opened)
        elif isinstance(node, ast.Subscript):
            visit_value(node.value)
            generic = resolve(node.value)
            if generic is typing.ClassVar:
                return  # not a field
            if isinstance(node.value, ast.Name) and opened:
                field_types.add(node.value.id)
            # Pydantic does not need the fields of `Box` for `Type[Box]`.
            if typing.get_origin(generic) in (type, collections.abc.Callable):
                opened = False
            if generic is typing.Annotated and isinstance(node.slice, ast.Tuple):
                annotated, *metadata = node.slice.elts
                visit_type(annotated, quoted, opened)
                for value in metadata:
                    visit_value(value)
            elif generic is not typing.Literal and _strings_are_types(generic):
                visit_type(node.slice, quoted, opened)
            else:
                visit_value(node.slice)
        elif not (quoted and isinstance(resolve(node), _PLAIN_DATA)):
            visit_value(node)
            if isinstance(node, ast.Name) and opened:
                field_types.add(node.id)

    for annotation in annotations:
        visit_type(annotation)
    return found, field_types


def _own_annotations(definition: ast.ClassDef) -> dict[str, ast.expr]:
    """The annotations in a class body. Python keeps the last one of each name."""
    return {
        statement.target.id: statement.annotation
        for statement in definition.body
        if isinstance(statement, ast.AnnAssign)
        and isinstance(statement.target, ast.Name)
    }


def _is_typed_tuple_or_dict(base: Any) -> bool:
    if getattr(base, "__module__", None) in ("typing", "typing_extensions"):
        return getattr(base, "__name__", None) in ("TypedDict", "NamedTuple")
    return _has_typed_fields(base) and not (
        inspect.isfunction(base) or dataclasses.is_dataclass(base)
    )


def _is_field_marker(value: Any) -> bool:
    """Whether dataclasses look for `value`, or for what is in it, in annotations."""
    markers = (
        typing,
        typing.ClassVar,
        dataclasses,
        dataclasses.InitVar,
        dataclasses.KW_ONLY,
    )
    return any(value is marker for marker in markers)


_DEFINITIONS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


def _scope_nodes(scope: ast.AST) -> Iterator[ast.AST]:
    """The nodes in the body of a class or function, without those that belong to the
    classes and functions inside it."""
    pending: list[ast.AST] = [*getattr(scope, "body", ())]
    pending += getattr(scope, "type_params", ())
    if isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
        arguments = scope.args
        listed = [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs]
        pending += [*listed, *filter(None, (arguments.vararg, arguments.kwarg))]
    return _own_nodes(pending)


def _own_nodes(pending: list[ast.AST]) -> Iterator[ast.AST]:
    pending = [*pending]
    while pending:
        node = pending.pop()
        yield node
        if isinstance(node, ast.AnnAssign) and node.value is None:
            continue  # `date: date` gives the name no value
        if not isinstance(node, (*_DEFINITIONS, ast.Lambda)):
            pending += ast.iter_child_nodes(node)


def _bindings(nodes: Iterable[ast.AST]) -> dict[str, Any]:
    """The names that `nodes` bind, each with the class statement or the imported object
    that it means, or None if that is not certain."""
    found: dict[str, Any] = {}

    def bind(name: Optional[str], value: Any = None) -> None:
        if name is not None:
            found[name] = value if found.get(name, value) is value else None

    for node in nodes:
        if isinstance(node, ast.Import):
            for alias in node.names:
                module = alias.name if alias.asname else alias.name.partition(".")[0]
                bind(alias.asname or module, sys.modules.get(module))
        elif isinstance(node, ast.ImportFrom):
            owner = None if node.level else sys.modules.get(node.module or "")
            for alias in node.names:
                bind(alias.asname or alias.name, getattr(owner, alias.name, None))
        elif isinstance(node, ast.ClassDef):
            bind(node.name, node)
        elif isinstance(node, ast.Name):
            if not isinstance(node.ctx, ast.Load):
                bind(node.id)
        elif isinstance(node, ast.arg):
            bind(node.arg)
        elif isinstance(node, ast.MatchMapping):
            bind(node.rest)
        elif isinstance(getattr(node, "name", None), str) and not isinstance(
            node, ast.alias
        ):
            bind(getattr(node, "name"))  # a function, an exception or a pattern
    return found


def _class_bindings(
    cls: ast.ClassDef, until: Optional[ast.AST] = None
) -> dict[str, Any]:
    """The names that the body of a class has bound when it gets to `until`, or at its
    end, with the same values as `_bindings`."""
    found = _bindings(_own_nodes([*getattr(cls, "type_params", ())]))
    for statement in cls.body:
        if statement is until:
            break
        nodes = [*_own_nodes([statement])]
        bound = _bindings(nodes)
        if not isinstance(statement, (ast.Import, ast.ImportFrom, *_DEFINITIONS)):
            bound = dict.fromkeys(bound)  # it can be skipped, or run more than once
        found.update(bound)
        if until in nodes:
            break
    return found


def _nested_scopes(definition: ast.AST) -> dict[ast.AST, dict[str, Any]]:
    """The classes and functions inside `definition`, each with the names that it sees
    where it stands, without those of the module."""
    scopes: dict[ast.AST, dict[str, Any]] = {}
    # These bind names of another scope, so what that scope says about them is not
    # certain. `:=` in a comprehension does it too.
    shared: dict[str, Any] = {}
    for node in ast.walk(definition):
        if isinstance(node, (ast.Global, ast.Nonlocal)):
            shared.update(dict.fromkeys(node.names))
        elif isinstance(node, ast.NamedExpr):
            shared[node.target.id] = None

    def collect(scope: ast.AST, visible: dict[str, Any]) -> None:
        own = _bindings(_scope_nodes(scope))
        inner = {**visible, **own}
        if isinstance(scope, ast.ClassDef):
            # Functions and classes in a class do not see its names. A decorator does,
            # and before the class binds one it reads that of the module. If a function
            # around the class has the name too, annotations mean that one instead.
            inner = visible
            visible = {name: None if name in own else visible[name] for name in visible}
        for node in _scope_nodes(scope):
            if isinstance(node, _DEFINITIONS):
                if isinstance(scope, ast.ClassDef):
                    own = _class_bindings(scope, node)
                scopes[node] = {**visible, **own, **shared}
                collect(node, inner)

    collect(definition, {})
    return scopes


def _bound_value(node: ast.AST, names: Mapping[str, Any]) -> Any:
    """What a base or decorator such as `dataclasses.dataclass(frozen=True)` stands for,
    without its arguments. None if that is not certain."""
    while isinstance(node, (ast.Call, ast.Subscript)):
        node = node.func if isinstance(node, ast.Call) else node.value
    if isinstance(node, ast.Attribute):
        owner = _bound_value(node.value, names)
        if isinstance(owner, (type, types.ModuleType)):
            return getattr(owner, node.attr, None)
    return names.get(node.id) if isinstance(node, ast.Name) else None


def _nested_field_types(
    definition: Union[ast.FunctionDef, ast.ClassDef], namespace: Mapping[str, Any]
) -> tuple[set[str], set[str]]:
    """Global names that the fields of the classes inside `definition` need, and those
    of them that are the type of a field that Pydantic reads.

    The artifact postpones annotations. Pydantic resolves those of a model, of its
    bases, and of the dataclasses, typed dicts and named tuples in its fields. All other
    dataclasses only look for markers. What nobody reads must stay out: it can be data
    that belongs to the client."""
    scopes = {
        node: names
        for node, names in _nested_scopes(definition).items()
        if isinstance(node, ast.ClassDef)
    }
    bases = {
        cls: [_bound_value(base, ChainMap(names, namespace)) for base in cls.bases]
        for cls, names in scopes.items()
    }

    def children(matches: Callable[[Any], bool]) -> set[ast.ClassDef]:
        """Classes with a base, or a base of a base, that matches."""
        found: set[ast.ClassDef] = set()
        while True:
            more = {
                cls
                for cls, values in bases.items()
                if any(value in found for value in values if isinstance(value, ast.AST))
                or any(map(matches, values))
            }
            if more == found:
                return found
            found = more

    def decorated(decorator: Any) -> set[ast.ClassDef]:
        return {
            cls
            for cls, names in scopes.items()
            if any(
                _bound_value(node, ChainMap(names, namespace)) is decorator
                for node in cls.decorator_list
            )
        }

    models = children(
        lambda base: inspect.isclass(base) and issubclass(base, BaseModel)
    )
    in_models = set(models)
    pending: list[Any] = [*models]
    while pending:
        nested = {
            base for base in bases[pending.pop()] if isinstance(base, ast.ClassDef)
        }
        pending += nested - in_models
        in_models |= nested
    with_fields = {
        *in_models,
        *decorated(pydantic_dataclass),
        *decorated(dataclasses.dataclass),
        *children(_is_typed_tuple_or_dict),
    }

    def fields(
        cls: ast.ClassDef, children: tuple[ast.ClassDef, ...] = ()
    ) -> dict[str, tuple[ast.ClassDef, ast.expr]]:
        """The annotated names of a class and of its bases, which it can replace."""
        found: dict[str, tuple[ast.ClassDef, ast.expr]] = {}
        for base in reversed(bases[cls]):
            if isinstance(base, ast.ClassDef) and base not in (cls, *children):
                found.update(fields(base, (cls, *children)))
        if cls in with_fields:
            own = _own_annotations(cls)
            found.update({name: (cls, own[name]) for name in own})
        return found

    found: set[str] = set()
    field_types: set[str] = set()
    read: set[ast.ClassDef] = set()
    pending = [*models, *decorated(pydantic_dataclass)]
    while pending:
        cls = pending.pop()
        if cls in read:
            continue
        read.add(cls)
        for name, (owner, annotation) in fields(cls).items():
            if cls in in_models and name.startswith("_"):
                continue  # a private attribute
            own = {owner.name: owner, **_class_bindings(owner)}
            names = ChainMap(own, scopes[owner], namespace, vars(builtins))
            loaded, named = _annotation_references([annotation], names, own)
            pending += [
                names[n] for n in named if isinstance(names.get(n), ast.ClassDef)
            ]
            loaded -= scopes[owner].keys()
            found |= loaded
            field_types |= loaded & named - own.keys()
    for cls, visible in scopes.items():
        if cls.decorator_list:
            annotations = _own_annotations(cls).values()
            names = ChainMap(visible, namespace)
            loaded, _ = _annotation_references(annotations, names, {})
            loaded -= visible.keys()
            found |= {n for n in loaded if _is_field_marker(namespace.get(n))}
    return found & namespace.keys(), field_types & namespace.keys()


def _class_attribute(name: str, definition: ast.ClassDef) -> str:
    """The attribute that `name` is in the class. Python renames private ones."""
    owner = definition.name.lstrip("_")
    if owner and name.startswith("__") and not name.endswith("__"):
        return f"_{owner}{name}"
    return name


def _restore_field_markers(
    cls: type, definition: ast.ClassDef, namespace: Mapping[str, Any]
) -> dict[str, Any]:
    """Write the markers in the annotations of a dataclass so that it still finds them.

    The artifact postpones annotations, and dataclasses then search their text. They
    miss a marker in quotes, or one from another module such as typing_extensions, and
    make a normal field of it. Returns the names that the new annotations need."""
    members = vars(cls)
    if "__dataclass_params__" not in members or "__pydantic_validator__" in members:
        return {}
    fields = {field.name for field in dataclasses.fields(cls)}
    markers = {"ClassVar": typing, "InitVar": dataclasses, "KW_ONLY": dataclasses}
    bindings: dict[str, Any] = {}
    for statement in definition.body:
        if not isinstance(statement, ast.AnnAssign):
            continue
        annotation = statement.annotation
        if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
            try:
                annotation = ast.parse(annotation.value.strip(), mode="eval").body
            except (SyntaxError, ValueError):
                continue
        generic = isinstance(annotation, ast.Subscript)
        node = annotation.value if generic else annotation
        owner = marker = None
        if isinstance(node, ast.Name):
            marker = namespace.get(node.id)
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            owner = namespace.get(node.value.id)
            marker = getattr(owner, node.attr, None)
        for name, module in markers.items():
            if marker is getattr(module, name):
                break
        else:
            continue
        # In a script that postpones annotations too, some of these are fields.
        target = statement.target
        if (
            isinstance(target, ast.Name)
            and _class_attribute(target.id, definition) in fields
        ):
            continue
        if owner is not None and owner is not module:
            while namespace.get(name, marker) is not marker:
                name += "_"
            bindings[name] = marker
            node = ast.Name(name, ast.Load())
        statement.annotation = (
            ast.Subscript(node, annotation.slice, ast.Load()) if generic else node
        )
    return bindings


_SOURCE_HEADER = "from __future__ import annotations"
_SOURCE_ENTRY_FILE = "user_function.py"
_PYTHON_CALLABLE_ARTIFACT = "python_callable"
_PYTHON_BUNDLE_ARTIFACT = "python_bundle"
_PYTHON_MODULE_BUNDLE_ARTIFACT = "python_module_bundle"
# Modules the Function image places beside user code.
_RESERVED_SOURCE_MODULES = frozenset(
    {"user_function", "lance_source", "lance_callable", "lance_blob"}
)
# The service accepts bundle paths made of these components only.
_SOURCE_PATH_COMPONENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_REQUIREMENT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


def _class_statements(
    definition: ast.ClassDef,
) -> tuple[dict[str, ast.expr], dict[str, ast.expr]]:
    """The annotations and the values that a class body states by name. Raises
    ValueError if it has any other statement."""
    annotated: dict[str, ast.expr] = {}
    assigned: dict[str, ast.expr] = {}
    for statement in definition.body:
        if isinstance(statement, ast.Pass) or (
            isinstance(statement, ast.Expr)
            and isinstance(statement.value, ast.Constant)
        ):
            continue
        if isinstance(statement, ast.AnnAssign):
            targets = [statement.target]
        elif isinstance(statement, ast.Assign):
            targets = statement.targets
        else:
            raise ValueError("statement cannot be compared with a live class")
        for target in targets:
            if not isinstance(target, ast.Name):
                raise ValueError("target cannot be compared with a live class")
            if isinstance(statement, ast.AnnAssign):
                annotated[target.id] = statement.annotation
            if statement.value is not None:
                assigned[target.id] = statement.value
    return annotated, assigned


def _static_value(expression: ast.expr, local: Mapping[str, ast.expr]) -> Any:
    """What a constant, a global or a type stands for. Raises ValueError for
    expressions that compute something, or that use a name in `local`."""
    allowed = (
        *(ast.Name, ast.Attribute, ast.Subscript, ast.Constant, ast.Load),
        *(ast.Tuple, ast.List, ast.BinOp, ast.BitOr),
    )
    for node in ast.walk(expression):
        if not isinstance(node, allowed) or getattr(node, "id", None) in local:
            raise ValueError("expression cannot be compared with a live class")
    code = compile(ast.Expression(expression), "<notebook>", "eval")
    return eval(code, dict(vars(sys.modules["__main__"])))


def _same_data(actual: Any, stated: Any) -> bool:
    """Whether `actual` is made of the same plain data as the literal `stated`.
    Equal numbers can have different types, also inside a container."""
    if type(actual) is not type(stated):
        return False
    if isinstance(stated, dict):
        return _same_data(list(actual.items()), list(stated.items()))
    if isinstance(stated, (tuple, list)):
        return len(actual) == len(stated) and all(map(_same_data, actual, stated))
    if isinstance(stated, set):
        return len(actual) == len(stated) and all(
            any(_same_data(item, other) for other in stated) for item in actual
        )
    return repr(actual) == repr(stated)


def _stands_for(
    expression: ast.expr, local: Mapping[str, ast.expr], actual: Any
) -> bool:
    try:
        literal = ast.literal_eval(expression)
    except (TypeError, ValueError):
        # Objects that look the same can still be different, such as two
        # versions of a class.
        stated = _static_value(expression, local)
        return actual is stated or (
            type(stated) in (str, bytes, int, float) and _same_data(actual, stated)
        )
    return _same_data(actual, literal)


def _dataclass_options(cls: type) -> dict[str, Any]:
    """The arguments of the `@dataclass` that made `cls`."""
    members = vars(cls)
    names = ("init", "repr", "eq", "order", "unsafe_hash", "frozen")
    fields = [cls.__dataclass_fields__.get(name) for name in cls.__annotations__]
    # Class variables have neither.
    kw_only = {getattr(field, "kw_only", None) for field in fields} & {True, False}
    return {
        **{name: getattr(members["__dataclass_params__"], name) for name in names},
        "match_args": "__match_args__" in members,
        # Fields that differ are not the work of the decorator.
        "kw_only": kw_only if len(kw_only) > 1 else True in kw_only,
        "slots": "__slots__" in members,
        "weakref_slot": "__weakref__" in members.get("__slots__", ()),
    }


def _same_decorators(definition: ast.ClassDef, cls: type) -> bool:
    """`@dataclass` is the only decorator that leaves its arguments in the class."""
    if "__dataclass_params__" not in vars(cls):
        return not definition.decorator_list
    if len(definition.decorator_list) != 1:
        return False
    decorator = definition.decorator_list[0]
    options = {
        name: parameter.default
        for name, parameter in inspect.signature(
            dataclasses.dataclass
        ).parameters.items()
        if parameter.kind is inspect.Parameter.KEYWORD_ONLY
    }
    if isinstance(decorator, ast.Call):
        if decorator.args:
            return False
        for option in decorator.keywords:
            options[option.arg] = ast.literal_eval(option.value)
        decorator = decorator.func
    return (
        _static_value(decorator, {}) is dataclasses.dataclass
        and _dataclass_options(cls) == options
    )


def _same_bases(definition: ast.ClassDef, cls: type) -> bool:
    if definition.keywords or getattr(definition, "type_params", None):
        return False
    bases: tuple[Any, ...] = cls.__bases__
    if typing.is_typeddict(cls):
        if cls.__optional_keys__ or not cls.__total__:
            return False
        bases = (typing.TypedDict,)
    elif "_field_defaults" in vars(cls):
        bases = (typing.NamedTuple,)
    elif type(cls) not in (type, enum.EnumMeta):
        # Other metaclasses, like the one of Pydantic, can keep what the
        # definition states anywhere.
        return False
    elif isinstance(cls, enum.EnumMeta) and (
        getattr(cls, "_boundary_", None)
        is not getattr(cls.__bases__[-1], "_boundary_", None)
    ):
        return False
    for base in cls.__mro__[1:]:
        # This hook receives the class keywords, and can also keep them anywhere.
        if "__init_subclass__" in vars(base) and (
            base.__module__ not in ("builtins", "enum", "typing")
        ):
            return False
    stated = tuple(_static_value(base, {}) for base in definition.bases)
    return (stated or (object,)) == vars(cls).get("__orig_bases__", bases)


def _same_annotations(
    annotated: Mapping[str, ast.expr], assigned: Mapping[str, ast.expr], cls: type
) -> bool:
    annotations = inspect.get_annotations(cls)
    # The order is the one of the constructor's parameters.
    if list(annotations) != list(annotated):
        return False
    for name, stated in annotated.items():
        actual = annotations[name]
        if isinstance(actual, typing.ForwardRef):
            actual = actual.__forward_arg__
        if isinstance(actual, str) and (
            ast.unparse(ast.parse(actual, mode="eval")) == ast.unparse(stated)
        ):
            continue  # from __future__ import annotations
        value = _static_value(stated, assigned)
        if value != actual or repr(value) != repr(actual):
            return False
    return True


def _same_values(
    annotated: Mapping[str, ast.expr], assigned: Mapping[str, ast.expr], cls: type
) -> bool:
    missing = dataclasses.MISSING
    enum_members = getattr(cls, "__members__", {})
    if list(enum_members) != [name for name in assigned if name in enum_members]:
        return False
    fields = vars(cls).get("__dataclass_fields__", {})
    for name in {**annotated, **assigned}:
        # Every place where the class keeps a value for the name.
        actual = [vars(cls).get(name, missing)]
        if name in enum_members:
            actual = [enum_members[name].value]
        elif name in getattr(cls, "_fields", ()) and "_field_defaults" in vars(cls):
            actual = []
        elif inspect.ismemberdescriptor(actual[0]) and "__slots__" in vars(cls):
            actual = []
        if name in annotated and name in fields:
            field = fields[name]
            options = (field.init, field.repr, field.compare, field.hash)
            if options != (True, True, True, None) or field.metadata:
                return False
            if field.default_factory is not missing:
                return False
            actual.append(field.default)
        elif name in annotated and "_field_defaults" in vars(cls):
            actual.append(cls._field_defaults.get(name, missing))

        if name not in assigned:
            if any(value is not missing for value in actual):
                return False
            continue
        for value in actual or [missing]:
            if not _stands_for(assigned[name], assigned, value):
                return False
    return True


def _generated_members(cls: type) -> set[tuple[str, Any]]:
    """The members that Python itself adds to classes of the kind of `cls`."""

    class Sample(typing.Generic[typing.TypeVar("T")]):
        field: int

    samples: list[Any] = [Sample]
    fields = [("field", int)]
    if "__dataclass_params__" in vars(cls):
        every = dict.fromkeys(("order", "frozen", "slots", "weakref_slot"), True)
        samples += [
            dataclasses.make_dataclass("Sample", fields),
            dataclasses.make_dataclass("Sample", fields, **every),
        ]
    elif isinstance(cls, enum.EnumMeta):
        kinds = (enum.Enum, enum.IntEnum, enum.StrEnum, enum.Flag, enum.IntFlag)
        samples += [kind("Sample", "field") for kind in kinds]
        samples.append(enum.Enum("Sample", "field", type=str))
    elif typing.is_typeddict(cls):
        samples.append(typing.TypedDict("Sample", dict(fields)))
    elif "_field_defaults" in vars(cls):
        samples.append(typing.NamedTuple("Sample", fields))
    members = {
        _member_origin(name, member)
        for sample in samples
        for name, member in vars(sample).items()
        if name != "field"
    }
    # Python 3.14 adds these depending on how the annotations are written and read.
    lazy = ("__annotate_func__", "__annotations_cache__", "__classdictcell__")
    return members | {(name, False) for name in lazy}


def _member_origin(name: str, member: Any) -> tuple[str, Any]:
    """The name of a member and, for functions, the code that they come from."""
    code = getattr(getattr(member, "__func__", member), "__code__", None)
    if code is None:
        return name, callable(member)
    return name, (code.co_filename, code.co_name)


def _has_only(stated: set[str], elsewhere: set[str], cls: type) -> bool:
    """Whether Python generated all that `cls` has besides the `stated` names.

    The rest comes from a decorator, a base or a later change. `elsewhere` are
    the names that any definition of the class assigns.
    """
    generated = _generated_members(cls)
    return all(
        name in stated
        or (name not in elsewhere and _member_origin(name, member) in generated)
        for name, member in vars(cls).items()
    )


def _defines_class(definition: ast.ClassDef, elsewhere: set[str], cls: type) -> bool:
    """Whether running `definition` would create a class that behaves like `cls`.

    What the live class cannot confirm counts as a difference.
    """
    try:
        annotated, assigned = _class_statements(definition)
        docstring = ast.get_docstring(definition)
        actual = inspect.cleandoc(cls.__doc__ or "")
        # Dataclasses and named tuples describe their signature by default.
        if (docstring or "") != actual and (
            docstring or not actual.startswith(f"{cls.__name__}(")
        ):
            return False
        return (
            _same_decorators(definition, cls)
            and _same_bases(definition, cls)
            and _same_annotations(annotated, assigned, cls)
            and _same_values(annotated, assigned, cls)
            and _has_only({*annotated, *assigned}, elsewhere, cls)
        )
    except Exception:
        # Names that are gone, or values and types that refuse the comparison.
        return False


def _notebook_class_source(cls: type) -> Optional[str]:
    """Source of a class from the notebook cell that defined it.

    IPython lists the cells of the session in `_ih`. That includes cells that
    failed before they reached the class, so a definition only counts if `cls`
    confirms all of it.
    """
    if cls.__module__ != "__main__":
        return None
    definitions = []
    names: set[str] = set()
    for cell in getattr(sys.modules.get("__main__"), "_ih", ()):
        try:
            module = ast.parse(cell)
        except SyntaxError:
            continue
        for node in ast.walk(module):
            if isinstance(node, ast.ClassDef) and node.name == cls.__name__:
                if node in module.body:
                    definitions.append(node)
                names.update(
                    child.id
                    for child in ast.walk(node)
                    if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store)
                )
    for node in reversed(definitions):
        if _defines_class(node, names, cls):
            return ast.unparse(node)
    return None


def _class_source(cls: type) -> str:
    """Source of a module-level class.

    `inspect.getsource` finds a class through its module's file, which a
    notebook cell or a doctest does not have. A method's code object records
    where the class body really is, so that is consulted first.
    """
    for member in vars(cls).values():
        if isinstance(member, (staticmethod, classmethod)):
            member = member.__func__
        elif isinstance(member, property):
            member = member.fget
        elif isinstance(member, functools.cached_property):
            member = member.func
        code = (
            getattr(inspect.unwrap(member), "__code__", None)
            if callable(member)
            else None
        )
        if code is None:
            continue
        lines = linecache.getlines(code.co_filename)
        try:
            module = ast.parse("".join(lines))
        except SyntaxError:
            continue
        for node in module.body:
            if (
                isinstance(node, ast.ClassDef)
                and node.name == cls.__name__
                and node.lineno <= code.co_firstlineno <= node.end_lineno
            ):
                start = min(
                    [node.lineno]
                    + [decorator.lineno for decorator in node.decorator_list]
                )
                return "".join(lines[start - 1 : node.end_lineno])
    try:
        return inspect.getsource(cls)
    except (OSError, TypeError):
        source = _notebook_class_source(cls)
        if source is None:
            raise
        return source


def _definition_node(
    target: Any, *, entry: bool
) -> Union[ast.FunctionDef, ast.ClassDef]:
    is_class = inspect.isclass(target)
    try:
        source = _class_source(target) if is_class else inspect.getsource(target)
    except (OSError, TypeError) as error:
        raise ValueError(
            f"@function requires inspectable Python source for {target.__qualname__!r}"
        ) from error
    if source[:1].isspace():
        # Dedenting the source would also change the text of its multi-line
        # strings, so parse it as an indented block instead.
        block = ast.parse(f"if True:\n{source}").body[0]
        assert isinstance(block, ast.If)
        body = block.body
    else:
        body = ast.parse(source).body
    definitions = [
        node
        for node in body
        if isinstance(
            node,
            (ast.ClassDef,) if is_class else (ast.FunctionDef, ast.AsyncFunctionDef),
        )
        and node.name == target.__name__
    ]
    if len(definitions) != 1 or isinstance(definitions[0], ast.AsyncFunctionDef):
        raise ValueError(
            "@function source must contain exactly one "
            + ("class" if is_class else "synchronous function")
        )
    definition = definitions[0]
    if entry:
        if any(
            not _is_function_decorator(decorator)
            for decorator in definition.decorator_list
        ):
            raise ValueError("@function cannot package additional Python decorators")
        definition.decorator_list = []
    return definition


def _definition_namespace(target: Any) -> Mapping[str, Any]:
    """The module namespace a function or class resolves its globals in."""
    if inspect.isclass(target):
        module = sys.modules.get(target.__module__)
        if module is None:
            raise ValueError(
                f"@function cannot resolve the module of {target.__qualname__!r}"
            )
        namespace = vars(module)
        environment = namespace.get("__builtins__", builtins)
        environment = (
            vars(environment)
            if isinstance(environment, types.ModuleType)
            else environment
        )
    else:
        namespace = target.__globals__
        environment = target.__builtins__
    # The artifact runs under the standard builtins; only the exact mapping is
    # provably equivalent (a subclass or copy can change lookups and hooks).
    if environment is not vars(builtins):
        raise ValueError("@function cannot package a non-standard builtins environment")
    return namespace


def _is_self_reference(target: Any, namespace: Mapping[str, Any], name: str) -> bool:
    """`name` inside the definition means the definition itself unless the
    module has since bound it to something else."""
    if name != target.__name__:
        return False
    bound = namespace.get(name, target)
    if bound is target:
        return True
    # The decorator's own result is the one wrapper known to behave like
    # `target`; any other binding may differ from the packaged definition.
    return type(bound) is FunctionDefinition and bound._function is target


def _public_module(module_name: str, qualname: str, value: Any) -> str:
    """The public standard library module that exposes `value`.

    Private ones differ between Python versions: `pathlib.Path` is defined in
    `pathlib._local` on Python 3.13, which older versions don't have."""
    package, *parts = module_name.split(".")
    if package in sys.stdlib_module_names:
        for depth, part in enumerate(parts, 1):
            if part.startswith("_"):
                public = ".".join([package, *parts[: depth - 1]])
                if getattr(sys.modules.get(public), qualname, None) is value:
                    return public
                break
    return module_name


def _bound_method_import(value: Any) -> Optional[tuple[str, str]]:
    """The module and name to import `value` from if it is a function such as
    `random.randint`, a method that its module keeps under a name of its own."""
    if isinstance(value, (types.MethodType, types.BuiltinMethodType)):
        for module_name in (value.__module__, type(value.__self__).__module__):
            module = sys.modules.get(module_name)
            if module is not None and module_name != "__main__":
                for name, member in vars(module).items():
                    if member is value:
                        return module_name, name
    return None


def _pydantic_type_name(value: Any) -> Optional[str]:
    """The name of a Pydantic type such as `PositiveInt`. These are `Annotated`
    types, which don't know their own name or module."""
    if typing.get_origin(value) is typing.Annotated:
        for module in (pydantic_types, pydantic_networks):
            for name in module.__all__:
                if getattr(module, name, None) is value:
                    return name
    return None


def _is_type_statement(value: Any) -> bool:
    """Whether `type X = ...` made `value`, or its backport for older Pythons."""
    kinds = (
        getattr(sys.modules.get(module), "TypeAliasType", None)
        for module in ("typing", "typing_extensions")
    )
    return any(isinstance(value, kind) for kind in kinds if kind is not None)


def _is_type_alias(value: Any) -> bool:
    """Whether `value` is a type such as `list[int]`, which has no import of its own."""
    if isinstance(value, typing.NewType) or _is_type_statement(value):
        return value.__module__ == "__main__"
    if _generic_model(value) is not None:
        return True
    return (
        typing.get_origin(value) is not None
        and hasattr(value, "__args__")
        and _pydantic_type_name(value) is None
    )


def _generic_model(value: Any) -> Optional[tuple[type, tuple[Any, ...]]]:
    """The model and the arguments of a type such as `Page[int]`, which is a class."""
    if not inspect.isclass(value):
        return None
    metadata = vars(value).get("__pydantic_generic_metadata__")
    if not metadata or metadata["origin"] is None:
        return None
    return metadata["origin"], metadata["args"]


def _constraint_arguments(value: Any) -> dict[str, Any]:
    """The arguments of the Pydantic or annotated_types object `value`."""
    if dataclasses.is_dataclass(value):
        return {
            field.name: getattr(value, field.name)
            for field in dataclasses.fields(value)
            if field.init
        }
    return dict(vars(value))


def _packaged_by_source(value: Any) -> bool:
    """Functions and classes defined in `__main__` -- notebook cells and
    scripts -- have no module a worker can import, so their source travels."""
    if not (inspect.isfunction(value) or inspect.isclass(value)):
        return False
    if getattr(value, "__module__", None) != "__main__":
        return False
    qualname = value.__qualname__
    if "<" in qualname or "." in qualname:
        raise ValueError(
            f"@function cannot package {qualname!r}: only module-level functions and "
            "classes travel with a Function, not lambdas, closures, or nested "
            "definitions"
        )
    return True


def _validate_package_requirements(kind: str, packages: Sequence[str]) -> None:
    for index, package in enumerate(packages):
        field = f"{kind}[{index}]"
        if not isinstance(package, str):
            raise TypeError(f"{field} must be a string, got {package!r}")
        if not package or package != package.strip():
            raise ValueError(
                f"{field} requirement {package!r} must be non-empty and trimmed"
            )
        try:
            if kind == "conda":
                _validate_conda_requirement(package)
            else:
                candidate = package
                if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*://", package):
                    candidate = f"dependency @ {package}"
                Requirement(candidate)
        except ValueError as error:
            raise ValueError(
                f"invalid {field} requirement {package!r}: {error}"
            ) from error


def _requirement_name(requirement: str) -> str:
    requirement = requirement.rpartition("::")[2]
    match = _REQUIREMENT_NAME.match(requirement.strip())
    return _normalized_distribution(match.group(0) if match else requirement)


def _normalized_distribution(name: str) -> str:
    return re.sub(r"[-_.]+", "_", name).lower()


def _installed_roots() -> tuple[str, ...]:
    import os
    import site
    import sysconfig

    roots = set(site.getsitepackages())
    roots.add(site.getusersitepackages())
    paths = sysconfig.get_paths()
    for key in ("purelib", "platlib", "stdlib", "platstdlib"):
        if key in paths:
            roots.add(paths[key])
    return tuple(os.path.realpath(root) + os.sep for root in roots)


def _module_locations(module: types.ModuleType) -> tuple[str, ...]:
    import os

    file = getattr(module, "__file__", None)
    if file:
        return (os.path.realpath(file),)
    return tuple(os.path.realpath(path) for path in getattr(module, "__path__", ()))


def _module_locations_for_name(module_name: str) -> tuple[str, ...]:
    """Where a top-level module would be imported from, without importing it
    when it is not already loaded."""
    import os

    top = module_name.partition(".")[0]
    module = sys.modules.get(top)
    if module is not None:
        return _module_locations(module)
    try:
        spec = importlib.util.find_spec(top)
    except (AttributeError, ImportError, ValueError):
        return ()
    if spec is None:
        return ()
    if spec.submodule_search_locations:
        return tuple(os.path.realpath(path) for path in spec.submodule_search_locations)
    if spec.origin and spec.origin not in {"built-in", "frozen"}:
        return (os.path.realpath(spec.origin),)
    return ()


def _blob_writer_annotation_source(annotation: Any, writer_name: str) -> str:
    if annotation is BlobWriter:
        return writer_name
    if annotation is type(None):
        return "None"
    if annotation is bytes:
        return "bytes"
    if annotation is Ellipsis:
        return "..."
    origin = get_origin(annotation)
    arguments = get_args(annotation)
    if origin is Annotated:
        return _blob_writer_annotation_source(arguments[0], writer_name)
    elements = [_blob_writer_annotation_source(arg, writer_name) for arg in arguments]
    if origin in (Union, types.UnionType):
        return " | ".join(elements)
    return f"{origin.__name__}[{', '.join(elements)}]"


class _SourcePackager:
    """Builds the entry module of a Function artifact.

    The module holds the definition plus exactly the module-level names it
    references: modules as imports, importable classes and functions as
    imports, captured values inline, and functions and classes defined in
    ``__main__`` by source, recursively, dependencies first.
    """

    def __init__(self, code_modules: frozenset[str], requirements: frozenset[str]):
        self._code_modules = code_modules
        self._requirements = requirements
        self._imports: dict[str, str] = {}
        self._support_imports: dict[str, str] = {}
        self._definitions: list[str] = []
        self._packaged: set[int] = set()
        self._in_model: set[int] = set()
        self._names: dict[str, Any] = {}
        # The names that `_definitions` binds so far, and those each alias needs.
        self._defined: set[str] = set()
        self._alias_names: dict[str, set[str]] = {}
        self._warned_imports: set[str] = set()

    def package(self, target: Any, signature: FunctionSignature) -> str:
        entry = self._definition(target, entry=True, signature=signature)
        parts = [_SOURCE_HEADER]
        # Captured values are rebuilt with the support modules, so those come first.
        imports = [
            *(self._support_imports[alias] for alias in sorted(self._support_imports)),
            *(self._imports[name] for name in sorted(self._imports)),
        ]
        if imports:
            parts.extend(["", *imports])
        for definition in self._definitions:
            parts.extend(["", definition])
        parts.extend(["", entry, ""])
        return "\n".join(parts)

    def _definition(
        self, target: Any, *, entry: bool, signature: Optional[FunctionSignature] = None
    ) -> str:
        definition = _definition_node(target, entry=entry)
        if not inspect.isclass(target) and inspect.getclosurevars(target).nonlocals:
            raise ValueError(
                "@function cannot package functions that capture closure values"
            )
        namespace = _definition_namespace(target)
        field_markers = (
            _restore_field_markers(target, definition, namespace)
            if isinstance(definition, ast.ClassDef)
            else {}
        )
        blob_bindings = (
            self._blob_annotations(target, definition, signature, namespace)
            if signature is not None
            else {}
        )
        source = ast.unparse(definition)
        references = _module_references(f"{_SOURCE_HEADER}\n\n{source}\n")
        dynamic = sorted(references & _DYNAMIC_NAMESPACE_ACCESS)
        if dynamic:
            raise ValueError(
                f"@function cannot package dynamic namespace access: {dynamic!r}. "
                "These operations can access names outside the packaged "
                "Function's reconstructed module namespace. Reference dependencies "
                "explicitly. " + _NAMESPACE_HELPER_HINT
            )
        namespace_bindings, blocked_modules, blocked_operations = (
            _namespace_import_bindings(definition)
        )
        if blocked_modules:
            raise _namespace_import_error(blocked_modules)
        if blocked_operations:
            raise _namespace_operation_error(blocked_operations)
        invalid_operations = _namespace_binding_errors(definition, namespace_bindings)
        if invalid_operations:
            raise _namespace_operation_error(invalid_operations)
        self._warn_unshipped_direct_imports(definition)
        self._packaged.add(id(target))
        self._claim(target.__name__, ("definition", id(target)))
        for name, value in {**field_markers, **blob_bindings}.items():
            self._bind(name, value, definition=definition)
        if isinstance(definition, ast.ClassDef):
            field_types = _field_type_references(target, definition, namespace)
            for name in sorted(field_types - references - {target.__name__}):
                self._bind_field_type(name, namespace[name], definition)
        nested_names, nested_types = _nested_field_types(definition, namespace)
        for name in sorted(nested_names - references - {target.__name__}):
            self._bind_field_type(name, namespace[name], definition)
        unresolved = []
        for name in sorted(references):
            if name == target.__name__:
                if not _is_self_reference(target, namespace, name):
                    raise ValueError(
                        f"@function cannot package {name!r}: the module binds that "
                        "name to another value, which the artifact's own "
                        "definition would shadow"
                    )
                continue
            if name in namespace:
                self._bind(name, namespace[name], definition=definition)
            elif not hasattr(builtins, name):
                unresolved.append(name)
        if unresolved:
            raise ValueError(
                f"@function source contains unresolved global names: {unresolved!r}"
            )
        # Code that uses a type alias as a value mostly gives it to Pydantic.
        nested = nested_types | (references & self._alias_names.keys())
        if _uses_type_adapter(definition, namespace):
            nested |= references
        if hasattr(target, "__pydantic_validator__"):
            nested |= field_types
        self._bind_nested_field_types(nested, definition, namespace)
        return source

    def _blob_annotations(
        self,
        target: Any,
        definition: Union[ast.FunctionDef, ast.ClassDef],
        signature: FunctionSignature,
        namespace: Mapping[str, Any],
    ) -> dict[str, type]:
        """Bind Blob annotations to worker types, including postponed aliases."""
        readers = {
            parameter.name: parameter
            for parameter in signature.inputs
            if parameter.blob_access == "reader"
        }
        if not readers and not signature.output.blob_writer_paths:
            return {}
        if isinstance(definition, ast.ClassDef):
            call = next(
                (
                    member
                    for member in definition.body
                    if isinstance(member, ast.FunctionDef) and member.name == "__call__"
                ),
                None,
            )
            if call is None:
                return {}
        else:
            call = definition

        def alias(name: str) -> str:
            # Avoid shadowing globals used by the body or other definitions.
            while name in namespace or name in self._names or name == definition.name:
                name += "_"
            return name

        bindings = {}
        reader_types = {
            reference.arrow_type: cls for cls, reference in _REFERENCE_TYPES.items()
        }
        names = {}
        for argument in (*call.args.args, *call.args.kwonlyargs):
            if argument.arg in readers:
                arrow_type = readers[argument.arg].arrow_type
                kind = reader_types.get(arrow_type, BlobReader)
                if kind not in names:
                    names[kind] = alias(
                        "_lance_blob_reader"
                        if kind is BlobReader
                        else f"_lance_{arrow_type}"
                    )
                    bindings[names[kind]] = kind
                annotation = names[kind]
                if readers[argument.arg].nullable:
                    annotation += " | None"
                argument.annotation = ast.parse(annotation, mode="eval").body
        if signature.output.blob_writer_paths:
            method = inspect.isclass(target)
            callable_ = _class_call(target) if method else target
            annotations = get_type_hints(callable_, include_extras=True)
            if _is_vectorized_callable(callable_, method=method):
                name = alias("_lance_arrow")
                for argument in (*call.args.args, *call.args.kwonlyargs):
                    arrow_type = annotations.get(argument.arg)
                    if arrow_type is pa.Array or arrow_type is pa.RecordBatch:
                        argument.annotation = ast.parse(
                            f"{name}.{arrow_type.__name__}", mode="eval"
                        ).body
                bindings[name] = pa
            return_type = annotations.get("return")
            if _uses_blob_writer(return_type):
                name = alias("_lance_blob_writer")
                annotation = _blob_writer_annotation_source(return_type, name)
                call.returns = ast.parse(annotation, mode="eval").body
                bindings[name] = BlobWriter
        return bindings

    def _claim(self, name: str, meaning: Any) -> None:
        claimed = self._names.setdefault(name, meaning)
        if claimed != meaning:
            raise ValueError(
                f"@function cannot package {name!r}: packaged definitions bind that "
                "name to different values"
            )

    def _bind(
        self,
        name: str,
        value: Any,
        *,
        definition: Optional[Union[ast.FunctionDef, ast.ClassDef]] = None,
    ) -> None:
        if _is_type_alias(value):
            meaning = ("alias", id(value))
            if self._names.get(name) != meaning:
                self._claim(name, meaning)
                source = self._alias_source(name, value)
                self._definitions.append(source)
                self._defined.add(name)
            return
        if _packaged_by_source(value):
            if value.__name__ != name:
                raise ValueError(
                    f"@function packages {value.__qualname__!r} by source, so it "
                    f"must be referenced by its own name, not {name!r}"
                )
            if id(value) not in self._packaged:
                # `_bind_field_type` may replace the list while this runs.
                source = self._definition(value, entry=False)
                self._definitions.append(source)
                self._defined.add(name)
            self._claim(name, ("definition", id(value)))
            return
        line = self._global_source(name, value, definition=definition)
        self._claim(name, line)
        self._imports[name] = line
        if definition is not None and isinstance(value, types.ModuleType):
            for submodule in sorted(_loaded_submodules(definition, name, value)):
                self._support_module(submodule)

    def _bind_field_type(
        self,
        name: str,
        value: Any,
        definition: Union[ast.FunctionDef, ast.ClassDef],
    ) -> None:
        """Bind a name from a field annotation, or leave it out if it cannot be
        packaged: the class may not need it."""
        state = {key: copy.copy(value) for key, value in vars(self).items()}
        try:
            self._bind(name, value, definition=definition)
        except (TypeError, ValueError):
            vars(self).update(state)

    def _bind_nested_field_types(
        self,
        field_types: set[str],
        definition: Union[ast.FunctionDef, ast.ClassDef],
        namespace: Mapping[str, Any],
    ) -> None:
        """Bind the types that Pydantic needs to read the fields of other classes, such
        as a dataclass that is the type of a model's field."""
        bases = getattr(definition, "bases", ())
        names = field_types | {base.id for base in bases if isinstance(base, ast.Name)}
        aliases = list(names)
        while aliases:
            nested = self._alias_names.get(aliases.pop(), set()) - names
            names |= nested
            aliases.extend(nested)
        for name in sorted(names):
            cls = namespace.get(name)
            if (
                not _has_typed_fields(cls)
                or id(cls) not in self._packaged
                or id(cls) in self._in_model
            ):
                continue
            self._in_model.add(id(cls))
            nested = _definition_node(cls, entry=False)
            globals_ = _definition_namespace(cls)
            nested_types = _field_type_references(cls, nested, globals_, in_model=True)
            for type_name in sorted(nested_types - {cls.__name__}):
                self._bind_field_type(type_name, globals_[type_name], nested)
            self._bind_nested_field_types(nested_types, nested, globals_)

    def _alias_source(self, name: str, value: Any) -> str:
        """A statement that rebuilds the type alias `name`, whose value can come from
        any module or notebook cell. Binds the types and functions it is made of.

        `_bind_field_type` tries aliases that the class may not need, so refuse what
        might not come out the same, and use private names for imports."""
        lazy = sys.version_info >= (3, 12) and isinstance(value, typing.TypeAliasType)
        main = vars(sys.modules["__main__"])
        names = self._alias_names[name] = set()

        def unsupported(value: Any) -> TypeError:
            return _unsupported_capture(name, type(value).__name__)

        def emit_name(value: Any, *, is_type: bool = True) -> str:
            """A class, a function, or another type that has a name."""
            module = getattr(value, "__module__", None)
            own_name = getattr(value, "__name__", None)
            pydantic_name = _pydantic_type_name(value)
            if pydantic_name is not None:
                module, own_name = "pydantic", pydantic_name
            if not isinstance(own_name, str):
                raise unsupported(value)
            if module == "__main__":
                if main.get(own_name) is not value:
                    raise unsupported(value)
                self._bind(own_name, value)
                names.add(own_name)
                if lazy or own_name in self._defined:
                    return own_name
                if is_type:
                    # Its definition uses this alias, so it comes later.
                    return repr(own_name)
                raise unsupported(value)
            local = f"_lancedb_{str(module).replace('.', '_')}_{own_name}"
            line = self._global_source(local, value)
            while self._names.get(local, line) != line:  # `a.b_C` and `a.b.C`
                local += "_"
                line = self._global_source(local, value)
            self._claim(local, line)
            self._imports[local] = line
            return local

        def emit_generic(value: Any) -> str:
            return emit_name(value, is_type=False)

        def emit_types(values: Sequence[Any]) -> str:
            return ", ".join(map(emit_type, values)) or "()"

        def emit_type(value: Any) -> str:
            if value is None or value is type(None):
                return "None"
            if value is Ellipsis:
                return "..."
            if isinstance(value, (str, typing.ForwardRef)):
                # Which type it names depends on the class that uses the alias.
                raise unsupported(value)
            if (
                not _is_type_alias(value)
                or isinstance(value, typing.NewType)
                or _is_type_statement(value)
            ):
                return emit_name(value)
            generic = _generic_model(value)
            if generic is not None:
                return f"{emit_generic(generic[0])}[{emit_types(generic[1])}]"
            origin = typing.get_origin(value)
            try:
                arguments = typing.get_args(value)
            except IndexError as error:  # an invalid `Callable`
                raise unsupported(value) from error
            if origin is typing.Annotated:
                metadata = ", ".join(map(emit_value, value.__metadata__))
                annotated = emit_type(value.__origin__)
                return f"{emit_name(typing.Annotated)}[{annotated}, {metadata}]"
            if origin is typing.Literal:
                literals = ", ".join(map(emit_value, arguments))
                return f"{emit_name(typing.Literal)}[{literals}]"
            if origin in (typing.Union, types.UnionType):
                emitted = list(map(emit_type, arguments))
                # `X | Y` cannot hold a quoted type.
                if origin is types.UnionType and not any(
                    argument.startswith(("'", '"')) for argument in emitted
                ):
                    return " | ".join(emitted)
                return f"{emit_name(typing.Union)}[{', '.join(emitted)}]"
            # `typing.List[int]` is not equal to `list[int]`.
            named = getattr(typing, getattr(value, "_name", None) or "", None)
            if typing.get_origin(named) is origin:
                origin = named
            if (
                typing.get_origin(value) is collections.abc.Callable
                and len(arguments) == 2
                and isinstance(arguments[0], list)
            ):
                parameters = ", ".join(map(emit_type, arguments[0]))
                result = emit_type(arguments[1])
                return f"{emit_generic(origin)}[[{parameters}], {result}]"
            return f"{emit_generic(origin)}[{emit_types(arguments)}]"

        def emit_call(function: Any, arguments: Mapping[str, Any]) -> str:
            called = emit_name(function)
            listed = ", ".join(f"{k}={emit_value(v)}" for k, v in arguments.items())
            return f"{called}({listed})"

        def emit_value(value: Any) -> str:
            """An argument of `Literal`, or what `Annotated` adds to a type."""
            if value is Ellipsis:
                return "..."
            if isinstance(value, enum.Enum):
                # A combination of flags is not a member.
                if type(value).__members__.get(value.name) is not value:
                    raise unsupported(value)
                return f"{emit_name(type(value), is_type=False)}[{value.name!r}]"
            if isinstance(value, types.MethodDescriptorType):  # such as str.strip
                return f"{emit_name(value.__objclass__)}.{value.__name__}"
            if inspect.isroutine(value) or inspect.isclass(value):
                return emit_name(value, is_type=False)
            if _is_type_alias(value):
                return emit_type(value)
            cls = type(value)
            if cls.__module__.partition(".")[0] not in ("pydantic", "annotated_types"):
                return self._captured_source(name, value, builtin=emit_name)
            # Rebuild the object here first, to be sure that it comes out the same.
            if isinstance(value, FieldInfo):
                # Before 2.11, models that use it add names to `_attributes_set`.
                cls, arguments = Field, {}
                for key in sorted(value._attributes_set.keys() - {"annotation"}):
                    argument = getattr(value, key, PydanticUndefined)
                    if argument is not PydanticUndefined:
                        arguments[key] = argument
                for constraint in value.metadata:
                    arguments.update(_constraint_arguments(constraint))
            elif dataclasses.is_dataclass(value):
                defaults = {f.name: f.default for f in dataclasses.fields(value)}
                arguments = {
                    key: argument
                    for key, argument in _constraint_arguments(value).items()
                    if argument is not defaults[key]
                }
            elif "GeneralMetadata" in cls.__name__:  # from condecimal()
                arguments = {
                    key: argument
                    for key, argument in _constraint_arguments(value).items()
                    if argument is not None
                }
                rebuilt: dict[str, Any] = {}
                for constraint in Field(**arguments).metadata:
                    rebuilt.update(_constraint_arguments(constraint))
                rebuilt = {k: v for k, v in rebuilt.items() if v is not None}
                if rebuilt != arguments:
                    raise unsupported(value)
                return emit_call(Field, arguments)
            else:
                raise unsupported(value)
            if repr(cls(**arguments)) != repr(value):
                raise unsupported(value)
            return emit_call(cls, arguments)

        if isinstance(value, typing.NewType):
            if value.__name__ != name and main.get(value.__name__) is value:
                return f"{name} = {emit_name(value)}"
            supertype = emit_type(value.__supertype__)
            return (
                f"{name} = {emit_name(typing.NewType)}({value.__name__!r}, {supertype})"
            )
        if _is_type_statement(value):
            if value.__name__ != name:
                return f"{name} = {emit_name(value)}"
            if value.__type_params__:
                raise unsupported(value)
            try:
                aliased = value.__value__
            except Exception as error:
                raise unsupported(value) from error
            if lazy:
                return f"type {name} = {emit_type(aliased)}"
            return f"{name} = {emit_name(type(value))}({name!r}, {emit_type(aliased)})"
        return f"{name} = {emit_type(value)}"

    def _global_source(
        self,
        name: str,
        value: Any,
        *,
        definition: Optional[Union[ast.FunctionDef, ast.ClassDef]] = None,
    ) -> str:
        """One module-level line that rebinds `name` to `value` in the artifact:
        an import for modules and importable classes/functions, a captured
        copy otherwise."""
        approved = _approved_global_namespace_binding(definition, name, value)
        if approved is not None:
            return approved
        if value is BlobReader or value is BlobWriter:
            return f"from lance_blob import {value.__name__} as {name}"
        reference = _reference_type(value)
        if reference is not None:
            return f"from lance_blob import {reference.worker_class} as {name}"
        if isinstance(value, types.ModuleType):
            if value.__name__.split(".")[0] in _NAMESPACE_MODULES:
                raise _namespace_import_error([value.__name__])
            try:
                imported = importlib.import_module(value.__name__)
            except ImportError:
                imported = None
            if imported is not value:
                raise TypeError(
                    f"Function source references module {name!r} that does not "
                    f"import as {value.__name__!r}"
                )
            self._require_importable(value.__name__)
            return f"import {value.__name__} as {name}"
        if value is dataclasses.KW_ONLY:
            return f"from dataclasses import KW_ONLY as {name}"
        module_name = getattr(value, "__module__", None)
        qualname = getattr(value, "__qualname__", None)
        if _is_type_statement(value):
            qualname = value.__name__
        if (
            isinstance(module_name, str)
            and isinstance(qualname, str)
            and module_name != "__main__"
            and "." not in qualname
            and "<" not in qualname
        ):
            try:
                imported = getattr(importlib.import_module(module_name), qualname)
            except (ImportError, AttributeError):
                imported = None
            if imported is value:
                module_name = _public_module(module_name, qualname, value)
                self._require_importable(module_name)
                return f"from {module_name} import {qualname} as {name}"
        method = _bound_method_import(value)
        if method is not None:
            module_name, method_name = method
            self._require_importable(module_name)
            return f"from {module_name} import {method_name} as {name}"
        pydantic_name = _pydantic_type_name(value)
        if pydantic_name is not None:
            self._require_importable("pydantic")
            return f"from pydantic import {pydantic_name} as {name}"
        return f"{name} = {self._captured_source(name, value)}"

    def _captured_source(
        self,
        name: str,
        value: Any,
        *,
        builtin: Optional[Callable[[type], str]] = None,
    ) -> str:
        """An expression that rebuilds a copy of the global `name`. `builtin` gives
        the name to use for a builtin type.

        Literals and containers are written as Python literals, with set
        elements sorted by their source so the artifact does not depend on hash
        randomization. Arrow values are rebuilt from Arrow's IPC schema encoding
        and NumPy values from their dtype and elements.
        """
        builtin = builtin or self._builtin
        remaining = _MAX_CAPTURED_SOURCE
        enclosing: set[int] = set()

        def too_large() -> ValueError:
            return ValueError(
                f"Function global {name!r} is too large to capture: its source "
                f"exceeds {_MAX_CAPTURED_SOURCE} characters. Load large data inside "
                "the function or class body instead, for example from a table or a "
                "package resource shipped with code=."
            )

        def charge(source: str, nested: Sequence[str] = ()) -> str:
            nonlocal remaining
            remaining -= len(source) - sum(map(len, nested))
            if remaining < 0:
                raise too_large()
            return source

        def emit(value: Any) -> str:
            if value is None or type(value) in (bool, int, str, bytes):
                return charge(repr(value))
            if type(value) is float and math.isfinite(value):
                return charge(repr(value))
            if isinstance(value, (pa.DataType, pa.Field, pa.Schema)):
                return charge(self._arrow_source(name, value))
            numpy = sys.modules.get("numpy")
            if numpy is not None and (
                type(value) is numpy.ndarray or isinstance(value, numpy.generic)
            ):
                return emit_numpy(numpy, value)
            if type(value) in (tuple, list, dict, set, frozenset):
                return emit_container(value)
            raise _unsupported_capture(name, type(value).__name__)

        def emit_numpy(numpy: types.ModuleType, value: Any) -> str:
            # These convert to exact Python values; longdouble stays a NumPy scalar.
            if value.dtype.kind not in "biuf" or value.dtype.type is numpy.longdouble:
                raise _unsupported_capture(
                    name, f"{type(value).__name__} with dtype {value.dtype}"
                )
            # Every element takes at least one character; check before tolist().
            if value.size > remaining:
                raise too_large()
            alias = self._support_module("numpy")
            dtype = repr(value.dtype.str)
            if isinstance(value, numpy.generic):
                item = emit(value.item())
                return charge(f"{alias}.dtype({dtype}).type({item})", (item,))
            if value.size == 0:
                return charge(
                    f"{alias}.array([], dtype={dtype}).reshape({value.shape!r})"
                )
            elements = emit(value.tolist())
            source = f"{alias}.array({elements}, dtype={dtype})"
            return charge(source, (elements,))

        def emit_container(value: Any) -> str:
            if id(value) in enclosing:
                raise ValueError(
                    f"Function global {name!r} contains itself and cannot be "
                    "captured. " + _CAPTURE_REMEDY
                )
            if len(enclosing) == _MAX_CAPTURED_DEPTH:
                raise ValueError(
                    f"Function global {name!r} nests containers more than "
                    f"{_MAX_CAPTURED_DEPTH} levels deep and cannot be captured. "
                    + _CAPTURE_REMEDY
                )
            enclosing.add(id(value))
            if type(value) is dict:
                entries = [(emit(key), emit(child)) for key, child in value.items()]
                children = [part for entry in entries for part in entry]
                listed = ", ".join(f"{key}: {child}" for key, child in entries)
                source = f"{{{listed}}}"
            else:
                children = [emit(child) for child in value]
                if type(value) in (set, frozenset):
                    listed = ", ".join(sorted(children))
                else:
                    listed = ", ".join(children)
                if type(value) is tuple:
                    source = f"({listed},)" if len(children) == 1 else f"({listed})"
                elif type(value) is list:
                    source = f"[{listed}]"
                elif type(value) is set:
                    source = f"{{{listed}}}" if children else f"{builtin(set)}()"
                else:
                    items = f"{{{listed}}}" if children else ""
                    source = f"{builtin(frozenset)}({items})"
            enclosing.remove(id(value))
            return charge(source, children)

        return emit(value)

    def _arrow_source(
        self, name: str, value: Union[pa.DataType, pa.Field, pa.Schema]
    ) -> str:
        if isinstance(value, pa.Schema):
            schema, suffix = value, ""
        elif isinstance(value, pa.Field):
            schema, suffix = pa.schema([value]), ".field(0)"
        else:
            schema, suffix = pa.schema([pa.field("", value)]), ".field(0).type"
        for data_type in schema.types:
            extension = _python_extension_type(data_type)
            if extension is not None:
                raise TypeError(
                    f"Function global {name!r} uses the Arrow extension type "
                    f"{extension.extension_name!r}, which is defined in Python and "
                    "cannot be captured. " + _CAPTURE_REMEDY
                )
        alias = self._support_module("pyarrow")
        # Schema IPC keeps nullability, metadata, and nested fields exactly.
        data = schema.serialize().to_pybytes()
        return f"{alias}.ipc.read_schema({alias}.py_buffer({data!r})){suffix}"

    def _support_module(self, module: str) -> str:
        """The artifact's private alias for a module that rebuilds captured
        values, or that the artifact only has to load."""
        alias = f"_lancedb_{module.replace('.', '_')}"
        if alias not in self._support_imports:
            self._require_importable(module)
            self._claim(alias, ("support", module))
            self._support_imports[alias] = f"import {module} as {alias}"
        return alias

    def _builtin(self, value: type) -> str:
        """A builtin called by captured source, which the artifact must not
        rebind."""
        self._claim(value.__name__, ("builtin", value.__name__))
        return value.__name__

    def _require_importable(self, module_name: str) -> None:
        """Warn about an import the Function's environment may not be able to
        satisfy.

        An unresolved module warns only when the Function declares no package
        dependencies. A local source module warns unless ``code=`` ships it or
        a declared requirement matches its top-level name.

        A warning rather than an error: a distribution name need not match
        the module it installs, so a declared package can still provide the
        module, and callers may rewrite the packaged source before
        registering it."""
        top = module_name.partition(".")[0]
        if (
            top in self._code_modules
            or top in sys.stdlib_module_names
            or top in sys.builtin_module_names
            or _normalized_distribution(top) in self._requirements
            or top in self._warned_imports
        ):
            return
        locations = _module_locations_for_name(top)
        if not locations:
            if not self._requirements:
                self._warned_imports.add(top)
                warnings.warn(
                    f"@function source imports {top!r}, which is unavailable in the "
                    "client environment and has no declared pip/conda dependencies. "
                    "Remote availability cannot be verified; declare the required "
                    "package or confirm that the base image provides it.",
                    UserWarning,
                )
            return
        roots = _installed_roots()
        if any(location.startswith(roots) for location in locations):
            return
        self._warned_imports.add(top)
        warnings.warn(
            f"@function source imports {module_name!r} from {locations[0]}, a local "
            "module the Function's environment may not be able to import; ship "
            f"it with code=[{top}] or declare the package that provides it in "
            "pip/conda",
            UserWarning,
        )

    def _warn_unshipped_direct_imports(
        self, definition: Union[ast.FunctionDef, ast.ClassDef]
    ) -> None:
        """Warn for body imports that resolve to local, undeclared source.

        Imports from site-packages are deliberately not guessed about: the
        declared distribution name need not match the imported module, and the
        client cannot inspect the remote base image.
        """
        for node in ast.walk(definition):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self._require_importable(alias.name)
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                self._require_importable(node.module)


def _code_files(
    modules: Sequence[Any],
    *,
    strict: bool = False,
    worker_api: bool = False,
) -> tuple[dict[str, str], dict[str, str], frozenset[str]]:
    """Source and byte-preserving package resources on the Function import path."""
    files: dict[str, str] = {}
    resources: dict[str, str] = {}
    names: set[str] = set()
    for module in modules:
        if not isinstance(module, types.ModuleType):
            raise TypeError(
                f"code= takes imported modules or packages, got {type(module).__name__}"
            )
        name = module.__name__
        if "." in name:
            raise ValueError(
                f"code= takes top-level modules or packages; pass "
                f"{name.partition('.')[0]!r} instead of {name!r}"
            )
        if (
            name in _RESERVED_SOURCE_MODULES
            or (worker_api and name == "lancedb")
            or (strict and (name == "lance_progress" or keyword.iskeyword(name)))
            or name == "__main__"
            or name in sys.stdlib_module_names
            or not _SOURCE_PATH_COMPONENT.fullmatch(name)
        ):
            raise ValueError(f"code= cannot ship module {name!r}")
        if name in names:
            raise ValueError(f"code= lists module {name!r} more than once")
        names.add(name)
        paths = list(getattr(module, "__path__", ()))
        if paths:
            if len(paths) != 1 or not getattr(module, "__file__", None):
                raise ValueError(
                    f"code= cannot ship namespace package {name!r}; give it an "
                    "__init__.py"
                )
            root = Path(paths[0])
            if strict and root.is_symlink():
                raise ValueError(f"code= cannot ship symlink {root}")
            sources = []
            skipped = set()

            def fail_walk(error):
                raise error

            for directory, subdirectories, filenames in os.walk(
                root, onerror=fail_walk if strict else None
            ):
                kept = []
                for child in sorted(subdirectories):
                    path = Path(directory) / child
                    if strict and path.is_symlink():
                        raise ValueError(f"code= cannot ship symlink {path}")
                    if child == "__pycache__" or child.startswith("."):
                        continue
                    if not path.is_symlink() and re.fullmatch(
                        r"[A-Za-z0-9_][A-Za-z0-9_.-]*", child
                    ):
                        kept.append(child)
                    else:
                        relative = path.relative_to(root)
                        skipped.add(f"{name}/{relative.as_posix()}/")
                subdirectories[:] = kept
                for filename in sorted(filenames):
                    path = Path(directory) / filename
                    stem, suffix = os.path.splitext(filename)
                    if strict and path.is_symlink():
                        raise ValueError(f"code= cannot ship symlink {path}")
                    if suffix in {".pyc", ".pyo"} or (
                        filename.startswith(".")
                        and not (strict and filename.endswith(".py"))
                    ):
                        continue
                    relative = path.relative_to(root)
                    key = f"{name}/{relative.as_posix()}"
                    if (
                        path.is_symlink()
                        or not path.is_file()
                        or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", filename)
                    ):
                        skipped.add(key)
                    elif suffix == ".py":
                        if all(
                            _SOURCE_PATH_COMPONENT.fullmatch(part)
                            and not (strict and keyword.iskeyword(part))
                            for part in relative.with_suffix("").parts
                        ):
                            sources.append(path)
                        else:
                            skipped.add(key)
                    else:
                        resources[key] = base64.b64encode(path.read_bytes()).decode(
                            "ascii"
                        )
            if skipped:
                message = (
                    "code= cannot ship these package paths: "
                    f"{', '.join(sorted(skipped))}. "
                    "Use regular files with safe relative names and importable "
                    "Python module names."
                )
                if strict:
                    raise ValueError(message)
                warnings.warn(message, UserWarning)
            for path in sources:
                relative = path.relative_to(root).as_posix()
                files[f"{name}/{relative}"] = _source_text(path)
        else:
            file = getattr(module, "__file__", None)
            if not file or not file.endswith(".py"):
                raise ValueError(f"code= ships Python source; module {name!r} has none")
            if strict and Path(file).is_symlink():
                raise ValueError(f"code= cannot ship symlink {file}")
            files[f"{name}.py"] = _source_text(Path(file))
    return files, resources, frozenset(names)


def _source_text(path) -> str:
    try:
        return path.read_bytes().decode("utf-8")
    except UnicodeDecodeError as error:
        raise ValueError(f"code= ships UTF-8 source; {path} is not UTF-8") from error


def _initialization_type(data_type: pa.DataType) -> bool:
    """Types with one unambiguous JSON and SQL literal spelling."""
    if data_type in (
        pa.bool_(),
        pa.int8(),
        pa.int16(),
        pa.int32(),
        pa.int64(),
        pa.uint8(),
        pa.uint16(),
        pa.uint32(),
        pa.uint64(),
        pa.float32(),
        pa.float64(),
        pa.string(),
        pa.large_string(),
    ):
        return True
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        return _initialization_type(data_type.value_type)
    if pa.types.is_struct(data_type):
        return all(_initialization_type(field.type) for field in data_type)
    return False


def _initialization_signature(
    cls: type, *, module_entry: bool = False
) -> tuple[FunctionParameter, ...]:
    """The initialization fields a class Function's ``__init__`` declares."""
    if cls.__init__ is object.__init__:
        return ()
    parameters = tuple(inspect.signature(cls.__init__).parameters.values())[1:]
    for parameter in parameters:
        if parameter.kind not in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            raise TypeError(
                "Function initialization parameters must be named and "
                f"non-variadic: {parameter.name!r}"
            )
    try:
        annotations = get_type_hints(cls.__init__, include_extras=True)
    except Exception as error:
        raise TypeError(
            f"failed to resolve Function initialization annotations: {error}"
        ) from error
    if module_entry:
        _check_module_annotations(annotations)
    missing = [
        parameter.name for parameter in parameters if parameter.name not in annotations
    ]
    if missing:
        raise TypeError(f"missing Function initialization annotations: {missing!r}")
    fields = []
    for parameter in parameters:
        data_type, nullable = _annotation_type(annotations[parameter.name])
        if not _initialization_type(data_type):
            raise TypeError(
                f"Function initialization parameter {parameter.name!r} has type "
                f"{data_type}; initialization takes booleans, integers, floats, "
                "strings, and lists or structs of them"
            )
        # A parameter with a default may be omitted from a binding; a null
        # value then takes the default.
        if parameter.default is not inspect.Parameter.empty:
            nullable = True
        fields.append(
            FunctionParameter(
                name=parameter.name,
                arrow_type=_canonical_arrow_field(
                    pa.field(parameter.name, data_type, nullable=nullable)
                ),
                nullable=nullable,
            )
        )
    return tuple(fields)


def _class_member(cls: type, name: str) -> Any:
    for klass in cls.__mro__:
        if klass is not object and name in vars(klass):
            return vars(klass)[name]
    return None


def _synchronous_function(target: Any, module_entry: bool) -> bool:
    if inspect.isfunction(target):
        return not inspect.iscoroutinefunction(target)
    # functools.cache and similar decorators expose a callable descriptor.
    return (
        module_entry
        and callable(target)
        and hasattr(target, "__wrapped__")
        and not isinstance(target, FunctionDefinition)
        and not inspect.iscoroutinefunction(type(target).__call__)
        and not inspect.isasyncgenfunction(type(target).__call__)
    )


def _class_call(cls: type, *, module_entry: bool = False) -> Callable[..., Any]:
    call = _class_member(cls, "__call__")
    _validate_callable(call, module_entry=module_entry)
    if not _synchronous_function(call, module_entry):
        raise TypeError("a class Function must define a synchronous __call__ method")
    close = _class_member(cls, "close")
    if close is not None and (
        not inspect.isfunction(close) or len(inspect.signature(close).parameters) != 1
    ):
        raise TypeError("a class Function's close must be a method taking no arguments")
    return call


def _partition_initialization(
    fields: tuple[FunctionParameter, ...], init: Mapping[str, Any]
) -> tuple[tuple[FunctionParameter, ...], tuple[FixedInitialization, ...]]:
    from ._function_dry_run_schema import _initialization_batch

    fixed = tuple(field for field in fields if field.name in init)
    values = {name: _initialization_value(name, value) for name, value in init.items()}
    # Use the same Arrow conversion as a worker, including nested values and
    # the declared floating-point precision, before freezing the definition.
    row = _initialization_batch(fixed, values).to_pylist()[0]
    return (
        tuple(field for field in fields if field.name not in init),
        tuple(
            FixedInitialization(field=field, value=row[field.name]) for field in fixed
        ),
    )


def _fix_initialization(
    signature: FunctionSignature, init: Mapping[str, Any]
) -> FunctionSignature:
    remaining, fixed = _partition_initialization(signature.initialization, init)
    return signature._copy(
        update={
            "initialization": remaining,
            "fixed_initialization": fixed,
        }
    )


class _FunctionOptions(TypedDict, total=False):
    name: Optional[str]
    init: Optional[Mapping[str, Any]]
    input_schema: Optional[pa.Schema]
    output_schema: Optional[pa.DataType | pa.Field | pa.Schema]
    pip: tuple[str, ...] | list[str]
    env: Optional[Mapping[str, str]]
    python_version: Optional[str]
    batch_size: Optional[int]
    max_concurrency: Optional[int]
    row_timeout_seconds: Optional[float]
    inline_init_timeout_seconds: Optional[int]
    retry_policy: Optional[FunctionRetryPolicy]
    error_classification: Optional[FunctionErrorClassification]
    result_stability: _FunctionResultStability
    gpu: Optional[bool]
    gpu_class: Optional[str]
    gpu_count: Optional[int]
    total_cpu_millis: Optional[int]
    total_memory_bytes: Optional[int]
    total_gpu_count: Optional[int]
    conda: tuple[str, ...] | list[str]
    conda_channels: tuple[str, ...] | list[str]
    apt: tuple[str, ...] | list[str]
    image: Optional[str]
    code: Sequence[types.ModuleType]
    models: Sequence[HuggingFaceModel]


class _ModuleEntry(NamedTuple):
    module: str
    attribute: str
    target: Callable[..., Any]
    worker_api: bool


def _module_entry(
    target: Callable[..., Any] | types.ModuleType,
    attr: str | None,
    *,
    worker_api: bool,
) -> _ModuleEntry:
    if isinstance(target, types.ModuleType):
        module = target.__name__
        if not isinstance(attr, str):
            raise TypeError('Pass the exported name as from_module(module, "attr")')
        try:
            obj = getattr(target, attr)
        except AttributeError as exc:
            raise ValueError(
                f"Module {module!r} has no export {attr!r}. "
                'Use from_module(module, "attr") with an exported name.'
            ) from exc
    else:
        if attr is not None:
            raise TypeError("An attribute name requires a module as the first argument")
        module = getattr(target, "__module__", None)
        attr = getattr(target, "__name__", None)
        error = (
            'Cannot import the same object by name. Use from_module(module, "attr") '
            "with its exported name."
        )
        if not isinstance(module, str) or not module or not isinstance(attr, str):
            raise ValueError(error)
        try:
            obj = getattr(importlib.import_module(module), attr)
        except (ImportError, AttributeError, ValueError, TypeError) as exc:
            raise ValueError(error) from exc
        if obj is not target:
            raise ValueError(error)
    root = module.partition(".")[0]
    if (
        root in _RESERVED_SOURCE_MODULES
        or root in {"__main__", "lance_progress"}
        or (worker_api and root == "lancedb")
        or any(
            not part.isidentifier() or keyword.iskeyword(part)
            for part in (*module.split("."), attr)
        )
    ):
        raise ValueError(
            f"Invalid Function import {module!r}, {attr!r}. "
            'Use from_module(module, "attr") with an importable name.'
        )
    return _ModuleEntry(module, attr, obj, worker_api)


class FunctionDefinition:
    """A Python callable prepared for Enterprise Function registration.

    Create instances with :func:`function` or :meth:`from_module`.
    Calling an instance runs Python directly. A function is called as written.
    A class is constructed using its initialization fields and the returned
    instance is called with each input. Reuse the instance and call its
    ``close`` method when it defines one. This public call does not create a
    remote application or build the declared remote runtime, and it does not
    need the private implementation attribute.

    Arguments to this call are Python and Arrow values. An
    [Expr][lancedb.expr.Expr] argument, such as ``col("value")``, is a column
    binding that only a registered
    [FunctionVersion][lancedb.functions.FunctionVersion] can carry, so this
    call rejects it with ``TypeError`` instead of running the callable.

    Remote execution adapts the callable to the internal Arrow batch ABI
    described by the registration artifact. By default it invokes the callable
    once per row. A callable whose parameters are all annotated as
    ``pyarrow.Array`` receives whole Arrow arrays and returns a
    ``pyarrow.Array`` instead. This authoring choice is independent of the
    internal artifact adapter in the registration request. GPU Functions should
    use the Arrow form when the model supports batches: a scalar GPU callable is
    invoked once per row and leaves the model's own batching unavailable.
    """

    @classmethod
    def from_module(
        cls,
        target: Callable[..., Any] | types.ModuleType,
        attr: str | None = None,
        *,
        worker_api: bool = False,
        **options: Unpack[_FunctionOptions],
    ) -> FunctionDefinition:
        """Prepare an importable Python function or class for registration as written.

        Call this factory from registration code. Pass the object
        itself when its module exports it under its own name. For an alias or
        decorator that changes the name, pass the module and export name.
        The worker imports that object directly, so module-level code runs
        on import and tracebacks point into the authored source.

        Options match [function][lancedb.functions.function]. Ship local packages
        explicitly with ``code=`` or supply them through the worker environment.
        Include every import the module needs. Packaging skips hidden directories
        and caches. Symlinks and unimportable Python paths in submitted files
        are errors. For decorated batch inputs, use ``pyarrow.Array`` or
        ``pyarrow.RecordBatch`` directly if the worker cannot resolve a
        deferred alias in the decorator's module. Set ``worker_api=True`` when
        the module imports [lancedb.worker][lancedb.worker] or contains
        ``@lancedb.function(source="module")`` declarations. This requires an
        Enterprise server that supports the module worker API. Submit a
        decorated definition directly if it is the entry point.

        Examples
        --------
        ```python
        import acme
        from acme import scoring
        from lancedb import FunctionDefinition

        score = FunctionDefinition.from_module(scoring.score, code=[acme])
        db.create_function(score)
        # Alternatively, load the module from a wheel in the worker environment.
        score = FunctionDefinition.from_module(scoring, "score", pip=["acme==1.2.0"])
        ```
        """
        if not isinstance(worker_api, bool):
            raise TypeError("worker_api must be a bool")
        if "result_stability" in options:
            _validate_result_stability(options["result_stability"])
        entry = _module_entry(target, attr, worker_api=worker_api)
        if worker_api and isinstance(entry.target, FunctionDefinition):
            raise TypeError("Submit the decorated FunctionDefinition directly")
        return cls(entry, **options)

    @classmethod
    def _declare_module(cls, function: Callable[..., Any], **options):
        init = options.get("init")
        if init is not None:
            if not isinstance(init, Mapping) or not all(
                isinstance(k, str) for k in init
            ):
                raise TypeError("init must be a mapping with string keys")
            if init and not inspect.isclass(function):
                raise TypeError(
                    "only a class Function accepts fixed initialization values"
                )
            options["init"] = {
                name: _initialization_value(name, value) for name, value in init.items()
            }
        self = cls.__new__(cls)
        self._function = function
        self._module_options = options
        self._request = None
        self._request_lock = Lock()
        # Wrapper state (including _request and _function) belongs to the target.
        functools.update_wrapper(self, function, updated=())
        return self

    def __init__(
        self,
        function: Any,
        *,
        name: Optional[str] = None,
        input_schema: Optional[pa.Schema] = None,
        output_schema: Optional[pa.DataType | pa.Field | pa.Schema] = None,
        init: Optional[Mapping[str, Any]] = None,
        pip: Sequence[str] = (),
        env: Optional[Mapping[str, str]] = None,
        python_version: Optional[str] = None,
        batch_size: Optional[int] = None,
        max_concurrency: Optional[int] = None,
        row_timeout_seconds: Optional[float] = None,
        inline_init_timeout_seconds: Optional[int] = None,
        retry_policy: Optional[FunctionRetryPolicy] = None,
        error_classification: Optional[FunctionErrorClassification] = None,
        result_stability: Optional[_FunctionResultStability] = None,
        gpu: Optional[bool] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        conda: Sequence[str] = (),
        conda_channels: Sequence[str] = (),
        apt: Sequence[str] = (),
        image: Optional[str] = None,
        code: Sequence[types.ModuleType] = (),
        models: Sequence[HuggingFaceModel] = (),
    ):
        entry = None
        if isinstance(function, _ModuleEntry):
            entry = function
            function = entry.target
        worker_api = entry is not None and entry.worker_api
        is_class = inspect.isclass(function)
        if init is not None and (
            not isinstance(init, Mapping) or not all(isinstance(k, str) for k in init)
        ):
            raise TypeError("init must be a mapping with string keys")
        if init and not is_class:
            raise TypeError("only a class Function accepts fixed initialization values")
        if not is_class and not _synchronous_function(function, entry is not None):
            _validate_callable(function, module_entry=entry is not None)
            api = "from_module" if entry is not None else "@function"
            raise TypeError(f"{api} requires a synchronous Python function or a class")
        if pip and conda:
            raise ValueError("a Function environment is pip or conda, not both")
        if conda_channels and not conda:
            raise ValueError("conda_channels requires conda packages")
        _validate_package_requirements("conda" if conda else "pip", conda or pip)
        gpu_marker, gpu_class, gpus_per_worker = _normalize_gpu_request(
            gpu, gpu_class, gpu_count
        )
        packages = tuple(sorted(set(conda if conda else pip)))
        system_packages = tuple(sorted(set(apt)))
        if any(
            not package or package != package.strip()
            for package in packages + system_packages
        ):
            raise ValueError("package requirements must be non-empty and trimmed")
        if image is not None and not _IMAGE_REFERENCE.fullmatch(image):
            raise ValueError(
                f"Function image {image!r} must be host/repository@sha256:<digest>"
            )
        if any(not isinstance(model, HuggingFaceModel) for model in models):
            raise TypeError("models must contain HuggingFaceModel values")
        repos = Counter(model.repo for model in models)
        duplicates = sorted(repo for repo, count in repos.items() if count > 1)
        if duplicates:
            raise ValueError(
                "a Function declares each Hugging Face repository once; "
                f"duplicated: {duplicates!r}"
            )
        if conda:
            environment_spec = PythonEnvironmentSpec(
                kind="conda",
                packages=packages,
                channels=tuple(conda_channels),
                image=image,
                system_packages=system_packages,
            )
        else:
            environment_spec = PythonEnvironmentSpec(
                kind="pip",
                packages=packages,
                image=image,
                system_packages=system_packages,
            )
        environment = {} if env is None else dict(env)
        if any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in environment.items()
        ):
            raise TypeError("Function env keys and values must be strings")
        reserved = sorted(
            set(environment).intersection(
                {"HF_HOME", "HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE"}
            )
        )
        if models and reserved:
            raise ValueError(
                "model Functions reserve environment variables "
                f"{reserved!r}; the worker sets them for the private snapshot"
            )
        if not is_class:
            _validate_callable(function, module_entry=entry is not None)
        function_name = name or (entry.attribute if entry else function.__name__)
        if not _FUNCTION_NAME.fullmatch(function_name):
            raise ValueError(f"invalid Function name: {function_name!r}")
        if (
            is_class
            and entry is None
            and ("<" in function.__qualname__ or "." in function.__qualname__)
        ):
            raise ValueError(
                "@function classes must be defined at module level; nested classes "
                "would capture their enclosing scope"
            )
        call = (
            _class_call(function, module_entry=entry is not None)
            if is_class
            else function
        )
        signature = _infer_signature(
            call,
            input_schema,
            output_schema,
            method=is_class,
            module_entry=entry is not None,
            worker_api=worker_api,
        )
        if worker_api and signature.output.kind == "table":
            # A table-returning Function takes a plain binary value as it is.
            # Only a Blob v2 input says how it is read.
            plain = [
                field.blob_access is not None
                and field.arrow_type != _FUNCTION_BLOB_V2_TYPE
                for field in signature.inputs
            ]
            if any(plain):
                signature = signature._copy(
                    update={
                        "inputs": tuple(
                            field._copy(update={"blob_access": None})
                            if is_plain
                            else field
                            for field, is_plain in zip(signature.inputs, plain)
                        )
                    }
                )
        if is_class:
            initialization = _initialization_signature(
                function, module_entry=entry is not None and not worker_api
            )
            shared = sorted(
                {field.name for field in initialization}
                & {parameter.name for parameter in signature.inputs}
            )
            if shared:
                raise ValueError(
                    "Function initialization parameters and inputs share names "
                    f"{shared!r}; a binding passes both as keyword arguments"
                )
            signature = signature._copy(update={"initialization": initialization})
            if init:
                signature = _fix_initialization(signature, init)
        if gpu_marker is not None:
            if not _is_vectorized_callable(call, method=is_class):
                warnings.warn(
                    f"GPU Function {function_name!r} uses a scalar callable, so each "
                    "row invokes it separately and its model batch is not inferred. "
                    "For GPU throughput, annotate every input as pyarrow.Array or "
                    "take one pyarrow.RecordBatch, provide input_schema and "
                    "output_schema, and batch inside that callable.",
                    UserWarning,
                    stacklevel=3,
                )
        code_files, code_resources, code_modules = _code_files(
            code, strict=entry is not None, worker_api=worker_api
        )
        if entry is not None:
            entrypoint = "entry"
            entry_source = (
                f"from {entry.module} import {entry.attribute} as {entrypoint}\n"
            )
        else:
            entrypoint = function.__name__
            entry_source = _SourcePackager(
                code_modules,
                frozenset(_requirement_name(package) for package in packages),
            ).package(function, signature)
        if entry is not None or code_files:
            kind = (
                _PYTHON_MODULE_BUNDLE_ARTIFACT
                if worker_api
                else _PYTHON_BUNDLE_ARTIFACT
            )
            bundle = {"files": {**code_files, _SOURCE_ENTRY_FILE: entry_source}}
            if code_resources:
                bundle["resources"] = code_resources
            source = json.dumps(
                bundle,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        else:
            kind = _PYTHON_CALLABLE_ARTIFACT
            source = entry_source.encode("utf-8")
        digest = f"sha256:{hashlib.sha256(source).hexdigest()}"
        runtime = PythonRuntimeSpec(
            kind="python_v2" if gpu_marker is not None else "python",
            python_version=python_version
            or f"{sys.version_info.major}.{sys.version_info.minor}",
            environment=environment_spec,
            env=environment,
            gpu=gpu_marker,
            gpu_class=gpu_class,
            gpus_per_worker=gpus_per_worker,
        )
        self._function = function
        self._request = FunctionRegistrationRequest(
            name=function_name,
            artifact=FunctionArtifactRequest(
                kind=kind,
                digest=digest,
                entrypoint=entrypoint,
                content=FunctionArtifactContent(
                    encoding="base64",
                    data=base64.b64encode(source).decode("ascii"),
                ),
                adapter=PythonAdapterSpec(
                    kind="scalar_to_arrow_batch",
                    version=1,
                ),
            ),
            signature=signature,
            runtime=runtime,
            batch_size=batch_size,
            max_concurrency=max_concurrency,
            total_cpu_millis=total_cpu_millis,
            total_memory_bytes=total_memory_bytes,
            total_gpu_count=total_gpu_count,
            row_timeout_seconds=row_timeout_seconds,
            inline_init_timeout_seconds=inline_init_timeout_seconds,
            retry_policy=retry_policy,
            error_classification=error_classification,
            result_stability=result_stability,
            models=tuple(models),
        )
        # Module exports can carry decorator state such as _function or
        # _request. Keep that state on the callable the worker imports.
        updates = () if is_class or entry is not None else functools.WRAPPER_UPDATES
        functools.update_wrapper(self, function, updated=updates)
        self._module_options = None

    @property
    def registration_request(self) -> FunctionRegistrationRequest:
        """The immutable request sent by ``create_function_async``.

        Carries no secret bindings. Binding is a registration-time decision,
        so a Function bound to Secrets is registered through :meth:`bind_secrets`,
        which is what ``create_function`` calls.
        """
        if self._request is not None:
            return self._request
        with self._request_lock:
            if self._request is None:
                name = getattr(self._function, "__name__", None)
                if getattr(self._function, "__qualname__", None) != name:
                    raise ValueError(
                        'source="module" requires a named top-level Function'
                    )
                try:
                    entry = _module_entry(self, None, worker_api=True)
                except ValueError as error:
                    raise ValueError(
                        'source="module" requires the defining module to export '
                        "the same Function by its original name"
                    ) from error
                self._request = FunctionDefinition(
                    entry._replace(target=self._function), **self._module_options
                ).registration_request
            return self._request

    def bind_secrets(
        self, secrets: Optional[Sequence[EnvVarSecret]]
    ) -> FunctionRegistrationRequest:
        """The registration request for this definition bound to ``secrets``.

        Binding does not change the Function's source: each
        [EnvVarSecret][lancedb.secrets.EnvVarSecret] names a Secret and the
        environment variable its value should arrive in, and the Function reads
        that variable the way it already did. Whether the named Secrets exist is
        the server's answer, not this one.
        """
        bindings = () if secrets is None else tuple(secrets)
        wrong_type = [
            binding for binding in bindings if not isinstance(binding, EnvVarSecret)
        ]
        if wrong_type:
            kinds = sorted({type(binding).__name__ for binding in wrong_type})
            raise TypeError(
                f"Function secrets must be EnvVarSecret values, not {kinds!r}; a "
                "credential value is never sent to this API"
            )
        variables = Counter(binding.env_variable for binding in bindings)
        duplicates = sorted(name for name, count in variables.items() if count > 1)
        if duplicates:
            raise ValueError(
                "a Function binds each environment variable once; duplicated: "
                f"{duplicates!r}"
            )
        # `env` is ordinary configuration carried in the definition, so a name in
        # both would have a value visible in the Function's record and a value
        # that is not. Refuse rather than pick.
        request = self.registration_request
        environment = request.runtime.env or {}
        overlap = sorted(environment.keys() & variables.keys())
        if overlap:
            raise ValueError(
                f"Function env and secret bindings must be disjoint: {overlap!r}"
            )
        if not bindings:
            return request
        # Sorted, because the list is carried in the FunctionVersion hash and a
        # caller's argument order is not part of what a Function is.
        resolved = tuple(
            sorted(
                (
                    SecretBinding(
                        kind="env",
                        variable=binding.env_variable,
                        secret_ref=SecretReference(
                            name=binding.secret_name,
                            namespace_path=tuple(binding.secret_namespace_path),
                        ),
                    )
                    for binding in bindings
                ),
                key=lambda binding: (binding.kind, binding.variable or ""),
            )
        )
        return request._copy(update={"secret_bindings": resolved})

    def dry_run(
        self,
        batch: pa.RecordBatch,
        *,
        init: Mapping[str, Any] | None = None,
        error_policy: Literal["fail", "skip"] = "fail",
    ) -> FunctionDryRunResult:
        """Run one batch through the packaged CPU Function before registration.

        The batch must match the declared Arrow input names, types and
        nullability. ``init`` supplies literal class initialization arguments
        for the remaining fields. It cannot override values fixed at definition.
        The subprocess uses the current Python interpreter and its installed
        dependencies. Pass source helpers with ``code=`` so the artifact can
        import them inside the subprocess. The subprocess runs with your local
        permissions. Use it with Function code you trust.

        Use ``error_policy="skip"`` to collect row diagnostics and keep the other
        results. With ``"fail"``, a terminal batch error can identify the failing
        row. Initialization, batch and close failures are available separately
        in the result. Offsets start at zero. With ``[1203, None, None]`` and
        ``failed_rows == (2,)``, the second input returned NULL and the third
        input failed.

        With ``error_policy="skip"`` and the default retry behavior, a
        vectorized Function can rerun on smaller batches when a returned value
        fails validation. Valid rows whose results depend on batch size can
        change during replay. For this returned-value validation case,
        declaring ``retry_policy=FunctionRetryPolicy(max_attempts=1)`` keeps
        the valid values from the first batch call.

        Examples
        --------
        >>> import lancedb
        >>> import pyarrow as pa
        >>> @lancedb.function
        ... def parse_count(text: str | None) -> int | None:
        ...     return None if text is None else int(text) + 3
        >>> batch = pa.record_batch({"text": ["1200", None, "bad"]})
        >>> result = parse_count.dry_run(batch, error_policy="skip")
        >>> result.values.to_pylist()
        [1203, None, None]
        >>> result.failed_rows
        (2,)
        """
        return _dry_run(self.registration_request, batch, init, error_policy)

    def __call__(self, *args, **kwargs):
        from lancedb.expr import Expr

        if any(isinstance(value, Expr) for value in (*args, *kwargs.values())):
            raise TypeError(
                "a FunctionDefinition runs locally on Python and Arrow values; "
                "an Expr input binds only on a registered FunctionVersion. "
                "Register the definition with create_function or "
                "create_function_async, then bind col(...) on the returned "
                "version."
            )
        if self._request is None:
            init = self._module_options.get("init")
            if not init:
                return self._function(*args, **kwargs)
            fields, fixed = _partition_initialization(
                _initialization_signature(self._function), init
            )
        else:
            signature = self._request.signature
            fields, fixed = signature.initialization, signature.fixed_initialization
        if not fixed:
            return self._function(*args, **kwargs)

        # A positional argument now addresses the next unbound parameter.
        # Inspect __init__ directly, as a custom __new__ can mask its signature.
        parameters = inspect.signature(self._function.__init__).parameters
        remaining = inspect.Signature([parameters[field.name] for field in fields])
        bound = remaining.bind(*args, **kwargs)
        values = {
            item.field.name: _known_wire_value(item.value) for item in fixed
        } | bound.arguments
        return self._function(
            **{
                name: value
                for name, value in values.items()
                if value is not None
                or parameters[name].default is inspect.Parameter.empty
            }
        )


def _validate_result_stability(value: Any) -> None:
    if not isinstance(value, str) or value not in get_args(_FunctionResultStability):
        raise ValueError("result_stability must be 'per_call' or 'input_and_context'")


def _worker_decorator(target):
    return target


@overload
def function(
    target: Callable[..., Any],
    *,
    source: Literal["ast", "module"] = "ast",
    **options: Unpack[_FunctionOptions],
) -> FunctionDefinition: ...


@overload
def function(
    target: None = None,
    *,
    source: Literal["ast", "module"] = "ast",
    **options: Unpack[_FunctionOptions],
) -> Callable[[Callable[..., Any]], FunctionDefinition]: ...


def function(
    target: Optional[Callable[..., Any]] = None,
    *,
    source: Literal["ast", "module"] = "ast",
    name: Optional[str] = None,
    input_schema: Optional[pa.Schema] = None,
    output_schema: Optional[pa.DataType | pa.Field | pa.Schema] = None,
    init: Optional[Mapping[str, Any]] = None,
    pip: tuple[str, ...] | list[str] = (),
    env: Optional[Mapping[str, str]] = None,
    python_version: Optional[str] = None,
    batch_size: Optional[int] = None,
    max_concurrency: Optional[int] = None,
    row_timeout_seconds: Optional[float] = None,
    inline_init_timeout_seconds: Optional[int] = None,
    retry_policy: Optional[FunctionRetryPolicy] = None,
    error_classification: Optional[FunctionErrorClassification] = None,
    result_stability: _FunctionResultStability = cast(
        _FunctionResultStability, _UNSET_RESULT_STABILITY
    ),
    gpu: Optional[bool] = None,
    gpu_class: Optional[str] = None,
    gpu_count: Optional[int] = None,
    total_cpu_millis: Optional[int] = None,
    total_memory_bytes: Optional[int] = None,
    total_gpu_count: Optional[int] = None,
    conda: tuple[str, ...] | list[str] = (),
    conda_channels: tuple[str, ...] | list[str] = (),
    apt: tuple[str, ...] | list[str] = (),
    image: Optional[str] = None,
    code: Sequence[types.ModuleType] = (),
    models: Sequence[HuggingFaceModel] = (),
):
    """Prepare a Python function or class for remote Function registration.

    Set ``source="module"`` on a named module-level function or class to
    ship and import its source as written. Submit the decorated definition
    with ``db.create_function``. The worker imports the original callable.
    Use ``code=`` for local modules or declare the package in the runtime
    environment, and import worker types from [lancedb.worker][lancedb.worker].
    This mode requires Enterprise support for module Functions. The
    default, ``source="ast"``, packages the callable and its referenced names.

    Input and output signatures are inferred from supported annotations. A
    parameter annotated ``T`` is non-nullable and binds only a non-nullable
    column; annotate ``Optional[T]`` to bind a nullable one, and it receives
    ``None`` for a null value. PyArrow fields are nullable unless declared
    otherwise, so most columns need ``Optional``. For Arrow types annotations
    cannot express precisely, pass ``input_schema``, ``output_schema``, or
    both; the one omitted is inferred. A scalar output is non-nullable by
    default; annotate the return as ``Optional[T]`` or ``T | None``, or pass a
    nullable ``output_schema`` field, to declare a nullable scalar. The
    deployment must accept nullable scalar outputs; an older server rejects
    the registration. Every named-struct field may be nullable; Enterprise
    preserves the struct's validity when the result is expanded into sibling
    columns.
    ``dict[str, T]`` declares an Arrow map with a non-nullable utf8 key; the
    value is non-nullable for ``T`` and nullable for ``Optional[T]``. A bare
    ``Decimal`` has no precision or scale; use
    ``Annotated[Decimal, pyarrow.decimal128(precision, scale)]``,
    ``Annotated[Decimal, pyarrow.decimal256(precision, scale)]``, or an
    explicit schema. Bare ``datetime`` keeps its existing ``timestamp[us]`` default
    without a timezone; other units and timezones require
    ``Annotated[datetime, pyarrow.timestamp(unit, tz=...)]`` or an explicit
    schema. A bare ``timedelta`` has no unit and is rejected; use
    ``Annotated[timedelta, pyarrow.duration(unit)]`` or an explicit schema.

    **Large values.** A ``bytes`` parameter receives the whole value, which
    is held in memory with its row and counts against the server's per-row
    input limit. To pass large binary values, store them in a Blob V2 column
    and annotate the parameter ``BlobReader``, which streams. To pass a whole
    stored ``VIDEO`` column, annotate the parameter ``Video``: the worker
    passes a reference whose ``open()`` returns a seekable file and whose
    ``as_local_file()`` returns a local copy; see ``lancedb.Video``.
    Annotate the parameter ``MCAP`` to pass a stored ``MCAP`` recording the
    same way; see ``lancedb.MCAP``. Annotate it ``VideoClip`` or ``MCAPClip``
    to accept a whole value or a clip: the worker passes one object holding
    the whole file and the clip's bounds; see ``lancedb.VideoClip``. These
    parameters need a synchronous row
    Function declared from its annotations, not ``input_schema`` or a module
    entry.

    **Functions and classes.** A decorated function is called once per row,
    or once per batch when its parameters are annotated ``pyarrow.Array`` or
    it takes one ``pyarrow.RecordBatch``. These batch annotations require both
    ``input_schema`` and ``output_schema`` explicitly: the annotations do not
    specify Arrow element types or fields. This also applies to a class's
    ``__call__`` method. Each ``input_schema`` field names one parameter, so
    several input columns take one ``pyarrow.Array`` parameter each, while a
    single ``pyarrow.RecordBatch`` parameter binds one input column and
    receives it as a batch. The
    [Function authoring guide](https://lancedb.com/docs/curation/create-function#batch)
    has the worked examples. A decorated class is the same callable with state:
    each remote instance calls ``__init__`` once, calls
    ``__call__`` for every row or batch of every input it processes, and calls
    ``close()``, if defined, once when it retires. Load models, open clients,
    and build rate limiters in ``__init__``; every batch of the instance then
    reuses them. An instance serves many batches of one binding, so state is
    shared across them, but not across instances or workers.

    A generator function or ``__call__`` returns a table: each ``yield`` is
    one output row, zero or more per input row. Annotate it
    ``Table[<struct type>]``, or ``Table`` with ``output_schema`` as a
    ``pyarrow.Schema``. A table-returning Function is called in ``FROM``,
    not bound as a column. Async generators are not supported. Use a named
    callable. For the AST path, keep caches inside the body or in a class
    instance initialized by ``__init__``.
    Callable input parameters cannot have defaults; move configurable values
    to class initialization fields instead.

    **Initialization.** The annotated parameters of a class's ``__init__``
    are the Function's initialization fields. Fix a value for the entire
    version with ``function(Embed, init={"dim": 384})``. Only the remaining
    fields can be supplied when binding a column, constructing an instance
    locally or running ``dry_run``. For example, two columns can choose
    different models while sharing the same embedding width.
    Initialization fields take booleans, integers, floats, strings, and lists
    or structs of them (``Annotated[dict, pa.struct(...)]``). A parameter with
    a default may be omitted from a binding; a null value then takes the
    default. Use Secrets, not initialization, for credentials.

    **What travels with an AST Function.** The artifact is a snapshot of the
    decorated source plus exactly the module-level names it references:

    - modules, and classes and functions importable from an installed
      package, become imports; the package must be declared in ``pip`` or
      ``conda``;
    - values are copied into the source: ``None``, ``bool``, ``int``,
      ``str``, ``bytes``, and finite ``float``; tuples, lists, dicts, sets,
      and frozensets of supported values; PyArrow data types, fields, and
      schemas; and NumPy arrays and scalars of ``bool``, integer,
      ``float16``, ``float32``, and ``float64`` dtypes;
    - functions and classes defined in ``__main__``, such as notebook cells,
      are packaged by source, together with what they reference;
    - modules and packages listed in ``code`` are shipped as Python source and
      imported normally, so helpers shared by several Functions live in one
      place.

    A class from a notebook cell is found through its methods and properties.
    Dataclasses, enums, named tuples, ``TypedDict`` classes, exceptions, and
    classes of constants often define neither. Their definition is then looked
    up in the cells of the session, and used only if the live class confirms
    all of it: base classes, ``@dataclass`` arguments, annotations, and values
    that are literals or module-level names. Otherwise registration fails with
    ``requires inspectable Python source``. Such a class cannot be confirmed
    if it has:

    - computed values, such as ``1 + 2``, ``enum.auto()``, or
      ``field(default_factory=...)``, or containers that name other objects;
    - decorators other than ``@dataclass``, or class keywords such as
      ``total=False``;
    - a custom metaclass, as Pydantic models do, a base that defines
      ``__init_subclass__``, or a ``TypedDict`` as the base of another one;
    - nested classes, private names such as ``__key``, or attributes added
      after its definition;
    - a cell magic such as ``%%capture`` in its cell.

    Define such a class in a module listed in ``code`` instead.

    A module imported by the packaged source -- including a direct ``import``
    inside a function or method body -- draws a warning at registration when
    the client cannot resolve its top-level module and declares no package
    dependencies, or when it resolves to local source outside ``code`` and
    no declared requirement matches the imported module name. The warning
    does not assert that the remote environment lacks the module:
    ``pip``/``conda`` distribution names need not match the modules they
    install, and the client cannot inspect the contents of a base or custom
    image. Warnings follow normal Python warning filters and may be promoted
    to errors. Declare every third-party import in ``pip`` or ``conda`` even
    when it happens to be installed on the registration host.
    Closures, lambdas, nested definitions, other mutable module-level objects,
    and a non-standard ``__builtins__`` are rejected where they can be seen and
    otherwise unsupported.

    **Captured values.** A captured value is copied when the decorator runs
    and rebuilt in every worker process. Later changes on the client do not
    reach the Function, changes a worker makes stay in that process, and
    globals that share an object on the client become separate copies.
    Dictionaries keep their insertion order and set elements are written in a
    canonical order, so the same values always package to the same source.
    Floats, including NumPy elements, must be finite. Arrow values are rebuilt
    from Arrow's IPC schema encoding, which preserves nullability, metadata,
    and nested fields; extension types defined in Python cannot be captured.
    NumPy values keep their dtype and shape and need ``numpy`` in the remote
    environment, so declare it in ``pip`` or ``conda``. Each captured value is
    limited to 1 MiB of source and 32 levels of nesting, and cannot contain
    itself. Load larger data inside the function or class body, for example
    from a table or a package resource shipped with ``code``. Define other
    values, such as instances of your own classes, inside the function or
    class body as well.

    **Namespace restrictions.** The packaged source may use three static
    diagnostic operations: ``sys.stderr``, ``sys.version_info``, and
    ``importlib.metadata.version``. Direct imports, ``from`` imports, and
    aliases are treated the same way, whether the import appears inside the
    function or class body or at module level. Any other import of ``sys``,
    ``builtins``, ``importlib``, ``inspect``, ``gc``, ``ctypes``, or ``types``,
    including submodules such as ``ctypes.util``, ``importlib.resources``, and
    ``importlib.import_module``, is rejected. Referencing a module-level alias
    for an unapproved module or operation is also rejected. References to
    ``globals``, ``locals``, ``vars``, ``eval``, ``exec``, ``compile``, or
    ``__import__`` are rejected as dynamic namespace access. These
    restrictions are conservative: even ordinary uses such as
    ``ctypes.util.find_library`` or ``sys.version`` remain blocked because
    these modules can reach names outside the reconstructed Function
    namespace. Move such code into an importable helper module supplied with
    ``code=``, ``pip=``, or ``conda=``, then import and call the helper from
    the Function. Helpers imported normally keep their own module namespace;
    these checks do not scan their bodies. A helper defined in ``__main__`` is
    packaged by source and is subject to the same checks.

    Changing any packaged source, including a module in ``code``, produces a
    new Function version; the environment built from ``pip`` or ``conda`` is
    reused.

    Parameters
    ----------
    function : function or class, optional
        The synchronous callable, or the class whose instances are called. For
        a function, annotate every parameter as ``pyarrow.Array`` or a single
        parameter as ``pyarrow.RecordBatch`` to opt into vectorized execution.
        A vectorized Function using ``BlobWriter`` returns a row-aligned list
        or tuple of results.
    name : str, optional
        The remote Function name. Defaults to the callable name.
        Must start with an ASCII letter or underscore and contain only ASCII
        letters, digits, and underscores.
    input_schema : pyarrow.Schema, optional
        Explicit input fields in the exact order of the callable parameters.
        Required for batch annotations. When omitted, inputs are inferred from
        the parameter annotations.
    output_schema : pyarrow.DataType, pyarrow.Field, or pyarrow.Schema, optional
        Explicit scalar or named-struct output. A scalar field's ``nullable``
        flag is preserved; a top-level named-struct field and a Blob v2 output
        must be non-nullable. Map and decimal fields use canonical Arrow JSON;
        a map key must be non-nullable utf8 and its value field keeps the
        declared nullability. Temporal fields use canonical Arrow JSON; the
        microsecond/no-timezone case keeps the legacy timestamp/duration shape.
        Required for batch annotations unless the return annotation declares
        a row-aligned sequence of ``BlobWriter`` results. When omitted, the
        output is inferred from the return annotation.
    init : mapping of str to initialization values, optional
        Fix selected class constructor arguments for this version. For
        example, pass ``init={"dim": width}`` alongside
        ``output_schema=pa.list_(pa.float32(), width)``. Fixed values are
        visible in the version metadata. Use a server that supports fixed
        initialization when registering these definitions.
    pip : sequence of str, optional
        Pip requirements for the remote environment. Syntax is validated at
        decoration time, including extras and environment markers. Named direct
        references and bare package or git URLs are supported.
    conda : sequence of str, optional
        Conda packages for the remote environment, instead of ``pip``. MatchSpec
        syntax is validated at decoration time, including channels and builds.
    conda_channels : sequence of str, optional
        Conda channels in priority order; requires ``conda``.
    apt : sequence of str, optional
        Debian packages (``"name"`` or ``"name=version"``) added to the remote
        image before the Python environment, for shared libraries pip and
        conda cannot provide, such as FFmpeg's for ``torchcodec``. Packages
        are unpacked without running their maintainer scripts. Works with
        ``pip`` or ``conda``; requires image execution.
    image : str, optional
        A digest-pinned registry image (``"host/repository@sha256:<digest>"``)
        the remote environment is built on instead of the default base. Pip
        requirements install only what the image lacks.
    env : mapping of str to str, optional
        Environment variables included in the Function definition. Not for
        credentials -- these are ordinary configuration, stored with the
        Function and visible wherever it is. Prefer initialization for
        values that differ between bindings.
    python_version : str, optional
        Remote Python major/minor version. Defaults to the client version.
    batch_size : int, optional
        Maximum number of input rows supplied in one execution batch. Must be
        between 1 and 4294967295. Remote execution may use smaller batches.
        When omitted, the service chooses the batch size adaptively.
    max_concurrency : int, optional
        Maximum user-code calls in flight for one Function within one logical
        execution. Must be between 1 and 4294967295. A refresh can override
        this default for that execution only. Omitting it preserves the
        existing behavior. This is not an account-wide quota.
    inline_init_timeout_seconds : int, optional
        Deadline in seconds for cold initialization of an inline Python
        Function, including class construction. Accepts integers from 1 to
        1200. Enterprise defaults to 1200 seconds when omitted. Queue time,
        per-call execution and refresh initialization have separate deadlines.
    row_timeout_seconds : float, optional
        Positive, finite deadline in seconds for each Python call: one row for
        scalar Functions and one batch for vectorized Functions. This does not
        govern class initialization. When omitted, the service applies its
        default per-call budget, currently 300 seconds on Enterprise builds.
        Set it for a GPU Function whose longest call can exceed that budget.
        Enterprise builds that require an explicit GPU deadline reject a
        refresh when neither the definition nor the refresh request sets one;
        a refresh value overrides the definition.
    error_classification : FunctionErrorClassification, optional
        Version default for retryable and non-retryable errors in LanceDB
        Enterprise. The platform manages retry attempts and backoff.
        Mutually exclusive with `retry_policy`.
    retry_policy : FunctionRetryPolicy, optional
        Retry selected failed calls inside the Function, with bounded attempts
        and backoff. A refresh may override this default. Retrying a partial
        call must be safe; completed calls are not repeated. For batch Functions,
        skip after exhaustion applies to the whole failed call.
    result_stability : {"per_call", "input_and_context"}, optional
        Defaults to ``"per_call"``. Use ``"input_and_context"`` only when
        repeated calls with the same inputs and execution context produce
        the same results. Enterprise refresh recovery can recompute work
        for Functions with this declaration and no side effects.
    gpu : bool, optional
        Enable GPU execution. Defaults to CPU execution.
    gpu_class : str, optional
        Select an operator-configured GPU pool, such as ``"h100"``.
        Requires ``gpu=True``. Omitting it is equivalent to ``"any"`` and accepts
        any eligible configured GPU class. Use ``"default"`` to select the
        deployment's default pool explicitly.
    gpu_count : int, optional
        GPUs allocated together to each Function worker. Requires ``gpu=True``
        and must be a positive integer. When omitted, the registration request
        leaves the count unset and the server defaults to one. Column/MV
        creation and refresh can override it. Refresh ``total_gpu_count`` limits
        the total GPUs across the worker fleet.
    total_cpu_millis : int, optional
        Default total CPU budget for an execution, in millicores (1000 = one
        core). A column/MV declaration or refresh may override this value.
    total_memory_bytes : int, optional
        Default total memory budget for an execution, in bytes.
    total_gpu_count : int, optional
        Default total GPU budget across an execution's workers. This is
        separate from ``gpu_count``, which allocates GPUs to each worker.
        MVs add the defaults of their distinct pinned Function versions.
    code : sequence of module, optional
        Top-level modules or packages shipped with the Function and importable
        by their own names. Package resources, including binary data and
        vendored subpackages, retain their relative paths and exact bytes.
        Source and resource changes both create a new Function version.
        Caches and hidden paths are excluded. Symlinks and unsafe paths are
        skipped with a warning. Compiled dependencies must match the remote
        runtime; use ``pip=`` or ``conda=`` for platform-specific distributions
        and ``models=`` for large model snapshots. Resource bundles require
        server support for the ``python_bundle.resources`` field.
    models : sequence of HuggingFaceModel, optional
        Immutable Hugging Face repository snapshots prepared in the worker
        node cache before user code starts. A Function may declare a
        repository once. Different revisions of one repository use different
        Function versions. Model Functions run offline with a private
        ``HF_HOME``; bind ``HF_TOKEN`` through Secrets when the repository
        requires authentication.

    Returns
    -------
    FunctionDefinition
        A callable definition accepted by
        :meth:`lancedb.db.DBConnection.create_function`,
        :meth:`lancedb.db.AsyncConnection.create_function_async` and
        :meth:`lancedb.db.DBConnection.create_function_async`.

    Examples
    --------
    >>> from lancedb import function
    >>> @function(pip=["numpy==2.2.0"])
    ... def score(value: float) -> float:
    ...     return value * 2
    >>> score(1.5)
    3.0
    >>> import pyarrow as pa
    >>> @function(
    ...     input_schema=pa.schema([pa.field("value", pa.int64(), nullable=False)]),
    ...     output_schema=pa.int64(),
    ... )
    ... def batch_identity(value: pa.Array) -> pa.Array:
    ...     return value
    >>> batch_identity(pa.array([1, 2, 3])).to_pylist()
    [1, 2, 3]
    >>> @function(pip=["cupy-cuda12x"], gpu=True, gpu_class="a10g", gpu_count=2)
    ... def gpu_score(value: int) -> int:
    ...     return value * 2
    >>> gpu_score.registration_request.runtime.gpu
    True
    >>> gpu_score.registration_request.runtime.gpus_per_worker
    2
    >>> @function
    ... class scale:
    ...     def __init__(self, factor: float, offset: float = 0.0):
    ...         self.factor, self.offset = factor, offset
    ...     def __call__(self, value: float) -> float:
    ...         return value * self.factor + self.offset
    ...     def close(self):
    ...         self.factor = 0.0
    >>> scale_fn = scale(factor=2.0)
    >>> scale_fn(1.5)
    3.0
    >>> scale_fn(2.0)
    4.0
    >>> scale_fn.close()
    >>> [field.name for field in scale.registration_request.signature.initialization]
    ['factor', 'offset']
    >>> import lancedb
    >>> @function(
    ...     input_schema=pa.schema([lancedb.blob("image", nullable=False)]),
    ...     output_schema=lancedb.blob("copy", nullable=False),
    ... )
    ... def copy_blobs(image: pa.Array) -> pa.Array:
    ...     return image

    **Local execution.** A function definition is callable with its decorated
    input signature and runs the original function in the current Python
    environment. A class definition is called with its initialization
    arguments and constructs one instance; call that instance for row inputs,
    reuse it as needed, and call ``close`` if it defines that method. This path
    does not create a registered
    [FunctionVersion][lancedb.functions.FunctionVersion], build the declared
    remote environment, resolve Secrets, or run the remote Arrow adapter or
    sandbox. A registered ``FunctionVersion`` call is different: it binds
    ``col(...)`` inputs and returns a remote
    [FunctionApplication][lancedb.functions.FunctionApplication]. Passing an
    [Expr][lancedb.expr.Expr] to a definition raises ``TypeError`` before the
    callable runs, because a column reference binds only on a registered
    version.

    ```python
    scaled = scale(factor=2.0)
    try:
        assert scaled(1.5) == 3.0
        assert scaled(2.0) == 4.0
    finally:
        scaled.close()
    ```

    Blob v2 input is exposed as ``pyarrow.LargeBinaryArray`` in vectorized
    mode (and as ``bytes`` in row mode). Return a ``LargeBinaryArray`` with the
    declared nullability. Use :func:`lancedb.blob` in the explicit schemas;
    plain ``pyarrow.large_binary()`` does not carry Blob v2 semantics.

    For a streaming Blob v2 result, annotate a scalar return with
    [``BlobWriter``][lancedb.functions.BlobWriter], or annotate a vectorized
    return with ``list[BlobWriter]`` or ``tuple[BlobWriter, ...]``. To declare a
    writer in a named or nested output, use ``BlobWriter.field(...)`` in the
    explicit output schema. Writer-capable Functions run during computed
    column refresh. Plain SQL ``SELECT`` continues to support byte-returning
    Functions under its Arrow output limits.

    A Blob v2 field may sit at the top level or inside a struct in inputs and
    outputs. Only outputs may nest it in a list or large list (for example
    ``pa.list_(lancedb.blob("item"))``, returned as a list of ``bytes``);
    fixed-size lists and maps are not supported. List-nested Blob v2 values
    are queryable as Blob descriptors, but the row-id blob fetch APIs and
    ``blob_mode="bytes"`` cannot fetch payloads inside lists.
    """

    if _WORKER_MODULE_SOURCE:
        return _worker_decorator if target is None else target

    if source not in ("ast", "module"):
        raise ValueError("source must be 'ast' or 'module'")

    # Keep omitted declarations out of existing registration requests.
    declared_stability = None
    if result_stability is not _UNSET_RESULT_STABILITY:
        _validate_result_stability(result_stability)
        declared_stability = result_stability

    def decorate(target: Any) -> FunctionDefinition:
        build = (
            FunctionDefinition._declare_module
            if source == "module"
            else FunctionDefinition
        )
        return build(
            target,
            name=name,
            input_schema=input_schema,
            output_schema=output_schema,
            init=init,
            pip=tuple(pip),
            env={} if env is None else dict(env) if source == "module" else env,
            python_version=python_version,
            batch_size=batch_size,
            max_concurrency=max_concurrency,
            row_timeout_seconds=row_timeout_seconds,
            inline_init_timeout_seconds=inline_init_timeout_seconds,
            retry_policy=retry_policy,
            error_classification=error_classification,
            result_stability=declared_stability,
            gpu=gpu,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
            total_cpu_millis=total_cpu_millis,
            total_memory_bytes=total_memory_bytes,
            total_gpu_count=total_gpu_count,
            conda=tuple(conda),
            conda_channels=tuple(conda_channels),
            apt=tuple(apt),
            image=image,
            code=tuple(code),
            models=tuple(models),
        )

    if target is None:
        return decorate
    return decorate(target)


__all__ = [
    "AssignmentMapping",
    "ApplicationInput",
    "BlobWriter",
    "FunctionApplication",
    "FunctionArtifact",
    "FunctionArtifactContent",
    "FunctionArtifactRequest",
    "FunctionBinding",
    "FunctionDryRunEnvironment",
    "FunctionDryRunError",
    "FunctionDryRunResult",
    "FunctionDryRunRowError",
    "FunctionEnvironment",
    "FunctionOutput",
    "FunctionParameter",
    "FunctionRegistrationRequest",
    "FunctionRetryPolicy",
    "FunctionErrorClassification",
    "FunctionErrorRule",
    "FunctionResultField",
    "FixedInitialization",
    "FunctionSignature",
    "FunctionImage",
    "FunctionVersion",
    "FunctionVersionRef",
    "HuggingFaceModel",
    "ExpressionInputBinding",
    "InputBinding",
    "LiteralInputBinding",
    "OutputMapping",
    "PythonEnvironmentSpec",
    "PythonAdapterSpec",
    "PythonEnvironmentBuild",
    "PythonRuntimeSpec",
    "RequestedPythonEnvironment",
    "RequestedPythonRuntime",
    "ResolvedEnvironment",
    "ResolvedEnvironmentProvenance",
    "ResolvedPackage",
    "RefreshColumnResult",
    "Table",
    "FunctionErrors",
    "AsyncFunctionErrors",
    "FunctionErrorGroup",
    "FunctionProvenance",
    "FunctionValueProvenance",
    "FunctionDefinition",
]


def udf(*args: Any, **kwargs: Any) -> Any:
    """Deprecated alias of :func:`function`.

    Accepts the same options, including ``row_timeout_seconds``. See
    :func:`function` for GPU deadline guidance.
    """
    warnings.warn(
        "lancedb.udf is deprecated; use lancedb.function",
        DeprecationWarning,
        stacklevel=2,
    )
    return function(*args, **kwargs)


UDF_DEFINITION_DEPRECATION = (
    "lancedb.UdfDefinition is deprecated; use lancedb.FunctionDefinition"
)


def __getattr__(name: str) -> Any:
    if name == "UdfDefinition":
        warnings.warn(UDF_DEFINITION_DEPRECATION, DeprecationWarning, stacklevel=2)
        return FunctionDefinition
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


if TYPE_CHECKING:
    UdfDefinition = FunctionDefinition

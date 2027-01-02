# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from abc import ABC, abstractmethod
from collections.abc import Mapping
import copy
from functools import cached_property
import inspect
from concurrent.futures import ThreadPoolExecutor, wait
from contextvars import ContextVar
import re
import threading
from typing import Any, Callable, ClassVar, List, NamedTuple, Optional, Tuple, Union

from lancedb.util import add_note
import numpy as np
import pyarrow as pa
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationInfo,
    field_validator,
)
from tqdm import tqdm

from .utils import (
    TEXT,
    _DEFAULT_IMAGE_DOWNLOAD_MAX_BYTES,
    _DEFAULT_IMAGE_DOWNLOAD_TIMEOUT,
    _ImageDownloadError,
    MissingEmbeddingConfigError,
    RetryStopped,
    retry_with_exponential_backoff,
    url_retrieve,
)


def _slice_bounds(inputs, batch_size: Optional[int]) -> Optional[List[Tuple[int, int]]]:
    """
    The `(start, stop)` rows of each slice of `inputs`, or None when `inputs`
    should be passed on whole: no `batch_size`, an input that cannot be sliced
    (a single string, say), or one that already fits in a slice.
    """
    if batch_size is not None and isinstance(batch_size, (bool, np.bool_)):
        raise ValueError("batch_size must be an integer, not bool")
    if batch_size is None or not isinstance(
        inputs, (pa.Array, pa.ChunkedArray, list, tuple, np.ndarray)
    ):
        return None
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than 0")
    if isinstance(inputs, np.ndarray) and inputs.ndim == 0:
        return None
    num_rows = len(inputs)
    if num_rows <= batch_size:
        return None
    return [(i, min(i + batch_size, num_rows)) for i in range(0, num_rows, batch_size)]


def _slice(inputs, start: int, stop: int):
    if isinstance(inputs, (pa.Array, pa.ChunkedArray)):
        return inputs.slice(start, stop - start)
    return inputs[start:stop]


# Names that mark a string inside a nested setting, such as an HTTP header, as a
# credential. The match is case-insensitive and covers `Authorization`,
# `X-API-Key`, `api_key`, `access_token`, `password` and similar.
_NESTED_CREDENTIAL_NAME = re.compile(
    r"authorization|api[-_]?key|token|secret|password|passwd|cookie|credential|^auth$",
    re.IGNORECASE,
)


# Marks a worker thread with the function whose slice it is running.
_slice_worker = threading.local()

# Whether text is being embedded for a query. `generate_embeddings` has no argument
# for it, so this carries it through subclass overrides to providers that embed
# queries and documents differently.
_embedding_query: ContextVar[bool] = ContextVar("_embedding_query", default=False)

_STRIPPED = object()
_EXECUTION_CONFIG_FIELDS = frozenset({"max_retries", "batch_size", "max_concurrency"})


def _strip_hardcoded_credentials(
    key, value, *, _nested: bool = False, _credential=False
):
    """
    Drop hardcoded or defaulted credentials from a nested setting.

    Pure `$var:name` references and non-credential entries are kept. Returns
    `_STRIPPED` if a non-empty container held only stripped credentials, or if
    `value` itself is a stripped credential.
    """
    if not _nested and not isinstance(value, (Mapping, list, tuple)):
        return value
    if not _credential and isinstance(key, str) and _NESTED_CREDENTIAL_NAME.search(key):
        _credential = True
    if isinstance(value, Mapping):
        kept = {}
        for k, v in value.items():
            r = _strip_hardcoded_credentials(
                k, v, _nested=True, _credential=_credential
            )
            if r is not _STRIPPED:
                kept[k] = r
        return kept if kept or not value else _STRIPPED
    if isinstance(value, (list, tuple)):
        kept = []
        for v in value:
            r = _strip_hardcoded_credentials(
                key, v, _nested=True, _credential=_credential
            )
            if r is not _STRIPPED:
                kept.append(r)
        if not kept and value:
            return _STRIPPED
        return kept if isinstance(value, list) else tuple(kept)
    if _credential and isinstance(value, str):
        if not value.startswith("$var:") or ":" in value[5:]:
            return _STRIPPED
    return value


class _NestedResolution(NamedTuple):
    from_metadata: bool
    defer_credentials: bool


class UntrustedEmbeddingConfigError(PermissionError):
    """
    Raised when using an embedding function restored from table metadata whose
    settings this process has not approved.

    See
    [allow_function][lancedb.embeddings.EmbeddingFunctionRegistry.allow_function],
    [allow_remote_code][lancedb.embeddings.EmbeddingFunctionRegistry.allow_remote_code]
    and
    [allow_endpoint][lancedb.embeddings.EmbeddingFunctionRegistry.allow_endpoint].
    """


class EmbeddingFunction(BaseModel, ABC):
    """
    An ABC for embedding functions.

    All concrete embedding functions must implement the following methods:
    1. compute_query_embeddings() which takes a query and returns a list of embeddings
    2. compute_source_embeddings() which returns a list of embeddings for
       the source column
    For text data, the two will be the same. For multi-modal data, the source column
    might be images and the vector column might be text.
    3. ndims() which returns the number of dimensions of the vector column
    """

    # The text of a validation error would otherwise quote the settings, resolved API
    # key included. `ValidationError.errors()` still has the rejected input.
    model_config = ConfigDict(hide_input_in_errors=True)

    # Maximum number of retries for transient errors (rate limits, 5xx responses,
    # connection errors, ...), with exponential backoff capped at 60 seconds between
    # attempts. Permanent errors (HTTP 4xx other than 408/409/429) are never retried.
    # Setting 0 disables retries.
    max_retries: int = Field(default=7, ge=0)
    # Largest number of inputs passed to one `compute_source_embeddings` call when
    # the source column of data being written is embedded. A longer input is split
    # into slices of this size, each slice is retried on its own (so a failure does
    # not redo slices that already finished) and the results are joined in input
    # order. None passes the whole input in one call.
    batch_size: Optional[int] = Field(default=None, gt=0)
    # Number of slices embedded at the same time, each on its own thread. Above 1,
    # `compute_source_embeddings` must be safe to call from several threads.
    max_concurrency: int = Field(default=1, ge=1)
    _ndims: int = PrivateAttr()
    _original_args: dict = PrivateAttr()
    _registry_name: str = PrivateAttr()
    _registry_variable_tokens: dict[str, object] = PrivateAttr(default_factory=dict)
    _registry_generation: int = PrivateAttr(default=0)

    @field_validator("max_retries", "batch_size", "max_concurrency", mode="before")
    @classmethod
    def _reject_bool_execution_config(cls, value: Any, info: ValidationInfo) -> Any:
        if isinstance(value, (bool, np.bool_)):
            raise ValueError(f"{info.field_name} must be an integer, not bool")
        return value

    @classmethod
    def create(cls, **kwargs):
        """
        Create an instance of the embedding function
        """
        from .registry import EmbeddingFunctionRegistry

        resolved_kwargs = cls.__resolveVariables(kwargs)
        instance = cls(**resolved_kwargs)
        # A snapshot: nested dicts and lists must not change if the caller
        # edits them later, since these args are written to table metadata.
        instance._original_args = copy.deepcopy(kwargs)
        if (
            instance.remote_code_model() is not None
            and "trust_remote_code" in cls.model_fields
        ):
            # Record the flag even when left at its default, so a missing flag
            # in table metadata only ever means a table written before this.
            instance._original_args.setdefault(
                "trust_remote_code", instance.trust_remote_code
            )
        # The caller wrote this config, so this process trusts it. Without this,
        # a table created with it could not be reopened in the same process.
        EmbeddingFunctionRegistry.get_instance()._trust(instance)
        return instance

    @classmethod
    def _resolve_variables(cls, args: dict, *, defer_credentials: bool = False) -> dict:
        return cls.__resolveVariables(
            args, from_metadata=True, defer_credentials=defer_credentials
        )

    @classmethod
    def __resolveVariables(
        cls,
        args: dict,
        *,
        from_metadata: bool = False,
        defer_credentials: bool = False,
    ) -> dict:
        """
        Resolve variables in the args.

        Secret variables only resolve in sensitive fields, or under a
        credential-like name inside a dict or list setting such as
        `default_headers`. When the args come from table metadata, a secret
        variable in any other field is treated as unset, so the result is the
        same whether or not the variable exists.

        Unless `from_metadata`, a sensitive key, or a string under a
        credential-like name inside a dict or list setting, must be a `$var:`
        reference with no `:default`, since a default would be saved in the
        table metadata as the credential. Config being restored from table
        metadata is not checked, so tables that already hold such values stay
        readable.

        With `defer_credentials`, sensitive keys and nested credentials are left
        unresolved, so they can be resolved only once the config is approved.
        """
        from .registry import EmbeddingFunctionRegistry

        new_args = copy.deepcopy(args)

        registry = EmbeddingFunctionRegistry.get_instance()
        sensitive_keys = cls.sensitive_keys()
        for k, v in new_args.items():
            if (
                from_metadata
                and k in _EXECUTION_CONFIG_FIELDS
                and isinstance(v, (bool, np.bool_))
            ):
                # Keep legacy table metadata written before bool rejection readable.
                new_args[k] = int(v)
                continue
            sensitive = k in sensitive_keys
            if isinstance(v, (dict, list, tuple)):
                new_args[k] = cls._resolve_nested(
                    registry,
                    k,
                    v,
                    _NestedResolution(
                        from_metadata=from_metadata,
                        defer_credentials=defer_credentials,
                    ),
                    credential=k if sensitive else None,
                )
                continue
            if sensitive and defer_credentials:
                continue
            if isinstance(v, str) and not v.startswith("$var:") and sensitive:
                exc = ValueError(
                    f"Sensitive key '{k}' cannot be set to a hardcoded value"
                )
                add_note(exc, "Help: Use $var: to set sensitive keys to variables")
                raise exc

            if not (isinstance(v, str) and v.startswith("$var:")):
                continue
            if not from_metadata and sensitive and ":" in v[5:]:
                raise cls._credential_default_error(k)
            new_args[k] = cls._resolve_var(
                registry, k, v, sensitive=sensitive, from_metadata=from_metadata
            )
        return new_args

    @classmethod
    def _resolve_nested(
        cls, registry, key, value, options: "_NestedResolution", credential=None
    ):
        """
        Resolve `$var:` references inside a dict, list or tuple setting.

        `credential` is the name of the enclosing setting that marks everything
        under it as a credential, such as `cookies`, so a value is a credential
        when its own name or any parent's name is credential-like.
        """
        if (
            credential is None
            and isinstance(key, str)
            and _NESTED_CREDENTIAL_NAME.search(key)
        ):
            credential = key
        if isinstance(value, dict):
            return {
                k: cls._resolve_nested(registry, k, v, options, credential)
                for k, v in value.items()
            }
        if isinstance(value, (list, tuple)):
            resolved = [
                cls._resolve_nested(registry, key, v, options, credential)
                for v in value
            ]
            return resolved if isinstance(value, list) else tuple(resolved)
        if not isinstance(value, str):
            return value
        if value.startswith("$var:"):
            if not options.from_metadata and credential and ":" in value[5:]:
                raise cls._credential_default_error(credential)
            if credential and options.defer_credentials:
                return value
            return cls._resolve_var(
                registry,
                key,
                value,
                sensitive=credential is not None,
                from_metadata=options.from_metadata,
            )
        if not options.from_metadata and credential:
            exc = ValueError(
                f"Sensitive key '{credential}' cannot be set to a hardcoded value"
            )
            add_note(exc, "Help: Use $var: to set sensitive keys to variables")
            raise exc
        return value

    @staticmethod
    def _credential_default_error(key) -> ValueError:
        exc = ValueError(
            f"Sensitive key '{key}' must use a registry variable without a default"
        )
        add_note(exc, "Help: Use $var:name, not $var:name:default, for credentials")
        return exc

    @staticmethod
    def _resolve_var(registry, key, value: str, *, sensitive, from_metadata):
        name, *default = value[5:].split(":", maxsplit=1)
        visible = name in registry._variables
        if visible and not sensitive and name in registry._secret_variables:
            if not from_metadata:
                exc = ValueError(
                    f"Variable '{name}' is secret, so it can only be used in "
                    f"sensitive fields such as API keys, not '{key}'"
                )
                add_note(
                    exc,
                    "Help: If it isn't a secret, set it with "
                    f"`registry.set_var({name!r}, value, secret=False)`.",
                )
                raise exc
            visible = False
        if visible:
            return registry.get_var(name)
        if default:
            return default[0]
        exc = ValueError("Variable '{}' not found in registry".format(name))
        add_note(
            exc,
            "Help: Variables are reset in new Python sessions. "
            "Use `registry.set_var` to set variables.",
        )
        if from_metadata and not sensitive:
            # Static, so the error doesn't reveal whether a secret variable
            # with this name exists.
            add_note(
                exc,
                "Help: Table metadata can't read secret variables outside "
                "sensitive fields such as API keys. If it isn't a secret, set "
                f"it with `registry.set_var({name!r}, value, secret=False)`.",
            )
        raise exc

    @staticmethod
    def sensitive_keys() -> List[str]:
        """
        Return a list of keys that are sensitive and should not be allowed
        to be set to hardcoded values in the config. For example, API keys.
        """
        return []

    def remote_code_model(self) -> Optional[Tuple[str, Optional[str]]]:
        """
        Return the model whose repository code this function runs when its
        `trust_remote_code` field is enabled, as a `(name, revision)` pair.

        Return None if the function never runs code from a model repository.
        When the function is restored from table metadata, `trust_remote_code`
        is only enabled for models allowed with
        [allow_remote_code][lancedb.embeddings.EmbeddingFunctionRegistry.allow_remote_code].
        """
        return None

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        """
        Return the models this function loads whose files can run code when
        loaded, such as pickled checkpoints, as `(name, revision)` pairs.

        Leave out the function's default model, which its author chose. When
        the function is restored from table metadata, each of these must be
        allowed with
        [allow_remote_code][lancedb.embeddings.EmbeddingFunctionRegistry.allow_remote_code].
        """
        return []

    def _uses_default(self, *fields: str) -> bool:
        return all(
            getattr(self, f) == type(self).model_fields[f].default for f in fields
        )

    @classmethod
    def _legacy_trust_remote_code_default(cls) -> bool:
        """
        The `trust_remote_code` to use for table metadata that omits it. Only
        tables written before the flag was always recorded omit it, so this is
        the default from that time.
        """
        field = cls.model_fields.get("trust_remote_code")
        return bool(field.default) if field is not None else False

    def endpoints(self) -> List[str]:
        """
        Return the non-default URLs this function sends data or credentials to.

        When the function is restored from table metadata, each of these must be
        allowed with
        [allow_endpoint][lancedb.embeddings.EmbeddingFunctionRegistry.allow_endpoint].
        """
        return []

    def fetches_input_urls(self) -> bool:
        """
        Return True if this function downloads URLs found in its input strings.

        When the function is restored from table metadata, this must be allowed
        with
        [allow_input_urls][lancedb.embeddings.EmbeddingFunctionRegistry.allow_input_urls].
        """
        return False

    @abstractmethod
    def compute_query_embeddings(self, *args, **kwargs) -> list[Union[np.array, None]]:
        """
        Compute the embeddings for a given user query

        Returns
        -------
        A list of embeddings for each input. The embedding of each input can be None
        when the embedding is not valid.
        """
        pass

    @abstractmethod
    def compute_source_embeddings(self, *args, **kwargs) -> list[Union[np.array, None]]:
        """Compute the embeddings for the source column in the database

        Returns
        -------
        A list of embeddings for each input. The embedding of each input can be None
        when the embedding is not valid.
        """
        pass

    def compute_query_embeddings_with_retry(
        self, *args, **kwargs
    ) -> list[Union[np.array, None]]:
        """Compute the embeddings for a given user query with retries

        Returns
        -------
        A list of embeddings for each input. The embedding of each input can be None
        when the embedding is not valid.
        """
        return retry_with_exponential_backoff(
            self.compute_query_embeddings, max_retries=self.max_retries
        )(
            *args,
            **kwargs,
        )

    def _embed_write_batch(self, source: pa.Array) -> list:
        return self.compute_source_embeddings_with_retry(source)

    def compute_source_embeddings_with_retry(
        self, *args, **kwargs
    ) -> list[Union[np.array, None]]:
        """Compute the embeddings for the source column in the database with retries.

        When `batch_size` is set, the first argument (the inputs) is split into
        slices of at most that many rows. Each slice is its own
        `compute_source_embeddings` call with its own retries, so a transient error
        never repeats work that already succeeded. Up to `max_concurrency` slices run
        at the same time, and the results are returned in input order.

        Returns
        -------
        A list of embeddings for each input. The embedding of each input can be None
        when the embedding is not valid.
        """
        # Set when one slice fails for good, so the other slices stop retrying.
        failed = threading.Event()
        compute = retry_with_exponential_backoff(
            self.compute_source_embeddings, max_retries=self.max_retries, stop=failed
        )
        input_key = None
        if not args and kwargs:
            # Providers name the first argument differently (texts, images, inputs).
            try:
                parameters = inspect.signature(
                    self.compute_source_embeddings
                ).parameters
            except (TypeError, ValueError):
                return compute(**kwargs)
            first = next(iter(parameters.values()), None)
            if first is not None and first.kind in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            ):
                input_key = first.name
        inputs = args[0] if args else kwargs.get(input_key)
        bounds = _slice_bounds(inputs, self.batch_size)
        if bounds is None:
            embeddings = list(compute(*args, **kwargs))
            if (
                isinstance(inputs, (pa.Array, pa.ChunkedArray, list, tuple, np.ndarray))
                and not (isinstance(inputs, np.ndarray) and inputs.ndim == 0)
                and len(embeddings) != len(inputs)
            ):
                raise ValueError(
                    f"{type(self).__name__} returned {len(embeddings)} embeddings "
                    f"for {len(inputs)} inputs"
                )
            return embeddings

        def embed_slice(start: int, stop: int) -> list:
            batch = _slice(inputs, start, stop)
            if input_key is None:
                embeddings = list(compute(batch, *args[1:], **kwargs))
            else:
                embeddings = list(compute(**{**kwargs, input_key: batch}))
            if len(embeddings) != stop - start:
                raise ValueError(
                    f"{type(self).__name__} returned {len(embeddings)} embeddings "
                    f"for {stop - start} inputs"
                )
            return embeddings

        return self._run_slices(bounds, embed_slice, failed)

    def _overrides(self, provider: type, *methods: str) -> bool:
        """
        Whether a subclass of `provider` replaces any of `methods`.

        Providers that retry each request skip these public methods. They must use
        the base `compute_source_embeddings_with_retry` when one is overridden, so
        ingestion runs the same code as queries and direct calls.
        """
        return any(
            getattr(type(self), method) is not getattr(provider, method)
            for method in methods
        )

    def _run_slices(
        self,
        bounds: List[Tuple[int, int]],
        embed_slice: Callable[[int, int], list],
        failed: Optional[threading.Event] = None,
    ) -> list:
        """Run embedding slices with bounded concurrency and preserve input order."""
        if isinstance(self.max_concurrency, (bool, np.bool_)):
            raise ValueError("max_concurrency must be an integer, not bool")
        results: list = []
        workers = min(self.max_concurrency, len(bounds))
        if getattr(_slice_worker, "function", None) is self:
            # This thread already holds one of the `max_concurrency` slots.
            workers = 1
        if workers <= 1:
            for start, stop in bounds:
                results.extend(embed_slice(start, stop))
            return results
        if failed is None:
            failed = threading.Event()

        def run(start: int, stop: int) -> Optional[list]:
            if failed.is_set():
                # A slice already failed, so the call will raise: send nothing more.
                return None
            _slice_worker.function = self
            try:
                return embed_slice(start, stop)
            except RetryStopped:
                # Another slice failed while this one was retrying. Skip it, so that
                # its transient error does not hide the failure that ended the call.
                return None
            except BaseException:
                failed.set()
                raise

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(run, start, stop) for start, stop in bounds]
            try:
                wait(futures)
            except BaseException:
                failed.set()
                for future in futures:
                    future.cancel()
                raise
        for future in futures:
            if future.exception() is not None:
                future.result()  # raises the first failure in input order
        return [embedding for future in futures for embedding in future.result()]

    def sanitize_input(self, texts: TEXT) -> Union[List[str], np.ndarray]:
        """
        Sanitize the input to the embedding function.
        """
        if isinstance(texts, str):
            texts = [texts]
        elif isinstance(texts, np.ma.MaskedArray):
            # item() alone would expose the value beneath a masked scalar.
            texts = [texts.tolist()] if texts.ndim == 0 else texts.tolist()
        elif isinstance(texts, np.ndarray) and texts.ndim == 0:
            texts = [texts.item()]
        elif isinstance(texts, (pa.Array, pa.ChunkedArray)):
            texts = texts.to_pylist()
        return texts

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        names: list[str] = []
        for base in cls.__mro__:
            for attr, descriptor in base.__dict__.items():
                if isinstance(descriptor, cached_property):
                    names.append(descriptor.attrname or attr)
        return tuple(names)

    def model_copy(self, *, update=None, deep=False):
        if update:
            for field_name in _EXECUTION_CONFIG_FIELDS:
                if field_name in update and isinstance(
                    update[field_name], (bool, np.bool_)
                ):
                    raise ValueError(f"{field_name} must be an integer, not bool")
        trusted_update = (
            update
            and hasattr(self, "_original_args")
            and not isinstance(self, UntrustedEmbeddingFunction)
        )
        runtime_update = update
        if trusted_update:
            # The live copy needs real values, while metadata keeps `$var:` refs.
            fields = type(self).model_fields
            sensitive = set(self.sensitive_keys())
            known = {
                k: v
                for k, v in update.items()
                if k in fields
                and not (
                    k in sensitive and isinstance(v, str) and not v.startswith("$var:")
                )
            }
            runtime_update = {**update, **type(self)._resolve_variables(known)}
        source = self
        # Strip already-populated @cached_property entries (such as HTTP
        # sessions or API clients holding thread locks) before deep-copying or
        # when provider configuration fields change. Execution-only shallow
        # updates (batch_size, max_retries, max_concurrency) keep cached
        # clients intact.
        if deep or (update and not set(update).issubset(_EXECUTION_CONFIG_FIELDS)):
            cached_names = self._cached_property_names()
            if any(name in self.__dict__ for name in cached_names):
                source = self.__copy__()
                for name in cached_names:
                    source.__dict__.pop(name, None)
        copied = super(EmbeddingFunction, source).model_copy(
            update=runtime_update, deep=deep
        )
        if not hasattr(self, "_original_args"):
            return copied
        if trusted_update:
            sensitive = set(self.sensitive_keys())
            changed = {}
            removed = set()
            for k, v in update.items():
                if k not in type(self).model_fields:
                    continue
                if k in sensitive:
                    # Keep pure `$var:name` references so rotating a credential
                    # variable updates table metadata without persisting raw
                    # secrets or `:default` fallbacks.
                    if (
                        isinstance(v, str)
                        and v.startswith("$var:")
                        and v[5:]
                        and ":" not in v[5:]
                    ):
                        changed[k] = v
                    continue
                sanitized = _strip_hardcoded_credentials(k, v)
                if sanitized is _STRIPPED:
                    removed.add(k)
                else:
                    changed[k] = sanitized
            if changed or removed:
                from pydantic import AliasChoices

                args = copy.deepcopy(self._original_args)

                def _resolve_meta_key(field_name: str) -> tuple[str, tuple[str, ...]]:
                    info = type(self).model_fields[field_name]
                    alias = info.validation_alias
                    if isinstance(alias, AliasChoices):
                        str_choices = tuple(
                            c for c in alias.choices if isinstance(c, str)
                        )
                        existing = next((c for c in str_choices if c in args), None)
                        chosen = existing or (
                            str_choices[0] if str_choices else info.alias or field_name
                        )
                        return chosen, (field_name, *str_choices)
                    chosen = (
                        alias if isinstance(alias, str) else info.alias or field_name
                    )
                    return chosen, (field_name, chosen)

                for k in removed:
                    _, keys_to_drop = _resolve_meta_key(k)
                    for drop_key in keys_to_drop:
                        args.pop(drop_key, None)
                for k, v in changed.items():
                    meta_key, all_keys = _resolve_meta_key(k)
                    for old_key in all_keys:
                        if old_key != meta_key:
                            args.pop(old_key, None)
                    args[meta_key] = copy.deepcopy(v)
                copied._original_args = args

                from .registry import EmbeddingFunctionRegistry

                EmbeddingFunctionRegistry.get_instance()._trust(copied)
                return copied
        if not deep:
            copied._original_args = copy.deepcopy(self._original_args)
        return copied

    def __deepcopy__(self, memo=None):
        if memo is None:
            memo = {}
        cached_names = self._cached_property_names()
        if not any(name in self.__dict__ for name in cached_names):
            return super().__deepcopy__(memo)
        source = self.__copy__()
        for name in cached_names:
            source.__dict__.pop(name, None)
        copied = super(EmbeddingFunction, source).__deepcopy__(memo)
        memo.pop(id(source), None)
        memo[id(self)] = copied
        return copied

    def __getstate__(self) -> dict[str, Any]:
        state = super().__getstate__()
        cached_names = set(self._cached_property_names())
        if cached_names and "__dict__" in state:
            state["__dict__"] = {
                k: v for k, v in state["__dict__"].items() if k not in cached_names
            }
        return state

    def safe_model_dump(self):
        if not hasattr(self, "_original_args"):
            raise ValueError(
                "EmbeddingFunction was not created with EmbeddingFunction.create()"
            )
        return self._original_args

    @abstractmethod
    def ndims(self) -> int:
        """
        Return the dimensions of the vector column
        """
        pass

    def SourceField(self, **kwargs):
        """
        Creates a pydantic Field that can automatically annotate
        the source column for this embedding function
        """
        json_schema_extra = dict(kwargs.pop("json_schema_extra", None) or {})
        json_schema_extra["source_column_for"] = self
        return Field(json_schema_extra=json_schema_extra, **kwargs)

    def VectorField(self, **kwargs):
        """
        Creates a pydantic Field that can automatically annotate
        the target vector column for this embedding function.

        The field can be annotated as ``list[float]`` for compatibility with
        static type checkers. LanceDB will infer the fixed vector dimension from
        this embedding function.
        """
        json_schema_extra = dict(kwargs.pop("json_schema_extra", None) or {})
        json_schema_extra["vector_column_for"] = self
        return Field(json_schema_extra=json_schema_extra, **kwargs)

    def __eq__(self, __value: object) -> bool:
        if not hasattr(__value, "__dict__"):
            return False
        return vars(self) == vars(__value)

    def __hash__(self) -> int:
        # __eq__ compares vars() without requiring matching concrete types. Hash only
        # the scalar fields shared by every EmbeddingFunction; subclass settings can
        # use equal mapping-like values with different representations.
        return hash(
            (
                self.max_retries,
                self.batch_size,
                self.max_concurrency,
            )
        )


class _CachedModelEmbeddingFunction(EmbeddingFunction):
    """Keep model configuration, metadata and the loaded backend in sync."""

    _backend_config_fields: ClassVar[frozenset[str]]
    _backend_cache_attrs: ClassVar[tuple[str, ...]]

    @abstractmethod
    def _ensure_backend(self) -> tuple:
        """Load or return the backend for the current configuration."""

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), *cls._backend_cache_attrs)

    @cached_property
    def _load_lock(self):
        return self.__dict__.setdefault("_load_lock", threading.Lock())

    @cached_property
    def _cache_lock(self):
        return self.__dict__.setdefault("_cache_lock", threading.RLock())

    def __setattr__(self, name, value):
        if name not in type(self).model_fields:
            return super().__setattr__(name, value)

        runtime_value = value
        publish_metadata = False
        sanitized = _STRIPPED
        if hasattr(self, "_original_args") and not isinstance(
            self, UntrustedEmbeddingFunction
        ):
            sensitive = name in self.sensitive_keys()
            if not (
                sensitive and isinstance(value, str) and not value.startswith("$var:")
            ):
                runtime_value = (
                    type(self)._resolve_variables({name: value}).get(name, value)
                )
            if not sensitive:
                publish_metadata = True
                sanitized = _strip_hardcoded_credentials(name, value)
                if sanitized is not _STRIPPED:
                    sanitized = copy.deepcopy(sanitized)

        # Publish the field, its serialized value and cache invalidation together.
        with self._cache_lock:
            type(self).__pydantic_validator__.validate_assignment(
                self, name, runtime_value
            )
            if publish_metadata:
                args = self._original_args.copy()
                if sanitized is _STRIPPED:
                    args.pop(name, None)
                else:
                    args[name] = sanitized
                super().__setattr__("_original_args", args)
            if name in self._backend_config_fields:
                self.__dict__["_backend_gen"] = self.__dict__.get("_backend_gen", 0) + 1
                for attr in self._backend_cache_attrs:
                    self.__dict__.pop(attr, None)
                self._ndims = None
            if publish_metadata:
                from .registry import EmbeddingFunctionRegistry

                EmbeddingFunctionRegistry.get_instance()._trust(self)

    def __copy__(self):
        with self._cache_lock:
            snapshot = super().__copy__()
        snapshot.__dict__.pop("_load_lock", None)
        snapshot.__dict__.pop("_cache_lock", None)
        return snapshot

    def __getstate__(self):
        with self._cache_lock:
            return super().__getstate__()

    def __deepcopy__(self, memo=None):
        with self._cache_lock:
            return super().__deepcopy__(memo)

    def model_copy(self, *, update=None, deep=False):
        # Take one snapshot before copying metadata or loading another model.
        source = self.__copy__()
        backend_changed = bool(
            update and not set(update).isdisjoint(self._backend_config_fields)
        )
        copied = super(_CachedModelEmbeddingFunction, source).model_copy(
            update=update, deep=deep
        )
        if not deep and not backend_changed:
            # The base class drops cached properties on non-execution updates
            # such as normalize=True. The loaded weights are still reusable.
            for attr in self._backend_cache_attrs:
                if attr in source.__dict__:
                    copied.__dict__[attr] = source.__dict__[attr]
            return copied
        if backend_changed and any(
            getattr(copied, name) != getattr(source, name)
            for name in self._backend_config_fields
        ):
            copied._ensure_backend()
        elif any(attr not in copied.__dict__ for attr in self._backend_cache_attrs):
            copied._ndims = None
        return copied


class ImageEmbeddingFunction(EmbeddingFunction):
    """Base for embedding functions that download image URLs.

    Used by ``open-clip``, ``siglip``, ``jina``, and ``colpali``. Only HTTP(S)
    downloads are supported. Local paths, image bytes, and PIL images remain
    available when URL downloads are disabled. Applications must still validate
    untrusted image references, including their hosts and redirect destinations.

    HTTPS downloads honor ``REQUESTS_CA_BUNDLE`` and its ``CURL_CA_BUNDLE``
    fallback for custom CA files or directories. Otherwise, Python's default
    certificate trust settings apply. Eligible cookies are carried across
    redirects within one download and are not shared between downloads.

    Parameters
    ----------
    allow_image_downloads : bool, default True
        Allow downloading images by URL. Set False for applications that should
        not fetch image URLs supplied as input.
    image_download_timeout : float, default 10
        Positive, finite inactivity timeout in seconds for each connect or read
        operation.
    image_download_max_bytes : int, default 52428800
        Positive maximum response size in bytes (50 MiB), per image download.

    Examples
    --------
    >>> from lancedb.embeddings import get_registry
    >>> func = get_registry().get("jina").create(allow_image_downloads=False)
    >>> func.allow_image_downloads
    False
    """

    allow_image_downloads: bool = True
    image_download_timeout: float = Field(
        default=_DEFAULT_IMAGE_DOWNLOAD_TIMEOUT, gt=0, allow_inf_nan=False
    )
    image_download_max_bytes: int = Field(
        default=_DEFAULT_IMAGE_DOWNLOAD_MAX_BYTES, gt=0
    )

    @field_validator("image_download_timeout", mode="before")
    @classmethod
    def _reject_bool_image_download_timeout(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("image_download_timeout must be a number, not bool")
        return value

    @field_validator("image_download_max_bytes", mode="before")
    @classmethod
    def _reject_bool_image_download_max_bytes(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("image_download_max_bytes must be an integer, not bool")
        return value

    @staticmethod
    def _normalize_features(vector: np.ndarray) -> np.ndarray:
        # Scale before squaring to avoid overflow and underflow in the norm.
        with np.errstate(divide="ignore", invalid="ignore"):
            scaled = vector / np.max(np.abs(vector), axis=-1, keepdims=True)
            return scaled / np.linalg.norm(scaled, axis=-1, keepdims=True)

    def _embed_images_in_batches(
        self,
        images,
        encode: Callable,
        *,
        batch_size: int,
        max_retries: int,
        description: Optional[str] = None,
    ) -> list:
        images = self.sanitize_input(images)
        if isinstance(images, np.ma.MaskedArray):
            images = [images.tolist()] if images.ndim == 0 else images.tolist()
        elif isinstance(images, np.ndarray) and images.ndim == 0:
            images = [images.item()]
        failed = threading.Event()
        compute = retry_with_exponential_backoff(
            encode, max_retries=max_retries, stop=failed
        )
        embeddings = []
        for start in range(0, len(images), batch_size):
            batch = images[start : start + batch_size]
            with tqdm(total=len(batch), desc=description) as progress:

                def embed_slice(first, _last):
                    image = batch[first]
                    result = None if image is None else compute(image)
                    with progress.get_lock():
                        progress.update(1)
                    return [result]

                bounds = [(i, i + 1) for i in range(len(batch))]
                embeddings.extend(self._run_slices(bounds, embed_slice, failed))
        return embeddings

    def _fetch_image_url(self, url: str) -> bytes:
        if not self.allow_image_downloads:
            raise _ImageDownloadError("Image URL downloads are disabled")
        return url_retrieve(
            url,
            timeout=self.image_download_timeout,
            max_bytes=self.image_download_max_bytes,
        )


class EmbeddingFunctionConfig(BaseModel):
    """
    This model encapsulates the configuration for a embedding function
    in a lancedb table. It holds the embedding function, the source column,
    and the vector column
    """

    vector_column: str
    source_column: str
    function: EmbeddingFunction


class TextEmbeddingFunction(EmbeddingFunction):
    """
    A callable ABC for embedding functions that take text as input
    """

    # Set by providers that reject empty strings, to skip them like null texts.
    _skip_empty_texts: ClassVar[bool] = False

    def compute_query_embeddings(
        self, query: str, *args, **kwargs
    ) -> list[Union[np.array, None]]:
        token = _embedding_query.set(True)
        try:
            return self.compute_source_embeddings(query, *args, **kwargs)
        finally:
            _embedding_query.reset(token)

    def compute_source_embeddings(
        self, texts: TEXT, *args, **kwargs
    ) -> list[Union[np.array, None]]:
        return self._embed_non_null(texts, self.generate_embeddings)

    def _embed_non_null(
        self, texts: TEXT, generate: Callable[[Union[List[str], np.ndarray]], list]
    ) -> list:
        texts = self.sanitize_input(texts)
        # A null text has no embedding. Pass only real texts to the function so none
        # of them has to deal with null, then put None back in its place.
        present = [
            i
            for i, text in enumerate(texts)
            if text is not None
            and not (self._skip_empty_texts and isinstance(text, str) and not text)
        ]
        all_present = len(present) == len(texts)
        if not all_present and not present:
            return [None] * len(texts)
        generated = generate(texts if all_present else [texts[i] for i in present])
        if len(generated) != len(present):
            raise ValueError(
                f"{type(self).__name__} returned {len(generated)} embeddings "
                f"for {len(present)} inputs"
            )
        if all_present:
            return generated
        embeddings = [None] * len(texts)
        for i, embedding in zip(present, generated):
            embeddings[i] = embedding
        return embeddings

    @abstractmethod
    def generate_embeddings(
        self, texts: Union[List[str], np.ndarray], *args, **kwargs
    ) -> list[Union[np.array, None]]:
        """Generate the embeddings for the given texts"""
        pass


class UntrustedEmbeddingFunction(EmbeddingFunction):
    """
    Stands in for an embedding function restored from table metadata whose
    settings this process has not approved.

    The table stays usable for anything that doesn't compute embeddings, while
    computing embeddings raises
    [UntrustedEmbeddingConfigError][lancedb.embeddings.UntrustedEmbeddingConfigError].
    The real function is never constructed, since some load their model in
    `__init__`.
    """

    function_name: str
    reasons: Tuple[str, ...]

    def _error(self) -> UntrustedEmbeddingConfigError:
        details = "\n".join(f"  - {reason}" for reason in self.reasons)
        return UntrustedEmbeddingConfigError(
            f"Embedding function '{self.function_name}' was restored from table "
            "metadata with settings this process has not approved:\n" + details
        )

    def compute_query_embeddings(self, *args, **kwargs):
        raise self._error()

    def compute_source_embeddings(self, *args, **kwargs):
        raise self._error()

    def ndims(self) -> int:
        raise self._error()


class _UnsupportedNodeEmbeddingFunction(UntrustedEmbeddingFunction):
    """
    Stands in for a function that Node.js stored with options that Python can't
    apply. The table stays usable for anything that doesn't need the function.
    """

    def _error(self) -> MissingEmbeddingConfigError:
        return MissingEmbeddingConfigError(
            f"Embedding function {self.function_name!r} was configured in Node.js "
            "with options that the Python SDK does not support: "
            f"{', '.join(self.reasons)}. Pass vectors yourself, or use the Node.js "
            "SDK for automatic embeddings."
        )

    def safe_model_dump(self):
        # Saving it for another table would lose the unsupported options.
        raise self._error()

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Callable lifecycle and Arrow batch semantics shared by Function runtimes."""

from __future__ import annotations

import asyncio
import builtins
import contextvars
import functools
import inspect
import math
import random
import re
import sys
import time
import traceback
import types
import typing
from array import array
from collections.abc import Iterable, Mapping
from contextlib import nullcontext
from email.utils import parsedate_to_datetime

import pyarrow as pa

MODE_AUTO = "auto"
MODE_RECORD_BATCH = "record_batch"
MODE_ARROW_ARRAYS = "arrow_arrays"
MODE_ROWS = "rows"
DEFAULT_ASYNC_CALL_LIMIT = 32
TABLE_INPUT_ROW = "input_row"
DEFAULT_TABLE_CHUNK_ROWS = 1024
DEFAULT_TABLE_CHUNK_BYTES = 8 << 20
_TABLE_END = object()
_BASE_EXCEPTION_GROUP = getattr(builtins, "BaseExceptionGroup", ())
MAX_ASYNC_CALL_LIMIT = 128
CANCELLATION_POLL_SECONDS = 0.05
EXECUTION_MODES = {
    MODE_AUTO,
    MODE_RECORD_BATCH,
    MODE_ARROW_ARRAYS,
    MODE_ROWS,
}


def validate_arrow_schema(schema):
    """Reject extension types, including extension metadata on nested fields."""

    def validate_type(data_type):
        if isinstance(data_type, pa.BaseExtensionType):
            raise ValueError("Function Arrow schemas do not support extension types")
        if pa.types.is_dictionary(data_type):
            validate_type(data_type.value_type)
        for index in range(data_type.num_fields):
            validate_field(data_type.field(index))

    def validate_field(field):
        metadata = field.metadata or {}
        if (
            b"ARROW:extension:name" in metadata
            or b"ARROW:extension:metadata" in metadata
        ):
            raise ValueError("Function Arrow schemas do not support extension types")
        validate_type(field.type)

    for field in schema:
        validate_field(field)


def validate_arrow_batch(batch):
    """Validate Arrow buffers before crossing a Function execution boundary."""
    validate_arrow_schema(batch.schema)
    batch.validate(full=True)


class InitializationError(RuntimeError):
    pass


class ExecutionError(RuntimeError):
    def __init__(self, message, row=None, attempts=1):
        super().__init__(message)
        self.row = row
        self.attempts = attempts


class InvocationCancelled(Exception):
    """Cancellation must bypass both retry and skip handling."""


class InvocationFailure(Exception):
    def __init__(self, error, attempts):
        super().__init__(_format_exception(error))
        self.error = error
        self.attempts = attempts


class _PartialVectorizedOutput(Exception):
    def __init__(self, error, rows):
        self.error = error
        self.markers = tuple(row for row in rows if isinstance(row, BaseException))


class _OomSubBatchError(Exception):
    """Release the failed sub-batch frame before a runtime attempts recovery."""

    def __init__(self, exc):
        super().__init__()
        self.exc = exc


MAX_RETRY_ATTEMPTS = 100
MAX_RETRY_BACKOFF_SECONDS = 3600
MAX_RETRY_EXCEPTION_CHAIN = 8
MAX_CLASSIFICATION_RULES = 64
MAX_CLASSIFICATION_SELECTOR_BYTES = 512


def _retry_after_seconds(error):
    seen = set()
    while (
        isinstance(error, Exception)
        and id(error) not in seen
        and len(seen) < MAX_RETRY_EXCEPTION_CHAIN
    ):
        seen.add(id(error))
        value = _retry_after_value(error)
        if value is not None:
            return value
        error = error.__cause__ or error.__context__
    return None


def _retry_after_value(error):
    """Read the adapter signal or HTTP Retry-After without masking a user error."""
    try:
        value = getattr(error, "retry_after_seconds", None)
        if value is None:
            response = getattr(error, "response", None)
            if isinstance(response, dict):
                metadata = response.get("ResponseMetadata", {})
                headers = (
                    metadata.get("HTTPHeaders", {})
                    if isinstance(metadata, dict)
                    else {}
                )
            else:
                headers = getattr(response, "headers", {})
            value = headers.get("Retry-After") or headers.get("retry-after")
        if value is None:
            return None
        try:
            seconds = float(value)
        except (TypeError, ValueError):
            seconds = max(0, parsedate_to_datetime(value).timestamp() - time.time())
        return seconds if math.isfinite(seconds) and seconds >= 0 else None
    except Exception:
        return None


class RetryPolicy:
    """Explicit retries of one failed callable invocation, including its first call."""

    def __init__(self, config):
        if not isinstance(config, dict):
            raise InitializationError("retry_policy must be an object")
        unknown = config.keys() - {
            "max_attempts",
            "initial_backoff_seconds",
            "max_backoff_seconds",
            "exception_types",
            "message_pattern",
            "error_codes",
            "transient",
            "honor_retry_after",
        }
        if unknown:
            raise InitializationError(f"unknown retry_policy fields: {sorted(unknown)}")
        self.max_attempts = config.get("max_attempts", 3)
        if (
            type(self.max_attempts) is not int
            or not 1 <= self.max_attempts <= MAX_RETRY_ATTEMPTS
        ):
            raise InitializationError(
                "retry_policy.max_attempts must be an integer from 1 to 100"
            )
        self.initial_delay = config.get("initial_backoff_seconds", 0.2)
        self.max_delay = config.get("max_backoff_seconds", 30.0)
        for name, value in [
            ("initial_backoff_seconds", self.initial_delay),
            ("max_backoff_seconds", self.max_delay),
        ]:
            if (
                type(value) not in (int, float)
                or not math.isfinite(value)
                or not 0 <= value <= MAX_RETRY_BACKOFF_SECONDS
            ):
                raise InitializationError(
                    f"retry_policy.{name} must be finite and between 0 and 3600"
                )
        if self.initial_delay > self.max_delay:
            raise InitializationError(
                "retry_policy.initial_backoff_seconds exceeds max_backoff_seconds"
            )
        self.exception_types = config.get("exception_types", [])
        self.error_codes = config.get("error_codes", [])
        for name, values in [
            ("exception_types", self.exception_types),
            ("error_codes", self.error_codes),
        ]:
            if not isinstance(values, list) or any(
                not isinstance(v, str) or not v for v in values
            ):
                raise InitializationError(
                    f"retry_policy.{name} must be an array of non-empty strings"
                )
        self.transient = config.get("transient", False)
        self.honor_retry_after = config.get("honor_retry_after", True)
        if type(self.transient) is not bool or type(self.honor_retry_after) is not bool:
            raise InitializationError(
                "retry_policy.transient and honor_retry_after must be booleans"
            )
        pattern = config.get("message_pattern")
        try:
            self.pattern = re.compile(pattern) if pattern is not None else None
        except (TypeError, re.error) as exc:
            raise InitializationError(
                f"invalid retry_policy.message_pattern: {exc}"
            ) from exc
        if not (
            self.exception_types
            or self.error_codes
            or self.pattern
            or self.transient
            or self.max_attempts == 1
        ):
            raise InitializationError(
                "retry_policy requires at least one error matcher"
            )

    def matches(self, error):
        seen = set()
        while (
            isinstance(error, Exception)
            and id(error) not in seen
            and len(seen) < MAX_RETRY_EXCEPTION_CHAIN
        ):
            seen.add(id(error))
            try:
                if self._matches_one(error):
                    return True
                error = error.__cause__ or error.__context__
            except Exception:
                # User-controlled attributes must not replace the actual error.
                return False
        return False

    def _matches_one(self, error):
        types = {
            name
            for cls in type(error).__mro__
            for name in (cls.__name__, f"{cls.__module__}.{cls.__qualname__}")
        }
        response = getattr(error, "response", None)
        response = response if isinstance(response, dict) else {}
        details = response.get("Error")
        metadata = response.get("ResponseMetadata")
        code = details.get("Code") if isinstance(details, dict) else None
        status = getattr(error, "status_code", None)
        if status is None:
            status = (
                metadata.get("HTTPStatusCode") if isinstance(metadata, dict) else None
            )
        if status is None:
            status = getattr(getattr(error, "response", None), "status_code", None)
        codes = {
            str(value)
            for value in (code, status, getattr(error, "code", None))
            if value is not None
        }
        return bool(
            types.intersection(self.exception_types)
            or codes.intersection(self.error_codes)
            or (
                self.pattern
                and self.pattern.search(_format_exception(error, limit=None))
            )
            or (
                self.transient
                and (
                    isinstance(error, (ConnectionError, TimeoutError))
                    or types.intersection(
                        {
                            "botocore.exceptions.ReadTimeoutError",
                            "botocore.exceptions.ConnectTimeoutError",
                            "botocore.exceptions.EndpointConnectionError",
                        }
                    )
                    or codes.intersection(
                        {"429", "503", "SlowDown", "ServiceUnavailable"}
                    )
                )
            )
        )

    def wait_before_retry(self, failed_attempt, error, cancelled):
        """Apply the policy delay before the next attempt for one failed call."""
        delay = self.retry_delay(failed_attempt, error)
        deadline = time.monotonic() + delay
        while (remaining := deadline - time.monotonic()) > 0:
            if cancelled():
                raise InvocationCancelled("Function invocation cancelled") from None
            time.sleep(min(remaining, 0.05))

    def retry_delay(self, failed_attempt, error):
        """Return the policy delay, rejecting an excessive Retry-After."""
        retry_after = self.bounded_retry_after(failed_attempt, error)
        delay = random.uniform(
            0,
            min(
                self.max_delay,
                self.initial_delay * 2 ** (failed_attempt - 1),
            ),
        )
        if retry_after is not None:
            delay = max(delay, retry_after)
        return delay

    def bounded_retry_after(self, failed_attempt, error):
        """Return Retry-After when the policy can wait for it."""
        if self.honor_retry_after:
            retry_after = _retry_after_seconds(error)
            if retry_after is not None:
                # Honor the requested delay without exceeding the bound.
                if retry_after > self.max_delay:
                    raise InvocationFailure(error, failed_attempt) from error
                return retry_after
        return None


def _classification_chain(error):
    """Follow causes and contexts for user rules. The control scan handles groups."""
    seen = set()
    while (
        isinstance(error, BaseException)
        and id(error) not in seen
        and len(seen) < MAX_RETRY_EXCEPTION_CHAIN
    ):
        seen.add(id(error))
        if isinstance(error, InvocationFailure):
            error = error.error
            continue
        yield error
        cause = BaseException.__cause__.__get__(error)
        if cause is None and not BaseException.__suppress_context__.__get__(error):
            cause = BaseException.__context__.__get__(error)
        error = cause


class ManagedRetryPolicy(RetryPolicy):
    """Platform retry preset with caller-specified eligibility rules."""

    def __init__(self, classification):
        super().__init__({"transient": True})
        if not isinstance(classification, dict) or classification.keys() - {
            "retryable",
            "non_retryable",
        }:
            raise InitializationError("invalid error_classification object")
        self.retryable = self._rules(classification.get("retryable", []))
        self.non_retryable = self._rules(classification.get("non_retryable", []))
        if len(self.retryable) + len(self.non_retryable) > MAX_CLASSIFICATION_RULES:
            raise InitializationError("error_classification supports at most 64 rules")

    @staticmethod
    def _rules(rules):
        if not isinstance(rules, list) or len(rules) > MAX_CLASSIFICATION_RULES:
            raise InitializationError("invalid error_classification rule list")
        compiled = []
        for rule in rules:
            if not isinstance(rule, dict) or rule.keys() - {
                "exception_type",
                "message_contains",
            }:
                raise InitializationError("invalid error_classification rule")
            name, text = rule.get("exception_type"), rule.get("message_contains")
            selectors = tuple(s for s in (name, text) if s is not None)
            if not selectors or any(
                not isinstance(s, str)
                or not 1 <= len(s.encode("utf-8")) <= MAX_CLASSIFICATION_SELECTOR_BYTES
                for s in selectors
            ):
                raise InitializationError("invalid error_classification selector")
            if name is not None:
                module, _, cls = name.rpartition(".")
                if not module or not cls:
                    raise InitializationError(
                        "error_classification requires a qualified class name"
                    )
            compiled.append((name, text))
        return compiled

    def matches(self, error):
        retryable = False
        chain = tuple(_classification_chain(error))
        match_message = any(
            text is not None for _, text in self.non_retryable + self.retryable
        )
        for item in chain:
            try:
                names = {
                    f"{cls.__module__}.{cls.__qualname__}" for cls in type(item).__mro__
                }
            except Exception:
                names = set()
            message = None
            if match_message:
                try:
                    message = str(item)
                except Exception:
                    pass

            def matches_rule(rule):
                name, text = rule
                return (name is None or name in names) and (
                    text is None or (message is not None and text in message)
                )

            if any(map(matches_rule, self.non_retryable)):
                return False
            retryable |= any(map(matches_rule, self.retryable))
        if retryable:
            return True
        for item in chain:
            try:
                if self._matches_one(item):
                    return True
            except Exception:
                continue
        return False


class InfrastructureError(ExecutionError):
    """An owned execution service failed independently of the Function input."""


class InvalidOutputError(RuntimeError):
    row_local = False


def _invalid_row_output(message):
    error = InvalidOutputError(message)
    error.row_local = True
    return error


class NullOutputError(InvalidOutputError):
    """A null where the output contract forbids one."""

    row_local = True


def _reraise_control(exc):
    if isinstance(
        exc,
        (
            KeyboardInterrupt,
            SystemExit,
            asyncio.CancelledError,
            InvocationCancelled,
            InfrastructureError,
        ),
    ):
        raise exc


MAX_TRACEBACK_CHARS = 4096


def _format_exception(exc, *, limit=MAX_TRACEBACK_CHARS):
    if isinstance(exc, InvocationFailure):
        exc = exc.error
    try:
        # Python permits lone surrogates; Arrow and Rust diagnostic strings do not.
        message = f"{type(exc).__name__}: {exc}"[:limit]
        return message.encode("utf-8", "backslashreplace").decode("utf-8")[:limit]
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException:
        # The exception and its class are callable-controlled. Do not inspect
        # either again after rendering fails.
        return "unprintable user exception"


def _format_traceback(exc):
    """Render the complete user-code traceback separately from its summary."""
    try:
        text = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[
            :MAX_TRACEBACK_CHARS
        ]
        return text.encode("utf-8", "backslashreplace").decode("utf-8")[
            :MAX_TRACEBACK_CHARS
        ]
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException:
        # The exception and its class are callable-controlled. Rendering the
        # summary already handles failures without inspecting them again.
        return None


def _unwrapped_marker_error(error):
    for _ in range(MAX_RETRY_EXCEPTION_CHAIN):
        if not isinstance(error, InvocationFailure) or not isinstance(
            error.error, Exception
        ):
            break
        error = error.error
    return error


# Known-transient failures a callable raises for reasons that have nothing
# to do with its input: local GPU allocator fragmentation, or an upstream
# service asking for backoff. Checked against the exception's rendered text,
# since callables raise these through many different library exception
# types with no common base class.
_TRANSIENT_ERROR_PATTERNS = (
    "out of memory",
    "429",
    "slow down",
    "throttle",
    "throttling",
    "503",
)
# The one pattern a GPU cache clear can actually resolve; the rest are
# upstream rate-limiting, where only the backoff helps.
_TRANSIENT_MEMORY_PATTERN = "out of memory"
_TRANSIENT_RETRY_BASE_DELAY_SECONDS = 0.2
_TRANSIENT_RETRY_JITTER_SECONDS = 0.3


def _matched_transient_pattern(exc):
    text = str(exc).lower()
    return next((p for p in _TRANSIENT_ERROR_PATTERNS if p in text), None)


def _retry_transient(call, *, handle_error, should_retry, recover_memory):
    """Retry a known transient error once before reporting the failure."""
    try:
        return call()
    except BaseException as error:
        handle_error(error)
        if not should_retry(error):
            raise
        pattern = _matched_transient_pattern(error)
        if pattern is None:
            raise
        if pattern == _TRANSIENT_MEMORY_PATTERN:
            recover_memory()
        time.sleep(
            _TRANSIENT_RETRY_BASE_DELAY_SECONDS
            + random.uniform(0, _TRANSIENT_RETRY_JITTER_SECONDS)
        )
        try:
            return call()
        except Exception as error:
            handle_error(error)
            raise InvocationFailure(error, 2) from error


def _annotation_is(annotation, target):
    if annotation is target:
        return True
    if not inspect.isclass(annotation):
        return False
    try:
        return issubclass(annotation, target)
    except TypeError:
        return False


def _annotation_target(callable_obj):
    target = callable_obj
    while isinstance(target, functools.partial):
        target = target.func
    if not inspect.isfunction(target) and not inspect.ismethod(target):
        target = target.__call__
    return inspect.unwrap(target)


def _resolved_annotations(callable_obj, parameters):
    target = _annotation_target(callable_obj)
    namespace = dict(getattr(target, "__globals__", {}))
    namespace.update(
        {
            "pa": pa,
            "pyarrow": pa,
            "Array": pa.Array,
            "RecordBatch": pa.RecordBatch,
            "typing": typing,
        }
    )
    resolved = []
    for parameter in parameters:
        annotation = parameter.annotation
        for _ in range(2):
            if not isinstance(annotation, str):
                break
            try:
                evaluated = eval(annotation, namespace)
            except Exception:
                break
            if evaluated == annotation:
                break
            annotation = evaluated
        resolved.append(annotation)
    return resolved


def _dict_converter(annotation, data_type):
    """Build a converter for a parameter annotated to receive maps as dicts.

    Arrow reads a map as a list of key and value pairs. Returns None when the
    annotation has no dict in the place of a map.
    """
    origin = typing.get_origin(annotation)
    arguments = typing.get_args(annotation)
    if origin is typing.Annotated:
        return _dict_converter(arguments[0], data_type)
    if origin in (typing.Union, types.UnionType):
        choices = [choice for choice in arguments if choice is not type(None)]
        return _dict_converter(choices[0], data_type) if len(choices) == 1 else None
    if pa.types.is_map(data_type) and (origin or annotation) in (dict, Mapping):
        convert_item = (
            _dict_converter(arguments[1], data_type.item_type) if arguments else None
        )

        def convert_map(pairs):
            if pairs is None:
                return None
            result = {}
            for key, item in pairs:
                if key in result:
                    raise ValueError(f"map argument has duplicate key {key!r}")
                result[key] = convert_item(item) if convert_item else item
            return result

        return convert_map
    if (
        origin is list
        and arguments
        and (
            pa.types.is_list(data_type)
            or pa.types.is_large_list(data_type)
            or pa.types.is_fixed_size_list(data_type)
        )
    ):
        convert_value = _dict_converter(arguments[0], data_type.value_type)
        if convert_value is not None:
            return lambda values: (
                None if values is None else [convert_value(value) for value in values]
            )
    return None


def _validate_python_value(value, field, path):
    if value is None:
        if not field.nullable:
            raise NullOutputError(
                f"returned a null value for non-nullable field {path!r}"
            )
        return

    data_type = field.type
    if pa.types.is_struct(data_type) and isinstance(value, dict):
        expected_names = {child.name for child in data_type}
        actual_names = set(value)
        missing = sorted(expected_names - actual_names)
        extra = sorted(actual_names - expected_names, key=repr)
        if missing or extra:
            details = []
            if missing:
                details.append(f"missing keys {missing}")
            if extra:
                details.append(f"unexpected keys {extra}")
            raise _invalid_row_output(
                f"returned struct at {path} has {' and '.join(details)}"
            )
        for child in data_type:
            _validate_python_value(value[child.name], child, f"{path}.{child.name}")
    elif (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ) and isinstance(value, (list, tuple)):
        if pa.types.is_fixed_size_list(data_type) and len(value) != data_type.list_size:
            raise _invalid_row_output(
                f"returned list at {path} has {len(value)} items, expected "
                f"{data_type.list_size}"
            )
        for index, item in enumerate(value):
            _validate_python_value(item, data_type.value_field, f"{path}[{index}]")
    elif pa.types.is_map(data_type) and isinstance(value, dict):
        for key, item in value.items():
            _validate_python_value(key, data_type.key_field, f"{path}.key")
            _validate_python_value(item, data_type.item_field, f"{path}[{key!r}]")


def _validate_python_values(values, field):
    if isinstance(values, (list, tuple)):
        for index, value in enumerate(values):
            _validate_python_value(value, field, f"{field.name}[{index}]")


def _contains_struct(data_type):
    if pa.types.is_struct(data_type):
        return True
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        return _contains_struct(data_type.value_type)
    if pa.types.is_map(data_type):
        return _contains_struct(data_type.key_type) or _contains_struct(
            data_type.item_type
        )
    return False


def _check_named_struct(value, data_type, path):
    if isinstance(value, pa.StructScalar):
        return
    if not isinstance(value, dict):
        raise _invalid_row_output(
            f"returned struct at {path} must be a dict keyed by field name, "
            f"got {type(value).__name__}; positional struct values "
            "are not supported"
        )
    expected_names = {child.name for child in data_type}
    actual_names = set(value)
    missing = sorted(expected_names - actual_names)
    extra = sorted(actual_names - expected_names, key=repr)
    if missing or extra:
        details = []
        if missing:
            details.append(f"missing keys {missing}")
        if extra:
            details.append(f"unexpected keys {extra}")
        raise _invalid_row_output(
            f"returned struct at {path} has {' and '.join(details)}"
        )
    for child in data_type:
        if _contains_struct(child.type):
            _check_struct_output(value[child.name], child.type, f"{path}.{child.name}")


def _check_struct_output(value, data_type, path):
    """Require named struct values and exact dict keys before Arrow conversion."""
    if value is None:
        return
    if pa.types.is_struct(data_type):
        _check_named_struct(value, data_type, path)
    elif (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        if isinstance(
            value, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar)
        ):
            return
        if isinstance(value, Iterable) and hasattr(value, "__len__"):
            for index, item in enumerate(value):
                _check_struct_output(item, data_type.value_type, f"{path}[{index}]")
    elif pa.types.is_map(data_type):
        if isinstance(value, dict):
            entries = value.items()
        elif isinstance(value, (list, tuple)):
            entries = value
        else:
            return
        for entry in entries:
            if (
                not isinstance(entry, (list, tuple))
                or len(entry) != _KEY_VALUE_PAIR_SIZE
            ):
                continue
            key, item = entry
            _check_struct_output(key, data_type.key_type, f"{path}.key")
            _check_struct_output(item, data_type.item_type, f"{path}[{key!r}]")


MAX_32_BIT_OFFSET = (1 << 31) - 1
_UTF8_SIZE_CHUNK_CHARS = 64 * 1024
_KEY_VALUE_PAIR_SIZE = 2


@functools.lru_cache(maxsize=128)
def _contains_32_bit_offsets(data_type):
    if (
        pa.types.is_binary(data_type)
        or pa.types.is_string(data_type)
        or pa.types.is_list(data_type)
        or pa.types.is_map(data_type)
    ):
        return True
    if pa.types.is_struct(data_type):
        return any(_contains_32_bit_offsets(child.type) for child in data_type)
    if pa.types.is_large_list(data_type) or pa.types.is_fixed_size_list(data_type):
        return _contains_32_bit_offsets(data_type.value_type)
    return False


def _python_binary_size(value):
    if isinstance(value, str):
        # Count UTF-8 without making another row-sized allocation.
        try:
            return (
                len(value)
                if value.isascii()
                else sum(
                    len(value[start : start + _UTF8_SIZE_CHUNK_CHARS].encode("utf-8"))
                    for start in range(0, len(value), _UTF8_SIZE_CHUNK_CHARS)
                )
            )
        except UnicodeEncodeError:
            return 0
    if isinstance(value, (bytes, bytearray)):
        return len(value)
    if isinstance(value, memoryview):
        return value.nbytes
    if isinstance(value, pa.BinaryScalar):
        return value.as_buffer().size
    return 0  # Leave type errors to the Arrow converter.


def _python_struct_offset_sizes(value, data_type, path, sizes):
    if not isinstance(value, (dict, pa.StructScalar)):
        return
    for child in data_type:
        item = value[child.name] if child.name in value else None
        _python_offset_sizes(item, child.type, (*path, child.name), sizes)


def _python_list_offset_sizes(value, data_type, path, sizes):
    if isinstance(value, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar)):
        value = value.values
    if not isinstance(value, Iterable) or not hasattr(value, "__len__"):
        return
    if pa.types.is_list(data_type):
        key = (path, "entries")
        sizes[key] = sizes.get(key, 0) + len(value)
    if _contains_32_bit_offsets(data_type.value_type):
        for item in value:
            _python_offset_sizes(item, data_type.value_type, (*path, "[]"), sizes)


def _python_offset_sizes(value, data_type, path, sizes):
    if value is None or not _contains_32_bit_offsets(data_type):
        return
    if isinstance(value, pa.Scalar) and not value.is_valid:
        return
    if pa.types.is_binary(data_type) or pa.types.is_string(data_type):
        key = (path, "bytes")
        sizes[key] = sizes.get(key, 0) + _python_binary_size(value)
    elif pa.types.is_struct(data_type):
        _python_struct_offset_sizes(value, data_type, path, sizes)
    elif pa.types.is_map(data_type):
        entries = value.items() if isinstance(value, (dict, pa.MapScalar)) else value
        if not hasattr(entries, "__len__"):
            return
        key = (path, "entries")
        sizes[key] = sizes.get(key, 0) + len(entries)
        for entry in entries:
            if (
                not isinstance(entry, (tuple, list))
                or len(entry) != _KEY_VALUE_PAIR_SIZE
            ):
                continue
            _python_offset_sizes(entry[0], data_type.key_type, (*path, "key"), sizes)
            _python_offset_sizes(entry[1], data_type.item_type, (*path, "value"), sizes)
    else:
        _python_list_offset_sizes(value, data_type, path, sizes)


def _check_python_offset_capacity(value, field, path):
    # Descendants share buffers across all nested values in this output row.
    # Reset the counters between rows: a batch overflow is a separate error.
    sizes = {}
    _python_offset_sizes(value, field.type, (path,), sizes)
    for (child_path, unit), size in sizes.items():
        if size > MAX_32_BIT_OFFSET:
            display_path = ".".join(child_path).replace(".[]", "[]")
            raise _invalid_row_output(
                f"output {display_path!r} has {size} {unit} in one row, more than "
                "32-bit offsets can address; declare large_binary, large_string "
                "or large_list, or use a Blob v2 output"
            )


def _output_overflow(chunked, field):
    """`pa.array` chunks, and `combine_chunks` refuses, a batch whose 32-bit
    offsets cannot address its data. The batch is invalid, not any one row."""
    return InvalidOutputError(
        f"output {field.name!r} is {chunked.nbytes} bytes for {len(chunked)} rows, "
        f"more than 2 GiB of 32-bit offsets in {field.type} can address in one "
        "batch; declare large_binary, large_string or large_list instead"
    )


def _is_torch_tensor(value):
    module = getattr(type(value), "__module__", "")
    return (
        isinstance(module, str)
        and (module == "torch" or module.startswith("torch."))
        and hasattr(value, "detach")
        and hasattr(value, "cpu")
    )


def _is_numpy_ndarray(value):
    np = sys.modules.get("numpy")
    return np is not None and type(value) is np.ndarray


_NDIM_2D = 2
_ARROW_TO_NUMPY_DTYPE_NAMES = {
    pa.int8(): "int8",
    pa.int16(): "int16",
    pa.int32(): "int32",
    pa.int64(): "int64",
    pa.uint8(): "uint8",
    pa.uint16(): "uint16",
    pa.uint32(): "uint32",
    pa.uint64(): "uint64",
    pa.float16(): "float16",
    pa.float32(): "float32",
    pa.float64(): "float64",
    pa.bool_(): "bool",
}


def _expected_numpy_dtype(data_type):
    name = _ARROW_TO_NUMPY_DTYPE_NAMES.get(data_type)
    if name is None:
        return None
    return sys.modules["numpy"].dtype(name)


def _torch_tensor_to_numpy(tensor, target_type):
    detached = tensor.detach()
    device = getattr(detached, "device", None)
    device_type = getattr(device, "type", None)
    on_cpu = detached.cpu()
    # A transfer from a non-CPU device (e.g. CUDA) allocates a fresh CPU tensor
    # that user code cannot reference or mutate as a scratch buffer.
    owned = device_type not in (None, "cpu") and on_cpu is not detached
    detached = on_cpu
    value_type = (
        target_type.value_type
        if pa.types.is_fixed_size_list(target_type)
        else target_type
    )
    if pa.types.is_float32(value_type):
        dtype_name = str(getattr(detached, "dtype", ""))
        if dtype_name.endswith("bfloat16"):
            detached = detached.float()
            owned = True
    is_contig_fn = getattr(detached, "is_contiguous", None)
    was_contiguous = bool(is_contig_fn()) if callable(is_contig_fn) else True
    contiguous = detached.contiguous()
    if not was_contiguous and contiguous is not detached:
        owned = True
    return contiguous.numpy(), owned


def _as_owned_contiguous_ndarray(values, *, owned=False):
    """Return a C-contiguous NumPy array with owned storage safe for Arrow buffers.

    When ``owned`` is True, the caller guarantees ``values`` is backed by
    freshly allocated storage that user code cannot reference or mutate (for
    example, a tensor freshly copied off-device or converted in dtype/layout),
    so a C-contiguous array can be passed zero-copy.

    Otherwise copy unconditionally for both user-returned NumPy arrays and CPU
    torch tensors: even a non-writeable base array can alias a writeable view,
    and ``tensor.detach().cpu().contiguous().numpy()`` on an already-contiguous
    CPU tensor still shares storage with the user's tensor (which may be mutated
    as a scratch buffer on the next OOM-halved sub-batch)."""
    np = sys.modules["numpy"]
    if owned:
        if values.flags.c_contiguous:
            return values
        return np.ascontiguousarray(values)
    return np.array(values, order="C", copy=True)


def _numpy_values_to_array(values, field, path, *, owned=False):
    """Fast path for exact-dtype 1D/2D NumPy arrays targeting primitive or
    fixed-size-list Arrow outputs. Returns None when the general Python path
    should handle the value (e.g., dtype mismatches, object arrays, variable
    lists, structs)."""
    if values.dtype.kind == "O":
        return None
    if values.ndim == 0:
        raise _invalid_row_output(
            f"cannot build declared Arrow type {field.type} from 0-dimensional array"
        )
    target_type = field.type
    if values.ndim == _NDIM_2D and pa.types.is_fixed_size_list(target_type):
        expected_dtype = _expected_numpy_dtype(target_type.value_type)
        # A flat child cannot represent the number of zero-width lists.
        if (
            target_type.list_size == 0
            or expected_dtype is None
            or values.dtype != expected_dtype
        ):
            return None
        if values.shape[1] != target_type.list_size:
            raise _invalid_row_output(
                f"returned list at {path} has {values.shape[1]} items, expected "
                f"{target_type.list_size}"
            )
        contiguous = _as_owned_contiguous_ndarray(values, owned=owned)
        try:
            flat = pa.array(contiguous.reshape(-1), type=target_type.value_type)
            array = pa.FixedSizeListArray.from_arrays(flat, type=target_type)
        except Exception as exc:
            raise _invalid_row_output(
                f"cannot build declared Arrow type {target_type}: "
                f"{_format_exception(exc)}"
            ) from exc
        if isinstance(array, pa.ChunkedArray):
            raise _output_overflow(array, field)
        _validate_arrow_nullability(array, field, path)
        return array
    if values.ndim == 1:
        expected_dtype = _expected_numpy_dtype(target_type)
        if expected_dtype is None or values.dtype != expected_dtype:
            return None
        contiguous = _as_owned_contiguous_ndarray(values, owned=owned)
        try:
            array = pa.array(contiguous, type=target_type)
        except Exception as exc:
            raise _invalid_row_output(
                f"cannot build declared Arrow type {target_type}: "
                f"{_format_exception(exc)}"
            ) from exc
        if isinstance(array, pa.ChunkedArray):
            raise _output_overflow(array, field)
        _validate_arrow_nullability(array, field, path)
        return array
    return None


@functools.lru_cache(maxsize=128)
def _contains_time_unit(data_type):
    if pa.types.is_timestamp(data_type) or pa.types.is_duration(data_type):
        return True
    if pa.types.is_struct(data_type):
        return any(_contains_time_unit(child.type) for child in data_type)
    if pa.types.is_map(data_type):
        return _contains_time_unit(data_type.key_type) or _contains_time_unit(
            data_type.item_type
        )
    return (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ) and _contains_time_unit(data_type.value_type)


def _with_declared_time_unit(value, data_type):
    """Convert NumPy datetimes and timedeltas to the unit of the declared type.

    PyArrow rejects a NumPy scalar in another unit. For an array inside a list, it
    copies the integers without looking at their unit."""
    np = sys.modules.get("numpy")
    if np is None or value is None or not _contains_time_unit(data_type):
        return value
    is_numpy = isinstance(value, (np.ndarray, np.generic))
    if is_numpy and value.dtype.kind in "mM":
        while hasattr(data_type, "value_type"):
            data_type = data_type.value_type
        if pa.types.is_timestamp(data_type) and value.dtype.kind == "M":
            target = np.dtype(f"datetime64[{data_type.unit}]")
        elif pa.types.is_duration(data_type) and value.dtype.kind == "m":
            target = np.dtype(f"timedelta64[{data_type.unit}]")
        else:
            return value
        if value.dtype == target:
            return value
        try:
            converted = value.astype(target, casting="same_kind")
            exact = np.array_equal(converted.astype(value.dtype), value, equal_nan=True)
        except (TypeError, OverflowError):
            exact = False
        if not exact:
            raise _invalid_row_output(
                f"cannot convert {value.dtype} values to {data_type} without losing "
                "data"
            )
        return converted
    if pa.types.is_struct(data_type):
        if not isinstance(value, dict):
            return value
        types = {child.name: child.type for child in data_type}
        return {
            name: _with_declared_time_unit(item, types[name]) if name in types else item
            for name, item in value.items()
        }
    if pa.types.is_map(data_type):
        entries = value.items() if isinstance(value, dict) else value
        if not isinstance(value, (dict, list, tuple)) or not all(
            isinstance(entry, (list, tuple)) and len(entry) == _KEY_VALUE_PAIR_SIZE
            for entry in entries
        ):
            return value
        return [
            (
                _with_declared_time_unit(key, data_type.key_type),
                _with_declared_time_unit(item, data_type.item_type),
            )
            for key, item in entries
        ]
    if hasattr(data_type, "value_type") and (
        isinstance(value, (list, tuple)) or (is_numpy and value.dtype.kind == "O")
    ):
        return [_with_declared_time_unit(item, data_type.value_type) for item in value]
    return value


def _python_values_to_array(values, field, path):
    """Convert returned Python values with one Arrow conversion and validate
    the array, not each element: `pa.array` enforces type and list length,
    `_validate_arrow_nullability` enforces nullability at every depth in C.
    Offset sizes must be checked before conversion, since Arrow can repeatedly
    grow its buffers trying to fit an unrepresentable row."""
    owned_ndarray = False
    values = _with_declared_time_unit(values, pa.list_(field))
    if _is_torch_tensor(values):
        values, owned_ndarray = _torch_tensor_to_numpy(values, field.type)
    if _is_numpy_ndarray(values):
        fast = _numpy_values_to_array(values, field, path, owned=owned_ndarray)
        if fast is not None:
            return fast
        values = list(values)
    if _contains_struct(field.type):
        for index, value in enumerate(values):
            _check_struct_output(value, field.type, f"{path}[{index}]")
    if _contains_32_bit_offsets(field.type):
        for index, value in enumerate(values):
            _check_python_offset_capacity(value, field, f"{path}[{index}]")
    try:
        array = pa.array(values, type=field.type)
    except Exception as exc:
        _validate_python_values(values, field)
        raise _invalid_row_output(
            f"cannot build declared Arrow type {field.type}: {_format_exception(exc)}"
        ) from exc
    if isinstance(array, pa.ChunkedArray):
        raise _output_overflow(array, field)
    try:
        _validate_arrow_nullability(array, field, path)
    except NullOutputError:
        _validate_python_values(values, field)
        raise
    return array


def _python_value_to_array(value, field, path):
    """Validate one row from a Python value and preserve its row-local status."""
    if _contains_struct(field.type):
        _check_struct_output(value, field.type, path)
    _check_python_offset_capacity(value, field, path)
    value = _with_declared_time_unit(value, field.type)
    try:
        array = pa.array([value], type=field.type)
    except Exception as exc:
        _validate_python_value(value, field, path)
        raise _invalid_row_output(
            f"cannot build declared Arrow type {field.type}: {_format_exception(exc)}"
        ) from exc
    _validate_arrow_nullability(array, field, path)
    return array


def _validate_arrow_nullability(array, field, path):
    if not field.nullable and array.null_count:
        raise NullOutputError(
            f"returned {array.null_count} null values for non-nullable field {path!r}"
        )

    data_type = field.type
    if pa.types.is_struct(data_type):
        active = array.filter(array.is_valid()) if array.null_count else array
        for index, child in enumerate(data_type):
            _validate_arrow_nullability(
                active.field(index), child, f"{path}.{child.name}"
            )
    elif (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        _validate_arrow_nullability(array.flatten(), data_type.value_field, f"{path}[]")
    elif pa.types.is_map(data_type):
        active = array.filter(array.is_valid()) if array.null_count else array
        offsets = active.offsets
        span = slice(offsets[0].as_py(), offsets[-1].as_py())
        _validate_arrow_nullability(
            active.keys[span], data_type.key_field, f"{path}.key"
        )
        _validate_arrow_nullability(
            active.items[span], data_type.item_field, f"{path}.value"
        )


def _same_arrow_value_type(actual, expected):
    if actual.equals(expected, check_metadata=True):
        return True
    if actual.id != expected.id:
        return False
    if (
        pa.types.is_list(expected)
        or pa.types.is_large_list(expected)
        or pa.types.is_fixed_size_list(expected)
    ):
        if (
            pa.types.is_fixed_size_list(expected)
            and actual.list_size != expected.list_size
        ):
            return False
        return (
            actual.value_field.metadata == expected.value_field.metadata
            and _same_arrow_value_type(actual.value_type, expected.value_type)
        )
    if pa.types.is_struct(expected):
        return len(actual) == len(expected) and all(
            _same_arrow_field(a, e) for a, e in zip(actual, expected, strict=True)
        )
    return (
        pa.types.is_map(expected)
        and actual.keys_sorted == expected.keys_sorted
        and actual.field(0).metadata == expected.field(0).metadata
        and actual.key_field.metadata == expected.key_field.metadata
        and actual.item_field.metadata == expected.item_field.metadata
        and _same_arrow_value_type(actual.key_type, expected.key_type)
        and _same_arrow_value_type(actual.item_type, expected.item_type)
    )


def _same_arrow_field(actual, expected):
    return actual.with_type(expected.type).equals(
        expected, check_metadata=True
    ) and _same_arrow_value_type(actual.type, expected.type)


def _normalize_arrow_output(array, field):
    if array.type.equals(field.type, check_metadata=True):
        return array
    if not _same_arrow_value_type(array.type, field.type):
        raise InvalidOutputError(
            f"returned Arrow type {array.type} does not match declared "
            f"type {field.type}"
        )
    _validate_arrow_nullability(array, field, field.name)
    return array.cast(field.type)


def _materialize_output(values, *, stop_on_partial_error=False):
    if _is_torch_tensor(values):
        return values
    if _is_numpy_ndarray(values) and values.ndim >= 1 and values.dtype.kind != "O":
        return values
    if isinstance(values, Iterable) and not isinstance(
        values,
        (
            pa.RecordBatch,
            pa.Array,
            pa.ChunkedArray,
            str,
            bytes,
            bytearray,
            dict,
            list,
            tuple,
        ),
    ):
        if stop_on_partial_error:
            rows = []
            try:
                rows.extend(values)
            except Exception as error:
                if rows:
                    raise _PartialVectorizedOutput(error, rows) from error
                raise
            return rows
        return list(values)
    return values


def _replace_rows(array, replacements):
    if not replacements:
        return array
    pieces = [array]
    indices = list(range(len(array)))
    offset = len(array)
    for row, replacement in sorted(replacements.items()):
        indices[row] = offset
        pieces.append(replacement)
        offset += len(replacement)
    return pa.concat_arrays(pieces).take(pa.array(indices, type=pa.int64()))


MAX_BISECTION_FAILURE_TYPES = 32
BISECTION_FAILURE_OTHER_TYPE = "(other)"


class _ReplayStats:
    """User-call replay work inside one logical input batch."""

    __slots__ = (
        "bisection_failure_sample",
        "bisection_failure_types",
        "bisection_rounds",
        "rows_reexecuted",
    )

    def __init__(self):
        self.rows_reexecuted = 0
        self.bisection_rounds = 0
        self.bisection_failure_types = {}
        self.bisection_failure_sample = None

    def retried_rows(self, rows, attempts):
        if attempts > 1:
            self.rows_reexecuted += rows * (attempts - 1)

    def reexecuted_rows(self, rows):
        self.rows_reexecuted += rows

    def bisected_batch(self, failure):
        """Record the parent call a failed bisection split, once per split."""
        self.bisection_rounds += 1
        error = _unwrapped_marker_error(failure)
        error_type = type(error).__name__
        if (
            error_type not in self.bisection_failure_types
            and len(self.bisection_failure_types) >= MAX_BISECTION_FAILURE_TYPES
        ):
            error_type = BISECTION_FAILURE_OTHER_TYPE
        self.bisection_failure_types[error_type] = (
            self.bisection_failure_types.get(error_type, 0) + 1
        )
        if self.bisection_failure_sample is None:
            # Leave the full text for the Rust boundary: it redacts every
            # delivered Secret before applying the summary's length limit.
            self.bisection_failure_sample = _format_exception(error)


def _is_native_async(entry):
    while isinstance(entry, functools.partial):
        entry = entry.func
    if not (inspect.isfunction(entry) or inspect.ismethod(entry)):
        owner = entry if inspect.isclass(entry) else type(entry)
        entry = getattr(owner, "__call__", None)  # noqa: B004 -- inspect the actual method
    code = getattr(entry, "__code__", None)
    return code is not None and bool(code.co_flags & inspect.CO_COROUTINE)


class _LegacyRunner:
    """Persistent asyncio loop for Function images using Python 3.10."""

    def __init__(self):
        self.loop = asyncio.new_event_loop()

    def run(self, coroutine, *, context):
        return self.loop.run_until_complete(
            context.run(self.loop.create_task, coroutine)
        )

    def close(self):
        async def shutdown():
            tasks = asyncio.all_tasks() - {asyncio.current_task()}
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.loop.shutdown_asyncgens()
            await self.loop.shutdown_default_executor()

        try:
            self.loop.run_until_complete(shutdown())
        finally:
            self.loop.close()


def _has_blob_writer(field):
    if (field.metadata or {}).get(b"lance.function.blob_writer") == b"true":
        return True
    return any(
        _has_blob_writer(field.type.field(index))
        for index in range(field.type.num_fields)
    )


class Udf:
    """One resolved callable and Arrow boundary inside one fragment executor.

    A runtime may reuse this object across batches. The default call path uses
    local Python and Arrow. A supervising runtime can override the execution
    hooks for admission, resource recovery and external input access.
    """

    def __init__(
        self,
        callable_obj,
        input_schema,
        output_schema,
        execution_mode=MODE_AUTO,
        retry_policy=None,
        *,
        error_classification=None,
        initialization=None,
        side_effects="none",
        call_limit=DEFAULT_ASYNC_CALL_LIMIT,
    ):
        self.side_effects = side_effects
        self._oom_batch_cap: int | None = None
        self.retry_policy = retry_policy
        if error_classification is not None:
            if retry_policy is not None:
                raise InitializationError(
                    "error_classification and retry_policy cannot be used together"
                )
            if side_effects != "none":
                raise InitializationError(
                    "error_classification requires a Function "
                    "without external side effects"
                )
            self.retry_policy = ManagedRetryPolicy(error_classification)
        elif retry_policy is not None and not isinstance(retry_policy, RetryPolicy):
            self.retry_policy = RetryPolicy(retry_policy)
        self._replay_stats = None
        self.cancelled = lambda: False
        self.is_async = _is_native_async(callable_obj)
        self._runner = None
        self._close_instance = None
        self._active_blob_row = None
        self.call_limit = call_limit
        if self.is_async:
            if side_effects != "none":
                raise InitializationError(
                    "async scalar Functions require side_effects = none"
                )
            if call_limit is None:
                raise InitializationError(
                    "async scalar Functions require an executor with async row support"
                )
            if not 1 <= call_limit <= MAX_ASYNC_CALL_LIMIT:
                raise InitializationError("invalid async Function call limit")
            if any(_has_blob_writer(field) for field in output_schema):
                raise InitializationError(
                    "async scalar Functions do not support BlobWriter outputs"
                )
        if execution_mode not in EXECUTION_MODES:
            raise InitializationError(f"unsupported execution mode {execution_mode!r}")
        self.input_schema = input_schema
        self.output_schema = output_schema
        self.blob_output = None
        self.registered_output_field = (
            output_schema.field(0) if len(output_schema) == 1 else None
        )
        if len(self.output_schema) != 1:
            raise InitializationError(
                "output schema must contain exactly one field, got "
                f"{len(self.output_schema)}"
            )
        if not self.is_async:
            self._initialize(callable_obj, initialization, execution_mode)
            return
        runner = getattr(asyncio, "Runner", None)
        self._runner = (
            runner(loop_factory=asyncio.new_event_loop) if runner else _LegacyRunner()
        )

        async def initialize():
            self._initialize(callable_obj, initialization, execution_mode)

        try:
            self._run(initialize())
        except BaseException:
            runner, self._runner = self._runner, None
            runner.close()
            raise

    def _initialize(self, entry, initialization, execution_mode):
        obj = entry
        if inspect.isclass(entry):
            try:
                obj = entry(**(initialization or {}))
            except Exception as exc:
                if initialization is not None:
                    # Preserve the original constructor failure for the caller.
                    raise
                raise InitializationError(
                    f"failed to construct callable class: {_format_exception(exc)}"
                ) from exc
        if not callable(obj):
            raise InitializationError(
                f"resolved body is not callable (got {type(obj).__name__})"
            )
        if _is_native_async(obj) != self.is_async:
            raise InitializationError(
                "callable class changed its async signature during initialization"
            )
        self.entry = obj
        is_generator = inspect.isgeneratorfunction(
            obj if inspect.isfunction(obj) else getattr(type(obj), "__call__", None)
        )
        if self.is_async or (initialization is not None and inspect.isclass(entry)):
            self._close_instance = getattr(obj, "close", None)
        try:
            self._bind_parameters(inspect.signature(obj), execution_mode)
        except InitializationError:
            raise
        except Exception as exc:
            raise InitializationError(
                f"cannot inspect callable contract: {_format_exception(exc)}"
            ) from exc
        # A row-mode generator returns a table: each yielded value is a row.
        # A batch-mode generator yields the values of its one batch.
        self.is_table = is_generator and self.mode == MODE_ROWS

    def table_schema(self):
        """Schema of `apply_table` chunks: the input row, then its output row."""
        return pa.schema(
            [
                pa.field(TABLE_INPUT_ROW, pa.uint32(), nullable=False),
                self.output_schema.field(0),
            ]
        )

    def apply_table(
        self,
        batch,
        *,
        chunk_rows=DEFAULT_TABLE_CHUNK_ROWS,
        chunk_bytes=DEFAULT_TABLE_CHUNK_BYTES,
    ):
        """Yield the rows a table-returning Function produces for `batch`.

        Each chunk holds at most `chunk_rows` rows and pairs every output row
        with the index of its input row, which never decreases. A chunk that
        exceeds `chunk_bytes` halves the row count of those after it, so one
        input row's output is never held whole.
        """
        if not self.is_table or self.is_async:
            raise ExecutionError("Function does not return a table")
        if not batch.schema.equals(self.input_schema, check_metadata=True):
            raise ExecutionError(
                "input schema mismatch: expected "
                f"{self.input_schema}, got {batch.schema}"
            )
        field = self.output_schema.field(0)
        schema = self.table_schema()
        rows, values = array("I"), []

        def flush():
            nonlocal chunk_rows
            try:
                output = _python_values_to_array(values, field, field.name)
            except InvalidOutputError as exc:
                # Name the input row of the first value that fails on its own.
                exc.row = rows[-1]
                for row, value in zip(rows, values):
                    try:
                        _python_value_to_array(value, field, field.name)
                    except InvalidOutputError as first:
                        first.row = row
                        raise first from None
                raise
            chunk = pa.RecordBatch.from_arrays(
                [pa.array(rows, type=pa.uint32()), output], schema=schema
            )
            if chunk.nbytes > chunk_bytes:
                chunk_rows = max(1, chunk_rows // 2)
            del rows[:], values[:]
            return chunk

        columns = [batch.column(name).to_pylist() for name in self.params]
        with self._blob_prefetch_scope(columns, batch.num_rows) as prefetcher:
            for row in range(batch.num_rows):
                self._active_blob_row = row
                try:
                    with self._blob_row():
                        args = [column[row] for column in columns]
                        for value in self._attempt_table(lambda: self.call(*args)):
                            rows.append(row)
                            values.append(value)
                            if len(values) >= chunk_rows:
                                yield flush()
                except (GeneratorExit, InvalidOutputError):
                    raise
                except BaseException as exc:
                    self._raise_retry_control(exc)
                    raise ExecutionError(_format_exception(exc), row=row) from exc
                finally:
                    self._active_blob_row = None
                    if prefetcher is not None:
                        prefetcher.release_row(row)
        if values:
            yield flush()

    def _run(self, coroutine):
        # Each batch call inherits its caller's context.
        return self._runner.run(coroutine, context=contextvars.copy_context())

    def close(self):
        close_instance, self._close_instance = self._close_instance, None
        if self._runner is None:
            if close_instance is not None:
                close_instance()
            return

        async def close():
            if close_instance is not None:
                result = close_instance()
                if inspect.isawaitable(result):
                    await result

        try:
            self._run(close())
        finally:
            runner, self._runner = self._runner, None
            runner.close()

    def _bind_parameters(self, signature, execution_mode):
        """Bind input columns to parameters by name. A parameter without a
        default must be a column; one with a default binds to the column of
        its name when there is one and otherwise keeps the default. RecordBatch
        mode binds the batch to the first parameter and the rest keep their
        defaults."""
        parameters = tuple(signature.parameters.values())
        unsupported = [
            parameter.name
            for parameter in parameters
            if parameter.kind
            in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        ]
        if unsupported:
            raise InitializationError(
                "UDF parameters must be named after input columns; "
                f"unsupported parameters: {unsupported}"
            )
        input_names = set(self.input_schema.names)
        required = [p.name for p in parameters if p.default is inspect.Parameter.empty]
        named = [p for p in parameters if p.name in required or p.name in input_names]
        self.mode = self._resolve_mode(execution_mode, parameters, named)

        if self.mode == MODE_RECORD_BATCH:
            bound = parameters[:1]
            extra = [name for name in required if name not in {p.name for p in bound}]
            if not bound or extra:
                raise InitializationError(
                    "RecordBatch mode requires a parameter for the batch and leaves "
                    f"the rest at their defaults; parameters without a default: {extra}"
                )
        else:
            bound = named
            missing = [name for name in required if name not in input_names]
            if missing:
                raise InitializationError(
                    "callable parameters are missing from the input schema: "
                    f"{missing}; only parameters with a default may be left unbound"
                )
        bound_names = {p.name for p in bound}
        # Bound parameters go positionally up to the first unbound default,
        # by keyword after it.
        positional, keyword, unbound = [], [], None
        for parameter in parameters:
            if parameter.name not in bound_names:
                unbound = unbound or parameter.name
            elif (
                unbound is None and parameter.kind is not inspect.Parameter.KEYWORD_ONLY
            ):
                positional.append(parameter.name)
            elif parameter.kind is inspect.Parameter.POSITIONAL_ONLY:
                raise InitializationError(
                    f"positional-only parameter '{parameter.name}' cannot be bound "
                    f"while '{unbound}' keeps its default"
                )
            else:
                keyword.append(parameter.name)
        self.params = positional + keyword
        if keyword:
            entry, split = self.entry, len(positional)

            def call(*args):
                return entry(
                    *args[:split], **dict(zip(keyword, args[split:], strict=True))
                )

            self.call = call
        else:
            self.call = self.entry

        if self.mode == MODE_ROWS:
            self._bind_dict_arguments(bound)
        self._bind_blob_readers()

    def _bind_dict_arguments(self, parameters):
        annotations = {
            parameter.name: annotation
            for parameter, annotation in zip(
                parameters, _resolved_annotations(self.entry, parameters), strict=True
            )
        }
        converters = [
            _dict_converter(annotations[name], self.input_schema.field(name).type)
            for name in self.params
        ]
        if not any(converters):
            return
        call = self.call

        def call_with_dicts(*args):
            return call(
                *(
                    convert(arg) if convert else arg
                    for convert, arg in zip(converters, args, strict=True)
                )
            )

        self.call = call_with_dicts

    def _begin_replay_stats(self):
        self._replay_stats = _ReplayStats()

    def take_replay_stats(self):
        stats = self._replay_stats or _ReplayStats()
        self._replay_stats = None
        return stats

    def _record_retry(self, rows, attempts):
        if self._replay_stats is not None:
            self._replay_stats.retried_rows(rows, attempts)

    def _record_reexecuted(self, rows):
        if self._replay_stats is not None:
            self._replay_stats.reexecuted_rows(rows)

    def _record_bisection(self, failure):
        if self._replay_stats is not None:
            self._replay_stats.bisected_batch(failure)

    def _bind_blob_readers(self):
        if any(
            (field.metadata or {}).get(b"lance.function.blob_reader") == b"true"
            for field in self.input_schema
        ):
            raise InitializationError(
                "BlobReader inputs require a runtime that provides them"
            )

    def _blob_prefetch_scope(self, columns, num_rows):
        return nullcontext()

    def _resolve_mode(self, requested_mode, parameters, named):
        if self.is_async:
            annotations = _resolved_annotations(self.entry, parameters)
            if requested_mode not in (MODE_AUTO, MODE_ROWS) or any(
                _annotation_is(annotation, pa.Array)
                or _annotation_is(annotation, pa.RecordBatch)
                for annotation in annotations
            ):
                raise InitializationError("async Functions require scalar row inputs")
            return MODE_ROWS
        if requested_mode != MODE_AUTO:
            return requested_mode
        if parameters and _annotation_is(
            _resolved_annotations(self.entry, parameters[:1])[0], pa.RecordBatch
        ):
            return MODE_RECORD_BATCH
        annotations = _resolved_annotations(self.entry, named)
        if annotations and all(
            _annotation_is(value, pa.Array) for value in annotations
        ):
            return MODE_ARROW_ARRAYS
        return MODE_ROWS

    def _prepare_blob_value(self, value):
        if self.blob_output is None:
            return value
        try:
            return self.blob_output.prepare_python_value(
                value, self.registered_output_field
            )
        except ValueError as exc:
            raise _invalid_row_output(str(exc)) from exc

    def _blob_row(self):
        return self.blob_output.row() if self.blob_output is not None else nullcontext()

    def _apply_rows(self, batch):
        values = []
        columns = [batch.column(name).to_pylist() for name in self.params]
        with self._blob_prefetch_scope(columns, batch.num_rows) as prefetcher:
            for row in range(batch.num_rows):
                self._active_blob_row = row
                try:
                    with self._blob_row():
                        value, _ = self._invoke(
                            lambda row=row: self.call(
                                *(column[row] for column in columns)
                            ),
                            legacy_retry=False,
                            retry_rows=1,
                        )
                        values.append(self._prepare_blob_value(value))
                        del value
                except InvalidOutputError as exc:
                    exc.row = row
                    raise
                except BaseException as exc:
                    self._raise_retry_control(exc)
                    raise ExecutionError(
                        _format_exception(exc),
                        row=row,
                        attempts=getattr(exc, "attempts", 1),
                    ) from exc
                finally:
                    self._active_blob_row = None
                    if prefetcher is not None:
                        prefetcher.release_row(row)
        return values

    def apply(self, batch, *, async_call_limit=None):
        if self.is_table:
            raise ExecutionError("a table-returning Function is called in FROM")
        self._begin_replay_stats()
        if not batch.schema.equals(self.input_schema, check_metadata=True):
            raise ExecutionError(
                "input schema mismatch: expected "
                f"{self.input_schema}, got {batch.schema}"
            )

        if self.is_async:
            values, _, _ = self._run(
                self._apply_async_rows(batch, False, async_call_limit)
            )
        elif self.mode == MODE_ROWS:
            values = self._apply_rows(batch)
        else:
            if self.side_effects == "none":
                return self._apply_vectorized_oom_aware(batch, skip=False)
            return self._apply_vectorized_fail_once(batch)

        try:
            return self._build_output(values, batch.num_rows)
        except InvalidOutputError:
            raise
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            raise ExecutionError(_format_exception(exc)) from exc

    def _apply_vectorized_fail_once(self, batch):
        try:
            values, attempts = self._invoke_vectorized(batch)
        except BaseException as exc:
            self._raise_retry_control(exc)
            raise ExecutionError(
                _format_exception(exc), attempts=getattr(exc, "attempts", 1)
            ) from exc
        return self._finish_vectorized_fail_piece(batch, values, attempts, row_offset=0)

    def _finish_vectorized_fail_piece(
        self, piece, values, attempts, *, row_offset, already_materialized=False
    ):
        if not already_materialized:
            values = self._materialize_batch_output(values)
        marker_output = self._resolve_marker_outcomes(
            piece,
            values,
            attempts,
            row_offset=row_offset,
            fail_fast=True,
        )
        if marker_output is not None:
            return marker_output
        try:
            return self._build_output(values, piece.num_rows)
        except InvalidOutputError:
            raise
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            raise ExecutionError(_format_exception(exc)) from exc

    def _run_vectorized_oom_piece(self, piece, *, row_offset, skip):
        """Materialize lazy results before asking the runtime to retry a batch."""
        values = None
        try:
            values, attempts = self._invoke_vectorized(piece, skip_oom_retry=True)
            values = _materialize_output(values)
            if self.blob_output is not None and _is_numpy_ndarray(values):
                values = list(values)
        except BaseException as exc:
            values = None
            if isinstance(exc, _PartialVectorizedOutput):
                exc = exc.error
            self._raise_retry_control(exc)
            if self._is_oom(exc):
                raise _OomSubBatchError(exc) from None
            if isinstance(exc, InvalidOutputError):
                raise
            if not skip:
                raise ExecutionError(
                    _format_exception(exc), attempts=getattr(exc, "attempts", 1)
                ) from exc
            piece_batch, piece_errors = self._apply_skipping_vectorized_after_error(
                piece, exc, row_offset=row_offset
            )
            return piece_batch.column(0), piece_errors

        try:
            if not skip:
                part = self._finish_vectorized_fail_piece(
                    piece,
                    values,
                    attempts,
                    row_offset=row_offset,
                    already_materialized=True,
                )
                return part.column(0), []
            piece_batch, piece_errors = self._finish_vectorized_skip_piece(
                piece,
                values,
                attempts,
                row_offset=row_offset,
                already_materialized=True,
            )
            return piece_batch.column(0), piece_errors
        finally:
            values = None

    def apply_skipping(self, batch, *, async_call_limit=None):
        """`apply` under error_policy=skip: a row whose invocation raises or
        whose returned value violates the declared output becomes null and is
        reported as `(row, "Type: message", traceback, attempts)`.
        Returns `(RecordBatch, errors)`.
        Batch-level contract violations still raise."""
        if self.is_table:
            raise ExecutionError("a table-returning Function is called in FROM")
        self._begin_replay_stats()
        if not batch.schema.equals(self.input_schema, check_metadata=True):
            raise ExecutionError(
                "input schema mismatch: expected "
                f"{self.input_schema}, got {batch.schema}"
            )
        if self.is_async:
            values, errors, attempt_counts = self._run(
                self._apply_async_rows(batch, True, async_call_limit)
            )
            return self._finish_skipping_rows(values, errors, attempt_counts)
        if self.mode == MODE_ROWS:
            return self._apply_skipping_rows(batch)
        if self.side_effects == "none":
            return self._apply_vectorized_oom_aware(batch, skip=True)
        return self._apply_skipping_vectorized(batch)

    def _apply_vectorized_oom_aware(self, batch, *, skip):
        if batch.num_rows == 0:
            return (
                self._apply_skipping_vectorized(batch)
                if skip
                else self._apply_vectorized_fail_once(batch)
            )
        field = self.output_schema.field(0)
        total_rows = batch.num_rows
        chunk_size = (
            min(total_rows, self._oom_batch_cap)
            if self._oom_batch_cap is not None
            else total_rows
        )
        pieces = []
        errors = []
        offset = 0
        single_row_retried_at = None
        while offset < total_rows:
            length = min(chunk_size, total_rows - offset)
            piece = batch.slice(offset, length)
            try:
                piece_col, piece_errors = self._run_vectorized_oom_piece(
                    piece, row_offset=offset, skip=skip
                )
            except _OomSubBatchError as oom:
                exc = oom.exc
                del oom
                self._recover_memory(exc)
                if length > 1:
                    chunk_size = self._record_oom_halve(exc, length)
                    exc = None
                    continue
                if single_row_retried_at != offset:
                    single_row_retried_at = offset
                    self._record_reexecuted(1)
                    exc = None
                    continue
                piece_col, piece_err = self._handle_terminal_single_row_oom(
                    exc, offset, field, skip=skip
                )
                exc = None
                pieces.append(piece_col)
                errors.append(piece_err)
                offset += 1
                continue

            pieces.append(piece_col)
            if piece_errors:
                errors.extend(piece_errors)
            offset += length

        output_array = pieces[0] if len(pieces) == 1 else pa.concat_arrays(pieces)
        if skip:
            return (
                pa.RecordBatch.from_arrays(
                    [output_array], schema=self._output_schema_skipping(errors)
                ),
                errors,
            )
        return pa.RecordBatch.from_arrays([output_array], schema=self.output_schema)

    def _record_oom_halve(self, exc, length):
        self._record_reexecuted(length)
        self._record_bisection(exc)
        chunk_size = max(1, length // 2)
        self._oom_batch_cap = (
            chunk_size
            if self._oom_batch_cap is None
            else min(self._oom_batch_cap, chunk_size)
        )
        return chunk_size

    @staticmethod
    def _handle_terminal_single_row_oom(exc, offset, field, *, skip):
        oom_attempts = (exc.attempts if isinstance(exc, InvocationFailure) else 1) + 1
        if skip:
            return (
                pa.nulls(1, type=field.type),
                (
                    offset,
                    _format_exception(exc),
                    _format_traceback(exc),
                    oom_attempts,
                ),
            )
        raise ExecutionError(
            _format_exception(exc),
            row=offset,
            attempts=oom_attempts,
        ) from exc

    def _apply_skipping_vectorized_after_error(self, piece, exc, *, row_offset):
        field = self.output_schema.field(0)
        length = piece.num_rows
        if isinstance(exc, InvocationFailure) and self.retry_policy is not None:
            message = _format_exception(exc)
            tb = _format_traceback(exc)
            piece_errors = [
                (row, message, tb, exc.attempts)
                for row in range(row_offset, row_offset + length)
            ]
            return (
                pa.RecordBatch.from_arrays(
                    [pa.nulls(length, type=field.type)],
                    schema=self._output_schema_skipping(piece_errors),
                ),
                piece_errors,
            )
        attempts = exc.attempts if isinstance(exc, InvocationFailure) else 1
        if length == 1:
            piece_errors = [
                (row_offset, _format_exception(exc), _format_traceback(exc), attempts)
            ]
            return (
                pa.RecordBatch.from_arrays(
                    [pa.nulls(1, type=field.type)],
                    schema=self._output_schema_skipping(piece_errors),
                ),
                piece_errors,
            )
        self._record_bisection(exc)
        half = length // 2
        left_batch, left_errors = self._apply_skipping_vectorized(
            piece.slice(0, half), row_offset=row_offset, initial_replayed=True
        )
        right_batch, right_errors = self._apply_skipping_vectorized(
            piece.slice(half, length - half),
            row_offset=row_offset + half,
            initial_replayed=True,
        )
        combined_errors = left_errors + right_errors
        return (
            pa.RecordBatch.from_arrays(
                [pa.concat_arrays([left_batch.column(0), right_batch.column(0)])],
                schema=self._output_schema_skipping(combined_errors),
            ),
            combined_errors,
        )

    def _finish_vectorized_skip_piece(
        self, piece, values, attempts, *, row_offset, already_materialized=False
    ):
        field = self.output_schema.field(0)
        length = piece.num_rows
        if not already_materialized:
            values = self._materialize_batch_output(values)
        marker_output = self._resolve_marker_outcomes(
            piece,
            values,
            attempts,
            row_offset=row_offset,
            fail_fast=False,
        )
        if marker_output is not None:
            return marker_output
        if self.retry_policy is not None or self.blob_output is not None:
            parts = []
            piece_errors = []
            for part, error in self._validated_output_parts(
                values, row_offset, length, attempts
            ):
                parts.append(part)
                if error is not None:
                    piece_errors.append(error)
            output_array = parts[0] if len(parts) == 1 else pa.concat_arrays(parts)
            return (
                pa.RecordBatch.from_arrays(
                    [output_array], schema=self._output_schema_skipping(piece_errors)
                ),
                piece_errors,
            )
        try:
            return self._build_output_or_raise(values, length), []
        except InvalidOutputError as exc:
            if not exc.row_local:
                raise
            if length == 1:
                piece_errors = [
                    (
                        row_offset,
                        _format_exception(exc),
                        _format_traceback(exc),
                        attempts,
                    )
                ]
                return (
                    pa.RecordBatch.from_arrays(
                        [pa.nulls(1, type=field.type)],
                        schema=self._output_schema_skipping(piece_errors),
                    ),
                    piece_errors,
                )
            self._record_bisection(exc)
            half = length // 2
            left_batch, left_errors = self._apply_skipping_vectorized(
                piece.slice(0, half), row_offset=row_offset, initial_replayed=True
            )
            right_batch, right_errors = self._apply_skipping_vectorized(
                piece.slice(half, length - half),
                row_offset=row_offset + half,
                initial_replayed=True,
            )
            combined_errors = left_errors + right_errors
            return (
                pa.RecordBatch.from_arrays(
                    [pa.concat_arrays([left_batch.column(0), right_batch.column(0)])],
                    schema=self._output_schema_skipping(combined_errors),
                ),
                combined_errors,
            )

    def _apply_skipping_vectorized(
        self, batch, *, row_offset=0, initial_replayed=False
    ):
        errors = []
        field = self.output_schema.field(0)

        # Keep the existing bisection of failed calls when no policy is set.
        # An explicit policy bounds one invocation and reuses returned values.
        pieces = []

        def bisect(offset, length, replayed):
            piece = batch.slice(offset, length)
            abs_offset = row_offset + offset
            if replayed:
                self._record_reexecuted(length)
            try:
                values, attempts = self._invoke_vectorized(piece)
            except BaseException as exc:
                self._raise_retry_control(exc)
                if isinstance(exc, InvocationFailure) and self.retry_policy is not None:
                    # The policy bounds the original invocation, not every node
                    # of a new bisection tree after that budget is exhausted.
                    pieces.append(pa.nulls(length, type=field.type))
                    message = _format_exception(exc)
                    traceback = _format_traceback(exc)
                    errors.extend(
                        (row, message, traceback, exc.attempts)
                        for row in range(abs_offset, abs_offset + length)
                    )
                    return
                failure = exc
                attempts = exc.attempts if isinstance(exc, InvocationFailure) else 1
            else:
                values = self._materialize_batch_output(values)
                marker_output = self._resolve_marker_outcomes(
                    piece,
                    values,
                    attempts,
                    row_offset=abs_offset,
                    fail_fast=False,
                )
                if marker_output is not None:
                    marker_batch, marker_errors = marker_output
                    pieces.append(marker_batch.column(0))
                    errors.extend(marker_errors)
                    return
                if self.retry_policy is not None or self.blob_output is not None:
                    # Blob descriptors are allocated once per returned row in an apply.
                    for part, error in self._validated_output_parts(
                        values, abs_offset, length, attempts
                    ):
                        pieces.append(part)
                        if error is not None:
                            errors.append(error)
                    return
                try:
                    pieces.append(self._build_output_or_raise(values, length).column(0))
                    return
                except InvalidOutputError as exc:
                    if not exc.row_local:
                        raise
                    failure = exc
            if length == 0:
                raise (
                    failure
                    if isinstance(failure, InvalidOutputError)
                    else ExecutionError(_format_exception(failure), attempts=attempts)
                ) from failure
            if length == 1:
                pieces.append(pa.nulls(1, type=field.type))
                errors.append(
                    (
                        abs_offset,
                        _format_exception(failure),
                        _format_traceback(failure),
                        attempts,
                    )
                )
                return
            self._record_bisection(failure)
            half = length // 2
            bisect(offset, half, True)
            bisect(offset + half, length - half, True)

        bisect(0, batch.num_rows, initial_replayed)
        result = pa.RecordBatch.from_arrays(
            [pa.concat_arrays(pieces)], schema=self._output_schema_skipping(errors)
        )
        return result, errors

    def _exception_markers(self, values, expected_rows):
        """Split an explicit batch outcome into values and row markers."""
        values = _materialize_output(values)
        if not isinstance(values, (list, tuple)):
            return None
        markers = {}
        clean = None
        for row, value in enumerate(values):
            if not isinstance(value, BaseException):
                continue
            self._raise_marker_control(value)
            clean = list(values) if clean is None else clean
            clean[row] = None
            markers[row] = value
        if not markers:
            return None
        if len(values) != expected_rows:
            raise InvalidOutputError(
                f"returned {len(values)} rows, expected {expected_rows}"
            )
        return clean, markers

    def _prepare_marker_blob_values(self, clean, marker_rows, errors, attempts):
        if self.blob_output is None:
            return
        for row, value in enumerate(clean):
            if row in marker_rows:
                continue
            try:
                clean[row] = self._prepare_blob_value(value)
            except InvalidOutputError as exc:
                clean[row] = None
                errors.append(
                    (row, _format_exception(exc), _format_traceback(exc), attempts)
                )
                marker_rows.add(row)

    def _resolve_marker_outcomes(
        self,
        batch,
        values,
        attempts,
        *,
        row_offset,
        fail_fast,
    ):
        """Resolve returned exception markers without replaying successful rows."""
        outcome = self._exception_markers(values, batch.num_rows)
        if outcome is None:
            return None
        clean, markers = outcome
        marker_rows = set(markers)
        attempt_counts = [attempts] * batch.num_rows
        errors = []
        replacements = {}

        # A fail policy must not spend calls on unrelated markers after it
        # already knows that one marker cannot be retried.
        if fail_fast:
            for row, marker in sorted(markers.items()):
                error = _unwrapped_marker_error(marker)
                if (
                    self.retry_policy is None
                    or attempts >= self.retry_policy.max_attempts
                    or not self._retry_matches(error)
                ):
                    raise ExecutionError(
                        _format_exception(marker),
                        row=row_offset + row,
                        attempts=attempts,
                    ) from marker
                try:
                    self.retry_policy.bounded_retry_after(attempts, error)
                except InvocationFailure as failure:
                    raise ExecutionError(
                        _format_exception(error),
                        row=row_offset + row,
                        attempts=failure.attempts,
                    ) from error

        for row, marker in sorted(markers.items()):
            error = _unwrapped_marker_error(marker)
            if (
                self.retry_policy is not None
                and attempts < self.retry_policy.max_attempts
                and self._retry_matches(error)
            ):
                replacement, final_attempts, final_error = self._retry_marker_row(
                    batch,
                    row,
                    attempts,
                    error,
                )
                attempt_counts[row] = final_attempts
                if final_error is None:
                    replacements[row] = replacement
                    continue
                error = final_error
            errors.append(
                (
                    row,
                    _format_exception(error),
                    _format_traceback(error),
                    attempt_counts[row],
                )
            )
            if fail_fast:
                raise ExecutionError(
                    _format_exception(error),
                    row=row_offset + row,
                    attempts=attempt_counts[row],
                ) from error

        self._prepare_marker_blob_values(clean, marker_rows, errors, attempts)
        self._skip_invalid_rows(
            clean,
            self.output_schema.field(0),
            errors,
            attempt_counts,
            excluded_rows=marker_rows,
        )
        if fail_fast and errors:
            row, message, _, count = errors[0]
            raise ExecutionError(message, row=row_offset + row, attempts=count)

        base = self._build_output_skipping(
            clean,
            batch.num_rows,
            errors,
            extra_null_rows=marker_rows,
        ).column(0)
        array = _replace_rows(base, replacements)
        if fail_fast:
            return self._build_output(array, batch.num_rows)
        if not errors:
            return self._build_output(array, batch.num_rows), []
        field = self.output_schema.field(0)
        kept = [
            row for row in range(batch.num_rows) if row not in {e[0] for e in errors}
        ]
        _validate_arrow_nullability(
            array.take(pa.array(kept, type=pa.int64())),
            field,
            field.name,
        )
        translated = [
            (row_offset + row, message, traceback, count)
            for row, message, traceback, count in errors
        ]
        return (
            pa.RecordBatch.from_arrays(
                [array],
                schema=self._output_schema_skipping(translated),
            ),
            translated,
        )

    def _retry_marker_row(self, batch, row, attempts, initial_error):
        """Apply one row's remaining retry budget, preserving its own delay."""
        error = initial_error
        one_row = batch.take(pa.array([row], type=pa.int64()))

        def admitted_call():
            nonlocal attempts
            attempts += 1
            self._record_reexecuted(1)
            return self._invoke_vectorized_once(one_row)

        while (
            self.retry_policy is not None
            and attempts < self.retry_policy.max_attempts
            and self._retry_matches(error)
        ):
            try:
                self.retry_policy.wait_before_retry(
                    attempts,
                    error,
                    self.cancelled,
                )
            except InvocationFailure as failure:
                return None, failure.attempts, _unwrapped_marker_error(failure.error)
            if self.cancelled():
                raise InvocationCancelled("Function invocation cancelled")
            try:
                values = self._attempt(admitted_call)
            except _PartialVectorizedOutput as failure:
                self._raise_partial_output_controls(failure)
                return None, attempts, failure.error
            except BaseException as exc:
                self._raise_retry_control(exc)
                error = _unwrapped_marker_error(exc)
                continue
            values = self._materialize_batch_output(values)
            outcome = self._exception_markers(values, 1)
            if outcome is not None:
                _, markers = outcome
                error = _unwrapped_marker_error(markers[0])
                continue
            try:
                return self._build_output(values, 1).column(0), attempts, None
            except InvalidOutputError as exc:
                # Output validation is not a callable retry input.
                return None, attempts, exc
        return None, attempts, error

    def _materialize_batch_output(self, values):
        try:
            values = _materialize_output(values)
            if self.blob_output is not None and _is_numpy_ndarray(values):
                # Use the same per-row Blob preparation as other Python sequences.
                return list(values)
            return values
        except InvalidOutputError:
            raise
        except BaseException as exc:
            self._reraise_control(exc)
            raise ExecutionError(_format_exception(exc)) from exc

    async def _apply_async_rows(self, batch, skip, call_limit):
        call_limit = self.call_limit if call_limit is None else call_limit
        if type(call_limit) is not int or not 1 <= call_limit <= self.call_limit:
            raise InfrastructureError(
                "async Function batch call limit exceeds its session budget"
            )
        columns = [batch.column(name).to_pylist() for name in self.params]
        values = [None] * batch.num_rows
        attempt_counts = array("I", [0]) * batch.num_rows
        errors = []
        pending_rows = iter(range(batch.num_rows))
        stopping = False
        workers = []

        def batch_stopping():
            return stopping

        def stop_workers():
            nonlocal stopping
            if not stopping:
                stopping = True
                current = asyncio.current_task()
                for peer in workers:
                    if peer is not current:
                        peer.cancel()

        async def worker():
            try:
                while not stopping:
                    row = next(pending_rows, None)
                    if row is None:
                        return
                    value, attempts, error = await self._execute_async_row(
                        tuple(column[row] for column in columns),
                        row,
                        skip,
                        batch_stopping=batch_stopping,
                    )
                    values[row] = value
                    attempt_counts[row] = attempts
                    if error is not None:
                        errors.append(error)
            except BaseException:
                stop_workers()
                raise

        async with self._async_admission():
            workers.extend(
                asyncio.create_task(worker())
                for _ in range(min(batch.num_rows, call_limit))
            )
            completed = asyncio.gather(*workers)
            cancellation = asyncio.create_task(self._watch_cancellation())
            try:
                done, _ = await asyncio.wait(
                    (completed, cancellation), return_when=asyncio.FIRST_COMPLETED
                )
                if cancellation in done:
                    cancellation.result()
                await completed
            except asyncio.CancelledError as error:
                raise InvocationCancelled(
                    "async Function coroutine cancelled"
                ) from error
            finally:
                # A terminal gather result can arrive before its peers finish
                # cancelling. Drain each worker before returning the failure.
                stop_workers()
                cancellation.cancel()
                await asyncio.gather(
                    completed, *workers, cancellation, return_exceptions=True
                )
        errors.sort()
        return values, errors, attempt_counts

    async def _watch_cancellation(self):
        # A supervising runtime can provide an external cancellation flag.
        while not self.cancelled():  # noqa: ASYNC110
            await asyncio.sleep(CANCELLATION_POLL_SECONDS)
        raise InvocationCancelled("Function invocation cancelled")

    async def _execute_async_row(self, args, row, skip, *, batch_stopping):
        attempts = 1
        try:
            value, attempts = await self._invoke_async(
                args, legacy_retry=skip, batch_stopping=batch_stopping
            )
            if not skip:
                field = self.output_schema.field(0)
                _python_value_to_array(value, field, f"{field.name}[{row}]")
        except BaseException as error:
            self._raise_retry_control(error)
            if isinstance(error, InvocationFailure):
                attempts = error.attempts
            if skip:
                diagnostic = (
                    row,
                    _format_exception(error),
                    _format_traceback(error),
                    attempts,
                )
                return None, attempts, diagnostic
            if isinstance(error, InvalidOutputError):
                error.row = row
                raise
            raise ExecutionError(
                _format_exception(error), row=row, attempts=attempts
            ) from error
        return value, attempts, None

    def _async_admission(self):
        return nullcontext()

    async def _apply_attempt_async(self, args):
        return await self.call(*args)

    def _async_retry_limits(self, skip):
        if self.retry_policy is not None:
            attempts = self.retry_policy.max_attempts
            return attempts, (attempts - 1) * self.retry_policy.max_delay
        if skip:
            return (
                2,
                _TRANSIENT_RETRY_BASE_DELAY_SECONDS + _TRANSIENT_RETRY_JITTER_SECONDS,
            )
        return 1, 0.0

    async def _invoke_async(self, args, *, legacy_retry, batch_stopping):
        policy = self.retry_policy
        managed = isinstance(policy, ManagedRetryPolicy)
        attempts = 0
        maximum, _ = self._async_retry_limits(legacy_retry)
        try:
            for attempt in range(1, maximum + 1):
                if batch_stopping() or self.cancelled():
                    raise InvocationCancelled("Function invocation cancelled")
                attempts = attempt
                try:
                    return await self._apply_attempt_async(args), attempt
                except Exception as error:
                    # A peer may translate Task.cancel() into an ordinary
                    # cleanup error. The batch has already stopped in that case.
                    if batch_stopping() or (managed and self.cancelled()):
                        raise InvocationCancelled(
                            "Function invocation cancelled"
                        ) from error
                    self._raise_retry_control(error)
                    if policy is not None:
                        if attempt == maximum or not self._retry_matches(error):
                            raise InvocationFailure(error, attempt) from error
                        delay = policy.retry_delay(attempt, error)
                    else:
                        pattern = (
                            _matched_transient_pattern(error)
                            if attempt < maximum and not self._is_runtime_timeout(error)
                            else None
                        )
                        if pattern is None:
                            if attempt == 1:
                                raise
                            raise InvocationFailure(error, attempt) from error
                        if pattern == _TRANSIENT_MEMORY_PATTERN:
                            self._recover_memory()
                        delay = _TRANSIENT_RETRY_BASE_DELAY_SECONDS + random.uniform(
                            0, _TRANSIENT_RETRY_JITTER_SECONDS
                        )
                    await asyncio.sleep(delay)
        finally:
            self._record_retry(1, attempts)

    def _apply_skipping_rows(self, batch):
        errors = []
        columns = [batch.column(name).to_pylist() for name in self.params]
        values = []
        # Output validation happens in bulk; retain compact counts for any
        # successful call whose returned value later proves invalid.
        attempt_counts = array("I")
        with self._blob_prefetch_scope(columns, batch.num_rows) as prefetcher:
            for row in range(batch.num_rows):
                self._active_blob_row = row
                try:
                    with self._blob_row():
                        value, attempts = self._invoke(
                            lambda row=row: self.call(
                                *(column[row] for column in columns)
                            )
                        )
                        value = self._prepare_blob_value(value)
                except BaseException as exc:
                    self._raise_retry_control(exc)
                    value = None
                    attempts = exc.attempts if isinstance(exc, InvocationFailure) else 1
                    errors.append(
                        (row, _format_exception(exc), _format_traceback(exc), attempts)
                    )
                finally:
                    self._active_blob_row = None
                    if prefetcher is not None:
                        prefetcher.release_row(row)
                values.append(value)
                attempt_counts.append(attempts)
        return self._finish_skipping_rows(values, errors, attempt_counts)

    def _finish_skipping_rows(self, values, errors, attempt_counts):
        self._skip_invalid_rows(
            values, self.output_schema.field(0), errors, attempt_counts
        )
        if not errors:
            return self._build_output_or_raise(values, len(values)), errors
        return self._build_output_skipping(values, len(values), errors), errors

    def _validated_output_parts(self, values, offset, length, attempts):
        values = _materialize_output(values)
        if (
            self.blob_output is not None
            and length > 1
            and isinstance(values, (list, tuple))
            and len(values) == length
        ):
            # A sealed result can be consumed once. Validate each returned row
            # once instead of retrying a failed array conversion on its slices.
            for row, value in enumerate(values):
                yield from self._validated_output_parts(
                    [value], offset + row, 1, attempts
                )
            return
        try:
            output = self._build_output(values, length)
        except InvalidOutputError as exc:
            is_array_like = _is_numpy_ndarray(values) or _is_torch_tensor(values)
            if (
                length == 0
                or not exc.row_local
                or not (
                    isinstance(
                        values,
                        (pa.RecordBatch, pa.Array, pa.ChunkedArray, list, tuple),
                    )
                    or is_array_like
                )
            ):
                raise
            if length == 1:
                yield (
                    pa.nulls(1, type=self.output_schema.field(0).type),
                    (
                        offset,
                        _format_exception(exc),
                        _format_traceback(exc),
                        attempts,
                    ),
                )
                return
        except BaseException as exc:
            self._reraise_control(exc)
            raise ExecutionError(_format_exception(exc)) from exc
        else:
            yield output.column(0), None
            return
        # Isolate invalid returned values without executing the callable
        # again or changing the batch context of its successful results.
        half = length // 2
        if (
            isinstance(values, (list, tuple))
            or _is_numpy_ndarray(values)
            or _is_torch_tensor(values)
        ):
            left, right = values[:half], values[half:]
        else:
            left, right = values.slice(0, half), values.slice(half)
        yield from self._validated_output_parts(left, offset, half, attempts)
        yield from self._validated_output_parts(
            right, offset + half, length - half, attempts
        )

    def _skip_invalid_rows(
        self,
        values,
        field,
        errors,
        attempt_counts,
        excluded_rows=(),
    ):
        """Turn rows that violate the declared output into skip errors.
        A clean batch costs one array validation; only a batch that has a bad
        row is walked row by row to attribute it."""
        skipped = {row for row, *_ in errors}.union(excluded_rows)
        kept = [row for row in range(len(values)) if row not in skipped]
        if not kept:
            return
        try:
            _python_values_to_array([values[row] for row in kept], field, field.name)
        except InvalidOutputError as exc:
            if not exc.row_local:
                raise
        else:
            return
        for row in kept:
            try:
                _python_value_to_array(values[row], field, f"{field.name}[{row}]")
            except InvalidOutputError as exc:
                values[row] = None
                errors.append(
                    (
                        row,
                        _format_exception(exc),
                        _format_traceback(exc),
                        attempt_counts[row],
                    )
                )
        errors.sort()

    def _output_schema_skipping(self, errors):
        # A skipped row is null even for a non-nullable output; the executor
        # holds every other row to the declared contract.
        if not errors:
            return self.output_schema
        field = self.output_schema.field(0)
        return pa.schema([field.with_nullable(True)])

    def _build_output_skipping(
        self,
        values,
        expected_rows,
        errors,
        extra_null_rows=(),
    ):
        field = self.output_schema.field(0)
        skipped = {row for row, *_ in errors}.union(extra_null_rows)
        kept = [row for row in range(expected_rows) if row not in skipped]
        try:
            _python_values_to_array([values[row] for row in kept], field, field.name)
            array = pa.array(
                _with_declared_time_unit(values, pa.list_(field)), type=field.type
            )
        except InvalidOutputError:
            raise
        except BaseException as exc:
            self._reraise_control(exc)
            raise InvalidOutputError(
                f"cannot build declared Arrow type {field.type}: "
                f"{_format_exception(exc)}"
            ) from exc
        if len(array) != expected_rows:
            raise InvalidOutputError(
                f"returned {len(array)} rows, expected {expected_rows}"
            )
        _validate_arrow_nullability(
            array.take(pa.array(kept, type=pa.int64())), field, field.name
        )
        return pa.RecordBatch.from_arrays(
            [array],
            schema=self._output_schema_skipping(skipped),
        )

    def _invoke_vectorized(self, batch, *, skip_oom_retry=False):
        return self._invoke(
            lambda: self._invoke_vectorized_once(batch),
            retry_rows=batch.num_rows,
            skip_oom_retry=skip_oom_retry,
        )

    def _invoke_vectorized_once(self, batch):
        if self.mode == MODE_RECORD_BATCH:
            values = self.call(batch)
        else:
            values = self.call(*(batch.column(name) for name in self.params))
        if isinstance(self.retry_policy, ManagedRetryPolicy):
            return _materialize_output(values, stop_on_partial_error=True)
        return values

    def _invoke(self, call, legacy_retry=True, retry_rows=1, *, skip_oom_retry=False):
        attempts = 0

        def counted_call():
            nonlocal attempts
            attempts += 1
            return call()

        def admitted_call():
            return self._attempt(counted_call)

        skip_oom = skip_oom_retry or (retry_rows > 1 and self.side_effects == "none")

        def should_retry(error):
            return not (skip_oom and self._is_oom(error))

        try:
            if self.retry_policy is not None:
                value = self._invoke_with_retry(admitted_call, should_retry)
            elif legacy_retry:
                value = _retry_transient(
                    admitted_call,
                    handle_error=self._reraise_control,
                    should_retry=should_retry,
                    recover_memory=self._recover_memory,
                )
            else:
                value = admitted_call()
            return value, attempts
        finally:
            self._record_retry(retry_rows, attempts)

    def _invoke_with_retry(self, call, should_retry):
        policy = self.retry_policy
        for attempt in range(1, policy.max_attempts + 1):
            if self.cancelled():
                raise InvocationCancelled("Function invocation cancelled")
            try:
                return call()
            except _PartialVectorizedOutput as failure:
                error = failure.error
                self._raise_partial_output_controls(failure)
                if not should_retry(error):
                    # Keep the original chain intact for CUDA recovery.
                    raise
                raise InvocationFailure(error, attempt) from error
            except Exception as error:
                self._raise_retry_control(error)
                if not should_retry(error):
                    raise
                if attempt == policy.max_attempts or not self._retry_matches(error):
                    raise InvocationFailure(error, attempt) from error
                policy.wait_before_retry(attempt, error, self.cancelled)

    def _retry_matches(self, error):
        if self._is_runtime_timeout(error) or (
            isinstance(self.retry_policy, ManagedRetryPolicy) and self._is_oom(error)
        ):
            return False
        return self.retry_policy.matches(error)

    def _raise_marker_control(self, marker):
        self._raise_retry_control(marker)
        if not isinstance(marker, Exception):
            raise marker

    def _raise_partial_output_controls(self, failure):
        for marker in failure.markers:
            self._raise_marker_control(marker)
        self._raise_retry_control(failure.error)

    def _raise_retry_control(self, error):
        if not isinstance(self.retry_policy, ManagedRetryPolicy):
            self._reraise_control(error)
            return

        # A raw asyncio cancellation can also appear only in a traceback,
        # for example after timeout translation or TaskGroup cleanup.
        pending = [(error, True)]
        seen = set()
        while pending:
            cause, outcome = pending.pop()
            key = id(cause), outcome
            if not isinstance(cause, BaseException) or key in seen:
                continue
            seen.add(key)
            if outcome or not isinstance(cause, asyncio.CancelledError):
                self._reraise_control(cause)
            if isinstance(cause, MemoryError):
                raise cause

            pending.extend(
                (
                    (BaseException.__context__.__get__(cause), False),
                    (BaseException.__cause__.__get__(cause), False),
                )
            )
            if isinstance(cause, InvocationFailure):
                pending.append((cause.error, outcome))
            if isinstance(cause, _BASE_EXCEPTION_GROUP):
                members = _BASE_EXCEPTION_GROUP.exceptions.__get__(cause)
                pending.extend((member, outcome) for member in reversed(members))

    @staticmethod
    def _is_runtime_timeout(error):
        return False

    @staticmethod
    def _is_oom(error):
        return False

    @staticmethod
    def _recover_memory(error=None):
        pass

    @staticmethod
    def _attempt(call):
        return call()

    def _attempt_table(self, call):
        """Yield the rows of one table call, each advancement an `_attempt`.

        A runtime that admits once per call overrides this, and must still
        supervise every advancement.
        """
        rows = None

        def advance():
            nonlocal rows
            if rows is None:
                rows = iter(call())
            return next(rows, _TABLE_END)

        while True:
            if self.cancelled():
                raise InvocationCancelled("Function invocation cancelled")
            if (value := self._attempt(advance)) is _TABLE_END:
                return
            yield value

    @staticmethod
    def _reraise_control(error):
        _reraise_control(error)

    def _build_output_or_raise(self, values, expected_rows):
        try:
            return self._build_output(values, expected_rows)
        except InvalidOutputError:
            raise
        except BaseException as exc:
            self._reraise_control(exc)
            raise ExecutionError(_format_exception(exc)) from exc

    def _blob_array(self, array, output_field):
        if array.type.equals(output_field.type, check_metadata=True):
            return array
        field = self.registered_output_field
        try:
            array.validate(full=True)
            array = _normalize_arrow_output(array, field)
            _validate_arrow_nullability(array, field, field.name)
            return self.blob_output.rewrite_value_array(array, field)
        except (pa.ArrowException, ValueError) as exc:
            raise InvalidOutputError(str(exc)) from exc

    def _prepare_batch_blob_output(self, values, expected_field):
        if self.blob_output is None or self.mode == MODE_ROWS:
            return values
        if isinstance(values, pa.RecordBatch) and values.num_columns == 1:
            return self._blob_array(values.column(0), expected_field)
        if isinstance(values, pa.ChunkedArray):
            return pa.chunked_array(
                [self._blob_array(chunk, expected_field) for chunk in values.chunks],
                type=expected_field.type,
            )
        if isinstance(values, pa.Array):
            return self._blob_array(values, expected_field)
        if isinstance(values, (tuple, list)):
            return [self._prepare_blob_value(value) for value in values]
        return values

    @staticmethod
    def _output_row_count(values):
        if isinstance(values, pa.RecordBatch):
            return values.num_rows
        if isinstance(values, (pa.Array, pa.ChunkedArray, list, tuple)):
            return len(values)
        if _is_numpy_ndarray(values):
            return values.shape[0] if values.ndim >= 1 else None
        if _is_torch_tensor(values):
            shape = getattr(values, "shape", None)
            return shape[0] if shape is not None and len(shape) >= 1 else None
        return None

    def _build_output(self, values, expected_rows):
        expected_field = self.output_schema.field(0)
        values = _materialize_output(values)
        actual_rows = self._output_row_count(values)
        if actual_rows is not None and actual_rows != expected_rows:
            raise InvalidOutputError(
                f"returned {actual_rows} rows, expected {expected_rows}"
            )
        values = self._prepare_batch_blob_output(values, expected_field)
        if isinstance(values, pa.RecordBatch):
            result = values
            if not result.schema.equals(self.output_schema, check_metadata=True):
                if (
                    len(result.schema) != 1
                    or result.schema.metadata != self.output_schema.metadata
                    or not _same_arrow_field(result.schema.field(0), expected_field)
                ):
                    raise InvalidOutputError(
                        f"returned RecordBatch schema {result.schema} does not match "
                        f"declared schema {self.output_schema}"
                    )
                result = pa.RecordBatch.from_arrays(
                    [_normalize_arrow_output(result.column(0), expected_field)],
                    schema=self.output_schema,
                )
        else:
            if isinstance(values, pa.ChunkedArray):
                try:
                    values = values.combine_chunks()
                except pa.ArrowInvalid as exc:
                    raise _output_overflow(values, expected_field) from exc
            if isinstance(values, pa.Array):
                array = _normalize_arrow_output(values, expected_field)
            else:
                array = _python_values_to_array(
                    values, expected_field, expected_field.name
                )
            result = pa.RecordBatch.from_arrays([array], schema=self.output_schema)

        if result.num_rows != expected_rows:
            raise InvalidOutputError(
                f"returned {result.num_rows} rows, expected {expected_rows}"
            )
        _validate_arrow_nullability(
            result.column(0), expected_field, expected_field.name
        )
        return result


class SourceFunction:
    """The callable lifecycle used by a packaged Function."""

    ERROR_CLASSIFICATION_VERSION = 1

    def __init__(
        self,
        entry,
        initialization,
        input_schema,
        output_schema,
        *,
        error_policy,
        execution_mode=MODE_AUTO,
        retry_policy=None,
        error_classification=None,
        side_effects="none",
        call_limit=DEFAULT_ASYNC_CALL_LIMIT,
        adapter=Udf,
    ):
        if error_policy not in ("fail", "skip"):
            raise InitializationError("Function error policy must be 'fail' or 'skip'")
        if retry_policy is not None and side_effects != "none":
            raise InitializationError(
                "retry_policy requires a Function without external side effects"
            )
        self.error_policy = error_policy
        values = initialization.to_pylist()[0]
        if inspect.isclass(entry):
            if any(value is None for value in values.values()):
                # The binding schema comes from __init__, even if the class
                # signature describes __new__ or a metaclass instead.
                parameters = inspect.signature(entry.__init__).parameters
                values = {
                    name: value
                    for name, value in values.items()
                    if value is not None
                    or name not in parameters
                    or parameters[name].default is inspect.Parameter.empty
                }
        elif values:
            raise InitializationError(
                "a function entrypoint takes no initialization values"
            )
        classification = (
            {"error_classification": error_classification}
            if error_classification is not None
            else {}
        )
        self.function = adapter(
            entry,
            input_schema,
            output_schema,
            execution_mode,
            retry_policy=retry_policy,
            initialization=values,
            side_effects=side_effects,
            call_limit=call_limit,
            **classification,
        )

    def apply(self, batch, *, async_call_limit=None):
        if self.error_policy == "skip":
            return self.function.apply_skipping(
                batch, async_call_limit=async_call_limit
            )
        return self.function.apply(batch, async_call_limit=async_call_limit), ()

    def close(self):
        self.function.close()

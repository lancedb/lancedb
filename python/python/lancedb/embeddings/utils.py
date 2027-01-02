# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import functools
import math
import os
import random
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import weakref
import logging
from functools import wraps
from typing import Callable, List, Optional, Union
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ..dependencies import _check_for_pandas, pandas as pd
from ..util import attempt_import_or_raise


def create_import_stub(module_name: str, package_name: str = None):
    """
    Create a stub module that allows class definition but fails when used.
    This allows modules to be imported for doctest collection even when
    optional dependencies are not available.

    Parameters
    ----------
    module_name : str
        The name of the module to create a stub for
    package_name : str, optional
        The package name to suggest in the error message

    Returns
    -------
    object
        A stub object that can be used in place of the module
    """

    class _ImportStub:
        def __getattr__(self, name):
            return _ImportStub  # Return stub for chained access like nn.Module

        def __call__(self, *args, **kwargs):
            pkg = package_name or module_name
            raise ImportError(f"You need to install {pkg} to use this functionality")

    return _ImportStub()


# ruff: noqa: PERF203
def retry(tries=10, delay=1, max_delay=30, backoff=3, jitter=1):
    def wrapper(fn):
        @wraps(fn)
        def wrapped(*args, **kwargs):
            for i in range(tries):
                try:
                    return fn(*args, **kwargs)
                except Exception:
                    if i + 1 == tries:
                        raise
                    else:
                        sleep = min(delay * (backoff**i) + jitter, max_delay)
                        time.sleep(sleep)

        return wrapped

    return wrapper


DATA = Union[pa.Table, "pd.DataFrame"]
TEXT = Union[str, List[str], pa.Array, pa.ChunkedArray, np.ndarray]
IMAGES = Union[
    str, bytes, List[str], List[bytes], pa.Array, pa.ChunkedArray, np.ndarray
]
AUDIO = Union[str, bytes, List[str], List[bytes], pa.Array, pa.ChunkedArray, np.ndarray]


# Arrow types of text or image columns, as prefixes that include the view types.
_ARROW_OBJECT_TYPES = (
    "binary",
    "large_binary",
    "fixed_size_binary",
    "string",
    "large_string",
    "null",
)


def _series_to_list(values, *, only_if_missing: bool = False):
    """
    A pandas Series as a list, so rows are read by position, not by label.
    Missing values become None in a Series of strings, bytes or objects. Other
    types, such as numbers and dates, keep them.

    Any other input is returned as it is. With `only_if_missing`, so is a Series
    that has no value to replace.
    """
    if not (_check_for_pandas(values) and isinstance(values, pd.Series)):
        return values
    dtype = getattr(values.dtype, "categories", values).dtype
    arrow_type = getattr(dtype, "pyarrow_dtype", None)
    if arrow_type is None:
        has_objects = pd.api.types.is_string_dtype(dtype)
    else:
        # On pandas 1.5, `is_string_dtype` is true for Arrow decimals and lists too.
        if pa.types.is_dictionary(arrow_type):
            arrow_type = arrow_type.value_type
        has_objects = str(arrow_type).startswith(_ARROW_OBJECT_TYPES)
    if has_objects:
        missing = values.isna()
        if missing.any():
            return [None if null else value for value, null in zip(values, missing)]
    return values if only_if_missing else list(values)


_FLOAT32_MAX = float(np.finfo(np.float32).max)


def _is_float32_coordinate(value: object) -> bool:
    # Compare before casting so oversized JSON integers cannot overflow.
    return type(value) in (int, float) and -_FLOAT32_MAX <= value <= _FLOAT32_MAX


def _outside_float32_range(values: np.ndarray) -> bool:
    # Comparing float16 to the float32 limit can overflow the bound itself.
    if values.dtype.kind != "f" or values.dtype.itemsize <= 4:
        return False
    return bool(np.any(values > _FLOAT32_MAX) or np.any(values < -_FLOAT32_MAX))


def _validated_embedding_rows(result: np.ndarray, count: int, provider: str) -> list:
    if (
        not isinstance(result, np.ndarray)
        or np.ma.is_masked(result)
        or result.ndim != 2
        or result.shape[0] != count
        or result.shape[1] == 0
        or result.dtype.kind not in ("i", "u", "f")
    ):
        raise ValueError(
            f"{provider} returned invalid embeddings for {count} "
            "texts; "
            "expected a numeric matrix with one non-empty row per text"
        )
    if not np.isfinite(result).all():
        raise ValueError(f"{provider} returned non-finite embedding values")
    if _outside_float32_range(result):
        raise ValueError(f"{provider} returned embeddings outside the float32 range")
    return result.tolist()


class RateLimiter:
    def __init__(self, max_calls: int = 1, period: float = 1.0):
        if isinstance(period, (bool, np.bool_)) or not math.isfinite(period):
            raise ValueError(
                "period must be a finite number, not bool, NaN, or infinity"
            )
        if isinstance(max_calls, (bool, np.bool_)) or not math.isfinite(max_calls):
            raise ValueError(
                "max_calls must be a finite number, not bool, NaN, or infinity"
            )
        self.period = period
        self.max_calls = max(1, min(sys.maxsize, math.floor(max_calls)))

        self._last_reset = time.monotonic()
        self._num_calls = 0
        self._lock = threading.RLock()

    def _check_sleep(self) -> float:
        if isinstance(self.period, (bool, np.bool_)) or not math.isfinite(self.period):
            raise ValueError(
                "period must be a finite number, not bool, NaN, or infinity"
            )
        current_time = time.monotonic()
        period_remaining = (self._last_reset + self.period) - current_time

        # If the time window has elapsed then reset.
        if period_remaining <= 0:
            self._num_calls = 0
            self._last_reset = current_time

        if self._num_calls >= self.max_calls:
            return period_remaining

        self._num_calls += 1
        return 0.0

    def __call__(self, func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            with self._lock:
                while True:
                    sleep_time = self._check_sleep()
                    if sleep_time <= 0:
                        break
                    time.sleep(sleep_time)
            return func(*args, **kwargs)

        return wrapper


class FunctionWrapper:
    """
    A wrapper for embedding functions that adds rate limiting, retries, and batching.
    """

    def __init__(self, func: Callable):
        self.func = func
        self.rate_limiter_kwargs = {}
        self.retry_kwargs = {}
        self._batch_size = None
        self._progress = False

    @staticmethod
    def _batch_to_list(batch):
        if hasattr(batch, "tolist"):
            return batch.tolist()
        if hasattr(batch, "to_pylist"):
            return batch.to_pylist()
        return list(batch)

    def __call__(self, text):
        # Get the embedding with retry
        def call_batch(c):
            return self.func(self._batch_to_list(c))

        embed_func = call_batch
        # Limit inside the retry, so that each attempt counts as a call.
        if self.rate_limiter_kwargs:
            if "_limiter" not in self.__dict__:
                self.__dict__.setdefault(
                    "_limiter", RateLimiter(**self.rate_limiter_kwargs)
                )
            embed_func = self._limiter(embed_func)
        if self.retry_kwargs:
            embed_func = retry(**self.retry_kwargs)(embed_func)
        batches = self.to_batches(text)
        embeds = [emb for c in batches for emb in embed_func(c)]
        return embeds

    def __repr__(self):
        return f"EmbeddingFunction(func={self.func})"

    def __getstate__(self):
        # The lock and monotonic clock window belong to this process.
        state = self.__dict__.copy()
        state.pop("_limiter", None)
        return state

    def rate_limit(self, max_calls=0.9, period=1.0):
        self.__dict__.pop("_limiter", None)
        self.rate_limiter_kwargs = dict(max_calls=max_calls, period=period)
        return self

    def retry(self, tries=10, delay=1, max_delay=30, backoff=3, jitter=1):
        self.retry_kwargs = dict(
            tries=tries,
            delay=delay,
            max_delay=max_delay,
            backoff=backoff,
            jitter=jitter,
        )
        return self

    def batch_size(self, batch_size):
        if batch_size is not None and (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, (int, np.integer))
            or batch_size <= 0
        ):
            raise ValueError("batch_size must be a positive integer")
        self._batch_size = int(batch_size) if batch_size is not None else None
        return self

    def show_progress(self):
        self._progress = True
        return self

    def to_batches(self, arr):
        length = len(arr)
        if not length:
            return
        batch_size = self._batch_size or length
        # A pandas Series with a float index slices by label without iloc.
        arr = getattr(arr, "iloc", arr)

        def _chunker(arr):
            for start_i in range(0, length, batch_size):
                yield arr[start_i : start_i + batch_size]

        if self._progress:
            from tqdm.auto import tqdm

            yield from tqdm(_chunker(arr), total=math.ceil(length / batch_size))
        else:
            yield from _chunker(arr)


def weak_lru(maxsize=128):
    """
    LRU cache for methods that keeps only a weak reference to the instance.

    Each live instance gets its own cache of up to ``maxsize`` results, so
    different instances never evict each other's entries. Instances that compare
    equal share one cache. A cache is dropped when the last instance sharing
    it is garbage collected, so memory usage stays bounded. Concurrent calls
    sharing a cache serialize so a missed value is computed once, while
    distinct caches compute in parallel.

    Parameters
    ----------
    maxsize : int, default 128
        The maximum number of results to cache for each instance.

    Returns
    -------
    Callable
        A decorator that can be applied to a method.

    Examples
    --------
    >>> class Foo:
    ...     @weak_lru()
    ...     def bar(self, x):
    ...         return x
    >>> foo = Foo()
    >>> foo.bar(1)
    1
    >>> foo.bar(2)
    2
    >>> foo.bar(1)
    1
    """

    def wrapper(func):
        # Buckets keep unequal objects with colliding hashes in separate groups.
        groups = {}
        lock = threading.RLock()

        class InstanceKey:
            # Each group has a separate LRU. Its instance key must stay equal
            # even after the caller that first populated an entry is collected.
            def __init__(self, instance):
                self.ref = weakref.ref(instance)

            def __hash__(self):
                return 0

            def __eq__(self, other):
                return isinstance(other, InstanceKey)

        class CacheGroup:
            def __init__(self):
                self.members = {}
                # Serialize concurrent misses within this group without blocking
                # other groups or recursive calls on the same thread.
                self.lock = threading.RLock()

                @functools.lru_cache(maxsize)
                def cached(key, *a, **kw):
                    return func(key.ref(), *a, **kw)

                self.cache = cached

            def matches(self, instance):
                # Compare live members by value; weak references are tracked
                # by identity so equal instances can have separate lifetimes.
                return any(
                    (other := ref()) is not None
                    and (other is instance or other == instance)
                    for ref in tuple(self.members.values())
                )

            def add(self, instance, instance_hash):
                identity = id(instance)
                if identity in self.members:
                    return

                def remove(ref):
                    with lock:
                        if self.members.get(identity) is ref:
                            del self.members[identity]
                            if not self.members:
                                bucket = groups[instance_hash]
                                bucket.remove(self)
                                if not bucket:
                                    del groups[instance_hash]

                self.members[identity] = weakref.ref(instance, remove)

        @functools.wraps(func)
        def inner(self, *args, **kwargs):
            instance_hash = hash(self)
            with lock:
                for group in tuple(groups.get(instance_hash, ())):
                    if group.matches(self):
                        break
                else:
                    group = CacheGroup()
                # A weakref callback may empty a bucket during lookup.
                bucket = groups.setdefault(instance_hash, [])
                if group not in bucket:
                    bucket.append(group)
                group.add(self, instance_hash)
            with group.lock:
                return group.cache(InstanceKey(self), *args, **kwargs)

        return inner

    return wrapper


class RetryStopped(Exception):
    """Raised instead of retrying once the `stop` event of the retry loop is set."""


def _wait_for_retry(delay: float, stop: threading.Event | None) -> None:
    if stop is None:
        time.sleep(delay)
    else:
        stop.wait(delay)


def retry_with_exponential_backoff(
    func,
    initial_delay: float = 1,
    exponential_base: float = 2,
    jitter: bool = True,
    max_retries: int = 7,
    max_delay: float = 60,
    *,
    do_not_retry: Callable[[Exception], bool] | None = None,
    stop: threading.Event | None = None,
):
    """Retry a function with exponential backoff.

    Only errors that may succeed when repeated are retried. Errors that carry an
    HTTP status code are retried when the status is 408, 409, 429 or >= 500; any
    other 4xx status (for example 400, 401, 403, 404 or 422) is a permanent failure
    that is raised immediately. Errors without a recognisable status code (for
    example connection errors, timeouts, or exceptions raised by a custom embedding
    function) are retried.

    The delay before the n-th retry is ``initial_delay * exponential_base ** n``,
    never more than ``max_delay``. With ``jitter`` enabled, a random amount of up to
    half of that delay is removed ("equal jitter"), so the actual wait is always in
    the range ``[delay / 2, delay]``.

    Args:
        func (function): The function to be retried.
        initial_delay (float): Initial delay in seconds (default is 1).
        exponential_base (float): The base for exponential backoff (default is 2).
        jitter (bool): Whether to add jitter to the delay (default is True).
        max_retries (int): Maximum number of retries (default is 7).
        max_delay (float): Maximum delay between two attempts, in seconds
            (default is 60).
        do_not_retry: Optional predicate for additional permanent failures.
        stop: Optional event that interrupts backoff and cancels remaining retries.
            Once it is set, `RetryStopped` is raised instead of trying again.

    Returns:
        function: The decorated function.
    """

    if isinstance(max_retries, (bool, np.bool_)):
        raise ValueError("max_retries must be an integer, not bool")

    def wrapper(*args, **kwargs):
        num_retries = 0
        delay = initial_delay

        # Loop until a successful response or max_retries is hit or an exception
        # is raised
        while True:
            try:
                return func(*args, **kwargs)

            # Errors are retried unless they are known to be permanent (see
            # `_is_non_retryable_error`). Custom embedding functions can raise
            # arbitrary exceptions, so unknown errors are assumed to be transient.
            except Exception as e:  # noqa: PERF203
                # Don't retry permanent failures (e.g., OpenAI 401 or 404). They
                # won't be fixed by retrying and would only delay the real error.
                if _is_non_retryable_error(e) or (
                    do_not_retry is not None and do_not_retry(e)
                ):
                    raise

                num_retries += 1

                if num_retries > max_retries:
                    raise

                delay = min(delay * exponential_base, max_delay)
                sleep_for = delay
                if jitter:
                    sleep_for = delay / 2 + random.random() * delay / 2
                logging.warning(
                    "Error occurred: %s \n Retrying in %s seconds (retry %s of %s) \n",
                    e,
                    sleep_for,
                    num_retries,
                    max_retries,
                )
                _wait_for_retry(sleep_for, stop)
                if stop is not None and stop.is_set():
                    raise RetryStopped from e

    return wrapper


# HTTP statuses in the 4xx range that are worth retrying: request timeout,
# conflict (the OpenAI SDK treats it as transient) and rate limiting.
_RETRYABLE_CLIENT_STATUSES = (408, 409, 429)

# AWS error codes that are reported with a 4xx status but are transient.
_RETRYABLE_AWS_ERROR_CODES = (
    "Throttl",
    "TooManyRequests",
    "RequestLimitExceeded",
    "ProvisionedThroughputExceeded",
    "ModelNotReady",
    "ModelTimeout",
)


def _get_http_status(error: Exception):
    """Best-effort extraction of an HTTP status code from an exception.

    Provider SDKs expose it in different ways: ``status_code`` (openai, cohere),
    ``http_status`` (voyageai), ``response.status_code`` (requests, httpx),
    ``code`` (google-api-core, urllib) or ``response["ResponseMetadata"]``
    (botocore). Returns None if no status can be found.
    """
    candidates = [
        getattr(error, "status_code", None),
        getattr(error, "http_status", None),
    ]
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        metadata = response.get("ResponseMetadata")
        if isinstance(metadata, dict):
            candidates.append(metadata.get("HTTPStatusCode"))
    else:
        candidates.append(getattr(response, "status_code", None))
    candidates.append(getattr(error, "code", None))

    for status in candidates:
        if isinstance(status, int) and not isinstance(status, bool):
            if 100 <= status <= 599:
                return status
    return None


def _is_non_retryable_error(error: Exception) -> bool:
    """Check if an error should not be retried.

    Authentication errors, missing dependencies, invalid embedding configuration,
    image download policy failures, and HTTP client errors other than 408, 409 and
    429 are generally permanent. Unknown errors are treated as retryable.

    Args:
        error: The exception to check

    Returns:
        True if the error should not be retried, False otherwise
    """
    from .base import UntrustedEmbeddingConfigError

    if isinstance(error, UntrustedEmbeddingConfigError):
        return True

    # Check for OpenAI authentication errors
    error_type = type(error).__name__
    if error_type == "AuthenticationError":
        return True

    # Missing configuration/dependencies and image download policy failures will
    # fail the same way on every attempt.
    if isinstance(
        error, (MissingEmbeddingConfigError, ImportError, _ImageDownloadError)
    ):
        return True

    status = _get_http_status(error)
    if status is None or not 400 <= status < 500:
        return False
    if status in _RETRYABLE_CLIENT_STATUSES:
        return False

    # AWS reports throttling with a 400 status; the error code tells them apart.
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        details = response.get("Error")
        if isinstance(details, dict) and str(details.get("Code", "")).startswith(
            _RETRYABLE_AWS_ERROR_CODES
        ):
            return False

    return True


def _file_uri_to_path(parsed: urllib.parse.ParseResult) -> str:
    """Decode the local path or retain the authority of a Windows UNC path."""
    path = parsed.path
    if parsed.netloc and parsed.netloc.lower() != "localhost":
        if os.name != "nt":
            raise ValueError("file URI authority must be localhost on POSIX")
        path = f"//{parsed.netloc}{path}"
    return urllib.request.url2pathname(path)


_DEFAULT_IMAGE_DOWNLOAD_TIMEOUT = 10.0
_DEFAULT_IMAGE_DOWNLOAD_MAX_BYTES = 50 * 1024 * 1024


class _ImageDownloadError(ValueError):
    """A permanent failure to fetch an image under the configured policy."""


def _validate_image_url(url: str):
    if urllib.parse.urlsplit(url).scheme not in ("http", "https"):
        raise _ImageDownloadError("Image downloads only support http and https URLs")


class _HTTPOnlyRedirectHandler(urllib.request.HTTPRedirectHandler):
    def http_error_302(self, req, fp, code, msg, headers):
        # urllib normally drains redirect bodies before following them. Close
        # the response before processing the location so its read returns no data.
        fp.close()
        return super().http_error_302(req, fp, code, msg, headers)

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        _validate_image_url(newurl)
        redirect = super().redirect_request(req, fp, code, msg, headers, newurl)
        # The next hop selects its own proxy and credentials.
        redirect.remove_header("Proxy-authorization")
        return redirect


def url_retrieve(
    url: str,
    *,
    timeout: float = _DEFAULT_IMAGE_DOWNLOAD_TIMEOUT,
    max_bytes: int = _DEFAULT_IMAGE_DOWNLOAD_MAX_BYTES,
) -> bytes:
    """
    Download an HTTP(S) image with bounded reads, including after redirects.

    HTTPS verification honors ``REQUESTS_CA_BUNDLE``, falling back to
    ``CURL_CA_BUNDLE``, for a CA file or directory. Without either variable,
    Python's default certificate trust settings apply. Redirect cookies follow
    the cookie jar's domain, path, and secure rules and are discarded after
    each download.

    Parameters
    ----------
    url: str
        URL to download from
    timeout: float, default 10
        Positive, finite connect and read inactivity timeout in seconds.
    max_bytes: int, default 52428800
        Maximum response size in bytes (50 MiB). The response is read in chunks
        and rejected with ValueError if it exceeds this limit, even when its
        Content-Length header is missing or incorrect.

    Returns
    -------
    bytes
        The downloaded response body.
    """
    _validate_image_url(url)
    if isinstance(timeout, bool) or not math.isfinite(timeout) or timeout <= 0:
        raise _ImageDownloadError("Image download timeout must be positive and finite")
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes <= 0:
        raise _ImageDownloadError("Image download max_bytes must be a positive integer")

    # Match ColPali's requests.get transport settings without requiring Requests
    # for the other image providers. Each call gets its own redirect cookie jar.
    handlers: List[urllib.request.BaseHandler] = [
        _HTTPOnlyRedirectHandler(),
        urllib.request.HTTPCookieProcessor(),
    ]
    ca_bundle = os.environ.get("REQUESTS_CA_BUNDLE") or os.environ.get("CURL_CA_BUNDLE")
    if ca_bundle:
        ca_directory = os.path.isdir(ca_bundle)
        context = ssl.create_default_context(
            cafile=None if ca_directory else ca_bundle,
            capath=ca_bundle if ca_directory else None,
        )
        handlers.append(urllib.request.HTTPSHandler(context=context))
    opener = urllib.request.build_opener(*handlers)
    try:
        with opener.open(url, timeout=timeout) as conn:
            try:
                content_length = int(conn.headers.get("Content-Length", ""))
            except ValueError:
                content_length = None
            if content_length is not None and content_length > max_bytes:
                raise _ImageDownloadError(
                    f"Image download exceeds maximum size of {max_bytes} bytes"
                )
            data = bytearray()
            while True:
                chunk = conn.read(min(64 * 1024, max_bytes + 1 - len(data)))
                if not chunk:
                    return bytes(data)
                data.extend(chunk)
                if len(data) > max_bytes:
                    raise _ImageDownloadError(
                        f"Image download exceeds maximum size of {max_bytes} bytes"
                    )
    except urllib.error.HTTPError as err:
        err.close()
        if 300 <= err.code < 400:
            raise _ImageDownloadError(
                "Could not follow image download redirect"
            ) from err
        # Preserve the HTTP status for the embedding retry policy.
        raise
    except (socket.gaierror, urllib.error.URLError, TimeoutError) as err:
        raise ConnectionError("Could not download image") from err


class MissingEmbeddingConfigError(ValueError):
    """Raised when a required embedding provider setting is missing."""


class MissingApiKeyError(MissingEmbeddingConfigError):
    """Raised when an embedding provider's API key is not set."""


def api_key_not_found_help(provider):
    logging.error("Could not find API key for %s", provider)
    raise MissingApiKeyError(
        f"Please set the {provider.upper()}_API_KEY environment variable."
    )


def _is_arrow_binary_type(arrow_type: pa.DataType) -> bool:
    return (
        pa.types.is_binary(arrow_type)
        or pa.types.is_large_binary(arrow_type)
        or pa.types.is_fixed_size_binary(arrow_type)
    )


def _arrow_binary_valid_indices(
    inputs: Union[pa.Array, pa.ChunkedArray], *, skip_empty: bool = False
) -> Optional[List[int]]:
    if skip_empty and not pa.types.is_fixed_size_binary(inputs.type):
        # fill_null(..., False) avoids pc.all ignoring nulls and returning True.
        non_empty = pc.fill_null(pc.greater(pc.binary_length(inputs), 0), False)
        if bool(pc.all(non_empty).as_py()):
            return None
        return np.flatnonzero(non_empty.to_numpy(zero_copy_only=False)).tolist()
    if skip_empty and inputs.type.byte_width == 0:
        return []
    if inputs.null_count == 0:
        return None
    return np.flatnonzero(pc.is_valid(inputs).to_numpy(zero_copy_only=False)).tolist()


def _take_arrow_binary_slice(
    inputs: Union[pa.Array, pa.ChunkedArray],
    present: Optional[List[int]],
    start: int,
    stop: int,
) -> List[bytes]:
    if present is None:
        return inputs.slice(start, stop - start).to_pylist()
    return [inputs[present[i]].as_py() for i in range(start, stop)]


def is_flash_attn_2_available():
    try:
        attempt_import_or_raise("flash_attn", "flash_attn")

        return True
    except ImportError:
        return False

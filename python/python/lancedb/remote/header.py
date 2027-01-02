# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Header providers for LanceDB Enterprise connections.

This module provides a flexible header management framework for LanceDB remote
connections, allowing users to implement custom header strategies for
authentication, request tracking, custom metadata, or any other header-based
requirements.

The module includes the HeaderProvider abstract base class and example implementations
(StaticHeaderProvider and OAuthProvider) that demonstrate common patterns.

The HeaderProvider interface is designed to be called before each request to the remote
server, enabling dynamic header scenarios where values may need to be
refreshed, rotated, or computed on-demand.
"""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import Dict, Optional, Callable, Any
import math
import numbers
import time
import threading

import numpy as np


def _as_finite_float(
    value: object, message: str, *, allow_string: bool = False
) -> float:
    # NumPy registers timedelta64 as an integer, but it is not a plain number.
    if isinstance(value, (bool, np.timedelta64)) or not isinstance(
        value, (numbers.Real, str)
    ):
        raise ValueError(message)
    if isinstance(value, str) and not allow_string:
        raise ValueError(message)
    try:
        numeric = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(message) from None
    if not math.isfinite(numeric):
        raise ValueError(message)
    return numeric


def _token_expiry_time() -> float:
    """Use a suspend-aware monotonic clock where available."""
    clock_id = getattr(time, "CLOCK_BOOTTIME", None)
    if clock_id is not None:
        return time.clock_gettime(clock_id)
    # Keep wall-clock expiry on platforms without CLOCK_BOOTTIME: their
    # monotonic clock may exclude suspend time, unlike a token's lifetime.
    return time.time()


class HeaderProvider(ABC):
    """Abstract base class for providing custom headers for each request.

    Users can implement this interface to provide dynamic headers for various purposes
    such as authentication (OAuth tokens, API keys), request tracking (correlation IDs),
    custom metadata, or any other header-based requirements. The provider is called
    before each request to ensure fresh header values are always used.
    Return a UUID as ``x-request-id`` to choose the request ID shown in errors and logs;
    LanceDB Enterprise replaces values that are not UUIDs. Retried reads and
    single-request writes (adds, updates, deletes, schema/metadata updates, and
    ``merge_insert``) keep the first request ID. On each retry, the SDK calls the
    provider again to refresh other headers, including authorization. SQL queries
    generate their own request IDs.

    Error Handling
    --------------
    If get_headers() raises an exception, the request will fail. Implementations
    should handle recoverable errors internally (e.g., retry token refresh) and
    only raise exceptions for unrecoverable errors.
    """

    @abstractmethod
    def get_headers(self) -> Dict[str, str]:
        """Get the latest headers to be added to requests.

        This method is called before each request to the remote LanceDB server.
        Implementations should return headers that will be merged with existing headers.

        Returns
        -------
        Dict[str, str]
            Dictionary of header names to values to add to the request.

        Raises
        ------
        Exception
            If unable to fetch headers, the exception will be propagated
            and the request will fail.
        """
        pass


class StaticHeaderProvider(HeaderProvider):
    """Example implementation: A simple header provider that returns static headers.

    This is an example implementation showing how to create a HeaderProvider
    for cases where headers don't change during the session. Users can use this
    as a reference for implementing their own providers.

    Parameters
    ----------
    headers : Dict[str, str]
        Static headers to return for every request.
    """

    def __init__(self, headers: Dict[str, str]):
        """Initialize with static headers.

        Parameters
        ----------
        headers : Dict[str, str]
            Headers to return for every request.
        """
        self._headers = headers.copy()

    def get_headers(self) -> Dict[str, str]:
        """Return the static headers.

        Returns
        -------
        Dict[str, str]
            Copy of the static headers.
        """
        return self._headers.copy()


class OAuthProvider(HeaderProvider):
    """Example implementation: OAuth token provider with automatic refresh.

    This is an example implementation showing how to manage OAuth tokens
    with automatic refresh when they expire. Users can use this as a reference
    for implementing their own OAuth or token-based authentication providers.

    Parameters
    ----------
    token_fetcher : Callable[[], Mapping[str, Any]]
        Return a mapping with 'access_token' and optionally 'expires_in'.
        Supply 'expires_in' as a finite number of seconds or a numeric string
        such as "3599". If omitted or None, the token has no known expiry.
    refresh_buffer_seconds : int or float, optional
        Finite, non-negative number of seconds before expiration to trigger
        refresh. Default is 300 (5 minutes).
    """

    def __init__(
        self,
        token_fetcher: Callable[[], Any],
        refresh_buffer_seconds: int | float = 300,
    ):
        """Initialize the OAuth provider.

        Parameters
        ----------
        token_fetcher : Callable[[], Any]
            Return a mapping with 'access_token' and optionally 'expires_in'
            as a finite number of seconds, a numeric string, or None.
        refresh_buffer_seconds : int or float, optional
            Seconds before expiry to refresh token. Default 300.
        """
        buffer_error = "refresh_buffer_seconds must be a finite, non-negative number"
        self._refresh_buffer = _as_finite_float(refresh_buffer_seconds, buffer_error)
        if self._refresh_buffer < 0:
            raise ValueError(buffer_error)

        self._token_fetcher = token_fetcher
        self._current_token: Optional[str] = None
        self._token_expires_at: Optional[float] = None
        self._refresh_lock = threading.Lock()

    def _refresh_token_if_needed(self) -> None:
        """Refresh the token if it's expired or close to expiring."""
        with self._refresh_lock:
            # Check again inside the lock in case another thread refreshed
            if self._needs_refresh():
                token_data = self._token_fetcher()
                if not isinstance(token_data, Mapping):
                    raise ValueError("Token fetcher must return a mapping")

                access_token = token_data.get("access_token")
                if not isinstance(access_token, str) or not access_token:
                    raise ValueError("Token fetcher did not return 'access_token'")

                expires_in = token_data.get("expires_in")
                token_expires_at = None
                if expires_in is not None:
                    expiry_error = (
                        "'expires_in' must be a finite number of seconds, "
                        "a numeric string, or None"
                    )
                    seconds = _as_finite_float(
                        expires_in, expiry_error, allow_string=True
                    )
                    token_expires_at = _token_expiry_time() + seconds
                    if not math.isfinite(token_expires_at):
                        raise ValueError(expiry_error)

                self._token_expires_at = token_expires_at
                self._current_token = access_token

    def _needs_refresh(self) -> bool:
        """Check if token needs refresh."""
        if self._current_token is None:
            return True

        if self._token_expires_at is None:
            # No expiration info, assume token is valid
            return False

        # Refresh if we're within the buffer time of expiration
        return _token_expiry_time() >= (self._token_expires_at - self._refresh_buffer)

    def get_headers(self) -> Dict[str, str]:
        """Get OAuth headers, refreshing token if needed.

        Returns
        -------
        Dict[str, str]
            Headers with Bearer token authorization.

        Raises
        ------
        Exception
            If unable to fetch or refresh token.
        """
        self._refresh_token_if_needed()

        if not self._current_token:
            raise RuntimeError("Failed to obtain OAuth token")

        return {
            "Authorization": f"Bearer {self._current_token}",
            "x-lancedb-credential-type": "oidc",
        }

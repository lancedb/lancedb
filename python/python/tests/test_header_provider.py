# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import concurrent.futures
import numpy as np
import pytest
import time
import threading
from typing import Dict

from lancedb.remote import ClientConfig, HeaderProvider
from lancedb.remote.header import StaticHeaderProvider, OAuthProvider


class TestStaticHeaderProvider:
    def test_init(self):
        """Test StaticHeaderProvider initialization."""
        headers = {"X-API-Key": "test-key", "X-Custom": "value"}
        provider = StaticHeaderProvider(headers)
        assert provider._headers == headers

    def test_get_headers(self):
        """Test get_headers returns correct headers."""
        headers = {"X-API-Key": "test-key", "X-Custom": "value"}
        provider = StaticHeaderProvider(headers)

        result = provider.get_headers()
        assert result == headers

        # Ensure it returns a copy
        result["X-Modified"] = "modified"
        result2 = provider.get_headers()
        assert "X-Modified" not in result2


class TestOAuthProvider:
    @pytest.mark.parametrize("clock_adjustment", [-3600, 3600])
    def test_refresh_ignores_wall_clock_adjustments(self, mocker, clock_adjustment):
        clock = mocker.patch("lancedb.remote.header.time", autospec=True)
        clock.CLOCK_BOOTTIME = 7
        clock.clock_gettime = mocker.Mock(return_value=100)
        clock.time.return_value = 10_000
        clock.monotonic.return_value = 100
        fetched = []

        def fetcher():
            token = f"token{len(fetched) + 1}"
            fetched.append(token)
            return {"access_token": token, "expires_in": 120}

        provider = OAuthProvider(fetcher, refresh_buffer_seconds=20)
        assert provider.get_headers()["Authorization"] == "Bearer token1"

        clock.time.return_value = 10_090 + clock_adjustment
        clock.monotonic.return_value = 190
        clock.clock_gettime.return_value = 190
        assert provider.get_headers()["Authorization"] == "Bearer token1"
        assert fetched == ["token1"]

        clock.time.return_value += 10
        clock.monotonic.return_value = 200
        clock.clock_gettime.return_value = 200
        assert provider.get_headers()["Authorization"] == "Bearer token2"

        clock.time.return_value += 99
        clock.monotonic.return_value = 299
        clock.clock_gettime.return_value = 299
        assert provider.get_headers()["Authorization"] == "Bearer token2"
        clock.time.return_value += 1
        clock.monotonic.return_value = 300
        clock.clock_gettime.return_value = 300
        assert provider.get_headers()["Authorization"] == "Bearer token3"
        assert fetched == ["token1", "token2", "token3"]
        clock.clock_gettime.assert_called_with(clock.CLOCK_BOOTTIME)

    @pytest.mark.parametrize("has_boottime", [True, False])
    def test_refresh_after_system_suspend(self, mocker, has_boottime):
        clock = mocker.patch("lancedb.remote.header.time", autospec=True)
        clock.CLOCK_BOOTTIME = 7
        clock.clock_gettime = mocker.Mock(return_value=100)
        if not has_boottime:
            del clock.CLOCK_BOOTTIME
        clock.time.return_value = 10_000
        clock.monotonic.return_value = 100
        fetcher = mocker.Mock(
            side_effect=[
                {"access_token": "token1", "expires_in": 120},
                {"access_token": "token2", "expires_in": 120},
            ]
        )
        provider = OAuthProvider(fetcher, refresh_buffer_seconds=20)
        assert provider.get_headers()["Authorization"] == "Bearer token1"

        # Ten seconds awake, then 180 seconds suspended. Linux's monotonic
        # clock stops during suspend, while boottime and wall time advance.
        clock.time.return_value = 10_010
        clock.monotonic.return_value = 110
        clock.clock_gettime.return_value = 110
        assert provider.get_headers()["Authorization"] == "Bearer token1"
        assert fetcher.call_count == 1

        clock.time.return_value = 10_190
        clock.clock_gettime.return_value = 290
        assert provider.get_headers()["Authorization"] == "Bearer token2"
        assert fetcher.call_count == 2
        assert provider.get_headers()["Authorization"] == "Bearer token2"
        if has_boottime:
            clock.clock_gettime.assert_called_with(clock.CLOCK_BOOTTIME)
            clock.time.assert_not_called()
        else:
            clock.clock_gettime.assert_not_called()

    def test_init(self):
        """Test OAuthProvider initialization."""

        def fetcher():
            return {"access_token": "token123", "expires_in": 3600}

        provider = OAuthProvider(fetcher)
        assert provider._token_fetcher is fetcher
        assert provider._refresh_buffer == 300
        assert provider._current_token is None
        assert provider._token_expires_at is None

    @pytest.mark.parametrize(
        "buffer",
        [
            float("nan"),
            float("inf"),
            -float("inf"),
            -1,
            True,
            "5",
            10**400,
            np.timedelta64(1, "s"),
        ],
    )
    def test_rejects_invalid_refresh_buffer(self, buffer):
        with pytest.raises(ValueError, match="refresh_buffer_seconds"):
            OAuthProvider(lambda: {"access_token": "token"}, buffer)

    @pytest.mark.parametrize("response", [None, []])
    def test_rejects_non_mapping_token_response(self, response):
        provider = OAuthProvider(lambda: response)
        with pytest.raises(ValueError, match="must return a mapping"):
            provider.get_headers()

    @pytest.mark.parametrize(
        "expires_in",
        [
            float("nan"),
            float("inf"),
            True,
            "soon",
            "NaN",
            "-inf",
            [],
            10**400,
            np.timedelta64(1, "s"),
            np.timedelta64(1_000_000_000, "ns"),
        ],
    )
    def test_invalid_expiry_preserves_cached_token(self, mocker, expires_in):
        clock = mocker.patch(
            "lancedb.remote.header._token_expiry_time", return_value=100
        )
        responses = iter(
            [
                {"access_token": "old", "expires_in": 20},
                {"access_token": "invalid", "expires_in": expires_in},
                {"access_token": "new", "expires_in": None},
            ]
        )
        provider = OAuthProvider(responses.__next__, refresh_buffer_seconds=5)
        assert provider.get_headers()["Authorization"] == "Bearer old"

        clock.return_value = 115
        with pytest.raises(ValueError, match="expires_in"):
            provider.get_headers()

        assert provider._current_token == "old"
        assert provider._token_expires_at == 120
        assert provider.get_headers()["Authorization"] == "Bearer new"
        assert provider.get_headers()["Authorization"] == "Bearer new"

    def test_expiry_sum_overflow_preserves_cached_token(self, mocker):
        clock = mocker.patch(
            "lancedb.remote.header._token_expiry_time", return_value=100
        )
        responses = iter(
            [
                {"access_token": "old", "expires_in": 20},
                {"access_token": "invalid", "expires_in": 1e308},
            ]
        )
        provider = OAuthProvider(responses.__next__, refresh_buffer_seconds=0)
        assert provider.get_headers()["Authorization"] == "Bearer old"

        clock.return_value = 1e308
        with pytest.raises(ValueError, match="'expires_in' must be a finite number"):
            provider.get_headers()

        assert provider._current_token == "old"
        assert provider._token_expires_at == 120

    @pytest.mark.parametrize(
        "expires_in", [3599, 3599.0, "3599", np.int64(3599), np.float32(3599)]
    )
    def test_get_headers_first_time(self, mocker, expires_in):
        """Test get_headers fetches token on first call."""
        mocker.patch("lancedb.remote.header._token_expiry_time", return_value=100)

        def fetcher():
            return {"access_token": "token123", "expires_in": expires_in}

        provider = OAuthProvider(fetcher, refresh_buffer_seconds=np.int64(300))
        headers = provider.get_headers()

        assert headers == {
            "Authorization": "Bearer token123",
            "x-lancedb-credential-type": "oidc",
        }
        assert provider._current_token == "token123"
        assert provider._token_expires_at == 3699

    def test_token_refresh(self):
        """Test token refresh when expired."""
        call_count = 0
        tokens = ["token1", "token2"]

        def fetcher():
            nonlocal call_count
            token = tokens[call_count]
            call_count += 1
            return {"access_token": token, "expires_in": 1}  # Expires in 1 second

        provider = OAuthProvider(fetcher, refresh_buffer_seconds=0)

        # First call
        headers1 = provider.get_headers()
        assert headers1 == {
            "Authorization": "Bearer token1",
            "x-lancedb-credential-type": "oidc",
        }

        # Wait for token to expire
        time.sleep(1.1)

        # Second call should refresh
        headers2 = provider.get_headers()
        assert headers2 == {
            "Authorization": "Bearer token2",
            "x-lancedb-credential-type": "oidc",
        }
        assert call_count == 2

    def test_no_expiry_info(self):
        """Test handling tokens without expiry information."""

        def fetcher():
            return {"access_token": "permanent_token"}

        provider = OAuthProvider(fetcher)
        headers = provider.get_headers()

        assert headers == {
            "Authorization": "Bearer permanent_token",
            "x-lancedb-credential-type": "oidc",
        }
        assert provider._token_expires_at is None

        # Should not refresh on second call
        headers2 = provider.get_headers()
        assert headers2 == {
            "Authorization": "Bearer permanent_token",
            "x-lancedb-credential-type": "oidc",
        }

    def test_zero_lifetime_token_is_refreshed(self):
        """A token that expires immediately must not be cached indefinitely."""
        call_count = 0

        def fetcher():
            nonlocal call_count
            call_count += 1
            return {
                "access_token": f"token{call_count}",
                "expires_in": 0,
            }

        provider = OAuthProvider(fetcher, refresh_buffer_seconds=0)

        assert provider.get_headers() == {
            "Authorization": "Bearer token1",
            "x-lancedb-credential-type": "oidc",
        }
        assert provider.get_headers() == {
            "Authorization": "Bearer token2",
            "x-lancedb-credential-type": "oidc",
        }
        assert call_count == 2

    @pytest.mark.parametrize(
        "invalid",
        [
            pytest.param({"access_token": ""}, id="empty"),
            pytest.param({"expires_in": 3600}, id="missing"),
            pytest.param({"access_token": None}, id="null"),
            pytest.param({"access_token": 123}, id="non-string"),
        ],
    )
    @pytest.mark.parametrize("expired", [False, True], ids=["initial", "refresh"])
    def test_retries_after_invalid_access_token(self, invalid, expired):
        responses = [invalid, {"access_token": "valid"}]
        if expired:
            responses.insert(0, {"access_token": "old", "expires_in": 0})
        provider = OAuthProvider(iter(responses).__next__, refresh_buffer_seconds=0)
        if expired:
            assert provider.get_headers()["Authorization"] == "Bearer old"

        with pytest.raises(
            ValueError, match="Token fetcher did not return 'access_token'"
        ):
            provider.get_headers()

        assert provider.get_headers()["Authorization"] == "Bearer valid"
        assert provider.get_headers()["Authorization"] == "Bearer valid"

    def test_sync_method(self):
        """Test synchronous get_headers method."""

        def fetcher():
            return {"access_token": "sync_token", "expires_in": 3600}

        provider = OAuthProvider(fetcher)
        headers = provider.get_headers()

        assert headers == {
            "Authorization": "Bearer sync_token",
            "x-lancedb-credential-type": "oidc",
        }


class TestClientConfigIntegration:
    def test_client_config_with_header_provider(self):
        """Test ClientConfig can accept a HeaderProvider."""
        provider = StaticHeaderProvider({"X-Test": "value"})
        config = ClientConfig(header_provider=provider)

        assert config.header_provider is provider

    def test_client_config_without_header_provider(self):
        """Test ClientConfig works without HeaderProvider."""
        config = ClientConfig()
        assert config.header_provider is None


class CustomProvider(HeaderProvider):
    """Custom provider for testing abstract class."""

    def get_headers(self) -> Dict[str, str]:
        return {"X-Custom": "custom-value"}


class TestCustomHeaderProvider:
    def test_custom_provider(self):
        """Test custom HeaderProvider implementation."""
        provider = CustomProvider()
        headers = provider.get_headers()
        assert headers == {"X-Custom": "custom-value"}


class ErrorProvider(HeaderProvider):
    """Provider that raises errors for testing error handling."""

    def __init__(self, error_message: str = "Test error"):
        self.error_message = error_message
        self.call_count = 0

    def get_headers(self) -> Dict[str, str]:
        self.call_count += 1
        raise RuntimeError(self.error_message)


class TestErrorHandling:
    def test_provider_error_propagation(self):
        """Test that errors from header provider are properly propagated."""
        provider = ErrorProvider("Authentication failed")

        with pytest.raises(RuntimeError, match="Authentication failed"):
            provider.get_headers()

        assert provider.call_count == 1

    def test_provider_error(self):
        """Test that errors are propagated."""
        provider = ErrorProvider("Sync error")

        with pytest.raises(RuntimeError, match="Sync error"):
            provider.get_headers()


class ConcurrentProvider(HeaderProvider):
    """Provider for testing thread safety."""

    def __init__(self):
        self.counter = 0
        self.lock = threading.Lock()

    def get_headers(self) -> Dict[str, str]:
        with self.lock:
            self.counter += 1
            # Simulate some work
            time.sleep(0.01)
            return {"X-Request-Id": str(self.counter)}


class TestConcurrency:
    def test_concurrent_header_fetches(self):
        """Test that header provider can handle concurrent requests."""
        provider = ConcurrentProvider()

        # Create multiple concurrent requests
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(provider.get_headers) for _ in range(10)]
            results = [f.result() for f in futures]

        # Each request should get a unique counter value
        request_ids = [int(r["X-Request-Id"]) for r in results]
        assert len(set(request_ids)) == 10
        assert min(request_ids) == 1
        assert max(request_ids) == 10

    def test_oauth_concurrent_refresh(self):
        """Test that OAuth provider handles concurrent refresh requests safely."""
        call_count = 0

        def slow_token_fetch():
            nonlocal call_count
            call_count += 1
            time.sleep(0.1)  # Simulate slow token fetch
            return {"access_token": f"token-{call_count}", "expires_in": 3600}

        provider = OAuthProvider(slow_token_fetch)

        # Force multiple concurrent refreshes
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            futures = [executor.submit(provider.get_headers) for _ in range(5)]
            results = [f.result() for f in futures]

        # All requests should get the same token (only one refresh should happen)
        tokens = [r["Authorization"] for r in results]
        assert all(t == "Bearer token-1" for t in tokens)
        assert call_count == 1  # Only one token fetch despite concurrent requests

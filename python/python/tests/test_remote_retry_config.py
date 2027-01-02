# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from typing import Any, cast

import lancedb
import pytest
from lancedb.remote import ClientConfig, RetryConfig

COUNT_FIELDS = ("retries", "connect_retries", "read_retries")
SECONDS_FIELDS = ("backoff_factor", "backoff_jitter")


@pytest.mark.parametrize("field_name", COUNT_FIELDS)
@pytest.mark.parametrize("value", [None, 0, 3, 255])
def test_retry_config_accepts_valid_counts(field_name, value):
    config = RetryConfig(**{field_name: value})
    assert getattr(config, field_name) == value


@pytest.mark.parametrize("field_name", COUNT_FIELDS)
@pytest.mark.parametrize("value", [-1, 256, 10**20, True, False, 1.5, "3", [3]])
def test_retry_config_rejects_invalid_counts(field_name, value):
    with pytest.raises(ValueError, match=f"Invalid value for {field_name}"):
        RetryConfig(**{field_name: value})


@pytest.mark.parametrize("field_name", SECONDS_FIELDS)
@pytest.mark.parametrize("value", [None, 0, 0.0, -0.0, 0.25, 2])
def test_retry_config_accepts_valid_seconds(field_name, value):
    config = RetryConfig(**{field_name: value})
    assert getattr(config, field_name) == value


@pytest.mark.parametrize("field_name", SECONDS_FIELDS)
@pytest.mark.parametrize(
    "value",
    [
        -1,
        -0.1,
        float("nan"),
        float("inf"),
        1e39,
        pytest.param(10**400, id="10**400"),
        True,
        "0.5",
        [0.5],
    ],
)
def test_retry_config_rejects_invalid_seconds(field_name, value):
    with pytest.raises(ValueError, match=f"Invalid value for {field_name}"):
        RetryConfig(**{field_name: value})


@pytest.mark.parametrize("value", [None, [], [429, 503], (500,), [100, 999]])
def test_retry_config_accepts_valid_statuses(value):
    assert RetryConfig(statuses=value).statuses == value


@pytest.mark.parametrize(
    "value", [429, "429", [True], [-1], [99], [1000], [65536], [429.0]]
)
def test_retry_config_rejects_invalid_statuses(value):
    with pytest.raises(ValueError, match="Invalid value for statuses"):
        RetryConfig(statuses=value)


def test_client_config_dict_coercion_validates_retry_config():
    valid = ClientConfig(retry_config=cast(Any, {"retries": 5, "statuses": [429]}))
    assert valid.retry_config.retries == 5

    with pytest.raises(ValueError, match="Invalid value for retries"):
        ClientConfig(retry_config=cast(Any, {"retries": 300}))

    with pytest.raises(ValueError, match="Invalid value for backoff_factor"):
        ClientConfig(retry_config=cast(Any, {"backoff_factor": -1}))


def test_retry_config_limits_are_accepted_by_the_client():
    config = ClientConfig(
        retry_config=RetryConfig(
            retries=255,
            connect_retries=0,
            read_retries=255,
            backoff_factor=0,
            backoff_jitter=3.4e38,
            statuses=[100, 999],
        )
    )
    lancedb.connect(
        "db://dev",
        api_key="fake",
        host_override="http://localhost:1",
        client_config=config,
    )

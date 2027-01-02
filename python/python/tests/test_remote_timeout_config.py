# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from datetime import timedelta
from typing import Any, cast

import pytest
from lancedb.remote import ClientConfig, TimeoutConfig

TIMEOUT_FIELDS = (
    "timeout",
    "connect_timeout",
    "read_timeout",
    "pool_idle_timeout",
    "overall_timeout",
)


@pytest.mark.parametrize("field_name", TIMEOUT_FIELDS)
@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (None, None),
        (0, timedelta(0)),
        (0.0, timedelta(0)),
        (-0.0, timedelta(0)),
        (5, timedelta(seconds=5)),
        (2.5, timedelta(seconds=2.5)),
        (timedelta(0), timedelta(0)),
        (
            timedelta(seconds=30, milliseconds=500),
            timedelta(seconds=30, milliseconds=500),
        ),
    ],
)
def test_timeout_config_accepts_valid_values(field_name, raw_value, expected):
    config = TimeoutConfig(**{field_name: raw_value})
    assert getattr(config, field_name) == expected


@pytest.mark.parametrize("field_name", TIMEOUT_FIELDS)
@pytest.mark.parametrize("invalid_bool", [True, False])
def test_timeout_config_rejects_booleans(field_name, invalid_bool):
    with pytest.raises(ValueError, match="Invalid value for timeout"):
        TimeoutConfig(**{field_name: invalid_bool})


@pytest.mark.parametrize("field_name", TIMEOUT_FIELDS)
@pytest.mark.parametrize(
    "negative_delta",
    [
        timedelta(microseconds=-1),
        timedelta(seconds=-1),
        timedelta(days=-1),
    ],
)
def test_timeout_config_rejects_negative_timedelta(field_name, negative_delta):
    with pytest.raises(ValueError, match="Invalid value for timeout"):
        TimeoutConfig(**{field_name: negative_delta})


@pytest.mark.parametrize("field_name", TIMEOUT_FIELDS)
@pytest.mark.parametrize(
    "invalid_number",
    [
        -1,
        -0.1,
        -1e-6,
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_timeout_config_rejects_negative_and_non_finite_numbers(
    field_name, invalid_number
):
    with pytest.raises(ValueError, match="Invalid value for timeout"):
        TimeoutConfig(**{field_name: invalid_number})


@pytest.mark.parametrize("field_name", TIMEOUT_FIELDS)
@pytest.mark.parametrize(
    "overflow_value",
    [1e20, 1e300, 10**20, pytest.param(10**400, id="10**400")],
)
def test_timeout_config_rejects_overflowing_numbers(field_name, overflow_value):
    with pytest.raises(ValueError, match="Invalid value for timeout"):
        TimeoutConfig(**{field_name: overflow_value})


@pytest.mark.parametrize("field_name", TIMEOUT_FIELDS)
@pytest.mark.parametrize("unsupported", ["10", b"10", [1], object()])
def test_timeout_config_rejects_unsupported_types(field_name, unsupported):
    with pytest.raises(ValueError, match="Invalid value for timeout"):
        TimeoutConfig(**{field_name: unsupported})


def test_client_config_dict_coercion_validates_timeout_config():
    valid = ClientConfig(
        timeout_config=cast(Any, {"connect_timeout": 10, "read_timeout": 1.5})
    )
    assert valid.timeout_config is not None
    assert valid.timeout_config.connect_timeout == timedelta(seconds=10)
    assert valid.timeout_config.read_timeout == timedelta(seconds=1.5)

    with pytest.raises(ValueError, match="Invalid value for timeout"):
        ClientConfig(timeout_config=cast(Any, {"timeout": True}))

    with pytest.raises(ValueError, match="Invalid value for timeout"):
        ClientConfig(timeout_config=cast(Any, {"read_timeout": timedelta(seconds=-1)}))

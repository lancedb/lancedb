# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import lancedb
import numpy as np
import pytest
from lancedb.remote import ClientConfig

CONNECT_ARGS = {"uri": "db://client-config-test", "api_key": "fake"}


@pytest.mark.parametrize("value", [None, 1, 8, np.int64(4), 2**61 - 1])
def test_blob_request_concurrency_accepts_positive_integers(value):
    config = ClientConfig(blob_request_concurrency=value)
    assert config.blob_request_concurrency == value
    db = lancedb.connect(**CONNECT_ARGS, client_config=config)
    assert db.client_config.blob_request_concurrency == value


@pytest.mark.parametrize(
    "value", [0, -1, True, False, 2.0, 2.5, "4", [4], np.float64(4.0)]
)
def test_blob_request_concurrency_rejects_other_values(value):
    with pytest.raises(ValueError, match="Invalid value for blob_request_concurrency"):
        ClientConfig(blob_request_concurrency=value)


def test_connect_validates_blob_request_concurrency_from_a_dict():
    with pytest.raises(ValueError, match="Invalid value for blob_request_concurrency"):
        lancedb.connect(**CONNECT_ARGS, client_config={"blob_request_concurrency": -1})

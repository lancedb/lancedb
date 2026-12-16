# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pytest

from lancedb.rerankers import CrossEncoderReranker
from lancedb.rerankers import cross_encoder


@pytest.mark.parametrize("batch_size", [0, -1, 1.5, 32.0, True, False, "32", None])
def test_invalid_batch_size(batch_size, monkeypatch):
    monkeypatch.setattr(
        cross_encoder,
        "attempt_import_or_raise",
        lambda *_: pytest.fail("validation should run before importing torch"),
    )
    with pytest.raises(ValueError, match="batch_size must be a positive integer"):
        CrossEncoderReranker(device="cpu", batch_size=batch_size)


@pytest.mark.parametrize("batch_size", [1, 32])
def test_valid_batch_size(batch_size, monkeypatch):
    monkeypatch.setattr(cross_encoder, "attempt_import_or_raise", lambda *_: object())
    reranker = CrossEncoderReranker(device="cpu", batch_size=batch_size)

    assert reranker.batch_size == batch_size

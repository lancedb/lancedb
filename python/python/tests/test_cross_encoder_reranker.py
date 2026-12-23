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


@pytest.mark.parametrize("column", [False, True])
def test_cross_encoder_masked_score(monkeypatch, column):
    from unittest.mock import MagicMock
    import numpy as np
    import pyarrow as pa

    monkeypatch.setattr(
        cross_encoder, "attempt_import_or_raise", lambda *_: MagicMock()
    )
    reranker = CrossEncoderReranker(device="cpu")
    scores = np.ma.array([0.1, 0.9], mask=[False, True])
    if column:
        scores = scores[:, None]
    reranker.__dict__["model"] = MagicMock(predict=MagicMock(return_value=scores))
    with pytest.raises(ValueError, match="masked"):
        reranker.rerank_vector("q", pa.table({"text": ["a", "b"]}))
    scores.mask = False
    assert reranker.rerank_vector("q", pa.table({"text": ["a", "b"]}))[
        "text"
    ].to_pylist() == ["b", "a"]


@pytest.mark.parametrize("column", [False, True])
def test_cross_mixed_bools(monkeypatch, column):
    from unittest.mock import MagicMock
    import numpy as np
    import pyarrow as pa

    monkeypatch.setattr(
        cross_encoder, "attempt_import_or_raise", lambda *_: MagicMock()
    )
    reranker = CrossEncoderReranker(device="cpu")
    table = pa.table({"text": ["a", "b"]})
    model = MagicMock()
    reranker.__dict__["model"] = model
    for value in (True, np.bool_(True)):
        model.predict.return_value = [[value], [0.9]] if column else [value, 0.9]
        with pytest.raises(ValueError, match="boolean"):
            reranker.rerank_vector("q", table)
    model.predict.return_value = [[0], [0.9]] if column else [0, 0.9]
    assert reranker.rerank_vector("q", table)["text"].to_pylist() == ["b", "a"]

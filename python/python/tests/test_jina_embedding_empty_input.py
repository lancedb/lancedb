# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import numpy as np
import pytest

from lancedb.embeddings.jinaai import API_URL, REQUEST_TIMEOUT, JinaEmbeddings


@pytest.mark.parametrize("texts", [[], np.array([], dtype=str)])
def test_jina_empty_text_batch_needs_no_credentials(monkeypatch, texts):
    monkeypatch.delenv("JINA_API_KEY", raising=False)
    func = JinaEmbeddings()
    assert func.generate_text_embeddings(texts) == []
    assert "_session" not in func.__dict__


def test_jina_empty_text_batch_does_not_send_request(mocker):
    func = JinaEmbeddings(api_key="test-key")
    session = mocker.Mock()
    session.post.return_value.json.return_value = {"data": []}
    func.__dict__["_session"] = session
    assert func.generate_text_embeddings([]) == []
    session.post.assert_not_called()


def test_jina_nonempty_text_batch_still_sends_request(mocker):
    func = JinaEmbeddings(api_key="test-key")
    session = mocker.Mock()
    session.post.return_value.json.return_value = {
        "data": [{"index": 0, "embedding": [0.2, 0.1]}]
    }
    func.__dict__["_session"] = session
    assert func.generate_text_embeddings(["document"]) == [[0.2, 0.1]]
    session.post.assert_called_once_with(
        API_URL,
        json={"input": ["document"], "model": func.name},
        timeout=REQUEST_TIMEOUT,
    )

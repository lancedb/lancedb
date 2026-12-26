# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
from types import SimpleNamespace

import pytest

from lancedb.rerankers import OpenaiReranker


@pytest.mark.parametrize(
    "explicit_key, environment_key, expected_key",
    [
        ("explicit-test-key", "environment-test-key", "explicit-test-key"),
        ("explicit-test-key", None, "explicit-test-key"),
        (None, "environment-test-key", "environment-test-key"),
    ],
)
def test_openai_reranker_api_key_precedence(
    monkeypatch, explicit_key, environment_key, expected_key
):
    pytest.importorskip("openai")
    if environment_key is None:
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    else:
        monkeypatch.setenv("OPENAI_API_KEY", environment_key)

    reranker = OpenaiReranker(api_key=explicit_key)
    client = reranker._client
    try:
        assert client.api_key == expected_key
    finally:
        client.close()


def test_openai_reranker_requires_api_key(monkeypatch):
    pytest.importorskip("openai")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(ValueError, match="OPENAI_API_KEY not set"):
        OpenaiReranker()._client


def test_openai_reranker_checks_import_before_api_key(monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    def missing_openai(name):
        raise ImportError(f"Please install {name}")

    monkeypatch.setattr(
        "lancedb.rerankers.openai.attempt_import_or_raise", missing_openai
    )

    with pytest.raises(ImportError, match="Please install openai"):
        OpenaiReranker()._client


@pytest.fixture
def stub_openai(monkeypatch):
    monkeypatch.setitem(sys.modules, "openai", SimpleNamespace(OpenAI=SimpleNamespace))


@pytest.mark.parametrize("blank_key", ["", " \t"])
@pytest.mark.parametrize("key_source", ["explicit", "environment"])
def test_openai_reranker_rejects_blank_api_key(
    monkeypatch, stub_openai, blank_key, key_source
):
    if key_source == "explicit":
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        reranker = OpenaiReranker(api_key=blank_key)
    else:
        monkeypatch.setenv("OPENAI_API_KEY", blank_key)
        reranker = OpenaiReranker()

    with pytest.raises(ValueError, match="OPENAI_API_KEY not set"):
        reranker._client


@pytest.mark.parametrize("blank_key", ["", " \t"])
def test_openai_reranker_falls_back_when_explicit_key_is_blank(
    monkeypatch, stub_openai, blank_key
):
    monkeypatch.setenv("OPENAI_API_KEY", "environment-test-key")

    assert OpenaiReranker(api_key=blank_key)._client.api_key == "environment-test-key"


@pytest.mark.parametrize(
    ("explicit_key", "env_key", "expected_key"),
    [
        (" explicit-key\n", None, "explicit-key"),
        (None, " env-key\n", "env-key"),
        ("  \t ", "\tenv-key\r\n", "env-key"),
    ],
)
def test_openai_reranker_strips_whitespace_around_api_key(
    monkeypatch, stub_openai, explicit_key, env_key, expected_key
):
    if env_key is None:
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    else:
        monkeypatch.setenv("OPENAI_API_KEY", env_key)

    assert OpenaiReranker(api_key=explicit_key)._client.api_key == expected_key

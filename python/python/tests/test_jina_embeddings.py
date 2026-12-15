# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from unittest.mock import Mock

import pyarrow as pa
import pytest

import lancedb
from lancedb.embeddings import EmbeddingFunctionConfig, get_registry


@pytest.mark.parametrize(
    "name,dims",
    [
        ("jina-clip-v1", 768),
        ("jina-clip-v2", 1024),
        ("jina-embeddings-v2-small-en", 512),
        ("jina-embeddings-v2-base-en", 768),
        ("jina-embeddings-v3", 1024),
        ("jina-embeddings-v4", 2048),
    ],
)
def test_jina_ndims_per_model(name, dims):
    func = get_registry().get("jina").create(name=name)
    assert func.ndims() == dims


def test_jina_ndims_unknown_model():
    func = get_registry().get("jina").create(name="not-a-jina-model")
    with pytest.raises(ValueError, match="Unknown Jina model"):
        func.ndims()


@pytest.mark.parametrize("width", [512, 768])
def test_jina_append_uses_stored_width_for_unknown_model(tmp_path, monkeypatch, width):
    func = get_registry().get("jina").create(name="jina-embeddings-v5-text-nano")
    returned_width = width
    monkeypatch.setattr(
        type(func),
        "_generate_embeddings",
        lambda self, input, *args, **kwargs: [[0.5] * returned_width for _ in input],
    )
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), width)),
        ]
    )
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    lancedb.connect(tmp_path).create_table(
        "t", schema=schema, embedding_functions=[config]
    )

    table = lancedb.connect(tmp_path).open_table("t")
    table.add([{"text": "hello"}])
    assert table.to_arrow()["vector"].to_pylist() == [[0.5] * width]

    returned_width = width + 1
    # Mismatched vectors go through on_bad_vectors, which errors by default.
    with pytest.raises(RuntimeError, match="Vector column .vector. has"):
        table.add([{"text": "world"}])
    assert table.count_rows() == 1


@pytest.mark.parametrize(
    "texts",
    [
        ["hello", None, "world"],
        pa.array(["hello", None, "world"], type=pa.string()),
        [None, None],
    ],
)
def test_jina_source_embeddings_skip_null_rows(monkeypatch, texts):
    func = get_registry().get("jina").create(name="jina-embeddings-v3")
    requests = []

    def fake_generate(self, input, *args, **kwargs):
        requests.append(list(input))
        return [[float(i)] * 3 for i in range(len(input))]

    monkeypatch.setattr(type(func), "_generate_embeddings", fake_generate)

    embeddings = func.compute_source_embeddings(texts)

    if len(texts) == 3:
        assert requests == [["hello", "world"]]
        assert embeddings == [[0.0] * 3, None, [1.0] * 3]
    else:
        assert requests == []
        assert embeddings == [None, None]


def test_jina_add_with_null_text(tmp_path, monkeypatch):
    func = get_registry().get("jina").create(name="jina-embeddings-v3")
    monkeypatch.setattr(
        type(func),
        "_generate_embeddings",
        lambda self, input, *args, **kwargs: [[0.5] * 1024 for _ in input],
    )
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 1024)),
        ]
    )
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=schema, embedding_functions=[config])

    table.add(
        [{"text": "hello"}, {"text": None}, {"text": "world"}],
        on_bad_vectors="null",
    )

    vectors = table.to_arrow().sort_by("text")["vector"].to_pylist()
    assert table.count_rows() == 3
    assert [v is None for v in vectors] == [False, False, True]


@pytest.mark.parametrize("texts", [["alpha", "beta"], ["alpha", None, "beta"]])
def test_jina_source_embeddings_reject_incomplete_response(monkeypatch, texts):
    func = get_registry().get("jina").create(name="jina-embeddings-v3")
    # Jina answered for only one of the two texts.
    monkeypatch.setattr(
        type(func),
        "_generate_embeddings",
        lambda self, input, *args, **kwargs: [[2.0, 2.0]],
    )

    with pytest.raises(ValueError, match="returned 1 embeddings for 2 inputs"):
        func.compute_source_embeddings(texts)


def jina_with_response(data):
    func = get_registry().get("jina").create()
    session = Mock()
    session.post.return_value.json.return_value = {"data": data}
    func.__dict__["_session"] = session
    return func


@pytest.mark.parametrize("index", [0, 2, -1, True, "1", None])
def test_jina_rejects_invalid_response_indices(index):
    func = jina_with_response(
        [
            {"index": 0, "embedding": [1.0]},
            {"index": index, "embedding": [2.0]},
        ]
    )
    with pytest.raises(ValueError, match="embedding index"):
        func.compute_source_embeddings(["alpha", "beta"])


def test_jina_reorders_embeddings_before_restoring_null_rows():
    func = jina_with_response(
        [
            {"index": 1, "embedding": [2.0]},
            {"index": 0, "embedding": [1.0]},
        ]
    )
    assert func.compute_source_embeddings(["alpha", None, "beta"]) == [
        [1.0],
        None,
        [2.0],
    ]


def test_jina_rejects_missing_embedding_before_returning_a_partial_batch():
    func = jina_with_response([{"index": 1, "embedding": [2.0]}])
    with pytest.raises(ValueError, match="returned 1 embeddings for 2 inputs"):
        func.generate_text_embeddings(["alpha", "beta"])


def test_jina_preserves_http_error_before_parsing_json(monkeypatch):
    import requests

    func = jina_with_response([])
    response = requests.Response()
    response.status_code = 401
    response._content = b"Unauthorized"
    func._session.post.return_value = response
    monkeypatch.setattr("lancedb.embeddings.utils.time.sleep", Mock())

    with pytest.raises(requests.HTTPError) as exc:
        func.compute_source_embeddings_with_retry(["hello"])
    assert exc.value.response is response
    func._session.post.assert_called_once()

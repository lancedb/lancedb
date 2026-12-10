# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import io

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


URL_SHAPED_TEXTS = [
    "file://localhost/etc/passwd",
    "file:///etc/passwd",
    "http://127.0.0.1:8000/latest/meta-data/",
    "https://example.com/image.png",
    "ftp://example.com/file",
]


@pytest.fixture
def jina_without_image_io(monkeypatch):
    """A Jina function that records API inputs and fails on any image read."""
    func = get_registry().get("jina").create(name="jina-clip-v2")
    requests = []

    def fake_generate(self, input, *args, **kwargs):
        requests.append(list(input))
        return [[0.0] for _ in input]

    def no_image_io(*args, **kwargs):
        raise AssertionError("text input must not be opened or downloaded")

    monkeypatch.setattr(type(func), "_generate_embeddings", fake_generate)
    monkeypatch.setattr(type(func), "_generate_image_input_dict", no_image_io)
    monkeypatch.setattr(type(func), "_fetch_image_url", no_image_io)
    return func, requests


@pytest.mark.parametrize("text", URL_SHAPED_TEXTS)
def test_jina_embeds_url_shaped_query_as_text(jina_without_image_io, text):
    func, requests = jina_without_image_io
    assert func.compute_query_embeddings(text) == [[0.0]]
    assert requests == [[text]]


def test_jina_embeds_url_shaped_sources_as_text(jina_without_image_io):
    func, requests = jina_without_image_io
    assert func.compute_source_embeddings(URL_SHAPED_TEXTS) == [[0.0]] * len(
        URL_SHAPED_TEXTS
    )
    assert requests == [URL_SHAPED_TEXTS]


@pytest.mark.parametrize(
    "text",
    ["file://localhost/etc/passwd", "file:///etc/passwd", "ftp://example.com/file"],
)
def test_jina_treat_urls_as_images_keeps_non_http_text(jina_without_image_io, text):
    func, requests = jina_without_image_io
    func.treat_urls_as_images = True
    assert func.compute_query_embeddings(text) == [[0.0]]
    assert func.compute_source_embeddings([text]) == [[0.0]]
    assert requests == [[text], [text]]


def test_jina_treat_urls_as_images_downloads_http_urls(monkeypatch):
    image_module = pytest.importorskip("PIL.Image")
    buffer = io.BytesIO()
    image_module.new("RGB", (4, 4), color="red").save(buffer, format="PNG")
    func = (
        get_registry()
        .get("jina")
        .create(name="jina-clip-v2", treat_urls_as_images=True)
    )
    fetched = []
    requests = []

    def fake_fetch(self, url):
        fetched.append(url)
        return buffer.getvalue()

    def fake_generate(self, input, *args, **kwargs):
        requests.append(list(input))
        return [[0.0] for _ in input]

    monkeypatch.setattr(type(func), "_fetch_image_url", fake_fetch)
    monkeypatch.setattr(type(func), "_generate_embeddings", fake_generate)

    url = "https://example.com/image.png"
    func.compute_query_embeddings(url)
    func.compute_source_embeddings(["a caption", url])

    assert fetched == [url, url]
    assert "image" in requests[0][0]
    assert requests[1][0] == {"text": "a caption"}
    assert "image" in requests[1][1]


def test_jina_treat_urls_as_images_respects_disabled_downloads():
    func = (
        get_registry()
        .get("jina")
        .create(
            name="jina-clip-v2",
            treat_urls_as_images=True,
            allow_image_downloads=False,
        )
    )
    with pytest.raises(ValueError, match="URL downloads are disabled"):
        func.compute_query_embeddings("http://127.0.0.1:8000/image.png")

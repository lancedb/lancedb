# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
from types import ModuleType, SimpleNamespace

import numpy as np
import pyarrow as pa
import pytest

import lancedb
from lancedb.embeddings import get_registry
from lancedb.embeddings.gemini_text import EMBEDDING_BATCH_SIZE, GeminiText
from lancedb.pydantic import LanceModel, Vector

# Leading components of the unnormalized vector returned for each text
RAW = {"a": [0.25, 0.0], "b": [0.75, 0.5]}


@pytest.fixture
def fake_genai(monkeypatch):
    google = ModuleType("google")
    genai = ModuleType("google.genai")
    types = ModuleType("google.genai.types")
    types.EmbedContentConfig = lambda **kwargs: SimpleNamespace(**kwargs)
    genai.types = types
    google.genai = genai
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.genai", genai)
    monkeypatch.setitem(sys.modules, "google.genai.types", types)

    def embed_content(model, contents, config):
        embeddings = []
        for content in contents:
            raw = RAW[content["parts"][-1]["text"]]
            values = raw + [0.0] * (config.output_dimensionality - len(raw))
            embeddings.append(SimpleNamespace(values=values))
        return SimpleNamespace(embeddings=embeddings)

    client = SimpleNamespace(models=SimpleNamespace(embed_content=embed_content))
    monkeypatch.setattr(GeminiText, "client", property(lambda self: client))


def _embed(**kwargs):
    model = get_registry().get("gemini-text").create(**kwargs)
    return model.compute_source_embeddings(["b"])[0]


@pytest.mark.parametrize(
    "name", ["gemini-embedding-001", "models/gemini-embedding-001"]
)
def test_normalize_truncated_embeddings(fake_genai, name):
    out = _embed(name=name, normalize=True)
    assert np.linalg.norm(out) == pytest.approx(1.0)
    assert out[:2].tolist() == pytest.approx([0.75 / 0.8125**0.5, 0.5 / 0.8125**0.5])


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"normalize": False},
        {"normalize": True, "dim": 3072},
        {"normalize": True, "name": "models/embedding-001"},
    ],
)
def test_embeddings_left_as_returned(fake_genai, kwargs):
    assert _embed(**kwargs)[:2].tolist() == RAW["b"]


@pytest.mark.parametrize("normalize", [None, True])
def test_search_and_append_after_reopen(fake_genai, tmp_path, normalize):
    kwargs = {} if normalize is None else {"normalize": normalize}
    model = get_registry().get("gemini-text").create(**kwargs)

    class Row(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    db = lancedb.connect(tmp_path)
    db.create_table("t", schema=Row).add([{"text": "a"}])

    table = lancedb.connect(tmp_path).open_table("t")
    assert table.search("a").limit(1).to_list()[0]["text"] == "a"

    table.add([{"text": "b"}])
    result = table.search("a").limit(2).to_list()
    assert [row["text"] for row in result] == ["a", "b"]
    assert result[0]["_distance"] == pytest.approx(0.0)
    for row in result:
        expected = np.array(RAW[row["text"]])
        if normalize:
            expected = expected / np.linalg.norm(expected)
        assert row["vector"][:2] == pytest.approx(expected.tolist())


def test_source_embeddings_skip_null_and_empty_texts(fake_genai, monkeypatch):
    sent = []
    embed_content = GeminiText.client.fget(None).models.embed_content

    def record(model, contents, config):
        sent.append([content["parts"][-1]["text"] for content in contents])
        return embed_content(model=model, contents=contents, config=config)

    model = get_registry().get("gemini-text").create()
    monkeypatch.setattr(model.client.models, "embed_content", record)

    out = model.compute_source_embeddings(pa.array(["a", None, "", "b"]))
    assert [e is None for e in out] == [False, True, True, False]
    assert out[0][:2].tolist() == RAW["a"]
    assert out[3][:2].tolist() == RAW["b"]
    assert sent == [["a", "b"]]

    sent.clear()
    assert model.compute_source_embeddings([None, ""]) == [None, None]
    assert sent == []


def test_source_embeddings_forward_document_title(fake_genai, monkeypatch):
    model = get_registry().get("gemini-text").create()
    configs = []
    embed = model.client.models.embed_content

    def record(model, contents, config):
        configs.append(config)
        return embed(model, contents, config)

    monkeypatch.setattr(model.client.models, "embed_content", record)
    model.compute_source_embeddings(["a"], title="Field notes")
    model.compute_source_embeddings(["b"], title="Ignored", task_type="retrieval_query")
    assert configs[0].title == "Field notes"
    assert not hasattr(configs[1], "title")


@pytest.mark.parametrize(
    ("response_counts", "expected_message"),
    [
        ([99, 2], "99 embeddings for 100 texts"),
        ([101, 0], "101 embeddings for 100 texts"),
    ],
)
def test_source_embeddings_reject_compensating_chunk_counts(
    fake_genai, monkeypatch, response_counts, expected_message
):
    model = get_registry().get("gemini-text").create()
    calls = []
    counts = iter(response_counts)

    def embed_content(model, contents, config):
        calls.append(len(contents))
        count = next(counts)
        values = RAW["a"] + [0.0] * (config.output_dimensionality - len(RAW["a"]))
        return SimpleNamespace(
            embeddings=[SimpleNamespace(values=values) for _ in range(count)]
        )

    monkeypatch.setattr(model.client.models, "embed_content", embed_content)
    texts = ["a"] * EMBEDDING_BATCH_SIZE + ["b"]

    with pytest.raises(ValueError, match=expected_message):
        model.compute_source_embeddings(texts)

    assert calls == [EMBEDDING_BATCH_SIZE]


@pytest.mark.parametrize(
    ("response", "expected_message"),
    [
        (SimpleNamespace(embeddings=None), "0 embeddings for 2 texts"),
        (SimpleNamespace(embeddings=[]), "0 embeddings for 2 texts"),
        (
            SimpleNamespace(embeddings=[SimpleNamespace(values=[0.25, 0.0]), None]),
            "missing embedding",
        ),
        (
            SimpleNamespace(
                embeddings=[
                    SimpleNamespace(values=[0.25, 0.0]),
                    SimpleNamespace(values=None),
                ]
            ),
            "missing embedding",
        ),
        (
            SimpleNamespace(
                embeddings=[
                    SimpleNamespace(values=[0.25, 0.0]),
                    SimpleNamespace(values=[]),
                ]
            ),
            "missing embedding",
        ),
        (
            SimpleNamespace(embeddings=(x for x in [])),
            "invalid embeddings payload",
        ),
    ],
)
def test_source_embeddings_reject_missing_embeddings(
    fake_genai, monkeypatch, response, expected_message
):
    model = get_registry().get("gemini-text").create(dim=2)
    monkeypatch.setattr(
        model.client.models,
        "embed_content",
        lambda model, contents, config: response,
    )

    with pytest.raises(ValueError, match=expected_message):
        model.compute_source_embeddings(["a", "b"])


def test_source_embeddings_preserve_null_and_empty_positions_across_chunks(
    fake_genai, monkeypatch
):
    model = get_registry().get("gemini-text").create()
    chunk_sizes = []
    embed_content = model.client.models.embed_content

    def record(model, contents, config):
        chunk_sizes.append(len(contents))
        return embed_content(model=model, contents=contents, config=config)

    monkeypatch.setattr(model.client.models, "embed_content", record)
    texts = [None] + ["a"] * 50 + [""] + ["a"] * 50 + [None, "b", ""]
    out = model.compute_source_embeddings(texts)

    assert chunk_sizes == [EMBEDDING_BATCH_SIZE, 1]
    assert len(out) == len(texts)
    assert [idx for idx, vec in enumerate(out) if vec is None] == [0, 51, 102, 104]
    for idx in list(range(1, 51)) + list(range(52, 102)):
        assert out[idx] is not None
        assert out[idx][:2].tolist() == RAW["a"]
    assert out[103] is not None
    assert out[103][:2].tolist() == RAW["b"]


def test_source_embeddings_missing_value_reports_caller_index(fake_genai, monkeypatch):
    model = get_registry().get("gemini-text").create(dim=2)
    monkeypatch.setattr(
        model.client.models,
        "embed_content",
        lambda model, contents, config: SimpleNamespace(
            embeddings=[
                SimpleNamespace(values=[0.25, 0.0]),
                SimpleNamespace(values=None),
            ]
        ),
    )

    with pytest.raises(ValueError, match="missing embedding values at index 3"):
        model.compute_source_embeddings([None, "a", "", "b"])


@pytest.mark.parametrize("values", [[0.1], [0.1, 0.2, 0.3], [[0.1, 0.2]], 0.1])
def test_gemini_text_checks_vector_shape_before_normalization(
    fake_genai, monkeypatch, values
):
    model = get_registry().get("gemini-text").create(dim=2, normalize=True)
    response = SimpleNamespace(
        embeddings=[SimpleNamespace(values=RAW["a"]), SimpleNamespace(values=values)]
    )
    monkeypatch.setattr(model.client.models, "embed_content", lambda **kwargs: response)

    with pytest.raises(ValueError, match=r"shape .* at index 3, expected"):
        model.compute_source_embeddings([None, "a", "", "b"])


@pytest.mark.parametrize(
    ("values", "expected_message"),
    [
        ([0.1, float("nan")], "non-finite embedding values at index 3"),
        ([0.1, float("inf")], "non-finite embedding values at index 3"),
        ([0.1, float("-inf")], "non-finite embedding values at index 3"),
        ([True, False], "non-numeric embedding values at index 3"),
        ([True, 0.2], "non-numeric embedding values at index 3"),
        ([np.bool_(False), 1], "non-numeric embedding values at index 3"),
        (
            np.array([1, 2], dtype="timedelta64[s]"),
            "non-numeric embedding values at index 3",
        ),
        (["0.1", "0.2"], "non-numeric embedding values at index 3"),
    ],
)
def test_gemini_text_rejects_nonfinite_and_nonnumeric_values(
    fake_genai, monkeypatch, values, expected_message
):
    model = get_registry().get("gemini-text").create(dim=2, normalize=True)
    response = SimpleNamespace(
        embeddings=[SimpleNamespace(values=RAW["a"]), SimpleNamespace(values=values)]
    )
    monkeypatch.setattr(model.client.models, "embed_content", lambda **kwargs: response)

    with pytest.raises(ValueError, match=expected_message):
        model.compute_source_embeddings([None, "a", "", "b"])


@pytest.mark.parametrize(
    "method",
    [
        "generate_embeddings",
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
    ],
)
@pytest.mark.parametrize("texts, expected", [([], []), ([None, ""], [None, None])])
def test_empty_gemini_text_inputs_do_not_import_sdk(
    monkeypatch, method, texts, expected
):
    monkeypatch.setitem(sys.modules, "google.genai", None)
    monkeypatch.setitem(sys.modules, "google.genai.types", None)
    func = get_registry().get("gemini-text").create(max_retries=0)
    assert getattr(func, method)(texts) == expected


@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_query_embeddings_with_retry"]
)
def test_empty_gemini_text_query_does_not_import_sdk(monkeypatch, method):
    monkeypatch.setitem(sys.modules, "google.genai", None)
    monkeypatch.setitem(sys.modules, "google.genai.types", None)
    func = get_registry().get("gemini-text").create(max_retries=0)
    assert getattr(func, method)("") == [None]


@pytest.mark.parametrize(
    "method, payload",
    [
        ("generate_embeddings", ["hello"]),
        ("compute_source_embeddings", ["hello"]),
        ("compute_source_embeddings_with_retry", ["hello"]),
        ("compute_query_embeddings", "hello"),
        ("compute_query_embeddings_with_retry", "hello"),
    ],
)
def test_gemini_text_missing_sdk_raises_guided_import_error(
    monkeypatch, method, payload
):
    sleeps = []
    monkeypatch.setitem(sys.modules, "google.genai", None)
    monkeypatch.setitem(sys.modules, "google.genai.types", None)
    monkeypatch.setattr(
        "lancedb.embeddings.utils._wait_for_retry",
        lambda delay, stop=None: sleeps.append(delay),
    )
    func = get_registry().get("gemini-text").create(max_retries=3)

    with pytest.raises(ImportError, match="Please install google-genai") as exc_info:
        getattr(func, method)(payload)
    assert type(exc_info.value) is ImportError
    assert sleeps == []


@pytest.mark.parametrize("scale", [1e300, 1e-300, 0.5])
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_query_embeddings"]
)
def test_gemini_normalizes_extreme_finite_vectors(
    fake_genai, monkeypatch, scale, method
):
    func = GeminiText(dim=2, normalize=True, max_retries=0)
    monkeypatch.setattr(
        func.client.models,
        "embed_content",
        lambda **kwargs: SimpleNamespace(
            embeddings=[SimpleNamespace(values=[3 * scale, 4 * scale])]
        ),
    )
    result = getattr(func, method)("a")[0]
    np.testing.assert_allclose(result, [0.6, 0.8])
    assert np.linalg.norm(result) == pytest.approx(1.0)


def test_gemini_normalization_preserves_zero_vector(fake_genai, monkeypatch):
    func = GeminiText(dim=2, normalize=True, max_retries=0)
    monkeypatch.setattr(
        func.client.models,
        "embed_content",
        lambda **kwargs: SimpleNamespace(
            embeddings=[SimpleNamespace(values=[0.0, 0.0])]
        ),
    )
    np.testing.assert_array_equal(func.compute_source_embeddings("a")[0], [0.0, 0.0])


@pytest.mark.parametrize("value", ["a", "", None])
def test_gemini_text_direct_numpy_scalar_input(fake_genai, value):
    model = get_registry().get("gemini-text").create()
    result = model.generate_embeddings(np.array(value))
    expected = model.generate_embeddings([value])
    assert len(result) == 1
    if value:
        np.testing.assert_array_equal(result[0], expected[0])
    else:
        assert result == [None]


@pytest.mark.parametrize("dim", [0, -1, True, False])
def test_gemini_bad_dimension(dim):
    with pytest.raises(ValueError, match="dim"):
        get_registry().get("gemini-text").create(dim=dim)


def test_gemini_bad_dimension_controls():
    assert GeminiText(dim=None).ndims() == 768
    assert GeminiText(dim=256).ndims() == 256


@pytest.mark.parametrize("override", [None, "retrieval_query"])
def test_gemini_direct_task(fake_genai, monkeypatch, override):
    provider = GeminiText(source_task_type="classification")
    configs = []
    embed = provider.client.models.embed_content

    def record(model, contents, config):
        configs.append(config)
        return embed(model, contents, config)

    monkeypatch.setattr(provider.client.models, "embed_content", record)
    kwargs = {"task_type": override} if override else {}
    provider.generate_embeddings(["a"], **kwargs)
    assert configs[0].task_type == (override or "classification").upper()


def test_gemini_unconfigured_direct_task(fake_genai, monkeypatch):
    provider = GeminiText()
    configs = []
    embed = provider.client.models.embed_content

    def record(model, contents, config):
        configs.append(config)
        return embed(model, contents, config)

    monkeypatch.setattr(provider.client.models, "embed_content", record)
    provider.generate_embeddings(["a"])
    provider.compute_source_embeddings(["a"])
    assert not hasattr(configs[0], "task_type")
    assert configs[1].task_type == "RETRIEVAL_DOCUMENT"


@pytest.mark.parametrize("value", [1e100, -1e100])
def test_gemini_final_range(fake_genai, monkeypatch, value):
    func = GeminiText(dim=2, normalize=False, max_retries=0)
    monkeypatch.setattr(
        func.client.models,
        "embed_content",
        lambda **kwargs: SimpleNamespace(
            embeddings=[SimpleNamespace(values=[value, 0.0])]
        ),
    )
    with pytest.raises(ValueError, match="float32.*index 1"):
        func.compute_source_embeddings([None, "a"])


def test_gemini_masked_sdk_vector(fake_genai, monkeypatch):
    func = GeminiText(dim=2, normalize=False, max_retries=0)
    vector = np.ma.array([1.0, 2.0], mask=[False, True])
    monkeypatch.setattr(
        func.client.models,
        "embed_content",
        lambda **kwargs: SimpleNamespace(embeddings=[SimpleNamespace(values=vector)]),
    )
    with pytest.raises(ValueError, match="masked.*index 1"):
        func.compute_source_embeddings([None, "hello"])
    vector.mask = False
    np.testing.assert_array_equal(func.compute_query_embeddings("hello")[0], [1, 2])

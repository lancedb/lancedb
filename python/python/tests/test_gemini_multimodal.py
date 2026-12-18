# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pyarrow as pa
import pytest

from lancedb.embeddings import get_registry
from lancedb.embeddings import gemini_text
from lancedb.pydantic import LanceModel, Vector


@pytest.fixture
def gemini(monkeypatch):
    types = SimpleNamespace(
        Part=SimpleNamespace(
            from_text=lambda *, text: {"text": text},
            from_bytes=lambda *, data, mime_type: {
                "inline_data": {"data": data, "mime_type": mime_type}
            },
        ),
        Content=lambda **kwargs: kwargs,
        EmbedContentConfig=lambda **kwargs: kwargs,
    )
    embed_content = Mock()
    client = SimpleNamespace(models=SimpleNamespace(embed_content=embed_content))
    monkeypatch.setattr(gemini_text, "attempt_import_or_raise", lambda *_: types)
    monkeypatch.setattr(gemini_text, "_gemini_client", lambda: client)
    model = get_registry().get("gemini-multimodal").create(dim=128)
    return model, embed_content


def test_gemini_multimodal_batches_separate_rows(gemini, monkeypatch):
    model, embed_content = gemini
    monkeypatch.setattr(gemini_text, "EMBEDDING_BATCH_SIZE", 2)
    embed_content.side_effect = [
        SimpleNamespace(embeddings=[_embedding(0), _embedding(1)]),
        SimpleNamespace(embeddings=[_embedding(2)]),
    ]

    vectors = model.compute_source_embeddings(["hello", None, b"png data", " ", "end"])

    first, second = [call.kwargs for call in embed_content.call_args_list]
    assert first == {
        "model": "gemini-embedding-2",
        "contents": [
            {"parts": [{"text": "hello"}]},
            {
                "parts": [
                    {"inline_data": {"data": b"png data", "mime_type": "image/png"}}
                ]
            },
        ],
        "config": {"output_dimensionality": 128},
    }
    assert second["contents"] == [{"parts": [{"text": "end"}]}]
    assert [None if v is None else int(v[0]) for v in vectors] == [0, None, 1, None, 2]


def _embedding(value):
    return SimpleNamespace(values=[float(value)] * 128)


def test_gemini_multimodal_image_table_and_text_query(gemini, mem_db):
    model, embed_content = gemini

    class Photo(LanceModel):
        image: bytes = model.SourceField()
        vector: Vector(128) = model.VectorField()

    embed_content.side_effect = [
        SimpleNamespace(embeddings=[_embedding(0), _embedding(1)]),
        SimpleNamespace(embeddings=[_embedding(1)]),
    ]
    table = mem_db.create_table("gemini_multimodal", schema=Photo)
    table.add(pa.table({"image": [b"one", b"two"]}))

    np.testing.assert_array_equal(table.to_arrow()["vector"].to_pylist()[1], [1] * 128)
    matches = table.search("second photo").select(["image"]).limit(1).to_list()
    assert matches[0]["image"] == b"two"
    assert embed_content.call_args.kwargs["contents"] == [
        {"parts": [{"text": "second photo"}]}
    ]


@pytest.mark.parametrize(
    ("embeddings", "message"),
    [
        ([], "0 embeddings for 1 inputs"),
        ([None], "missing embedding values"),
        ([SimpleNamespace(values=None)], "missing embedding values"),
        ([SimpleNamespace(values=[1])], "shape"),
    ],
)
def test_gemini_multimodal_rejects_bad_response(gemini, embeddings, message):
    model, embed_content = gemini
    embed_content.return_value = SimpleNamespace(embeddings=embeddings)

    with pytest.raises(ValueError, match=message):
        model.compute_query_embeddings("query")


def test_gemini_multimodal_skips_empty_sources(gemini):
    model, embed_content = gemini

    assert model.compute_source_embeddings(pa.array([None, ""])) == [None, None]
    assert model.compute_source_embeddings(pa.array([None, b""])) == [None, None]
    assert model.compute_source_embeddings(b"") == [None]
    with pytest.raises(ValueError, match="non-empty query"):
        model.compute_query_embeddings(" ")
    with pytest.raises(ValueError, match="non-empty query"):
        model.compute_query_embeddings(b"")
    embed_content.assert_not_called()


@pytest.mark.parametrize(
    ("values", "expected_message"),
    [
        ([0.1] * 127 + [float("nan")], "non-finite embedding values at index 0"),
        ([0.1] * 127 + [float("inf")], "non-finite embedding values at index 0"),
        ([0.1] * 127 + [1e40], "non-finite embedding values at index 0"),
        ([True] * 128, "non-numeric embedding values at index 0"),
        (["0.1"] * 128, "non-numeric embedding values at index 0"),
    ],
)
def test_gemini_multimodal_rejects_nonfinite_and_nonnumeric_values(
    gemini, values, expected_message
):
    model, embed_content = gemini
    embed_content.return_value = SimpleNamespace(
        embeddings=[SimpleNamespace(values=values)]
    )

    with pytest.raises(ValueError, match=expected_message):
        model.compute_query_embeddings("query")

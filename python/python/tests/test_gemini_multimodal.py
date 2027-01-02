# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pyarrow as pa
import pytest
from pydantic import ValidationError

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


def test_gemini_multimodal_arrow_binary_slices_without_full_copy(monkeypatch):
    import gc
    import sys
    import time
    import tracemalloc
    from types import ModuleType

    from lancedb.embeddings import utils

    class StatusError(Exception):
        def __init__(self, status_code: int):
            super().__init__(f"HTTP {status_code}")
            self.status_code = status_code

    monkeypatch.setattr(
        utils, "time", SimpleNamespace(sleep=lambda _: None, time=time.time)
    )
    monkeypatch.setattr(
        utils, "_wait_for_retry", lambda delay, stop: utils.time.sleep(delay)
    )

    google = ModuleType("google")
    genai = ModuleType("google.genai")
    types = ModuleType("google.genai.types")
    types.EmbedContentConfig = lambda **kwargs: SimpleNamespace(**kwargs)
    types.Part = SimpleNamespace(
        from_text=lambda *, text: {"text": text},
        from_bytes=lambda *, data, mime_type: {
            "inline_data": {"data": data, "mime_type": mime_type}
        },
    )
    types.Content = lambda **kwargs: kwargs
    genai.types = types
    google.genai = genai
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.genai", genai)
    monkeypatch.setitem(sys.modules, "google.genai.types", types)
    monkeypatch.setattr(gemini_text, "attempt_import_or_raise", lambda *_: types)

    # Empty, all-null, and all-empty binary Arrow inputs must skip client init.
    monkeypatch.setattr(
        gemini_text,
        "_gemini_client",
        lambda: (_ for _ in ()).throw(AssertionError("client initialized")),
    )
    empty_func = get_registry().get("gemini-multimodal").create(dim=128, batch_size=1)
    assert (
        empty_func.compute_source_embeddings_with_retry(pa.array([], type=pa.binary()))
        == []
    )
    assert empty_func.compute_source_embeddings_with_retry(
        pa.array([None, None], type=pa.binary())
    ) == [None, None]
    assert empty_func.compute_source_embeddings_with_retry(
        pa.array([b"", None, b""], type=pa.binary())
    ) == [None, None, None]
    assert empty_func.compute_source_embeddings_with_retry(
        pa.array([b"", None], type=pa.binary(0))
    ) == [None, None]

    row_count = 20
    payloads = [bytes([i % 256]) + b"x" * (256 * 1024 - 1) for i in range(row_count)]
    plain_arr = pa.array(payloads, type=pa.binary())
    chunked_with_nulls = pa.chunked_array(
        [
            pa.array([], type=pa.binary()),
            pa.array([None, b"", payloads[0], payloads[1], None], type=pa.binary()),
            pa.array(payloads[2:], type=pa.binary()),
        ]
    )

    for label, arrow_inputs, expected_nulls in [
        ("array", plain_arr, set()),
        ("chunked_with_nulls", chunked_with_nulls, {0, 1, 4}),
    ]:
        first_delta = None
        sizes = []

        def embed_content(*, model, contents, config):
            nonlocal first_delta
            if first_delta is None:
                first_delta = tracemalloc.get_traced_memory()[0] - baseline
            sizes.append(len(contents))
            return SimpleNamespace(
                embeddings=[
                    SimpleNamespace(values=[float(len(sizes))] + [0.0] * 127)
                    for _ in contents
                ]
            )

        client = SimpleNamespace(models=SimpleNamespace(embed_content=embed_content))
        monkeypatch.setattr(gemini_text, "_gemini_client", lambda: client)
        func = (
            get_registry()
            .get("gemini-multimodal")
            .create(dim=128, batch_size=1, max_concurrency=1, max_retries=1)
        )
        gc.collect()
        tracemalloc.start()
        try:
            baseline = tracemalloc.get_traced_memory()[0]
            result = func.compute_source_embeddings_with_retry(arrow_inputs)
        finally:
            tracemalloc.stop()

        assert first_delta is not None
        assert first_delta < 1.5 * 1024 * 1024, (
            f"{label}: allocated {first_delta} bytes before first request"
        )
        assert len(result) == len(arrow_inputs)
        assert {i for i, v in enumerate(result) if v is None} == expected_nulls
        assert sizes == [1] * (len(arrow_inputs) - len(expected_nulls))

    # Retry only the failed slice and preserve row index across array types.
    call_count = 0
    failed_once = False

    def retry_embed(*, model, contents, config):
        nonlocal call_count, failed_once
        call_count += 1
        if call_count == 2 and not failed_once:
            failed_once = True
            raise StatusError(503)
        return SimpleNamespace(
            embeddings=[SimpleNamespace(values=[1.0] + [0.0] * 127) for _ in contents]
        )

    monkeypatch.setattr(
        gemini_text,
        "_gemini_client",
        lambda: SimpleNamespace(models=SimpleNamespace(embed_content=retry_embed)),
    )
    retry_func = (
        get_registry()
        .get("gemini-multimodal")
        .create(dim=128, batch_size=1, max_concurrency=1, max_retries=2)
    )
    large_arr = pa.array([None, b"", payloads[0], payloads[1]], type=pa.large_binary())
    large_res = retry_func.compute_source_embeddings_with_retry(large_arr)
    assert [v is None for v in large_res] == [True, True, False, False]
    assert call_count == 3

    fixed_arr = pa.array(
        [payloads[0], None, payloads[1]], type=pa.binary(len(payloads[0]))
    )
    fixed_res = retry_func.compute_source_embeddings_with_retry(fixed_arr)
    assert [v is None for v in fixed_res] == [False, True, False]

    sliced_arr = pa.array(
        [payloads[0], None, b"", payloads[1], payloads[2]], type=pa.binary()
    ).slice(1, 4)
    sliced_res = retry_func.compute_source_embeddings_with_retry(sliced_arr)
    assert [v is None for v in sliced_res] == [True, True, False, False]

    bad_call = 0

    def bad_vector_embed(*, model, contents, config):
        nonlocal bad_call
        bad_call += 1
        if bad_call == 2:
            return SimpleNamespace(
                embeddings=[SimpleNamespace(values=[float("nan")] + [0.0] * 127)]
            )
        return SimpleNamespace(
            embeddings=[SimpleNamespace(values=[1.0] + [0.0] * 127) for _ in contents]
        )

    monkeypatch.setattr(
        gemini_text,
        "_gemini_client",
        lambda: SimpleNamespace(models=SimpleNamespace(embed_content=bad_vector_embed)),
    )
    bad_func = (
        get_registry()
        .get("gemini-multimodal")
        .create(dim=128, batch_size=1, max_concurrency=1, max_retries=0)
    )
    mixed = pa.array([None, b"", payloads[0], None, payloads[1]], type=pa.binary())
    with pytest.raises(ValueError, match=r"index 4"):
        bad_func.compute_source_embeddings_with_retry(mixed)


@pytest.mark.parametrize("inputs", [["hello"], pa.array([b"image"])])
@pytest.mark.parametrize(
    ("response", "message"),
    [
        (None, "0 embeddings for 1 inputs"),
        (SimpleNamespace(), "0 embeddings for 1 inputs"),
        (SimpleNamespace(embeddings=42), "invalid embeddings payload"),
        (SimpleNamespace(embeddings={0: _embedding(1)}), "invalid embeddings payload"),
    ],
)
def test_multimodal_response_payload(gemini, inputs, response, message):
    model, embed_content = gemini
    embed_content.return_value = response
    with pytest.raises(ValueError, match=message):
        model.compute_source_embeddings(inputs)


@pytest.mark.parametrize("blank", ["", "   "])
def test_gemini_multimodal_rejects_blank_mime_type(blank):
    with pytest.raises(ValidationError, match="mime_type"):
        get_registry().get("gemini-multimodal").create(mime_type=blank)


@pytest.mark.parametrize("value", [True, False])
def test_gemini_multimodal_rejects_bool_dim(value):
    with pytest.raises(ValidationError, match="not bool"):
        get_registry().get("gemini-multimodal").create(dim=value)

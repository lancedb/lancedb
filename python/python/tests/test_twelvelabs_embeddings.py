# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import base64
from functools import partial
import io
import json

import lancedb
import numpy as np
import pytest

from lancedb.embeddings import get_registry
from lancedb.pydantic import LanceModel, Vector


CAT_URL = "https://example.test/cat.jpg"
CAR_URL = "https://example.test/car.jpg"


@pytest.fixture
def provider(monkeypatch):
    provider = get_registry().get("twelvelabs")
    monkeypatch.setattr(provider, "client", None)
    monkeypatch.delenv("TWELVELABS_API_KEY", raising=False)
    return provider


@pytest.fixture
def mock_transport(monkeypatch, provider):
    twelvelabs = pytest.importorskip("twelvelabs")
    import httpx

    requests = []

    def respond(request):
        assert request.method == "POST"
        assert request.url.path == "/v1.3/embed-v2"
        payload = json.loads(request.content)
        requests.append(payload)
        text = payload.get("text", {}).get("input_text")
        url = payload.get("image", {}).get("media_source", {}).get("url")
        leading_values = (
            [0.0, 1.0] if text == "automobile" or url == CAR_URL else [1.0, 0.0]
        )
        return httpx.Response(
            200, json={"data": [{"embedding": leading_values + [0.0] * 510}]}
        )

    with httpx.Client(
        transport=httpx.MockTransport(respond), trust_env=False
    ) as client:
        monkeypatch.delenv("TWELVELABS_BASE_URL", raising=False)
        monkeypatch.setenv("TWELVELABS_API_KEY", "offline-fixture")
        monkeypatch.setattr(
            twelvelabs,
            "TwelveLabs",
            partial(twelvelabs.TwelveLabs, httpx_client=client),
        )
        yield requests


def test_default_model_and_dimensions(provider):
    func = provider.create()
    assert func.name == "marengo3.0"
    assert func.ndims() == 512


@pytest.mark.parametrize("model", ["not-a-model", "Marengo-retrieval-2.7"])
def test_unsupported_models_raise(provider, model):
    func = provider.create(name=model)
    with pytest.raises(ValueError, match="not supported"):
        func.ndims()
    with pytest.raises(ValueError, match="not supported"):
        func.compute_query_embeddings("hello")


def test_api_key_is_sensitive(provider):
    assert "api_key" in provider.sensitive_keys()


@pytest.mark.parametrize("api_key", [None, ""])
def test_missing_api_key_raises(provider, monkeypatch, api_key):
    if api_key is not None:
        monkeypatch.setenv("TWELVELABS_API_KEY", api_key)
    with pytest.raises(ValueError, match="TWELVELABS_API_KEY"):
        provider.create().compute_query_embeddings("hello")


def test_image_sources_and_text_query(provider, mock_transport, tmp_path):
    func = provider.create(max_retries=0)

    class ImageRow(LanceModel):
        url: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("images", schema=ImageRow)
    table.add([{"url": CAT_URL}, {"url": CAR_URL}])
    assert table.schema.field("vector").type.list_size == 512
    [result] = table.search("automobile").limit(1).to_list()
    assert result["url"] == CAR_URL
    assert mock_transport == [
        {
            "model_name": "marengo3.0",
            "input_type": "image",
            "image": {"media_source": {"url": CAT_URL}},
        },
        {
            "model_name": "marengo3.0",
            "input_type": "image",
            "image": {"media_source": {"url": CAR_URL}},
        },
        {
            "model_name": "marengo3.0",
            "input_type": "text",
            "text": {"input_text": "automobile"},
        },
    ]


@pytest.mark.parametrize("kind", ["path", "bytes", "pillow"])
def test_local_images(provider, mock_transport, tmp_path, kind):
    if kind == "pillow":
        image_module = pytest.importorskip("PIL.Image")
        value = image_module.new("RGBA", (128, 128), (100, 200, 50, 127))
    else:
        # The transport treats an already encoded image as opaque bytes.
        encoded = b"image bytes"
        if kind == "path":
            value = tmp_path / "sample.png"
            value.write_bytes(encoded)
        else:
            value = encoded

    [vector] = provider.create(max_retries=0).compute_query_embeddings(value)
    np.testing.assert_array_equal(vector, [1.0] + [0.0] * 511)
    [request] = mock_transport
    assert request["model_name"] == "marengo3.0"
    assert request["input_type"] == "image"
    source = request["image"]["media_source"]
    assert set(source) == {"base64_string"}
    uploaded = base64.b64decode(source["base64_string"], validate=True)
    if kind == "pillow":
        with image_module.open(io.BytesIO(uploaded)) as image:
            assert image.format == "PNG"
            assert image.getpixel((0, 0)) == (100, 200, 50, 127)
    else:
        assert uploaded == encoded

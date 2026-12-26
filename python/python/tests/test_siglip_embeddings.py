# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import io
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest

from lancedb.embeddings import siglip
from lancedb.embeddings.siglip import SigLipEmbeddings
from lancedb.pydantic import LanceModel, Vector


def test_siglip_pathlike_source(tmp_path):
    Image = pytest.importorskip("PIL.Image")
    path = tmp_path / "photo.png"
    Image.new("RGB", (2, 2), "red").save(path)
    func = SigLipEmbeddings.model_construct()
    assert func.sanitize_input(path) == [path]
    assert func._to_pil(path).getpixel((0, 0)) == (255, 0, 0)


class _Tensor(np.ndarray):
    def to(self, device=None):
        return self

    cpu = detach = to

    def norm(self, *, dim, keepdim):
        return np.linalg.norm(self, axis=dim, keepdims=keepdim)

    def numpy(self):
        return np.asarray(self)


class _Encoding(dict):
    def to(self, device):
        return self


@pytest.mark.filterwarnings("ignore:SigLip embeddings are deprecated")
def test_siglip_uses_an_assigned_model(monkeypatch: pytest.MonkeyPatch, mem_db):
    vectors = {"first": [[1.0, 0.0]], "second": [[0.0, 1.0]]}

    class Model:
        def __init__(self, name: str) -> None:
            self.vector = np.array(vectors[name], dtype=np.float32).view(_Tensor)

        def to(self, device: str) -> None:
            self.device = device

        def eval(self) -> None:
            pass

        def get_text_features(self, **_: Any) -> _Tensor:
            return self.vector

    modules = {
        "torch": SimpleNamespace(no_grad=nullcontext),
        "transformers": SimpleNamespace(
            AutoProcessor=SimpleNamespace(from_pretrained=lambda _: _Encoding),
            SiglipModel=SimpleNamespace(from_pretrained=Model),
        ),
    }
    monkeypatch.setattr(
        siglip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    func: Any = SigLipEmbeddings.create(model_name="first")
    assert func.ndims() == 2
    func.model_name = "second"
    assert func.generate_text_embeddings("same").tolist() == [0.0, 1.0]
    model = func._model
    func.normalize = False
    assert func._model is model
    func.device = "cuda"
    assert func.generate_text_embeddings("same").tolist() == [0.0, 1.0]
    assert func._model.device == "cuda"
    with pytest.raises(KeyError):
        func.model_name = "missing"

    class Doc(LanceModel):
        text: str = func.SourceField()
        vector: Vector(2) = func.VectorField()

    table = mem_db.create_table("docs", schema=Doc)
    [vector] = func.compute_query_embeddings("same")
    table.add([{"text": "same", "vector": vector}])
    assert table.search("same").to_list()[0]["_distance"] == 0.0


@pytest.mark.parametrize("output_type", ["tensor", "model_output", "tuple"])
def test_siglip_extracts_pooled_features(output_type: str) -> None:
    tensor = np.array([[3.0, 4.0]], dtype=np.float32).view(_Tensor)
    output: Any = tensor
    if output_type == "model_output":
        output = SimpleNamespace(pooler_output=tensor)
    elif output_type == "tuple":
        output = (np.zeros((1, 1, 2)).view(_Tensor), tensor)

    provider: Any = SigLipEmbeddings.model_construct()
    provider._torch = SimpleNamespace(no_grad=nullcontext)
    provider._processor = lambda **_: _Encoding(input_ids=tensor)
    provider._model = SimpleNamespace(
        get_text_features=lambda **_: output,
        get_image_features=lambda _: output,
    )
    np.testing.assert_allclose(provider.generate_text_embeddings("hello"), [0.6, 0.8])
    np.testing.assert_allclose(provider._encode_and_normalize_image(tensor), [0.6, 0.8])


def _make_siglip_provider(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, list[Any]]:
    provider: Any = SigLipEmbeddings.model_construct()
    processed_images: list[Any] = []

    def fake_processor(*, images: Any, return_tensors: str) -> dict[str, Any]:
        assert return_tensors == "pt"
        processed_images.append(images)
        return {"pixel_values": images}

    monkeypatch.setattr(provider, "_processor", fake_processor, raising=False)
    monkeypatch.setattr(
        provider,
        "_encode_and_normalize_image",
        lambda _image_tensor: np.array([1.0, 0.0], dtype=np.float32),
    )
    return provider, processed_images


def _install_pil_handle_tracker(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[dict[str, Any]], dict[int, dict[str, int]], list[io.BytesIO]]:
    Image = pytest.importorskip("PIL.Image")
    ImageFile = pytest.importorskip("PIL.ImageFile")

    opened_handles: list[dict[str, Any]] = []
    lifecycle_counts: dict[int, dict[str, int]] = {}
    bytes_streams: list[io.BytesIO] = []

    def _counts_for(img: Any) -> dict[str, int]:
        return lifecycle_counts.setdefault(id(img), {"exit": 0, "close": 0})

    real_image_exit = Image.Image.__exit__
    real_image_close = Image.Image.close
    real_file_exit = ImageFile.ImageFile.__exit__
    real_file_close = ImageFile.ImageFile.close
    real_open = Image.open

    def tracked_image_exit(self: Any, *args: Any) -> None:
        _counts_for(self)["exit"] += 1
        return real_image_exit(self, *args)

    def tracked_image_close(self: Any) -> None:
        _counts_for(self)["close"] += 1
        return real_image_close(self)

    def tracked_file_exit(self: Any, *args: Any) -> None:
        _counts_for(self)["exit"] += 1
        return real_file_exit(self, *args)

    def tracked_file_close(self: Any) -> None:
        _counts_for(self)["close"] += 1
        return real_file_close(self)

    def tracked_open(*args: Any, **kwargs: Any) -> Any:
        source_arg = args[0] if args else kwargs.get("fp")
        if isinstance(source_arg, io.BytesIO):
            bytes_streams.append(source_arg)
        handle = real_open(*args, **kwargs)
        counts = _counts_for(handle)
        opened_handles.append(
            {
                "handle": handle,
                "fp": getattr(handle, "fp", None),
                "counts": counts,
            }
        )
        return handle

    monkeypatch.setattr(Image.Image, "__exit__", tracked_image_exit)
    monkeypatch.setattr(Image.Image, "close", tracked_image_close)
    monkeypatch.setattr(ImageFile.ImageFile, "__exit__", tracked_file_exit)
    monkeypatch.setattr(ImageFile.ImageFile, "close", tracked_file_close)
    monkeypatch.setattr(Image, "open", tracked_open)
    return opened_handles, lifecycle_counts, bytes_streams


def _write_png(
    tmp_path: Path, name: str = "sample.png", mode: str = "RGBA"
) -> tuple[Path, bytes]:
    Image = pytest.importorskip("PIL.Image")
    png_path = tmp_path / name
    color = (255, 0, 0, 255) if mode == "RGBA" else (255, 0, 0)
    Image.new(mode, (4, 4), color=color).save(png_path, format="PNG")
    return png_path, png_path.read_bytes()


@pytest.mark.parametrize("source_kind", ["path", "file_uri", "bytes", "https"])
def test_siglip_to_pil_closes_opened_image_handles_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_kind: str
) -> None:
    png_path, png_bytes = _write_png(tmp_path)
    provider: Any = SigLipEmbeddings.model_construct()
    if source_kind == "https":
        monkeypatch.setattr(provider, "_fetch_image_url", lambda _url: png_bytes)

    opened_handles, _, bytes_streams = _install_pil_handle_tracker(monkeypatch)

    source: str | bytes
    if source_kind == "path":
        source = str(png_path)
    elif source_kind == "file_uri":
        source = png_path.as_uri()
    elif source_kind == "bytes":
        source = png_bytes
    else:
        source = "https://images.example/sample.png"

    result = provider._to_pil(source)
    assert result.mode == "RGB"
    assert result.size == (4, 4)

    assert len(opened_handles) == 1
    entry = opened_handles[0]
    assert entry["counts"]["exit"] == 1
    assert entry["handle"].fp is None
    assert entry["fp"] is not None
    assert entry["fp"].closed is True
    if source_kind in ("bytes", "https"):
        assert isinstance(entry["fp"], io.BytesIO)
        assert bytes_streams == [entry["fp"]]
    else:
        assert bytes_streams == []

    # Returned RGB image remains usable with callers that enter it as a context manager.
    with result as entered:
        assert entered.size == (4, 4)


@pytest.mark.parametrize("source_kind", ["path", "file_uri", "bytes"])
def test_siglip_generate_image_embedding_closes_opened_handles_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_kind: str
) -> None:
    png_path, png_bytes = _write_png(tmp_path)
    provider, processed_images = _make_siglip_provider(monkeypatch)
    opened_handles, _, bytes_streams = _install_pil_handle_tracker(monkeypatch)

    source: str | bytes
    if source_kind == "path":
        source = str(png_path)
    elif source_kind == "file_uri":
        source = png_path.as_uri()
    else:
        source = png_bytes

    embedding = provider.generate_image_embedding(source)
    assert embedding.tolist() == [1.0, 0.0]
    assert len(processed_images) == 1
    assert processed_images[0].mode == "RGB"

    assert len(opened_handles) == 1
    entry = opened_handles[0]
    assert entry["counts"]["exit"] == 1
    assert entry["handle"].fp is None
    assert entry["fp"] is not None
    assert entry["fp"].closed is True
    if source_kind == "bytes":
        assert isinstance(entry["fp"], io.BytesIO)
        assert bytes_streams == [entry["fp"]]
    else:
        assert bytes_streams == []


def test_siglip_does_not_close_caller_owned_pil_images(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    Image = pytest.importorskip("PIL.Image")
    rgb_path, _ = _write_png(tmp_path, name="rgb.png", mode="RGB")

    # Open the caller-owned file-backed image before tracking Image.open.
    caller_rgb = Image.open(rgb_path)
    caller_rgba = Image.new("RGBA", (4, 4), color=(10, 20, 30, 255))
    try:
        provider, processed_images = _make_siglip_provider(monkeypatch)
        opened_handles, lifecycle_counts, bytes_streams = _install_pil_handle_tracker(
            monkeypatch
        )

        rgb_out = provider._to_pil(caller_rgb)
        assert rgb_out is caller_rgb
        assert caller_rgb.fp is not None
        assert not caller_rgb.fp.closed

        rgba_out = provider._to_pil(caller_rgba)
        assert rgba_out is not caller_rgba
        assert rgba_out.mode == "RGB"

        emb_rgb = provider.generate_image_embedding(caller_rgb)
        emb_rgba = provider.generate_image_embedding(caller_rgba)
        assert emb_rgb.tolist() == [1.0, 0.0]
        assert emb_rgba.tolist() == [1.0, 0.0]
        assert len(processed_images) == 2

        assert opened_handles == []
        assert bytes_streams == []
        assert lifecycle_counts.get(id(caller_rgb), {"exit": 0, "close": 0}) == {
            "exit": 0,
            "close": 0,
        }
        assert lifecycle_counts.get(id(caller_rgba), {"exit": 0, "close": 0}) == {
            "exit": 0,
            "close": 0,
        }
        assert caller_rgb.fp is not None
        assert not caller_rgb.fp.closed
    finally:
        caller_rgb.close()
        caller_rgba.close()


@pytest.mark.parametrize("source_kind", ["bytes", "https"])
@pytest.mark.parametrize("failure_kind", ["open_error", "convert_error"])
def test_siglip_to_pil_closes_bytes_stream_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_kind: str,
    failure_kind: str,
) -> None:
    Image = pytest.importorskip("PIL.Image")
    PIL = pytest.importorskip("PIL")

    provider: Any = SigLipEmbeddings.model_construct()
    if failure_kind == "open_error":
        payload = b"not-a-valid-image"
        expected_exc: type[Exception] = PIL.UnidentifiedImageError
    else:
        _, payload = _write_png(tmp_path)
        expected_exc = RuntimeError

    if source_kind == "https":
        monkeypatch.setattr(provider, "_fetch_image_url", lambda _url: payload)
        source: str | bytes = "https://images.example/sample.png"
    else:
        source = payload

    opened_handles, _, bytes_streams = _install_pil_handle_tracker(monkeypatch)
    if failure_kind == "convert_error":

        def fail_convert(self: Any, *_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("convert failed")

        monkeypatch.setattr(Image.Image, "convert", fail_convert)

    with pytest.raises(expected_exc):
        provider._to_pil(source)

    assert len(bytes_streams) == 1
    assert bytes_streams[0].closed is True

    if failure_kind == "open_error":
        assert opened_handles == []
    else:
        assert len(opened_handles) == 1
        entry = opened_handles[0]
        assert entry["counts"]["exit"] == 1
        assert entry["handle"].fp is None
        assert entry["fp"] is bytes_streams[0]


@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
@pytest.mark.parametrize("mode", ["RGB", "RGBA"])
def test_siglip_single_pil_source(monkeypatch, method, mode):
    Image = pytest.importorskip("PIL.Image")
    provider, processed_images = _make_siglip_provider(monkeypatch)
    provider.max_retries = 0
    with Image.new(mode, (2, 2)) as image:
        vectors = getattr(provider, method)(image)
        assert len(vectors) == 1
        assert vectors[0].tolist() == [1.0, 0.0]
        assert len(processed_images) == 1
        assert processed_images[0].mode == "RGB"
        assert image.getpixel((0, 0)) is not None


@pytest.mark.parametrize("normalize", [True, False])
def test_siglip_zero_features(normalize):
    provider = SigLipEmbeddings.model_construct(normalize=normalize)
    features = np.zeros((1, 2), dtype=np.float32).view(_Tensor)
    if normalize:
        with np.errstate(invalid="ignore"), pytest.raises(ValueError, match="SigLIP"):
            provider._feature_vector(features)
    else:
        np.testing.assert_array_equal(provider._feature_vector(features), [0, 0])


@pytest.mark.parametrize("value", [np.nan, np.inf, -np.inf])
def test_siglip_nonfinite_unscaled_features(value):
    provider = SigLipEmbeddings.model_construct(normalize=False)
    features = np.array([[value, 1.0]], dtype=np.float32).view(_Tensor)
    with pytest.raises(ValueError, match="SigLIP.*non-finite"):
        provider._feature_vector(features)


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
def test_clip_single_feature_axis(provider):
    from lancedb.embeddings import get_registry

    func = get_registry().get(provider).model_construct(normalize=False)
    vector = func._feature_vector(np.array([[2.0]]).view(_Tensor))
    assert vector.shape == (1,)
    np.testing.assert_array_equal(vector, [2.0])


@pytest.mark.parametrize(
    ("update", "expected_width"),
    [
        ({"model_name": "second-model"}, 3),
        ({"device": "cuda"}, 2),
    ],
    ids=["model_name", "device"],
)
def test_siglip_model_copy_reloads_backend(monkeypatch, update, expected_width):
    from unittest.mock import MagicMock

    from lancedb.embeddings import get_registry, siglip

    class _Encoding(dict):
        def to(self, device):
            self["device"] = device
            return self

    def load_processor(name):
        processor = MagicMock(name=f"processor:{name}")
        processor.side_effect = lambda **_: _Encoding(input_ids="tokens")
        return processor

    def load_model(name):
        width = 2 if name == "first-model" else 3
        model = MagicMock(name=f"model:{name}")
        model.get_text_features.return_value = np.ones(
            (1, width), dtype=np.float32
        ).view(_Tensor)
        return model

    transformers_mod = SimpleNamespace(
        AutoProcessor=SimpleNamespace(
            from_pretrained=MagicMock(side_effect=load_processor)
        ),
        SiglipModel=SimpleNamespace(from_pretrained=MagicMock(side_effect=load_model)),
    )
    modules = {
        "transformers": transformers_mod,
        "torch": SimpleNamespace(no_grad=nullcontext),
    }
    monkeypatch.setattr(
        siglip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )

    with pytest.warns(DeprecationWarning, match="SigLip"):
        provider = (
            get_registry()
            .get("siglip")
            .create(model_name="first-model", device="cpu", normalize=False)
        )
    assert provider.ndims() == 2

    updated = provider.model_copy(update=update)

    assert updated.ndims() == expected_width
    assert updated.compute_query_embeddings("hello")[0].shape == (expected_width,)
    transformers_mod.AutoProcessor.from_pretrained.assert_called_with(
        updated.model_name
    )
    transformers_mod.SiglipModel.from_pretrained.assert_called_with(updated.model_name)
    assert updated._processor is not provider._processor
    assert updated._model is not provider._model
    updated._model.to.assert_called_once_with(updated.device)
    updated._model.eval.assert_called_once_with()
    provider._model.to.assert_called_once_with("cpu")
    assert provider.ndims() == 2
    assert provider.compute_query_embeddings("hello")[0].shape == (2,)

    unchanged = updated.model_copy(update={"batch_size": 2, "normalize": True})
    assert unchanged.ndims() == expected_width
    assert unchanged._model is updated._model
    assert unchanged._processor is updated._processor
    assert transformers_mod.SiglipModel.from_pretrained.call_count == 2


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
@pytest.mark.parametrize("scale", [1e20, 1e-30])
def test_clip_extreme_scale(provider, scale):
    from lancedb.embeddings import get_registry

    func = get_registry().get(provider).model_construct(normalize=True)
    features = np.array([[3 * scale, 4 * scale]], dtype=np.float32).view(_Tensor)
    with np.errstate(all="ignore"):
        result = func._feature_vector(features)
    np.testing.assert_allclose(result, [0.6, 0.8], rtol=1e-6)


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
@pytest.mark.parametrize("shape", [(2, 3), (0,), ()])
def test_clip_probe_width(monkeypatch, provider, shape):
    from lancedb.embeddings import get_registry

    cls = get_registry().get(provider)
    func = cls.model_construct()
    func._ndims = None
    responses = iter([np.ones(shape), np.ones(3)])
    monkeypatch.setattr(
        cls, "generate_text_embeddings", lambda self, text: next(responses)
    )
    with pytest.raises(ValueError, match="shape"):
        func.ndims()
    assert func.ndims() == func.ndims() == 3


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
@pytest.mark.parametrize("normalize", [False, True])
def test_clip_rejects_masked_and_bool_features(provider, normalize):
    from lancedb.embeddings import get_registry

    class _FakeArrayFeatures:
        def __init__(self, arr):
            self._arr = arr

        def cpu(self):
            return self

        def detach(self):
            return self

        def numpy(self):
            return self._arr

    func = get_registry().get(provider).model_construct(normalize=normalize)
    for bad in (
        np.ma.array([[np.nan, 1.0]], mask=[[True, False]]),
        np.array([[True, False]], dtype=bool),
    ):
        with pytest.raises(ValueError, match="non-numeric or masked"):
            func._feature_vector(_FakeArrayFeatures(bad))


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
def test_clip_rejects_out_of_float32_range_and_accepts_float16(provider):
    from lancedb.embeddings import get_registry

    class _FakeArrayFeatures:
        def __init__(self, arr):
            self._arr = arr

        def cpu(self):
            return self

        def detach(self):
            return self

        def numpy(self):
            return self._arr

    func = get_registry().get(provider).model_construct(normalize=False)
    for bad_val in (1e39, -1e39):
        arr = np.array([[bad_val, 1.0]], dtype=np.float64)
        with pytest.raises(ValueError, match="float32 range"):
            func._feature_vector(_FakeArrayFeatures(arr))

    ok_f16 = np.array([[1.0, 2.0]], dtype=np.float16)
    out = func._feature_vector(_FakeArrayFeatures(ok_f16))
    np.testing.assert_array_equal(out, np.array([1.0, 2.0], dtype=np.float16))

    ok_unmasked = np.ma.array([[1.0, 2.0]], mask=[[False, False]])
    out_unmasked = func._feature_vector(_FakeArrayFeatures(ok_unmasked))
    np.testing.assert_array_equal(out_unmasked, [1.0, 2.0])

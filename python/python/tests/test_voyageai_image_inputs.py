# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import base64
from io import BytesIO
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from lancedb.embeddings import get_registry
from lancedb.embeddings import voyageai as voyageai_module
from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction, transform_input


@pytest.mark.parametrize("model_name", ["voyage-multimodal-3", "voyage-multimodal-3.5"])
@pytest.mark.parametrize("input_kind", ["pil", "bytes", "path"])
@pytest.mark.parametrize(
    "mode,color,expected_rgb",
    [
        ("RGBA", (64, 128, 192, 128), (64, 128, 192)),
        ("LA", (96, 128), (96, 96, 96)),
        ("P", 0, (64, 128, 192)),
        ("RGB", (64, 128, 192), (64, 128, 192)),
    ],
)
def test_multimodal_source_embeddings_encode_image_modes(
    model_name, input_kind, mode, color, expected_rgb, tmp_path, monkeypatch
):
    Image = pytest.importorskip("PIL.Image")
    image = Image.new(mode, (8, 6), color)
    if mode == "P":
        image.putpalette([64, 128, 192] + [0, 0, 0] * 255)
        image.info["transparency"] = 0
    original_pixels = image.tobytes()
    image_input = image
    if input_kind != "pil":
        png = BytesIO()
        image.save(png, format="PNG")
        if input_kind == "bytes":
            image_input = png.getvalue()
        else:
            image_input = tmp_path / "image.png"
            image_input.write_bytes(png.getvalue())

    client = MagicMock()
    client.multimodal_embed.return_value.embeddings = [[0.1, 0.2]]
    monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", client)
    func = get_registry().get("voyageai").create(name=model_name)

    assert func.compute_source_embeddings(image_input) == [[0.1, 0.2]]

    client.multimodal_embed.assert_called_once()
    request = client.multimodal_embed.call_args.kwargs
    assert request["model"] == model_name
    assert request["input_type"] == "document"
    assert len(request["inputs"]) == 1
    (content,) = request["inputs"][0]["content"]
    assert content["type"] == "image_base64"
    prefix, encoded = content["image_base64"].split(",", 1)
    assert prefix == "data:image/jpeg;base64"
    with Image.open(BytesIO(base64.b64decode(encoded, validate=True))) as decoded:
        assert decoded.format == "JPEG"
        assert decoded.mode == "RGB"
        assert decoded.size == (8, 6)
        assert decoded.getpixel((0, 0)) == pytest.approx(expected_rgb, abs=3)
    assert image.mode == mode
    assert image.tobytes() == original_pixels
    client.embed.assert_not_called()


@pytest.mark.parametrize("input_kind", ["bytes", "path"])
def test_multimodal_source_embeddings_reject_invalid_image(
    input_kind, tmp_path, monkeypatch
):
    PIL = pytest.importorskip("PIL")
    image_input = b"not an image"
    if input_kind == "path":
        image_input = tmp_path / "invalid.png"
        image_input.write_bytes(b"not an image")

    client = MagicMock()
    monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", client)
    func = get_registry().get("voyageai").create(name="voyage-multimodal-3")

    with pytest.raises(PIL.UnidentifiedImageError):
        func.compute_source_embeddings(image_input)

    client.multimodal_embed.assert_not_called()
    client.embed.assert_not_called()


def test_multimodal_source_embeddings_encode_video_path_as_data_url(
    tmp_path, monkeypatch
):
    pytest.importorskip("PIL.Image")
    video_bytes = b"\x00\x00\x00\x18ftypmp42 fake video"
    video_path = tmp_path / "clip.mp4"
    video_path.write_bytes(video_bytes)

    client = MagicMock()
    client.multimodal_embed.return_value.embeddings = [[0.1, 0.2]]
    monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", client)
    func = get_registry().get("voyageai").create(name="voyage-multimodal-3.5")

    assert func.compute_source_embeddings(video_path) == [[0.1, 0.2]]

    client.multimodal_embed.assert_called_once()
    (item,) = client.multimodal_embed.call_args.kwargs["inputs"]
    encoded = base64.b64encode(video_bytes).decode("utf-8")
    assert item["content"] == [
        {
            "type": "video_base64",
            "video_base64": f"data:video/mp4;base64,{encoded}",
        }
    ]


@pytest.mark.parametrize("input_kind", ["path", "url"])
def test_multimodal_source_embeddings_send_gif_as_image(
    tmp_path, monkeypatch, input_kind
):
    image_module = pytest.importorskip("PIL.Image")
    if input_kind == "path":
        source = tmp_path / "cat.gif"
        image_module.new("RGB", (4, 3), "red").save(source)
    else:
        source = "https://example.com/cat.gif"

    client = MagicMock()
    client.multimodal_embed.return_value.embeddings = [[0.1, 0.2]]
    monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", client)
    func = get_registry().get("voyageai").create(name="voyage-multimodal-3.5")

    assert func.compute_source_embeddings([source]) == [[0.1, 0.2]]

    client.multimodal_embed.assert_called_once()
    (item,) = client.multimodal_embed.call_args.kwargs["inputs"]
    (content,) = item["content"]
    if input_kind == "url":
        assert content == {"type": "image_url", "image_url": source}
    else:
        assert content["type"] == "image_base64"
        prefix, encoded = content["image_base64"].split(",")
        assert prefix == "data:image/jpeg;base64"
        with image_module.open(BytesIO(base64.b64decode(encoded))) as image:
            assert (image.format, image.size) == ("JPEG", (4, 3))


def _install_handle_tracker(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    dict[int, dict[str, int]],
    list[BytesIO],
]:
    Image = pytest.importorskip("PIL.Image")
    ImageFile = pytest.importorskip("PIL.ImageFile")

    opened_handles: list[dict[str, Any]] = []
    converted_images: list[dict[str, Any]] = []
    lifecycle_counts: dict[int, dict[str, int]] = {}
    bytes_streams: list[BytesIO] = []

    def _counts_for(img: Any) -> dict[str, int]:
        return lifecycle_counts.setdefault(id(img), {"exit": 0, "close": 0})

    real_image_exit = Image.Image.__exit__
    real_image_close = Image.Image.close
    real_file_exit = ImageFile.ImageFile.__exit__
    real_file_close = ImageFile.ImageFile.close
    real_open = Image.open
    real_convert = Image.Image.convert
    real_bytes_io = BytesIO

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

    def tracked_convert(self: Any, *args: Any, **kwargs: Any) -> Any:
        converted = real_convert(self, *args, **kwargs)
        converted_images.append(
            {
                "source": self,
                "converted": converted,
                "counts": _counts_for(converted),
            }
        )
        return converted

    def tracked_bytes_io(*args: Any, **kwargs: Any) -> BytesIO:
        stream = real_bytes_io(*args, **kwargs)
        bytes_streams.append(stream)
        return stream

    monkeypatch.setattr(Image.Image, "__exit__", tracked_image_exit)
    monkeypatch.setattr(Image.Image, "close", tracked_image_close)
    monkeypatch.setattr(ImageFile.ImageFile, "__exit__", tracked_file_exit)
    monkeypatch.setattr(ImageFile.ImageFile, "close", tracked_file_close)
    monkeypatch.setattr(Image, "open", tracked_open)
    monkeypatch.setattr(Image.Image, "convert", tracked_convert)
    monkeypatch.setattr(voyageai_module, "BytesIO", tracked_bytes_io)
    return opened_handles, converted_images, lifecycle_counts, bytes_streams


def _make_png_bytes(mode: str = "RGBA") -> bytes:
    Image = pytest.importorskip("PIL.Image")
    color = (64, 128, 192, 128) if mode == "RGBA" else (64, 128, 192)
    with BytesIO() as buf:
        with Image.new(mode, (8, 6), color) as img:
            img.save(buf, format="PNG")
        return buf.getvalue()


@pytest.mark.parametrize("input_kind", ["bytes", "path"])
def test_transform_input_closes_owned_handles_on_success(
    input_kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    png_bytes = _make_png_bytes("RGBA")
    image_input: bytes | Path = png_bytes
    if input_kind == "path":
        image_input = tmp_path / "sample.png"
        image_input.write_bytes(png_bytes)

    opened_handles, converted_images, _, bytes_streams = _install_handle_tracker(
        monkeypatch
    )

    result = transform_input(image_input)
    assert result["content"][0]["type"] == "image_base64"

    assert len(opened_handles) == 1
    opened_entry = opened_handles[0]
    assert opened_entry["counts"]["exit"] == 1
    assert opened_entry["counts"]["close"] >= 1
    assert opened_entry["handle"].fp is None
    assert opened_entry["fp"] is not None
    assert opened_entry["fp"].closed is True

    assert len(converted_images) == 1
    converted_entry = converted_images[0]
    assert converted_entry["counts"]["close"] >= 1
    with pytest.raises(ValueError, match="closed image"):
        converted_entry["converted"].tobytes()

    expected_streams = 2 if input_kind == "bytes" else 1
    assert len(bytes_streams) == expected_streams
    assert all(stream.closed for stream in bytes_streams)


@pytest.mark.parametrize("input_kind", ["bytes", "path"])
@pytest.mark.parametrize("failure_kind", ["open_error", "convert_error", "save_error"])
def test_transform_input_closes_owned_handles_on_error(
    input_kind: str,
    failure_kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    Image = pytest.importorskip("PIL.Image")
    PIL = pytest.importorskip("PIL")

    payload = b"not an image" if failure_kind == "open_error" else _make_png_bytes()
    image_input: bytes | Path = payload
    if input_kind == "path":
        image_input = tmp_path / "input.png"
        image_input.write_bytes(payload)

    opened_handles, converted_images, _, bytes_streams = _install_handle_tracker(
        monkeypatch
    )

    if failure_kind == "convert_error":

        def fail_convert(self: Any, *_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("convert failed")

        monkeypatch.setattr(Image.Image, "convert", fail_convert)
        expected_exc: type[Exception] = RuntimeError
    elif failure_kind == "save_error":

        def fail_save(self: Any, *_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("save failed")

        monkeypatch.setattr(Image.Image, "save", fail_save)
        expected_exc = RuntimeError
    else:
        expected_exc = PIL.UnidentifiedImageError

    with pytest.raises(expected_exc):
        transform_input(image_input)

    assert all(stream.closed for stream in bytes_streams)
    if input_kind == "bytes":
        assert len(bytes_streams) >= 1

    if failure_kind == "open_error":
        assert opened_handles == []
    else:
        assert len(opened_handles) == 1
        opened_entry = opened_handles[0]
        assert opened_entry["counts"]["exit"] == 1
        assert opened_entry["counts"]["close"] >= 1
        assert opened_entry["handle"].fp is None
        assert opened_entry["fp"] is not None
        assert opened_entry["fp"].closed is True

    if failure_kind == "save_error":
        assert len(converted_images) == 1
        assert converted_images[0]["counts"]["close"] >= 1


@pytest.mark.parametrize("mode", ["RGB", "RGBA"])
@pytest.mark.parametrize("failure_kind", [None, "convert_error", "save_error"])
def test_transform_input_keeps_caller_pil_image_open(
    mode: str,
    failure_kind: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    Image = pytest.importorskip("PIL.Image")

    png_bytes = _make_png_bytes(mode)
    with Image.open(BytesIO(png_bytes)) as reference:
        expected_pixels = reference.tobytes()

    caller_stream = BytesIO(png_bytes)
    caller_image = Image.open(caller_stream)
    try:
        opened_handles, converted_images, lifecycle_counts, bytes_streams = (
            _install_handle_tracker(monkeypatch)
        )

        if failure_kind == "convert_error":

            def fail_convert(self: Any, *_args: Any, **_kwargs: Any) -> Any:
                raise RuntimeError("convert failed")

            monkeypatch.setattr(Image.Image, "convert", fail_convert)
            with pytest.raises(RuntimeError, match="convert failed"):
                transform_input(caller_image)
        elif failure_kind == "save_error":

            def fail_save(self: Any, *_args: Any, **_kwargs: Any) -> None:
                raise RuntimeError("save failed")

            monkeypatch.setattr(Image.Image, "save", fail_save)
            with pytest.raises(RuntimeError, match="save failed"):
                transform_input(caller_image)
        else:
            result = transform_input(caller_image)
            assert result["content"][0]["type"] == "image_base64"

        assert opened_handles == []
        assert lifecycle_counts.get(id(caller_image), {"exit": 0, "close": 0}) == {
            "exit": 0,
            "close": 0,
        }
        assert not caller_stream.closed
        assert caller_image.tobytes() == expected_pixels
        assert caller_stream not in bytes_streams
        assert all(stream.closed for stream in bytes_streams)

        if failure_kind != "convert_error":
            assert len(converted_images) == 1
            converted_entry = converted_images[0]
            assert converted_entry["converted"] is not caller_image
            assert converted_entry["counts"]["close"] >= 1
    finally:
        caller_image.close()
        caller_stream.close()


def test_transform_input_does_not_close_caller_image_when_convert_returns_self(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    Image = pytest.importorskip("PIL.Image")

    caller_image = Image.new("RGB", (8, 6), (64, 128, 192))
    try:
        original_pixels = caller_image.tobytes()
        _, _, lifecycle_counts, bytes_streams = _install_handle_tracker(monkeypatch)
        monkeypatch.setattr(Image.Image, "convert", lambda self, *_a, **_kw: self)

        result = transform_input(caller_image)
        assert result["content"][0]["type"] == "image_base64"
        assert lifecycle_counts.get(id(caller_image), {"exit": 0, "close": 0}) == {
            "exit": 0,
            "close": 0,
        }
        assert caller_image.tobytes() == original_pixels
        assert len(bytes_streams) == 1
        assert bytes_streams[0].closed is True
    finally:
        caller_image.close()


def _make_padded_png_bytes(index: int, pad_bytes: int = 256 * 1024) -> bytes:
    from PIL import Image
    from PIL.PngImagePlugin import PngInfo

    info = PngInfo()
    info.add_text("id", f"{index:04d}")
    info.add_text("pad", "x" * pad_bytes)
    with BytesIO() as buffer:
        Image.new("RGB", (1, 1), color=(index % 256, 0, 0)).save(
            buffer, format="PNG", pnginfo=info
        )
        return buffer.getvalue()


def test_voyageai_multimodal_arrow_binary_slices_without_full_copy(monkeypatch):
    import gc
    import time
    import tracemalloc
    from types import SimpleNamespace
    from unittest.mock import patch

    import pyarrow as pa

    from lancedb.embeddings import utils

    pytest.importorskip("PIL.Image")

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

    # Empty and all-null binary Arrow inputs must skip client initialization.
    monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", None)
    empty_func = (
        get_registry().get("voyageai").create(name="voyage-multimodal-3", batch_size=1)
    )
    with patch.object(
        type(empty_func),
        "_get_client",
        side_effect=AssertionError("client initialized"),
    ):
        assert (
            empty_func.compute_source_embeddings_with_retry(
                pa.array([], type=pa.binary())
            )
            == []
        )
        assert (
            empty_func.compute_source_embeddings_with_retry(
                pa.chunked_array([], type=pa.binary())
            )
            == []
        )
        assert empty_func.compute_source_embeddings_with_retry(
            pa.array([None, None], type=pa.binary())
        ) == [None, None]

    row_count = 20
    payloads = [_make_padded_png_bytes(i) for i in range(row_count)]
    plain_arr = pa.array(payloads, type=pa.binary())
    chunked_with_nulls = pa.chunked_array(
        [
            pa.array([], type=pa.binary()),
            pa.array([None, payloads[0], payloads[1], None], type=pa.binary()),
            pa.array(payloads[2:], type=pa.binary()),
        ]
    )

    orig_transform = voyageai_module.transform_input
    for label, arrow_inputs, expected_nulls in [
        ("array", plain_arr, set()),
        ("chunked_with_nulls", chunked_with_nulls, {0, 3}),
    ]:
        first_delta = None
        events = []

        def recording_transform(item):
            events.append(("encode", len(item)))
            return orig_transform(item)

        def multimodal_embed(*, inputs, model, input_type, **kwargs):
            nonlocal first_delta
            if first_delta is None:
                first_delta = tracemalloc.get_traced_memory()[0] - baseline
            events.append(("embed", len(inputs)))
            return SimpleNamespace(
                embeddings=[[float(len(events))] for _ in range(len(inputs))]
            )

        monkeypatch.setattr(voyageai_module, "transform_input", recording_transform)
        monkeypatch.setattr(
            VoyageAIEmbeddingFunction,
            "client",
            SimpleNamespace(multimodal_embed=multimodal_embed),
        )
        func = (
            get_registry()
            .get("voyageai")
            .create(
                name="voyage-multimodal-3",
                batch_size=1,
                max_concurrency=1,
                max_retries=1,
            )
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
        valid_count = len(arrow_inputs) - len(expected_nulls)
        assert len(events) == 2 * valid_count
        assert [kind for kind, _ in events] == ["encode", "embed"] * valid_count

    # large_binary, fixed_size_binary, and sliced arrays preserve values and nulls.
    seen_sizes = []
    failed_once = False

    def retry_embed(*, inputs, model, input_type, **kwargs):
        nonlocal failed_once
        seen_sizes.append(len(inputs))
        if len(seen_sizes) == 2 and not failed_once:
            failed_once = True
            raise StatusError(429)
        return SimpleNamespace(embeddings=[[float(i)] for i in range(len(inputs))])

    monkeypatch.setattr(voyageai_module, "transform_input", orig_transform)
    monkeypatch.setattr(
        VoyageAIEmbeddingFunction,
        "client",
        SimpleNamespace(multimodal_embed=retry_embed),
    )
    large_arr = pa.array(
        [None, payloads[0], payloads[1], payloads[2]], type=pa.large_binary()
    )
    fixed_arr = pa.array(
        [payloads[0], None, payloads[1]], type=pa.binary(len(payloads[0]))
    )
    sliced_arr = pa.array(
        [payloads[0], None, payloads[1], payloads[2]], type=pa.binary()
    ).slice(1, 3)

    retry_func = (
        get_registry()
        .get("voyageai")
        .create(
            name="voyage-multimodal-3",
            batch_size=1,
            max_concurrency=1,
            max_retries=2,
        )
    )
    large_res = retry_func.compute_source_embeddings_with_retry(large_arr)
    assert [v is None for v in large_res] == [True, False, False, False]
    assert seen_sizes == [1, 1, 1, 1]

    fixed_res = retry_func.compute_source_embeddings_with_retry(fixed_arr)
    assert [v is None for v in fixed_res] == [False, True, False]

    sliced_res = retry_func.compute_source_embeddings_with_retry(sliced_arr)
    assert [v is None for v in sliced_res] == [True, False, False]

    # Token-budget splitting (batch_size=None) also slices without full-column copy.
    monkeypatch.setattr(voyageai_module, "MULTIMODAL_TOKEN_LIMIT", 200)
    token_sizes = []
    token_first_delta = None

    def token_embed(*, inputs, model, input_type, **kwargs):
        nonlocal token_first_delta
        if token_first_delta is None:
            token_first_delta = tracemalloc.get_traced_memory()[0] - token_baseline
        token_sizes.append(len(inputs))
        return SimpleNamespace(embeddings=[[1.0] for _ in inputs])

    monkeypatch.setattr(
        VoyageAIEmbeddingFunction,
        "client",
        SimpleNamespace(multimodal_embed=token_embed),
    )
    auto_func = (
        get_registry()
        .get("voyageai")
        .create(
            name="voyage-multimodal-3",
            batch_size=None,
            max_concurrency=1,
            max_retries=0,
        )
    )
    gc.collect()
    tracemalloc.start()
    try:
        token_baseline = tracemalloc.get_traced_memory()[0]
        auto_res = auto_func.compute_source_embeddings_with_retry(plain_arr)
    finally:
        tracemalloc.stop()

    assert token_first_delta is not None
    assert token_first_delta < 1.5 * 1024 * 1024, (
        f"token budget: allocated {token_first_delta} bytes before first request"
    )
    assert token_sizes == [2] * 10
    assert len(auto_res) == row_count


@pytest.mark.parametrize("input_kind", ["pil", "bytes", "path"])
@pytest.mark.parametrize("orientation", range(1, 9))
def test_transform_input_preserves_exif_orientation(input_kind, orientation, tmp_path):
    Image = pytest.importorskip("PIL.Image")
    ImageOps = pytest.importorskip("PIL.ImageOps")
    image = Image.new("RGB", (80, 40), "red")
    image.paste("blue", (40, 0, 80, 20))
    image.paste("green", (0, 20, 40, 40))
    image.paste("yellow", (40, 20, 80, 40))
    exif = Image.Exif()
    exif[0x0112] = orientation
    with BytesIO() as buffer:
        image.save(buffer, format="JPEG", exif=exif)
        payload = buffer.getvalue()
    with Image.open(BytesIO(payload)) as caller_image:
        original_pixels = caller_image.tobytes()
        with ImageOps.exif_transpose(caller_image) as expected:
            expected_size = expected.size
            expected_corners = [
                expected.getpixel(point)
                for point in [(5, 5), (expected.width - 6, expected.height - 6)]
            ]
        source = caller_image
        if input_kind == "bytes":
            source = payload
        elif input_kind == "path":
            source = tmp_path / "phone.jpg"
            source.write_bytes(payload)
        result = transform_input(source)
        encoded = result["content"][0]["image_base64"].split(",", 1)[1]
        with Image.open(BytesIO(base64.b64decode(encoded))) as decoded:
            assert decoded.size == expected_size
            assert decoded.getexif().get(0x0112) is None
            for point, color in zip(
                [(5, 5), (decoded.width - 6, decoded.height - 6)], expected_corners
            ):
                assert decoded.getpixel(point) == pytest.approx(color, abs=5)
        assert caller_image.tobytes() == original_pixels
        assert caller_image.getexif()[0x0112] == orientation

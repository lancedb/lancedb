# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import base64
import io
import json
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pyarrow as pa
import pytest

import lancedb
from lancedb.embeddings import EmbeddingFunctionConfig, get_registry
from lancedb.embeddings.jinaai import JinaEmbeddings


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
    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", Mock())

    with pytest.raises(requests.HTTPError) as exc:
        func.compute_source_embeddings_with_retry(["hello"])
    assert exc.value.response is response
    func._session.post.assert_called_once()


def _install_pil_handle_tracker(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[
    list[dict[str, Any]],
    dict[int, dict[str, int]],
    list[io.BytesIO],
    list[io.BytesIO],
]:
    Image = pytest.importorskip("PIL.Image")
    ImageFile = pytest.importorskip("PIL.ImageFile")

    opened_handles: list[dict[str, Any]] = []
    lifecycle_counts: dict[int, dict[str, int]] = {}
    open_bytes_streams: list[io.BytesIO] = []
    save_bytes_streams: list[io.BytesIO] = []

    def _counts_for(img: Any) -> dict[str, int]:
        return lifecycle_counts.setdefault(id(img), {"exit": 0, "close": 0})

    real_image_exit = Image.Image.__exit__
    real_image_close = Image.Image.close
    real_file_exit = ImageFile.ImageFile.__exit__
    real_file_close = ImageFile.ImageFile.close
    real_open = Image.open
    real_save = Image.Image.save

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
            open_bytes_streams.append(source_arg)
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

    def tracked_save(self: Any, fp: Any, *args: Any, **kwargs: Any) -> None:
        if isinstance(fp, io.BytesIO):
            save_bytes_streams.append(fp)
        return real_save(self, fp, *args, **kwargs)

    monkeypatch.setattr(Image.Image, "__exit__", tracked_image_exit)
    monkeypatch.setattr(Image.Image, "close", tracked_image_close)
    monkeypatch.setattr(ImageFile.ImageFile, "__exit__", tracked_file_exit)
    monkeypatch.setattr(ImageFile.ImageFile, "close", tracked_file_close)
    monkeypatch.setattr(Image, "open", tracked_open)
    monkeypatch.setattr(Image.Image, "save", tracked_save)
    return opened_handles, lifecycle_counts, open_bytes_streams, save_bytes_streams


def _write_png(
    tmp_path: Path, name: str = "sample.png", mode: str = "RGBA"
) -> tuple[Path, bytes]:
    Image = pytest.importorskip("PIL.Image")
    png_path = tmp_path / name
    color = (255, 0, 0, 255) if mode == "RGBA" else (255, 0, 0)
    Image.new(mode, (4, 4), color=color).save(png_path, format="PNG")
    return png_path, png_path.read_bytes()


@pytest.mark.parametrize("source_kind", ["path_obj", "path_str", "file_uri", "https"])
def test_jina_image_input_closes_opened_handles_and_bytesio(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_kind: str
) -> None:
    png_path, png_bytes = _write_png(tmp_path, name="my photo.png")
    func: Any = JinaEmbeddings.model_construct()
    if source_kind == "https":
        monkeypatch.setattr(func, "_fetch_image_url", lambda _url: png_bytes)

    opened_handles, _, open_bytes_streams, save_bytes_streams = (
        _install_pil_handle_tracker(monkeypatch)
    )

    source: str | Path
    if source_kind == "path_obj":
        source = png_path
    elif source_kind == "path_str":
        source = str(png_path)
    elif source_kind == "file_uri":
        source = png_path.as_uri()
    else:
        source = "https://images.example/sample.png"

    result = func._generate_image_input_dict(source)
    assert base64.b64decode(result["image"]).startswith(b"\x89PNG")

    assert len(opened_handles) == 1
    entry = opened_handles[0]
    assert entry["counts"]["exit"] == 1
    assert entry["handle"].fp is None
    assert entry["fp"] is not None
    assert entry["fp"].closed is True
    if source_kind == "https":
        assert isinstance(entry["fp"], io.BytesIO)
        assert open_bytes_streams == [entry["fp"]]
    else:
        assert open_bytes_streams == []

    assert len(save_bytes_streams) == 1
    assert save_bytes_streams[0].closed is True


@pytest.mark.parametrize("source_kind", ["path_obj", "path_str", "file_uri", "https"])
def test_jina_image_input_closes_handles_on_save_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_kind: str
) -> None:
    Image = pytest.importorskip("PIL.Image")
    png_path, png_bytes = _write_png(tmp_path)
    func: Any = JinaEmbeddings.model_construct()
    if source_kind == "https":
        monkeypatch.setattr(func, "_fetch_image_url", lambda _url: png_bytes)

    opened_handles, _, open_bytes_streams, save_bytes_streams = (
        _install_pil_handle_tracker(monkeypatch)
    )

    def fail_save(self: Any, fp: Any, *_args: Any, **_kwargs: Any) -> None:
        if isinstance(fp, io.BytesIO):
            save_bytes_streams.append(fp)
        raise RuntimeError("save failed")

    monkeypatch.setattr(Image.Image, "save", fail_save)

    source: str | Path
    if source_kind == "path_obj":
        source = png_path
    elif source_kind == "path_str":
        source = str(png_path)
    elif source_kind == "file_uri":
        source = png_path.as_uri()
    else:
        source = "https://images.example/sample.png"

    with pytest.raises(RuntimeError, match="save failed"):
        func._generate_image_input_dict(source)

    assert len(opened_handles) == 1
    entry = opened_handles[0]
    assert entry["counts"]["exit"] == 1
    assert entry["handle"].fp is None
    assert entry["fp"] is not None
    assert entry["fp"].closed is True
    if source_kind == "https":
        assert isinstance(entry["fp"], io.BytesIO)
        assert open_bytes_streams == [entry["fp"]]
    else:
        assert open_bytes_streams == []

    assert len(save_bytes_streams) == 1
    assert save_bytes_streams[0].closed is True


def test_jina_https_invalid_bytes_closes_bytesio_on_open_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    PIL = pytest.importorskip("PIL")
    func: Any = JinaEmbeddings.model_construct()
    monkeypatch.setattr(func, "_fetch_image_url", lambda _url: b"not-a-valid-image")

    opened_handles, _, open_bytes_streams, save_bytes_streams = (
        _install_pil_handle_tracker(monkeypatch)
    )

    with pytest.raises(PIL.UnidentifiedImageError):
        func._generate_image_input_dict("https://images.example/broken.png")

    assert opened_handles == []
    assert save_bytes_streams == []
    assert len(open_bytes_streams) == 1
    assert open_bytes_streams[0].closed is True


def test_jina_does_not_close_caller_owned_pil_image(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    Image = pytest.importorskip("PIL.Image")
    png_path, _ = _write_png(tmp_path)

    # Open the caller-owned file-backed image before installing the tracker.
    caller_img = Image.open(png_path)
    try:
        func: Any = JinaEmbeddings.model_construct()
        opened_handles, lifecycle_counts, open_bytes_streams, save_bytes_streams = (
            _install_pil_handle_tracker(monkeypatch)
        )

        result = func._generate_image_input_dict(caller_img)
        result_again = func._generate_image_input_dict(caller_img)
        assert result_again == result
        assert base64.b64decode(result["image"]).startswith(b"\x89PNG")
        assert opened_handles == []
        assert open_bytes_streams == []
        assert len(save_bytes_streams) == 2
        assert all(stream.closed for stream in save_bytes_streams)
        assert lifecycle_counts.get(id(caller_img), {"exit": 0, "close": 0}) == {
            "exit": 0,
            "close": 0,
        }
        assert caller_img.im is not None
    finally:
        caller_img.close()


@pytest.mark.parametrize(
    ("api_key", "env_key"),
    [
        (None, None),
        (None, ""),
        (None, "   \t\n"),
        ("", None),
        ("   ", None),
        ("", ""),
        (" \t ", "  "),
    ],
)
def test_jina_session_rejects_missing_or_blank_api_key(
    monkeypatch: pytest.MonkeyPatch,
    api_key: str | None,
    env_key: str | None,
) -> None:
    if env_key is None:
        monkeypatch.delenv("JINA_API_KEY", raising=False)
    else:
        monkeypatch.setenv("JINA_API_KEY", env_key)

    jina_cls: Any = JinaEmbeddings
    func: Any = jina_cls(api_key=api_key)
    with pytest.raises(ValueError, match="JINA_API_KEY"):
        _ = func._session


@pytest.mark.parametrize("api_key", [None, "", "   "])
def test_jina_session_falls_back_from_blank_api_key_to_env(
    monkeypatch: pytest.MonkeyPatch, api_key: str | None
) -> None:
    monkeypatch.setenv("JINA_API_KEY", "env-jina-key")
    jina_cls: Any = JinaEmbeddings
    func: Any = jina_cls(api_key=api_key)
    assert func._session.headers["Authorization"] == "Bearer env-jina-key"


def test_jina_session_prefers_non_blank_explicit_api_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JINA_API_KEY", "env-jina-key")
    jina_cls: Any = JinaEmbeddings
    func: Any = jina_cls(api_key="explicit-jina-key")
    assert func._session.headers["Authorization"] == "Bearer explicit-jina-key"


def test_jina_rejects_invalid_json_http_200_response() -> None:
    import requests

    func: Any = JinaEmbeddings.model_construct()
    session = Mock()
    response = requests.Response()
    response.status_code = 200
    response._content = b"not-valid-json"
    session.post.return_value = response
    func.__dict__["_session"] = session

    with pytest.raises(RuntimeError, match="malformed embeddings response"):
        func.generate_text_embeddings(["hello"])


@pytest.mark.parametrize(
    "payload",
    [
        [],
        "oops",
        None,
        123,
        {},
        {"detail": ""},
        {"detail": "   "},
        {"detail": None},
        {"detail": ["bad"]},
        {"data": "not-a-list"},
        {"data": {}},
        {"data": None},
    ],
)
def test_jina_rejects_malformed_envelope_without_detail(payload: Any) -> None:
    func: Any = JinaEmbeddings.model_construct()
    session = Mock()
    session.post.return_value.json.return_value = payload
    func.__dict__["_session"] = session

    with pytest.raises(RuntimeError, match="malformed embeddings response"):
        func.generate_text_embeddings(["hello"])


@pytest.mark.parametrize(
    "payload",
    [
        {"detail": "Invalid model name"},
        {"data": None, "detail": "Invalid model name"},
    ],
)
def test_jina_surfaces_non_empty_detail_when_data_missing_or_invalid(
    payload: dict[str, Any],
) -> None:
    func: Any = JinaEmbeddings.model_construct()
    session = Mock()
    session.post.return_value.json.return_value = payload
    func.__dict__["_session"] = session

    with pytest.raises(RuntimeError, match="Invalid model name"):
        func.generate_text_embeddings(["hello"])


@pytest.mark.parametrize(
    ("data", "match"),
    [
        (["not-a-dict"], "malformed embedding item"),
        ([None], "malformed embedding item"),
        ([[0.1, 0.2]], "malformed embedding item"),
        ([{"index": 0}], "missing 'embedding'"),
    ],
)
def test_jina_rejects_malformed_embedding_items(data: list[Any], match: str) -> None:
    func: Any = JinaEmbeddings.model_construct()
    session = Mock()
    session.post.return_value.json.return_value = {"data": data}
    func.__dict__["_session"] = session

    with pytest.raises(ValueError, match=match):
        func.generate_text_embeddings(["hello"])


def test_jina_numpy_array_inputs_serialize_as_json_without_pillow(monkeypatch) -> None:
    import json

    import numpy as np
    import requests
    from requests.adapters import BaseAdapter

    sent_payloads: list[dict[str, Any]] = []

    class RecordingAdapter(BaseAdapter):
        def send(self, request, **kwargs):
            payload = json.loads(request.body.decode("utf-8"))
            sent_payloads.append(payload)
            resp = requests.Response()
            resp.status_code = 200
            resp._content = json.dumps(
                {
                    "data": [
                        {"index": i, "embedding": [float(i), 0.5]}
                        for i in range(len(payload["input"]))
                    ]
                }
            ).encode("utf-8")
            return resp

        def close(self):
            pass

    def fail_pillow_import(module: str, *args, **kwargs):
        raise AssertionError(f"unexpected optional import: {module}")

    monkeypatch.setattr(
        "lancedb.embeddings.jinaai.attempt_import_or_raise", fail_pillow_import
    )

    session = requests.Session()
    session.mount("https://", RecordingAdapter())

    func: Any = JinaEmbeddings(api_key="test-key")
    func.__dict__["_session"] = session

    assert func.generate_text_embeddings(np.array(["hello", "world"])) == [
        [0.0, 0.5],
        [1.0, 0.5],
    ]
    assert sent_payloads[-1] == {"input": ["hello", "world"], "model": func.name}

    assert func.generate_text_embeddings(np.array("single")) == [[0.0, 0.5]]
    assert sent_payloads[-1] == {"input": ["single"], "model": func.name}

    assert func.compute_source_embeddings(
        np.array(["hello", None, "world"], dtype=object)
    ) == [[0.0, 0.5], None, [1.0, 0.5]]
    assert sent_payloads[-1] == {"input": ["hello", "world"], "model": func.name}


@pytest.mark.parametrize(
    "vector",
    [
        None,
        [],
        "bad",
        [None],
        [True],
        [float("nan")],
        [float("inf")],
        [-float("inf")],
        [1e40],
        [-1e40],
        [10**400],
        [1, "bad"],
    ],
)
@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_source_embeddings"]
)
def test_jina_rejects_invalid_vector_values(vector, method):
    func = jina_with_response([{"index": 0, "embedding": vector}])
    with pytest.raises(ValueError, match="invalid embedding at index 0"):
        getattr(func, method)("hello")


@pytest.mark.parametrize("reverse", [True, False])
def test_jina_ragged_response(reverse):
    data = [{"index": 0, "embedding": [1.0]}, {"index": 1, "embedding": [2.0, 3.0]}]
    func = jina_with_response(data[::-1] if reverse else data)
    with pytest.raises(ValueError, match="Jina.*inconsistent.*dimensions"):
        func.compute_source_embeddings(["first", None, "last"])


def test_jina_masked_scalar(monkeypatch):
    import numpy as np

    func = JinaEmbeddings.create()
    encode = Mock(return_value=[[1.0]])
    monkeypatch.setattr(JinaEmbeddings, "_compute_source_embeddings", encode)
    assert func.compute_source_embeddings(np.ma.array("hidden", mask=True)) == [None]
    encode.assert_not_called()
    assert func.compute_source_embeddings(np.ma.array("visible", mask=False)) == [[1.0]]
    encode.assert_called_once_with(["visible"])


def test_jina_direct_masked_text():
    import numpy as np

    func = JinaEmbeddings.create()
    session = Mock()
    func.__dict__["_session"] = session
    session.post.return_value.json.return_value = {
        "data": [{"index": 0, "embedding": [0.25]}]
    }
    assert func.generate_text_embeddings(np.ma.array("hidden", mask=True)) == [None]
    masked = np.ma.array(["first", "second"], mask=True)
    assert func.generate_text_embeddings(masked) == [None, None]
    assert func.generate_text_embeddings(np.ma.array([], dtype=str)) == []
    session.post.assert_not_called()
    batch = np.ma.array(["hidden", "visible"], mask=[True, False])
    assert func.generate_text_embeddings(batch) == [None, [0.25]]
    assert session.post.call_args.kwargs["json"]["input"] == ["visible"]


def test_jina_direct_text_sanitizes_nulls_and_arrow_inputs():
    import pyarrow as pa

    func = JinaEmbeddings.create()
    session = Mock()
    func.__dict__["_session"] = session
    session.post.return_value.json.return_value = {
        "data": [{"index": 0, "embedding": [0.25]}]
    }

    assert func.generate_text_embeddings([None]) == [None]
    session.post.assert_not_called()

    assert func.generate_text_embeddings(pa.array([None, "visible"])) == [None, [0.25]]
    assert session.post.call_args.kwargs["json"]["input"] == ["visible"]


@pytest.mark.parametrize("from_path", [False, True])
def test_jina_cmyk_image(tmp_path, from_path):
    Image = pytest.importorskip("PIL.Image")
    func = JinaEmbeddings.model_construct()
    with Image.new("CMYK", (2, 1), (0, 255, 255, 0)) as image:
        source = image
        if from_path:
            source = tmp_path / "print.jpg"
            image.save(source)
        payload = func._generate_image_input_dict(source)
        with Image.open(io.BytesIO(base64.b64decode(payload["image"]))) as decoded:
            assert decoded.mode == "RGB"
            assert decoded.getpixel((0, 0)) == (255, 0, 0)
        assert image.getpixel((0, 0)) == (0, 255, 255, 0)


@pytest.mark.parametrize(
    ("mode", "expected_mode"),
    [
        ("YCbCr", "RGB"),
        ("LAB", "RGB"),
        ("HSV", "RGB"),
        ("RGBX", "RGB"),
        ("PA", "RGBA"),
        ("La", "LA"),
        ("I", "RGB"),
        ("F", "RGB"),
    ],
)
def test_jina_non_png_pillow_modes(mode, expected_mode):
    Image = pytest.importorskip("PIL.Image")
    func = JinaEmbeddings.model_construct()
    with Image.new(mode, (2, 1)) as image:
        payload = func._generate_image_input_dict(image)
        with Image.open(io.BytesIO(base64.b64decode(payload["image"]))) as decoded:
            assert decoded.mode == expected_mode
            assert decoded.size == (2, 1)
        # Caller-owned image remains open and in its original mode.
        assert image.mode == mode
        assert image.size == (2, 1)


@pytest.mark.parametrize(
    "inputs",
    [
        [["hello", "world"]],
        [b"img-bytes", ["hello", "world"]],
        [[b"img1", b"img2"]],
        [[]],
    ],
)
def test_jina_compute_source_embeddings_rejects_nested_lists(inputs):
    func = JinaEmbeddings.create()
    with pytest.raises(TypeError, match="str, Path, bytes or PIL Image"):
        func.compute_source_embeddings(inputs)


@pytest.mark.parametrize("mode", ["1", "L", "LA", "P", "RGB", "RGBA"])
def test_jina_native_png_modes_preserved(mode):
    Image = pytest.importorskip("PIL.Image")
    func = JinaEmbeddings.model_construct()
    with Image.new(mode, (2, 1)) as image:
        payload = func._generate_image_input_dict(image)
        with Image.open(io.BytesIO(base64.b64decode(payload["image"]))) as decoded:
            assert decoded.mode == mode
            assert decoded.size == (2, 1)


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


def test_jina_legacy_image_url_table_migration(tmp_path, monkeypatch):
    # Tables written before treat_urls_as_images existed have no such key, so
    # URL strings in them are now embedded as text. Recreating the table with
    # an opted-in function keeps the stored image vectors.
    image_module = pytest.importorskip("PIL.Image")
    png = io.BytesIO()
    image_module.new("RGB", (4, 4), color="red").save(png, format="PNG")
    url = "https://example.com/cat.png"
    requests = []
    fetched = []

    def fake_generate(self, input, *args, **kwargs):
        requests.append(list(input))
        return [[1.0, 0.0] for _ in input]

    def fake_fetch(self, image_url):
        fetched.append(image_url)
        return png.getvalue()

    monkeypatch.setattr(JinaEmbeddings, "_generate_embeddings", fake_generate)
    monkeypatch.setattr(JinaEmbeddings, "_fetch_image_url", fake_fetch)

    legacy_config = {
        "name": "jina",
        "model": {"name": "jina-clip-v2"},
        "source_column": "image_url",
        "vector_column": "vector",
    }
    stored = pa.table(
        {
            "image_url": [url],
            "vector": pa.array([[0.25, 0.75]], pa.list_(pa.float32(), 2)),
        }
    ).replace_schema_metadata({"embedding_functions": json.dumps([legacy_config])})
    db = lancedb.connect(tmp_path)
    db.create_table("images", stored)

    db.open_table("images").search(url).limit(1).to_list()
    assert requests == [[url]]
    assert fetched == []

    func = (
        get_registry()
        .get("jina")
        .create(name="jina-clip-v2", treat_urls_as_images=True)
    )
    data = db.open_table("images").to_arrow().replace_schema_metadata(None)
    db.create_table(
        "images",
        data,
        mode="overwrite",
        embedding_functions=[
            EmbeddingFunctionConfig(
                source_column="image_url", vector_column="vector", function=func
            )
        ],
    )
    requests.clear()

    table = db.open_table("images")
    assert table.to_arrow()["vector"].to_pylist() == [[0.25, 0.75]]
    table.search(url).limit(1).to_list()
    assert fetched == [url]
    assert len(requests) == 1 and "image" in requests[0][0]

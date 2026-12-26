# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import base64
import io
import json
import threading
from datetime import datetime, timedelta, timezone

import boto3
from botocore.awsrequest import AWSResponse
from botocore.response import StreamingBody
from botocore.exceptions import IncompleteReadError
from botocore.stub import ANY, Stubber
from PIL import Image, UnidentifiedImageError
from pydantic import ValidationError
import pytest

import lancedb
from lancedb.embeddings import get_registry
from lancedb.pydantic import LanceModel, Vector


TITAN_IMAGE = "amazon.titan-embed-image-v1"
COHERE_IMAGE = "cohere.embed-v4:0"


@pytest.fixture
def bedrock_runtime(monkeypatch):
    runtime = boto3.Session(
        aws_access_key_id="stub-access-key",
        aws_secret_access_key="stub-secret-key",
        region_name="us-east-1",
    ).client("bedrock-runtime")
    monkeypatch.setattr(boto3.Session, "client", lambda *args, **kwargs: runtime)
    return runtime


def stub_embedding(stub, model_id, response, truncated=False):
    data = json.dumps(response).encode("utf-8")
    # A truncated body keeps the full length, so read() raises IncompleteReadError.
    body = io.BytesIO(data[: len(data) // 2] if truncated else data)
    stub.add_response(
        "invoke_model",
        {
            "body": StreamingBody(body, len(data)),
            "contentType": "application/json",
        },
        {
            "modelId": model_id,
            "body": ANY,
            "contentType": "application/json",
            "accept": "application/json",
        },
    )


@pytest.mark.parametrize(
    "response, message",
    [
        ({"message": "throttled"}, "^throttled$"),
        ({}, "^Bedrock Titan response must contain"),
        ({"embedding": None}, "^Bedrock Titan response must contain"),
        (None, "^Bedrock Titan returned an unexpected response"),
    ],
)
@pytest.mark.parametrize("model_name", ["bedrock-text", "bedrock-image"])
def test_bedrock_titan_rejects_malformed_responses(
    bedrock_runtime, model_name, response, message
):
    model = get_registry().get(model_name).create(max_retries=0)
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model.name, response)
        with pytest.raises(ValueError, match=message):
            model.compute_query_embeddings("query")
        stub.assert_no_pending_responses()


@pytest.mark.parametrize(
    "vector",
    [[], ["1"], [True], [float("nan")], [float("inf")], [1e40], [-1e40], [10**400]],
    ids=[
        "empty",
        "non-numeric",
        "bool",
        "nan",
        "infinity",
        "above",
        "below",
        "big-int",
    ],
)
def test_bedrock_titan_rejects_invalid_vectors(bedrock_runtime, vector):
    model = get_registry().get("bedrock-text").create(max_retries=0)
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model.name, {"embedding": vector})
        with pytest.raises(ValueError, match="^Bedrock Titan response must contain"):
            model.compute_query_embeddings("query")
        stub.assert_no_pending_responses()


@pytest.mark.parametrize(
    "model_name, model_id, embeddings",
    [
        ("bedrock-text", "cohere.embed-multilingual-v3", [None]),
        ("bedrock-text", "cohere.embed-multilingual-v3", [[]]),
        ("bedrock-text", "cohere.embed-multilingual-v3", [[1e40]]),
        ("bedrock-image", COHERE_IMAGE, {"float": [None]}),
        ("bedrock-image", COHERE_IMAGE, {"float": [[-1e40]]}),
    ],
)
def test_bedrock_cohere_rejects_invalid_vectors(
    bedrock_runtime, model_name, model_id, embeddings
):
    model = get_registry().get(model_name).create(name=model_id, max_retries=0)
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model_id, {"embeddings": embeddings})
        with pytest.raises(ValueError, match="^Bedrock Cohere response must contain"):
            model.compute_query_embeddings("query")
        stub.assert_no_pending_responses()


@pytest.mark.parametrize("model_name", ["bedrock-text", "bedrock-image"])
@pytest.mark.parametrize("failure", [None, "truncated", "invalid_json"])
def test_bedrock_response_body_is_closed(bedrock_runtime, model_name, failure):
    data = b'{"embedding": [1.0, 2.0]}'
    if failure == "invalid_json":
        data = b"not json"
    raw = io.BytesIO(data[: len(data) // 2] if failure == "truncated" else data)
    body = StreamingBody(raw, len(data))
    model = get_registry().get(model_name).create(max_retries=0)
    with Stubber(bedrock_runtime) as stub:
        stub.add_response(
            "invoke_model", {"body": body, "contentType": "application/json"}
        )
        if failure:
            error = (
                IncompleteReadError if failure == "truncated" else json.JSONDecodeError
            )
            with pytest.raises(error):
                model._invoke_model("{}")
        else:
            assert model._invoke_model("{}") == {"embedding": [1.0, 2.0]}
        stub.assert_no_pending_responses()
    assert raw.closed


def test_bedrock_closes_truncated_response_before_retry(bedrock_runtime, mocker):
    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry", autospec=True)
    model = get_registry().get("bedrock-text").create(max_retries=1)
    data = b'{"embedding": [1.0, 2.0]}'
    first = io.BytesIO(data[:5])
    second = io.BytesIO(data)
    bodies = [StreamingBody(first, len(data)), StreamingBody(second, len(data))]

    with Stubber(bedrock_runtime) as stub:
        for body in bodies:
            stub.add_response(
                "invoke_model", {"body": body, "contentType": "application/json"}
            )

        def check_before_retry(*args):
            assert first.closed
            assert not second.closed

        sleep.side_effect = check_before_retry
        assert model.compute_source_embeddings_with_retry(["text"]) == [[1.0, 2.0]]
        stub.assert_no_pending_responses()
    sleep.assert_called_once()
    assert second.closed


def encode_image(image, image_format):
    with io.BytesIO() as buffer:
        image.save(buffer, format=image_format)
        return buffer.getvalue()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "model_id, dimensions", [(TITAN_IMAGE, 1024), (COHERE_IMAGE, 1536)]
)
@pytest.mark.parametrize("source_type", [bytes, str], ids=["bytes", "paths"])
async def test_bedrock_image_search(
    tmp_path, bedrock_runtime, mocker, model_id, dimensions, source_type
):
    db_path = tmp_path / "database"
    db = lancedb.connect(db_path)
    kwargs = {"name": model_id} if model_id != TITAN_IMAGE else {}
    model = (
        get_registry()
        .get("bedrock-image")
        .create(region="eu-west-1", max_retries=0, **kwargs)
    )
    assert model.ndims() == dimensions

    class Photo(LanceModel):
        label: str
        image: source_type = model.SourceField()
        vector: Vector(dimensions) = model.VectorField()

    red_image = Image.new("RGB", (64, 64), "red")
    red_png = encode_image(red_image, "PNG")
    blue_image = Image.new("RGB", (64, 64), "blue")
    blue_jpeg = encode_image(blue_image, "JPEG")
    images = {"red": red_png, "blue": blue_jpeg}
    cohere_only_images = {}
    if model_id == COHERE_IMAGE:
        cohere_only_images = {
            "webp": encode_image(blue_image, "WEBP"),
            "gif": encode_image(blue_image, "GIF"),
        }
        images.update(cohere_only_images)
    sources = images.copy()
    if source_type is str:
        # The contents, not the file suffix, determine the request MIME type.
        for label, encoded_image in images.items():
            path = tmp_path / f"{label}.image"
            path.write_bytes(encoded_image)
            sources[label] = str(path)

    red = [1.0, 0.0] + [0.0] * (dimensions - 2)
    blue = [0.0, 1.0] + [0.0] * (dimensions - 2)
    other = [0.0, 0.0, 1.0] + [0.0] * (dimensions - 3)
    invoke = mocker.spy(bedrock_runtime, "invoke_model")
    session = mocker.spy(boto3, "Session")
    with Stubber(bedrock_runtime) as stub:
        for vector in (red, blue, *([other] * len(cohere_only_images)), blue, red, red):
            if model_id == TITAN_IMAGE:
                stub_embedding(stub, model_id, {"embedding": vector})
            else:
                stub_embedding(stub, model_id, {"embeddings": {"float": [vector]}})

        table = db.create_table("photos", schema=Photo)
        table.add(
            [{"label": label, "image": image} for label, image in sources.items()]
        )
        table = db.open_table("photos")
        restored = table.embedding_functions["vector"].function
        assert (restored.name, restored.region, restored.max_retries) == (
            model_id,
            "eu-west-1",
            0,
        )
        assert table.schema.field("vector").type.list_size == dimensions
        assert table.search("blue").limit(1).to_list()[0]["label"] == "blue"
        assert table.search(red_image).limit(1).to_list()[0]["label"] == "red"

        async_db = await lancedb.connect_async(db_path)
        async_table = await async_db.open_table("photos")
        query = await async_table.search(red_image, query_type="vector")
        assert (await query.limit(1).to_list())[0]["label"] == "red"
        stub.assert_no_pending_responses()

    assert session.call_args_list
    assert all(not call.args and not call.kwargs for call in session.call_args_list)
    red_base64 = base64.b64encode(red_png).decode("ascii")
    blue_base64 = base64.b64encode(blue_jpeg).decode("ascii")
    if model_id == TITAN_IMAGE:
        red_query = {"inputImage": red_base64}
        expected = [
            {"inputImage": red_base64},
            {"inputImage": blue_base64},
            {"inputText": "blue"},
            red_query,
            red_query,
        ]
    else:
        red_uri = f"data:image/png;base64,{red_base64}"
        blue_uri = f"data:image/jpeg;base64,{blue_base64}"
        red_query = {"images": [red_uri], "input_type": "search_query"}
        additional_documents = [
            {
                "images": [
                    f"data:image/{image_format};base64,"
                    f"{base64.b64encode(image).decode('ascii')}"
                ],
                "input_type": "search_document",
            }
            for image_format, image in cohere_only_images.items()
        ]
        expected = [
            {"images": [red_uri], "input_type": "search_document"},
            {"images": [blue_uri], "input_type": "search_document"},
            *additional_documents,
            {"texts": ["blue"], "input_type": "search_query"},
            red_query,
            red_query,
        ]
        expected = [{**payload, "embedding_types": ["float"]} for payload in expected]
    assert [
        json.loads(call.kwargs["body"]) for call in invoke.call_args_list
    ] == expected


def test_bedrock_image_retry_does_not_replay_successful_rows(
    tmp_path, bedrock_runtime, mocker
):
    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry")
    model = get_registry().get("bedrock-image").create(max_retries=1)

    class Photo(LanceModel):
        image: bytes | None = model.SourceField()
        vector: Vector(model.ndims()) | None = model.VectorField()

    table = lancedb.connect(tmp_path).create_table("photos", schema=Photo)
    red_png = encode_image(Image.new("RGB", (64, 64), "red"), "PNG")
    blue_png = encode_image(Image.new("RGB", (64, 64), "blue"), "PNG")
    red = [1.0] + [0.0] * 1023
    blue = [0.0, 1.0] + [0.0] * 1022
    invoke = mocker.spy(bedrock_runtime, "invoke_model")
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, TITAN_IMAGE, {"embedding": red})
        stub.add_client_error(
            "invoke_model",
            service_error_code="ThrottlingException",
            http_status_code=429,
        )
        stub_embedding(stub, TITAN_IMAGE, {"embedding": blue})
        table.add(
            [{"image": red_png}, {"image": None}, {"image": blue_png}],
            on_bad_vectors="null",
        )
        stub.assert_no_pending_responses()

    sleep.assert_called_once()
    assert [
        base64.b64decode(json.loads(call.kwargs["body"])["inputImage"])
        for call in invoke.call_args_list
    ] == [red_png, blue_png, blue_png]
    assert table.to_arrow()["vector"].to_pylist() == [red, None, blue]


def test_bedrock_image_malformed_vector_fails_add_with_null(tmp_path, bedrock_runtime):
    model = get_registry().get("bedrock-image").create(max_retries=0)

    class Photo(LanceModel):
        image: bytes | None = model.SourceField()
        vector: Vector(model.ndims()) | None = model.VectorField()

    table = lancedb.connect(tmp_path).create_table("photos", schema=Photo)
    red_png = encode_image(Image.new("RGB", (64, 64), "red"), "PNG")
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, TITAN_IMAGE, {"embedding": None})
        with pytest.raises(RuntimeError, match="non-empty numeric embedding"):
            table.add([{"image": red_png}], on_bad_vectors="null")
        stub.assert_no_pending_responses()
    assert table.count_rows() == 0


def test_bedrock_image_local_error_does_not_retry(tmp_path, mocker):
    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry")
    session = mocker.patch.object(boto3, "Session")
    model = get_registry().get("bedrock-image").create(max_retries=1)

    class Photo(LanceModel):
        image: bytes = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    table = lancedb.connect(tmp_path).create_table("photos", schema=Photo)
    with pytest.raises(RuntimeError, match="UnidentifiedImageError"):
        table.add([{"image": b"invalid image bytes"}])
    assert table.count_rows() == 0

    with pytest.raises(UnidentifiedImageError):
        model.compute_source_embeddings_with_retry(b"invalid image bytes")
    gif = encode_image(Image.new("RGB", (64, 64)), "GIF")
    with pytest.raises(ValueError, match="accepts PNG and JPEG images"):
        model.compute_source_embeddings_with_retry(gif)
    with pytest.raises(TypeError, match="text or a Pillow image"):
        model.compute_query_embeddings_with_retry(b"invalid query")
    sleep.assert_not_called()
    session.assert_not_called()


@pytest.mark.parametrize(
    "field, value",
    [
        ("profile_name", "other-profile"),
        ("assumed_role", "arn:aws:iam::123456789012:role/OtherRole"),
        ("role_session_name", "other-session"),
    ],
)
def test_bedrock_image_rejects_credential_settings(tmp_path, mocker, field, value):
    registry = get_registry()
    image_provider = registry.get("bedrock-image")
    session = mocker.patch.object(boto3, "Session")
    with pytest.raises(ValidationError, match=field):
        image_provider.create(**{field: value})

    model = image_provider.create()

    class Photo(LanceModel):
        image: bytes = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    schema = Photo.to_arrow_schema()
    metadata = schema.metadata
    key = b"embedding_functions"
    entries = json.loads(metadata[key])
    entries[0]["model"][field] = value
    metadata[key] = json.dumps(entries).encode()
    schema = schema.with_metadata(metadata)
    lancedb.connect(tmp_path).create_table("photos", schema=schema)
    # Approve the function so restoring reaches its own settings validation.
    mocker.patch.object(registry, "_allowed_functions", {"bedrock-image"})
    reopened = lancedb.connect(tmp_path).open_table("photos")
    with pytest.raises(ValidationError, match=field):
        reopened.search("sunset", query_type="vector").limit(1).to_list()
    session.assert_not_called()


def test_bedrock_text_restores_credential_settings(tmp_path, mocker, monkeypatch):
    registry = get_registry()
    model = registry.get("bedrock-text").create(
        profile_name="text-profile",
        assumed_role="arn:aws:iam::123456789012:role/TextRole",
        role_session_name="text-session",
    )

    class TextRow(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    db = lancedb.connect(tmp_path)
    db.create_table("texts", schema=TextRow)
    restored = registry.parse_functions(db.open_table("texts").schema.metadata)[
        "vector"
    ].function
    config = tmp_path / "aws_config"
    config.write_text("[profile text-profile]\n")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))

    # Credentials this close to expiring are renewed before the next request.
    expiration = datetime.now(timezone.utc) + timedelta(minutes=1)
    sts = mocker.Mock()
    sts.assume_role.side_effect = [
        {
            "Credentials": {
                "AccessKeyId": "stub-key",
                "SecretAccessKey": "stub-secret",
                "SessionToken": token,
                "Expiration": expiration,
            }
        }
        for token in ("token-1", "token-2")
    ]
    tokens = []

    def respond(request, **kwargs):
        tokens.append(request.headers["X-Amz-Security-Token"])
        return AWSResponse(request.url, 200, {}, io.BytesIO(b'{"embedding": [1.0]}'))

    create_client = boto3.Session.client

    def client(session, service_name, **kwargs):
        assert session.profile_name == "text-profile"
        if service_name == "sts":
            return sts
        runtime = create_client(session, service_name, **kwargs)
        runtime.meta.events.register("before-send.bedrock-runtime", respond)
        return runtime

    monkeypatch.setattr(boto3.Session, "client", client)

    assert restored.compute_source_embeddings(["a", "b"]) == [[1.0], [1.0]]
    assert tokens == [b"token-1", b"token-2"]
    sts.assume_role.assert_called_with(
        RoleArn="arn:aws:iam::123456789012:role/TextRole",
        RoleSessionName="text-session",
    )


def test_bedrock_text_cohere_v3(bedrock_runtime, mocker):
    model_id = "cohere.embed-multilingual-v3"
    model = get_registry().get("bedrock-text").create(name=model_id, max_retries=0)
    vector = [1.0] * 1024
    invoke = mocker.spy(bedrock_runtime, "invoke_model")
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model_id, {"embeddings": [vector]})
        stub_embedding(stub, model_id, {"embeddings": [vector]})
        assert model.ndims() == 1024
        assert model.compute_source_embeddings(["document"]) == [vector]
        assert model.compute_query_embeddings("query") == [vector]
        stub.assert_no_pending_responses()

    assert [json.loads(call.kwargs["body"]) for call in invoke.call_args_list] == [
        {"texts": ["document"], "input_type": "search_document"},
        {"texts": ["query"], "input_type": "search_query"},
    ]


def test_bedrock_text_retries_each_request(bedrock_runtime, mocker):
    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry")
    model_id = "amazon.titan-embed-text-v2:0"
    model = get_registry().get("bedrock-text").create(name=model_id, max_retries=1)
    invoke = mocker.spy(bedrock_runtime, "invoke_model")
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model_id, {"embedding": [1.0]}, truncated=True)
        stub_embedding(stub, model_id, {"embedding": [1.0]})
        stub.add_client_error(
            "invoke_model",
            service_error_code="ThrottlingException",
            http_status_code=429,
        )
        stub_embedding(stub, model_id, {"embedding": [2.0]})
        stub.add_client_error(
            "invoke_model",
            service_error_code="ValidationException",
            http_status_code=400,
        )
        assert model.compute_source_embeddings_with_retry(["a", "b"]) == [[1.0], [2.0]]
        with pytest.raises(ValueError, match="ValidationException"):
            model.compute_query_embeddings_with_retry("c")
        stub.assert_no_pending_responses()

    assert sleep.call_count == 2
    bodies = [json.loads(call.kwargs["body"]) for call in invoke.call_args_list]
    assert [body["inputText"] for body in bodies] == ["a", "a", "b", "b", "c"]


class _EmptyRejectingBedrockClient:
    """Mimics bedrock-runtime, which rejects an empty ``inputText``."""

    def __init__(self):
        self.calls = []

    def invoke_model(self, body, modelId, accept, contentType):
        payload = json.loads(body)
        self.calls.append(payload)
        text = payload["inputText"]
        if not isinstance(text, str):
            raise ValueError("inputText: expected a string")
        if not text:
            raise ValueError("inputText: Minimum length is 1")
        body = json.dumps({"embedding": [float(len(text))]}).encode()
        return {"body": io.BytesIO(body)}


@pytest.mark.parametrize("empty", [None, ""])
def test_empty_or_null_texts_are_skipped(empty):
    func = get_registry().get("bedrock-text").create()
    client = _EmptyRejectingBedrockClient()
    func.__dict__["client"] = client

    result = func.compute_source_embeddings(["alpha", empty, "be"])

    assert result == [[5.0], None, [2.0]]
    assert [c["inputText"] for c in client.calls] == ["alpha", "be"]


class _ConcurrentBedrockClient:
    """Answers only once two requests are in flight at the same time."""

    def __init__(self):
        self.barrier = threading.Barrier(2, timeout=5)

    def invoke_model(self, body, modelId, accept, contentType):
        text = json.loads(body)["inputText"]
        self.barrier.wait()
        body = json.dumps({"embedding": [float(len(text))]}).encode()
        return {"body": io.BytesIO(body)}


def test_bedrock_text_honors_max_concurrency():
    func = get_registry().get("bedrock-text").create(max_concurrency=2)
    func.__dict__["client"] = _ConcurrentBedrockClient()

    result = func.compute_source_embeddings(["alpha", None, "", "be"])

    assert result == [[5.0], None, None, [2.0]]


def test_add_surfaces_non_string_error_with_drop(tmp_path, monkeypatch):
    client = _EmptyRejectingBedrockClient()
    monkeypatch.setattr(boto3.Session, "client", lambda *args, **kwargs: client)
    model = get_registry().get("bedrock-text").create(max_retries=0)

    class Row(LanceModel):
        text: bool = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    table = lancedb.connect(tmp_path).create_table("texts", schema=Row)
    with pytest.raises(RuntimeError, match="expected a string"):
        table.add([{"text": False}], on_bad_vectors="drop")
    assert table.count_rows() == 0


class _CohereBatchBedrockClient:
    """Mimics bedrock-runtime for Cohere text embedding batches."""

    def __init__(self, ndims: int = 1024, *, barrier: threading.Barrier | None = None):
        self.ndims = ndims
        self.barrier = barrier
        self.calls: list[dict] = []
        self._lock = threading.Lock()

    def invoke_model(self, body, modelId, accept, contentType):
        payload = json.loads(body)
        with self._lock:
            self.calls.append(payload)
        texts = payload["texts"]
        if not texts or len(texts) > 96:
            raise ValueError(f"texts length out of bounds: {len(texts)}")
        if any(not isinstance(text, str) or not text for text in texts):
            raise ValueError("texts must contain non-empty strings")
        if self.barrier is not None:
            self.barrier.wait()
        vectors = [[float(len(text))] + [0.0] * (self.ndims - 1) for text in texts]
        response = json.dumps({"embeddings": vectors}).encode()
        return {"body": io.BytesIO(response)}


def test_bedrock_text_cohere_batches_1000_rows_into_11_requests(tmp_path, monkeypatch):
    client = _CohereBatchBedrockClient(ndims=1024)
    monkeypatch.setattr(boto3.Session, "client", lambda *args, **kwargs: client)
    model = (
        get_registry()
        .get("bedrock-text")
        .create(name="cohere.embed-english-v3", max_retries=0)
    )

    class Doc(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    rows = [{"text": f"doc-{i}"} for i in range(1000)]
    table = lancedb.connect(tmp_path).create_table("docs", schema=Doc)
    table.add(rows)

    assert len(client.calls) == 11
    assert [len(call["texts"]) for call in client.calls] == [96] * 10 + [40]
    assert all(call["input_type"] == "search_document" for call in client.calls)
    stored = table.to_arrow()["vector"].to_pylist()
    assert [vector[0] for vector in stored] == [float(len(row["text"])) for row in rows]


@pytest.mark.parametrize(
    "batch_size, count, expected_sizes",
    [
        (2, 5, [2, 2, 1]),
        (None, 100, [96, 4]),
        (200, 100, [96, 4]),
    ],
    ids=["custom-smaller", "default-96", "capped-at-96"],
)
def test_bedrock_text_cohere_honors_batch_size(batch_size, count, expected_sizes):
    kwargs = {"batch_size": batch_size} if batch_size is not None else {}
    func = (
        get_registry()
        .get("bedrock-text")
        .create(name="cohere.embed-multilingual-v3", max_retries=0, **kwargs)
    )
    client = _CohereBatchBedrockClient(ndims=2)
    func.__dict__["client"] = client

    texts = [f"t{i}" for i in range(count)]
    vectors = func.compute_source_embeddings_with_retry(texts)

    assert [len(call["texts"]) for call in client.calls] == expected_sizes
    assert [v[0] for v in vectors] == [float(len(text)) for text in texts]


def test_bedrock_text_cohere_skips_empty_and_null_while_batching():
    func = (
        get_registry()
        .get("bedrock-text")
        .create(name="cohere.embed-english-v3", batch_size=2, max_retries=0)
    )
    client = _CohereBatchBedrockClient(ndims=2)
    func.__dict__["client"] = client

    assert func.compute_source_embeddings_with_retry([None, ""]) == [None, None]
    assert client.calls == []

    result = func.compute_source_embeddings_with_retry(["alpha", "", None, "be", "cat"])
    assert result == [[5.0, 0.0], None, None, [2.0, 0.0], [3.0, 0.0]]
    assert [call["texts"] for call in client.calls] == [["alpha", "be"], ["cat"]]


def test_bedrock_text_titan_ignores_batch_size():
    func = (
        get_registry()
        .get("bedrock-text")
        .create(name="amazon.titan-embed-text-v1", batch_size=2, max_retries=0)
    )
    client = _EmptyRejectingBedrockClient()
    func.__dict__["client"] = client

    result = func.compute_source_embeddings_with_retry(["alpha", "be", "cat"])

    assert result == [[5.0], [2.0], [3.0]]
    assert [call["inputText"] for call in client.calls] == ["alpha", "be", "cat"]


def test_bedrock_text_cohere_honors_max_concurrency():
    func = (
        get_registry()
        .get("bedrock-text")
        .create(
            name="cohere.embed-multilingual-v3",
            batch_size=2,
            max_concurrency=2,
            max_retries=0,
        )
    )
    client = _CohereBatchBedrockClient(ndims=2, barrier=threading.Barrier(2, timeout=5))
    func.__dict__["client"] = client

    result = func.compute_source_embeddings_with_retry(
        ["alpha", None, "", "be", "cat", "dogs"]
    )

    assert result == [[5.0, 0.0], None, None, [2.0, 0.0], [3.0, 0.0], [4.0, 0.0]]
    assert sorted(call["texts"] for call in client.calls) == [
        ["alpha", "be"],
        ["cat", "dogs"],
    ]


def test_bedrock_text_cohere_retries_failed_slice_only(bedrock_runtime, mocker):
    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry")
    model_id = "cohere.embed-english-v3"
    model = (
        get_registry()
        .get("bedrock-text")
        .create(name=model_id, batch_size=2, max_retries=1)
    )
    invoke = mocker.spy(bedrock_runtime, "invoke_model")
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model_id, {"embeddings": [[1.0], [2.0]]})
        stub.add_client_error(
            "invoke_model",
            service_error_code="ThrottlingException",
            http_status_code=429,
        )
        stub_embedding(stub, model_id, {"embeddings": [[3.0], [4.0]]})
        stub.add_client_error(
            "invoke_model",
            service_error_code="ValidationException",
            http_status_code=400,
        )
        assert model.compute_source_embeddings_with_retry(["a", "b", "c", "d"]) == [
            [1.0],
            [2.0],
            [3.0],
            [4.0],
        ]
        with pytest.raises(ValueError, match="ValidationException"):
            model.compute_source_embeddings_with_retry(["e", "f"])
        stub.assert_no_pending_responses()

    assert sleep.call_count == 1
    bodies = [json.loads(call.kwargs["body"]) for call in invoke.call_args_list]
    assert [body["texts"] for body in bodies] == [
        ["a", "b"],
        ["c", "d"],
        ["c", "d"],
        ["e", "f"],
    ]


@pytest.mark.parametrize(
    "embeddings, match",
    [
        ([[1.0]], "^Bedrock Cohere returned 1 embeddings for 2 inputs$"),
        (
            [[1.0], [2.0], [3.0]],
            "^Bedrock Cohere returned 3 embeddings for 2 inputs$",
        ),
        ([[1.0], None], "^Bedrock Cohere response must contain"),
        ([[1.0], []], "^Bedrock Cohere response must contain"),
        ([[1.0], [float("nan")]], "^Bedrock Cohere response must contain"),
    ],
    ids=["too-few", "too-many", "null-item", "empty-item", "nan-item"],
)
def test_bedrock_text_cohere_validates_batch_response(
    tmp_path, bedrock_runtime, embeddings, match
):
    model_id = "cohere.embed-multilingual-v3"
    model = get_registry().get("bedrock-text").create(name=model_id, max_retries=0)
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model_id, {"embeddings": embeddings})
        with pytest.raises(ValueError, match=match):
            model.compute_source_embeddings(["first", "second"])
        stub.assert_no_pending_responses()

    class Row(LanceModel):
        text: str | None = model.SourceField()
        vector: Vector(model.ndims()) | None = model.VectorField()

    table = lancedb.connect(tmp_path).create_table("docs", schema=Row)
    with Stubber(bedrock_runtime) as stub:
        stub_embedding(stub, model_id, {"embeddings": embeddings})
        with pytest.raises(RuntimeError, match="Bedrock Cohere"):
            table.add([{"text": "first"}, {"text": "second"}], on_bad_vectors="null")
        stub.assert_no_pending_responses()
    assert table.count_rows() == 0


@pytest.mark.parametrize(
    "model_id", ["amazon.titan-embed-text-v1", "cohere.embed-english-v3"]
)
@pytest.mark.parametrize(
    "method, payload",
    [
        ("compute_source_embeddings", ["hello"]),
        ("compute_source_embeddings_with_retry", ["hello"]),
        ("compute_query_embeddings_with_retry", "hello"),
    ],
)
@pytest.mark.parametrize("subclass_override", [False, True], ids=["direct", "subclass"])
def test_bedrock_text_missing_boto3_raises_import_error_without_retry(
    monkeypatch, mocker, model_id, method, payload, subclass_override
):
    import sys

    from lancedb.embeddings.bedrock import BedRockText

    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry")
    monkeypatch.setitem(sys.modules, "boto3", None)

    cls = BedRockText
    if subclass_override:

        class SubBedRock(BedRockText):
            def generate_embeddings(self, texts, *args, **kwargs):
                return super().generate_embeddings(texts, *args, **kwargs)

        cls = SubBedRock

    model = cls.create(name=model_id, max_retries=3)
    with pytest.raises(ImportError, match="boto3"):
        getattr(model, method)(payload)
    sleep.assert_not_called()


@pytest.mark.parametrize(
    "http_status, error_code",
    [
        (403, "AccessDeniedException"),
        (400, "ValidationException"),
    ],
)
@pytest.mark.parametrize(
    "method, payload",
    [
        ("compute_source_embeddings_with_retry", ["hello"]),
        ("compute_query_embeddings_with_retry", "hello"),
    ],
    ids=["source", "query"],
)
def test_bedrock_text_subclass_override_does_not_retry_permanent_4xx(
    bedrock_runtime, mocker, http_status, error_code, method, payload
):
    from botocore.exceptions import ClientError

    from lancedb.embeddings.bedrock import BedRockText

    class SubBedRock(BedRockText):
        def generate_embeddings(self, texts, *args, **kwargs):
            return super().generate_embeddings(texts, *args, **kwargs)

    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry")
    model = SubBedRock.create(max_retries=3)
    with Stubber(bedrock_runtime) as stub:
        stub.add_client_error(
            "invoke_model",
            service_error_code=error_code,
            http_status_code=http_status,
        )
        with pytest.raises(ValueError, match=error_code) as exc_info:
            getattr(model, method)(payload)
        stub.assert_no_pending_responses()

    assert isinstance(exc_info.value.__cause__, ClientError)
    sleep.assert_not_called()


def test_bedrock_text_subclass_override_still_retries_aws_400_throttling(
    bedrock_runtime, mocker
):
    from lancedb.embeddings.bedrock import BedRockText

    class SubBedRock(BedRockText):
        def generate_embeddings(self, texts, *args, **kwargs):
            return super().generate_embeddings(texts, *args, **kwargs)

    sleep = mocker.patch("lancedb.embeddings.utils._wait_for_retry")
    model = SubBedRock.create(max_retries=2)
    with Stubber(bedrock_runtime) as stub:
        stub.add_client_error(
            "invoke_model",
            service_error_code="ThrottlingException",
            http_status_code=400,
        )
        stub_embedding(stub, model.name, {"embedding": [1.0, 2.0]})
        assert model.compute_source_embeddings_with_retry(["hello"]) == [[1.0, 2.0]]
        stub.assert_no_pending_responses()

    sleep.assert_called_once()


@pytest.mark.parametrize(
    "model_name", ["amazon.titan-embed-text-v1", "cohere.embed-english-v3"]
)
@pytest.mark.parametrize("value", ["hello", None, ""])
def test_bedrock_direct_generate_embeddings_accepts_scalar_numpy(model_name, value):
    import numpy as np

    func = get_registry().get("bedrock-text").create(name=model_name, max_retries=0)
    client = (
        _CohereBatchBedrockClient(ndims=2)
        if model_name.startswith("cohere")
        else _EmptyRejectingBedrockClient()
    )
    func.__dict__["client"] = client
    vectors = func.generate_embeddings(np.array(value, dtype=object))
    if value:
        assert vectors == ([[5.0, 0.0]] if model_name.startswith("cohere") else [[5.0]])
        assert len(client.calls) == 1
    else:
        assert vectors == [None]
        assert client.calls == []


@pytest.mark.parametrize("override", [None, "search_query"])
def test_direct_bedrock_source_mode(override):
    func = (
        get_registry()
        .get("bedrock-text")
        .create(
            name="cohere.embed-english-v3",
            source_input_type="classification",
            batch_size=1,
        )
    )
    client = _CohereBatchBedrockClient(ndims=2)
    func.__dict__["client"] = client
    kwargs = {"input_type": override} if override else {}
    func.generate_embeddings(["one", None, "two"], **kwargs)
    assert [call["input_type"] for call in client.calls] == [
        override or "classification"
    ] * 2


@pytest.mark.parametrize("batch_size", [1, 2])
def test_bedrock_ragged_vectors(monkeypatch, batch_size):
    func = (
        get_registry()
        .get("bedrock-text")
        .create(
            name="cohere.embed-english-v3", batch_size=batch_size, max_concurrency=1
        )
    )

    def generate(self, texts, **kwargs):
        return [[1.0] * len(text) for text in texts]

    monkeypatch.setattr(type(func), "_generate_cohere_embeddings", generate)
    with pytest.raises(ValueError, match="index 2"):
        func.generate_embeddings(["ab", None, "c"])
    assert func.generate_embeddings(["ab", None, "cd"]) == [
        [1.0, 1.0],
        None,
        [1.0, 1.0],
    ]

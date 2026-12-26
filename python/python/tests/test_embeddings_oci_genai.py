# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Unit tests for the OCI Generative AI embedding function.

The ``oci`` SDK is replaced with a small fake so these run without the package
or cloud credentials. Live coverage lives in ``test_embeddings_slow.py``.
"""

import os
import pickle
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import lancedb
import numpy as np
import pytest
from lancedb.embeddings import OCIGenAIEmbeddings, get_registry
from lancedb.embeddings.oci_genai import EMBEDDING_BATCH_SIZE, OCIGenAIServiceError
from lancedb.pydantic import LanceModel, Vector
from pydantic import ValidationError

DIMS = 8
COMPARTMENT = "ocid1.compartment.oc1..test"


class FakeServiceError(Exception):
    """Mimics ``oci.exceptions.ServiceError``."""

    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def _fake_embed_text(details):
    # Deterministic embeddings: first component encodes len(text) so ordering
    # and nearest-neighbour behaviour can be asserted.
    dims = getattr(details, "output_dimensions", None) or DIMS
    embeddings = [[float(len(text))] + [0.0] * (dims - 1) for text in details.inputs]
    return SimpleNamespace(data=SimpleNamespace(embeddings=embeddings))


@pytest.fixture
def fake_oci():
    """Stand-in for the ``oci`` package, injected via attempt_import_or_raise."""
    oci = MagicMock(name="oci")
    oci.exceptions.ServiceError = FakeServiceError
    models = oci.generative_ai_inference.models
    models.EmbedTextDetails.side_effect = lambda **kw: SimpleNamespace(**kw)
    models.OnDemandServingMode.side_effect = lambda **kw: SimpleNamespace(
        serving_type="ON_DEMAND", **kw
    )
    models.DedicatedServingMode.side_effect = lambda **kw: SimpleNamespace(
        serving_type="DEDICATED", **kw
    )
    oci.config.from_file.return_value = {"key_file": "~/.oci/key.pem"}
    client = oci.generative_ai_inference.GenerativeAiInferenceClient.return_value
    client.embed_text.side_effect = _fake_embed_text
    with patch(
        "lancedb.embeddings.oci_genai.attempt_import_or_raise", return_value=oci
    ):
        yield oci


def _create(**kwargs):
    kwargs.setdefault("compartment_id", COMPARTMENT)
    kwargs.setdefault("max_retries", 0)
    return get_registry().get("oci-genai").create(**kwargs)


def _client(fake_oci):
    return fake_oci.generative_ai_inference.GenerativeAiInferenceClient.return_value


def _client_kwargs(fake_oci):
    return fake_oci.generative_ai_inference.GenerativeAiInferenceClient.call_args.kwargs


def _embed_requests(fake_oci):
    return [call.args[0] for call in _client(fake_oci).embed_text.call_args_list]


def test_oci_genai_registered():
    assert get_registry().get("oci-genai") is OCIGenAIEmbeddings
    assert "cohere.embed-v4.0" in OCIGenAIEmbeddings.model_names()
    func = _create()
    assert func.name == "cohere.embed-v4.0"
    assert func.auth_type == "API_KEY"
    assert func.truncate == "END"
    assert func.sensitive_keys() == []


def test_oci_genai_service_endpoint(fake_oci):
    default = _create()
    assert default.endpoints() == []
    default._client
    assert (
        _client_kwargs(fake_oci)["service_endpoint"]
        == "https://inference.generativeai.us-chicago-1.oci.oraclecloud.com"
    )

    regional = _create(region="eu-frankfurt-1")
    regional_endpoint = (
        "https://inference.generativeai.eu-frankfurt-1.oci.oraclecloud.com"
    )
    assert regional.endpoints() == [regional_endpoint]
    regional._client
    assert _client_kwargs(fake_oci)["service_endpoint"] == regional_endpoint

    custom = "https://inference.generativeai.us-langley-1.oci.oraclegovcloud.com"
    explicit = _create(region="us-chicago-1", service_endpoint=custom)
    assert explicit.endpoints() == [custom]
    explicit._client
    assert _client_kwargs(fake_oci)["service_endpoint"] == custom


def test_oci_genai_client_disables_sdk_retries(fake_oci):
    _create()._client
    kwargs = _client_kwargs(fake_oci)
    assert kwargs["retry_strategy"] is fake_oci.retry.NoneRetryStrategy.return_value


def test_oci_genai_api_key_auth(fake_oci, tmp_path):
    config_file = str(tmp_path / "config")
    func = _create(auth_profile="MYPROFILE", auth_file_location=config_file)
    func._client
    fake_oci.config.from_file.assert_called_once_with(
        file_location=config_file, profile_name="MYPROFILE"
    )
    kwargs = _client_kwargs(fake_oci)
    assert kwargs["config"] is fake_oci.config.from_file.return_value
    assert "signer" not in kwargs


def test_oci_genai_api_key_rejects_session_profile(fake_oci):
    fake_oci.config.from_file.return_value = {
        "key_file": "~/.oci/sessions/x/key.pem",
        "security_token_file": "~/.oci/sessions/x/token",
    }
    with pytest.raises(ValueError, match="SECURITY_TOKEN"):
        _create(auth_type="API_KEY")._client


def test_oci_genai_security_token_auth(fake_oci, tmp_path):
    token_file = tmp_path / "token"
    token_file.write_text("session-token\n")
    fake_oci.config.from_file.return_value = {
        "key_file": "~/.oci/sessions/x/key.pem",
        "security_token_file": str(token_file),
    }
    _create(auth_type="SECURITY_TOKEN", auth_profile="SESSION")._client

    fake_oci.signer.load_private_key_from_file.assert_called_once_with(
        os.path.expanduser("~/.oci/sessions/x/key.pem"), None
    )
    fake_oci.auth.signers.SecurityTokenSigner.assert_called_once_with(
        "session-token", fake_oci.signer.load_private_key_from_file.return_value
    )
    kwargs = _client_kwargs(fake_oci)
    assert kwargs["signer"] is fake_oci.auth.signers.SecurityTokenSigner.return_value
    assert kwargs["config"] is fake_oci.config.from_file.return_value


def test_oci_genai_security_token_requires_token_file(fake_oci):
    with pytest.raises(ValueError, match="security_token_file"):
        _create(auth_type="SECURITY_TOKEN")._client


@pytest.mark.parametrize(
    "auth_type,factory",
    [
        ("INSTANCE_PRINCIPAL", "InstancePrincipalsSecurityTokenSigner"),
        ("RESOURCE_PRINCIPAL", "get_resource_principals_signer"),
    ],
)
def test_oci_genai_principal_auth(fake_oci, auth_type, factory):
    _create(auth_type=auth_type)._client
    signer_factory = getattr(fake_oci.auth.signers, factory)
    signer_factory.assert_called_once_with()
    kwargs = _client_kwargs(fake_oci)
    assert kwargs["config"] == {}
    assert kwargs["signer"] is signer_factory.return_value
    fake_oci.config.from_file.assert_not_called()


def test_oci_genai_rejects_invalid_config():
    with pytest.raises(ValidationError, match="auth_type"):
        _create(auth_type="PASSWORD")
    with pytest.raises(ValidationError, match="truncate"):
        _create(truncate="MIDDLE")
    with pytest.raises(ValidationError, match="output_dimensions"):
        _create(output_dimensions=0)
    with pytest.raises(ValidationError, match="output_dimensions"):
        _create(output_dimensions=-8)
    with pytest.raises(ValidationError, match="output_dimensions"):
        _create(output_dimensions=True)
    with pytest.raises(ValidationError, match="output_dimensions"):
        _create(output_dimensions=False)


def test_oci_genai_compartment_id_required(fake_oci, monkeypatch):
    monkeypatch.delenv("OCI_COMPARTMENT_ID", raising=False)
    func = get_registry().get("oci-genai").create(max_retries=0)
    with pytest.raises(ValueError, match="OCI_COMPARTMENT_ID"):
        func.compute_source_embeddings(["hello"])
    assert _embed_requests(fake_oci) == []

    monkeypatch.setenv("OCI_COMPARTMENT_ID", "ocid1.compartment.oc1..from-env")
    func.compute_source_embeddings(["hello"])
    assert _embed_requests(fake_oci)[0].compartment_id == (
        "ocid1.compartment.oc1..from-env"
    )


def test_oci_genai_request_shape(fake_oci):
    func = _create(name="cohere.embed-multilingual-v3.0", truncate="START")
    func.compute_source_embeddings(["hello"])
    (details,) = _embed_requests(fake_oci)
    assert details.inputs == ["hello"]
    assert details.compartment_id == COMPARTMENT
    assert details.truncate == "START"
    assert details.input_type == "SEARCH_DOCUMENT"
    assert details.serving_mode.serving_type == "ON_DEMAND"
    assert details.serving_mode.model_id == "cohere.embed-multilingual-v3.0"
    # only sent when configured so older SDKs / models keep working
    assert not hasattr(details, "output_dimensions")


def test_oci_genai_dedicated_endpoint(fake_oci):
    endpoint = "ocid1.generativeaiendpoint.oc1.us-chicago-1.test"
    _create(name=endpoint).compute_source_embeddings(["hello"])
    (details,) = _embed_requests(fake_oci)
    assert details.serving_mode.serving_type == "DEDICATED"
    assert details.serving_mode.endpoint_id == endpoint


def test_oci_genai_query_and_source_input_types(fake_oci):
    func = _create()
    func.compute_source_embeddings(["a document"])
    func.compute_query_embeddings("a query")
    source, query = _embed_requests(fake_oci)
    assert source.input_type == "SEARCH_DOCUMENT"
    assert query.input_type == "SEARCH_QUERY"

    custom = _create(source_input_type="CLUSTERING", query_input_type="CLASSIFICATION")
    custom.compute_source_embeddings(["a document"])
    custom.compute_query_embeddings("a query")
    source, query = _embed_requests(fake_oci)[2:]
    assert source.input_type == "CLUSTERING"
    assert query.input_type == "CLASSIFICATION"


def test_oci_genai_batches_at_service_limit(fake_oci):
    assert EMBEDDING_BATCH_SIZE == 96
    texts = [f"text {i:03d}" for i in range(2 * EMBEDDING_BATCH_SIZE + 8)]
    embeddings = _create().compute_source_embeddings(texts)

    requests = _embed_requests(fake_oci)
    assert [len(r.inputs) for r in requests] == [96, 96, 8]
    assert [t for r in requests for t in r.inputs] == texts
    assert all(r.input_type == "SEARCH_DOCUMENT" for r in requests)
    assert len(embeddings) == len(texts)
    assert [e[0] for e in embeddings] == [float(len(t)) for t in texts]


@pytest.mark.parametrize("count", [1, 3])
def test_oci_genai_rejects_wrong_embedding_count(fake_oci, count):
    response = SimpleNamespace(data=SimpleNamespace(embeddings=[[1.0] * DIMS] * count))
    _client(fake_oci).embed_text.side_effect = [response]
    with pytest.raises(
        ValueError, match=f"OCI returned {count} embeddings for 2 inputs"
    ):
        _create().compute_source_embeddings(["first", "", "last"])


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(None, id="null-data"),
        pytest.param(SimpleNamespace(embeddings=None), id="null-embeddings"),
        pytest.param(SimpleNamespace(embeddings="x"), id="str"),
        pytest.param(SimpleNamespace(embeddings=b"x"), id="bytes"),
        pytest.param(SimpleNamespace(embeddings=bytearray(b"x")), id="bytearray"),
        pytest.param(SimpleNamespace(embeddings={0: [1.0]}), id="non-sequence"),
    ],
)
@pytest.mark.parametrize("probe_dimensions", [False, True], ids=["generate", "ndims"])
def test_oci_genai_rejects_missing_embedding_sequence(fake_oci, data, probe_dimensions):
    _client(fake_oci).embed_text.side_effect = [SimpleNamespace(data=data)]
    func = _create()

    with pytest.raises(ValueError, match="^OCI response is missing embeddings$"):
        if probe_dimensions:
            func.ndims()
        else:
            func.generate_embeddings(["hello"])
    assert "_resolved_ndims" not in func.__dict__


def test_oci_genai_empty_inputs_are_skipped(fake_oci):
    func = _create()
    assert func.compute_source_embeddings([]) == []
    assert _embed_requests(fake_oci) == []

    embeddings = func.compute_source_embeddings(["hello", "", None, "world"])
    (details,) = _embed_requests(fake_oci)
    assert details.inputs == ["hello", "world"]
    assert embeddings[1] is None
    assert embeddings[2] is None
    assert embeddings[0][0] == 5.0
    assert embeddings[3][0] == 5.0


def test_oci_genai_ndims_probe_is_cached(fake_oci):
    func = _create()
    assert func.ndims() == DIMS
    assert func.ndims() == DIMS
    assert len(_embed_requests(fake_oci)) == 1


def test_oci_genai_output_dimensions(fake_oci):
    func = _create(output_dimensions=512)
    assert func.ndims() == 512
    assert _embed_requests(fake_oci) == []  # no probe request needed

    embeddings = func.compute_source_embeddings(["hello"])
    query_embeddings = func.compute_query_embeddings("hello")
    source, query = _embed_requests(fake_oci)
    assert source.output_dimensions == 512
    assert query.output_dimensions == 512
    assert len(embeddings[0]) == 512
    assert len(query_embeddings[0]) == 512


def test_oci_genai_rejects_mismatched_output_dimensions_source(fake_oci):
    response = SimpleNamespace(
        data=SimpleNamespace(embeddings=[[1.0] * 512, [1.0] * DIMS])
    )
    _client(fake_oci).embed_text.side_effect = [response]
    func = _create(output_dimensions=512)
    with pytest.raises(
        ValueError,
        match=f"index 2.*{DIMS} dimensions, expected 512",
    ):
        func.compute_source_embeddings(["first", "", "last"])
    requests = _embed_requests(fake_oci)
    assert len(requests) == 1
    assert requests[0].input_type == "SEARCH_DOCUMENT"
    assert requests[0].output_dimensions == 512


def test_oci_genai_rejects_mismatched_output_dimensions_query(fake_oci):
    response = SimpleNamespace(data=SimpleNamespace(embeddings=[[1.0] * DIMS]))
    _client(fake_oci).embed_text.side_effect = [response]
    func = _create(output_dimensions=512)
    with pytest.raises(
        ValueError,
        match=f"index 0.*{DIMS} dimensions, expected 512",
    ):
        func.compute_query_embeddings("hello")
    requests = _embed_requests(fake_oci)
    assert len(requests) == 1
    assert requests[0].input_type == "SEARCH_QUERY"
    assert requests[0].output_dimensions == 512


def test_oci_genai_rejects_mismatched_cached_ndims(fake_oci):
    func = _create()
    assert func.ndims() == DIMS
    _client(fake_oci).embed_text.side_effect = [
        SimpleNamespace(data=SimpleNamespace(embeddings=[[1.0] * (DIMS + 1)]))
    ]
    with pytest.raises(
        ValueError,
        match=f"index 0.*{DIMS + 1} dimensions, expected {DIMS}",
    ):
        func.compute_query_embeddings("hello")
    assert len(_embed_requests(fake_oci)) == 2


def test_oci_genai_unconfigured_validates_without_extra_probe(fake_oci):
    func = _create()
    _client(fake_oci).embed_text.side_effect = [
        SimpleNamespace(
            data=SimpleNamespace(embeddings=[[1.0] * DIMS, [1.0] * (DIMS + 1)])
        )
    ]
    with pytest.raises(
        ValueError,
        match=f"index 1.*{DIMS + 1} dimensions, expected {DIMS}",
    ):
        func.compute_source_embeddings(["first", "second"])
    assert len(_embed_requests(fake_oci)) == 1
    assert "_resolved_ndims" not in func.__dict__


@pytest.mark.parametrize(
    "bad_embedding",
    [
        [[1.0, 2.0, 3.0]],
        {"a": 1.0},
        {1.0, 2.0},
        np.array([[1.0, 2.0]]),
        np.array(1.0),
        np.array([1, 2], dtype="timedelta64[D]"),
        [np.timedelta64(1, "D")],
        [True, False],
        ["bad"],
    ],
)
def test_oci_genai_rejects_malformed_embeddings_without_poisoning_cache(
    fake_oci, bad_embedding
):
    bad_response = SimpleNamespace(data=SimpleNamespace(embeddings=[bad_embedding]))
    valid_response = SimpleNamespace(data=SimpleNamespace(embeddings=[[1.0, 2.0]]))

    probe_func = _create()
    _client(fake_oci).embed_text.side_effect = [bad_response, valid_response]
    with pytest.raises(ValueError, match="invalid embedding"):
        probe_func.ndims()
    assert "_resolved_ndims" not in probe_func.__dict__
    assert probe_func.ndims() == 2

    query_func = _create()
    _client(fake_oci).embed_text.side_effect = [bad_response, valid_response]
    with pytest.raises(ValueError, match="invalid embedding"):
        query_func.compute_query_embeddings("hello")
    assert "_resolved_ndims" not in query_func.__dict__
    assert query_func.compute_source_embeddings(["hello"]) == [[1.0, 2.0]]
    assert query_func.ndims() == 2


@patch("lancedb.embeddings.utils._wait_for_retry")
def test_oci_genai_auth_errors_are_not_retried(mock_sleep, fake_oci):
    _client(fake_oci).embed_text.side_effect = FakeServiceError(
        401, "NotAuthenticated", "The required information was not provided."
    )
    func = _create(max_retries=3)
    with pytest.raises(OCIGenAIServiceError, match="HTTP 401") as exc_info:
        func.compute_source_embeddings_with_retry(["hello"])

    assert exc_info.value.status_code == 401
    assert "oci session authenticate" in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, FakeServiceError)
    assert _client(fake_oci).embed_text.call_count == 1
    mock_sleep.assert_not_called()


@pytest.mark.parametrize("operation", ["add", "search"])
@pytest.mark.parametrize("problem", ["compartment", "profile", "auth_type"])
@patch("lancedb.embeddings.utils._wait_for_retry")
def test_oci_genai_config_errors_are_not_retried(
    mock_sleep, fake_oci, monkeypatch, tmp_path, problem, operation
):
    monkeypatch.delenv("OCI_COMPARTMENT_ID", raising=False)
    settings = {"output_dimensions": DIMS, "max_retries": 3}
    if problem == "compartment":
        settings["compartment_id"] = None
        message = "compartment_id is required"
    elif problem == "profile":
        fake_oci.config.from_file.side_effect = KeyError("Profile 'PROD' not found")
        message = "Profile 'PROD' not found"
    else:
        fake_oci.config.from_file.return_value["security_token_file"] = "token"
        message = "session-token profile"
    func = _create(**settings)

    class Docs(LanceModel):
        text: str = func.SourceField()
        vector: Vector(DIMS) = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("docs", schema=Docs)
    with pytest.raises(Exception, match=message):
        if operation == "add":
            table.add([{"text": "hello"}])
        else:
            table.search("hello").to_list()
    mock_sleep.assert_not_called()


@pytest.mark.parametrize("method", ["query", "source"])
@patch("lancedb.embeddings.utils._wait_for_retry")
def test_oci_genai_principal_errors_are_retried(mock_sleep, fake_oci, method):
    # These credentials come from a metadata service, which can fail for a moment.
    signer = fake_oci.auth.signers.InstancePrincipalsSecurityTokenSigner
    signer.side_effect = [ConnectionError("metadata service"), signer.return_value]
    func = _create(auth_type="INSTANCE_PRINCIPAL", max_retries=2)
    result = getattr(func, f"compute_{method}_embeddings_with_retry")("hello")
    assert result[0][0] == 5.0
    assert mock_sleep.call_count == 1


@pytest.mark.parametrize("status, retries", [(403, 0), (503, 2)])
@pytest.mark.parametrize("method", ["query", "source"])
@patch("lancedb.embeddings.utils._wait_for_retry")
def test_oci_genai_principal_service_errors(
    mock_sleep, fake_oci, method, status, retries
):
    signer = fake_oci.auth.signers.InstancePrincipalsSecurityTokenSigner
    signer.side_effect = FakeServiceError(status, "Code", "no token")
    func = _create(auth_type="INSTANCE_PRINCIPAL", max_retries=2)
    with pytest.raises(OCIGenAIServiceError, match=f"HTTP {status}"):
        getattr(func, f"compute_{method}_embeddings_with_retry")("hello")
    assert mock_sleep.call_count == retries


@pytest.mark.parametrize("query", ["hello", ["hello"], np.array(["hello", "a"])])
@patch("lancedb.embeddings.utils._wait_for_retry")
def test_oci_genai_query_checks_settings_once(mock_sleep, fake_oci, query, monkeypatch):
    monkeypatch.delenv("OCI_COMPARTMENT_ID", raising=False)
    func = OCIGenAIEmbeddings()
    with pytest.raises(ValueError, match="compartment"):
        func.compute_query_embeddings_with_retry(query)
    with pytest.raises(ValueError, match="compartment"):
        func.compute_query_embeddings_with_retry(query=query)
    mock_sleep.assert_not_called()
    assert func.compute_query_embeddings_with_retry("") == [None]


@patch("lancedb.embeddings.utils._wait_for_retry")
def test_oci_genai_query_retries_broken_response(mock_sleep, fake_oci):
    replies = iter([SimpleNamespace(data=SimpleNamespace(embeddings=None))])
    _client(fake_oci).embed_text.side_effect = lambda details: next(
        replies, None
    ) or _fake_embed_text(details)

    func = OCIGenAIEmbeddings(compartment_id="ocid1.compartment.oc1..test")
    assert func.compute_query_embeddings_with_retry("hello")[0] is not None
    assert _client(fake_oci).embed_text.call_count == 2
    # The settings check must not use up an iterator.
    assert len(func.compute_query_embeddings_with_retry(iter(["hello", "a"]))) == 2


def test_oci_genai_source_retry_override_leaves_queries_alone(fake_oci):
    class CustomRetry(OCIGenAIEmbeddings):
        def compute_source_embeddings_with_retry(self, texts):
            raise AssertionError("only for sources")

    func = CustomRetry(compartment_id="compartment", output_dimensions=DIMS)
    result = func.compute_query_embeddings_with_retry("hello")
    assert result == [[5.0] + [0.0] * (DIMS - 1)]


def test_oci_genai_query_retry_keeps_call_arguments(fake_oci):
    class DefaultQuery(OCIGenAIEmbeddings):
        def compute_query_embeddings(self, query="default"):
            return [query]

    class KeywordQuery(OCIGenAIEmbeddings):
        def compute_query_embeddings(self, *, query):
            return [query]

    default = DefaultQuery.create(max_retries=0)
    assert default.compute_query_embeddings_with_retry() == ["default"]
    keyword = KeywordQuery.create(max_retries=0)
    assert keyword.compute_query_embeddings_with_retry(query="hello") == ["hello"]

    func = OCIGenAIEmbeddings.create(compartment_id=COMPARTMENT, max_retries=0)
    assert func.compute_query_embeddings_with_retry(query="hello")[0] is not None


@patch("lancedb.embeddings.utils._wait_for_retry")
def test_oci_genai_server_errors_are_retried(mock_sleep, fake_oci):
    _client(fake_oci).embed_text.side_effect = FakeServiceError(
        500, "InternalError", "try again"
    )
    func = _create(max_retries=2)
    with pytest.raises(OCIGenAIServiceError, match="HTTP 500"):
        func.compute_source_embeddings_with_retry(["hello"])
    assert _client(fake_oci).embed_text.call_count == 3


def test_oci_genai_pickle_after_client_created(fake_oci):
    func = _create(auth_profile="MYPROFILE")
    func.compute_source_embeddings(["hello"])
    assert "_client" in func.__dict__

    restored = pickle.loads(pickle.dumps(func))
    assert "_client" not in restored.__dict__
    assert restored.compartment_id == COMPARTMENT
    assert restored.auth_profile == "MYPROFILE"


def test_oci_genai_table_round_trip(fake_oci):
    func = _create(region="us-ashburn-1", auth_profile="MYPROFILE")

    class Docs(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    db = lancedb.connect("memory://")
    tbl = db.create_table("docs", schema=Docs, mode="overwrite")
    tbl.add([{"text": "hello"}, {"text": "goodbye world"}])
    assert len(tbl.to_arrow()["vector"][0].as_py()) == DIMS

    # the fake embeds len(text), so an equally long query lands on that row
    hits = tbl.search("goodbye world").limit(1).to_arrow()
    assert hits["text"][0].as_py() == "goodbye world"
    assert _embed_requests(fake_oci)[-1].input_type == "SEARCH_QUERY"

    parsed = tbl.embedding_functions["vector"].function
    assert isinstance(parsed, OCIGenAIEmbeddings)
    assert parsed.safe_model_dump() == {
        "compartment_id": COMPARTMENT,
        "max_retries": 0,
        "region": "us-ashburn-1",
        "auth_profile": "MYPROFILE",
    }


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize("as_array", [False, True])
@pytest.mark.parametrize("method", ["ndims", "source", "query"])
def test_oci_rejects_nonfinite_embeddings(fake_oci, value, as_array, method):
    embedding = [1.0, value]
    if as_array:
        embedding = np.array(embedding)
    _client(fake_oci).embed_text.side_effect = [
        SimpleNamespace(data=SimpleNamespace(embeddings=[embedding]))
    ]
    func = _create()
    with pytest.raises(ValueError, match="invalid embedding at index 0"):
        if method == "ndims":
            func.ndims()
        elif method == "source":
            func.compute_source_embeddings(["hello"])
        else:
            func.compute_query_embeddings("hello")
    assert "_resolved_ndims" not in func.__dict__


@pytest.mark.parametrize("value", ["hello", "", None])
def test_oci_genai_direct_numpy_scalar_input(fake_oci, value):
    model = _create()
    result = model.generate_embeddings(np.array(value))
    if value:
        assert result[0][0] == len(value)
        assert _embed_requests(fake_oci)[0].inputs == [value]
    else:
        assert result == [None]
        assert _embed_requests(fake_oci) == []


def test_oci_updated_copy_refreshes_dimensions_and_endpoint(fake_oci):
    original = _create()
    assert original.ndims() == DIMS
    endpoint = "https://inference.example.com"
    copied = original.model_copy(
        update={"output_dimensions": 512, "service_endpoint": endpoint}
    )
    assert copied.ndims() == 512
    assert copied.safe_model_dump()["output_dimensions"] == 512
    assert "output_dimensions" not in original.safe_model_dump()
    assert len(copied.compute_query_embeddings("hello")[0]) == 512
    assert _client_kwargs(fake_oci)["service_endpoint"] == endpoint
    assert original.ndims() == DIMS
    assert len(_embed_requests(fake_oci)) == 2


@pytest.mark.parametrize("as_array", [False, True])
@pytest.mark.parametrize("value", [1e100, -1e100])
def test_oci_coordinate_bounds(fake_oci, as_array, value):
    vector = [1.0, value]
    if as_array:
        vector = np.asarray(vector)
    _client(fake_oci).embed_text.side_effect = [
        SimpleNamespace(data=SimpleNamespace(embeddings=[vector]))
    ]
    func = _create()
    with pytest.raises(ValueError, match="invalid embedding at index 0"):
        func.ndims()
    assert "_resolved_ndims" not in func.__dict__


def test_oci_live_settings(fake_oci):
    func = _create()
    assert func.ndims() == DIMS
    func.output_dimensions = 512
    assert func.ndims() == 512
    endpoint = "https://inference.example.com"
    func.service_endpoint = endpoint
    assert len(func.compute_query_embeddings("hello")[0]) == 512
    assert _client_kwargs(fake_oci)["service_endpoint"] == endpoint
    func.output_dimensions = None
    assert func.ndims() == DIMS
    assert len(_embed_requests(fake_oci)) == 3


def test_oci_model_copy_preserves_var_sanitization_and_execution_cache(
    fake_oci, monkeypatch
):
    from typing import Any, Optional
    from lancedb.embeddings import get_registry

    registry = get_registry()
    endpoint = "https://inference.example.com"
    monkeypatch.setattr(
        registry,
        "_variables",
        {**registry._variables, "oci_endpoint": endpoint},
    )

    original = _create()
    assert original.ndims() == DIMS
    cached_client = original._client

    tuned = original.model_copy(update={"batch_size": 16, "max_retries": 2})
    assert tuned._client is cached_client
    assert tuned.ndims() == DIMS
    assert len(_embed_requests(fake_oci)) == 1

    var_copy = original.model_copy(update={"service_endpoint": "$var:oci_endpoint"})
    assert var_copy.service_endpoint == endpoint
    assert var_copy.safe_model_dump()["service_endpoint"] == "$var:oci_endpoint"

    class CustomOCI(OCIGenAIEmbeddings):
        extra_headers: Optional[dict[str, Any]] = None

        @staticmethod
        def sensitive_keys():
            return ["auth_profile"]

    custom = CustomOCI.create(compartment_id=COMPARTMENT)
    headers = {"Authorization": "Bearer super-secret", "tag": ["v1"]}
    copied = custom.model_copy(
        update={"auth_profile": "SECRET_PROFILE", "extra_headers": headers}
    )
    headers["tag"].append("mutated")

    dumped = copied.safe_model_dump()
    assert "auth_profile" not in dumped
    assert "Authorization" not in dumped.get("extra_headers", {})
    assert dumped["extra_headers"] == {"tag": ["v1"]}


def test_oci_masked_sdk_vector(fake_oci):
    vector = np.ma.array([1.0, 2.0], mask=[False, True])
    _client(fake_oci).embed_text.return_value = SimpleNamespace(
        data=SimpleNamespace(embeddings=[vector])
    )
    _client(fake_oci).embed_text.side_effect = None
    func = _create()
    with pytest.raises(ValueError, match="invalid embedding at index 0"):
        func.ndims()
    assert "_resolved_ndims" not in func.__dict__
    vector.mask = False
    assert func.ndims() == 2

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Validation tests for WatsonxEmbeddings."""

from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from lancedb.embeddings.utils import MissingApiKeyError
from lancedb.embeddings.watsonx import WatsonxEmbeddings


def _mock_watsonx_sdk():
    mock_ibm = MagicMock()
    mock_foundation = MagicMock()
    mock_client = MagicMock()
    mock_foundation.Embeddings.return_value = mock_client

    def _fake_import(name):
        if name == "ibm_watsonx_ai":
            return mock_ibm
        if name == "ibm_watsonx_ai.foundation_models":
            return mock_foundation
        raise ImportError(name)

    return mock_ibm, mock_foundation, mock_client, _fake_import


def _make_embeddings(env=None, **kwargs):
    mock_ibm, mock_foundation, mock_client, fake_import = _mock_watsonx_sdk()
    func = WatsonxEmbeddings(**kwargs)
    with patch.dict("os.environ", env or {}, clear=True):
        with patch(
            "lancedb.embeddings.watsonx.attempt_import_or_raise",
            side_effect=fake_import,
        ):
            _ = func._watsonx_client
    return func, mock_ibm, mock_foundation, mock_client


@pytest.mark.parametrize(
    "method_name", ["generate_embeddings", "compute_source_embeddings"]
)
@pytest.mark.parametrize(
    "bad_response",
    [
        [],
        [[0.1, 0.2]],
        [[0.1, 0.2], [0.3, 0.4], [0.5, 0.6]],
        None,
        {"embeddings": [[0.1, 0.2], [0.3, 0.4]]},
        ((0.1, 0.2), (0.3, 0.4)),
        [[0.1, 0.2], None],
        [[0.1, 0.2], []],
        [[0.1, 0.2], (0.3, 0.4)],
        [[0.1, 0.2], [0.3, "0.4"]],
        [[0.1, 0.2], [0.3, True]],
        [[0.1, 0.2], [0.3, np.timedelta64(1, "s")]],
        [[0.1, 0.2], [0.3, np.nan]],
        [[0.1, 0.2], [0.3, np.inf]],
    ],
)
def test_invalid_embed_documents_response_raises(method_name, bad_response):
    func, _, _, mock_client = _make_embeddings(
        env={"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"}
    )
    mock_client.embed_documents.return_value = bad_response

    with pytest.raises(ValueError, match="watsonx"):
        getattr(func, method_name)(["first", "second"])


def test_generate_embeddings_forwards_positional_args_without_type_error():
    func, _, _, mock_client = _make_embeddings(
        env={"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"}
    )
    recorded_calls = []

    def fake_embed_documents(texts, params=None, **kwargs):
        recorded_calls.append((texts, params, kwargs))
        return [[0.1, 0.2] for _ in texts]

    mock_client.embed_documents.side_effect = fake_embed_documents

    result = func.generate_embeddings(["hello"], {"truncate_input_tokens": 64})

    assert result == [[0.1, 0.2]]
    assert recorded_calls == [(["hello"], {"truncate_input_tokens": 64}, {})]


def test_compute_source_embeddings_passes_texts_by_keyword():
    func, _, _, mock_client = _make_embeddings(
        env={"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"}
    )
    mock_client.embed_documents.return_value = [[np.float32(0.5), np.int64(1)]]

    result = func.compute_source_embeddings(["hello"])

    assert result == [[0.5, 1]]
    mock_client.embed_documents.assert_called_once_with(texts=["hello"])


@pytest.mark.parametrize(
    "env,error,match",
    [
        ({"WATSONX_PROJECT_ID": "proj"}, MissingApiKeyError, "WATSONX_API_KEY"),
        (
            {
                "WATSONX_API_KEY": "key",
                "WATSONX_PROJECT_ID": "proj",
                "WATSONX_SPACE_ID": "space",
            },
            ValueError,
            "not both",
        ),
        (
            {"WATSONX_API_KEY": "key"},
            ValueError,
            "WATSONX_PROJECT_ID or WATSONX_SPACE_ID",
        ),
    ],
)
def test_invalid_credentials_are_not_retried(env, error, match):
    _, _, _, fake_import = _mock_watsonx_sdk()
    func = WatsonxEmbeddings.create()
    with (
        patch.dict("os.environ", env, clear=True),
        patch(
            "lancedb.embeddings.watsonx.attempt_import_or_raise",
            side_effect=fake_import,
        ),
        patch("lancedb.embeddings.utils._wait_for_retry") as sleep,
        pytest.raises(error, match=match),
    ):
        func.compute_source_embeddings_with_retry(["hello"])
    sleep.assert_not_called()


@pytest.mark.parametrize(
    "env,init_kwargs,match",
    [
        (
            {},
            {"api_key": "   ", "project_id": "proj"},
            "WATSONX_API_KEY",
        ),
        (
            {"WATSONX_API_KEY": "env-key"},
            {"api_key": "   ", "project_id": "proj"},
            "WATSONX_API_KEY",
        ),
        (
            {"WATSONX_API_KEY": "   ", "WATSONX_PROJECT_ID": "proj"},
            {},
            "WATSONX_API_KEY",
        ),
        (
            {"WATSONX_API_KEY": "key"},
            {"project_id": "   "},
            "WATSONX_PROJECT_ID or WATSONX_SPACE_ID",
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "env-proj"},
            {"project_id": "   "},
            "WATSONX_PROJECT_ID or WATSONX_SPACE_ID",
        ),
        (
            {"WATSONX_API_KEY": "key"},
            {"space_id": "   "},
            "WATSONX_PROJECT_ID or WATSONX_SPACE_ID",
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_SPACE_ID": "env-space"},
            {"space_id": "   "},
            "WATSONX_PROJECT_ID or WATSONX_SPACE_ID",
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "   "},
            {},
            "WATSONX_PROJECT_ID or WATSONX_SPACE_ID",
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_SPACE_ID": "   "},
            {},
            "WATSONX_PROJECT_ID or WATSONX_SPACE_ID",
        ),
    ],
)
def test_whitespace_only_credentials_or_scope_raises(env, init_kwargs, match):
    mock_ibm, mock_foundation, _, fake_import = _mock_watsonx_sdk()
    func = WatsonxEmbeddings(**init_kwargs)

    with patch.dict("os.environ", env, clear=True):
        with patch(
            "lancedb.embeddings.watsonx.attempt_import_or_raise",
            side_effect=fake_import,
        ):
            with pytest.raises(ValueError, match=match):
                _ = func._watsonx_client

    if match == "WATSONX_API_KEY":
        mock_ibm.Credentials.assert_not_called()
    mock_foundation.Embeddings.assert_not_called()


@pytest.mark.parametrize("texts", [np.array("hello"), "hello"])
def test_watsonx_direct_generation_accepts_single_text(texts):
    func, _, _, mock_client = _make_embeddings(
        env={"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"}
    )
    mock_client.embed_documents.side_effect = lambda texts: [[0.5, 1.0] for _ in texts]
    assert func.generate_embeddings(texts) == [[0.5, 1.0]]
    mock_client.embed_documents.assert_called_once_with(texts=["hello"])


def test_watsonx_model_switch():
    _, foundation, _, fake_import = _mock_watsonx_sdk()
    first = "ibm/slate-30m-english-rtrvr-v2"
    second = "intfloat/multilingual-e5-large"
    provider = WatsonxEmbeddings(name=first, api_key="test", project_id="project")
    with patch(
        "lancedb.embeddings.watsonx.attempt_import_or_raise", side_effect=fake_import
    ):
        assert provider.ndims() == 384
        original = provider._watsonx_client
        copied = provider.model_copy(update={"name": second})
        assert copied.ndims() == 1024
        _ = copied._watsonx_client
        assert provider._watsonx_client is original
        assert [c.kwargs["model_id"] for c in foundation.Embeddings.call_args_list] == [
            first,
            second,
        ]


@pytest.mark.parametrize(
    ("update", "check_target", "expected_key", "expected_value"),
    [
        ({"api_key": "new-key"}, "credentials", "api_key", "new-key"),
        (
            {"url": "https://eu-de.ml.cloud.ibm.com"},
            "credentials",
            "url",
            "https://eu-de.ml.cloud.ibm.com",
        ),
        ({"project_id": "new-project"}, "embeddings", "project_id", "new-project"),
        (
            {"project_id": None, "space_id": "new-space"},
            "embeddings",
            "space_id",
            "new-space",
        ),
        (
            {"params": {"truncate_input_tokens": 256}},
            "embeddings",
            "params",
            {"truncate_input_tokens": 256},
        ),
    ],
)
def test_watsonx_model_copy_refreshes_client_for_settings_changes(
    update, check_target, expected_key, expected_value
):
    ibm, foundation, _, fake_import = _mock_watsonx_sdk()
    provider = WatsonxEmbeddings(
        name="ibm/slate-30m-english-rtrvr-v2",
        api_key="old-key",
        url="https://us-south.ml.cloud.ibm.com",
        project_id="old-project",
        params={"truncate_input_tokens": 128},
    )
    with patch(
        "lancedb.embeddings.watsonx.attempt_import_or_raise", side_effect=fake_import
    ):
        original = provider._watsonx_client
        copied = provider.model_copy(update=update)
        _ = copied._watsonx_client
        assert provider._watsonx_client is original
        call_list = (
            ibm.Credentials.call_args_list
            if check_target == "credentials"
            else foundation.Embeddings.call_args_list
        )
        assert len(call_list) == 2
        assert call_list[-1].kwargs[expected_key] == expected_value


def test_watsonx_copy_preserves_model_id_in_metadata():
    original = WatsonxEmbeddings.create(name="ibm/slate-30m-english-rtrvr-v2")
    copied = original.model_copy(update={"name": "intfloat/multilingual-e5-large"})
    assert copied.safe_model_dump() == {"name": copied.name}
    assert original.safe_model_dump() == {"name": original.name}


@pytest.mark.parametrize("method", ["generate_embeddings", "compute_source_embeddings"])
def test_watsonx_ragged_batch(method):
    func, _, _, client = _make_embeddings(
        env={"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"}
    )
    client.embed_documents.return_value = [[1.0, 2.0], [3.0]]
    with pytest.raises(ValueError, match="watsonx.*index 1.*expected 2"):
        getattr(func, method)(["first", "second"])


@pytest.mark.parametrize("value", [1e100, -1e100, 10**400])
def test_watsonx_coordinate_bounds(value):
    func, _, _, client = _make_embeddings(
        env={"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"}
    )
    client.embed_documents.return_value = [[1.0, value]]
    with pytest.raises(ValueError, match="embedding index 0"):
        func.generate_embeddings(["text"])


def test_watsonx_model_copy_preserves_var_reference_and_execution_cache(monkeypatch):
    from lancedb.embeddings import get_registry

    registry = get_registry()
    monkeypatch.setattr(
        registry,
        "_variables",
        {**registry._variables, "wx_model": "intfloat/multilingual-e5-large"},
    )
    original = WatsonxEmbeddings.create(name="ibm/slate-30m-english-rtrvr-v2")
    copied = original.model_copy(update={"name": "$var:wx_model"})
    assert copied.name == "intfloat/multilingual-e5-large"
    assert copied.safe_model_dump() == {"name": "$var:wx_model"}
    assert original.safe_model_dump() == {"name": "ibm/slate-30m-english-rtrvr-v2"}

    _, _, _, fake_import = _mock_watsonx_sdk()
    provider = WatsonxEmbeddings(
        name="ibm/slate-30m-english-rtrvr-v2",
        api_key="old-key",
        project_id="old-project",
    )
    with patch(
        "lancedb.embeddings.watsonx.attempt_import_or_raise", side_effect=fake_import
    ):
        cached = provider._watsonx_client
        tuned = provider.model_copy(update={"batch_size": 16, "max_retries": 2})
        assert tuned._watsonx_client is cached


def test_watsonx_in_place_config_mutation_rebuilds_client():
    import copy
    import pickle
    import threading

    ibm, foundation, _, fake_import = _mock_watsonx_sdk()
    created_clients = []

    def make_client(**kwargs):
        client = MagicMock(name=f"client-{len(created_clients)}")
        client.init_kwargs = kwargs
        created_clients.append(client)
        return client

    foundation.Embeddings.side_effect = make_client

    provider = WatsonxEmbeddings(
        name="ibm/slate-30m-english-rtrvr-v2",
        api_key="old-key",
        url="https://us-south.ml.cloud.ibm.com",
        project_id="old-project",
        params={"truncate_input_tokens": 128},
    )
    with patch(
        "lancedb.embeddings.watsonx.attempt_import_or_raise", side_effect=fake_import
    ):
        c0 = provider._watsonx_client
        assert provider._watsonx_client is c0

        # Mutate model name (switches 384-dim -> 1024-dim).
        provider.name = "intfloat/multilingual-e5-large"
        c1 = provider._watsonx_client
        assert c1 is not c0
        assert c1.init_kwargs["model_id"] == "intfloat/multilingual-e5-large"

        # Mutate api_key and url.
        provider.api_key = "new-key"
        c2 = provider._watsonx_client
        assert c2 is not c1
        assert ibm.Credentials.call_args_list[-1].kwargs["api_key"] == "new-key"

        provider.url = "https://eu-de.ml.cloud.ibm.com"
        c3 = provider._watsonx_client
        assert c3 is not c2
        assert (
            ibm.Credentials.call_args_list[-1].kwargs["url"]
            == "https://eu-de.ml.cloud.ibm.com"
        )

        # Switch from project_id to space_id.
        provider.project_id = None
        provider.space_id = "new-space"
        c4 = provider._watsonx_client
        assert c4 is not c3
        assert c4.init_kwargs["space_id"] == "new-space"
        assert "project_id" not in c4.init_kwargs

        # Mutate params dict in place.
        provider.params["truncate_input_tokens"] = 512
        c5 = provider._watsonx_client
        assert c5 is not c4
        assert c5.init_kwargs["params"] == {"truncate_input_tokens": 512}
        assert c4.init_kwargs["params"] == {"truncate_input_tokens": 128}

        # Execution-only mutation keeps cached client.
        provider.batch_size = 32
        assert provider._watsonx_client is c5

        # deepcopy / pickle / deep model_copy skip the cached client (even with a lock).
        c5._lock = threading.Lock()
        deep_copied = copy.deepcopy(provider)
        assert "_watsonx_client" not in deep_copied.__dict__
        assert deep_copied._watsonx_client is not c5

        model_deep = provider.model_copy(deep=True)
        assert "_watsonx_client" not in model_deep.__dict__

        unpickled = pickle.loads(pickle.dumps(provider))
        assert "_watsonx_client" not in unpickled.__dict__
        assert unpickled._watsonx_client is not c5


def test_watsonx_mutation_roundtrips_metadata_and_in_place_params(monkeypatch):
    from lancedb.embeddings import EmbeddingFunctionConfig, get_registry

    registry = get_registry()
    monkeypatch.setattr(
        registry,
        "_variables",
        {
            **registry._variables,
            "wx_model": "intfloat/multilingual-e5-large",
            "wx_trunc": 256,
        },
    )

    provider = WatsonxEmbeddings.create(
        name="ibm/slate-125m-english-rtrvr-v2",
        params={"truncate_input_tokens": "$var:wx_trunc", "return_options": {"a": 1}},
    )
    with patch.object(
        WatsonxEmbeddings,
        "_build_watsonx_client",
        side_effect=lambda: {
            "model_id": provider.name,
            "params": provider.params,
        },
    ):
        _ = provider._watsonx_client
        provider.name = "ibm/granite-embedding-278m-multilingual"
        live_model = provider._watsonx_client["model_id"]

    metadata = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=provider
            )
        ]
    )
    restored = registry.parse_functions(metadata)["vector"].function
    assert restored.name == live_model == "ibm/granite-embedding-278m-multilingual"

    # In-place params edits sync to metadata while preserving untouched $var:
    # references and stripping hardcoded credentials.
    provider.params["return_options"] = {"a": 2}
    provider.params["api_key"] = "hardcoded-secret"
    dumped = provider.safe_model_dump()
    assert dumped["params"] == {
        "truncate_input_tokens": "$var:wx_trunc",
        "return_options": {"a": 2},
    }
    metadata_after_params = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=provider
            )
        ]
    )
    restored_params = registry.parse_functions(metadata_after_params)["vector"].function
    assert restored_params.params == {
        "truncate_input_tokens": 256,
        "return_options": {"a": 2},
    }

    # Variable reference assigned in place resolves at runtime while keeping
    # $var: in metadata.
    provider.name = "$var:wx_model"
    assert provider.name == "intfloat/multilingual-e5-large"
    assert provider.safe_model_dump()["name"] == "$var:wx_model"

    # Changing the registry variable later must not overwrite an untouched
    # $var: reference in params with the previously resolved literal.
    registry._variables["wx_trunc"] = 512
    assert provider.safe_model_dump()["params"] == {
        "truncate_input_tokens": "$var:wx_trunc",
        "return_options": {"a": 2},
    }
    # Even when a sibling key is mutated in place after the variable changed,
    # the untouched $var: reference stays intact and reopens with the new value.
    provider.params["return_options"] = {"a": 3}
    assert provider.safe_model_dump()["params"] == {
        "truncate_input_tokens": "$var:wx_trunc",
        "return_options": {"a": 3},
    }
    metadata_after_var_change = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=provider
            )
        ]
    )
    restored_after_var_change = registry.parse_functions(metadata_after_var_change)[
        "vector"
    ].function
    assert restored_after_var_change.params == {
        "truncate_input_tokens": 512,
        "return_options": {"a": 3},
    }


def test_watsonx_pending_params_survive_model_copy(monkeypatch):
    from lancedb.embeddings import EmbeddingFunctionConfig, get_registry

    registry = get_registry()
    monkeypatch.setattr(
        registry,
        "_variables",
        {**registry._variables, "wx_copy_trunc": 256},
    )

    for copy_kwargs in (
        {},
        {"update": {"batch_size": 2}},
        {"deep": True},
        {"update": {"name": "ibm/granite-embedding-278m-multilingual"}, "deep": True},
    ):
        provider = WatsonxEmbeddings.create(params={"truncate_input_tokens": 128})
        provider.params["truncate_input_tokens"] = 512
        copied = provider.model_copy(**copy_kwargs)
        metadata = registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text", vector_column="vector", function=copied
                )
            ]
        )
        restored = registry.parse_functions(metadata)["vector"].function
        assert restored.params == copied.params == {"truncate_input_tokens": 512}

    # Explicit params update via model_copy refreshes the snapshot so later
    # registry variable changes preserve the untouched $var: reference.
    base = WatsonxEmbeddings.create(params={"truncate_input_tokens": 128})
    updated = base.model_copy(
        update={"params": {"truncate_input_tokens": "$var:wx_copy_trunc"}}
    )
    assert updated.params == {"truncate_input_tokens": 256}
    registry._variables["wx_copy_trunc"] = 512
    assert updated.safe_model_dump()["params"] == {
        "truncate_input_tokens": "$var:wx_copy_trunc"
    }

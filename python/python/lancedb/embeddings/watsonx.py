# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import copy
import os
from numbers import Real
from typing import Any, Dict, List, Optional

from pydantic import Field

from ..util import attempt_import_or_raise
from .base import (
    _STRIPPED,
    TextEmbeddingFunction,
    UntrustedEmbeddingFunction,
    _strip_hardcoded_credentials,
)
from .registry import register
from .utils import TEXT, _FLOAT32_MAX, MissingApiKeyError, MissingEmbeddingConfigError

import numpy as np

DEFAULT_WATSONX_URL = "https://us-south.ml.cloud.ibm.com"

# Models currently available on the watsonx.ai SaaS platform.
# These are the IDs advertised to new users via model_names() and shown in
# validation error messages.  Regional availability and withdrawal dates are
# documented at:
# https://www.ibm.com/docs/en/watsonx/saas?topic=models-supported-encoder
CURRENT_MODELS: dict[str, int] = {
    "ibm/granite-embedding-278m-multilingual": 768,
    "intfloat/multilingual-e5-large": 1024,
}

# Full dimension map including legacy model IDs from earlier releases.
# Kept so that existing tables whose stored metadata uses these names can still
# resolve dimensions on load without raising an error.  These IDs are NOT
# advertised to new users.
MODELS_DIMS: dict[str, int] = {
    **CURRENT_MODELS,
    # Deprecated — withdrawal scheduled for 12 January 2027.
    "ibm/slate-125m-english-rtrvr-v2": 768,
    "ibm/slate-30m-english-rtrvr-v2": 384,
    "sentence-transformers/all-minilm-l6-v2": 384,
    # Pre-v2 legacy names retained for metadata compatibility only.
    "ibm/slate-125m-english-rtrvr": 768,
    "ibm/slate-30m-english-rtrvr": 384,
    "sentence-transformers/all-minilm-l12-v2": 384,
}


def _non_blank(val: Optional[str]) -> Optional[str]:
    return val if isinstance(val, str) and val.strip() else None


@register("watsonx", safe_to_restore=True)
class WatsonxEmbeddings(TextEmbeddingFunction):
    """
    An embedding function that uses the IBM watsonx.ai Embeddings API.

    API Docs:
        https://cloud.ibm.com/apidocs/watsonx-ai#text-embeddings

    Supported embedding models:
        https://dataplatform.cloud.ibm.com/docs/content/wsj/analyze-data/fm-models-embed.html?context=wx

    Legacy and deprecated model IDs retained for existing table metadata:
        ``ibm/slate-125m-english-rtrvr-v2``
        ``ibm/slate-30m-english-rtrvr-v2``
        ``ibm/slate-125m-english-rtrvr``
        ``ibm/slate-30m-english-rtrvr``
        ``sentence-transformers/all-minilm-l6-v2``
        ``sentence-transformers/all-minilm-l12-v2``

    IBM model lifecycle (deprecation and withdrawal dates):
        https://dataplatform.cloud.ibm.com/docs/content/wsj/analyze-data/fm-model-lifecycle.html?context=wx

    Parameters
    ----------
    name : str, default "ibm/slate-125m-english-rtrvr"
        The ID of the embedding model to use.  For new tables,
        ``"ibm/granite-embedding-278m-multilingual"`` is recommended.
    api_key : str, optional
        IBM Cloud API key.  Falls back to the ``WATSONX_API_KEY`` environment
        variable when not provided.
    project_id : str, optional
        watsonx.ai project ID.  Explicit value takes precedence over the
        ``WATSONX_PROJECT_ID`` environment variable.  Mutually exclusive with
        ``space_id`` — exactly one must be supplied.
    space_id : str, optional
        watsonx.ai deployment space ID.  Explicit value takes precedence over
        the ``WATSONX_SPACE_ID`` environment variable.  Mutually exclusive with
        ``project_id`` — exactly one must be supplied.
    url : str, optional
        watsonx.ai service URL.  Defaults to
        ``"https://us-south.ml.cloud.ibm.com"``.
    params : dict, optional
        Extra parameters forwarded verbatim to ``Embeddings`` (e.g.
        ``{"truncate_input_tokens": 512}``).
    """

    # Intentionally kept at the original pre-PR default so that existing tables
    # whose stored metadata contains model:{} reload with the same model they
    # were created with.  New users should pass name= explicitly, e.g.
    # name="ibm/granite-embedding-278m-multilingual".
    name: str = "ibm/slate-125m-english-rtrvr"
    api_key: Optional[str] = Field(default=None, repr=False)
    project_id: Optional[str] = None
    space_id: Optional[str] = None
    url: Optional[str] = None
    params: Optional[Dict] = None

    def model_post_init(self, __context: Any) -> None:
        super().model_post_init(__context)
        self.__dict__["_params_snapshot"] = copy.deepcopy(self.params)

    def __setattr__(self, name, value):
        trusted_update = (
            name in type(self).model_fields
            and hasattr(self, "_original_args")
            and not isinstance(self, UntrustedEmbeddingFunction)
        )
        runtime_value = value
        if trusted_update:
            sensitive = set(self.sensitive_keys())
            if not (
                name in sensitive
                and isinstance(value, str)
                and not value.startswith("$var:")
            ):
                runtime_value = (
                    type(self)._resolve_variables({name: value}).get(name, value)
                )
        if name in type(self).model_fields:
            type(self).__pydantic_validator__.validate_assignment(
                self, name, runtime_value
            )
        else:
            super().__setattr__(name, runtime_value)
        if name == "params":
            self.__dict__["_params_snapshot"] = copy.deepcopy(self.params)
        if trusted_update and name not in set(self.sensitive_keys()):
            sanitized = _strip_hardcoded_credentials(name, value)
            args = copy.deepcopy(self._original_args)
            if sanitized is _STRIPPED:
                args.pop(name, None)
            else:
                args[name] = copy.deepcopy(sanitized)
            super().__setattr__("_original_args", args)
            from .registry import EmbeddingFunctionRegistry

            EmbeddingFunctionRegistry.get_instance()._trust(self)

    def _sync_in_place_params(self) -> None:
        if (
            not hasattr(self, "_original_args")
            or isinstance(self, UntrustedEmbeddingFunction)
            or self.params is None
        ):
            return
        snapshot = self.__dict__.get("_params_snapshot")
        if self.params == snapshot:
            return
        orig_params = self._original_args.get("params")
        orig_map = orig_params if isinstance(orig_params, dict) else {}
        snapshot_map = snapshot if isinstance(snapshot, dict) else {}
        merged: dict[Any, Any] = {}
        for k, v in self.params.items():
            if k in orig_map and k in snapshot_map and v == snapshot_map[k]:
                merged[k] = copy.deepcopy(orig_map[k])
            else:
                merged[k] = copy.deepcopy(v)
        sanitized = _strip_hardcoded_credentials("params", merged)
        args = copy.deepcopy(self._original_args)
        if sanitized is _STRIPPED:
            args.pop("params", None)
        else:
            args["params"] = sanitized
        super().__setattr__("_original_args", args)
        self.__dict__["_params_snapshot"] = copy.deepcopy(self.params)
        from .registry import EmbeddingFunctionRegistry

        EmbeddingFunctionRegistry.get_instance()._trust(self)

    def safe_model_dump(self):
        self._sync_in_place_params()
        return super().safe_model_dump()

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        if update and "params" in update:
            copied.__dict__["_params_snapshot"] = copy.deepcopy(copied.params)
        else:
            copied.__dict__["_params_snapshot"] = copy.deepcopy(
                self.__dict__.get("_params_snapshot")
            )
        return copied

    def endpoints(self) -> List[str]:
        return [self.url] if self.url else []

    @staticmethod
    def sensitive_keys():
        return ["api_key"]

    @staticmethod
    def model_names():
        """Return the IDs of models currently available for new tables.

        Legacy / deprecated IDs are intentionally excluded.  They remain
        resolvable for dimension lookups on existing tables via ``MODELS_DIMS``,
        but should not be used when creating new tables.
        """
        return list(CURRENT_MODELS.keys())

    def ndims(self):
        if self.name not in MODELS_DIMS:
            raise ValueError(
                f"Unknown model '{self.name}'. "
                f"Available models: {list(CURRENT_MODELS.keys())}"
            )
        return MODELS_DIMS[self.name]

    def generate_embeddings(
        self,
        texts: TEXT,
        *args,
        **kwargs,
    ) -> List[List[float]]:
        text_list = list(self.sanitize_input(texts))
        if not text_list:
            return []
        if args:
            embeddings = self._watsonx_client.embed_documents(
                text_list,
                *args,
                **kwargs,
            )
        else:
            embeddings = self._watsonx_client.embed_documents(
                texts=text_list,
                **kwargs,
            )
        if not isinstance(embeddings, list):
            raise ValueError(
                f"Expected watsonx embed_documents to return a list, "
                f"got {type(embeddings).__name__}."
            )
        if len(embeddings) != len(text_list):
            raise ValueError(
                f"Expected {len(text_list)} embeddings from watsonx, "
                f"got {len(embeddings)}."
            )
        for i, embedding in enumerate(embeddings):
            if (
                not isinstance(embedding, list)
                or not embedding
                or not all(
                    isinstance(value, Real)
                    and not isinstance(value, (bool, np.timedelta64))
                    and -_FLOAT32_MAX <= value <= _FLOAT32_MAX
                    for value in embedding
                )
            ):
                raise ValueError(
                    f"Invalid watsonx response at embedding index {i}. "
                    "Expected a non-empty list of finite numbers."
                )
            if len(embedding) != len(embeddings[0]):
                raise ValueError(
                    f"Invalid watsonx embedding width at index {i}: "
                    f"expected {len(embeddings[0])}, got {len(embedding)}"
                )
        return embeddings

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), "_watsonx_client")

    def _client_config(self) -> tuple[Any, ...]:
        return (
            self.name,
            self.api_key,
            self.url,
            self.project_id,
            self.space_id,
            copy.deepcopy(self.params),
        )

    @property
    def _watsonx_client(self):
        config = self._client_config()
        cached = self.__dict__.get("_watsonx_client")
        if cached is not None and cached[0] == config:
            return cached[1]
        client = self._build_watsonx_client()
        self.__dict__["_watsonx_client"] = (config, client)
        return client

    def _build_watsonx_client(self):
        ibm_watsonx_ai = attempt_import_or_raise("ibm_watsonx_ai")
        ibm_watsonx_ai_foundation_models = attempt_import_or_raise(
            "ibm_watsonx_ai.foundation_models"
        )

        # --- credentials ---
        # Explicit field takes priority; env var is the fallback.
        api_key = (
            _non_blank(self.api_key)
            if self.api_key is not None
            else _non_blank(os.environ.get("WATSONX_API_KEY"))
        )
        if not api_key:
            raise MissingApiKeyError(
                "WATSONX_API_KEY not set. Either set it in your environment or "
                "pass it as `api_key` argument to WatsonxEmbeddings."
            )
        credentials = ibm_watsonx_ai.Credentials(
            api_key=api_key.strip(),
            url=self.url or DEFAULT_WATSONX_URL,
        )

        # --- project_id / space_id (exactly one required) ---
        # Explicit field always wins; env var is consulted only when the
        # corresponding field was not set, so passing project_id= never
        # conflicts with a stray WATSONX_SPACE_ID env var and vice-versa.
        if self.project_id is None and self.space_id is None:
            # Neither was passed explicitly — fall back to env vars.
            project_id = _non_blank(os.environ.get("WATSONX_PROJECT_ID"))
            space_id = _non_blank(os.environ.get("WATSONX_SPACE_ID"))
        else:
            project_id = _non_blank(self.project_id)
            space_id = _non_blank(self.space_id)

        if project_id and space_id:
            raise MissingEmbeddingConfigError(
                "Provide either `project_id` or `space_id`, not both."
            )
        if not project_id and not space_id:
            raise MissingEmbeddingConfigError(
                "Either WATSONX_PROJECT_ID or WATSONX_SPACE_ID must be set. "
                "Pass one as an argument to WatsonxEmbeddings or set the "
                "corresponding environment variable."
            )

        client_kwargs: Dict = dict(model_id=self.name, credentials=credentials)
        if self.params:
            client_kwargs["params"] = copy.deepcopy(self.params)
        if project_id:
            client_kwargs["project_id"] = project_id
        else:
            client_kwargs["space_id"] = space_id

        return ibm_watsonx_ai_foundation_models.Embeddings(**client_kwargs)

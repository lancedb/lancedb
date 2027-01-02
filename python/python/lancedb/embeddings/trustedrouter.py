# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
import threading
from functools import cached_property
from typing import Any, List, Optional

from pydantic import Field, field_validator, model_validator

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction, _slice_bounds
from .registry import register
from .utils import (
    TEXT,
    MissingApiKeyError,
    _is_float32_coordinate,
    _isolated_openai_client,
    retry_with_exponential_backoff,
)

TRUSTEDROUTER_BASE_URL = "https://api.trustedrouter.com/v1"
# Tells TrustedRouter which application the traffic comes from.
TRUSTEDROUTER_HEADERS = {"X-Title": "LanceDB"}
# Kept small because the per-request limit depends on the model: Cohere models
# accept at most 96 inputs.
DEFAULT_BATCH_SIZE = 96

# Output sizes of models that always return their native size, so `dimensions`
# is never sent for them.
FIXED_DIMENSIONS = {
    "baai/bge-m3": 1024,
    "baai/bge-en-icl": 4096,
    "intfloat/multilingual-e5-large-instruct": 1024,
}

# Full output sizes of models that can return shorter vectors.
FLEXIBLE_DIMENSIONS = {
    "google/gemini-embedding-001": 3072,
    "openai/text-embedding-3-large": 3072,
    "openai/text-embedding-3-small": 1536,
    "qwen/qwen3-embedding-8b": 4096,
}


@register("trustedrouter")
class TrustedRouterEmbeddings(TextEmbeddingFunction):
    """Text embeddings using the TrustedRouter embeddings API.

    Uses the optional ``openai`` package against TrustedRouter's OpenAI-compatible
    ``/v1/embeddings`` endpoint. Model IDs are pinned as ``maker/model``, as
    ``GET https://trustedrouter.com/v1/embeddings/models`` lists them. Null and
    empty strings get a null embedding without a request.

    Parameters
    ----------
    name : str
        Model ID. Defaults to ``baai/bge-m3`` (1024 dimensions).
    dim : int, optional
        Output dimensions. Known models default to their native size. For
        the OpenAI ``text-embedding-3``, Gemini and Qwen3 models a value you set
        is sent as ``dimensions``. For other model IDs, set it to the model's
        output size.
    api_key : str, optional
        Registry variable reference, such as ``$var:trustedrouter-key``. Otherwise
        the ``TRUSTEDROUTER_API_KEY`` environment variable is used.
    batch_size : int
        Maximum inputs per request (default 96).
    max_concurrency : int
        Maximum number of simultaneous requests per call (default 1).
    max_retries : int
        Inherited LanceDB retry limit, applied to each request. The OpenAI
        client's own retries are disabled.

    Examples
    --------
    Set ``TRUSTEDROUTER_API_KEY`` first:

    >>> from lancedb.embeddings import get_registry
    >>> from lancedb.pydantic import LanceModel, Vector
    >>> func = get_registry().get("trustedrouter").create()
    >>> class Document(LanceModel):
    ...     text: str = func.SourceField()
    ...     vector: Vector(func.ndims()) = func.VectorField()
    """

    name: str = "baai/bge-m3"
    dim: Optional[int] = Field(default=None, gt=0)
    api_key: Optional[str] = Field(default=None, repr=False)
    batch_size: int = Field(default=DEFAULT_BATCH_SIZE, gt=0)

    @field_validator("dim", mode="before")
    @classmethod
    def _reject_bool_dimension(cls, value):
        if isinstance(value, bool):
            raise ValueError("dim must be an integer, not bool")
        return value

    @model_validator(mode="after")
    def _validate_model(self):
        if "/" not in self.name.strip("/"):
            raise ValueError(
                "TrustedRouter model IDs are pinned as maker/model, "
                "for example baai/bge-m3"
            )
        native = FIXED_DIMENSIONS.get(self.name)
        if native is not None and self.dim not in (None, native):
            raise ValueError(f"{self.name} always returns {native} dimensions")
        full = FLEXIBLE_DIMENSIONS.get(self.name)
        if full is not None and self.dim is not None and self.dim > full:
            raise ValueError(f"{self.name} returns at most {full} dimensions")
        if native is None and full is None and self.dim is None:
            raise ValueError(f"Set dim to the output size of {self.name}")
        return self

    @staticmethod
    def sensitive_keys():
        return ["api_key"]

    def ndims(self) -> int:
        if self.dim is not None:
            return self.dim
        return {**FIXED_DIMENSIONS, **FLEXIBLE_DIMENSIONS}[self.name]

    # Queries reach `_embed` through the base `compute_query_embeddings`, which
    # calls `compute_source_embeddings` and `generate_embeddings`, so a subclass
    # override of either runs for rows and queries alike.
    def generate_embeddings(self, texts: TEXT) -> List[Optional[List[float]]]:
        return self._embed(texts)

    # Retry each request rather than the whole call, so a transient failure does
    # not resend batches that already succeeded.
    def compute_query_embeddings_with_retry(
        self, query: str, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        if self._overrides(
            TrustedRouterEmbeddings,
            "compute_query_embeddings",
            "compute_source_embeddings",
            "generate_embeddings",
        ):
            return super().compute_query_embeddings_with_retry(query, *args, **kwargs)
        return self._embed(query, max_retries=self.max_retries)

    def compute_source_embeddings_with_retry(
        self, texts: TEXT, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        if self._overrides(
            TrustedRouterEmbeddings, "compute_source_embeddings", "generate_embeddings"
        ):
            return super().compute_source_embeddings_with_retry(texts, *args, **kwargs)
        return self._embed(texts, max_retries=self.max_retries)

    def _embed(
        self,
        texts: TEXT,
        *,
        max_retries: int = 0,
    ) -> List[Optional[List[float]]]:
        texts = list(self.sanitize_input(texts))
        if any(text is not None and not isinstance(text, str) for text in texts):
            raise ValueError("TrustedRouter embeddings support text strings only")
        failed = threading.Event()
        request = self._request
        if max_retries > 0:
            request = retry_with_exponential_backoff(
                request, max_retries=max_retries, stop=failed
            )
        embeddings = [None] * len(texts)
        valid = [index for index, text in enumerate(texts) if text]
        if not valid:
            return embeddings

        def embed_slice(start: int, stop: int) -> list:
            rows = valid[start:stop]
            data = request([texts[row] for row in rows])
            if not isinstance(data, list) or len(data) != len(rows):
                raise ValueError(
                    "TrustedRouter returned an unexpected number of vectors"
                )
            indices = [getattr(item, "index", None) for item in data]
            if any(type(index) is not int for index in indices) or sorted(
                indices
            ) != list(range(len(rows))):
                raise ValueError("TrustedRouter returned invalid embedding indices")
            vectors = []
            for item in sorted(data, key=lambda item: item.index):
                vector = getattr(item, "embedding", None)
                if (
                    not isinstance(vector, list)
                    or len(vector) != self.ndims()
                    or not all(_is_float32_coordinate(value) for value in vector)
                ):
                    raise ValueError(
                        "TrustedRouter returned an invalid embedding: expected "
                        f"{self.ndims()} finite numeric values"
                    )
                vectors.append(vector)
            return vectors

        bounds = _slice_bounds(valid, self.batch_size) or [(0, len(valid))]
        if self.max_concurrency > 1 and len(bounds) > 1:
            # Initialize the cached client once before starting worker threads.
            _ = self._client
        for row, vector in zip(valid, self._run_slices(bounds, embed_slice, failed)):
            embeddings[row] = vector
        return embeddings

    def _request(self, batch: List[str]):
        extra_body = {}
        if self.dim is not None and self.name in FLEXIBLE_DIMENSIONS:
            extra_body["dimensions"] = self.dim
        response = self._client.embeddings.create(
            model=self.name,
            input=batch,
            encoding_format="float",
            extra_body=extra_body or None,
        )
        return getattr(response, "data", None)

    def model_copy(self, *, update=None, deep=False):
        source = self
        if deep or (update and not update.keys().isdisjoint({"api_key"})):
            # Remove the live client before Pydantic copies its locks or reuses
            # credentials from the original instance.
            source = self.__copy__()
            source.__dict__.pop("_client", None)
        return super(TrustedRouterEmbeddings, source).model_copy(
            update=update, deep=deep
        )

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name == "api_key":
            self.__dict__.pop("_client", None)

    def __deepcopy__(self, memo=None):
        # Deep-copy the configuration without copying the live HTTP pool.
        if memo is None:
            memo = {}
        source = self.__copy__()
        source.__dict__.pop("_client", None)
        copied = super(TrustedRouterEmbeddings, source).__deepcopy__(memo)
        memo.pop(id(source), None)
        memo[id(self)] = copied
        return copied

    def __getstate__(self) -> dict[str, Any]:
        # The SDK client owns an HTTP connection pool and thread locks.
        state = super().__getstate__()
        state["__dict__"] = {
            k: v for k, v in state["__dict__"].items() if k != "_client"
        }
        return state

    @cached_property
    def _client(self):
        openai = attempt_import_or_raise("openai")
        api_key = self.api_key or os.environ.get("TRUSTEDROUTER_API_KEY")
        if not api_key:
            raise MissingApiKeyError(
                "Set TRUSTEDROUTER_API_KEY or provide api_key via a registry variable"
            )
        return _isolated_openai_client(
            openai,
            base_url=TRUSTEDROUTER_BASE_URL,
            api_key=api_key,
            max_retries=0,
            default_headers=TRUSTEDROUTER_HEADERS,
        )

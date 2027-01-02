# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import os
import threading
from functools import cached_property
from typing import Any, List, Optional, Tuple

from pydantic import Field, field_validator, model_validator

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction
from .registry import register
from .utils import (
    TEXT,
    MissingApiKeyError,
    _is_float32_coordinate,
    retry_with_exponential_backoff,
)

DROPROUTER_BASE_URL = "https://droprouter.com/v1"
# DropRouter's embeddings route takes at most 32 inputs and 64 KiB of JSON per
# request. MAX_INPUT_BYTES leaves room for the other fields of the body.
MAX_BATCH_SIZE = 32
MAX_INPUT_BYTES = 64 * 1024 - 1024

# Native output sizes. `dimensions` is never sent, so models always return them.
FIXED_DIMENSIONS = {
    "bge-m3": 1024,
    "multilingual-e5-large": 1024,
    "qwen3-embedding-8b": 4096,
    "text-embedding-3-large": 3072,
    "text-embedding-3-small": 1536,
}


@register("droprouter")
class DropRouterEmbeddings(TextEmbeddingFunction):
    """Text embeddings using the DropRouter embeddings API.

    Uses the optional ``openai`` package against DropRouter's OpenAI-compatible
    ``/v1/embeddings`` endpoint. ``GET https://droprouter.com/v1/models`` lists the
    model IDs (``"kind": "embedding"``) and needs no key. DropRouter passes each
    request to a third-party supplier that runs the model. Null and blank strings
    get a null embedding without a request.

    Parameters
    ----------
    name : str
        Model ID. Defaults to ``text-embedding-3-small`` (1536 dimensions).
    dim : int, optional
        Output dimensions. Known models use their native size and reject any
        other value. For other model IDs, set it to the model's output size.
    api_key : str, optional
        Registry variable reference, such as ``$var:droprouter-key``. Otherwise
        the ``DROPROUTER_API_KEY`` environment variable is used.
    batch_size : int
        Maximum inputs per request (default and at most 32). Requests are also
        split to stay under DropRouter's 64 KiB limit.
    max_concurrency : int
        Maximum number of simultaneous requests per call (default 1).
    max_retries : int
        Inherited LanceDB retry limit, applied to each request. The OpenAI
        client's own retries are disabled.

    Examples
    --------
    Set ``DROPROUTER_API_KEY`` first:

    >>> from lancedb.embeddings import get_registry
    >>> from lancedb.pydantic import LanceModel, Vector
    >>> func = get_registry().get("droprouter").create()
    >>> class Document(LanceModel):
    ...     text: str = func.SourceField()
    ...     vector: Vector(func.ndims()) = func.VectorField()
    """

    name: str = "text-embedding-3-small"
    dim: Optional[int] = Field(default=None, gt=0)
    api_key: Optional[str] = Field(default=None, repr=False)
    batch_size: int = Field(default=MAX_BATCH_SIZE, gt=0, le=MAX_BATCH_SIZE)

    @field_validator("dim", mode="before")
    @classmethod
    def _reject_bool_dimension(cls, value):
        if isinstance(value, bool):
            raise ValueError("dim must be an integer, not bool")
        return value

    @model_validator(mode="after")
    def _validate_model(self):
        native = FIXED_DIMENSIONS.get(self.name)
        if native is not None and self.dim not in (None, native):
            raise ValueError(f"{self.name} always returns {native} dimensions")
        if native is None and self.dim is None:
            raise ValueError(f"Set dim to the output size of {self.name}")
        return self

    @staticmethod
    def sensitive_keys():
        return ["api_key"]

    def ndims(self) -> int:
        if self.dim is not None:
            return self.dim
        return FIXED_DIMENSIONS[self.name]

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
            DropRouterEmbeddings,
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
            DropRouterEmbeddings, "compute_source_embeddings", "generate_embeddings"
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
            raise ValueError("DropRouter embeddings support text strings only")
        failed = threading.Event()
        request = self._request
        if max_retries > 0:
            request = retry_with_exponential_backoff(
                request, max_retries=max_retries, stop=failed
            )
        embeddings = [None] * len(texts)
        valid = [index for index, text in enumerate(texts) if text and text.strip()]
        if not valid:
            return embeddings

        def embed_slice(start: int, stop: int) -> list:
            rows = valid[start:stop]
            data = request([texts[row] for row in rows])
            if not isinstance(data, list) or len(data) != len(rows):
                raise ValueError("DropRouter returned an unexpected number of vectors")
            indices = [getattr(item, "index", None) for item in data]
            if any(type(index) is not int for index in indices) or sorted(
                indices
            ) != list(range(len(rows))):
                raise ValueError("DropRouter returned invalid embedding indices")
            vectors = []
            for item in sorted(data, key=lambda item: item.index):
                vector = getattr(item, "embedding", None)
                if (
                    not isinstance(vector, list)
                    or len(vector) != self.ndims()
                    or not all(_is_float32_coordinate(value) for value in vector)
                ):
                    raise ValueError(
                        "DropRouter returned an invalid embedding: expected "
                        f"{self.ndims()} finite numeric values"
                    )
                vectors.append(vector)
            return vectors

        bounds = self._request_bounds([texts[index] for index in valid])
        if self.max_concurrency > 1 and len(bounds) > 1:
            # Initialize the cached client once before starting worker threads.
            _ = self._client
        for row, vector in zip(valid, self._run_slices(bounds, embed_slice, failed)):
            embeddings[row] = vector
        return embeddings

    def _request_bounds(self, texts: List[str]) -> List[Tuple[int, int]]:
        """Split `texts` by row count and by encoded size."""
        bounds, start, size = [], 0, 0
        for index, text in enumerate(texts):
            # Count escaped JSON and a ", " separator. Older HTTPX versions send
            # both, and newer ones send less.
            encoded = len(json.dumps(text)) + 2
            full = index - start == self.batch_size or size + encoded > MAX_INPUT_BYTES
            if full and index > start:
                bounds.append((start, index))
                start, size = index, 0
            size += encoded
        bounds.append((start, len(texts)))
        return bounds

    def _request(self, batch: List[str]):
        response = self._client.embeddings.create(
            model=self.name, input=batch, encoding_format="float"
        )
        return getattr(response, "data", None)

    def model_copy(self, *, update=None, deep=False):
        source = self
        if deep or (update and not update.keys().isdisjoint({"api_key"})):
            # Remove the live client before Pydantic copies its locks or reuses
            # credentials from the original instance.
            source = self.__copy__()
            source.__dict__.pop("_client", None)
        return super(DropRouterEmbeddings, source).model_copy(update=update, deep=deep)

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
        copied = super(DropRouterEmbeddings, source).__deepcopy__(memo)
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
        api_key = self.api_key or os.environ.get("DROPROUTER_API_KEY")
        if not api_key:
            raise MissingApiKeyError(
                "Set DROPROUTER_API_KEY or provide api_key via a registry variable"
            )
        return openai.OpenAI(
            base_url=DROPROUTER_BASE_URL, api_key=api_key, max_retries=0
        )

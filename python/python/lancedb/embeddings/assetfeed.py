# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
import threading
from functools import cached_property
from typing import Any, List, Literal, Optional

from pydantic import Field

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction, _embedding_query, _slice_bounds
from .registry import register
from .utils import (
    TEXT,
    MissingApiKeyError,
    _is_float32_coordinate,
    _isolated_openai_client,
    retry_with_exponential_backoff,
)

ASSETFEED_BASE_URL = "https://api.assetfeed.com/api/v1/models"
MAX_BATCH_SIZE = 64


@register("assetfeed")
class AssetFeedEmbeddings(TextEmbeddingFunction):
    """Text embeddings using the AssetFeed embeddings API.

    Uses the optional ``openai`` package against AssetFeed's OpenAI-compatible
    ``/embeddings`` endpoint. Documents use ``input_type="document"`` and
    queries use ``input_type="query"``. Null and empty strings get a null
    embedding.

    Parameters
    ----------
    name : str
        Model ID. Defaults to ``assetfeed/assetfeed-embed-v1``.
    dim : int
        Output dimensions: 1024 (default), 512 or 256.
    api_key : str, optional
        Registry variable reference, such as ``$var:assetfeed-key``. Otherwise
        the ``ASSETFEED_API_KEY`` environment variable is used.
    batch_size : int
        Maximum inputs per request (default 64, which is also the API limit).
    max_concurrency : int
        Maximum number of simultaneous requests per call (default 1).
    max_retries : int
        Inherited LanceDB retry limit, applied to each request. The OpenAI
        client's own retries are disabled.

    Examples
    --------
    Set ``ASSETFEED_API_KEY`` first:

    >>> from lancedb.embeddings import get_registry
    >>> from lancedb.pydantic import LanceModel, Vector
    >>> func = get_registry().get("assetfeed").create()
    >>> class Document(LanceModel):
    ...     text: str = func.SourceField()
    ...     vector: Vector(func.ndims()) = func.VectorField()
    """

    name: str = "assetfeed/assetfeed-embed-v1"
    dim: Literal[1024, 512, 256] = 1024
    api_key: Optional[str] = Field(default=None, repr=False)
    batch_size: int = Field(default=MAX_BATCH_SIZE, gt=0, le=MAX_BATCH_SIZE)

    @staticmethod
    def sensitive_keys():
        return ["api_key"]

    def ndims(self) -> int:
        return self.dim

    def generate_embeddings(self, texts: TEXT) -> List[Optional[List[float]]]:
        input_type = "query" if _embedding_query.get() else "document"
        return self._embed(texts, input_type=input_type)

    # Retry each request rather than the whole call, so a transient failure does
    # not resend batches that already succeeded.
    def compute_query_embeddings_with_retry(
        self, query: str, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        if self._overrides(
            AssetFeedEmbeddings,
            "compute_query_embeddings",
            "compute_source_embeddings",
            "generate_embeddings",
        ):
            return super().compute_query_embeddings_with_retry(query, *args, **kwargs)
        return self._embed(query, input_type="query", max_retries=self.max_retries)

    def compute_source_embeddings_with_retry(
        self, texts: TEXT, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        if self._overrides(
            AssetFeedEmbeddings, "compute_source_embeddings", "generate_embeddings"
        ):
            return super().compute_source_embeddings_with_retry(texts, *args, **kwargs)
        return self._embed(texts, input_type="document", max_retries=self.max_retries)

    def _embed(
        self,
        texts: TEXT,
        *,
        input_type: Literal["document", "query"],
        max_retries: int = 0,
    ) -> List[Optional[List[float]]]:
        texts = list(self.sanitize_input(texts))
        if any(text is not None and not isinstance(text, str) for text in texts):
            raise ValueError("AssetFeed embeddings support text strings only")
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
            data = request([texts[row] for row in rows], input_type)
            if not isinstance(data, list) or len(data) != len(rows):
                raise ValueError("AssetFeed returned an unexpected number of vectors")
            indices = [getattr(item, "index", None) for item in data]
            if any(type(index) is not int for index in indices) or sorted(
                indices
            ) != list(range(len(rows))):
                raise ValueError("AssetFeed returned invalid embedding indices")
            vectors = []
            for item in sorted(data, key=lambda item: item.index):
                vector = getattr(item, "embedding", None)
                if (
                    not isinstance(vector, list)
                    or len(vector) != self.dim
                    or not all(_is_float32_coordinate(value) for value in vector)
                ):
                    raise ValueError(
                        "AssetFeed returned an invalid embedding: expected "
                        f"{self.dim} finite numeric values"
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

    def _request(self, batch: List[str], input_type: str):
        response = self._client.embeddings.create(
            model=self.name,
            input=batch,
            encoding_format="float",
            extra_body={"dimensions": self.dim, "input_type": input_type},
        )
        return getattr(response, "data", None)

    def model_copy(self, *, update=None, deep=False):
        source = self
        if deep or (update and not update.keys().isdisjoint({"api_key"})):
            # Remove the live client before Pydantic copies its locks or reuses
            # credentials from the original instance.
            source = self.__copy__()
            source.__dict__.pop("_client", None)
        return super(AssetFeedEmbeddings, source).model_copy(update=update, deep=deep)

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
        copied = super(AssetFeedEmbeddings, source).__deepcopy__(memo)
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
        api_key = self.api_key or os.environ.get("ASSETFEED_API_KEY")
        if not api_key:
            raise MissingApiKeyError(
                "Set ASSETFEED_API_KEY or provide api_key via a registry variable"
            )
        return _isolated_openai_client(
            openai, base_url=ASSETFEED_BASE_URL, api_key=api_key, max_retries=0
        )

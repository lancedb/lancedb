# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
import threading
from functools import cached_property
from typing import List, Literal, Optional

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


NVIDIA_BASE_URL = "https://integrate.api.nvidia.com/v1"
# Hosted model ID -> (default dimensions, minimum dimensions)
MODEL_DIMENSIONS = {
    "nvidia/nemotron-3.5-embed-1b": (2048, 128),
    "nvidia/nemotron-3.5-embed-8b": (4096, 1),
}


@register("nvidia", safe_to_restore=True)
class NvidiaEmbeddings(TextEmbeddingFunction):
    """Text embeddings using NVIDIA Nemotron 3.5 Embed 1B or 8B.

    Uses the optional ``openai`` package for NVIDIA-hosted and self-hosted NIM
    ``/v1/embeddings`` endpoints. Documents use ``input_type="passage"`` and
    queries use ``input_type="query"``. Null and empty strings get a null
    embedding. Image inputs are not supported.

    Parameters
    ----------
    name : str
        Hosted model ID, or the served model ID from a NIM ``/v1/models`` response.
    dim : int, optional
        Requested output dimensions. Defaults to 2048 for the hosted 1B model
        and 4096 for the hosted 8B model. Required for other served model IDs;
        use a dimension supported by your deployment.
    base_url : str
        API base URL including ``/v1``. Defaults to NVIDIA's hosted API.
    api_key : str, optional
        Registry variable reference, such as ``$var:nvidia-key``. Otherwise the
        hosted API uses ``NVIDIA_API_KEY``. Custom endpoints only receive an
        explicit ``api_key`` and can run without authentication.
    batch_size : int
        Maximum inputs per request (default 32). Reduce for deployment limits.
    max_concurrency : int
        Maximum requests to run at once. The default is 1.
    truncate : str
        ``END`` (default) truncates overlong text; ``NONE`` rejects it.
    max_retries : int
        Inherited LanceDB retry limit, applied to each request. The OpenAI
        client's own retries are disabled.

    Examples
    --------
    Set ``NVIDIA_API_KEY`` before using the hosted API:

    >>> from lancedb.embeddings import get_registry
    >>> from lancedb.pydantic import LanceModel, Vector
    >>> func = get_registry().get("nvidia").create()
    >>> class Document(LanceModel):
    ...     text: str = func.SourceField()
    ...     vector: Vector(func.ndims()) = func.VectorField()

    Embedding runs client-side for both local and remote tables. For a custom
    endpoint restored from table metadata in a new process, first call
    [allow_endpoint][lancedb.embeddings.EmbeddingFunctionRegistry.allow_endpoint].
    """

    name: str = "nvidia/nemotron-3.5-embed-1b"
    dim: Optional[int] = Field(default=None, gt=0)
    base_url: str = NVIDIA_BASE_URL
    api_key: Optional[str] = Field(default=None, repr=False)
    batch_size: int = Field(default=32, gt=0)
    truncate: Literal["END", "NONE"] = "END"

    @field_validator("dim", mode="before")
    @classmethod
    def _reject_bool_dimension(cls, value):
        if isinstance(value, bool):
            raise ValueError("dim must be an integer, not bool")
        return value

    @model_validator(mode="after")
    def _validate_dimensions(self):
        dimensions = MODEL_DIMENSIONS.get(self.name)
        if dimensions is None and self.dim is None:
            raise ValueError("Set dim explicitly for self-hosted NIM model IDs")
        if dimensions is not None and self.dim is not None:
            native_dim, minimum = dimensions
            if not minimum <= self.dim <= native_dim:
                raise ValueError(
                    f"{self.name} supports dimensions from {minimum} to {native_dim}"
                )
        return self

    @staticmethod
    def sensitive_keys():
        return ["api_key"]

    def endpoints(self) -> List[str]:
        return [] if self.base_url.rstrip("/") == NVIDIA_BASE_URL else [self.base_url]

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name in {"base_url", "api_key"}:
            self.__dict__.pop("_client", None)

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        if update:
            # The cached client was built with the original connection settings.
            copied.__dict__.pop("_client", None)
        return copied

    def ndims(self) -> int:
        return self.dim if self.dim is not None else MODEL_DIMENSIONS[self.name][0]

    def compute_query_embeddings(
        self, query: str, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        return self._embed(query, input_type="query")

    def generate_embeddings(self, texts: TEXT) -> List[Optional[List[float]]]:
        return self._embed(texts, input_type="passage")

    # Retry each request rather than the whole call, so a transient failure does
    # not resend batches that already succeeded, and invalid inputs or responses
    # fail at once instead of being retried.
    def compute_query_embeddings_with_retry(
        self, query: str, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        if self._overrides(NvidiaEmbeddings, "compute_query_embeddings"):
            return super().compute_query_embeddings_with_retry(query, *args, **kwargs)
        return self._embed(query, input_type="query", max_retries=self.max_retries)

    def compute_source_embeddings_with_retry(
        self, texts: TEXT, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        if self._overrides(
            NvidiaEmbeddings, "compute_source_embeddings", "generate_embeddings"
        ):
            return super().compute_source_embeddings_with_retry(texts, *args, **kwargs)
        return self._embed(texts, input_type="passage", max_retries=self.max_retries)

    def _embed(
        self,
        texts: TEXT,
        *,
        input_type: Literal["passage", "query"],
        max_retries: int = 0,
    ) -> List[Optional[List[float]]]:
        texts = list(self.sanitize_input(texts))
        if any(text is not None and not isinstance(text, str) for text in texts):
            raise ValueError("NVIDIA embeddings support text strings only")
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
                raise ValueError("NVIDIA returned an unexpected number of embeddings")
            indices = [getattr(item, "index", None) for item in data]
            if any(type(index) is not int for index in indices) or sorted(
                indices
            ) != list(range(len(rows))):
                raise ValueError("NVIDIA returned invalid embedding indices")
            vectors = []
            for item in sorted(data, key=lambda item: item.index):
                vector = getattr(item, "embedding", None)
                if (
                    not isinstance(vector, list)
                    or len(vector) != self.ndims()
                    or not all(_is_float32_coordinate(value) for value in vector)
                ):
                    raise ValueError(
                        "NVIDIA returned an invalid embedding: expected "
                        f"{self.ndims()} finite numeric values"
                    )
                vectors.append(vector)
            return vectors

        bounds = _slice_bounds(valid, self.batch_size) or [(0, len(valid))]
        if self.max_concurrency > 1 and len(bounds) > 1:
            # Initialize the cached client before starting worker threads.
            _ = self._client
        for row, vector in zip(valid, self._run_slices(bounds, embed_slice, failed)):
            embeddings[row] = vector
        return embeddings

    def _request(self, batch: List[str], input_type: str):
        response = self._client.embeddings.create(
            model=self.name,
            input=batch,
            encoding_format="float",
            # The typed dimensions parameter is unavailable in openai 1.6.1.
            extra_body={
                "dimensions": self.ndims(),
                "input_type": input_type,
                "modality": "text",
                "truncate": self.truncate,
            },
        )
        return getattr(response, "data", None)

    @cached_property
    def _client(self):
        openai = attempt_import_or_raise("openai")
        hosted = not self.endpoints()
        # Never send the hosted API key from the environment to a custom endpoint
        api_key = self.api_key or (os.environ.get("NVIDIA_API_KEY") if hosted else None)
        if not api_key and hosted:
            raise MissingApiKeyError(
                "Set NVIDIA_API_KEY or provide api_key via a registry variable"
            )
        return _isolated_openai_client(
            openai,
            base_url=self.base_url,
            api_key=api_key or "not-required",
            max_retries=0,
        )

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import math
import os
import threading
from functools import cached_property
from typing import List, Literal, Optional
from urllib.parse import urlparse

from pydantic import Field, field_validator

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction, _slice_bounds
from .registry import register
from .utils import TEXT, MissingApiKeyError, retry_with_exponential_backoff

DEFAULT_BATCH_SIZE = 96


def _validate_endpoint_url(endpoint: str) -> str:
    parsed = urlparse(endpoint)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            "Azure AI Foundry endpoint must be an http(s) URL with a host, "
            f"got: {endpoint!r}"
        )
    return endpoint


@register("azure-ai-foundry", safe_to_restore=True)
class AzureAIFoundryEmbeddings(TextEmbeddingFunction):
    """Text embeddings using Azure AI Foundry serverless model endpoints.

    Uses the optional ``azure-ai-inference`` package
    (``azure.ai.inference.EmbeddingsClient``). Documents default to
    ``source_input_type="document"`` and queries default to
    ``query_input_type="query"``. Null and empty strings get a null embedding
    without calling the API.

    Parameters
    ----------
    name : str, optional
        Model name deployed on a multi-model Azure AI Foundry endpoint (for
        example ``"text-embedding-3-small"`` or ``"embed-v-4-0"``).
        Omit for single-model serverless endpoints that bind one model per URL.
    endpoint : str, optional
        Azure AI Foundry inference endpoint URL, such as
        ``https://<resource>.services.ai.azure.com/models`` or
        ``https://<deployment>.<region>.models.ai.azure.com``. Defaults to the
        ``AZURE_AI_INFERENCE_ENDPOINT`` environment variable when omitted.
    api_key : str, optional
        Registry variable reference such as ``$var:azure-foundry-key``. When
        omitted, ``AZURE_AI_INFERENCE_CREDENTIAL`` is used only when
        ``endpoint`` is omitted or matches ``AZURE_AI_INFERENCE_ENDPOINT``.
        Custom endpoints must provide an explicit ``api_key``.
    dim : int, optional
        Requested output dimensions. When set, ``ndims()`` returns this value
        without probing the endpoint; otherwise ``ndims()`` probes once and
        caches the dimension.
    source_input_type : str, optional
        ``input_type`` passed when embedding source documents (default
        ``"document"``). Set to ``None`` to omit ``input_type``.
    query_input_type : str, optional
        ``input_type`` passed when embedding search queries (default
        ``"query"``). Set to ``None`` to omit ``input_type``.
    encoding_format : str
        Encoding format passed to the API. Only ``"float"`` is supported.
    batch_size : int
        Maximum inputs per request (default 96).
    max_concurrency : int
        Maximum number of simultaneous requests per call (default 1).
    max_retries : int
        Inherited LanceDB retry limit, applied to each request. The Azure SDK's
        own retries are disabled.
    api_version : str, optional
        Optional Azure AI Inference API version override.

    Examples
    --------
    Set ``AZURE_AI_INFERENCE_ENDPOINT`` and ``AZURE_AI_INFERENCE_CREDENTIAL``:

    >>> from lancedb.embeddings import get_registry
    >>> from lancedb.pydantic import LanceModel, Vector
    >>> func = get_registry().get("azure-ai-foundry").create(
    ...     name="text-embedding-3-small",
    ...     dim=1536,
    ... )
    >>> class Document(LanceModel):
    ...     text: str = func.SourceField()
    ...     vector: Vector(func.ndims()) = func.VectorField()

    When an explicit ``endpoint`` is restored from table metadata in a new
    process, first approve it with
    [allow_endpoint][lancedb.embeddings.EmbeddingFunctionRegistry.allow_endpoint].
    """

    name: Optional[str] = None
    endpoint: Optional[str] = None
    api_key: Optional[str] = Field(default=None, repr=False)
    dim: Optional[int] = Field(default=None, gt=0)
    source_input_type: Optional[str] = "document"
    query_input_type: Optional[str] = "query"
    encoding_format: Literal["float"] = "float"
    batch_size: int = Field(default=DEFAULT_BATCH_SIZE, gt=0)
    api_version: Optional[str] = None

    @field_validator("endpoint")
    @classmethod
    def _check_endpoint(cls, value: Optional[str]) -> Optional[str]:
        if value is not None:
            return _validate_endpoint_url(value)
        return value

    @staticmethod
    def sensitive_keys():
        return ["api_key"]

    def endpoints(self) -> List[str]:
        return [self.endpoint] if self.endpoint else []

    def ndims(self) -> int:
        if self.dim is not None:
            return self.dim
        if not hasattr(self, "_ndims"):
            probe = self._embed(["foo"], input_type=self.source_input_type)
            if not probe or probe[0] is None:
                raise ValueError(
                    "Azure AI Foundry returned an empty probe embedding for ndims()"
                )
            self._ndims = len(probe[0])
        return self._ndims

    def compute_query_embeddings(
        self, query: str, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        return self._embed(query, input_type=self.query_input_type)

    def generate_embeddings(self, texts: TEXT) -> List[Optional[List[float]]]:
        return self._embed(texts, input_type=self.source_input_type)

    # Retry each request slice rather than the whole call so a transient failure
    # never replays completed batches, while invalid inputs/responses fail fast.
    def compute_query_embeddings_with_retry(
        self, query: str, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        return self._embed(
            query, input_type=self.query_input_type, max_retries=self.max_retries
        )

    def compute_source_embeddings_with_retry(
        self, texts: TEXT, *args, **kwargs
    ) -> List[Optional[List[float]]]:
        return self._embed(
            texts, input_type=self.source_input_type, max_retries=self.max_retries
        )

    def _embed(
        self,
        texts: TEXT,
        *,
        input_type: Optional[str],
        max_retries: int = 0,
    ) -> List[Optional[List[float]]]:
        texts = list(self.sanitize_input(texts))
        if any(text is not None and not isinstance(text, str) for text in texts):
            raise ValueError("Azure AI Foundry embeddings support text strings only")
        failed = threading.Event()
        request = self._request
        if max_retries > 0:
            request = retry_with_exponential_backoff(
                request, max_retries=max_retries, stop=failed
            )
        embeddings: List[Optional[List[float]]] = [None] * len(texts)
        valid = [index for index, text in enumerate(texts) if text]
        if not valid:
            return embeddings

        expected_dim = (
            self.dim if self.dim is not None else getattr(self, "_ndims", None)
        )

        def embed_slice(start: int, stop: int) -> list:
            rows = valid[start:stop]
            data = request([texts[row] for row in rows], input_type)
            if not isinstance(data, list) or len(data) != len(rows):
                raise ValueError(
                    "Azure AI Foundry returned an unexpected number of embeddings"
                )
            indices = [getattr(item, "index", None) for item in data]
            if any(type(index) is not int for index in indices) or sorted(
                indices
            ) != list(range(len(rows))):
                raise ValueError("Azure AI Foundry returned invalid embedding indices")
            vectors: List[List[float]] = []
            slice_dim = expected_dim
            for item in sorted(data, key=lambda item: item.index):
                vector = getattr(item, "embedding", None)
                if (
                    not isinstance(vector, list)
                    or not vector
                    or (slice_dim is not None and len(vector) != slice_dim)
                    or any(
                        type(value) not in (int, float) or not math.isfinite(value)
                        for value in vector
                    )
                ):
                    expected_msg = (
                        f"{slice_dim} finite numeric values"
                        if slice_dim is not None
                        else "a non-empty list of finite numeric values"
                    )
                    raise ValueError(
                        "Azure AI Foundry returned an invalid embedding: "
                        f"expected {expected_msg}"
                    )
                if slice_dim is None:
                    slice_dim = len(vector)
                vectors.append(vector)
            return vectors

        bounds = _slice_bounds(valid, self.batch_size) or [(0, len(valid))]
        if self.max_concurrency > 1 and len(bounds) > 1:
            # Initialize the cached client before starting worker threads.
            _ = self._client
        resolved_vectors = self._run_slices(bounds, embed_slice, failed)
        if expected_dim is None and resolved_vectors:
            width = len(resolved_vectors[0])
            if any(len(vector) != width for vector in resolved_vectors):
                raise ValueError(
                    "Azure AI Foundry returned embeddings with inconsistent dimensions"
                )
        for row, vector in zip(valid, resolved_vectors):
            embeddings[row] = vector
        return embeddings

    def _request(self, batch: List[str], input_type: Optional[str]):
        kwargs = {
            "input": batch,
            "encoding_format": self.encoding_format,
        }
        if self.name is not None:
            kwargs["model"] = self.name
        if self.dim is not None:
            kwargs["dimensions"] = self.dim
        if input_type is not None:
            kwargs["input_type"] = input_type
        response = self._client.embed(**kwargs)
        return getattr(response, "data", None)

    @cached_property
    def _client(self):
        inference = attempt_import_or_raise("azure.ai.inference", "azure-ai-inference")
        credentials = attempt_import_or_raise("azure.core.credentials", "azure-core")

        env_endpoint = os.environ.get("AZURE_AI_INFERENCE_ENDPOINT")
        endpoint = self.endpoint or env_endpoint
        if not endpoint:
            raise ValueError(
                "Set AZURE_AI_INFERENCE_ENDPOINT or pass endpoint explicitly"
            )
        _validate_endpoint_url(endpoint)

        # Never send the environment credential to an arbitrary endpoint that
        # does not match AZURE_AI_INFERENCE_ENDPOINT.
        uses_env_endpoint = self.endpoint is None or (
            env_endpoint is not None
            and self.endpoint.rstrip("/") == env_endpoint.rstrip("/")
        )
        api_key = self.api_key or (
            os.environ.get("AZURE_AI_INFERENCE_CREDENTIAL")
            if uses_env_endpoint
            else None
        )
        if not api_key:
            raise MissingApiKeyError(
                "Set AZURE_AI_INFERENCE_CREDENTIAL (for AZURE_AI_INFERENCE_ENDPOINT) "
                "or provide api_key via a registry variable"
            )

        client_kwargs = {
            "endpoint": endpoint,
            "credential": credentials.AzureKeyCredential(api_key),
            "retry_total": 0,
            # Disable HTTP redirects so an approved endpoint cannot forward
            # embedding inputs and the api-key header to an unapproved host.
            "permit_redirects": False,
        }
        if self.api_version is not None:
            client_kwargs["api_version"] = self.api_version
        return inference.EmbeddingsClient(**client_kwargs)

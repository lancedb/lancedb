# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import copy
import logging
import os
from typing import TYPE_CHECKING, Any, List, Optional, Union

import pyarrow as pa

from pydantic import Field, field_validator

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction
from .registry import register
from .utils import (
    MissingApiKeyError,
    MissingEmbeddingConfigError,
    _is_float32_coordinate,
    _strip_api_key,
)

if TYPE_CHECKING:
    import numpy as np


def _strip_client_key(client):
    """Strip the key the SDK chose, so a newline after it can't break the header."""
    api_key = getattr(client, "api_key", None)
    if api_key != _strip_api_key(api_key):
        client.api_key = _strip_api_key(api_key)
    return client


@register("openai", safe_to_restore=True)
class OpenAIEmbeddings(TextEmbeddingFunction):
    """
    An embedding function that uses the OpenAI API

    https://platform.openai.com/docs/guides/embeddings

    This can also be used for open source models that
    are compatible with the OpenAI API.

    Notes
    -----
    To use a local Ollama embedding model through the OpenAI adapter, point
    `base_url` to Ollama's OpenAI-compatible API. The OpenAI SDK needs an
    API key value, and a local Ollama server ignores that value.
    See https://docs.ollama.com/api/openai-compatibility.

    ```python
    from lancedb.embeddings import get_registry
    registry = get_registry()
    registry.set_var("ollama_api_key", "ollama")
    embedding_function = registry.get("openai").create(
        name="<ollama-embedding-model-name>",
        base_url="http://localhost:11434/v1",
        api_key="$var:ollama_api_key",
        dim=768,  # the model's embedding dimension; required for unlisted names
    )
    ```

    For Azure OpenAI, set `use_azure=True` and use the deployment name as
    `name`. Supply either `azure_endpoint` for a resource URL (with or without a
    trailing slash) or `base_url` for a gateway or deployment API base. The
    SDK reads `AZURE_OPENAI_ENDPOINT` when neither URL is set and
    `OPENAI_API_VERSION` when `api_version` is unset.

    Set `deduplicate_source_texts=True` if your endpoint embeds each text
    independently. During Python table creation and addition only, equal
    strings in one Arrow string or large-string batch share a generated
    embedding. It does not cache across batches, writes or queries.
    """

    name: str = "text-embedding-ada-002"
    dim: Optional[int] = Field(default=None, gt=0)
    # The API takes at most 2048 inputs per request. Data is sent in requests of
    # this many texts, and `max_concurrency` of them can be in flight at once.
    # Lower it for deployments with a smaller limit.
    batch_size: Optional[int] = Field(default=256, gt=0, le=2048)
    deduplicate_source_texts: bool = False
    base_url: Optional[str] = None
    default_headers: Optional[dict] = Field(default=None, repr=False)
    organization: Optional[str] = None
    api_key: Optional[str] = Field(default=None, repr=False)

    # Azure OpenAI client options
    use_azure: bool = False
    azure_endpoint: Optional[str] = None
    api_version: Optional[str] = None

    @field_validator("dim", mode="before")
    @classmethod
    def _reject_bool_dim(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("dim must be an integer, not bool")
        return value

    def model_copy(self, *, update=None, deep=False):
        source = self
        if deep or update:
            # Remove the cached client before copying its locks or reusing
            # previous connection settings.
            source = self.__copy__()
            source.__dict__.pop("_openai_client", None)
        copied = super(OpenAIEmbeddings, source).model_copy(update=update, deep=deep)
        if update and hasattr(self, "_original_args"):
            # Keep variable references intact and never serialize client credentials.
            shape = {
                k: update[k]
                for k in ("name", "dim", "deduplicate_source_texts")
                if k in update
            }
            copied._original_args = {**copied._original_args, **shape}
        return copied

    def ndims(self):
        return self._ndims

    @staticmethod
    def sensitive_keys():
        return ["api_key"]

    def endpoints(self) -> List[str]:
        urls = [self.base_url] if self.base_url else []
        if self.use_azure and self.azure_endpoint:
            urls.append(self.azure_endpoint)
        return urls

    @staticmethod
    def model_names():
        return [
            "text-embedding-ada-002",
            "text-embedding-3-large",
            "text-embedding-3-small",
        ]

    @property
    def _ndims(self):
        if self.name == "text-embedding-ada-002":
            return 1536
        elif self.name == "text-embedding-3-large":
            return self.dim or 3072
        elif self.name == "text-embedding-3-small":
            return self.dim or 1536
        elif self.dim:
            # A name not listed above, e.g. a model served behind an
            # OpenAI-compatible `base_url`: `dim` is its embedding size
            return self.dim
        else:
            raise ValueError(
                f"Unknown model name {self.name}: set `dim` to the model's "
                "embedding dimension"
            )

    def _embed_write_batch(self, source: pa.Array) -> list:
        if not self.deduplicate_source_texts or not (
            pa.types.is_string(source.type) or pa.types.is_large_string(source.type)
        ):
            return super()._embed_write_batch(source)
        # Dictionary order is first occurrence. Its null indices map back to null
        # embeddings without ever sending a null input to the provider.
        encoded = source.dictionary_encode()
        distinct = encoded.dictionary
        if len(distinct) == len(source) - source.null_count:
            return super()._embed_write_batch(source)
        values = self.compute_source_embeddings_with_retry(distinct)
        return [None if i is None else values[i] for i in encoded.indices.to_pylist()]

    def generate_embeddings(
        self, texts: Union[List[str], "np.ndarray"]
    ) -> List["np.array"]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: list[str] or np.ndarray (of str)
            The texts to embed
        """
        texts = self.sanitize_input(texts)
        valid_texts = []
        valid_indices = []
        for idx, text in enumerate(texts):
            if text:
                valid_texts.append(text)
                valid_indices.append(idx)

        if not valid_texts:
            return [None] * len(texts)

        openai = attempt_import_or_raise("openai")

        # TODO rate limit, token limit
        def embed_batch(texts_batch, indices_batch):
            kwargs = {
                "input": texts_batch,
                "model": self.name,
            }
            if self.name != "text-embedding-ada-002" and self.dim is not None:
                # Older OpenAI SDKs only accept dimensions through extra_body.
                kwargs["extra_body"] = {"dimensions": self.dim}

            rs = self._openai_client.embeddings.create(**kwargs)
            if rs.data is None:
                raise ValueError("OpenAI response is missing data")
            embeddings = {}
            for item in rs.data:
                index = item.index
                if type(index) is not int or not 0 <= index < len(indices_batch):
                    raise ValueError(
                        f"OpenAI returned an invalid embedding index: {index!r}"
                    )
                row_index = indices_batch[index]
                if row_index in embeddings:
                    raise ValueError(
                        f"OpenAI returned a duplicate embedding index: {index}"
                    )
                if item.embedding is None:
                    raise ValueError(
                        f"OpenAI returned a missing embedding at index {index}"
                    )
                vector = item.embedding
                if (
                    not isinstance(vector, list)
                    or not vector
                    or not all(_is_float32_coordinate(value) for value in vector)
                ):
                    raise ValueError(
                        f"OpenAI returned an invalid embedding at index {index}"
                    )
                embeddings[row_index] = vector
            return embeddings

        def embed_or_split(texts_batch, indices_batch):
            # A 400 means the API rejected something in the request: too many
            # inputs, too many tokens, or one bad input. Split the request in half
            # until the rejected input is alone, so a single bad input costs a few
            # requests instead of one request per input.
            try:
                return embed_batch(texts_batch, indices_batch)
            except openai.BadRequestError:
                if len(texts_batch) == 1:
                    logging.exception(
                        "Bad request for input at index %d: %r",
                        indices_batch[0],
                        texts_batch[0],
                    )
                    return {}
                middle = len(texts_batch) // 2
                embeddings = embed_or_split(
                    texts_batch[:middle], indices_batch[:middle]
                )
                embeddings.update(
                    embed_or_split(texts_batch[middle:], indices_batch[middle:])
                )
                return embeddings

        try:
            valid_embeddings = embed_or_split(valid_texts, valid_indices)
        except openai.AuthenticationError:
            logging.error("Authentication failed: Invalid API key provided")
            raise
        except Exception:
            logging.exception("OpenAI embeddings error")
            raise
        return [valid_embeddings.get(idx, None) for idx in range(len(texts))]

    def __deepcopy__(self, memo=None):
        # Deep-copy the configuration without copying the live HTTP pool.
        if memo is None:
            memo = {}
        source = self.__copy__()
        source.__dict__.pop("_openai_client", None)
        copied = super(OpenAIEmbeddings, source).__deepcopy__(memo)
        memo.pop(id(source), None)
        memo[id(self)] = copied
        return copied

    def __getstate__(self) -> dict[str, Any]:
        # The SDK client owns an HTTP connection pool and thread locks.
        state = super().__getstate__()
        state["__dict__"] = {
            k: v for k, v in state["__dict__"].items() if k != "_openai_client"
        }
        return state

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), "_openai_client")

    def _client_config(self) -> tuple[Any, ...]:
        return (
            self.base_url,
            copy.deepcopy(self.default_headers),
            self.organization,
            self.api_key,
            self.use_azure,
            self.azure_endpoint,
            self.api_version,
        )

    @property
    def _openai_client(self):
        config = self._client_config()
        cached = self.__dict__.get("_openai_client")
        if cached is not None and cached[0] == config:
            return cached[1]
        client = self._build_openai_client()
        self.__dict__["_openai_client"] = (config, client)
        return client

    def _build_openai_client(self):
        openai = attempt_import_or_raise("openai")
        kwargs = {}
        if self.base_url:
            kwargs["base_url"] = self.base_url
        if self.default_headers:
            kwargs["default_headers"] = self.default_headers
        if self.organization:
            kwargs["organization"] = self.organization
        if self.api_key:
            kwargs["api_key"] = self.api_key
        elif self.use_azure:
            # The SDK reads this token before the key, and would keep a newline.
            ad_token = os.environ.get("AZURE_OPENAI_AD_TOKEN")
            if ad_token is not None:
                kwargs["azure_ad_token"] = _strip_api_key(ad_token)

        if self.use_azure:
            if self.azure_endpoint:
                # Older OpenAI SDKs append /openai directly to this URL.
                kwargs["azure_endpoint"] = self.azure_endpoint.rstrip("/")
            if self.api_version is not None:
                kwargs["api_version"] = self.api_version
            try:
                return _strip_client_key(openai.AzureOpenAI(**kwargs))
            except (openai.OpenAIError, ValueError) as exc:
                raise MissingEmbeddingConfigError(str(exc)) from exc

        try:
            return _strip_client_key(openai.OpenAI(**kwargs))
        except openai.OpenAIError as e:
            # The client only fails here when credentials are missing, which
            # retrying cannot fix.
            raise MissingApiKeyError(str(e)) from e

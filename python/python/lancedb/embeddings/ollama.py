# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import copy
from typing import TYPE_CHECKING, Any, List, Optional, Sequence, Union

import numpy as np
from pydantic import Field

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction
from .registry import register
from .utils import _is_float32_coordinate

if TYPE_CHECKING:
    import ollama


DEFAULT_OLLAMA_HOST = "http://localhost:11434"


def _snapshot_client_options(value: Any) -> Any:
    """Copy option containers while retaining transports and other SDK objects."""
    if isinstance(value, dict):
        return {key: _snapshot_client_options(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_snapshot_client_options(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_snapshot_client_options(item) for item in value)
    return value


@register("ollama", safe_to_restore=True)
class OllamaEmbeddings(TextEmbeddingFunction):
    """
    An embedding function that uses Ollama

    https://github.com/ollama/ollama/blob/main/docs/api.md#generate-embeddings
    https://ollama.com/blog/embedding-models

    When `host` is not set, the Ollama client uses the `OLLAMA_HOST`
    environment variable, or `http://localhost:11434` if it is unset.
    """

    name: str = "nomic-embed-text"
    host: Optional[str] = None
    options: Optional[dict] = None  # type = ollama.Options
    keep_alive: Optional[Union[float, str]] = None
    ollama_client_kwargs: Optional[dict] = Field(default={}, repr=False)

    def endpoints(self) -> List[str]:
        urls = []
        if self.host is not None and self.host.rstrip("/") != DEFAULT_OLLAMA_HOST:
            urls.append(self.host)
        # These kwargs go to the underlying httpx client, where a proxy would
        # see every request.
        for key in ("proxy", "proxies"):
            proxy = (self.ollama_client_kwargs or {}).get(key)
            if isinstance(proxy, str):
                urls.append(proxy)
            elif isinstance(proxy, dict):
                urls.extend(v for v in proxy.values() if isinstance(v, str))
        return urls

    def ndims(self) -> int:
        cached = self.__dict__.get("_dimension_cache")
        if cached is not None and cached[0] == (
            self.name,
            self._client_config(),
            self.options,
        ):
            return cached[1]
        return len(self.generate_embeddings(["foo"])[0])

    def _compute_embedding(self, text: Sequence[str]) -> Sequence[Sequence[float]]:
        response = self._ollama_client.embed(
            model=self.name,
            input=text,
            options=self.options,
            keep_alive=self.keep_alive,
        )
        vectors = getattr(response, "embeddings", None)
        if not isinstance(vectors, list):
            raise ValueError("Ollama returned an invalid embeddings payload")
        return vectors

    def generate_embeddings(
        self, texts: Union[List[str], np.ndarray]
    ) -> list[Union[np.array, None]]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: list[str] or np.ndarray (of str)
            The texts to embed
        """
        # TODO retry, rate limit, token limit
        texts = self.sanitize_input(texts)
        if isinstance(texts, np.ndarray):
            texts = texts.tolist()
        # Ollama rejects None, so null and empty texts get no embedding
        valid_indices = [
            idx
            for idx, text in enumerate(texts)
            if not (text is None or (isinstance(text, (str, bytes)) and not text))
        ]
        embeddings: list[Union[np.array, None]] = [None] * len(texts)
        if valid_indices:
            config = (self.name, self._client_config(), copy.deepcopy(self.options))
            computed = self._compute_embedding([texts[idx] for idx in valid_indices])
            if len(computed) != len(valid_indices):
                raise ValueError(
                    f"Ollama returned {len(computed)} embeddings for "
                    f"{len(valid_indices)} texts"
                )
            cached = self.__dict__.get("_dimension_cache")
            expected_dims = (
                cached[1] if cached is not None and cached[0] == config else None
            )
            for idx, embedding in zip(valid_indices, computed):
                if (
                    not isinstance(embedding, list)
                    or not embedding
                    or not all(_is_float32_coordinate(value) for value in embedding)
                ):
                    raise ValueError(
                        f"Ollama returned an empty or invalid embedding at index {idx}"
                    )
                dims = len(embedding)
                if expected_dims is None:
                    expected_dims = dims
                elif dims != expected_dims:
                    raise ValueError(
                        f"Ollama returned embedding at index {idx} with {dims} "
                        f"dimensions, expected {expected_dims}"
                    )
                embeddings[idx] = embedding
            self.__dict__["_dimension_cache"] = (config, expected_dims)
        return embeddings

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        # The client and probed dimension are cached manually so changes to
        # connection or model options can invalidate them. Exclude them from
        # equality, deep copies, and pickle like SDK clients.
        return (
            *super()._cached_property_names(),
            "_ollama_client",
            "_dimension_cache",
        )

    def _client_config(self) -> tuple[Optional[str], dict]:
        return self.host, _snapshot_client_options(self.ollama_client_kwargs or {})

    @property
    def _ollama_client(self) -> "ollama.Client":
        config = self._client_config()
        cached = self.__dict__.get("_ollama_client")
        if cached is None or cached[0] != config:
            ollama = attempt_import_or_raise("ollama")
            client = ollama.Client(host=self.host, **(self.ollama_client_kwargs or {}))
            cached = (config, client)
            self.__dict__["_ollama_client"] = cached
        return cached[1]

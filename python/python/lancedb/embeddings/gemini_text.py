# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from collections.abc import Sequence
from functools import cached_property
import os
import threading
from typing import List, Optional, Union

import numpy as np
import pyarrow as pa
from pydantic import ConfigDict, Field, ValidationInfo, field_validator

from ..util import attempt_import_or_raise
from .base import EmbeddingFunction, TextEmbeddingFunction, _slice_bounds
from .registry import register
from .utils import (
    TEXT,
    _arrow_binary_valid_indices,
    _is_arrow_binary_type,
    _take_arrow_binary_slice,
    api_key_not_found_help,
    retry_with_exponential_backoff,
)

EMBEDDING_BATCH_SIZE = 100
# Only the full 3072-dimensional output of gemini-embedding-001 is returned
# L2-normalized by the API; truncated outputs have to be normalized by the caller.
FULL_EMBEDDING_DIMS = 3072


def _gemini_client():
    attempt_import_or_raise("google.genai", "google-genai")

    if not os.environ.get("GOOGLE_API_KEY"):
        api_key_not_found_help("google")

    from google import genai as genai_module
    from lancedb import __version__

    return genai_module.Client(
        api_key=os.environ.get("GOOGLE_API_KEY"),
        http_options={"headers": {"x-goog-api-client": f"lancedb/{__version__}"}},
    )


def _response_embeddings(response, count: int, noun: str = "inputs") -> Sequence:
    embeddings = getattr(response, "embeddings", None)
    if embeddings is None:
        embeddings = []
    elif not isinstance(embeddings, Sequence) or isinstance(embeddings, (str, bytes)):
        raise ValueError(
            f"Gemini returned invalid embeddings payload for {count} {noun}"
        )
    if len(embeddings) != count:
        raise ValueError(
            f"Gemini returned {len(embeddings)} embeddings for {count} {noun}"
        )
    return embeddings


def _validate_finite_numeric_vector(
    values: object, *, expected_dim: int, index: int, cast_float32: bool
) -> np.ndarray:
    if np.ma.is_masked(values):
        raise ValueError(f"Gemini returned masked embedding values at index {index}")
    raw = np.asarray(values)
    if raw.shape != (expected_dim,):
        raise ValueError(
            f"Gemini returned shape {raw.shape} at index {index}, "
            f"expected ({expected_dim},)"
        )
    # NumPy promotes booleans in mixed lists to numbers and treats timedeltas
    # as integers. Neither represents a real embedding coordinate.
    if raw.dtype.kind not in "iuf" or (
        not isinstance(values, np.ndarray)
        and any(isinstance(value, (bool, np.bool_)) for value in values)
    ):
        raise ValueError(
            f"Gemini returned non-numeric embedding values at index {index}"
        )
    vector = np.asarray(raw, dtype=np.float32) if cast_float32 else raw
    if not np.isfinite(vector).all():
        raise ValueError(
            f"Gemini returned non-finite embedding values at index {index}"
        )
    return vector


def _require_non_blank_str(value: str, field_name: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise ValueError(f"{field_name} must be a non-empty string")
    return stripped


@register("gemini-text", safe_to_restore=True)
class GeminiText(TextEmbeddingFunction):
    """
    An embedding function that uses Google's Gemini API. Requires GOOGLE_API_KEY to
    be set.

    https://ai.google.dev/gemini-api/docs/embeddings

    Supports various tasks types:
    | Task Type               | Description                                            |
    |-------------------------|--------------------------------------------------------|
    | "`retrieval_query`"     | Specifies the given text is a query in a               |
    |                         | search/retrieval setting.                              |
    | "`retrieval_document`"  | Specifies the given text is a document in a            |
    |                         | search/retrieval setting. Using this task type         |
    |                         | requires a title but is automatically provided by      |
    |                         | Embeddings API                                         |
    | "`semantic_similarity`" | Specifies the given text will be used for Semantic     |
    |                         | Textual Similarity (STS).                              |
    | "`classification`"      | Specifies that the embeddings will be used for         |
    |                         | classification.                                        |
    | "`clustering`"          | Specifies that the embeddings will be used for         |
    |                         | clustering.                                            |

    Note: The supported task types might change in the Gemini API, but as long as a
          supported task type and its argument set is provided, those will be delegated
          to the API calls.

    Parameters
    ----------
    name : str, default "gemini-embedding-001"
        The name of the model to use. Supported models include:
        - "gemini-embedding-001" (768 dimensions)

        Note: The legacy "models/embedding-001" format is also supported but
        "gemini-embedding-001" is recommended.

    query_task_type : str, default "retrieval_query"
        Sets the task type for the queries.
    source_task_type : str, default "retrieval_document"
        Sets the task type for ingestion.
    normalize : bool, default False
        L2-normalize gemini-embedding-001 outputs with fewer than 3072
        dimensions, which the API does not return normalized. The setting is
        saved with the table. Enable it for new tables only: existing rows
        are not rewritten.

    Examples
    --------
    import lancedb
    import pandas as pd
    from lancedb.pydantic import LanceModel, Vector
    from lancedb.embeddings import get_registry

    model = get_registry().get("gemini-text").create()

    class TextModel(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    df = pd.DataFrame({"text": ["hello world", "goodbye world"]})
    db = lancedb.connect("~/.lancedb")
    tbl = db.create_table("test", schema=TextModel, mode="overwrite")

    tbl.add(df)
    rs = tbl.search("hello").limit(1).to_pandas()

    """

    name: str = "gemini-embedding-001"
    dim: Optional[int] = Field(default=None, gt=0)
    query_task_type: str = "retrieval_query"
    source_task_type: str = "retrieval_document"
    normalize: bool = False

    model_config = ConfigDict(ignored_types=(cached_property,))

    @field_validator("dim", mode="before")
    @classmethod
    def _reject_bool_dim(cls, value):
        if isinstance(value, bool):
            raise ValueError("dim must be an integer, not bool")
        return value

    @field_validator("name", "query_task_type", "source_task_type")
    @classmethod
    def _validate_non_blank_strings(cls, value: str, info: ValidationInfo) -> str:
        return _require_non_blank_str(value, info.field_name)

    def ndims(self):
        if self.dim is not None:
            return self.dim
        # TODO: fix hardcoding
        return 768

    def compute_query_embeddings(self, query: str, *args, **kwargs) -> List[np.array]:
        return self.compute_source_embeddings(query, task_type=self.query_task_type)

    def compute_source_embeddings(self, texts: TEXT, *args, **kwargs) -> List[np.array]:
        texts = self.sanitize_input(texts)
        kwargs["task_type"] = kwargs.get("task_type") or self.source_task_type
        return self.generate_embeddings(texts, **kwargs)

    def compute_source_embeddings_with_retry(
        self, texts: TEXT, *args, **kwargs
    ) -> List[np.array]:
        if self._overrides(
            GeminiText, "compute_source_embeddings", "generate_embeddings"
        ):
            return super().compute_source_embeddings_with_retry(texts, *args, **kwargs)
        texts = self.sanitize_input(texts)
        kwargs["task_type"] = kwargs.get("task_type") or self.source_task_type
        return self._generate_embeddings(texts, max_retries=self.max_retries, **kwargs)

    def generate_embeddings(
        self, texts: Union[List[str], np.ndarray], *args, **kwargs
    ) -> List[np.array]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: list[str] or np.ndarray (of str)
            The texts to embed
        """
        texts = self.sanitize_input(texts)
        return self._generate_embeddings(texts, max_retries=0, **kwargs)

    def _generate_embeddings(
        self,
        texts: Union[List[str], np.ndarray],
        *,
        max_retries: int = 0,
        **kwargs,
    ) -> List[np.array]:
        task_type = kwargs.get("task_type")
        # Preserve task-free direct calls unless a source task was configured.
        if "task_type" not in kwargs and "source_task_type" in self.model_fields_set:
            task_type = self.source_task_type

        # Gemini can't embed a null or empty text, so those rows get no embedding
        texts = list(texts)
        results: List[Union[np.ndarray, None]] = [None] * len(texts)
        valid_indices = [
            idx
            for idx, text in enumerate(texts)
            if not (text is None or (isinstance(text, (str, bytes)) and not text))
        ]
        if not valid_indices:
            return results

        from google.genai import types

        # Build content objects for embed_content
        contents = [{"parts": [{"text": texts[idx]}]} for idx in valid_indices]

        # Build config
        config_kwargs = {"output_dimensionality": self.ndims()}
        if task_type:
            config_kwargs["task_type"] = task_type.upper()  # API expects uppercase
            if task_type.lower() == "retrieval_document":
                config_kwargs["title"] = kwargs.get("title", "Embedding of a document")

        config = types.EmbedContentConfig(**config_kwargs) if config_kwargs else None

        # Retry each chunk without resending earlier batches and honor user batch_size.
        batch_size = min(self.batch_size or EMBEDDING_BATCH_SIZE, EMBEDDING_BATCH_SIZE)
        bounds = _slice_bounds(contents, batch_size) or [(0, len(contents))]
        failed = threading.Event()
        request = self.client.models.embed_content
        if max_retries > 0:
            request = retry_with_exponential_backoff(
                request, max_retries=max_retries, stop=failed
            )

        def embed_slice(start: int, stop: int) -> List[np.ndarray]:
            chunk = contents[start:stop]
            response = request(
                model=self.name,
                contents=chunk,
                config=config,
            )
            chunk_embeddings = _response_embeddings(response, len(chunk), "texts")
            chunk_vectors = []
            for offset, embedding in enumerate(chunk_embeddings):
                values = (
                    None if embedding is None else getattr(embedding, "values", None)
                )
                row_index = valid_indices[start + offset]
                if values is None or np.asarray(values).size == 0:
                    raise ValueError(
                        f"Gemini returned missing embedding values at index {row_index}"
                    )
                vector = _validate_finite_numeric_vector(
                    values,
                    expected_dim=self.ndims(),
                    index=row_index,
                    cast_float32=False,
                )
                chunk_vectors.append(vector)
            return chunk_vectors

        embeddings = self._run_slices(bounds, embed_slice, failed)

        if (
            self.normalize
            and self.name.removeprefix("models/") == "gemini-embedding-001"
            and self.ndims() < FULL_EMBEDDING_DIMS
        ):
            embeddings = [self._l2_normalize(e) for e in embeddings]

        # Large finite inputs can still normalize to valid float32 coordinates.
        limit = float(np.finfo(np.float32).max)
        for idx, embedding in zip(valid_indices, embeddings):
            if np.any(embedding > limit) or np.any(embedding < -limit):
                raise ValueError(
                    f"Gemini returned values outside float32 range at index {idx}"
                )
            results[idx] = embedding
        return results

    @staticmethod
    def _l2_normalize(vector: np.ndarray) -> np.ndarray:
        # Scale before squaring to avoid overflow or underflow in the norm.
        values = vector if vector.dtype.kind == "f" else vector.astype(np.float64)
        scale = np.max(np.abs(values))
        if scale == 0:
            return vector
        scaled = values / scale
        return scaled / np.linalg.norm(scaled)

    @cached_property
    def client(self):
        return _gemini_client()


@register("gemini-multimodal", safe_to_restore=True)
class GeminiMultimodal(EmbeddingFunction):
    """Embed text and binary media with the Gemini Embedding 2 API.

    Install `google-genai` and set `GOOGLE_API_KEY`. Use a string source column
    for text, or a binary column containing encoded media of the configured
    MIME type. Null values, blank text, and empty bytes produce null embeddings.
    Pass text directly to table search. To search with media, call
    `compute_query_embeddings` with the encoded bytes and pass the resulting
    vector to table search.

    Parameters
    ----------
    dim : int, default 3072
        Number of dimensions per vector, between 128 and 3072.
    mime_type : str, default "image/png"
        MIME type for binary inputs. Use a type supported by the model, such
        as `image/jpeg`, `audio/mpeg` or `application/pdf`.

    Examples
    --------
    ```python
    from pathlib import Path

    import lancedb
    from lancedb.embeddings import get_registry
    from lancedb.pydantic import LanceModel, Vector

    model = get_registry().get("gemini-multimodal").create(dim=768)

    class Photo(LanceModel):
        image: bytes = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    table = lancedb.connect("photos").create_table("images", schema=Photo)
    table.add([{"image": Path("sunset.png").read_bytes()}])
    matches = table.search("a sunset over the ocean").limit(5).to_list()
    ```
    """

    model_config = ConfigDict(extra="forbid")

    dim: int = Field(default=FULL_EMBEDDING_DIMS, ge=128, le=FULL_EMBEDDING_DIMS)
    mime_type: str = "image/png"

    @field_validator("dim", mode="before")
    @classmethod
    def _reject_bool_dim(cls, value):
        if isinstance(value, bool):
            raise ValueError("dim must be an integer, not bool")
        return value

    @field_validator("mime_type")
    @classmethod
    def _validate_mime_type(cls, value: str) -> str:
        return _require_non_blank_str(value, "mime_type")

    @cached_property
    def client(self):
        return _gemini_client()

    def ndims(self) -> int:
        return self.dim

    def compute_source_embeddings(self, inputs) -> list[np.ndarray | None]:
        return self._compute_source_embeddings(inputs, max_retries=0)

    def compute_source_embeddings_with_retry(self, inputs) -> list[np.ndarray | None]:
        if self._overrides(GeminiMultimodal, "compute_source_embeddings"):
            return super().compute_source_embeddings_with_retry(inputs)
        return self._compute_source_embeddings(inputs, max_retries=self.max_retries)

    def _compute_source_embeddings(
        self, inputs, *, max_retries: int = 0
    ) -> list[np.ndarray | None]:
        if isinstance(inputs, (pa.Array, pa.ChunkedArray)):
            n = len(inputs)
            if n == 0 or inputs.null_count == n:
                return [None] * n
            if _is_arrow_binary_type(inputs.type):
                return self._compute_arrow_binary_embeddings(
                    inputs, max_retries=max_retries
                )
        values = [inputs] if isinstance(inputs, bytes) else self.sanitize_input(inputs)
        results: list[np.ndarray | None] = [None] * len(values)
        valid = [
            (index, value)
            for index, value in enumerate(values)
            if value is not None
            and not (isinstance(value, str) and not value.strip())
            and not (isinstance(value, bytes) and not value)
        ]
        if not valid:
            return results
        if any(not isinstance(value, (str, bytes)) for _, value in valid):
            raise TypeError("Gemini Embedding 2 inputs must be text or media bytes")
        types = attempt_import_or_raise("google.genai.types", "google-genai")
        config = types.EmbedContentConfig(output_dimensionality=self.dim)
        batch_size = min(self.batch_size or EMBEDDING_BATCH_SIZE, EMBEDDING_BATCH_SIZE)
        bounds = _slice_bounds(valid, batch_size) or [(0, len(valid))]
        failed = threading.Event()
        request = self.client.models.embed_content
        if max_retries > 0:
            request = retry_with_exponential_backoff(
                request, max_retries=max_retries, stop=failed
            )

        def embed_slice(start: int, stop: int) -> list[np.ndarray]:
            chunk = valid[start:stop]
            contents = []
            for _, value in chunk:
                part = (
                    types.Part.from_text(text=value)
                    if isinstance(value, str)
                    else types.Part.from_bytes(data=value, mime_type=self.mime_type)
                )
                # A separate Content for each row prevents Gemini aggregating rows.
                contents.append(types.Content(parts=[part]))
            response = request(
                model="gemini-embedding-2", contents=contents, config=config
            )
            embeddings = _response_embeddings(response, len(chunk))
            chunk_vectors = []
            for (index, _), embedding in zip(chunk, embeddings):
                embedding_values = (
                    None if embedding is None else getattr(embedding, "values", None)
                )
                if embedding_values is None:
                    raise ValueError(
                        f"Gemini returned missing embedding values at index {index}"
                    )
                chunk_vectors.append(
                    _validate_finite_numeric_vector(
                        embedding_values,
                        expected_dim=self.dim,
                        index=index,
                        cast_float32=True,
                    )
                )
            return chunk_vectors

        vectors = self._run_slices(bounds, embed_slice, failed)
        for (index, _), vector in zip(valid, vectors):
            results[index] = vector
        return results

    def _compute_arrow_binary_embeddings(
        self,
        inputs: pa.Array | pa.ChunkedArray,
        *,
        max_retries: int = 0,
    ) -> list[np.ndarray | None]:
        n = len(inputs)
        results: list[np.ndarray | None] = [None] * n
        valid_indices = _arrow_binary_valid_indices(inputs, skip_empty=True)
        count = n if valid_indices is None else len(valid_indices)
        if count == 0:
            return results

        types = attempt_import_or_raise("google.genai.types", "google-genai")
        config = types.EmbedContentConfig(output_dimensionality=self.dim)
        batch_size = min(self.batch_size or EMBEDDING_BATCH_SIZE, EMBEDDING_BATCH_SIZE)
        bounds = [(s, min(s + batch_size, count)) for s in range(0, count, batch_size)]
        failed = threading.Event()
        request = self.client.models.embed_content
        if max_retries > 0:
            request = retry_with_exponential_backoff(
                request, max_retries=max_retries, stop=failed
            )

        def embed_slice(start: int, stop: int) -> list[np.ndarray]:
            row_indices = (
                range(start, stop)
                if valid_indices is None
                else valid_indices[start:stop]
            )
            chunk_bytes = _take_arrow_binary_slice(inputs, valid_indices, start, stop)
            contents = [
                types.Content(
                    parts=[types.Part.from_bytes(data=data, mime_type=self.mime_type)]
                )
                for data in chunk_bytes
            ]
            response = request(
                model="gemini-embedding-2", contents=contents, config=config
            )
            embeddings = _response_embeddings(response, len(chunk_bytes))
            chunk_vectors = []
            for row_index, embedding in zip(row_indices, embeddings):
                embedding_values = (
                    None if embedding is None else getattr(embedding, "values", None)
                )
                if embedding_values is None:
                    raise ValueError(
                        f"Gemini returned missing embedding values at index {row_index}"
                    )
                chunk_vectors.append(
                    _validate_finite_numeric_vector(
                        embedding_values,
                        expected_dim=self.dim,
                        index=row_index,
                        cast_float32=True,
                    )
                )
            return chunk_vectors

        vectors = self._run_slices(bounds, embed_slice, failed)
        if valid_indices is None:
            return vectors
        for idx, vector in zip(valid_indices, vectors):
            results[idx] = vector
        return results

    def compute_query_embeddings(self, query: str | bytes) -> list[np.ndarray]:
        [embedding] = self.compute_source_embeddings([query])
        if embedding is None:
            raise ValueError("Gemini Embedding 2 requires a non-empty query")
        return [embedding]

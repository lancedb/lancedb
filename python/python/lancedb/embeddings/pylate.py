# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import copy
import os
import threading
from functools import cached_property
from typing import List, Optional, Tuple

import numpy as np

from ..util import attempt_import_or_raise
from .base import (
    _STRIPPED,
    EmbeddingFunction,
    UntrustedEmbeddingFunction,
    _strip_hardcoded_credentials,
)
from .registry import register
from .utils import TEXT, _series_to_list

_ENCODER_CONFIG_FIELDS = frozenset(
    {
        "name",
        "device",
        "trust_remote_code",
        "revision",
        "query_length",
        "document_length",
    }
)


def _has_masked_or_bool(value) -> bool:
    if isinstance(value, (bool, np.bool_)):
        return True
    if np.ma.is_masked(value):
        return True
    if isinstance(value, np.ndarray):
        return value.dtype.kind == "b"
    if isinstance(value, (list, tuple)):
        return any(_has_masked_or_bool(item) for item in value)
    return False


@register("pylate", safe_to_restore=True)
class PylateEmbeddings(EmbeddingFunction):
    """ColBERT token embeddings produced by PyLate.

    Install the optional dependency with ``pip install pylate``. PyLate loads the
    checkpoint's projection layer and handles query/document prefixes, query
    expansion, and document token masking. Each input produces a matrix of
    normalized token vectors, with 128 dimensions for the default ColBERTv2
    checkpoint. Store these in a [MultiVector][lancedb.pydantic.MultiVector]
    column and search with ``metric("cosine")`` for MaxSim scoring.

    Parameters
    ----------
    name : str, default "colbert-ir/colbertv2.0"
        The ColBERT checkpoint to load with ``pylate.models.ColBERT``.
    device : str, default "cpu"
        The device to use for inference.
    batch_size : Optional[int], default None
        Maximum inputs per inference batch. None uses PyLate's default of 32.
    show_progress_bar : bool, default False
        Whether to display progress during encoding.
    trust_remote_code : bool, default False
        Whether to run code from the model repository. Only enable this for
        repositories you trust. Restoring this setting from table metadata needs
        [approval][lancedb.embeddings.EmbeddingFunctionRegistry.allow_remote_code].
    revision : Optional[str], default None
        The model revision to load, such as a commit hash.
    query_length : Optional[int], default None
        Query length in tokens. PyLate truncates longer queries and, with query
        expansion, pads shorter ones with mask tokens. None uses the
        checkpoint's value, 32 for ColBERTv2.
    document_length : Optional[int], default None
        Maximum document length in tokens; longer documents are truncated. None
        uses the checkpoint's value, 180 for ColBERTv2.

    Examples
    --------
    ```python
    import lancedb
    from lancedb.embeddings import get_registry
    from lancedb.pydantic import LanceModel, MultiVector

    func = get_registry().get("pylate").create()

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: MultiVector(func.ndims()) = func.VectorField()

    db = lancedb.connect("./colbert-db")
    table = db.create_table("documents", schema=Document)
    table.add([{"text": "ColBERT uses token embeddings for late interaction."}])
    results = table.search("How does ColBERT work?").metric("cosine").to_list()
    ```
    """

    name: str = "colbert-ir/colbertv2.0"
    device: str = "cpu"
    show_progress_bar: bool = False
    trust_remote_code: bool = False
    revision: Optional[str] = None
    query_length: Optional[int] = None
    document_length: Optional[int] = None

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
        if name in _ENCODER_CONFIG_FIELDS:
            lock = self.__dict__.get("_model_lock")
            if lock is not None:
                with lock:
                    self.__dict__.pop("_embedding_model", None)
            else:
                self.__dict__.pop("_embedding_model", None)

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), "_embedding_model")

    def model_copy(self, *, update=None, deep=False):
        if (
            not deep
            and update
            and "_embedding_model" in self.__dict__
            and set(update).isdisjoint(_ENCODER_CONFIG_FIELDS)
        ):
            cached = self.__dict__["_embedding_model"]
            copied = super().model_copy(update=update, deep=False)
            copied.__dict__["_embedding_model"] = cached
            return copied
        return super().model_copy(update=update, deep=deep)

    @cached_property
    def _model_lock(self):
        # Python 3.12+ can run this getter concurrently, so share the first lock.
        return self.__dict__.setdefault("_model_lock", threading.Lock())

    @property
    def embedding_model(self):
        """Load the PyLate encoder once per provider, even across concurrent batches."""
        cached = self.__dict__.get("_embedding_model")
        if cached is not None:
            return cached
        with self._model_lock:
            cached = self.__dict__.get("_embedding_model")
            if cached is not None:
                return cached
            models = attempt_import_or_raise("pylate.models", "pylate")
            model = models.ColBERT(
                model_name_or_path=self.name,
                device=self.device,
                trust_remote_code=self.trust_remote_code,
                revision=self.revision,
                query_length=self.query_length,
                document_length=self.document_length,
            )
            self.__dict__["_embedding_model"] = model
            return model

    def remote_code_model(self) -> Optional[Tuple[str, Optional[str]]]:
        return (self.name, self.revision)

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        # pylate loads models with sentence-transformers, which imports the
        # modules a local model directory names, even without trust_remote_code.
        if os.path.exists(self.name):
            return [(self.name, self.revision)]
        return []

    def ndims(self) -> int:
        """Return the projected token dimension, rather than the backbone width."""
        return self.embedding_model.get_sentence_embedding_dimension()

    def compute_query_embeddings(
        self, query: TEXT, *args, **kwargs
    ) -> list[Optional[list[list[float]]]]:
        return self._encode(query, is_query=True)

    def compute_source_embeddings(
        self, texts: TEXT, *args, **kwargs
    ) -> list[Optional[list[list[float]]]]:
        return self._encode(texts, is_query=False)

    def _encode(
        self, texts: TEXT, *, is_query: bool
    ) -> list[Optional[list[list[float]]]]:
        texts = _series_to_list(self.sanitize_input(texts))
        present = [i for i, text in enumerate(texts) if text is not None]
        embeddings: list[Optional[list[list[float]]]] = [None] * len(texts)
        if present:
            encoded = self.embedding_model.encode(
                [texts[i] for i in present],
                is_query=is_query,
                batch_size=self.batch_size or 32,
                show_progress_bar=self.show_progress_bar,
                normalize_embeddings=True,
                convert_to_numpy=True,
                padding=False,
            )
            if len(encoded) != len(present):
                raise ValueError(
                    f"{type(self).__name__} returned {len(encoded)} embeddings "
                    f"for {len(present)} inputs"
                )
            dims = self.ndims()
            for i, embedding in zip(present, encoded):
                if _has_masked_or_bool(embedding):
                    raise ValueError(
                        f"PyLate returned invalid token embeddings at index {i}"
                    )
                raw = np.asarray(embedding)
                if (
                    raw.ndim != 2
                    or raw.shape[1] != dims
                    or raw.dtype.kind not in ("i", "u", "f")
                    or not np.isfinite(raw).all()
                    or np.any(raw > np.finfo(np.float32).max)
                    or np.any(raw < -np.finfo(np.float32).max)
                ):
                    raise ValueError(
                        f"PyLate returned invalid token embeddings at index {i}"
                    )
                embeddings[i] = raw.astype(np.float32).tolist()
        return embeddings

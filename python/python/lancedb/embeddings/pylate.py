# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
import threading
from functools import cached_property
from typing import Any, List, Optional, Tuple

import numpy as np
from pydantic import PrivateAttr

from ..util import attempt_import_or_raise
from .base import EmbeddingFunction
from .registry import register
from .utils import TEXT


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
    _model: Any = PrivateAttr(default=None)

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        # Only settings passed to ColBERT require a new encoder.
        if update and not update.keys().isdisjoint(
            {
                "name",
                "device",
                "trust_remote_code",
                "revision",
                "query_length",
                "document_length",
            }
        ):
            copied._model = None
        return copied

    @cached_property
    def _model_lock(self):
        # Python 3.12+ can run this getter concurrently, so share the first lock.
        return self.__dict__.setdefault("_model_lock", threading.Lock())

    @property
    def embedding_model(self):
        """Load the PyLate encoder once per provider, even across concurrent batches."""
        if self._model is not None:
            return self._model
        with self._model_lock:
            if self._model is not None:
                return self._model
            models = attempt_import_or_raise("pylate.models", "pylate")
            self._model = models.ColBERT(
                model_name_or_path=self.name,
                device=self.device,
                trust_remote_code=self.trust_remote_code,
                revision=self.revision,
                query_length=self.query_length,
                document_length=self.document_length,
            )
            return self._model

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
        texts = self.sanitize_input(texts)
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

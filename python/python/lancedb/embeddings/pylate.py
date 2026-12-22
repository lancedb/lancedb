# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
from functools import cached_property
from typing import List, Optional, Tuple

import numpy as np

from ..util import attempt_import_or_raise
from .base import EmbeddingFunction
from .registry import register
from .utils import TEXT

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
        super().__setattr__(name, value)
        if name in _ENCODER_CONFIG_FIELDS:
            self.__dict__.pop("embedding_model", None)

    @cached_property
    def embedding_model(self):
        """Load and cache the PyLate model for this embedding function."""
        models = attempt_import_or_raise("pylate.models", "pylate")
        return models.ColBERT(
            model_name_or_path=self.name,
            device=self.device,
            trust_remote_code=self.trust_remote_code,
            revision=self.revision,
            query_length=self.query_length,
            document_length=self.document_length,
        )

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

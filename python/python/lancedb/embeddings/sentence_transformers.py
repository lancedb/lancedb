# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
from typing import List, Optional, Tuple, Union

import numpy as np
from pydantic import PrivateAttr

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction, _embedding_query
from .registry import register
from .utils import TEXT, _validated_embedding_rows, weak_lru

_ModelSettings = Tuple[str, str, bool, Optional[str]]


@register("sentence-transformers", safe_to_restore=True)
class SentenceTransformerEmbeddings(TextEmbeddingFunction):
    """
    An embedding function that uses the sentence-transformers library

    https://huggingface.co/sentence-transformers

    Search queries are embedded with the model's ``query`` prompt and rows with
    its ``document``, ``passage`` or ``corpus`` prompt when the model defines
    them, through ``encode_query`` and ``encode_document`` (sentence-transformers
    5.0 and later). Older sentence-transformers versions embed both with
    ``encode`` and no prompt.

    A subclass that overrides ``generate_embeddings`` or
    ``compute_source_embeddings`` changes rows and queries alike. Calling
    ``super()`` from the override keeps the prompt for each. An override of
    ``compute_query_embeddings`` that calls ``super()`` runs the other two as well.

    Parameters
    ----------
    name : str, default "all-MiniLM-L6-v2"
        The name of the model to use.
    device : str, default "cpu"
        The device to use for the model
    normalize : bool, default True
        Whether to normalize the embeddings
    trust_remote_code : bool, default False
        Whether to run code from the model's repository. Only enable this for
        repositories you trust. When restored from table metadata, this is only
        enabled for models allowed with
        [allow_remote_code][lancedb.embeddings.EmbeddingFunctionRegistry.allow_remote_code].
    revision : Optional[str], default None
        The model revision to load, such as a commit hash.
    """

    name: str = "all-MiniLM-L6-v2"
    device: str = "cpu"
    normalize: bool = True
    trust_remote_code: bool = False
    revision: Optional[str] = None

    _dimension_cache: Optional[Tuple[_ModelSettings, int]] = PrivateAttr(default=None)

    def remote_code_model(self) -> Optional[Tuple[str, Optional[str]]]:
        return (self.name, self.revision)

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        # sentence-transformers imports the modules a local model directory
        # names, even without trust_remote_code.
        if os.path.exists(self.name):
            return [(self.name, self.revision)]
        return []

    @classmethod
    def _legacy_trust_remote_code_default(cls) -> bool:
        return True

    @property
    def embedding_model(self):
        """Get the cached model for this name, device, trust setting and revision."""
        return self.get_embedding_model()

    def _model_settings(self) -> _ModelSettings:
        return self.name, self.device, self.trust_remote_code, self.revision

    def ndims(self):
        settings = self._model_settings()
        cached = self._dimension_cache
        if cached is None or cached[0] != settings:
            cached = (settings, len(self.generate_embeddings(["foo"])[0]))
            self._dimension_cache = cached
        return cached[1]

    def generate_embeddings(self, texts: TEXT) -> List[np.array]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: str, list[str], np.ndarray, pyarrow.Array, or pyarrow.ChunkedArray
            The texts to embed
        """
        return self._encode(self.sanitize_input(texts))

    def _encode(self, texts: Union[List[str], np.ndarray]) -> List[np.array]:
        if len(texts) == 0:
            return []
        model = self.embedding_model
        # sentence-transformers 5 adds the model's own query or document prompt,
        # such as the query instruction of Qwen3-Embedding, in encode_query and
        # encode_document. Older versions only have encode.
        name = "encode_query" if _embedding_query.get() else "encode_document"
        encode = getattr(model, name, model.encode)
        result = encode(
            list(texts),
            convert_to_numpy=True,
            normalize_embeddings=self.normalize,
        )
        return _validated_embedding_rows(result, len(texts), "SentenceTransformer")

    def get_embedding_model(self):
        """Get the cached model for the current load settings."""
        # Equal providers share a cache, but a provider can change in place.
        return self._load_model(self._model_settings())

    @weak_lru(maxsize=1)
    def _load_model(self, settings: _ModelSettings):
        name, device, trust_remote_code, revision = settings
        sentence_transformers = attempt_import_or_raise(
            "sentence_transformers", "sentence-transformers"
        )
        return sentence_transformers.SentenceTransformer(
            name,
            device=device,
            trust_remote_code=trust_remote_code,
            revision=revision,
        )

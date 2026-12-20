# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
from functools import partial
from typing import List, Optional, Tuple, Union

import numpy as np

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction
from .registry import register
from .utils import TEXT, weak_lru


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

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._ndims = None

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
        """
        Get the sentence-transformers embedding model specified by the
        name, device, and trust_remote_code. This is cached so that the
        model is only loaded once per process.
        """
        return self.get_embedding_model()

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        if update and not update.keys().isdisjoint(
            ("name", "revision", "trust_remote_code", "device")
        ):
            copied._ndims = None
        return copied

    def ndims(self):
        if self._ndims is None:
            self._ndims = len(self.generate_embeddings(["foo"])[0])
        return self._ndims

    def generate_embeddings(self, texts: TEXT) -> List[np.array]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: str, list[str], np.ndarray, pyarrow.Array, or pyarrow.ChunkedArray
            The texts to embed
        """
        return self._encode(self.sanitize_input(texts), query=False)

    def compute_query_embeddings(self, query: str, *args, **kwargs) -> List[np.array]:
        return self._embed_non_null(query, partial(self._encode, query=True))

    def _encode(
        self, texts: Union[List[str], np.ndarray], query: bool
    ) -> List[np.array]:
        if len(texts) == 0:
            return []
        model = self.embedding_model
        # sentence-transformers 5 adds the model's own query or document prompt,
        # such as the query instruction of Qwen3-Embedding, in encode_query and
        # encode_document. Older versions only have encode.
        encode = getattr(
            model, "encode_query" if query else "encode_document", model.encode
        )
        result = encode(
            list(texts),
            convert_to_numpy=True,
            normalize_embeddings=self.normalize,
        )
        if (
            not isinstance(result, np.ndarray)
            or result.ndim != 2
            or result.shape[0] != len(texts)
            or result.shape[1] == 0
            or result.dtype.kind not in ("i", "u", "f")
        ):
            raise ValueError(
                f"SentenceTransformer returned invalid embeddings for {len(texts)} "
                "texts; "
                "expected a numeric matrix with one non-empty row per text"
            )
        if not np.isfinite(result).all():
            raise ValueError("SentenceTransformer returned non-finite embedding values")
        return result.tolist()

    @weak_lru(maxsize=1)
    def get_embedding_model(self):
        """
        Get the sentence-transformers embedding model specified by the
        name, device, and trust_remote_code. This is cached so that the
        model is only loaded once per process.

        TODO: use lru_cache instead with a reasonable/configurable maxsize
        """
        sentence_transformers = attempt_import_or_raise(
            "sentence_transformers", "sentence-transformers"
        )
        return sentence_transformers.SentenceTransformer(
            self.name,
            device=self.device,
            trust_remote_code=self.trust_remote_code,
            revision=self.revision,
        )

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from functools import cached_property
from typing import List, Any, Optional, Tuple, Union
import warnings

import numpy as np

from pydantic import ConfigDict, PrivateAttr

from ..util import attempt_import_or_raise
from .base import EmbeddingFunction
from .registry import register
from .utils import TEXT


@register("huggingface", safe_to_restore=True)
class TransformersEmbeddingFunction(EmbeddingFunction):
    """
    Mean-pooled hidden states from a model in the transformers library.

    Returns one unnormalized vector per input by averaging the last hidden
    states from ``transformers.AutoModel``. Model-specific projection layers and
    retrieval processing are not applied. In particular, the default checkpoint
    produces 768-dimensional pooled BERT vectors, rather than ColBERT token
    embeddings. For ColBERT late interaction, use
    [PylateEmbeddings][lancedb.embeddings.PylateEmbeddings] (registry name
    ``"pylate"``) with a multivector column.

    Parameters:
    ----------
    name : str
        The name of the model to use. This should be a model name that can be loaded
        by transformers.AutoModel.from_pretrained. For example, "bert-base-uncased".
        default: "colbert-ir/colbertv2.0"
    device : str
        The device to use for the model. Default is "cpu".
    show_progress_bar : bool
        Whether to show a progress bar when loading the model. Default is True.
    trust_remote_code : bool
        Whether or not to allow for custom models defined on the HuggingFace
        Hub in their own modeling files. This option should only be set to True
        for repositories you trust and in which you have read the code, as it
        will execute code present on the Hub on your local machine. When
        restored from table metadata, this is only enabled for models allowed with
        [allow_remote_code][lancedb.embeddings.EmbeddingFunctionRegistry.allow_remote_code].
    revision : Optional[str]
        The model revision to load, such as a commit hash. Default is None.

    to download package, run :
        `pip install transformers`
    you may need to install pytorch as well - `https://pytorch.org/get-started/locally/`

    """

    name: str = "colbert-ir/colbertv2.0"
    device: str = "cpu"
    trust_remote_code: bool = False
    revision: Optional[str] = None
    _tokenizer: Any = PrivateAttr()
    _model: Any = PrivateAttr()

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._load_model()

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        if update and not update.keys().isdisjoint(
            {"name", "device", "trust_remote_code", "revision"}
        ):
            copied._load_model()
        return copied

    def _load_model(self):
        self._ndims = None
        transformers = attempt_import_or_raise("transformers")
        self._tokenizer = transformers.AutoTokenizer.from_pretrained(
            self.name, trust_remote_code=self.trust_remote_code, revision=self.revision
        )
        self._model = transformers.AutoModel.from_pretrained(
            self.name, trust_remote_code=self.trust_remote_code, revision=self.revision
        )
        self._model.to(self.device)
        self._model.eval()

    def remote_code_model(self) -> Optional[Tuple[str, Optional[str]]]:
        return (self.name, self.revision)

    model_config = ConfigDict(ignored_types=(cached_property,))

    def ndims(self):
        self._ndims = self._model.config.hidden_size
        return self._ndims

    def compute_query_embeddings(self, query: str, *args, **kwargs) -> List[np.array]:
        return self.compute_source_embeddings(query)

    def compute_source_embeddings(
        self, texts: TEXT, *args, **kwargs
    ) -> List[Union[np.array, None]]:
        texts = self.sanitize_input(texts)
        embedding = []
        torch = None
        for text in texts:
            # A null row has no embedding (the tokenizer rejects None).
            if text is None:
                embedding.append(None)
                continue
            if torch is None:
                torch = attempt_import_or_raise("torch")
            encoding = self._tokenizer(
                text, return_tensors="pt", padding=True, truncation=True
            ).to(self.device)
            with torch.no_grad():
                emb = self._model(**encoding).last_hidden_state.mean(dim=1).squeeze(0)
            expected = (self.ndims(),)
            if tuple(emb.shape) != expected:
                raise ValueError(
                    f"Pooled embedding shape {tuple(emb.shape)}, expected {expected}"
                )
            vector = emb.tolist()
            if not np.isfinite(vector).all():
                raise ValueError(
                    "Transformer returned non-finite pooled embedding values"
                )
            embedding.append(vector)

        return embedding


@register("colbert", safe_to_restore=True)
class ColbertEmbeddings(TransformersEmbeddingFunction):
    """
    Deprecated alias for mean-pooled Transformer embeddings.

    Deprecated since 0.43.0. Use
    [TransformersEmbeddingFunction][lancedb.embeddings.TransformersEmbeddingFunction]
    (``"huggingface"``) to preserve the existing single-vector output, or
    [PylateEmbeddings][lancedb.embeddings.PylateEmbeddings] (``"pylate"``)
    for ColBERT token embeddings in a new multivector column.

    This alias returns one unnormalized mean of the backbone's hidden states.
    It does not load ColBERT's projection or produce token embeddings. Existing
    configurations retain their output shape (768 dimensions by default).

    Parameters:
    ----------
    name : str
        The name of the model to use. This should be a model name that can be loaded
        by transformers.AutoModel.from_pretrained. For example, "bert-base-uncased".
        default: "colbert-ir/colbertv2.0"

    to download package, run :
        `pip install transformers`
    you may need to install pytorch as well - `https://pytorch.org/get-started/locally/`

    """

    name: str = "colbert-ir/colbertv2.0"

    def __init__(self, *args, **kwargs):
        warnings.warn(
            "The 'colbert' embedding function is deprecated: it returns "
            "mean-pooled Transformer vectors, not ColBERT token embeddings. "
            "Use 'huggingface' to preserve this output, or 'pylate' with a new "
            "multivector column for ColBERT late interaction.",
            DeprecationWarning,
            stacklevel=2,
        )
        super().__init__(*args, **kwargs)

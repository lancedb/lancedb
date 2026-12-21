# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import warnings
from typing import List, Optional, Tuple

import numpy as np
from pydantic import PrivateAttr

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction
from .registry import register
from .utils import TEXT, _validated_embedding_rows, weak_lru


@register("gte-text", safe_to_restore=True)
class GteEmbeddings(TextEmbeddingFunction):
    """
    Deprecated: GTE embeddings should be used through sentence-transformers.

    An embedding function that uses GTE-LARGE MLX format(for Apple silicon devices only)
    as well as the standard cpu/gpu version from: https://huggingface.co/thenlper/gte-large.

    For Apple users, you will need the mlx package installed, which can be done with:
        pip install mlx

    Parameters
    ----------
    name : str, default "thenlper/gte-large"
        The name of the model to use.
    device : str, default "cpu"
        Sets the device type for the model.
    normalize : bool, default True
        Normalize embeddings to unit length on both backends.
    mlx : bool, default False
        Controls which model to use. False for gte-large,True for the mlx version.

    Examples
    --------
    import lancedb
    import lancedb.embeddings.gte
    from lancedb.embeddings import get_registry
    from lancedb.pydantic import LanceModel, Vector
    import pandas as pd

    model = get_registry().get("gte-text").create() # mlx=True for Apple silicon
    class TextModel(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    df = pd.DataFrame({"text": ["hi hello sayonara", "goodbye world"]})
    db = lancedb.connect("~/.lancedb")
    tbl = db.create_table("test", schema=TextModel, mode="overwrite")

    tbl.add(df)
    rs = tbl.search("hello").limit(1).to_pandas()

    """

    name: str = "thenlper/gte-large"
    device: str = "cpu"
    normalize: bool = True
    mlx: bool = False
    _dimension_cache: Optional[Tuple[Tuple[str, str, bool], int]] = PrivateAttr(
        default=None
    )

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        warnings.warn(
            "GTE embeddings as a standalone embedding function are deprecated. "
            "Use the 'sentence-transformers' embedding function with a GTE model "
            "instead.",
            DeprecationWarning,
            stacklevel=3,
        )
        if self.mlx is True:
            self.name = "gte-mlx"

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        # The MLX model is fixed and ignores `name`.
        if self.mlx is True or self._uses_default("name"):
            return []
        return [(self.name, None)]

    @property
    def embedding_model(self):
        """Get the cached encoder for the current model, device and backend."""
        return self.get_embedding_model()

    def _model_settings(self) -> Tuple[str, str, bool]:
        return self.name, self.device, self.mlx

    def ndims(self):
        settings = self._model_settings()
        cached = self._dimension_cache
        if cached is None or cached[0] != settings:
            width = (
                self.embedding_model.dims
                if self.mlx
                else len(self.generate_embeddings("foo")[0])
            )
            cached = (settings, width)
            self._dimension_cache = cached
        return cached[1]

    def generate_embeddings(self, texts: TEXT) -> List[np.array]:
        """
        Get the embeddings for the given texts.

        Parameters
        ----------
        texts: str, list[str], np.ndarray, pyarrow.Array, or pyarrow.ChunkedArray
            The texts to embed
        """
        inputs = list(self.sanitize_input(texts))
        if not inputs:
            return []
        if self.mlx is True:
            result = self.embedding_model.run(inputs, normalize=self.normalize)
        else:
            result = self.embedding_model.encode(
                inputs,
                convert_to_numpy=True,
                normalize_embeddings=self.normalize,
            )
        return _validated_embedding_rows(result, len(inputs), "GTE")

    def get_embedding_model(self):
        return self._load_model(self._model_settings())

    @weak_lru(maxsize=1)
    def _load_model(self, settings: Tuple[str, str, bool]):
        name, device, mlx = settings
        if mlx:
            from .gte_mlx_model import Model

            return Model()
        sentence_transformers = attempt_import_or_raise(
            "sentence_transformers", "sentence-transformers"
        )
        return sentence_transformers.SentenceTransformer(name, device=device)

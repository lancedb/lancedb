# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import warnings
from typing import List, Optional, Tuple

import numpy as np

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

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        warnings.warn(
            "GTE embeddings as a standalone embedding function are deprecated. "
            "Use the 'sentence-transformers' embedding function with a GTE model "
            "instead.",
            DeprecationWarning,
            stacklevel=3,
        )
        self._ndims = None
        if self.mlx is True:
            self.name = "gte-mlx"

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        # The MLX model is fixed and ignores `name`.
        if self.mlx is True or self._uses_default("name"):
            return []
        return [(self.name, None)]

    @property
    def embedding_model(self):
        """
        Get the embedding model specified by the flag,
        name and device. This is cached so that the model is only loaded
        once per process.
        """
        return self.get_embedding_model()

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        if update and not update.keys().isdisjoint(("name", "device", "mlx")):
            copied._ndims = None
        return copied

    def ndims(self):
        if self.mlx is True:
            self._ndims = self.embedding_model.dims
        if self._ndims is None:
            self._ndims = len(self.generate_embeddings("foo")[0])
        return self._ndims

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

    @weak_lru(maxsize=1)
    def get_embedding_model(self):
        """
        Get the embedding model specified by the flag,
        name and device. This is cached so that the model is only loaded
        once per process.
        """
        if self.mlx is True:
            from .gte_mlx_model import Model

            return Model()
        else:
            sentence_transformers = attempt_import_or_raise(
                "sentence_transformers", "sentence-transformers"
            )
            return sentence_transformers.SentenceTransformer(
                self.name, device=self.device
            )

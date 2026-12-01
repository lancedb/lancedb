# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors
from base64 import b64encode
import io
import os
import sys
from pathlib import Path
from typing import ClassVar, List, TYPE_CHECKING, Union
from urllib.parse import urlparse

import numpy as np
import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import EmbeddingFunction
from .registry import register
from .utils import api_key_not_found_help

if TYPE_CHECKING:
    import PIL.Image

_Input = Union[str, bytes, Path, "PIL.Image.Image"]
_SourceInput = Union[_Input, List[_Input], pa.Array, pa.ChunkedArray, np.ndarray]


def _is_url(text: str) -> bool:
    try:
        parsed = urlparse(text)
    except ValueError:
        return False
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


def _is_pil_image(value: object) -> bool:
    # Callers that pass a Pillow image have already loaded this module.
    image = sys.modules.get("PIL.Image")
    return image is not None and isinstance(value, image.Image)


@register("twelvelabs")
class TwelveLabsEmbeddingFunction(EmbeddingFunction):
    """
    Embed text and images with Marengo 3.0 using the TwelveLabs Embed API v2.

    Text and images share an embedding space, so a text query can be matched
    against image source columns. Text strings, public HTTP(S) image URLs,
    local image paths, image bytes, and Pillow images are supported.

    The API key is read from the ``TWELVELABS_API_KEY`` environment variable.

    Parameters
    ----------
    name: str, default "marengo3.0"
        Marengo 3.0 is the supported model and returns 512-dimensional vectors.

    Examples
    --------
    import lancedb
    from lancedb.pydantic import LanceModel, Vector
    from lancedb.embeddings import get_registry

    tl = get_registry().get("twelvelabs").create(name="marengo3.0")

    class Media(LanceModel):
        url: str = tl.SourceField()
        vector: Vector(tl.ndims()) = tl.VectorField()

    db = lancedb.connect("~/.lancedb")
    tbl = db.create_table("media", schema=Media, mode="overwrite")
    tbl.add([{"url": "https://example.com/cat.jpg"}])

    # Search images using a text query (shared embedding space)
    tbl.search("a cat sitting on a couch").limit(1).to_pandas()
    """

    name: str = "marengo3.0"
    client: ClassVar = None

    def ndims(self) -> int:
        if self.name != "marengo3.0":
            raise ValueError(f"Model {self.name} not supported. Use 'marengo3.0'.")
        return 512

    @staticmethod
    def sensitive_keys() -> List[str]:
        return ["api_key"]

    def compute_query_embeddings(
        self, query: _Input, *args, **kwargs
    ) -> List[np.ndarray]:
        """Compute the embedding for a single text or image query."""
        return [self._embed_one(query)]

    def compute_source_embeddings(
        self, inputs: _SourceInput, *args, **kwargs
    ) -> List[np.ndarray]:
        """Compute embeddings for a column of text and/or image inputs."""
        return [self._embed_one(i) for i in self._sanitize(inputs)]

    def _sanitize(self, inputs: _SourceInput) -> List[_Input]:
        if isinstance(inputs, (str, bytes, Path)) or _is_pil_image(inputs):
            return [inputs]
        if isinstance(inputs, (pa.Array, pa.ChunkedArray)):
            return inputs.to_pylist()
        if isinstance(inputs, (list, np.ndarray)):
            return list(inputs)
        raise ValueError(f"Input type {type(inputs)} not allowed.")

    def _embed_one(self, item: _Input) -> np.ndarray:
        dimensions = self.ndims()
        client = self._get_client()
        from twelvelabs import ImageInputRequest, MediaSource, TextInputRequest

        if isinstance(item, str) and not _is_url(item):
            response = client.embed.v_2.create(
                model_name=self.name,
                input_type="text",
                text=TextInputRequest(input_text=item),
            )
        else:
            if isinstance(item, str):
                source = MediaSource(url=item)
            else:
                if isinstance(item, Path):
                    image_bytes = item.read_bytes()
                elif isinstance(item, bytes):
                    image_bytes = item
                elif _is_pil_image(item):
                    buffer = io.BytesIO()
                    mode = "RGBA" if item.has_transparency_data else "RGB"
                    item.convert(mode).save(buffer, format="PNG")
                    image_bytes = buffer.getvalue()
                else:
                    raise ValueError(
                        "Each input must be str, bytes, Path or PIL.Image."
                    )
                source = MediaSource(
                    base_64_string=b64encode(image_bytes).decode("ascii")
                )
            response = client.embed.v_2.create(
                model_name=self.name,
                input_type="image",
                image=ImageInputRequest(media_source=source),
            )

        if len(response.data) != 1 or len(response.data[0].embedding) != dimensions:
            raise ValueError(
                f"TwelveLabs returned no usable {dimensions}-dimensional embedding."
            )
        return np.array(response.data[0].embedding)

    @classmethod
    def _get_client(cls):
        if cls.client is None:
            api_key = os.environ.get("TWELVELABS_API_KEY")
            if not api_key:
                api_key_not_found_help("twelvelabs")
            twelvelabs = attempt_import_or_raise("twelvelabs")
            cls.client = twelvelabs.TwelveLabs(api_key=api_key)
        return cls.client

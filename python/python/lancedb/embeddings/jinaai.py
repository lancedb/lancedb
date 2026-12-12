# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import os
import io
import base64
from functools import cached_property
from urllib.parse import urlparse
from urllib.request import url2pathname
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, List, Union, Optional, Any, Dict

import numpy as np
import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import ImageEmbeddingFunction
from .registry import register
from .utils import api_key_not_found_help, TEXT, IMAGES

if TYPE_CHECKING:
    import PIL

API_URL = "https://api.jina.ai/v1/embeddings"


def is_valid_url(text):
    try:
        parsed = urlparse(text)
        return bool(parsed.scheme) and bool(parsed.netloc)
    except Exception:
        return False


def _is_http_url(text: str) -> bool:
    try:
        parsed = urlparse(text)
    except ValueError:
        return False
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


@register("jina")
class JinaEmbeddings(ImageEmbeddingFunction):
    """
    An embedding function that uses the Jina API

    https://jina.ai/embeddings/

    Parameters
    ----------
    name : str, default "jina-clip-v1". Note that some models support both image
        and text embeddings and some just text embedding

    api_key : str, default None
        The api key to access Jina API. If you pass None, you can set JINA_API_KEY
        environment variable

    treat_urls_as_images : bool, default False
        By default, every string query or source value is embedded as text,
        even if it looks like a URL. Pass images as bytes, ``Path`` or PIL
        images. Set True to download ``http://`` and ``https://`` string
        values and embed them as images instead. Other strings, including
        ``file://`` URLs, are still embedded as text. Downloads follow the
        ``allow_image_downloads``, ``image_download_timeout`` and
        ``image_download_max_bytes`` settings.

    Notes
    -----
    ``ndims()`` knows the default width of these models and raises
    ``ValueError`` for any other name: jina-clip-v1, jina-clip-v2,
    jina-embeddings-v2-small-en, jina-embeddings-v2-base-en,
    jina-embeddings-v2-base-code, jina-embeddings-v2-base-de,
    jina-embeddings-v2-base-zh, jina-embeddings-v2-base-es,
    jina-embeddings-v3 and jina-embeddings-v4.

    Appending to a table whose vector column is a fixed-size list does not call
    ``ndims()``: generated vectors are checked against the stored width.
    """

    name: str = "jina-clip-v1"
    api_key: Optional[str] = None
    treat_urls_as_images: bool = False

    # Default output dimensions of the Jina embedding models, from the model
    # configs / model pages: https://huggingface.co/jinaai and
    # https://jina.ai/models/
    _MODEL_DIMS: ClassVar[Dict[str, int]] = {
        "jina-clip-v1": 768,
        "jina-clip-v2": 1024,
        "jina-embeddings-v2-small-en": 512,
        "jina-embeddings-v2-base-en": 768,
        "jina-embeddings-v2-base-code": 768,
        "jina-embeddings-v2-base-de": 768,
        "jina-embeddings-v2-base-zh": 768,
        "jina-embeddings-v2-base-es": 768,
        "jina-embeddings-v3": 1024,
        "jina-embeddings-v4": 2048,
    }

    def ndims(self):
        try:
            return self._MODEL_DIMS[self.name]
        except KeyError:
            raise ValueError(
                f"Unknown Jina model {self.name!r}: cannot determine the embedding "
                f"dimension. Supported models: {sorted(self._MODEL_DIMS)}"
            ) from None

    @staticmethod
    def sensitive_keys() -> List[str]:
        return ["api_key"]

    def sanitize_input(
        self, inputs: Union[TEXT, IMAGES]
    ) -> Union[List[Any], np.ndarray]:
        """
        Sanitize the input to the embedding function.
        """
        if isinstance(inputs, (str, bytes, Path)):
            inputs = [inputs]
        elif isinstance(inputs, pa.Array):
            inputs = inputs.to_pylist()
        elif isinstance(inputs, pa.ChunkedArray):
            inputs = inputs.combine_chunks().to_pylist()
        else:
            if isinstance(inputs, list):
                inputs = inputs
            else:
                PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
                if isinstance(inputs, PIL_Image.Image):
                    inputs = [inputs]
        return inputs

    def _generate_image_input_dict(
        self, image: Union[str, bytes, "PIL.Image.Image"]
    ) -> Dict:
        if isinstance(image, bytes):
            image_dict = {"image": base64.b64encode(image).decode("utf-8")}
        elif isinstance(image, (str, Path)):
            parsed = urlparse(image) if isinstance(image, str) else None
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
            if (
                parsed is None
                or not parsed.scheme
                or (os.name == "nt" and len(parsed.scheme) == 1)
            ):
                # A Windows drive letter parses as a one-character scheme
                # ("C:\\img.png" -> scheme="c"), so treat it as a local path.
                pil_image = PIL_Image.open(image)
            elif parsed.scheme == "file":
                pil_image = PIL_Image.open(url2pathname(parsed.path))
            elif parsed.scheme in ("http", "https"):
                pil_image = PIL_Image.open(
                    io.BytesIO(self._fetch_image_url(str(image)))
                )
            else:
                raise NotImplementedError("Only local and http(s) urls are supported")
            buffered = io.BytesIO()
            pil_image.save(buffered, format="PNG")
            image_bytes = buffered.getvalue()
            image_dict = {"image": base64.b64encode(image_bytes).decode("utf-8")}
        else:
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")

            if isinstance(image, PIL_Image.Image):
                buffered = io.BytesIO()
                image.save(buffered, format="PNG")
                image_bytes = buffered.getvalue()
                image_dict = {"image": base64.b64encode(image_bytes).decode("utf-8")}
            else:
                raise TypeError(
                    f"JinaEmbeddingFunction supports str, Path, bytes or PIL Image"
                    f" as query, but {type(image)} is given"
                )
        return image_dict

    def compute_query_embeddings(
        self, query: Union[str, bytes, "Path", "PIL.Image.Image"], *args, **kwargs
    ) -> List[np.ndarray]:
        """
        Compute the embeddings for a given user query

        Parameters
        ----------
        query : Union[str, bytes, Path, PIL.Image.Image]
            The query to embed. A str is embedded as text, unless
            ``treat_urls_as_images`` is set and it is an http(s) URL. bytes,
            Path and PIL images are embedded as images.
        """
        if isinstance(query, str):
            if self._is_image_url(query):
                return [self.generate_image_embedding(query)]
            return self.generate_text_embeddings([query])
        elif isinstance(query, (Path, bytes)):
            return [self.generate_image_embedding(query)]
        else:
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")

            if isinstance(query, PIL_Image.Image):
                return [self.generate_image_embedding(query)]
            else:
                raise TypeError(
                    f"JinaEmbeddingFunction supports str, Path, bytes or PIL Image"
                    f" as query, but {type(query)} is given"
                )

    def compute_source_embeddings(
        self, inputs: Union[TEXT, IMAGES], *args, **kwargs
    ) -> List[Union[np.array, None]]:
        inputs = self.sanitize_input(inputs)
        # A null row has no embedding. Send only the other rows to Jina, then put
        # None back in place of each null row.
        present = [i for i, value in enumerate(inputs) if value is not None]
        embeddings: List[Union[np.array, None]] = [None] * len(inputs)
        if present:
            computed = self._compute_source_embeddings([inputs[i] for i in present])
            if len(computed) != len(present):
                raise ValueError(
                    f"{type(self).__name__} returned {len(computed)} embeddings "
                    f"for {len(present)} inputs"
                )
            for i, embedding in zip(present, computed):
                embeddings[i] = embedding
        return embeddings

    def _compute_source_embeddings(self, inputs: List[Any]) -> List[np.array]:
        model_inputs = []
        image_inputs = 0

        def process_input(input, model_inputs, image_inputs):
            if isinstance(input, str):
                if self._is_image_url(input):
                    image_inputs += 1
                    model_inputs.append(self._generate_image_input_dict(input))
                else:
                    model_inputs.append({"text": input})
            elif isinstance(input, list):
                for _input in input:
                    image_inputs = process_input(_input, model_inputs, image_inputs)
            else:
                image_inputs += 1
                model_inputs.append(self._generate_image_input_dict(input))
            return image_inputs

        for input in inputs:
            image_inputs = process_input(input, model_inputs, image_inputs)

        if image_inputs > 0:
            return self._generate_embeddings(model_inputs)
        else:
            return self.generate_text_embeddings(inputs)

    def fetches_input_urls(self) -> bool:
        return self.treat_urls_as_images and self.allow_image_downloads

    def _is_image_url(self, text: str) -> bool:
        return self.treat_urls_as_images and _is_http_url(text)

    def generate_image_embedding(
        self, image: Union[str, bytes, Path, "PIL.Image.Image"]
    ) -> np.ndarray:
        """
        Generate the embedding for a single image

        Parameters
        ----------
        image : Union[str, bytes, PIL.Image.Image]
            The image to embed. If the image is a str, it is treated as a uri.
            If the image is bytes, it is treated as the raw image bytes.
        """
        image_dict = self._generate_image_input_dict(image)
        return self._generate_embeddings(input=[image_dict])[0]

    def generate_text_embeddings(
        self, texts: Union[List[str], np.ndarray], *args, **kwargs
    ) -> List[np.array]:
        return self._generate_embeddings(input=texts)

    def _generate_embeddings(self, input: List, *args, **kwargs) -> List[np.array]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: list[str] or np.ndarray (of str)
            The texts to embed
        """
        resp = self._session.post(
            API_URL, json={"input": input, "model": self.name}
        ).json()
        if "data" not in resp:
            raise RuntimeError(resp["detail"])

        embeddings = resp["data"]

        # Sort resulting embeddings by index
        sorted_embeddings = sorted(embeddings, key=lambda e: e["index"])  # type: ignore

        return [result["embedding"] for result in sorted_embeddings]

    @cached_property
    def _session(self):
        import requests

        if self.api_key is None and os.environ.get("JINA_API_KEY") is None:
            api_key_not_found_help("jina")
        api_key = self.api_key or os.environ.get("JINA_API_KEY")
        session = requests.Session()
        session.headers.update(
            {"Authorization": f"Bearer {api_key}", "Accept-Encoding": "identity"}
        )
        return session

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import os
import io
import base64
from contextlib import closing, nullcontext
from functools import cached_property
from urllib.parse import urlparse
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, List, Union, Optional, Any, Dict

import numpy as np
import pyarrow as pa
from pydantic import Field

from ..util import attempt_import_or_raise
from .base import ImageEmbeddingFunction
from .registry import register
from .utils import (
    IMAGES,
    TEXT,
    _file_uri_to_path,
    _is_float32_coordinate,
    _series_to_list,
    api_key_not_found_help,
)

if TYPE_CHECKING:
    import PIL

API_URL = "https://api.jina.ai/v1/embeddings"
# In seconds. One request can carry a whole write, images included, and it is sent
# again after a timeout, so leave room for a slow upload and a slow response.
REQUEST_TIMEOUT = 300
_PNG_MODES = frozenset({"1", "L", "LA", "P", "RGB", "RGBA", "I;16", "I;16B"})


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


@register("jina", safe_to_restore=True)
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
        ``image_download_max_bytes`` settings. When this function is restored
        from table metadata, URL downloads must be allowed with
        [allow_input_urls][lancedb.embeddings.EmbeddingFunctionRegistry.allow_input_urls].
        It only applies to tables whose stored configuration sets it; to turn
        it on for an existing table, recreate the table with a function created
        with this option.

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

    A request to the Jina API times out after 300 seconds without a connection or
    without new data from the server; there is no limit on the whole call. Timeouts
    are retried like other transient errors, so with the default ``max_retries`` of
    7 a service that accepts requests but never replies can hold a query or a write
    for up to about 43 minutes. Set ``max_retries=0`` to make a single attempt.
    """

    name: str = "jina-clip-v1"
    api_key: Optional[str] = Field(default=None, repr=False)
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
        inputs = _series_to_list(inputs)
        if isinstance(inputs, (str, bytes, Path)):
            inputs = [inputs]
        elif isinstance(inputs, (pa.Array, pa.ChunkedArray)):
            inputs = inputs.to_pylist()
        elif isinstance(inputs, np.ndarray):
            inputs = [inputs.tolist()] if inputs.ndim == 0 else inputs.tolist()
        elif not isinstance(inputs, list):
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
            if isinstance(inputs, PIL_Image.Image):
                inputs = [inputs]
        return inputs

    @staticmethod
    def _encode_pil_image(pil_image: Any) -> Dict[str, str]:
        # PNG supports a fixed set of modes. Keep caller-owned images open and
        # in their original mode.
        if pil_image.mode in _PNG_MODES:
            source = nullcontext(pil_image)
        else:
            if pil_image.mode == "La":
                target_mode = "LA"
            elif pil_image.mode.endswith(("A", "a")):
                target_mode = "RGBA"
            else:
                target_mode = "RGB"
            source = closing(pil_image.convert(target_mode))
        with source as image, io.BytesIO() as buffered:
            image.save(buffered, format="PNG")
            image_bytes = buffered.getvalue()
        return {"image": base64.b64encode(image_bytes).decode("utf-8")}

    def _generate_image_input_dict(
        self, image: Union[str, bytes, "PIL.Image.Image"]
    ) -> Dict:
        if isinstance(image, bytes):
            return {"image": base64.b64encode(image).decode("utf-8")}
        if isinstance(image, (str, Path)):
            parsed = urlparse(image) if isinstance(image, str) else None
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
            if (
                parsed is None
                or not parsed.scheme
                or (os.name == "nt" and len(parsed.scheme) == 1)
            ):
                # A Windows drive letter parses as a one-character scheme
                # ("C:\\img.png" -> scheme="c"), so treat it as a local path.
                with PIL_Image.open(image) as pil_image:
                    return self._encode_pil_image(pil_image)
            if parsed.scheme == "file":
                with PIL_Image.open(_file_uri_to_path(parsed)) as pil_image:
                    return self._encode_pil_image(pil_image)
            if parsed.scheme in ("http", "https"):
                with (
                    io.BytesIO(self._fetch_image_url(str(image))) as buf,
                    PIL_Image.open(buf) as pil_image,
                ):
                    return self._encode_pil_image(pil_image)
            raise NotImplementedError("Only local and http(s) urls are supported")

        PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
        if isinstance(image, PIL_Image.Image):
            return self._encode_pil_image(image)
        raise TypeError(
            f"JinaEmbeddingFunction supports str, Path, bytes or PIL Image"
            f" as query, but {type(image)} is given"
        )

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
        return self._embed_present(inputs, self._compute_source_embeddings)

    def _embed_present(self, inputs, encode):
        # A null row has no embedding. Send only the other rows to Jina, then put
        # None back in place of each null row.
        present = [i for i, value in enumerate(inputs) if value is not None]
        embeddings: List[Union[np.array, None]] = [None] * len(inputs)
        if present:
            computed = encode([inputs[i] for i in present])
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
    ) -> List[Optional[np.array]]:
        return self._embed_present(
            self.sanitize_input(texts), self._generate_embeddings
        )

    def _generate_embeddings(
        self, input: Union[List, np.ndarray], *args, **kwargs
    ) -> List[np.array]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: list[str] or np.ndarray (of str)
            The texts to embed
        """
        if isinstance(input, np.ndarray):
            input = [input.item()] if input.ndim == 0 else input.tolist()
        if len(input) == 0:
            return []

        response = self._session.post(
            API_URL,
            json={"input": input, "model": self.name},
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        try:
            resp = response.json()
        except ValueError as exc:
            raise RuntimeError(
                "Jina API returned a malformed embeddings response"
            ) from exc
        if not isinstance(resp, dict) or not isinstance(resp.get("data"), list):
            detail = resp.get("detail") if isinstance(resp, dict) else None
            if isinstance(detail, str) and detail.strip():
                raise RuntimeError(detail)
            raise RuntimeError("Jina API returned a malformed embeddings response")

        embeddings = {}
        width = None
        for item in resp["data"]:
            if not isinstance(item, dict):
                raise ValueError(
                    "Jina API returned a malformed embedding item: expected dict"
                )
            index = item.get("index")
            if type(index) is not int or not 0 <= index < len(input):
                raise ValueError(f"Jina returned an invalid embedding index: {index!r}")
            if index in embeddings:
                raise ValueError(f"Jina returned a duplicate embedding index: {index}")
            if "embedding" not in item:
                raise ValueError(
                    f"Jina embedding item at index {index} is missing 'embedding'"
                )
            vector = item["embedding"]
            if (
                not isinstance(vector, list)
                or not vector
                or not all(_is_float32_coordinate(value) for value in vector)
            ):
                raise ValueError(f"Jina returned an invalid embedding at index {index}")
            if width is None:
                width = len(vector)
            elif len(vector) != width:
                raise ValueError(
                    f"Jina returned inconsistent dimensions at index {index}: "
                    f"expected {width}, got {len(vector)}"
                )
            embeddings[index] = vector
        if len(embeddings) != len(input):
            raise ValueError(
                f"Jina returned {len(embeddings)} embeddings for {len(input)} inputs"
            )
        return [embeddings[i] for i in range(len(input))]

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name == "api_key":
            self.__dict__.pop("_session", None)

    @cached_property
    def _session(self):
        import requests

        api_key = next(
            (
                k.strip()
                for k in (self.api_key, os.environ.get("JINA_API_KEY"))
                if isinstance(k, str) and k.strip()
            ),
            None,
        )
        if api_key is None:
            api_key_not_found_help("jina")
        session = requests.Session()
        session.headers.update(
            {"Authorization": f"Bearer {api_key}", "Accept-Encoding": "identity"}
        )
        return session

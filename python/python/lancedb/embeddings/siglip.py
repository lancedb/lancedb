# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import concurrent.futures
import io
import os
from typing import TYPE_CHECKING, List, Optional, Tuple, Union
import urllib.parse as urlparse
from urllib.request import url2pathname
import warnings

import numpy as np
import pyarrow as pa
from tqdm import tqdm
from pydantic import Field, PrivateAttr

from ..util import attempt_import_or_raise
from .base import ImageEmbeddingFunction
from .registry import register
from .utils import IMAGES

if TYPE_CHECKING:
    import PIL
    import torch


@register("siglip", safe_to_restore=True)
class SigLipEmbeddings(ImageEmbeddingFunction):
    # Deprecated: prefer CLIP embeddings via `open-clip`.
    model_name: str = "google/siglip-base-patch16-224"
    device: str = "cpu"
    batch_size: int = Field(default=64, gt=0)
    normalize: bool = True

    _model = PrivateAttr()
    _processor = PrivateAttr()
    _tokenizer = PrivateAttr()
    _torch = PrivateAttr()

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        warnings.warn(
            "SigLip embeddings are deprecated. Use CLIP embeddings via the "
            "'open-clip' embedding function instead.",
            DeprecationWarning,
            stacklevel=3,
        )
        transformers = attempt_import_or_raise("transformers")
        self._torch = attempt_import_or_raise("torch")

        self._processor = transformers.AutoProcessor.from_pretrained(self.model_name)
        self._model = transformers.SiglipModel.from_pretrained(self.model_name)
        self._model.to(self.device)
        self._model.eval()
        self._ndims = None

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        return [] if self._uses_default("model_name") else [(self.model_name, None)]

    def ndims(self):
        if self._ndims is None:
            self._ndims = self.generate_text_embeddings("foo").shape[0]
        return self._ndims

    def compute_query_embeddings(
        self, query: Union[str, "PIL.Image.Image"], *args, **kwargs
    ) -> List[np.ndarray]:
        if isinstance(query, str):
            return [self.generate_text_embeddings(query)]
        else:
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
            if isinstance(query, PIL_Image.Image):
                return [self.generate_image_embedding(query)]
            else:
                raise TypeError("SigLIP supports str or PIL Image as query")

    def generate_text_embeddings(self, text: str) -> np.ndarray:
        torch = self._torch
        text_inputs = self._processor(
            text=text,
            return_tensors="pt",
            padding="max_length",
            truncation=True,
            max_length=64,
        ).to(self.device)

        with torch.no_grad():
            return self._feature_vector(self._model.get_text_features(**text_inputs))

    def sanitize_input(self, images: IMAGES) -> Union[List[bytes], np.ndarray]:
        if isinstance(images, (str, bytes)):
            images = [images]
        elif isinstance(images, pa.Array):
            images = images.to_pylist()
        elif isinstance(images, pa.ChunkedArray):
            images = images.combine_chunks().to_pylist()
        return images

    def compute_source_embeddings(
        self, images: IMAGES, *args, **kwargs
    ) -> List[Optional[np.ndarray]]:
        images = self.sanitize_input(images)
        embeddings = []

        for i in range(0, len(images), self.batch_size):
            j = min(i + self.batch_size, len(images))
            batch = images[i:j]
            embeddings.extend(self._parallel_get(batch))
        return embeddings

    def _parallel_get(
        self, images: Union[List[str], List[bytes]]
    ) -> List[Optional[np.ndarray]]:
        with concurrent.futures.ThreadPoolExecutor() as executor:
            # A null row has no embedding; don't try to load it as an image.
            futures = [
                None
                if image is None
                else executor.submit(self.generate_image_embedding, image)
                for image in images
            ]
            return [
                None if f is None else f.result()
                for f in tqdm(futures, desc="SigLIP Embedding")
            ]

    def generate_image_embedding(
        self, image: Union[str, bytes, "PIL.Image.Image"]
    ) -> np.ndarray:
        image = self._to_pil(image)
        image = self._processor(images=image, return_tensors="pt")["pixel_values"]
        return self._encode_and_normalize_image(image)

    def _encode_and_normalize_image(self, image_tensor: "torch.Tensor") -> np.ndarray:
        torch = self._torch
        with torch.no_grad():
            return self._feature_vector(
                self._model.get_image_features(image_tensor.to(self.device))
            )

    def _feature_vector(self, features) -> np.ndarray:
        # Transformers 4 returns a tensor. Transformers 5 returns a model
        # output or a tuple of (last_hidden_state, pooler_output, ...).
        if isinstance(features, tuple):
            features = features[1]
        else:
            features = getattr(features, "pooler_output", features)
        if self.normalize:
            features = features / features.norm(dim=-1, keepdim=True)
        return features.cpu().detach().numpy().squeeze()

    def _to_pil(self, image: Union[str, bytes, "PIL.Image.Image"]):
        PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
        if isinstance(image, PIL_Image.Image):
            return image.convert("RGB") if image.mode != "RGB" else image

        source: Union[str, io.BytesIO]
        if isinstance(image, bytes):
            source = io.BytesIO(image)
        elif isinstance(image, str):
            # On Windows a drive prefix can look like a URI scheme.
            if os.path.splitdrive(image)[0]:
                source = image
            else:
                parsed = urlparse.urlparse(image)
                if not parsed.scheme:
                    source = image
                elif parsed.scheme == "file":
                    source = url2pathname(parsed.path)
                elif parsed.scheme in ("http", "https"):
                    source = io.BytesIO(self._fetch_image_url(image))
                else:
                    raise NotImplementedError(
                        "Only filesystem paths and HTTP(S) URLs are supported"
                    )
        else:
            raise ValueError(f"Unsupported image type: {type(image)}")

        if isinstance(source, io.BytesIO):
            with source, PIL_Image.open(source) as opened:
                return opened.convert("RGB")
        with PIL_Image.open(source) as opened:
            return opened.convert("RGB")

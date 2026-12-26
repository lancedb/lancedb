# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import io
import os
from typing import TYPE_CHECKING, List, Optional, Tuple, Union
import urllib.parse as urlparse
import warnings

import numpy as np
import pyarrow as pa
from pydantic import Field, PrivateAttr

from ..util import attempt_import_or_raise
from .base import ImageEmbeddingFunction
from .registry import register
from .utils import IMAGES, _file_uri_to_path, _outside_float32_range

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
        self._load_backend()

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        if any(
            getattr(copied, name) != getattr(self, name)
            for name in ("model_name", "device")
        ):
            copied._load_backend()
        return copied

    def __setattr__(self, name, value):
        if name not in ("model_name", "device") or not hasattr(self, "_model"):
            super().__setattr__(name, value)
            return
        # Load first, so that a model that does not load changes nothing.
        loaded = self.model_copy(update={name: value})
        super().__setattr__(name, value)
        for attribute in ("_torch", "_processor", "_model", "_ndims"):
            setattr(self, attribute, getattr(loaded, attribute))

    def _load_backend(self) -> None:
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
            vector = self.generate_text_embeddings("foo")
            if vector.ndim != 1 or not vector.size:
                raise ValueError(f"SigLIP returned invalid probe shape {vector.shape}")
            self._ndims = vector.shape[0]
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

    def sanitize_input(
        self, images: Union[IMAGES, os.PathLike, List[os.PathLike], "PIL.Image.Image"]
    ) -> Union[List[bytes], np.ndarray]:
        if isinstance(images, (str, bytes, os.PathLike)):
            images = [images]
        elif isinstance(images, (pa.Array, pa.ChunkedArray)):
            images = images.to_pylist()
        elif not isinstance(images, (list, tuple, np.ndarray)):
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
            if isinstance(images, PIL_Image.Image):
                images = [images]
        return images

    def compute_source_embeddings(
        self,
        images: Union[IMAGES, os.PathLike, List[os.PathLike], "PIL.Image.Image"],
        *args,
        **kwargs,
    ) -> List[Optional[np.ndarray]]:
        return self._embed_images_in_batches(
            images,
            self.generate_image_embedding,
            batch_size=self.batch_size,
            max_retries=0,
            description="SigLIP Embedding",
        )

    def compute_source_embeddings_with_retry(
        self,
        images: Union[IMAGES, os.PathLike, List[os.PathLike], "PIL.Image.Image"],
        *args,
        **kwargs,
    ) -> List[Optional[np.array]]:
        if self._overrides(SigLipEmbeddings, "compute_source_embeddings"):
            return super().compute_source_embeddings_with_retry(images, *args, **kwargs)
        return self._embed_images_in_batches(
            images,
            self.generate_image_embedding,
            batch_size=self.batch_size,
            max_retries=self.max_retries,
            description="SigLIP Embedding",
        )

    def generate_image_embedding(
        self, image: Union[str, bytes, os.PathLike, "PIL.Image.Image"]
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
        vector = features.cpu().detach().numpy()
        if np.ma.is_masked(vector) or vector.dtype.kind not in "iuf":
            raise ValueError("SigLIP returned a non-numeric or masked feature vector")
        if self.normalize:
            vector = self._normalize_features(vector)
        if vector.ndim == 2 and vector.shape[0] == 1:
            vector = vector[0]
        if not np.isfinite(vector).all():
            raise ValueError("SigLIP returned a non-finite feature vector")
        if _outside_float32_range(vector):
            raise ValueError(
                "SigLIP returned a feature vector outside the float32 range"
            )
        return vector

    def _to_pil(self, image: Union[str, bytes, os.PathLike, "PIL.Image.Image"]):
        PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
        if isinstance(image, PIL_Image.Image):
            return image.convert("RGB") if image.mode != "RGB" else image

        source: Union[str, io.BytesIO]
        if isinstance(image, bytes):
            source = io.BytesIO(image)
        elif isinstance(image, os.PathLike):
            source = os.fsdecode(image)
        elif isinstance(image, str):
            # On Windows a drive prefix can look like a URI scheme.
            if os.path.splitdrive(image)[0]:
                source = image
            else:
                parsed = urlparse.urlparse(image)
                if not parsed.scheme:
                    source = image
                elif parsed.scheme == "file":
                    source = _file_uri_to_path(parsed)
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

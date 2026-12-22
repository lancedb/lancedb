# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import io
import os
import urllib.parse as urlparse
from contextlib import nullcontext
from typing import TYPE_CHECKING, List, Optional, Tuple, Union

import numpy as np
import pyarrow as pa
from pydantic import Field, PrivateAttr

from ..util import attempt_import_or_raise
from .base import ImageEmbeddingFunction
from .registry import register
from .utils import IMAGES, _file_uri_to_path

if TYPE_CHECKING:
    import PIL
    import torch


@register("open-clip", safe_to_restore=True)
class OpenClipEmbeddings(ImageEmbeddingFunction):
    """
    An embedding function that uses the OpenClip API
    For multi-modal text-to-image search

    https://github.com/mlfoundations/open_clip
    """

    name: str = "ViT-B-32"
    pretrained: str = "laion2b_s34b_b79k"
    device: str = "cpu"
    batch_size: int = Field(default=64, gt=0)
    normalize: bool = True
    _model = PrivateAttr()
    _preprocess = PrivateAttr()
    _tokenizer = PrivateAttr()

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._load_backend()

    def model_copy(self, *, update=None, deep=False):
        copied = super().model_copy(update=update, deep=deep)
        if any(
            getattr(copied, name) != getattr(self, name)
            for name in ("name", "pretrained", "device")
        ):
            copied._load_backend()
        return copied

    def _load_backend(self) -> None:
        open_clip = attempt_import_or_raise("open_clip", "open-clip")
        model, _, preprocess = open_clip.create_model_and_transforms(
            self.name, pretrained=self.pretrained
        )
        model.to(self.device)
        # open_clip returns the model in training mode, which keeps dropout,
        # stochastic depth and batch norm in their training behaviour.
        model.eval()
        self._model, self._preprocess = model, preprocess
        self._tokenizer = open_clip.get_tokenizer(self.name)
        self._ndims = None

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        # `pretrained` picks the checkpoint, which may be any URL, so it stands
        # in for the revision.
        if self._uses_default("name", "pretrained"):
            return []
        return [(self.name, self.pretrained)]

    def ndims(self):
        if self._ndims is None:
            vector = self.generate_text_embeddings("foo")
            if vector.ndim != 1 or not vector.size:
                raise ValueError(
                    f"OpenCLIP returned invalid probe shape {vector.shape}"
                )
            self._ndims = vector.shape[0]
        return self._ndims

    def compute_query_embeddings(
        self, query: Union[str, os.PathLike[str], "PIL.Image.Image"], *args, **kwargs
    ) -> List[np.ndarray]:
        """
        Compute the embeddings for a given user query

        Parameters
        ----------
        query : Union[str, os.PathLike[str], PIL.Image.Image]
            Strings are text queries. Pass a path object or a PIL image for an
            image query.
        """
        if isinstance(query, str):
            return [self.generate_text_embeddings(query)]
        PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
        if isinstance(query, (os.PathLike, PIL_Image.Image)):
            return [self.generate_image_embedding(query)]
        raise TypeError("OpenCLIP queries must be text, a path object, or a PIL image")

    def generate_text_embeddings(self, text: str) -> np.ndarray:
        torch = attempt_import_or_raise("torch")
        text = self.sanitize_input(text)
        text = self._tokenizer(text)
        with torch.no_grad():
            text_features = self._model.encode_text(text.to(self.device))
            return self._feature_vector(text_features)

    def sanitize_input(
        self, images: Union[IMAGES, os.PathLike[str], "PIL.Image.Image"]
    ) -> Union[List[bytes], np.ndarray]:
        """
        Sanitize the input to the embedding function.
        """
        if isinstance(images, (str, bytes, os.PathLike)):
            images = [images]
        elif isinstance(images, pa.Array):
            images = images.to_pylist()
        elif isinstance(images, pa.ChunkedArray):
            images = images.combine_chunks().to_pylist()
        elif not isinstance(images, (list, np.ndarray)):
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
            if isinstance(images, PIL_Image.Image):
                images = [images]
        return images

    def compute_source_embeddings(
        self,
        images: Union[IMAGES, os.PathLike[str], "PIL.Image.Image"],
        *args,
        **kwargs,
    ) -> List[Optional[np.array]]:
        """
        Get the embeddings for the given images
        """
        return self._embed_images_in_batches(
            images,
            self.generate_image_embedding,
            batch_size=self.batch_size,
            max_retries=0,
        )

    def compute_source_embeddings_with_retry(
        self,
        images: Union[IMAGES, os.PathLike[str], "PIL.Image.Image"],
        *args,
        **kwargs,
    ) -> List[Optional[np.array]]:
        if self._overrides(OpenClipEmbeddings, "compute_source_embeddings"):
            return super().compute_source_embeddings_with_retry(images, *args, **kwargs)
        return self._embed_images_in_batches(
            images,
            self.generate_image_embedding,
            batch_size=self.batch_size,
            max_retries=self.max_retries,
        )

    def generate_image_embedding(
        self, image: Union[str, bytes, os.PathLike[str], "PIL.Image.Image"]
    ) -> np.ndarray:
        """
        Generate the embedding for a single image

        Parameters
        ----------
        image : Union[str, bytes, os.PathLike[str], PIL.Image.Image]
            The image to embed. Accepts a filesystem path, a URI, encoded image
            bytes, or a PIL image.
        """
        torch = attempt_import_or_raise("torch")
        # TODO handle retry and errors for https
        pil_image = self._to_pil(image)
        # Close images opened here while leaving caller-owned PIL images open.
        image_context = nullcontext(pil_image) if pil_image is image else pil_image
        with image_context as opened:
            image_tensor = self._preprocess(opened).unsqueeze(0)
        with torch.no_grad():
            return self._encode_and_normalize_image(image_tensor)

    def _to_pil(self, image: Union[str, bytes, os.PathLike[str], "PIL.Image.Image"]):
        PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
        if isinstance(image, bytes):
            return PIL_Image.open(io.BytesIO(image))
        if isinstance(image, PIL_Image.Image):
            return image
        if isinstance(image, os.PathLike):
            return PIL_Image.open(image)
        if isinstance(image, str):
            # On Windows a drive prefix can look like a URI scheme.
            if os.path.splitdrive(image)[0]:
                return PIL_Image.open(image)
            parsed = urlparse.urlparse(image)
            if not parsed.scheme:
                return PIL_Image.open(image)
            if parsed.scheme == "file":
                return PIL_Image.open(_file_uri_to_path(parsed))
            if parsed.scheme in ("http", "https"):
                return PIL_Image.open(io.BytesIO(self._fetch_image_url(image)))
            raise NotImplementedError(
                "Only filesystem paths and HTTP(S) URLs are supported"
            )
        raise TypeError(
            "OpenCLIP images must be a path, URI, encoded bytes, or a PIL image"
        )

    def _encode_and_normalize_image(self, image_tensor: "torch.Tensor"):
        """
        encode a single image tensor and optionally normalize the output
        """
        image_features = self._model.encode_image(image_tensor.to(self.device))
        return self._feature_vector(image_features)

    def _feature_vector(self, features: "torch.Tensor") -> np.ndarray:
        vector = features.cpu().numpy()
        if self.normalize:
            vector = self._normalize_features(vector)
        if vector.ndim == 2 and vector.shape[0] == 1:
            vector = vector[0]
        if not np.isfinite(vector).all():
            raise ValueError("OpenCLIP returned a non-finite feature vector")
        return vector

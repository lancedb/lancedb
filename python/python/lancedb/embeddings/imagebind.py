# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import os
import threading
from collections import defaultdict
from functools import cached_property
from typing import List, Optional, Union

import numpy as np
from pydantic import ConfigDict

from ..util import attempt_import_or_raise
from .base import EmbeddingFunction
from .registry import register
from .utils import AUDIO, IMAGES, TEXT, _outside_float32_range


@register("imagebind", safe_to_restore=True)
class ImageBindEmbeddings(EmbeddingFunction):
    """
    An embedding function that uses the ImageBind API
    For generating multi-modal embeddings across
    six different modalities: images, text, audio, depth, thermal, and IMU data

    to download package, run :
        `pip install imagebind-packaged==0.1.2`
    """

    name: str = "imagebind_huge"
    device: str = "cpu"
    normalize: bool = False

    model_config = ConfigDict(ignored_types=(cached_property,))

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._ndims = 1024
        self._audio_extensions = (".mp3", ".wav", ".flac", ".ogg", ".aac")
        self._image_extensions = (".jpg", ".jpeg", ".png", ".gif", ".bmp")

    def __setattr__(self, name, value):
        if name == "device" and value != self.device:
            # A load already in progress must finish before we invalidate it.
            with self._model_lock:
                super().__setattr__(name, value)
                self.__dict__.pop("embedding_model", None)
            return
        super().__setattr__(name, value)

    @cached_property
    def _model_lock(self):
        # Python 3.12+ can run this getter concurrently, so share the first lock.
        return self.__dict__.setdefault("_model_lock", threading.Lock())

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), "embedding_model")

    # cached_property would write the model again after releasing the lock.
    @property
    def embedding_model(self):
        """Load the model once per provider, even across concurrent batches."""
        cache = self.__dict__
        with self._model_lock:
            if "embedding_model" not in cache:
                cache["embedding_model"] = self.get_embedding_model()
            return cache["embedding_model"]

    @cached_property
    def _data(self):
        """
        Get the data module from imagebind
        """
        data = attempt_import_or_raise("imagebind.data", "imagebind")
        return data

    @cached_property
    def _ModalityType(self):
        """
        Get the ModalityType from imagebind
        """
        imagebind = attempt_import_or_raise("imagebind", "imagebind")
        return imagebind.imagebind_model.ModalityType

    def ndims(self):
        return self._ndims

    def compute_query_embeddings(
        self, query: Union[IMAGES, AUDIO], *args, **kwargs
    ) -> List[Optional[np.ndarray]]:
        """
        Compute one embedding per query in input order.

        Parameters
        ----------
        query : IMAGES or AUDIO
            A single query or a batch of text, image paths, and audio paths.
            Bytes and path objects must represent a supported image or audio path.
        """
        return self.compute_source_embeddings(query)

    def generate_image_embeddings(self, image: IMAGES) -> np.ndarray:
        torch = attempt_import_or_raise("torch")
        inputs = {
            self._ModalityType.VISION: self._data.load_and_transform_vision_data(
                image, self.device
            )
        }
        with torch.no_grad():
            image_features = self.embedding_model(inputs)[self._ModalityType.VISION]
            if self.normalize:
                image_features /= image_features.norm(dim=-1, keepdim=True)
            return image_features.cpu().numpy().squeeze()

    def generate_audio_embeddings(self, audio: AUDIO) -> np.ndarray:
        torch = attempt_import_or_raise("torch")
        inputs = {
            self._ModalityType.AUDIO: self._data.load_and_transform_audio_data(
                audio, self.device
            )
        }
        with torch.no_grad():
            audio_features = self.embedding_model(inputs)[self._ModalityType.AUDIO]
            if self.normalize:
                audio_features /= audio_features.norm(dim=-1, keepdim=True)
            return audio_features.cpu().numpy().squeeze()

    def generate_text_embeddings(self, text: TEXT) -> np.ndarray:
        torch = attempt_import_or_raise("torch")
        inputs = {
            self._ModalityType.TEXT: self._data.load_and_transform_text(
                text, self.device
            )
        }
        with torch.no_grad():
            text_features = self.embedding_model(inputs)[self._ModalityType.TEXT]
            if self.normalize:
                text_features /= text_features.norm(dim=-1, keepdim=True)
            return text_features.cpu().numpy().squeeze()

    def compute_source_embeddings(
        self, source: Union[IMAGES, AUDIO], *args, **kwargs
    ) -> List[Optional[np.ndarray]]:
        """
        Get the embeddings for the given sourcefield column in the pydantic model.
        Batch inputs by modality and return embeddings in source order.
        Null rows get a null embedding.
        Bytes and path objects must represent a supported image or audio path.
        Raw media content is unsupported.
        """
        source = list(self.sanitize_input(source))
        indices_by_modality: dict[str, list[int]] = defaultdict(list)
        for i, value in enumerate(source):
            if value is None:
                continue
            if isinstance(value, (bytes, os.PathLike)):
                source[i] = os.fsdecode(value)
            lower_value = source[i].lower()
            if lower_value.endswith(self._audio_extensions):
                modality = "audio"
            elif lower_value.endswith(self._image_extensions):
                modality = "image"
            else:
                modality = "text"
            if isinstance(value, (bytes, os.PathLike)) and (
                modality == "text" or "\x00" in source[i]
            ):
                raise ValueError(
                    "ImageBind bytes and path objects must represent a supported "
                    "image or audio path"
                )
            indices_by_modality[modality].append(i)

        embeddings: List[Optional[np.ndarray]] = [None] * len(source)
        for modality, indices in indices_by_modality.items():
            values = [source[i] for i in indices]
            if modality == "audio":
                vectors = self.generate_audio_embeddings(values)
            elif modality == "image":
                vectors = self.generate_image_embeddings(values)
            else:
                vectors = self.generate_text_embeddings(values)
            # The encoder squeezes a single row into one flat vector.
            expected_shape = (len(indices), self.ndims())
            if len(indices) == 1 and vectors.shape == (expected_shape[1],):
                vectors = vectors.reshape(expected_shape)
            if vectors.shape != expected_shape:
                raise ValueError(
                    f"ImageBind returned embedding shape {vectors.shape} for "
                    f"{modality} inputs; expected {expected_shape}"
                )
            if np.ma.is_masked(vectors) or vectors.dtype.kind not in "iuf":
                raise ValueError(
                    "ImageBind returned non-numeric or masked embeddings for "
                    f"{modality} inputs"
                )
            if not np.isfinite(vectors).all():
                raise ValueError(
                    f"ImageBind returned non-finite embeddings for {modality} inputs"
                )
            if _outside_float32_range(vectors):
                raise ValueError(
                    "ImageBind returned embeddings outside the float32 range for "
                    f"{modality} inputs"
                )
            for i, vector in zip(indices, vectors):
                embeddings[i] = vector
        return embeddings

    def sanitize_input(
        self, input: Union[IMAGES, AUDIO]
    ) -> Union[List[bytes], np.ndarray]:
        """
        Sanitize the input to the embedding function.
        """
        if isinstance(input, (bytes, os.PathLike)):
            return [input]
        return super().sanitize_input(input)

    def get_embedding_model(self):
        """
        fetches the imagebind embedding model
        """
        imagebind = attempt_import_or_raise("imagebind", "imagebind")
        model = imagebind.imagebind_model.imagebind_huge(pretrained=True)
        model.eval()
        model.to(self.device)
        return model

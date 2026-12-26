# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import copy
from functools import cached_property
import io
import os
import threading
import urllib.parse as urlparse
from contextlib import nullcontext
from typing import TYPE_CHECKING, List, Optional, Tuple, Union

import numpy as np
import pyarrow as pa
from pydantic import ConfigDict, Field

from ..util import attempt_import_or_raise
from .base import (
    _STRIPPED,
    ImageEmbeddingFunction,
    UntrustedEmbeddingFunction,
    _strip_hardcoded_credentials,
)
from .registry import register
from .utils import IMAGES, _file_uri_to_path, _outside_float32_range

if TYPE_CHECKING:
    import PIL
    import torch


_BACKEND_CONFIG_FIELDS = frozenset({"name", "pretrained", "device"})
_BACKEND_CACHE_ATTRS = ("_model", "_preprocess", "_tokenizer", "_loaded_gen")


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

    model_config = ConfigDict(ignored_types=(cached_property,))

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._load_backend()

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), *_BACKEND_CACHE_ATTRS)

    @cached_property
    def _load_lock(self):
        return self.__dict__.setdefault("_load_lock", threading.Lock())

    @cached_property
    def _cache_lock(self):
        return self.__dict__.setdefault("_cache_lock", threading.Lock())

    def __setattr__(self, name, value):
        trusted_update = (
            name in type(self).model_fields
            and hasattr(self, "_original_args")
            and not isinstance(self, UntrustedEmbeddingFunction)
        )
        runtime_value = value
        if trusted_update:
            sensitive = set(self.sensitive_keys())
            if not (
                name in sensitive
                and isinstance(value, str)
                and not value.startswith("$var:")
            ):
                runtime_value = (
                    type(self)._resolve_variables({name: value}).get(name, value)
                )
        if name in type(self).model_fields:
            type(self).__pydantic_validator__.validate_assignment(
                self, name, runtime_value
            )
        else:
            super().__setattr__(name, runtime_value)
        if trusted_update and name not in set(self.sensitive_keys()):
            sanitized = _strip_hardcoded_credentials(name, value)
            args = copy.deepcopy(self._original_args)
            if sanitized is _STRIPPED:
                args.pop(name, None)
            else:
                args[name] = copy.deepcopy(sanitized)
            super().__setattr__("_original_args", args)
            from .registry import EmbeddingFunctionRegistry

            EmbeddingFunctionRegistry.get_instance()._trust(self)
        if name in _BACKEND_CONFIG_FIELDS:
            with self._cache_lock:
                self.__dict__["_backend_gen"] = self.__dict__.get("_backend_gen", 0) + 1
                for attr in _BACKEND_CACHE_ATTRS:
                    self.__dict__.pop(attr, None)
                self._ndims = None

    def model_copy(self, *, update=None, deep=False):
        backend_changed = bool(
            update and not set(update).isdisjoint(_BACKEND_CONFIG_FIELDS)
        )
        if not deep and not backend_changed:
            cached = {
                attr: self.__dict__[attr]
                for attr in _BACKEND_CACHE_ATTRS
                if attr in self.__dict__
            }
            copied = super().model_copy(update=update, deep=False)
            copied.__dict__.update(cached)
            return copied
        copied = super().model_copy(update=update, deep=deep)
        if backend_changed and any(
            getattr(copied, name) != getattr(self, name)
            for name in _BACKEND_CONFIG_FIELDS
        ):
            copied._load_backend()
        elif any(attr not in copied.__dict__ for attr in _BACKEND_CACHE_ATTRS):
            copied._ndims = None
        return copied

    def _has_cached_backend(self, gen: int) -> bool:
        loaded_gen = self.__dict__.get("_loaded_gen")
        if loaded_gen is not None:
            return (
                loaded_gen == gen
                and self.__dict__.get("_model") is not None
                and self.__dict__.get("_preprocess") is not None
                and self.__dict__.get("_tokenizer") is not None
            )
        # Allow partial fixtures wired manually via model_construct().
        return any(
            self.__dict__.get(attr) is not None
            for attr in ("_model", "_preprocess", "_tokenizer")
        )

    def _ensure_backend_snapshot(
        self,
    ) -> Tuple[object, object, object, str, bool]:
        with self._cache_lock:
            gen = self.__dict__.get("_backend_gen", 0)
            if self._has_cached_backend(gen):
                return (
                    self.__dict__.get("_model"),
                    self.__dict__.get("_preprocess"),
                    self.__dict__.get("_tokenizer"),
                    self.device,
                    self.normalize,
                )
        return self._load_backend_snapshot()

    def _ensure_backend(self) -> Tuple[object, object, object]:
        model, preprocess, tokenizer, _, _ = self._ensure_backend_snapshot()
        return model, preprocess, tokenizer

    @property
    def _model(self):
        return self.__dict__.get("_model")

    @_model.setter
    def _model(self, value) -> None:
        self.__dict__["_model"] = value

    @property
    def _preprocess(self):
        return self.__dict__.get("_preprocess")

    @_preprocess.setter
    def _preprocess(self, value) -> None:
        self.__dict__["_preprocess"] = value

    @property
    def _tokenizer(self):
        return self.__dict__.get("_tokenizer")

    @_tokenizer.setter
    def _tokenizer(self, value) -> None:
        self.__dict__["_tokenizer"] = value

    def _load_backend(self) -> Tuple[object, object, object]:
        model, preprocess, tokenizer, _, _ = self._load_backend_snapshot()
        return model, preprocess, tokenizer

    def _load_backend_snapshot(
        self,
    ) -> Tuple[object, object, object, str, bool]:
        open_clip = attempt_import_or_raise("open_clip", "open-clip")
        with self._load_lock:
            while True:
                with self._cache_lock:
                    gen = self.__dict__.get("_backend_gen", 0)
                    if self._has_cached_backend(gen):
                        return (
                            self.__dict__.get("_model"),
                            self.__dict__.get("_preprocess"),
                            self.__dict__.get("_tokenizer"),
                            self.device,
                            self.normalize,
                        )
                    name = self.name
                    pretrained = self.pretrained
                    device = self.device
                    self._ndims = None

                model, _, preprocess = open_clip.create_model_and_transforms(
                    name, pretrained=pretrained
                )
                model.to(device)
                # open_clip returns the model in training mode, which keeps dropout,
                # stochastic depth and batch norm in their training behaviour.
                model.eval()
                tokenizer = open_clip.get_tokenizer(name)

                with self._cache_lock:
                    if self.__dict__.get("_backend_gen", 0) != gen:
                        continue
                    self.__dict__["_model"] = model
                    self.__dict__["_preprocess"] = preprocess
                    self.__dict__["_tokenizer"] = tokenizer
                    self.__dict__["_loaded_gen"] = gen
                    return model, preprocess, tokenizer, device, self.normalize

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        # `pretrained` picks the checkpoint, which may be any URL, so it stands
        # in for the revision.
        if self._uses_default("name", "pretrained"):
            return []
        return [(self.name, self.pretrained)]

    def ndims(self):
        while True:
            with self._cache_lock:
                if self._ndims is not None:
                    return self._ndims
                probe_gen = self.__dict__.get("_backend_gen", 0)
            vector = self.generate_text_embeddings("foo")
            if vector.ndim != 1 or not vector.size:
                raise ValueError(
                    f"OpenCLIP returned invalid probe shape {vector.shape}"
                )
            dim = vector.shape[0]
            with self._cache_lock:
                if self._ndims is not None:
                    return self._ndims
                if self.__dict__.get("_backend_gen", 0) == probe_gen:
                    self._ndims = dim
                    return dim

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
        model, _, tokenizer, device, normalize = self._ensure_backend_snapshot()
        torch = attempt_import_or_raise("torch")
        text = self.sanitize_input(text)
        text = tokenizer(text)
        with torch.no_grad():
            text_features = model.encode_text(text.to(device))
            return self._feature_vector(text_features, normalize=normalize)

    def sanitize_input(
        self, images: Union[IMAGES, os.PathLike[str], "PIL.Image.Image"]
    ) -> Union[List[bytes], np.ndarray]:
        """
        Sanitize the input to the embedding function.
        """
        if isinstance(images, (str, bytes, os.PathLike)):
            images = [images]
        elif isinstance(images, (pa.Array, pa.ChunkedArray)):
            images = images.to_pylist()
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
        model, preprocess, _, device, normalize = self._ensure_backend_snapshot()
        torch = attempt_import_or_raise("torch")
        # TODO handle retry and errors for https
        pil_image = self._to_pil(image)
        # Close images opened here while leaving caller-owned PIL images open.
        image_context = nullcontext(pil_image) if pil_image is image else pil_image
        with image_context as opened:
            image_tensor = preprocess(opened).unsqueeze(0)
        with torch.no_grad():
            if not getattr(
                self._encode_and_normalize_image,
                "_is_default_open_clip_encode",
                False,
            ):
                return self._encode_and_normalize_image(image_tensor)
            image_features = model.encode_image(image_tensor.to(device))
            return self._feature_vector(image_features, normalize=normalize)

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

    _encode_and_normalize_image._is_default_open_clip_encode = True

    def _feature_vector(
        self, features: "torch.Tensor", *, normalize: Optional[bool] = None
    ) -> np.ndarray:
        vector = features.cpu().numpy()
        if np.ma.is_masked(vector) or vector.dtype.kind not in "iuf":
            raise ValueError("OpenCLIP returned a non-numeric or masked feature vector")
        if self.normalize if normalize is None else normalize:
            vector = self._normalize_features(vector)
        if vector.ndim == 2 and vector.shape[0] == 1:
            vector = vector[0]
        if not np.isfinite(vector).all():
            raise ValueError("OpenCLIP returned a non-finite feature vector")
        if _outside_float32_range(vector):
            raise ValueError(
                "OpenCLIP returned a feature vector outside the float32 range"
            )
        return vector

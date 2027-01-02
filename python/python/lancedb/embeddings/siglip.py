# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import copy
from functools import cached_property
import io
import os
import threading
from typing import TYPE_CHECKING, List, Optional, Tuple, Union
import urllib.parse as urlparse
import warnings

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


_BACKEND_CONFIG_FIELDS = frozenset({"model_name", "device"})
_BACKEND_CACHE_ATTRS = ("_model", "_processor", "_torch", "_loaded_gen")


@register("siglip", safe_to_restore=True)
class SigLipEmbeddings(ImageEmbeddingFunction):
    # Deprecated: prefer CLIP embeddings via `open-clip`.
    model_name: str = "google/siglip-base-patch16-224"
    device: str = "cpu"
    batch_size: int = Field(default=64, gt=0)
    normalize: bool = True

    model_config = ConfigDict(ignored_types=(cached_property,))

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        warnings.warn(
            "SigLip embeddings are deprecated. Use CLIP embeddings via the "
            "'open-clip' embedding function instead.",
            DeprecationWarning,
            stacklevel=3,
        )
        self._load_backend()

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), *_BACKEND_CACHE_ATTRS)

    @cached_property
    def _load_lock(self):
        return self.__dict__.setdefault("_load_lock", threading.Lock())

    @cached_property
    def _cache_lock(self):
        return self.__dict__.setdefault("_cache_lock", threading.RLock())

    def __setattr__(self, name, value):
        if name not in type(self).model_fields:
            return super().__setattr__(name, value)

        runtime_value = value
        publish_metadata = False
        sanitized = _STRIPPED
        if hasattr(self, "_original_args") and not isinstance(
            self, UntrustedEmbeddingFunction
        ):
            sensitive = name in self.sensitive_keys()
            if not (
                sensitive and isinstance(value, str) and not value.startswith("$var:")
            ):
                runtime_value = (
                    type(self)._resolve_variables({name: value}).get(name, value)
                )
            if not sensitive:
                publish_metadata = True
                sanitized = _strip_hardcoded_credentials(name, value)
                if sanitized is not _STRIPPED:
                    sanitized = copy.deepcopy(sanitized)

        # Publish the field, its serialized value and cache invalidation together.
        with self._cache_lock:
            type(self).__pydantic_validator__.validate_assignment(
                self, name, runtime_value
            )
            if publish_metadata:
                args = self._original_args.copy()
                if sanitized is _STRIPPED:
                    args.pop(name, None)
                else:
                    args[name] = sanitized
                super().__setattr__("_original_args", args)
            if name in _BACKEND_CONFIG_FIELDS:
                self.__dict__["_backend_gen"] = self.__dict__.get("_backend_gen", 0) + 1
                for attr in _BACKEND_CACHE_ATTRS:
                    self.__dict__.pop(attr, None)
                self._ndims = None
            if publish_metadata:
                from .registry import EmbeddingFunctionRegistry

                EmbeddingFunctionRegistry.get_instance()._trust(self)

    def __copy__(self):
        with self._cache_lock:
            snapshot = super().__copy__()
        snapshot.__dict__.pop("_load_lock", None)
        snapshot.__dict__.pop("_cache_lock", None)
        return snapshot

    def __getstate__(self):
        with self._cache_lock:
            return super().__getstate__()

    def __deepcopy__(self, memo=None):
        with self._cache_lock:
            return super().__deepcopy__(memo)

    def model_copy(self, *, update=None, deep=False):
        # Take one snapshot before copying metadata or loading another model.
        source = self.__copy__()
        backend_changed = bool(
            update and not set(update).isdisjoint(_BACKEND_CONFIG_FIELDS)
        )
        if not deep and not backend_changed:
            cached = {
                attr: source.__dict__[attr]
                for attr in _BACKEND_CACHE_ATTRS
                if attr in source.__dict__
            }
            copied = super(SigLipEmbeddings, source).model_copy(
                update=update, deep=False
            )
            copied.__dict__.update(cached)
            return copied
        copied = super(SigLipEmbeddings, source).model_copy(update=update, deep=deep)
        if backend_changed and any(
            getattr(copied, name) != getattr(source, name)
            for name in _BACKEND_CONFIG_FIELDS
        ):
            copied._load_backend()
        elif any(attr not in copied.__dict__ for attr in _BACKEND_CACHE_ATTRS):
            copied._ndims = None
        return copied

    def _ensure_backend_snapshot(
        self,
    ) -> Tuple[object, object, object, str, bool]:
        with self._cache_lock:
            gen = self.__dict__.get("_backend_gen", 0)
            model = self.__dict__.get("_model")
            processor = self.__dict__.get("_processor")
            torch = self.__dict__.get("_torch")
            if (
                model is not None
                and processor is not None
                and torch is not None
                and self.__dict__.get("_loaded_gen") == gen
            ):
                return model, processor, torch, self.device, self.normalize
        return self._load_backend_snapshot()

    def _ensure_backend(self) -> Tuple[object, object, object]:
        model, processor, torch, _, _ = self._ensure_backend_snapshot()
        return model, processor, torch

    @property
    def _model(self):
        return self.__dict__.get("_model")

    @_model.setter
    def _model(self, value) -> None:
        self.__dict__["_model"] = value

    @property
    def _processor(self):
        return self.__dict__.get("_processor")

    @_processor.setter
    def _processor(self, value) -> None:
        self.__dict__["_processor"] = value

    @property
    def _torch(self):
        return self.__dict__.get("_torch")

    @_torch.setter
    def _torch(self, value) -> None:
        self.__dict__["_torch"] = value

    def _load_backend(self) -> Tuple[object, object, object]:
        model, processor, torch, _, _ = self._load_backend_snapshot()
        return model, processor, torch

    def _load_backend_snapshot(
        self,
    ) -> Tuple[object, object, object, str, bool]:
        transformers = attempt_import_or_raise("transformers")
        torch = attempt_import_or_raise("torch")
        with self._load_lock:
            while True:
                with self._cache_lock:
                    gen = self.__dict__.get("_backend_gen", 0)
                    model = self.__dict__.get("_model")
                    processor = self.__dict__.get("_processor")
                    cached_torch = self.__dict__.get("_torch")
                    if (
                        model is not None
                        and processor is not None
                        and cached_torch is not None
                        and self.__dict__.get("_loaded_gen") == gen
                    ):
                        return (
                            model,
                            processor,
                            cached_torch,
                            self.device,
                            self.normalize,
                        )
                    model_name = self.model_name
                    device = self.device
                    self._ndims = None

                processor = transformers.AutoProcessor.from_pretrained(model_name)
                model = transformers.SiglipModel.from_pretrained(model_name)
                model.to(device)
                model.eval()

                with self._cache_lock:
                    if self.__dict__.get("_backend_gen", 0) != gen:
                        continue
                    self.__dict__["_torch"] = torch
                    self.__dict__["_processor"] = processor
                    self.__dict__["_model"] = model
                    self.__dict__["_loaded_gen"] = gen
                    return model, processor, torch, device, self.normalize

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        return [] if self._uses_default("model_name") else [(self.model_name, None)]

    def ndims(self):
        while True:
            with self._cache_lock:
                cached = getattr(self, "_ndims", None)
                if cached is not None:
                    return cached
                probe_gen = self.__dict__.get("_backend_gen", 0)
            vector = self.generate_text_embeddings("foo")
            if vector.ndim != 1 or not vector.size:
                raise ValueError(f"SigLIP returned invalid probe shape {vector.shape}")
            dim = vector.shape[0]
            with self._cache_lock:
                cached = getattr(self, "_ndims", None)
                if cached is not None:
                    return cached
                if self.__dict__.get("_backend_gen", 0) == probe_gen:
                    self._ndims = dim
                    return dim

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
        model, processor, torch, device, normalize = self._ensure_backend_snapshot()
        text_inputs = processor(
            text=text,
            return_tensors="pt",
            padding="max_length",
            truncation=True,
            max_length=64,
        ).to(device)

        with torch.no_grad():
            features = model.get_text_features(**text_inputs)
            if not getattr(
                self._feature_vector, "_is_default_siglip_feature_vector", False
            ):
                return self._feature_vector(features)
            return self._extract_feature_vector(features, normalize=normalize)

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
        model, processor, torch, device, normalize = self._ensure_backend_snapshot()
        image = self._to_pil(image)
        image = processor(images=image, return_tensors="pt")["pixel_values"]
        if not getattr(
            self._encode_and_normalize_image, "_is_default_siglip_encode", False
        ):
            return self._encode_and_normalize_image(image)
        with torch.no_grad():
            features = model.get_image_features(image.to(device))
            if not getattr(
                self._feature_vector, "_is_default_siglip_feature_vector", False
            ):
                return self._feature_vector(features)
            return self._extract_feature_vector(features, normalize=normalize)

    def _encode_and_normalize_image(self, image_tensor: "torch.Tensor") -> np.ndarray:
        torch = self._torch
        with torch.no_grad():
            return self._feature_vector(
                self._model.get_image_features(image_tensor.to(self.device))
            )

    _encode_and_normalize_image._is_default_siglip_encode = True

    def _feature_vector(self, features) -> np.ndarray:
        return self._extract_feature_vector(features, normalize=self.normalize)

    _feature_vector._is_default_siglip_feature_vector = True

    def _extract_feature_vector(self, features, *, normalize: bool) -> np.ndarray:
        # Transformers 4 returns a tensor. Transformers 5 returns a model
        # output or a tuple of (last_hidden_state, pooler_output, ...).
        if isinstance(features, tuple):
            features = features[1]
        else:
            features = getattr(features, "pooler_output", features)
        vector = features.cpu().detach().numpy()
        if np.ma.is_masked(vector) or vector.dtype.kind not in "iuf":
            raise ValueError("SigLIP returned a non-numeric or masked feature vector")
        if normalize:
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

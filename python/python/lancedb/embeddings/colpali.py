# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import copy
from functools import lru_cache
from logging import warning
from os import PathLike
from typing import Literal, List, Union, Optional, Any, Callable, Tuple
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import url2pathname
import numpy as np
import io
import os
import threading
import warnings
from pydantic import Field, PrivateAttr

from ..util import attempt_import_or_raise
from .base import _STRIPPED, ImageEmbeddingFunction, _strip_hardcoded_credentials
from .registry import register
from .utils import (
    TEXT,
    IMAGES,
    _ImageDownloadError,
    _series_to_list,
    is_flash_attn_2_available,
)

_FLASH_ATTN_2_DTYPES = frozenset({"float16", "bfloat16"})
_BACKEND_CONFIG_FIELDS = frozenset(
    {
        "model_name",
        "device",
        "dtype",
        "use_token_pooling",
        "pooling_strategy",
        "pooling_func",
        "quantization_config",
        "offload_folder",
    }
)


def _supports_flash_attn_2(device: str, dtype: str) -> bool:
    if dtype not in _FLASH_ATTN_2_DTYPES:
        return False
    if device == "cuda":
        return True
    if device.startswith("cuda:"):
        index = device[5:]
        return index == "0" or (
            index.isascii() and index.isdigit() and not index.startswith("0")
        )
    return False


class _BackendLock:
    """A lock that is copied and pickled as a new, unlocked one."""

    def __init__(self):
        self._lock = threading.Lock()

    def __enter__(self):
        self._lock.acquire()

    def __exit__(self, *exc_info):
        self._lock.release()

    def __reduce__(self):
        return _BackendLock, ()


@register("colpali", safe_to_restore=True)
class ColPaliEmbeddings(ImageEmbeddingFunction):
    """
    An embedding function that uses the ColPali engine for
    multimodal multi-vector embeddings.

    This embedding function supports ColPali models, producing multivector outputs
    for both text and image inputs.

    Settings can be changed on an existing function by assigning to them. Declared
    field types and limits are validated on assignment. The backend settings
    (`model_name`, `device`, `dtype`, `quantization_config`, `offload_folder`,
    `use_token_pooling`, `pooling_strategy` and `pooling_func`) are loaded lazily:
    the next embedding or `ndims()` call reloads the backend once, however many of
    them changed, and raises an error if the new configuration cannot be loaded.
    `batch_size` and `pool_factor` take effect on the next embedding call without a
    reload.

    Parameters
    ----------
    model_name : str
        The name of the model to use (e.g., "Metric-AI/ColQwen2.5-3b-multilingual-v1.0")
        Supports models based on these engines:
        - ColPali: "vidore/colpali-v1.3" and others
        - ColQwen2.5: "Metric-AI/ColQwen2.5-3b-multilingual-v1.0" and others
        - ColQwen2: "vidore/colqwen2-v1.0" and others
        - ColSmol: "vidore/colSmol-256M" and others

    device : str
        The device for inference (default "auto").
    dtype : str
        Data type for model weights: "float16", "float32", "float64" or
        "bfloat16" (default).
    use_token_pooling : bool
        DEPRECATED. Whether to use token pooling. Use `pooling_strategy` instead.
    pooling_strategy : str, optional
        The token pooling strategy for image embeddings, by default
        "hierarchical". Query embeddings are not pooled.
        - "hierarchical": Progressively pools tokens to reduce sequence length.
        - "lambda": A simpler pooling that uses a custom `pooling_func`.
    pooling_func : typing.Callable, optional
        A function to use for pooling when `pooling_strategy` is "lambda".
    pool_factor : int
        Positive reduction factor for hierarchical token pooling (default 2).
    quantization_config : Optional[BitsAndBytesConfig]
        Quantization configuration for the model. (default None, bitsandbytes needed)
    batch_size : int
        Batch size for processing inputs (default 2).
    offload_folder : str, optional
        Folder to offload model weights if using CPU offloading (default None). This is
        useful for large models that do not fit in memory.
    """

    model_name: str = "Metric-AI/ColQwen2.5-3b-multilingual-v1.0"
    device: str = "auto"
    dtype: Literal["float16", "float32", "float64", "bfloat16"] = "bfloat16"
    use_token_pooling: bool = True
    pooling_strategy: Optional[str] = "hierarchical"
    pooling_func: Optional[Any] = None
    pool_factor: int = Field(default=2, gt=0)
    quantization_config: Optional[Any] = None
    batch_size: int = Field(default=2, gt=0)
    offload_folder: Optional[str] = None

    _model = None
    _processor = None
    _token_pooler = None
    _vector_dim = None
    _configured_pooling_strategy = None
    # A private attribute, since `__eq__` compares everything in `__dict__`.
    _backend_lock: _BackendLock = PrivateAttr(default_factory=_BackendLock)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._configured_pooling_strategy = self.pooling_strategy
        self._initialize_backend()

    def __setattr__(self, name, value):
        if name not in type(self).model_fields:
            super().__setattr__(name, value)
            return
        created = hasattr(self, "_original_args")
        sensitive = name in self.sensitive_keys()
        runtime_value = value
        if created and not (
            sensitive and isinstance(value, str) and not value.startswith("$var:")
        ):
            runtime_value = (
                type(self)._resolve_variables({name: value}).get(name, value)
            )
        with self._backend_lock:
            type(self).__pydantic_validator__.validate_assignment(
                self, name, runtime_value
            )
            if name == "pooling_strategy":
                self._configured_pooling_strategy = self.pooling_strategy
            if name in _BACKEND_CONFIG_FIELDS:
                # Reload on next use, once for several changes.
                self._model = None
                self._vector_dim = None
            if created and not sensitive:
                args = copy.deepcopy(self._original_args)
                sanitized = _strip_hardcoded_credentials(name, value)
                if sanitized is _STRIPPED:
                    args.pop(name, None)
                else:
                    args[name] = copy.deepcopy(sanitized)
                self._original_args = args
                from .registry import EmbeddingFunctionRegistry

                EmbeddingFunctionRegistry.get_instance()._trust(self)

    def model_copy(self, *, update=None, deep=False):
        if not update or _BACKEND_CONFIG_FIELDS.isdisjoint(update):
            return super().model_copy(update=update, deep=deep)

        source = self
        if deep:
            if self.use_token_pooling and all(
                key not in {"pooling_func", "quantization_config"}
                and getattr(self, key) == update[key]
                for key in _BACKEND_CONFIG_FIELDS.intersection(update)
            ):
                return super().model_copy(update=update, deep=True)
            # Avoid deep-copying weights that the new backend will replace.
            source = self.__copy__()
            source._model = source._processor = source._token_pooler = None
        copied = super(ColPaliEmbeddings, source).model_copy(update=update, deep=deep)
        if "pooling_strategy" in update:
            copied._configured_pooling_strategy = copied.pooling_strategy
        copied._initialize_backend(use_cache=not deep)
        return copied

    def _initialize_backend(self, *, use_cache=True):
        torch = attempt_import_or_raise("torch", "torch")

        # Disabling pooling temporarily masks the requested strategy.
        pooling_strategy = self._configured_pooling_strategy
        if not self.use_token_pooling:
            warnings.warn(
                "use_token_pooling is deprecated, use pooling_strategy=None instead",
                DeprecationWarning,
                stacklevel=2,
            )
            pooling_strategy = None
        if self.pooling_strategy != pooling_strategy:
            # Not a user change, so keep the backend and table metadata.
            super().__setattr__("pooling_strategy", pooling_strategy)

        if self.pooling_strategy not in (None, "hierarchical", "lambda"):
            raise ValueError(
                "pooling_strategy must be 'hierarchical', 'lambda' or None"
            )
        if self.pooling_strategy == "lambda" and not callable(self.pooling_func):
            raise ValueError(
                "pooling_func must be callable when pooling_strategy is 'lambda'"
            )

        device = self.device
        if device == "auto":
            if torch.cuda.is_available():
                device = "cuda"
            elif torch.backends.mps.is_available():
                device = "mps"
            else:
                device = "cpu"

        dtype = self.dtype
        if device == "mps" and dtype == "bfloat16":
            dtype = "float32"  # Avoid NaNs on MPS

        load_model = self._load_model
        # Mutable pooling callables and BitsAndBytesConfig cannot always
        # serve as lru_cache keys.
        try:
            hash(self.pooling_func)
        except TypeError:
            load_model = self._load_model.__wrapped__
        if not use_cache or self.quantization_config is not None:
            load_model = self._load_model.__wrapped__

        (
            self._model,
            self._processor,
            self._token_pooler,
        ) = load_model(
            self.model_name,
            dtype,
            device,
            self.pooling_strategy,
            self.pooling_func,
            self.quantization_config,
            self.offload_folder,
        )
        self._vector_dim = None

    def _loaded_snapshot(self) -> "ColPaliEmbeddings":
        """
        Return a shallow copy with a loaded backend, reloading it if the settings
        changed, so one call never mixes the settings of two backends.
        """
        with self._backend_lock:
            if self._model is None:
                self._initialize_backend()
            return self.__copy__()

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        return [] if self._uses_default("model_name") else [(self.model_name, None)]

    @staticmethod
    @lru_cache(maxsize=1)
    def _load_model(
        model_name: str,
        dtype: str,
        device: str,
        pooling_strategy: Optional[str],
        pooling_func: Optional[Callable],
        quantization_config: Optional[Any],
        offload_folder: Optional[str] = None,
    ):
        """
        Initialize and cache the ColPali model, processor, and token pooler.
        """
        if device.startswith("mps"):
            # warn some torch ops in late interaction architecture result in nans on mps
            warning(
                "MPS device detected. Some operations may result in NaNs. "
                "If you encounter issues, consider using 'cpu' or 'cuda' devices."
            )
        torch = attempt_import_or_raise("torch", "torch")
        transformers = attempt_import_or_raise("transformers", "transformers")
        colpali_engine = attempt_import_or_raise("colpali_engine", "colpali_engine")
        from colpali_engine.compression.token_pooling import (
            HierarchicalTokenPooler,
            LambdaTokenPooler,
        )

        if quantization_config is not None:
            if not isinstance(quantization_config, transformers.BitsAndBytesConfig):
                raise ValueError("quantization_config must be a BitsAndBytesConfig")

        if dtype == "bfloat16":
            torch_dtype = torch.bfloat16
        elif dtype == "float16":
            torch_dtype = torch.float16
        elif dtype == "float64":
            torch_dtype = torch.float64
        else:
            torch_dtype = torch.float32

        model_class, processor_class = None, None
        model_name_lower = model_name.lower()
        if "colqwen2.5" in model_name_lower:
            model_class = colpali_engine.models.ColQwen2_5
            processor_class = colpali_engine.models.ColQwen2_5_Processor
        elif "colsmol" in model_name_lower or "colidefics3" in model_name_lower:
            model_class = colpali_engine.models.ColIdefics3
            processor_class = colpali_engine.models.ColIdefics3Processor
        elif "colqwen" in model_name_lower:
            model_class = colpali_engine.models.ColQwen2
            processor_class = colpali_engine.models.ColQwen2Processor
        elif "colpali" in model_name_lower:
            model_class = colpali_engine.models.ColPali
            processor_class = colpali_engine.models.ColPaliProcessor

        if model_class is None:
            raise ValueError(f"Unsupported model: {model_name}")

        model_kwargs = {}
        if quantization_config is not None:
            # Place quantized weights while loading; casting them afterwards
            # is not supported by Transformers' bitsandbytes integration.
            model_kwargs["device_map"] = {"": device}
        if offload_folder is not None:
            model_kwargs["offload_folder"] = offload_folder

        attn_implementation = (
            "flash_attention_2"
            if _supports_flash_attn_2(device, dtype) and is_flash_attn_2_available()
            else None
        )

        model = model_class.from_pretrained(
            model_name,
            torch_dtype=torch_dtype,
            quantization_config=quantization_config
            if quantization_config is not None
            else None,
            attn_implementation=attn_implementation,
            low_cpu_mem_usage=True,
            **model_kwargs,
        ).eval()
        if quantization_config is None:
            model = model.to(device)
            model = model.to(torch_dtype)  # Force cast after moving to device
        processor = processor_class.from_pretrained(model_name)

        token_pooler = None
        if pooling_strategy == "hierarchical":
            token_pooler = HierarchicalTokenPooler()
        elif pooling_strategy == "lambda":
            token_pooler = LambdaTokenPooler(pool_func=pooling_func)

        return model, processor, token_pooler

    def ndims(self):
        """
        Return the dimension of a vector in the multivector output (e.g., 128).
        """
        torch = attempt_import_or_raise("torch", "torch")
        backend = self._loaded_snapshot()
        if backend._vector_dim is None:
            dummy_query = "test"
            batch_queries = backend._processor.process_queries([dummy_query]).to(
                backend._model.device
            )
            with torch.no_grad():
                query_embeddings = backend._model(**batch_queries)

            backend._vector_dim = query_embeddings[0].shape[-1]
            with self._backend_lock:
                if self._model is backend._model:
                    self._vector_dim = backend._vector_dim
        return backend._vector_dim

    def _process_embeddings(self, embeddings, attention_mask, pool=False):
        """
        Format model embeddings into List[List[float]], keeping only the rows
        of each input's own tokens, not the batch padding. Use token pooling
        if `pool` is set and pooling is enabled.
        """
        torch = attempt_import_or_raise("torch", "torch")
        if len(embeddings) != len(attention_mask):
            raise ValueError(
                f"ColPali returned {len(embeddings)} embeddings for "
                f"{len(attention_mask)} attention masks"
            )
        width = embeddings[0].shape[-1] if len(embeddings) else None
        mask = attention_mask.bool()
        embeddings = [item[item_mask] for item, item_mask in zip(embeddings, mask)]
        if pool and self.pooling_strategy and self._token_pooler is not None:
            if self.pooling_strategy == "hierarchical":
                embeddings = self._token_pooler.pool_embeddings(
                    embeddings, pool_factor=self.pool_factor
                )
            elif self.pooling_strategy == "lambda":
                embeddings = self._token_pooler.pool_embeddings(embeddings)

        dtype = np.float64 if self.dtype == "float64" else np.float32
        result = []
        for item in embeddings:
            if len(item.shape) != 2 or item.shape[-1] != width:
                raise ValueError(
                    f"ColPali token shape {item.shape}, expected (tokens, {width})"
                )
            item = item.detach().cpu()
            if item.dtype == torch.bfloat16:
                item = item.to(torch.float32)
            with np.errstate(over="ignore"):
                tokens = item.numpy().astype(dtype, copy=False)
            if not np.isfinite(tokens).all():
                raise ValueError("ColPali returned non-finite token embeddings")
            result.append(tokens.tolist())
        return result

    def _check_batch_size(self, embeddings, expected):
        if len(embeddings) != expected:
            raise ValueError(
                f"{type(self).__name__} returned {len(embeddings)} embeddings "
                f"for {expected} inputs"
            )

    def generate_text_embeddings(self, text: TEXT) -> List[List[List[float]]]:
        """
        Generate embeddings for text input.
        """
        torch = attempt_import_or_raise("torch", "torch")
        text = _series_to_list(self.sanitize_input(text))
        backend = self._loaded_snapshot()
        all_embeddings = []

        for i in range(0, len(text), backend.batch_size):
            batch_text = text[i : i + backend.batch_size]
            batch_queries = backend._processor.process_queries(batch_text).to(
                backend._model.device
            )
            with torch.no_grad():
                query_embeddings = backend._model(**batch_queries)
            query_embeddings = torch.nan_to_num(query_embeddings)
            vectors = backend._process_embeddings(
                query_embeddings, batch_queries["attention_mask"]
            )
            self._check_batch_size(vectors, len(batch_text))
            all_embeddings.extend(vectors)
        return all_embeddings

    def sanitize_input(self, images: Union[IMAGES, PathLike, List[PathLike]]):
        if isinstance(images, (bytes, PathLike)):
            return [images]
        images = super().sanitize_input(images)
        if not isinstance(images, (list, tuple, np.ndarray)):
            PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
            if isinstance(images, PIL_Image.Image):
                return [images]
        return images

    def _prepare_images(self, images: Union[IMAGES, PathLike, List[PathLike]]) -> List:
        """
        Convert image inputs to PIL Images.
        """
        PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
        images = self.sanitize_input(images)
        pil_images = []
        try:
            for image in images:
                if isinstance(image, PathLike):
                    with PIL_Image.open(image) as im:
                        pil_images.append(im.copy())
                elif isinstance(image, str):
                    parsed = urlparse(image)
                    if parsed.scheme in ("http", "https"):
                        image_bytes = self._fetch_image_url(image)
                        with (
                            io.BytesIO(image_bytes) as stream,
                            PIL_Image.open(stream) as im,
                        ):
                            pil_images.append(im.copy())
                    else:
                        path = image
                        if parsed.scheme == "file":
                            uri_path = parsed.path
                            if parsed.netloc and parsed.netloc.lower() != "localhost":
                                if os.name != "nt":
                                    raise ValueError(
                                        "file URI authority must be localhost on POSIX"
                                    )
                                uri_path = f"//{parsed.netloc}{uri_path}"
                            path = url2pathname(uri_path)
                        with PIL_Image.open(path) as im:
                            pil_images.append(im.copy())
                elif isinstance(image, bytes):
                    with io.BytesIO(image) as stream, PIL_Image.open(stream) as im:
                        pil_images.append(im.copy())
                else:
                    # Assume it's a PIL Image; will raise if invalid
                    pil_images.append(image)
        except (_ImageDownloadError, HTTPError, ConnectionError):
            # Keep download policy failures and HTTP status codes visible to retries.
            raise
        except Exception as e:
            raise ValueError(f"Failed to process image: {e}") from e

        return pil_images

    def generate_image_embeddings(
        self, images: Union[IMAGES, PathLike, List[PathLike]]
    ) -> List[List[List[float]]]:
        """
        Generate embeddings for a batch of images.
        """
        torch = attempt_import_or_raise("torch", "torch")
        pil_images = self._prepare_images(images)
        backend = self._loaded_snapshot()
        all_embeddings = []

        for i in range(0, len(pil_images), backend.batch_size):
            batch_images = pil_images[i : i + backend.batch_size]
            expected = len(batch_images)
            batch_images = backend._processor.process_images(batch_images).to(
                backend._model.device
            )
            with torch.no_grad():
                image_embeddings = backend._model(**batch_images)
            image_embeddings = torch.nan_to_num(image_embeddings)
            vectors = backend._process_embeddings(
                image_embeddings, batch_images["attention_mask"], pool=True
            )
            self._check_batch_size(vectors, expected)
            all_embeddings.extend(vectors)
        return all_embeddings

    def compute_query_embeddings(
        self, query: Union[str, IMAGES], *args, **kwargs
    ) -> List[List[List[float]]]:
        """
        Compute embeddings for a single user query (text only).
        """
        if not isinstance(query, str):
            raise ValueError(
                "Query must be a string, image to image search is not supported"
            )
        embeddings = self.generate_text_embeddings([query])
        self._check_batch_size(embeddings, 1)
        return embeddings

    def compute_source_embeddings(
        self, images: Union[IMAGES, PathLike, List[PathLike]], *args, **kwargs
    ) -> List[Optional[List[List[float]]]]:
        """
        Compute embeddings for a single source image or a batch. Null rows get a null
        embedding.

        Parameters
        ----------
        images : str, bytes, PathLike, PIL.Image.Image, list or array
            A single image or a batch of images (paths, URLs, bytes, or PIL images).
            Apache Arrow arrays and chunked arrays are supported.
        """
        images = self.sanitize_input(images)
        valid = [image for image in images if image is not None]
        if not valid:
            return [None] * len(images)
        embeddings = self.generate_image_embeddings(valid)
        self._check_batch_size(embeddings, len(valid))
        rows = iter(embeddings)
        return [None if image is None else next(rows) for image in images]

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import copy
from functools import cached_property
import threading
from typing import List, Optional, Tuple, Union
import warnings

import numpy as np

from pydantic import ConfigDict

from ..util import attempt_import_or_raise
from .base import (
    _STRIPPED,
    EmbeddingFunction,
    UntrustedEmbeddingFunction,
    _strip_hardcoded_credentials,
)
from .registry import register
from .utils import TEXT, _is_float32_coordinate


_BACKEND_CONFIG_FIELDS = frozenset({"name", "device", "trust_remote_code", "revision"})
_BACKEND_CACHE_ATTRS = ("_model", "_tokenizer", "_loaded_gen")


@register("huggingface", safe_to_restore=True)
class TransformersEmbeddingFunction(EmbeddingFunction):
    """
    Mean-pooled hidden states from a model in the transformers library.

    Returns one unnormalized vector per input by averaging the last hidden
    states from ``transformers.AutoModel``. Model-specific projection layers and
    retrieval processing are not applied. In particular, the default checkpoint
    produces 768-dimensional pooled BERT vectors, rather than ColBERT token
    embeddings. For ColBERT late interaction, use
    [PylateEmbeddings][lancedb.embeddings.PylateEmbeddings] (registry name
    ``"pylate"``) with a multivector column.

    Parameters:
    ----------
    name : str
        The name of the model to use. This should be a model name that can be loaded
        by transformers.AutoModel.from_pretrained. For example, "bert-base-uncased".
        default: "colbert-ir/colbertv2.0"
    device : str
        The device to use for the model. Default is "cpu".
    show_progress_bar : bool
        Whether to show a progress bar when loading the model. Default is True.
    trust_remote_code : bool
        Whether or not to allow for custom models defined on the HuggingFace
        Hub in their own modeling files. This option should only be set to True
        for repositories you trust and in which you have read the code, as it
        will execute code present on the Hub on your local machine. When
        restored from table metadata, this is only enabled for models allowed with
        [allow_remote_code][lancedb.embeddings.EmbeddingFunctionRegistry.allow_remote_code].
    revision : Optional[str]
        The model revision to load, such as a commit hash. Default is None.

    to download package, run :
        `pip install transformers`
    you may need to install pytorch as well - `https://pytorch.org/get-started/locally/`

    """

    name: str = "colbert-ir/colbertv2.0"
    device: str = "cpu"
    trust_remote_code: bool = False
    revision: Optional[str] = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._load_model()

    @classmethod
    def _cached_property_names(cls) -> tuple[str, ...]:
        return (*super()._cached_property_names(), *_BACKEND_CACHE_ATTRS)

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
            copied._load_model()
        elif any(attr not in copied.__dict__ for attr in _BACKEND_CACHE_ATTRS):
            copied._ndims = None
        return copied

    @cached_property
    def _load_lock(self):
        return self.__dict__.setdefault("_load_lock", threading.Lock())

    @cached_property
    def _cache_lock(self):
        return self.__dict__.setdefault("_cache_lock", threading.Lock())

    def _ensure_backend(self) -> Tuple[object, object]:
        with self._cache_lock:
            gen = self.__dict__.get("_backend_gen", 0)
            model = self.__dict__.get("_model")
            tokenizer = self.__dict__.get("_tokenizer")
            loaded_gen = self.__dict__.get("_loaded_gen")
            if model is not None and tokenizer is not None and loaded_gen == gen:
                return model, tokenizer
        return self._load_model()

    @property
    def _model(self):
        return self.__dict__.get("_model")

    @_model.setter
    def _model(self, value) -> None:
        self.__dict__["_model"] = value

    @property
    def _tokenizer(self):
        return self.__dict__.get("_tokenizer")

    @_tokenizer.setter
    def _tokenizer(self, value) -> None:
        self.__dict__["_tokenizer"] = value

    def _load_model(self) -> Tuple[object, object]:
        transformers = attempt_import_or_raise("transformers")
        with self._load_lock:
            while True:
                with self._cache_lock:
                    gen = self.__dict__.get("_backend_gen", 0)
                    model = self.__dict__.get("_model")
                    tokenizer = self.__dict__.get("_tokenizer")
                    if (
                        model is not None
                        and tokenizer is not None
                        and self.__dict__.get("_loaded_gen") == gen
                    ):
                        return model, tokenizer
                    name = self.name
                    device = self.device
                    trust_remote_code = self.trust_remote_code
                    revision = self.revision
                    self._ndims = None

                tokenizer = transformers.AutoTokenizer.from_pretrained(
                    name,
                    trust_remote_code=trust_remote_code,
                    revision=revision,
                )
                model = transformers.AutoModel.from_pretrained(
                    name,
                    trust_remote_code=trust_remote_code,
                    revision=revision,
                )
                model.to(device)
                model.eval()

                with self._cache_lock:
                    if self.__dict__.get("_backend_gen", 0) != gen:
                        # Config changed while loading; retry with current settings.
                        continue
                    self.__dict__["_tokenizer"] = tokenizer
                    self.__dict__["_model"] = model
                    self.__dict__["_loaded_gen"] = gen
                    return model, tokenizer

    def remote_code_model(self) -> Optional[Tuple[str, Optional[str]]]:
        return (self.name, self.revision)

    model_config = ConfigDict(ignored_types=(cached_property,))

    def ndims(self):
        model, _ = self._ensure_backend()
        self._ndims = model.config.hidden_size
        return self._ndims

    def compute_query_embeddings(self, query: str, *args, **kwargs) -> List[np.array]:
        return self.compute_source_embeddings(query)

    def compute_source_embeddings(
        self, texts: TEXT, *args, **kwargs
    ) -> List[Union[np.array, None]]:
        texts = self.sanitize_input(texts)
        embedding = []
        torch = None
        for text in texts:
            # A null row has no embedding (the tokenizer rejects None).
            if text is None:
                embedding.append(None)
                continue
            model, tokenizer = self._ensure_backend()
            if torch is None:
                torch = attempt_import_or_raise("torch")
            # Single-text tokenization needs no padding; padding=True fails
            # when the tokenizer has no pad_token.
            encoding = tokenizer(
                text, return_tensors="pt", padding=False, truncation=True
            ).to(self.device)
            with torch.no_grad():
                emb = model(**encoding).last_hidden_state.mean(dim=1).squeeze(0)
            expected = (self.ndims(),)
            if tuple(emb.shape) != expected:
                raise ValueError(
                    f"Pooled embedding shape {tuple(emb.shape)}, expected {expected}"
                )
            vector = emb.tolist()
            if not all(_is_float32_coordinate(v) for v in vector):
                raise ValueError(
                    "Transformer returned non-finite, non-numeric, or "
                    "out-of-float32-range pooled embedding values"
                )
            embedding.append(vector)

        return embedding


@register("colbert", safe_to_restore=True)
class ColbertEmbeddings(TransformersEmbeddingFunction):
    """
    Deprecated alias for mean-pooled Transformer embeddings.

    Deprecated since 0.43.0. Use
    [TransformersEmbeddingFunction][lancedb.embeddings.TransformersEmbeddingFunction]
    (``"huggingface"``) to preserve the existing single-vector output, or
    [PylateEmbeddings][lancedb.embeddings.PylateEmbeddings] (``"pylate"``)
    for ColBERT token embeddings in a new multivector column.

    This alias returns one unnormalized mean of the backbone's hidden states.
    It does not load ColBERT's projection or produce token embeddings. Existing
    configurations retain their output shape (768 dimensions by default).

    Parameters:
    ----------
    name : str
        The name of the model to use. This should be a model name that can be loaded
        by transformers.AutoModel.from_pretrained. For example, "bert-base-uncased".
        default: "colbert-ir/colbertv2.0"

    to download package, run :
        `pip install transformers`
    you may need to install pytorch as well - `https://pytorch.org/get-started/locally/`

    """

    name: str = "colbert-ir/colbertv2.0"

    def __init__(self, *args, **kwargs):
        warnings.warn(
            "The 'colbert' embedding function is deprecated: it returns "
            "mean-pooled Transformer vectors, not ColBERT token embeddings. "
            "Use 'huggingface' to preserve this output, or 'pylate' with a new "
            "multivector column for ColBERT late interaction.",
            DeprecationWarning,
            stacklevel=2,
        )
        super().__init__(*args, **kwargs)

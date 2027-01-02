# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors
import base64
from contextlib import closing
from io import BytesIO
import os
import threading
from pathlib import Path
from typing import ClassVar, TYPE_CHECKING, List, Union, Any, Generator, Optional, cast
from urllib.parse import urlparse

import numpy as np
import pyarrow as pa

from ..util import attempt_import_or_raise
from .base import EmbeddingFunction
from .registry import register
from .utils import (
    IMAGES,
    TEXT,
    _arrow_binary_valid_indices,
    _is_arrow_binary_type,
    _is_float32_coordinate,
    _take_arrow_binary_slice,
    api_key_not_found_help,
    retry_with_exponential_backoff,
)

if TYPE_CHECKING:
    import PIL.Image

# Token limits for different VoyageAI models
VOYAGE_TOTAL_TOKEN_LIMITS = {
    "voyage-4": 320_000,
    "voyage-4-lite": 1_000_000,
    "voyage-4-large": 120_000,
    "voyage-context-3": 32_000,
    "voyage-3.5-lite": 1_000_000,
    "voyage-3.5": 320_000,
    "voyage-3-large": 120_000,
    "voyage-3-lite": 120_000,
    "voyage-3": 120_000,
    "voyage-multimodal-3": 120_000,
    "voyage-finance-2": 120_000,
    "voyage-multilingual-2": 120_000,
    "voyage-law-2": 120_000,
    "voyage-code-2": 120_000,
    "voyage-code-3": 120_000,
}

# Batch size for embedding requests (max number of items per batch)
BATCH_SIZE = 1000

# Limits of one multimodal embedding request
# https://docs.voyageai.com/reference/multimodal-embeddings-api
MULTIMODAL_TOKEN_LIMIT = 320_000
MULTIMODAL_INPUT_TOKEN_LIMIT = 32_000
MIN_IMAGE_PIXELS = 50_000
MAX_IMAGE_PIXELS = 2_000_000
PIXELS_PER_TOKEN = 560


def is_valid_url(text):
    try:
        parsed = urlparse(text)
        return bool(parsed.scheme) and bool(parsed.netloc)
    except Exception:
        return False


VIDEO_EXTENSIONS = {".mp4", ".webm", ".mov", ".avi", ".mkv", ".m4v"}


def is_video_url(url: str) -> bool:
    """Check if URL points to a video file based on extension."""
    parsed = urlparse(url)
    path = parsed.path.lower()
    return any(path.endswith(ext) for ext in VIDEO_EXTENSIONS)


def is_video_path(path: Path) -> bool:
    """Check if file path is a video file based on extension."""
    return path.suffix.lower() in VIDEO_EXTENSIONS


def _encode_pil_image(image: "PIL.Image.Image") -> dict[str, str]:
    """Encode a PIL image as a base64 RGB JPEG payload without closing the input."""
    converted = image.convert("RGB")
    try:
        with BytesIO() as buffered:
            converted.save(buffered, format="JPEG")
            img_str = base64.b64encode(buffered.getvalue()).decode("utf-8")
    finally:
        if converted is not image:
            converted.close()
    return {
        "type": "image_base64",
        "image_base64": "data:image/jpeg;base64," + img_str,
    }


def transform_input(input_data: Union[str, bytes, Path, "PIL.Image.Image"]):
    PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
    if isinstance(input_data, str):
        if is_valid_url(input_data):
            if is_video_url(input_data):
                content = {"type": "video_url", "video_url": input_data}
            else:
                content = {"type": "image_url", "image_url": input_data}
        else:
            content = {"type": "text", "text": input_data}
    elif isinstance(input_data, PIL_Image.Image):
        content = _encode_pil_image(cast("PIL.Image.Image", input_data))
    elif isinstance(input_data, bytes):
        with BytesIO(input_data) as stream, PIL_Image.open(stream) as img, closing(img):
            content = _encode_pil_image(img)
    elif isinstance(input_data, Path):
        if is_video_path(input_data):
            # Read video file and encode as a base64 data URL. video/mp4 is the only
            # media type the API accepts, and the one the voyageai SDK always sends.
            with open(input_data, "rb") as f:
                video_bytes = f.read()
            video_str = base64.b64encode(video_bytes).decode("utf-8")
            content = {
                "type": "video_base64",
                "video_base64": "data:video/mp4;base64," + video_str,
            }
        else:
            with PIL_Image.open(input_data) as img, closing(img):
                content = _encode_pil_image(img)
    else:
        raise ValueError("Each input should be either str, bytes, Path or Image.")

    return {"content": [content]}


def _normalize_multimodal_inputs(inputs: Union[TEXT, IMAGES]) -> List[Any]:
    """
    Normalize and validate multimodal input types without reading files.
    """
    PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
    if isinstance(inputs, (str, bytes, Path, PIL_Image.Image)):
        inputs = [inputs]
    elif isinstance(inputs, list):
        pass  # Already a list, use as-is
    elif isinstance(inputs, np.ndarray):
        if inputs.ndim != 1:
            raise ValueError("Each input should be either str, bytes, Path or Image.")
        inputs = inputs.tolist()
    elif isinstance(inputs, (pa.Array, pa.ChunkedArray)):
        inputs = inputs.to_pylist()
    else:
        raise ValueError(
            f"Input type {type(inputs)} not allowed with multimodal model."
        )

    if not all(isinstance(x, (str, bytes, Path, PIL_Image.Image)) for x in inputs):
        raise ValueError("Each input should be either str, bytes, Path or Image.")

    return inputs


def sanitize_multimodal_input(inputs: Union[TEXT, IMAGES]) -> List[Any]:
    """
    Sanitize the input to the embedding function.
    """
    return [transform_input(i) for i in _normalize_multimodal_inputs(inputs)]


def _estimate_raw_multimodal_tokens(input_data: Any) -> int:
    """
    Upper estimate of the tokens one raw multimodal input costs without encoding.
    """
    PIL_Image = attempt_import_or_raise("PIL.Image", "pillow")
    if isinstance(input_data, str):
        if is_valid_url(input_data):
            if is_video_url(input_data):
                tokens = MULTIMODAL_INPUT_TOKEN_LIMIT
            else:
                # The size is unknown without downloading the image
                tokens = MAX_IMAGE_PIXELS // PIXELS_PER_TOKEN
        else:
            # Counting characters errs on the high side
            tokens = len(input_data)
    elif isinstance(input_data, PIL_Image.Image):
        pixels = min(
            max(input_data.width * input_data.height, MIN_IMAGE_PIXELS),
            MAX_IMAGE_PIXELS,
        )
        tokens = pixels // PIXELS_PER_TOKEN
    elif isinstance(input_data, (bytes, pa.Scalar)):
        raw = (
            input_data.as_buffer() if isinstance(input_data, pa.Scalar) else input_data
        )
        # BytesIO avoids BufferReader seek errors when Pillow probes short buffers.
        with BytesIO(raw) as stream, PIL_Image.open(stream) as image, closing(image):
            pixels = image.width * image.height
        pixels = min(max(pixels, MIN_IMAGE_PIXELS), MAX_IMAGE_PIXELS)
        tokens = pixels // PIXELS_PER_TOKEN
    elif isinstance(input_data, Path):
        if is_video_path(input_data):
            # Videos: assume the most one input can cost without reading bytes.
            tokens = MULTIMODAL_INPUT_TOKEN_LIMIT
        else:
            with PIL_Image.open(input_data) as image, closing(image):
                pixels = image.width * image.height
            pixels = min(max(pixels, MIN_IMAGE_PIXELS), MAX_IMAGE_PIXELS)
            tokens = pixels // PIXELS_PER_TOKEN
    else:
        raise ValueError("Each input should be either str, bytes, Path or Image.")
    # Longer inputs are truncated by the API
    return min(tokens, MULTIMODAL_INPUT_TOKEN_LIMIT)


def _build_multimodal_batch_bounds(
    inputs: Any, max_batch_size: Optional[int] = None, *, count: Optional[int] = None
) -> list[tuple[int, int]]:
    """
    Plan slice bounds, in order, for raw multimodal inputs within request limits.
    """
    total = len(inputs) if count is None else count
    limit = BATCH_SIZE if max_batch_size is None else min(max_batch_size, BATCH_SIZE)
    if limit <= 1:
        return [(i, i + 1) for i in range(total)]
    bounds: list[tuple[int, int]] = []
    start = 0
    batch_tokens = 0
    for idx, item in enumerate(inputs):
        tokens = _estimate_raw_multimodal_tokens(item)
        if idx > start and (
            idx - start >= limit or batch_tokens + tokens > MULTIMODAL_TOKEN_LIMIT
        ):
            bounds.append((start, idx))
            start = idx
            batch_tokens = 0
        batch_tokens += tokens
    if start < total:
        bounds.append((start, total))
    return bounds


def sanitize_text_input(inputs: TEXT) -> List[str]:
    """
    Sanitize the input to the embedding function.
    """
    if isinstance(inputs, str):
        inputs = [inputs]
    elif isinstance(inputs, (list, np.ndarray)):
        inputs = list(inputs)
    elif isinstance(inputs, (pa.Array, pa.ChunkedArray)):
        inputs = inputs.to_pylist()
    else:
        raise ValueError(f"Input type {type(inputs)} not allowed with text model.")

    if not all(isinstance(x, str) for x in inputs):
        raise ValueError("Each input should be str.")

    return inputs


def _is_null_or_empty(value: Any) -> bool:
    # VoyageAI rejects the whole request if one of its texts is an empty string.
    return value is None or (isinstance(value, str) and not value)


@register("voyageai", safe_to_restore=True)
class VoyageAIEmbeddingFunction(EmbeddingFunction):
    """
    An embedding function that uses the VoyageAI API

    https://docs.voyageai.com/docs/embeddings

    Parameters
    ----------
    name : str
        The name of the model to use. List of acceptable models:

            * voyage-4 (1024 dims, general-purpose and multilingual retrieval)
            * voyage-4-lite (1024 dims, optimized for latency and cost)
            * voyage-4-large (1024 dims, best retrieval quality)
            * voyage-context-3
            * voyage-3.5
            * voyage-3.5-lite
            * voyage-3-large
            * voyage-3
            * voyage-3-lite
            * voyage-multimodal-3
            * voyage-multimodal-3.5
            * voyage-finance-2
            * voyage-multilingual-2
            * voyage-law-2
            * voyage-code-3
            * voyage-code-2

    output_dimension : int, optional
        The output dimension: 256, 512, 1024 (default) or 2048. Supported by
        voyage-4, voyage-4-lite, voyage-4-large, voyage-context-3, voyage-3.5,
        voyage-3.5-lite, voyage-3-large, voyage-code-3 and voyage-multimodal-3.5.
        The other models have a fixed dimension and raise a ValueError if this is
        set to a different one.

    Examples
    --------
    import lancedb
    from lancedb.pydantic import LanceModel, Vector
    from lancedb.embeddings import get_registry

    voyageai = get_registry().get("voyageai").create(name="voyage-3")


    class TextModel(LanceModel):
        text: str = voyageai.SourceField()
        vector: Vector(voyageai.ndims()) = voyageai.VectorField()


    data = [{"text": "hello world"}, {"text": "goodbye world"}]

    db = lancedb.connect("~/.lancedb")
    tbl = db.create_table("test", schema=TextModel, mode="overwrite")

    tbl.add(data)

    """

    name: str
    output_dimension: Optional[int] = None
    client: ClassVar = None
    _FLEXIBLE_DIM_MODELS: ClassVar[list] = [
        "voyage-4",
        "voyage-4-lite",
        "voyage-4-large",
        "voyage-context-3",
        "voyage-3.5",
        "voyage-3.5-lite",
        "voyage-3-large",
        "voyage-code-3",
        "voyage-multimodal-3.5",
    ]
    _VALID_DIMENSIONS: ClassVar[list] = [256, 512, 1024, 2048]
    text_embedding_models: list = [
        "voyage-4",
        "voyage-4-lite",
        "voyage-4-large",
        "voyage-3.5",
        "voyage-3.5-lite",
        "voyage-3-large",
        "voyage-3",
        "voyage-3-lite",
        "voyage-finance-2",
        "voyage-multilingual-2",
        "voyage-law-2",
        "voyage-code-3",
        "voyage-code-2",
    ]
    multimodal_embedding_models: list = ["voyage-multimodal-3", "voyage-multimodal-3.5"]
    contextual_embedding_models: list = ["voyage-context-3"]

    def _is_multimodal_model(self, model_name: str):
        return (
            model_name in self.multimodal_embedding_models or "multimodal" in model_name
        )

    def _is_contextual_model(self, model_name: str):
        return model_name in self.contextual_embedding_models or "context" in model_name

    def ndims(self):
        default = self._default_ndims()
        if self.output_dimension is None:
            return default
        valid = (
            self._VALID_DIMENSIONS
            if self.name in self._FLEXIBLE_DIM_MODELS
            else [default]
        )
        if self.output_dimension not in valid:
            raise ValueError(
                f"Invalid output_dimension {self.output_dimension} "
                f"for {self.name}. Valid options: {valid}"
            )
        return self.output_dimension

    def _default_ndims(self) -> int:
        if self.name == "voyage-3-lite":
            return 512
        elif self.name == "voyage-code-2":
            return 1536
        elif self.name in [
            "voyage-4",
            "voyage-4-lite",
            "voyage-4-large",
            "voyage-context-3",
            "voyage-3.5",
            "voyage-3.5-lite",
            "voyage-3-large",
            "voyage-3",
            "voyage-multimodal-3",
            "voyage-multimodal-3.5",
            "voyage-finance-2",
            "voyage-multilingual-2",
            "voyage-law-2",
            "voyage-code-3",
        ]:
            return 1024
        else:
            raise ValueError(f"Model {self.name} not supported")

    def _get_embed_kwargs(self, **kwargs):
        """Get kwargs for the embed call, including output_dimension if set."""
        if self.output_dimension is not None:
            # ndims() rejects a dimension that the model can't return.
            dimension = self.ndims()
            if self.name in self._FLEXIBLE_DIM_MODELS:
                kwargs["output_dimension"] = dimension
        return kwargs

    def compute_query_embeddings_with_retry(
        self, *args, **kwargs
    ) -> List[Union[np.array, None]]:
        # Retrying can't fix an invalid output_dimension, so check it first.
        self._get_embed_kwargs()
        return super().compute_query_embeddings_with_retry(*args, **kwargs)

    def compute_query_embeddings(
        self, query: Union[str, "PIL.Image.Image"], *args, **kwargs
    ) -> List[np.ndarray]:
        """
        Compute the embeddings for a given user query

        Parameters
        ----------
        query : Union[str, PIL.Image.Image]
            The query to embed. A query can be either text or an image.

        Returns
        -------
            List[np.array]: the list of embeddings
        """
        client = VoyageAIEmbeddingFunction._get_client()
        kwargs = self._get_embed_kwargs(**kwargs)
        if self._is_multimodal_model(self.name):
            result = client.multimodal_embed(
                inputs=[[query]], model=self.name, input_type="query", **kwargs
            )
        elif self._is_contextual_model(self.name):
            result = client.contextualized_embed(
                inputs=[[query]], model=self.name, input_type="query", **kwargs
            )
            embeddings = self._contextual_embeddings([query], result)
            self._validate_embeddings([query], embeddings)
            return embeddings
        else:
            result = client.embed(
                texts=[query], model=self.name, input_type="query", **kwargs
            )

        self._validate_embeddings([query], result.embeddings)
        return [result.embeddings[0]]

    def compute_source_embeddings(
        self, inputs: Union[TEXT, IMAGES], *args, **kwargs
    ) -> List[Union[np.array, None]]:
        """
        Compute the embeddings for the inputs

        Parameters
        ----------
        inputs : Union[TEXT, IMAGES]
            The inputs to embed. The input can be either str, bytes, Path (to an image),
            PIL.Image or list of these.

        Returns
        -------
            List[np.array]: the list of embeddings, with None for each null or
            empty string input
        """
        return self._compute_source_embeddings_with_nulls(
            inputs, *args, max_retries=0, **kwargs
        )

    def compute_source_embeddings_with_retry(
        self, inputs: Union[TEXT, IMAGES], *args, **kwargs
    ) -> List[Union[np.array, None]]:
        if self._overrides(VoyageAIEmbeddingFunction, "compute_source_embeddings"):
            return super().compute_source_embeddings_with_retry(inputs, *args, **kwargs)
        return self._compute_source_embeddings_with_nulls(
            inputs, *args, max_retries=self.max_retries, **kwargs
        )

    def _compute_source_embeddings_with_nulls(
        self,
        inputs: Union[TEXT, IMAGES],
        *args,
        max_retries: int = 0,
        **kwargs,
    ) -> List[Union[np.array, None]]:
        if isinstance(inputs, (pa.Array, pa.ChunkedArray)):
            if len(inputs) == 0:
                return []
            if inputs.null_count == len(inputs):
                return [None] * len(inputs)
            if self._is_multimodal_model(self.name) and _is_arrow_binary_type(
                inputs.type
            ):
                client = VoyageAIEmbeddingFunction._get_client()
                present = _arrow_binary_valid_indices(inputs)
                count = len(inputs) if present is None else len(present)
                get_item = (
                    (lambda i: inputs[i])
                    if present is None
                    else (lambda i: inputs[present[i]])
                )
                computed = self._embed_multimodal_slices(
                    client,
                    count,
                    get_item,
                    lambda s, e: _take_arrow_binary_slice(inputs, present, s, e),
                    max_retries=max_retries,
                    **kwargs,
                )
                if present is None:
                    return computed
                if len(computed) != len(present):
                    raise ValueError(
                        f"{type(self).__name__} returned {len(computed)} embeddings "
                        f"for {len(present)} inputs"
                    )
                embeddings: List[Union[np.array, None]] = [None] * len(inputs)
                for i, embedding in zip(present, computed):
                    embeddings[i] = embedding
                return embeddings
            inputs = inputs.to_pylist()
        if isinstance(inputs, np.ma.MaskedArray):
            # Convert masked entries to None before deciding which rows to send.
            inputs = [inputs.tolist()] if inputs.ndim == 0 else inputs.tolist()
        elif isinstance(inputs, np.ndarray) and inputs.ndim == 0:
            inputs = [inputs.item()]
        elif isinstance(inputs, str):
            inputs = [inputs]
        if isinstance(inputs, (list, np.ndarray)) and len(inputs) == 0:
            return []
        if not isinstance(inputs, (list, np.ndarray)) or not any(
            _is_null_or_empty(value) for value in inputs
        ):
            return self._compute_source_embeddings(
                inputs, *args, max_retries=max_retries, **kwargs
            )

        present = [i for i, value in enumerate(inputs) if not _is_null_or_empty(value)]
        embeddings: List[Union[np.array, None]] = [None] * len(inputs)
        if present:
            computed = self._compute_source_embeddings(
                [inputs[i] for i in present], *args, max_retries=max_retries, **kwargs
            )
            if len(computed) != len(present):
                raise ValueError(
                    f"{type(self).__name__} returned {len(computed)} embeddings "
                    f"for {len(present)} inputs"
                )
            for i, embedding in zip(present, computed):
                embeddings[i] = embedding
        return embeddings

    def _embed_multimodal_slices(
        self, client, count: int, get_item, get_slice, *, max_retries: int = 0, **kwargs
    ) -> list:
        kwargs = self._get_embed_kwargs(**kwargs)
        max_batch_size = min(self.batch_size or BATCH_SIZE, BATCH_SIZE)
        bounds = _build_multimodal_batch_bounds(
            (get_item(i) for i in range(count)),
            max_batch_size=max_batch_size,
            count=count,
        )
        if not bounds:
            return []
        failed = threading.Event()
        request = client.multimodal_embed
        if max_retries > 0:
            request = retry_with_exponential_backoff(
                request, max_retries=max_retries, stop=failed
            )

        def embed_slice(start: int, stop: int) -> list:
            batch = [transform_input(item) for item in get_slice(start, stop)]
            result = request(
                inputs=batch,
                model=self.name,
                input_type="document",
                **kwargs,
            )
            self._validate_embeddings(batch, result.embeddings)
            return list(result.embeddings)

        vectors = self._run_slices(bounds, embed_slice, failed)
        self._check_widths(vectors)
        return vectors

    def _compute_source_embeddings(
        self,
        inputs: Union[TEXT, IMAGES],
        *args,
        max_retries: int = 0,
        **kwargs,
    ) -> List[np.array]:
        client = VoyageAIEmbeddingFunction._get_client()

        # For multimodal models, check if inputs contain media or URLs
        if self._is_multimodal_model(self.name):
            raw_inputs = _normalize_multimodal_inputs(inputs)
            has_media = any(
                not isinstance(item, str) or is_valid_url(item) for item in raw_inputs
            )
            if has_media:
                # Media can't be tokenized like text, so plan bounds without
                # reading or encoding files upfront and transform per slice.
                return self._embed_multimodal_slices(
                    client,
                    len(raw_inputs),
                    raw_inputs.__getitem__,
                    lambda s, e: raw_inputs[s:e],
                    max_retries=max_retries,
                    **kwargs,
                )
            inputs = raw_inputs
        else:
            inputs = sanitize_text_input(inputs)

        # Use batching for all text inputs
        return self._embed_with_batching(
            client, inputs, input_type="document", max_retries=max_retries, **kwargs
        )

    def _build_batches(
        self, client, texts: List[str], *, max_retries: int = 0
    ) -> Generator[List[str], None, None]:
        """
        Generate batches of texts based on token limits using a generator.

        Parameters
        ----------
        client : voyageai.Client
            The VoyageAI client instance.
        texts : List[str]
            List of texts to batch.
        max_retries : int, default 0
            Maximum retries per tokenize API request.

        Yields
        ------
            List[str]: Batches of texts.
        """
        if not texts:
            return

        max_tokens_per_batch = VOYAGE_TOTAL_TOKEN_LIMITS.get(self.name, 120_000)
        max_batch_size = min(self.batch_size or BATCH_SIZE, BATCH_SIZE)
        current_batch: List[str] = []
        current_batch_tokens = 0

        tokenize = client.tokenize
        if max_retries > 0:
            tokenize = retry_with_exponential_backoff(tokenize, max_retries=max_retries)

        token_counts: List[int] = []
        for start in range(0, len(texts), BATCH_SIZE):
            chunk = texts[start : start + BATCH_SIZE]
            token_lists = tokenize(chunk, model=self.name)
            token_counts.extend(len(token_list) for token_list in token_lists)

        for i, text in enumerate(texts):
            n_tokens = token_counts[i]

            # Check if adding this text would exceed limits
            if current_batch and (
                len(current_batch) >= max_batch_size
                or (current_batch_tokens + n_tokens > max_tokens_per_batch)
            ):
                # Yield the current batch and start a new one
                yield current_batch
                current_batch = []
                current_batch_tokens = 0

            current_batch.append(text)
            current_batch_tokens += n_tokens

        # Yield the last batch (always has at least one text)
        if current_batch:
            yield current_batch

    def _get_embed_function(
        self,
        client,
        input_type: str = "document",
        *,
        max_retries: int = 0,
        stop: Optional[threading.Event] = None,
        **kwargs,
    ) -> callable:
        """
        Get the appropriate embedding function based on model type.

        Parameters
        ----------
        client : voyageai.Client
            The VoyageAI client instance.
        input_type : str
            Either "query" or "document"
        max_retries : int
            Maximum retries per API request.
        stop : threading.Event, optional
            Shared event that stops retrying once another batch fails.
        **kwargs
            Additional arguments to pass to the embedding API

        Returns
        -------
            callable: A function that takes a batch of texts and returns embeddings.
        """
        kwargs = self._get_embed_kwargs(**kwargs)
        if self._is_multimodal_model(self.name):
            request = client.multimodal_embed
            if max_retries > 0:
                request = retry_with_exponential_backoff(
                    request, max_retries=max_retries, stop=stop
                )

            def embed_batch(batch: List[str]) -> List[np.array]:
                batch_inputs = sanitize_multimodal_input(batch)
                result = request(
                    inputs=batch_inputs,
                    model=self.name,
                    input_type=input_type,
                    **kwargs,
                )
                return result.embeddings

            return embed_batch

        elif self._is_contextual_model(self.name):
            request = client.contextualized_embed
            if max_retries > 0:
                request = retry_with_exponential_backoff(
                    request, max_retries=max_retries, stop=stop
                )

            def embed_batch(batch: List[str]) -> List[np.array]:
                # Texts in one inner list are embedded as chunks of the same document.
                # Rows can come from any document, so each gets its own list.
                result = request(
                    inputs=[[text] for text in batch],
                    model=self.name,
                    input_type=input_type,
                    **kwargs,
                )
                return self._contextual_embeddings(batch, result)

            return embed_batch

        else:
            request = client.embed
            if max_retries > 0:
                request = retry_with_exponential_backoff(
                    request, max_retries=max_retries, stop=stop
                )

            def embed_batch(batch: List[str]) -> List[np.array]:
                result = request(
                    texts=batch, model=self.name, input_type=input_type, **kwargs
                )
                return result.embeddings

            return embed_batch

    def _contextual_embeddings(self, batch, result):
        self._check_batch_size(batch, result.results)
        embeddings = []
        for text, document in zip(batch, result.results):
            self._check_batch_size([text], document.embeddings)
            embeddings.append(document.embeddings[0])
        return embeddings

    @staticmethod
    def _check_batch_size(batch, embeddings):
        if len(embeddings) != len(batch):
            raise ValueError(
                f"VoyageAI returned {len(embeddings)} embeddings "
                f"for {len(batch)} inputs"
            )

    @staticmethod
    def _check_widths(vectors):
        # Validate across requests as well as within each response.
        if not vectors:
            return
        width = len(vectors[0])
        for index, vector in enumerate(vectors):
            if len(vector) != width:
                raise ValueError(
                    f"VoyageAI returned dimension {len(vector)} at index "
                    f"{index}, expected {width}"
                )

    def _validate_embeddings(self, batch, embeddings):
        self._check_batch_size(batch, embeddings)
        expected = (
            self.output_dimension if self.name in self._FLEXIBLE_DIM_MODELS else None
        )
        for index, vector in enumerate(embeddings):
            if (
                not isinstance(vector, list)
                or not vector
                or not all(_is_float32_coordinate(value) for value in vector)
            ):
                raise ValueError(
                    f"VoyageAI returned an invalid embedding at index {index}"
                )

            if expected is not None and len(vector) != expected:
                raise ValueError(
                    f"VoyageAI returned an embedding of length {len(vector)} "
                    f"at index {index}, expected {expected}"
                )

    def _embed_with_batching(
        self,
        client,
        texts: List[str],
        input_type: str = "document",
        *,
        max_retries: int = 0,
        **kwargs,
    ) -> List[np.array]:
        """
        Embed texts with automatic batching based on token limits.

        Parameters
        ----------
        client : voyageai.Client
            The VoyageAI client instance.
        texts : List[str]
            List of texts to embed.
        input_type : str
            Either "query" or "document"
        max_retries : int
            Maximum retries per API request.
        **kwargs
            Additional arguments to pass to the embedding API

        Returns
        -------
            List[np.array]: List of embeddings.
        """
        if not texts:
            return []

        batches = list(self._build_batches(client, texts, max_retries=max_retries))
        if not batches:
            return []

        failed = threading.Event()
        # Get the appropriate embedding function for this model type
        embed_fn = self._get_embed_function(
            client,
            input_type=input_type,
            max_retries=max_retries,
            stop=failed,
            **kwargs,
        )

        def embed_slice(start: int, stop: int) -> list:
            batch = batches[start]
            batch_embeddings = embed_fn(batch)
            self._validate_embeddings(batch, batch_embeddings)
            return list(batch_embeddings)

        bounds = [(i, i + 1) for i in range(len(batches))]
        vectors = self._run_slices(bounds, embed_slice, failed)
        self._check_widths(vectors)
        return vectors

    @staticmethod
    def _get_client():
        if VoyageAIEmbeddingFunction.client is None:
            voyageai = attempt_import_or_raise("voyageai")
            if os.environ.get("VOYAGE_API_KEY") is None:
                api_key_not_found_help("voyage")
            VoyageAIEmbeddingFunction.client = voyageai.Client(
                os.environ["VOYAGE_API_KEY"]
            )
        return VoyageAIEmbeddingFunction.client

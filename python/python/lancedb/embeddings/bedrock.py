# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import base64
import io
import json
import os
import threading
from contextlib import closing
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Callable, List, Literal, Optional, Union

import numpy as np
from pydantic import ConfigDict

from ..util import attempt_import_or_raise
from .base import (
    EmbeddingFunction,
    TextEmbeddingFunction,
    UntrustedEmbeddingConfigError,
    _bounded_batch_size,
    _slice_bounds,
)
from .registry import register
from .utils import (
    IMAGES,
    TEXT,
    MissingEmbeddingConfigError,
    RetryStopped,
    _InvalidEmbeddingConfigError,
    _get_http_status,
    _is_float32_coordinate,
    retry_with_exponential_backoff,
)

if TYPE_CHECKING:
    from PIL.Image import Image


class _BedrockClientError(ValueError):
    """Raised when invoking a Bedrock text model fails.

    Preserves HTTP status and response metadata so LanceDB's retry helper
    treats permanent 4xx errors and retryable AWS throttling codes the same
    way as the original botocore exception.
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: Optional[int] = None,
        response: object = None,
    ):
        super().__init__(message)
        if status_code is not None:
            self.status_code = status_code
        if response is not None:
            self.response = response


def _validate_embedding(embedding: object, provider: str) -> List[float]:
    if (
        not isinstance(embedding, list)
        or not embedding
        or not all(_is_float32_coordinate(value) for value in embedding)
    ):
        raise ValueError(
            f"Bedrock {provider} response must contain a non-empty numeric embedding"
            " with finite values"
        )
    return embedding


def _extract_single_titan_embedding(response: object) -> List[float]:
    if not isinstance(response, dict):
        raise ValueError("Bedrock Titan returned an unexpected response")
    if response.get("message"):
        raise ValueError(response["message"])
    return _validate_embedding(response.get("embedding"), "Titan")


_COHERE_MAX_TEXTS = 96


def _extract_cohere_embeddings(
    response: object, expected_count: int, *, nested_float: bool = False
) -> List[List[float]]:
    """Validate and extract vectors from a Bedrock Cohere response."""
    if not isinstance(response, dict):
        raise ValueError("Bedrock Cohere returned an unexpected response")
    embeddings = response.get("embeddings")
    if nested_float:
        if not isinstance(embeddings, dict):
            raise ValueError(
                "Bedrock Cohere returned an unexpected 'embeddings' payload"
            )
        embeddings = embeddings.get("float")
    if not isinstance(embeddings, list):
        raise ValueError("Bedrock Cohere response is missing an embeddings list")
    if len(embeddings) != expected_count:
        label = "input" if expected_count == 1 else "inputs"
        raise ValueError(
            f"Bedrock Cohere returned {len(embeddings)} embeddings for "
            f"{expected_count} {label}"
        )
    return [_validate_embedding(embedding, "Cohere") for embedding in embeddings]


def _extract_single_cohere_embedding(
    response: object, *, nested_float: bool = False
) -> List[float]:
    """Validate and extract the single vector from a Bedrock Cohere response."""
    return _extract_cohere_embeddings(response, 1, nested_float=nested_float)[0]


class _BedrockEmbeddingFunction(EmbeddingFunction):
    name: str
    region: str = "us-east-1"

    model_config = ConfigDict(ignored_types=(cached_property,))

    def model_copy(self, *, update=None, deep=False):
        source = self
        if deep or (
            update
            and not update.keys().isdisjoint(
                {"region", "profile_name", "assumed_role", "role_session_name"}
            )
        ):
            # Remove the live client before Pydantic tries to copy its locks.
            source = self.__copy__()
            source.__dict__.pop("client", None)
        return super(_BedrockEmbeddingFunction, source).model_copy(
            update=update, deep=deep
        )

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name in {"region", "profile_name", "assumed_role", "role_session_name"}:
            self.__dict__.pop("client", None)

    def _invoke_model(
        self, body: str, *, max_retries: int = 0, stop: threading.Event | None = None
    ) -> object:
        invoke_model = self.client.invoke_model

        # Read the body inside the retry too: a response cut off mid-body
        # fails in read(), after invoke_model() has returned.
        def invoke(**kwargs):
            with closing(invoke_model(**kwargs)["body"]) as body:
                return json.loads(body.read())

        if max_retries > 0:
            invoke = retry_with_exponential_backoff(
                invoke, max_retries=max_retries, stop=stop
            )
        return invoke(
            body=body,
            modelId=self.name,
            accept="application/json",
            contentType="application/json",
        )

    def _embed_batches(
        self,
        values: list,
        batch_size: int,
        embed_batch: Callable[[list], list],
        failed: threading.Event,
    ) -> list:
        """Embed non-null values in slices of up to `batch_size` per Bedrock request.

        Up to `max_concurrency` requests run at once. Null values stay None and
        the results keep the input order.
        """
        embeddings = [None] * len(values)
        valid = [i for i, value in enumerate(values) if value is not None]
        if not valid:
            return embeddings
        bounds = _slice_bounds(valid, batch_size) or [(0, len(valid))]
        if self.max_concurrency > 1 and len(bounds) > 1:
            # Build the client once, before requests start in several threads.
            self.client
        vectors = self._run_slices(
            bounds,
            lambda start, stop: embed_batch([values[i] for i in valid[start:stop]]),
            failed,
        )
        width = len(vectors[0])
        for i, vector in zip(valid, vectors):
            if len(vector) != width:
                raise ValueError(
                    f"Bedrock returned an embedding of length {len(vector)} "
                    f"at index {i}, expected {width}"
                )
            embeddings[i] = vector
        return embeddings

    def _embed_each(
        self, values: list, embed_one: Callable[[object], list], failed: threading.Event
    ) -> list:
        """Embed each non-null value with its own Bedrock request.

        Up to `max_concurrency` requests run at once. Null values stay None and
        the results keep the input order.
        """
        return self._embed_batches(
            values, 1, lambda batch: [embed_one(batch[0])], failed
        )

    @cached_property
    def client(self):
        """The boto3 Bedrock Runtime client."""
        boto3 = attempt_import_or_raise("boto3")
        return self._runtime_client(boto3.Session())

    def _runtime_client(self, session):
        botocore = attempt_import_or_raise("botocore")
        retry_config = botocore.config.Config(
            region_name=self.region,
            # The embedding function handles retries.
            retries={"max_attempts": 0, "mode": "standard"},
        )
        return session.client(
            service_name="bedrock-runtime",
            config=retry_config,
            region_name=self.region,
        )


@register("bedrock-text")
class BedRockText(_BedrockEmbeddingFunction, TextEmbeddingFunction):
    """Embed text using Amazon Bedrock models.

    Install ``boto3`` to use this embedding function. Missing ``boto3`` or
    ``botocore`` raises ``ImportError`` with install instructions without
    retrying. Permanent HTTP 4xx errors from Bedrock are wrapped in
    ``ValueError`` while preserving HTTP status metadata so they are not
    retried.

    Parameters
    ----------
    name : str, default "amazon.titan-embed-text-v1"
        The model ID of the bedrock model to use. Supported models for are:
        - amazon.titan-embed-text-v1
        - cohere.embed-english-v3
        - cohere.embed-multilingual-v3
    region : str, default "us-east-1"
        Optional name of the AWS Region in which the service should be called.
    profile_name : str, default None
        Optional name of the AWS profile to use for calling the Bedrock service.
        If not specified, the default profile will be used.
    assumed_role : str, default None
        Optional ARN of an AWS IAM role to assume for calling the Bedrock service.
        If not specified, the current active credentials will be used.
    role_session_name : str, default "lancedb-embeddings"
        Optional name of the AWS IAM role session to use for calling the Bedrock
        service. If not specified, "lancedb-embeddings" name will be used.
    batch_size : int, optional
        Maximum number of texts sent in one request for Cohere models. Bedrock
        accepts at most 96 texts per request, which is also the default. Must be
        ``None`` or a positive integer; invalid runtime values raise
        ``ValueError`` immediately without retrying. Ignored for Titan models,
        which send one text per request.
    max_concurrency : int, default 1
        Maximum number of Bedrock requests in flight at once.

    Examples
    --------
    import lancedb
    import pandas as pd
    from lancedb.pydantic import LanceModel, Vector

    model = get_registry().get("bedrock-text").create()

    class TextModel(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    df = pd.DataFrame({"text": ["hello world", "goodbye world"]})
    db = lancedb.connect("tmp_path")
    tbl = db.create_table("test", schema=TextModel, mode="overwrite")

    tbl.add(df)

    rs = tbl.search("hello").limit(1).to_pandas()
    """

    name: str = "amazon.titan-embed-text-v1"
    assumed_role: Union[str, None] = None
    profile_name: Union[str, None] = None
    role_session_name: str = "lancedb-embeddings"
    source_input_type: str = "search_document"
    query_input_type: str = "search_query"

    @cached_property
    def client(self):
        """The boto3 Bedrock Runtime client."""
        boto3 = attempt_import_or_raise("boto3")
        session = (
            boto3.Session(region_name=self.region, profile_name=self.profile_name)
            if self.profile_name
            else boto3.Session()
        )
        if not self.assumed_role:
            return self._runtime_client(session)

        botocore = attempt_import_or_raise("botocore")
        sts = session.client("sts")

        def assume_role():
            credentials = sts.assume_role(
                RoleArn=self.assumed_role,
                RoleSessionName=self.role_session_name,
            )["Credentials"]
            return {
                "access_key": credentials["AccessKeyId"],
                "secret_key": credentials["SecretAccessKey"],
                "token": credentials["SessionToken"],
                "expiry_time": credentials["Expiration"].isoformat(),
            }

        # The role's credentials expire, after an hour by default. botocore calls
        # assume_role again before that, so the cached client keeps working.
        role_session = botocore.session.Session(profile=self.profile_name)
        role_session._credentials = botocore.credentials.DeferredRefreshableCredentials(
            refresh_using=assume_role, method="sts-assume-role"
        )
        return self._runtime_client(boto3.Session(botocore_session=role_session))

    def ndims(self):
        # return len(self._generate_embedding("test"))
        # TODO: fix hardcoding
        if self.name == "amazon.titan-embed-text-v1":
            return 1536
        elif self.name in [
            "amazon.titan-embed-text-v2:0",
            "cohere.embed-english-v3",
            "cohere.embed-multilingual-v3",
        ]:
            # TODO: "amazon.titan-embed-text-v2:0" model supports dynamic ndims
            return 1024
        else:
            raise ValueError(f"Model {self.name} not supported")

    def compute_query_embeddings(
        self, query: str, *args, **kwargs
    ) -> List[List[float]]:
        return self.compute_source_embeddings(query, input_type=self.query_input_type)

    def compute_source_embeddings(
        self, texts: TEXT, *args, **kwargs
    ) -> List[List[float]]:
        texts = self.sanitize_input(texts)
        return self.generate_embeddings(texts, **kwargs)

    # Retry each Bedrock request rather than the whole call, so a transient
    # failure doesn't resend the texts before it. The retry sees the boto3 error
    # before it is wrapped, so permanent errors (HTTP 4xx) are raised at once.
    def compute_source_embeddings_with_retry(
        self, texts: TEXT, *args, **kwargs
    ) -> List[List[float]]:
        if self._overrides(
            BedRockText, "compute_source_embeddings", "generate_embeddings"
        ):
            return super().compute_source_embeddings_with_retry(texts, *args, **kwargs)
        return self.compute_source_embeddings(
            texts, *args, max_retries=self.max_retries, **kwargs
        )

    def compute_query_embeddings_with_retry(
        self, query: str, *args, **kwargs
    ) -> List[List[float]]:
        if self._overrides(
            BedRockText,
            "compute_query_embeddings",
            "compute_source_embeddings",
            "generate_embeddings",
        ):
            return super().compute_query_embeddings_with_retry(query, *args, **kwargs)
        return self.compute_source_embeddings(
            query, input_type=self.query_input_type, max_retries=self.max_retries
        )

    def generate_embeddings(
        self, texts: Union[List[str], np.ndarray], *args, **kwargs
    ) -> List[List[float]]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: list[str] or np.ndarray (of str)
            The texts to embed

        Returns
        -------
        list[list[float] | None]
            The embeddings for the given texts. Empty or null texts are not sent
            to Bedrock (which rejects empty ``inputText``); their entry is None.
        """
        values = [
            None if isinstance(text, str) and not text else text
            for text in self.sanitize_input(texts)
        ]
        failed = threading.Event()
        if self.name.split(".")[0] == "cohere":
            kwargs["input_type"] = kwargs.get("input_type") or self.source_input_type
            batch_size = _bounded_batch_size(self.batch_size, _COHERE_MAX_TEXTS)
            return self._embed_batches(
                values,
                batch_size,
                lambda batch: self._generate_cohere_embeddings(
                    batch, stop=failed, **kwargs
                ),
                failed,
            )
        return self._embed_each(
            values,
            lambda text: self._generate_embedding(text, *args, stop=failed, **kwargs),
            failed,
        )

    def _invoke_text_model(
        self, body: str, *, max_retries: int = 0, stop: threading.Event | None = None
    ) -> object:
        try:
            return self._invoke_model(body, max_retries=max_retries, stop=stop)
        except (
            RetryStopped,
            ImportError,
            MissingEmbeddingConfigError,
            _InvalidEmbeddingConfigError,
            UntrustedEmbeddingConfigError,
        ):
            raise
        except Exception as e:
            help_txt = """
                boto3 client failed to invoke the bedrock API. In case of
                AWS credentials error:
                    - Please check your AWS credentials and ensure that you have access.
                    You can set up aws credentials using `aws configure` command and
                    verify by running `aws sts get-caller-identity` in your terminal.
                """
            raise _BedrockClientError(
                f"Error raised by boto3 client: {e}. \n {help_txt}",
                status_code=_get_http_status(e),
                response=getattr(e, "response", None),
            ) from e

    def _generate_cohere_embeddings(
        self,
        texts: List[str],
        *,
        max_retries: int = 0,
        stop: threading.Event | None = None,
        **kwargs,
    ) -> List[List[float]]:
        input_body = {**kwargs, "texts": texts}
        response_body = self._invoke_text_model(
            json.dumps(input_body), max_retries=max_retries, stop=stop
        )
        return _extract_cohere_embeddings(response_body, len(texts))

    def _generate_embedding(
        self,
        text: str,
        *args,
        max_retries: int = 0,
        stop: threading.Event | None = None,
        **kwargs,
    ) -> List[float]:
        """
        Get the embeddings for the given texts

        Parameters
        ----------
        texts: str
            The texts to embed

        Returns
        -------
        list[float]
            The embeddings for the given texts
        """
        # format input body for provider
        provider = self.name.split(".")[0]
        input_body = {**kwargs}
        if provider == "cohere":
            input_body["texts"] = [text]
        else:
            # includes common provider == "amazon"
            input_body.pop("input_type", None)
            input_body["inputText"] = text
        response_body = self._invoke_text_model(
            json.dumps(input_body), max_retries=max_retries, stop=stop
        )

        if provider == "cohere":
            return _extract_single_cohere_embedding(response_body)
        return _extract_single_titan_embedding(response_body)


@register("bedrock-image")
class BedrockImage(_BedrockEmbeddingFunction):
    """Embed images and search them by text or Pillow image using Amazon Bedrock.

    Install `boto3` and `pillow` to use this embedding function. Use a binary
    source column (`bytes`) for encoded image bytes or a string
    source column (`str`) for file paths readable by the process that adds rows.
    Pillow detects the image format from the file contents. Null source values
    produce null embeddings.

    Both models accept PNG and JPEG sources. `cohere.embed-v4:0` also accepts
    WebP and GIF. For queries, pass a text string or a Pillow image. Images
    used as queries are encoded in RGB PNG format before calling Bedrock. With
    [AsyncTable.search][lancedb.table.AsyncTable.search], pass
    `query_type="vector"` for Pillow image queries.

    This function uses the boto3 default credential chain configured by your
    application, including `AWS_PROFILE` or the application's IAM role.

    Parameters
    ----------
    name : str, default "amazon.titan-embed-image-v1"
        Model ID to invoke on Amazon Bedrock. `amazon.titan-embed-image-v1`
        returns 1024 dimensions. `cohere.embed-v4:0` returns 1536 dimensions.
    region : str, default "us-east-1"
        AWS Region where the model is available.
    max_retries : int, default 7
        Maximum retries per Bedrock request. Set to `0` to disable retries.

    Examples
    --------
    ```python
    from pathlib import Path

    import lancedb
    from lancedb.embeddings import get_registry
    from lancedb.pydantic import LanceModel, Vector
    from PIL import Image

    model = get_registry().get("bedrock-image").create()

    class Photo(LanceModel):
        image: bytes = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    db = lancedb.connect("photos_db")
    table = db.create_table("photos", schema=Photo)
    table.add([{"image": Path("sunset.jpg").read_bytes()}])

    matches = table.search("sunset over the ocean").limit(5).to_list()
    with Image.open("query.png") as query:
        similar = table.search(query).limit(5).to_list()
    ```
    """

    # Table metadata can select a model and region. Credentials come from the
    # application, so reject settings such as a profile name or role ARN.
    model_config = ConfigDict(extra="forbid")

    name: Literal["amazon.titan-embed-image-v1", "cohere.embed-v4:0"] = (
        "amazon.titan-embed-image-v1"
    )

    def ndims(self) -> int:
        return 1024 if self.name == "amazon.titan-embed-image-v1" else 1536

    def compute_source_embeddings(
        self, images: Union[IMAGES, os.PathLike, List[os.PathLike]]
    ) -> list[list[float] | None]:
        return self._embed_sources(images, max_retries=0)

    def compute_query_embeddings(self, query: "str | Image") -> list[list[float]]:
        return self._embed_query(query, max_retries=0)

    # A transient failure can retry its own request without replaying earlier
    # images or repeating local image encoding and response parsing.
    def compute_source_embeddings_with_retry(
        self, images: Union[IMAGES, os.PathLike, List[os.PathLike]], *args, **kwargs
    ) -> list[list[float] | None]:
        if self._overrides(BedrockImage, "compute_source_embeddings"):
            return super().compute_source_embeddings_with_retry(images, *args, **kwargs)
        return self._embed_sources(images, max_retries=self.max_retries)

    def compute_query_embeddings_with_retry(
        self, query: "str | Image", *args, **kwargs
    ) -> list[list[float]]:
        if self._overrides(BedrockImage, "compute_query_embeddings"):
            return super().compute_query_embeddings_with_retry(query, *args, **kwargs)
        return self._embed_query(query, max_retries=self.max_retries)

    def _embed_sources(
        self, images: Union[IMAGES, os.PathLike, List[os.PathLike]], *, max_retries: int
    ) -> list[list[float] | None]:
        values = (
            [images]
            if isinstance(images, (bytes, os.PathLike))
            else self.sanitize_input(images)
        )

        failed = threading.Event()

        def embed_one(image) -> list[float]:
            image_bytes = (
                Path(os.fsdecode(image)).read_bytes()
                if isinstance(image, (str, os.PathLike))
                else image
            )
            image_module = attempt_import_or_raise("PIL.Image", "pillow")
            with image_module.open(io.BytesIO(image_bytes)) as decoded:
                payload = self._image_payload(image_bytes, decoded.format)
            return self._embed(
                payload,
                input_type="search_document",
                max_retries=max_retries,
                stop=failed,
            )

        return self._embed_each(list(values), embed_one, failed)

    def _embed_query(
        self, query: "str | Image", *, max_retries: int
    ) -> list[list[float]]:
        if isinstance(query, str):
            payload = (
                {"inputText": query}
                if self.name == "amazon.titan-embed-image-v1"
                else {"texts": [query]}
            )
        else:
            image_module = attempt_import_or_raise("PIL.Image", "pillow")
            if not isinstance(query, image_module.Image):
                raise TypeError("Bedrock image queries must be text or a Pillow image")
            with io.BytesIO() as buffer:
                query.convert("RGB").save(buffer, format="PNG")
                payload = self._image_payload(buffer.getvalue(), "PNG")
        return [
            self._embed(payload, input_type="search_query", max_retries=max_retries)
        ]

    def _image_payload(self, image_bytes: bytes, image_format: str | None) -> dict:
        encoded = base64.b64encode(image_bytes).decode("ascii")
        if self.name == "amazon.titan-embed-image-v1":
            if image_format not in ("JPEG", "PNG"):
                raise ValueError(
                    "Titan Multimodal Embeddings accepts PNG and JPEG images"
                )
            return {"inputImage": encoded}

        if image_format not in ("JPEG", "PNG", "WEBP", "GIF"):
            raise ValueError("Cohere Embed v4 accepts PNG, JPEG, WebP, and GIF images")
        return {"images": [f"data:image/{image_format.lower()};base64,{encoded}"]}

    def _embed(
        self,
        payload: dict,
        *,
        input_type: str,
        max_retries: int,
        stop: threading.Event | None = None,
    ) -> list[float]:
        is_cohere = self.name == "cohere.embed-v4:0"
        if is_cohere:
            payload["input_type"] = input_type
            payload["embedding_types"] = ["float"]

        response = self._invoke_model(
            json.dumps(payload), max_retries=max_retries, stop=stop
        )
        if is_cohere:
            return _extract_single_cohere_embedding(response, nested_float=True)
        return _extract_single_titan_embedding(response)

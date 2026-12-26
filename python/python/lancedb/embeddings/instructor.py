# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from functools import partial
from typing import List, Optional, Tuple, Union

import numpy as np
from pydantic import Field

from ..util import attempt_import_or_raise
from .base import TextEmbeddingFunction
from .registry import register
from .utils import TEXT, _FLOAT32_MAX, _outside_float32_range, weak_lru

_ModelSettings = Tuple[str, str, bool]


def _validate_group_embeddings(
    cls_name: str, res: object, expected_count: int
) -> List[List[float]]:
    """Validate that a group response is a 2D numeric matrix matching expected_count."""
    if isinstance(res, np.ndarray):
        if (
            np.ma.is_masked(res)
            or res.ndim != 2
            or res.shape[1] == 0
            or res.dtype.kind not in ("i", "u", "f")
        ):
            raise ValueError(
                f"{cls_name} returned invalid {res.ndim}D embeddings with "
                f"shape {res.shape} and dtype {res.dtype} for {expected_count} texts"
            )
        if res.shape[0] != expected_count:
            raise ValueError(
                f"{cls_name} returned {res.shape[0]} embeddings for "
                f"{expected_count} texts"
            )
        if not np.isfinite(res).all():
            raise ValueError(
                f"{cls_name} returned non-finite embedding values for "
                f"{expected_count} texts"
            )
        if _outside_float32_range(res):
            raise ValueError(
                f"{cls_name} returned embeddings outside the float32 range"
            )
        return res.tolist()

    encoded = res.tolist() if hasattr(res, "tolist") else res
    if not isinstance(encoded, list):
        raise ValueError(
            f"{cls_name} returned a non-2D embeddings payload for "
            f"{expected_count} texts"
        )
    if len(encoded) != expected_count:
        raise ValueError(
            f"{cls_name} returned {len(encoded)} embeddings for {expected_count} texts"
        )
    expected_width: Optional[int] = None
    for row in encoded:
        if not isinstance(row, list) or len(row) == 0:
            raise ValueError(
                f"{cls_name} returned invalid non-2D embeddings for "
                f"{expected_count} texts"
            )
        if expected_width is None:
            expected_width = len(row)
        elif len(row) != expected_width:
            raise ValueError(
                f"{cls_name} returned inconsistent embedding widths for "
                f"{expected_count} texts"
            )
        if not all(
            isinstance(value, (int, float, np.integer, np.floating))
            and not isinstance(value, (bool, np.bool_, np.timedelta64))
            for value in row
        ):
            raise ValueError(
                f"{cls_name} returned non-numeric embedding values for "
                f"{expected_count} texts"
            )
        if not all(-np.inf < value < np.inf for value in row):
            raise ValueError(
                f"{cls_name} returned non-finite embedding values for "
                f"{expected_count} texts"
            )
        if not all(
            isinstance(value, np.float16) or -_FLOAT32_MAX <= value <= _FLOAT32_MAX
            for value in row
        ):
            raise ValueError(
                f"{cls_name} returned embeddings outside the float32 range"
            )
    return encoded


@register("instructor", safe_to_restore=True)
class InstructorEmbeddingFunction(TextEmbeddingFunction):
    """
    An embedding function for Instructor models, run with sentence-transformers (2.4
    or later). Each text is embedded with an instruction, which is prepended to the
    text and left out of the pooling. Instructor models
    support multi-task learning, and can be used for a variety of tasks, including
    text classification, sentence similarity, and document retrieval. If you want to
    calculate customized embeddings for specific sentences, you may follow the unified
    template to write instructions:
        "Represent the `domain` `text_type` for `task_objective`":

        * domain is optional, and it specifies the domain of the text, e.g., science,
          finance, medicine, etc.
        * text_type is required, and it specifies the encoding unit, e.g., sentence,
          document, paragraph, etc.
        * task_objective is optional, and it specifies the objective of embedding,
          e.g., retrieve a document, classify the sentence, etc.

    For example, if you want to calculate embeddings for a document, you may write the
    instruction as follows:
        "Represent the document for retrieval"

    Parameters
    ----------
    name : str
        The name of the model to use. Available models are listed at
        https://github.com/xlang-ai/instructor-embedding#model-list;
        The default model is hkunlp/instructor-base
    batch_size : int, default 32
        The batch size to use when generating embeddings
    device : str, default "cpu"
        The device to use when generating embeddings
    show_progress_bar : bool, default True
        Whether to show a progress bar when generating embeddings
    normalize_embeddings : bool, default True
        Whether to normalize the embeddings
    quantize : bool, default False
        Whether to quantize the model
    source_instruction : str, default "represent the document for retrieval"
        The instruction for the source column
    query_instruction : str, default "represent the document for retrieving the most
        similar documents"
        The instruction for the query

    Examples
    --------

    import lancedb
    from lancedb.pydantic import LanceModel, Vector
    from lancedb.embeddings import get_registry, InstructorEmbeddingFunction

    instructor = get_registry().get("instructor").create(
        source_instruction="represent the document for retrieval",
        query_instruction="represent the document for retrieving the most "
                          "similar documents"
    )

    class Schema(LanceModel):
        vector: Vector(instructor.ndims()) = instructor.VectorField()
        text: str = instructor.SourceField()

    db = lancedb.connect("~/.lancedb")
    tbl = db.create_table("test", schema=Schema, mode="overwrite")

    texts = [{"text": "Capitalism has been dominant in the Western world since the "
                      "end of feudalism, but most feel[who?] that..."},
            {"text": "The disparate impact theory is especially controversial under "
                     "the Fair Housing Act because the Act..."},
            {"text": "Disparate impact in United States labor law refers to practices "
                     "in employment, housing, and other areas that.."}]

    tbl.add(texts)

    """

    name: str = "hkunlp/instructor-base"
    batch_size: int = Field(default=32, gt=0)
    device: str = "cpu"
    show_progress_bar: bool = True
    normalize_embeddings: bool = True
    quantize: bool = False
    # convert_to_numpy: bool = True # Hardcoding this as numpy can be ingested directly

    source_instruction: str = "represent the document for retrieval"
    query_instruction: str = (
        "represent the document for retrieving the most similar documents"
    )

    def loaded_models(self) -> List[Tuple[str, Optional[str]]]:
        # sentence-transformers imports the modules a local model directory
        # names. Any non-default model needs approval, as it did when models
        # loaded through InstructorEmbedding.
        return [] if self._uses_default("name") else [(self.name, None)]

    def _model_settings(self) -> _ModelSettings:
        return self.name, self.device, self.quantize

    def ndims(self):
        return self._dimensions(self._model_settings())

    @weak_lru(maxsize=1)
    def _dimensions(self, settings: _ModelSettings):
        return len(self.generate_embeddings(["foo"])[0])

    def compute_query_embeddings(self, query: str, *args, **kwargs) -> List[np.array]:
        return self.generate_embeddings([query], instruction=self.query_instruction)

    def compute_source_embeddings(
        self, texts: TEXT, *args, **kwargs
    ) -> List[Optional[np.array]]:
        return self._embed_non_null(
            texts,
            partial(self.generate_embeddings, instruction=self.source_instruction),
        )

    def generate_embeddings(
        self,
        texts: Union[TEXT, List[Union[str, List[str]]]],
        instruction: Optional[str] = None,
    ) -> List:
        """
        Embed each text with an instruction. An item is either a text, embedded with
        `instruction` (the source instruction by default), or an
        `[instruction, text]` pair.
        """
        if instruction is None:
            instruction = self.source_instruction
        pairs = []
        for text in self.sanitize_input(texts):
            if isinstance(text, (list, tuple)):
                if len(text) != 2 or not all(isinstance(part, str) for part in text):
                    raise ValueError("Pairs must contain instruction and text strings")
                pairs.append((text[0], text[1]))
            else:
                if not isinstance(text, str) or not isinstance(instruction, str):
                    raise ValueError("Instruction and text must be strings")
                pairs.append((instruction, text))
        if not pairs:
            return []
        model = self.get_model()
        embeddings = [None] * len(pairs)
        expected_width = None
        # sentence-transformers takes one prompt per call, so the texts of each
        # instruction are encoded together and put back in input order.
        groups: dict[str, list[int]] = {}
        for i, (prompt, _) in enumerate(pairs):
            groups.setdefault(prompt, []).append(i)
        for prompt, indices in groups.items():
            # As in InstructorEmbedding, the instruction is joined to the stripped
            # text with no separator.
            res = model.encode(
                [pairs[i][1].strip() for i in indices],
                prompt=prompt,
                batch_size=self.batch_size,
                show_progress_bar=self.show_progress_bar,
                normalize_embeddings=self.normalize_embeddings,
            )
            # A group must return one 2D numeric embedding per text. Otherwise
            # 1D outputs or zip() can drop embeddings or store scalars.
            encoded = _validate_group_embeddings(type(self).__name__, res, len(indices))
            width = len(encoded[0])
            if expected_width is None:
                expected_width = width
            elif width != expected_width:
                raise ValueError(
                    f"{type(self).__name__} returned inconsistent embedding widths "
                    "across instruction groups"
                )
            for i, embedding in zip(indices, encoded):
                embeddings[i] = embedding
        return embeddings

    def get_model(self):
        # Equal providers share a cache but can change independently.
        return self._load_model(self._model_settings())

    @weak_lru(maxsize=1)
    def _load_model(self, settings: _ModelSettings):
        name, device, quantize = settings
        sentence_transformers = attempt_import_or_raise(
            "sentence_transformers", "sentence-transformers"
        )
        torch = attempt_import_or_raise("torch", "torch")

        model = sentence_transformers.SentenceTransformer(name, device=device)
        # Instructor models pool only the text's tokens. sentence-transformers sets
        # this itself only for the hkunlp/instructor-{base,large,xl} names.
        model.set_pooling_include_prompt(False)
        if quantize:
            if (
                "qnnpack" in torch.backends.quantized.supported_engines
            ):  # fix for https://github.com/pytorch/pytorch/issues/29327
                torch.backends.quantized.engine = "qnnpack"
            model = torch.quantization.quantize_dynamic(
                model, {torch.nn.Linear}, dtype=torch.qint8
            )
        return model

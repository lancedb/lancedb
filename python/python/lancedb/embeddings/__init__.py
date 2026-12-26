# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


# ruff: noqa: F401
from .base import (
    EmbeddingFunction,
    EmbeddingFunctionConfig,
    ImageEmbeddingFunction,
    TextEmbeddingFunction,
    UntrustedEmbeddingConfigError,
)
from .bedrock import BedrockImage, BedRockText
from .cohere import CohereEmbeddingFunction
from .gemini_text import GeminiMultimodal, GeminiText
from .instructor import InstructorEmbeddingFunction
from .oci_genai import OCIGenAIEmbeddings
from .ollama import OllamaEmbeddings
from .open_clip import OpenClipEmbeddings
from .openai import OpenAIEmbeddings
from .assetfeed import AssetFeedEmbeddings
from .hopscotch import HopscotchEmbeddings
from .martllm import MartLLMEmbeddings
from .nvidia import NvidiaEmbeddings
from .trustedrouter import TrustedRouterEmbeddings
from .registry import EmbeddingFunctionRegistry, get_registry, register
from .sentence_transformers import SentenceTransformerEmbeddings
from .gte import GteEmbeddings
from .transformers import TransformersEmbeddingFunction, ColbertEmbeddings
from .pylate import PylateEmbeddings
from .imagebind import ImageBindEmbeddings
from .jinaai import JinaEmbeddings
from .watsonx import WatsonxEmbeddings
from .voyageai import VoyageAIEmbeddingFunction
from .colpali import ColPaliEmbeddings
from .siglip import SigLipEmbeddings
from .twelvelabs import TwelveLabsEmbeddingFunction

# The API reference renders this package with a single mkdocstrings directive,
# which only picks up names listed here. New embedding functions must be added
# to both the imports above and this list, or they will silently go undocumented.
__all__ = [
    "EmbeddingFunction",
    "EmbeddingFunctionConfig",
    "ImageEmbeddingFunction",
    "TextEmbeddingFunction",
    "UntrustedEmbeddingConfigError",
    "EmbeddingFunctionRegistry",
    "get_registry",
    "register",
    "SentenceTransformerEmbeddings",
    "OpenAIEmbeddings",
    "AssetFeedEmbeddings",
    "HopscotchEmbeddings",
    "MartLLMEmbeddings",
    "NvidiaEmbeddings",
    "TrustedRouterEmbeddings",
    "OpenClipEmbeddings",
    "BedRockText",
    "BedrockImage",
    "CohereEmbeddingFunction",
    "GeminiText",
    "GeminiMultimodal",
    "GteEmbeddings",
    "InstructorEmbeddingFunction",
    "JinaEmbeddings",
    "OCIGenAIEmbeddings",
    "OllamaEmbeddings",
    "TransformersEmbeddingFunction",
    "ColbertEmbeddings",
    "PylateEmbeddings",
    "VoyageAIEmbeddingFunction",
    "WatsonxEmbeddings",
    "ColPaliEmbeddings",
    "ImageBindEmbeddings",
    "SigLipEmbeddings",
    "TwelveLabsEmbeddingFunction",
]

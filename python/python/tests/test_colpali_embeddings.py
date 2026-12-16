# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
from dataclasses import dataclass
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest

from lancedb.embeddings import colpali

# The registry decorator exposes the base embedding type to Pyright.
ColPaliEmbeddings = cast(Any, colpali.ColPaliEmbeddings)


@dataclass(frozen=True)
class _DType:
    name: str

    def __repr__(self) -> str:
        return f"torch.{self.name}"


@dataclass
class BitsAndBytesConfig:
    bnb_4bit_compute_dtype: _DType = _DType("bfloat16")
    load_in_4bit: bool = True

    def to_dict(self) -> dict[str, object]:
        return {
            "bnb_4bit_compute_dtype": self.bnb_4bit_compute_dtype,
            "load_in_4bit": self.load_in_4bit,
        }


@pytest.fixture
def colpali_loaders(monkeypatch):
    from_pretrained = MagicMock()
    lambda_pooler = MagicMock()
    modules = {
        "torch": {"bfloat16": _DType("bfloat16")},
        "transformers": {"BitsAndBytesConfig": BitsAndBytesConfig},
        "colpali_engine": {
            "models": SimpleNamespace(
                ColQwen2_5=SimpleNamespace(from_pretrained=from_pretrained),
                ColQwen2_5_Processor=SimpleNamespace(from_pretrained=MagicMock()),
            ),
        },
        "colpali_engine.compression.token_pooling": {
            "HierarchicalTokenPooler": MagicMock(),
            "LambdaTokenPooler": lambda_pooler,
        },
    }
    for name, attributes in modules.items():
        module = ModuleType(name)
        module.__dict__.update(attributes)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(colpali, "is_flash_attn_2_available", lambda: False)

    ColPaliEmbeddings._load_model_cached.cache_clear()
    yield from_pretrained, lambda_pooler
    ColPaliEmbeddings._load_model_cached.cache_clear()


def test_colpali_caches_equivalent_quantization_configs(colpali_loaders):
    from_pretrained, _ = colpali_loaders
    cfg = BitsAndBytesConfig()

    ColPaliEmbeddings(device="cpu", quantization_config=cfg)
    ColPaliEmbeddings(device="cpu", quantization_config=cfg)
    ColPaliEmbeddings(device="cpu", quantization_config=BitsAndBytesConfig())
    assert from_pretrained.call_count == 1
    assert from_pretrained.call_args_list[0].kwargs["quantization_config"] is cfg

    other_cfg = BitsAndBytesConfig(bnb_4bit_compute_dtype=_DType("float32"))
    ColPaliEmbeddings(device="cpu", quantization_config=other_cfg)
    assert from_pretrained.call_count == 2
    assert from_pretrained.call_args_list[1].kwargs["quantization_config"] is other_cfg


@pytest.mark.parametrize("invalid_config", [{"load_in_4bit": True}, "4bit"])
def test_colpali_rejects_invalid_quantization_configs(colpali_loaders, invalid_config):
    from_pretrained, _ = colpali_loaders

    with pytest.raises(
        ValueError, match="quantization_config must be a BitsAndBytesConfig"
    ):
        ColPaliEmbeddings(device="cpu", quantization_config=invalid_config)
    from_pretrained.assert_not_called()


def test_colpali_bypasses_cache_when_quantization_config_cannot_be_serialized(
    colpali_loaders,
):
    class UnserializableConfig(BitsAndBytesConfig):
        def to_dict(self) -> dict[str, object]:
            raise TypeError("Cannot serialize this config")

    from_pretrained, _ = colpali_loaders
    cfg = UnserializableConfig()

    ColPaliEmbeddings(device="cpu", quantization_config=cfg)
    ColPaliEmbeddings(device="cpu", quantization_config=cfg)

    assert from_pretrained.call_count == 2
    assert all(
        call.kwargs["quantization_config"] is cfg
        for call in from_pretrained.call_args_list
    )


def test_colpali_bypasses_cache_for_unhashable_pooling_callable(colpali_loaders):
    @dataclass
    class PoolingFunc:
        def __call__(self, embeddings):
            return embeddings

    from_pretrained, lambda_pooler = colpali_loaders
    pooling_func = PoolingFunc()

    for _ in range(2):
        ColPaliEmbeddings(
            device="cpu", pooling_strategy="lambda", pooling_func=pooling_func
        )

    assert from_pretrained.call_count == 2
    assert lambda_pooler.call_count == 2
    assert all(
        call.kwargs["pool_func"] is pooling_func
        for call in lambda_pooler.call_args_list
    )

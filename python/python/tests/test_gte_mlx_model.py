# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import importlib
import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import numpy as np
import pytest


def _make_fake_mlx_modules() -> tuple[ModuleType, ModuleType, ModuleType]:
    mlx_pkg = ModuleType("mlx")
    mlx_core = ModuleType("mlx.core")
    mlx_nn = ModuleType("mlx.nn")

    def _safe_log(arr: Any) -> np.ndarray:
        with np.errstate(divide="ignore"):
            return np.log(arr)

    mlx_core.array = np.array  # type: ignore[attr-defined]
    mlx_core.float32 = np.float32  # type: ignore[attr-defined]
    mlx_core.abs = np.abs  # type: ignore[attr-defined]
    mlx_core.max = np.max  # type: ignore[attr-defined]
    mlx_core.multiply = np.multiply  # type: ignore[attr-defined]
    mlx_core.arange = np.arange  # type: ignore[attr-defined]
    mlx_core.broadcast_to = np.broadcast_to  # type: ignore[attr-defined]
    mlx_core.log = _safe_log  # type: ignore[attr-defined]
    mlx_core.expand_dims = np.expand_dims  # type: ignore[attr-defined]
    mlx_core.tanh = np.tanh  # type: ignore[attr-defined]
    mlx_core.where = np.where  # type: ignore[attr-defined]
    mlx_core.linalg = SimpleNamespace(norm=np.linalg.norm)  # type: ignore[attr-defined]

    class _FakeModule:
        def __init__(self) -> None:
            self._module_initialized = True

        def load_weights(self, path: str) -> None:
            self.loaded_weights_path = path

    class _FakeMultiHeadAttention(_FakeModule):
        def __init__(self, dims: int, num_heads: int, bias: bool = True) -> None:
            super().__init__()
            self.dims = dims
            self.num_heads = num_heads
            self.bias = bias

        def __call__(
            self, q: np.ndarray, k: np.ndarray, v: np.ndarray, mask: Any = None
        ) -> np.ndarray:
            return q

    class _FakeLayerNorm(_FakeModule):
        def __init__(self, dims: int, eps: float = 1e-12) -> None:
            super().__init__()
            self.dims = dims
            self.eps = eps

        def __call__(self, x: np.ndarray) -> np.ndarray:
            return x

    class _FakeLinear(_FakeModule):
        def __init__(self, in_dims: int, out_dims: int) -> None:
            super().__init__()
            self.in_dims = in_dims
            self.out_dims = out_dims

        def __call__(self, x: np.ndarray) -> np.ndarray:
            return np.zeros((*x.shape[:-1], self.out_dims), dtype=np.float32)

    class _FakeGELU(_FakeModule):
        def __call__(self, x: np.ndarray) -> np.ndarray:
            return x

    class _FakeEmbedding(_FakeModule):
        def __init__(self, num_embeddings: int, dims: int) -> None:
            super().__init__()
            self.num_embeddings = num_embeddings
            self.dims = dims

        def __call__(self, ids: np.ndarray) -> np.ndarray:
            return np.zeros((*ids.shape, self.dims), dtype=np.float32)

    mlx_nn.Module = _FakeModule  # type: ignore[attr-defined]
    mlx_nn.MultiHeadAttention = _FakeMultiHeadAttention  # type: ignore[attr-defined]
    mlx_nn.LayerNorm = _FakeLayerNorm  # type: ignore[attr-defined]
    mlx_nn.Linear = _FakeLinear  # type: ignore[attr-defined]
    mlx_nn.GELU = _FakeGELU  # type: ignore[attr-defined]
    mlx_nn.Embedding = _FakeEmbedding  # type: ignore[attr-defined]

    mlx_pkg.core = mlx_core  # type: ignore[attr-defined]
    mlx_pkg.nn = mlx_nn  # type: ignore[attr-defined]
    return mlx_pkg, mlx_core, mlx_nn


def _make_fake_hf_and_transformers(model_dir: Path) -> tuple[ModuleType, ModuleType]:
    hf_mod = ModuleType("huggingface_hub")
    hf_mod.snapshot_download = lambda repo_id: str(model_dir)  # type: ignore[attr-defined]

    transformers_mod = ModuleType("transformers")

    class _FakeTokenizer:
        @classmethod
        def from_pretrained(cls, name: str) -> "_FakeTokenizer":
            return cls()

        def __call__(
            self,
            input_text: list[str],
            return_tensors: str = "np",
            padding: bool = True,
            truncation: bool = False,
            max_length: int | None = None,
        ) -> dict[str, np.ndarray]:
            batch = len(input_text)
            return {
                "input_ids": np.ones((batch, 3), dtype=np.int64),
                "token_type_ids": np.zeros((batch, 3), dtype=np.int64),
                "attention_mask": np.ones((batch, 3), dtype=np.int64),
            }

    transformers_mod.BertTokenizer = _FakeTokenizer  # type: ignore[attr-defined]
    return hf_mod, transformers_mod


@pytest.fixture
def gte_mlx_module(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    config_path = tmp_path / "config.json"
    config_path.write_text(
        json.dumps(
            {
                "dim": 4,
                "num_attention_heads": 1,
                "num_hidden_layers": 1,
                "vocab_size": 16,
                "max_position_embeddings": 8,
            }
        )
    )

    hf_mod, transformers_mod = _make_fake_hf_and_transformers(tmp_path)
    monkeypatch.setitem(sys.modules, "huggingface_hub", hf_mod)
    monkeypatch.setitem(sys.modules, "transformers", transformers_mod)

    mlx_pkg, mlx_core, mlx_nn = _make_fake_mlx_modules()
    monkeypatch.setitem(sys.modules, "mlx", mlx_pkg)
    monkeypatch.setitem(sys.modules, "mlx.core", mlx_core)
    monkeypatch.setitem(sys.modules, "mlx.nn", mlx_nn)

    mod_name = "lancedb.embeddings.gte_mlx_model"
    embeddings_pkg = importlib.import_module("lancedb.embeddings")
    attr_name = "gte_mlx_model"
    had_pkg_attr = hasattr(embeddings_pkg, attr_name)
    previous_pkg_attr = getattr(embeddings_pkg, attr_name, None)
    if had_pkg_attr:
        delattr(embeddings_pkg, attr_name)
    previous = sys.modules.pop(mod_name, None)
    mod = importlib.import_module(mod_name)
    try:
        yield mod
    finally:
        sys.modules.pop(mod_name, None)
        if previous is not None:
            sys.modules[mod_name] = previous
        if had_pkg_attr:
            setattr(embeddings_pkg, attr_name, previous_pkg_attr)
        elif hasattr(embeddings_pkg, attr_name):
            delattr(embeddings_pkg, attr_name)


def test_model_run_returns_normalized_embeddings_without_leak(
    gte_mlx_module: Any, monkeypatch: pytest.MonkeyPatch
):
    model = gte_mlx_module.Model()
    assert not hasattr(model, "embeddings")

    mx = gte_mlx_module.mx
    hidden = np.array(
        [
            [[3.0, 4.0, 0.0, 0.0], [3.0, 4.0, 0.0, 0.0], [3.0, 4.0, 0.0, 0.0]],
            [[0.0, 0.0, 5.0, 12.0], [0.0, 0.0, 5.0, 12.0], [0.0, 0.0, 5.0, 12.0]],
        ],
        dtype=np.float32,
    )
    monkeypatch.setattr(
        model,
        "model",
        lambda **tokens: (mx.array(hidden), None),
    )

    result = model.run(["alpha", "beta"])

    assert isinstance(result, np.ndarray)
    assert result.dtype == np.float32
    assert result.shape == (2, 4)
    np.testing.assert_allclose(np.linalg.norm(result, axis=1), 1.0, atol=1e-6)
    np.testing.assert_allclose(
        result,
        np.array(
            [
                [0.6, 0.8, 0.0, 0.0],
                [0.0, 0.0, 5.0 / 13.0, 12.0 / 13.0],
            ],
            dtype=np.float32,
        ),
        atol=1e-6,
    )
    assert not hasattr(model, "embeddings")


def test_bert_modules_call_super_init(
    gte_mlx_module: Any, monkeypatch: pytest.MonkeyPatch
):
    initialized_types: list[type] = []
    orig_init = gte_mlx_module.nn.Module.__init__

    def tracked_init(self: Any, *args: Any, **kwargs: Any) -> Any:
        initialized_types.append(type(self))
        return orig_init(self, *args, **kwargs)

    monkeypatch.setattr(gte_mlx_module.nn.Module, "__init__", tracked_init)

    config = gte_mlx_module.ModelConfig(
        dim=4,
        num_attention_heads=1,
        num_hidden_layers=1,
        vocab_size=16,
        max_position_embeddings=8,
    )
    bert = gte_mlx_module.Bert(config)

    assert gte_mlx_module.Bert in initialized_types
    assert gte_mlx_module.BertEmbeddings in initialized_types
    assert isinstance(bert, gte_mlx_module.nn.Module)
    assert isinstance(bert.embeddings, gte_mlx_module.nn.Module)


def test_pool_ignores_nonfinite_padding(gte_mlx_module):
    hidden = np.array(
        [[[1.0, 2.0], [np.nan, np.inf]], [[np.nan, np.nan], [np.nan, np.nan]]]
    )
    mask = np.array([[1.0, 0.0], [0.0, 0.0]])
    pooled = gte_mlx_module.average_pool(hidden, mask)
    np.testing.assert_array_equal(pooled, [[1.0, 2.0], [0.0, 0.0]])


def test_average_pool_clamps_zero_attention_mask(gte_mlx_module: Any):
    mx = gte_mlx_module.mx
    hidden = np.array(
        [
            [
                [2.0, 4.0, 6.0, 8.0],
                [4.0, 8.0, 12.0, 16.0],
                [100.0, 100.0, 100.0, 100.0],
            ],
            [[1.0, 2.0, 3.0, 4.0], [5.0, 6.0, 7.0, 8.0], [9.0, 10.0, 11.0, 12.0]],
        ],
        dtype=np.float32,
    )
    attention_mask = np.array(
        [
            [1.0, 1.0, 0.0],
            [0.0, 0.0, 0.0],
        ],
        dtype=np.float32,
    )

    pooled = np.array(
        gte_mlx_module.average_pool(mx.array(hidden), mx.array(attention_mask))
    )

    assert pooled.shape == (2, 4)
    assert pooled.dtype == np.float32
    assert np.all(np.isfinite(pooled))
    np.testing.assert_allclose(pooled[0], [3.0, 6.0, 9.0, 12.0], atol=1e-6)
    np.testing.assert_allclose(pooled[1], [0.0, 0.0, 0.0, 0.0], atol=1e-6)


def test_model_run_handles_zero_attention_mask_and_zero_vectors(
    gte_mlx_module: Any, monkeypatch: pytest.MonkeyPatch
):
    model = gte_mlx_module.Model()
    mx = gte_mlx_module.mx

    # Case 1: all-zero attention mask for row 1, normal mask for row 0.
    hidden_non_zero = np.array(
        [
            [[3.0, 4.0, 0.0, 0.0], [3.0, 4.0, 0.0, 0.0], [3.0, 4.0, 0.0, 0.0]],
            [[5.0, 6.0, 7.0, 8.0], [5.0, 6.0, 7.0, 8.0], [5.0, 6.0, 7.0, 8.0]],
        ],
        dtype=np.float32,
    )
    monkeypatch.setattr(
        model,
        "tokenizer",
        lambda texts, return_tensors="np", padding=True, **kwargs: {
            "input_ids": np.ones((len(texts), 3), dtype=np.int64),
            "token_type_ids": np.zeros((len(texts), 3), dtype=np.int64),
            "attention_mask": np.array([[1, 1, 1], [0, 0, 0]], dtype=np.int64),
        },
    )
    monkeypatch.setattr(
        model,
        "model",
        lambda **tokens: (mx.array(hidden_non_zero), None),
    )

    result_zero_mask = model.run(["valid", "masked"])
    assert result_zero_mask.dtype == np.float32
    assert result_zero_mask.shape == (2, 4)
    assert np.all(np.isfinite(result_zero_mask))
    np.testing.assert_allclose(result_zero_mask[0], [0.6, 0.8, 0.0, 0.0], atol=1e-6)
    np.testing.assert_allclose(result_zero_mask[1], [0.0, 0.0, 0.0, 0.0], atol=1e-6)

    # Case 2: non-zero attention mask with all-zero hidden states (zero vector norm).
    hidden_zero = np.zeros((2, 3, 4), dtype=np.float32)
    monkeypatch.setattr(
        model,
        "tokenizer",
        lambda texts, return_tensors="np", padding=True, **kwargs: {
            "input_ids": np.ones((len(texts), 3), dtype=np.int64),
            "token_type_ids": np.zeros((len(texts), 3), dtype=np.int64),
            "attention_mask": np.ones((len(texts), 3), dtype=np.int64),
        },
    )
    monkeypatch.setattr(
        model,
        "model",
        lambda **tokens: (mx.array(hidden_zero), None),
    )

    result_zero_vec = model.run(["zero_a", "zero_b"])
    assert result_zero_vec.dtype == np.float32
    assert result_zero_vec.shape == (2, 4)
    assert np.all(np.isfinite(result_zero_vec))
    np.testing.assert_allclose(result_zero_vec, 0.0, atol=1e-6)


def test_model_run_normalizes_tiny_nonzero_vectors(
    gte_mlx_module: Any, monkeypatch: pytest.MonkeyPatch
):
    model = gte_mlx_module.Model()
    mx = gte_mlx_module.mx
    hidden_tiny = np.array(
        [
            [
                [3e-14, 4e-14, 0.0, 0.0],
                [3e-14, 4e-14, 0.0, 0.0],
                [3e-14, 4e-14, 0.0, 0.0],
            ]
        ],
        dtype=np.float32,
    )
    monkeypatch.setattr(
        model,
        "model",
        lambda **tokens: (mx.array(hidden_tiny), None),
    )

    result = model.run(["tiny"])

    assert result.dtype == np.float32
    assert result.shape == (1, 4)
    assert np.all(np.isfinite(result))
    np.testing.assert_allclose(np.linalg.norm(result, axis=1), 1.0, atol=1e-6)
    np.testing.assert_allclose(result[0], [0.6, 0.8, 0.0, 0.0], atol=1e-6)


@pytest.mark.parametrize("normalize", [False, True])
def test_gte_normalization_setting(gte_mlx_module, monkeypatch, normalize):
    from lancedb.embeddings.gte import GteEmbeddings

    model = gte_mlx_module.Model()
    hidden = np.tile(np.array([3.0, 4.0, 0.0, 0.0], dtype=np.float32), (1, 3, 1))
    monkeypatch.setattr(model, "model", lambda **tokens: (hidden, None))
    monkeypatch.setattr(GteEmbeddings, "embedding_model", property(lambda self: model))
    provider = GteEmbeddings.model_construct(mlx=True, normalize=normalize)
    result = provider.generate_embeddings(["hello"])
    expected = [0.6, 0.8, 0.0, 0.0] if normalize else [3.0, 4.0, 0.0, 0.0]
    np.testing.assert_allclose(result, [expected])


def test_model_run_normalizes_extreme_scales(gte_mlx_module, monkeypatch):
    model = gte_mlx_module.Model()
    rows = np.array(
        [[3e20, 4e20, 0, 0], [3e-30, 4e-30, 0, 0], [0, 0, 0, 0]], dtype=np.float32
    )
    hidden = np.repeat(rows[:, None, :], 3, axis=1)
    monkeypatch.setattr(model, "model", lambda **tokens: (hidden, None))
    batch = ["large", "small", "zero"]
    result = model.run(batch)
    np.testing.assert_allclose(
        result, [[0.6, 0.8, 0, 0], [0.6, 0.8, 0, 0], [0, 0, 0, 0]], atol=1e-6
    )
    np.testing.assert_allclose(model.run(batch, normalize=False), rows, rtol=1e-6)


def test_tokenizer_respects_position_limit(gte_mlx_module, monkeypatch):
    model = gte_mlx_module.Model()

    def tokenize(texts, *, padding, return_tensors, truncation=False, max_length=None):
        length = min(12, max_length) if truncation else 12
        return {
            key: np.ones((len(texts), length), dtype=np.int64)
            for key in ("input_ids", "token_type_ids", "attention_mask")
        }

    def encode(**tokens):
        assert tokens["input_ids"].shape == (1, 8)
        return np.ones((1, 8, 4)), None

    monkeypatch.setattr(model, "tokenizer", tokenize)
    monkeypatch.setattr(model, "model", encode)
    assert model.run(["long input"]).shape == (1, 4)

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from lancedb.embeddings import EmbeddingFunctionConfig, colpali, get_registry


@pytest.fixture
def model_loading(mocker):
    # Transformers' BitsAndBytesConfig is a mutable, unhashable dataclass.
    @dataclass
    class BitsAndBytesConfig:
        load_in_8bit: bool = True

    torch = mocker.Mock()
    model = mocker.Mock()
    model.eval.return_value = model
    model.to.return_value = model
    model_class = mocker.Mock()
    model_class.from_pretrained.return_value = model
    processor_class = mocker.Mock()
    dependencies = {
        "torch": torch,
        "transformers": SimpleNamespace(BitsAndBytesConfig=BitsAndBytesConfig),
        "colpali_engine": SimpleNamespace(
            models=SimpleNamespace(
                ColPali=model_class, ColPaliProcessor=processor_class
            )
        ),
    }
    mocker.patch.object(
        colpali,
        "attempt_import_or_raise",
        side_effect=lambda name, *_: dependencies[name],
    )
    mocker.patch.object(colpali, "is_flash_attn_2_available", return_value=False)
    mocker.patch.dict(
        "sys.modules",
        {
            "colpali_engine.compression.token_pooling": SimpleNamespace(
                HierarchicalTokenPooler=mocker.Mock(), LambdaTokenPooler=mocker.Mock()
            )
        },
    )
    colpali.ColPaliEmbeddings._load_model.cache_clear()
    yield BitsAndBytesConfig, model_class
    colpali.ColPaliEmbeddings._load_model.cache_clear()


@pytest.mark.parametrize("device", ["cpu", "cuda:1"])
def test_colpali_accepts_unhashable_quantization_config(model_loading, device):
    config_type, model_class = model_loading
    config = config_type()
    model = model_class.from_pretrained.return_value
    model.to.side_effect = ValueError("Quantized weights cannot be cast")
    func = colpali.ColPaliEmbeddings(
        model_name="vidore/colpali-v1.3",
        device=device,
        pooling_strategy=None,
        quantization_config=config,
    )
    assert model_class.from_pretrained.call_args.kwargs["quantization_config"] is config
    assert model_class.from_pretrained.call_args.kwargs["device_map"] == {"": device}
    model.to.assert_not_called()
    assert func._model is model_class.from_pretrained.return_value


def test_colpali_reuses_unquantized_model(model_loading):
    _, model_class = model_loading
    kwargs = dict(model_name="vidore/colpali-v1.3", device="cpu", pooling_strategy=None)
    first = colpali.ColPaliEmbeddings(**kwargs)
    second = colpali.ColPaliEmbeddings(**kwargs)
    assert first._model is second._model
    model_class.from_pretrained.assert_called_once()
    assert "device_map" not in model_class.from_pretrained.call_args.kwargs
    assert first._model.to.call_count == 2


@pytest.mark.parametrize("deep", [False, True])
@pytest.mark.parametrize("vector", [[0, 1], [0, 1, 0]])
def test_colpali_model_copy_matches_metadata(mocker, vector, deep):
    from contextlib import nullcontext
    from functools import lru_cache

    import numpy as np

    original_name = "vidore/colpali-v1.3"
    updated_name = "vidore/colqwen2-v1.0"
    torch = SimpleNamespace(no_grad=nullcontext, nan_to_num=lambda x: x)
    mocker.patch.object(colpali, "attempt_import_or_raise", return_value=torch)
    cls = colpali.ColPaliEmbeddings

    def load(name, dtype, device, *args):
        output = [1, 0] if name == original_name else vector
        model = mocker.Mock(device=device, return_value=np.array([[output]]))
        processor = mocker.Mock()
        batch = {"attention_mask": [[1]]}
        processor.process_queries.return_value.to.return_value = batch
        processor.process_images.return_value.to.return_value = batch
        return model, processor, None

    mocker.patch.object(cls, "_load_model", staticmethod(lru_cache(maxsize=1)(load)))
    mocker.patch.object(cls, "_prepare_images", return_value=["image"])
    mocker.patch.object(
        cls, "_process_embeddings", side_effect=lambda x, *a, **kw: x.tolist()
    )
    original = cls.create(model_name=original_name, device="cpu", pooling_strategy=None)
    assert original.ndims() == 2
    cached = cls.create(model_name=updated_name, device="cpu", pooling_strategy=None)
    copied = original.model_copy(update={"model_name": updated_name}, deep=deep)
    if deep:
        assert copied._model is not cached._model
    else:
        assert copied._model is cached._model
    config = EmbeddingFunctionConfig(
        function=copied, source_column="image", vector_column="vector"
    )
    registry = get_registry()
    restored = registry.parse_functions(registry.get_table_metadata([config]))[
        "vector"
    ].function

    for provider in (restored, copied):
        assert provider.ndims() == len(vector)
        assert provider.compute_query_embeddings("query") == [[vector]]
        assert provider.compute_source_embeddings(["image"]) == [[vector]]
    assert copied._processor is not original._processor
    assert original.compute_query_embeddings("query") == [[[1, 0]]]


def test_colpali_deep_copy_keeps_backend_independent(model_loading):
    _, model_class = model_loading
    original = colpali.ColPaliEmbeddings.create(
        model_name="vidore/colpali-v1.3", device="cpu"
    )
    original._processor.settings = []
    copied = original.model_copy(deep=True, update={"device": "cpu"})
    copied._processor.settings.append("changed")
    assert original._processor.settings == []
    assert copied._model is not original._model
    model_class.from_pretrained.assert_called_once()


def test_colpali_model_copy_device_and_pooling(model_loading):
    _, model_class = model_loading
    original = colpali.ColPaliEmbeddings.create(
        model_name="vidore/colpali-v1.3", device="cpu", pooling_strategy=None
    )
    batched = original.model_copy(update={"batch_size": 4})
    assert batched._model is original._model
    model_class.from_pretrained.assert_called_once()

    moved = original.model_copy(update={"device": "cuda"})
    moved._model.to.assert_any_call("cuda")
    pooled = original.model_copy(update={"pooling_strategy": "hierarchical"})
    assert pooled._token_pooler is not None
    assert original._token_pooler is None


def test_colpali_rejects_invalid_quantization_config(model_loading):
    _, model_class = model_loading
    with pytest.raises(ValueError, match="must be a BitsAndBytesConfig"):
        colpali.ColPaliEmbeddings(
            model_name="vidore/colpali-v1.3",
            device="cpu",
            pooling_strategy=None,
            quantization_config={},
        )
    model_class.from_pretrained.assert_not_called()


def test_colpali_forwards_offload_folder(model_loading):
    _, model_class = model_loading
    base_kwargs = dict(
        model_name="vidore/colpali-v1.3", device="cpu", pooling_strategy=None
    )

    colpali.ColPaliEmbeddings(**base_kwargs)
    assert "offload_folder" not in model_class.from_pretrained.call_args.kwargs

    colpali.ColPaliEmbeddings(**base_kwargs, offload_folder="/tmp/colpali-offload")
    assert model_class.from_pretrained.call_count == 2
    assert (
        model_class.from_pretrained.call_args.kwargs["offload_folder"]
        == "/tmp/colpali-offload"
    )


@pytest.mark.parametrize("count", [0, 2])
@pytest.mark.parametrize(
    "method",
    [
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
        "compute_query_embeddings",
    ],
)
def test_colpali_rejects_incorrect_embedding_count(monkeypatch, method, count):
    from lancedb.embeddings.colpali import ColPaliEmbeddings

    provider = ColPaliEmbeddings.model_construct(max_retries=0)
    monkeypatch.setattr(
        ColPaliEmbeddings,
        "generate_image_embeddings",
        lambda self, images: [[[1.0]]] * count,
    )
    monkeypatch.setattr(
        ColPaliEmbeddings,
        "generate_text_embeddings",
        lambda self, texts: [[[1.0]]] * count,
    )
    inputs = "hello" if method == "compute_query_embeddings" else [None, b"image", None]
    with pytest.raises(ValueError, match=f"returned {count} embeddings for 1 inputs"):
        getattr(provider, method)(inputs)


@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
def test_colpali_does_not_encode_null_only_batches(monkeypatch, method):
    from lancedb.embeddings.colpali import ColPaliEmbeddings

    provider = ColPaliEmbeddings.model_construct(max_retries=0)

    def unexpected_encode(self, images):
        pytest.fail("no image should be encoded")

    monkeypatch.setattr(
        ColPaliEmbeddings, "generate_image_embeddings", unexpected_encode
    )
    assert getattr(provider, method)([None, None]) == [None, None]
    assert getattr(provider, method)([]) == []


@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
def test_colpali_single_pil_source(monkeypatch, method):
    from lancedb.embeddings.colpali import ColPaliEmbeddings

    Image = pytest.importorskip("PIL.Image")
    provider = ColPaliEmbeddings.model_construct(max_retries=0)
    calls = []

    def encode(self, images):
        calls.extend(self._prepare_images(images))
        return [[[1.0, 2.0]]]

    monkeypatch.setattr(ColPaliEmbeddings, "generate_image_embeddings", encode)
    with Image.new("RGB", (2, 2)) as image:
        assert getattr(provider, method)(image) == [[[1.0, 2.0]]]
        assert calls == [image]
        assert image.getpixel((0, 0)) == (0, 0, 0)


def test_colpali_prepare_single_pil_image():
    from lancedb.embeddings.colpali import ColPaliEmbeddings

    Image = pytest.importorskip("PIL.Image")
    provider = ColPaliEmbeddings.model_construct()
    with Image.new("RGB", (2, 2)) as image:
        assert provider._prepare_images(image) == [image]
        assert image.getpixel((0, 0)) == (0, 0, 0)


def test_colpali_accepts_unhashable_pooling_callable(model_loading):
    @dataclass
    class Pool:
        def __call__(self, tokens):
            return tokens

    pool = Pool()
    provider = colpali.ColPaliEmbeddings(
        model_name="vidore/colpali-v1.3",
        device="cpu",
        pooling_strategy="lambda",
        pooling_func=pool,
    )
    from colpali_engine.compression.token_pooling import LambdaTokenPooler

    LambdaTokenPooler.assert_called_once_with(pool_func=pool)
    assert provider._token_pooler is LambdaTokenPooler.return_value


@pytest.mark.parametrize(
    "strategy, kwargs",
    [
        ("hierarchial", {}),
        ("lambda", {"pooling_func": 42}),
    ],
)
def test_colpali_invalid_pooling_settings(model_loading, strategy, kwargs):
    _, model_class = model_loading
    with pytest.raises(ValueError, match="pooling_"):
        colpali.ColPaliEmbeddings(
            model_name="vidore/colpali-v1.3",
            device="cpu",
            pooling_strategy=strategy,
            **kwargs,
        )
    model_class.from_pretrained.assert_not_called()


@pytest.mark.parametrize("factor", [0, -1])
def test_colpali_bad_factor(model_loading, factor):
    _, model_class = model_loading
    with pytest.raises(ValueError, match="pool_factor"):
        colpali.ColPaliEmbeddings(
            model_name="vidore/colpali-v1.3", device="cpu", pool_factor=factor
        )
    model_class.from_pretrained.assert_not_called()


@pytest.mark.parametrize("kind", ["text", "image"])
def test_colpali_compensating_chunks(monkeypatch, kind):
    from contextlib import nullcontext

    class Batch(dict):
        def to(self, device):
            return self

    class Model:
        device = "cpu"

        def __call__(self, **kwargs):
            return None

    def process(items):
        return Batch(attention_mask=[1] * len(items))

    provider = colpali.ColPaliEmbeddings.model_construct(batch_size=2)
    provider._model = Model()
    provider._processor = SimpleNamespace(
        process_queries=process, process_images=process
    )
    torch = SimpleNamespace(no_grad=nullcontext, nan_to_num=lambda x: x)
    monkeypatch.setattr(colpali, "attempt_import_or_raise", lambda *_: torch)
    monkeypatch.setattr(type(provider), "_prepare_images", lambda self, images: images)
    counts = iter([1, 3])
    monkeypatch.setattr(
        type(provider),
        "_process_embeddings",
        lambda *args, **kwargs: [[[1.0]]] * next(counts),
    )
    generate = (
        provider.generate_text_embeddings
        if kind == "text"
        else provider.generate_image_embeddings
    )
    with pytest.raises(ValueError, match="returned 1 embeddings for 2 inputs"):
        generate(["a", "b", "c", "d"])


def _colpali_tensors(vectors, masks):
    import numpy as np

    class Features(np.ndarray):
        def detach(self):
            return self

        def cpu(self):
            return self

        def numpy(self):
            return np.asarray(self)

    class Mask(np.ndarray):
        def bool(self):
            return self

    features = np.ones((vectors, 2, 3)).view(Features)
    mask = np.ones((masks, 2), dtype=bool).view(Mask)
    return features, mask


@pytest.mark.parametrize("vectors, masks", [(2, 1), (1, 2)])
def test_colpali_rejects_unpaired_masks(monkeypatch, vectors, masks):
    monkeypatch.setattr(
        colpali,
        "attempt_import_or_raise",
        lambda *args: SimpleNamespace(bfloat16="bf16"),
    )
    provider = colpali.ColPaliEmbeddings.model_construct()
    with pytest.raises(ValueError, match="attention mask"):
        provider._process_embeddings(*_colpali_tensors(vectors, masks))


@pytest.mark.filterwarnings("ignore:use_token_pooling is deprecated:DeprecationWarning")
@pytest.mark.parametrize(
    "settings, override, expected",
    [
        ({}, {}, 1),
        ({"pooling_strategy": None}, {}, 2),
        ({}, {"pooling_strategy": None}, 2),
    ],
)
def test_colpali_copy_pooling_toggle(model_loading, settings, override, expected):
    from colpali_engine.compression.token_pooling import HierarchicalTokenPooler

    HierarchicalTokenPooler.return_value.pool_embeddings.side_effect = (
        lambda items, pool_factor: [item[::pool_factor] for item in items]
    )
    original = colpali.ColPaliEmbeddings.create(
        model_name="vidore/colpali-v1.3", device="cpu", **settings
    )
    with pytest.warns(DeprecationWarning, match="use_token_pooling"):
        disabled = original.model_copy(update={"use_token_pooling": False})
    enabled = disabled.model_copy(update={"use_token_pooling": True, **override})
    registry = get_registry()
    for provider, count in [(disabled, 2), (enabled, expected)]:
        config = EmbeddingFunctionConfig(
            function=provider, source_column="image", vector_column="vector"
        )
        metadata = registry.get_table_metadata([config])
        restored = registry.parse_functions(metadata)["vector"].function
        for func in (provider, restored):
            tokens = func._process_embeddings(*_colpali_tensors(1, 1), pool=True)
            assert len(tokens[0]) == count


def test_colpali_invalid_weight_dtype(model_loading):
    _, model_class = model_loading
    options = dict(
        model_name="vidore/colpali-v1.3", device="cpu", pooling_strategy=None
    )
    with pytest.raises(ValueError, match="dtype"):
        colpali.ColPaliEmbeddings(**options, dtype="float61")
    model_class.from_pretrained.assert_not_called()
    for dtype in ("float16", "float32", "float64", "bfloat16"):
        assert colpali.ColPaliEmbeddings(**options, dtype=dtype).dtype == dtype


def test_colpali_pathlike_source(tmp_path):
    Image = pytest.importorskip("PIL.Image")
    path = tmp_path / "photo.png"
    Image.new("RGB", (2, 2), "red").save(path)
    provider = colpali.ColPaliEmbeddings.model_construct()
    for source in (path, [path]):
        (image,) = provider._prepare_images(source)
        assert image.getpixel((0, 0)) == (255, 0, 0)


@pytest.mark.parametrize("flatten", [True, False])
def test_colpali_pool_width(model_loading, flatten):
    from colpali_engine.compression.token_pooling import HierarchicalTokenPooler

    provider = colpali.ColPaliEmbeddings.create(
        model_name="vidore/colpali-v1.3", device="cpu", pooling_strategy="hierarchical"
    )
    HierarchicalTokenPooler.return_value.pool_embeddings.side_effect = (
        lambda items, pool_factor: [items[0][0] if flatten else items[0][:, :2]]
    )
    with pytest.raises(ValueError, match="ColPali.*shape"):
        provider._process_embeddings(*_colpali_tensors(1, 1), pool=True)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), 1e100])
def test_colpali_final_values(model_loading, value):
    from colpali_engine.compression.token_pooling import HierarchicalTokenPooler

    provider = colpali.ColPaliEmbeddings.create(
        model_name="vidore/colpali-v1.3", device="cpu", pooling_strategy="hierarchical"
    )
    HierarchicalTokenPooler.return_value.pool_embeddings.side_effect = (
        lambda items, pool_factor: [items[0] * value]
    )
    with pytest.raises(ValueError, match="ColPali.*non-finite"):
        provider._process_embeddings(*_colpali_tensors(1, 1), pool=True)


@pytest.mark.parametrize("kind", ["text", "image"])
@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf")])
def test_colpali_rejects_raw_non_finite_model_outputs(monkeypatch, kind, bad_value):
    from contextlib import nullcontext

    import numpy as np

    class FakeTensor(np.ndarray):
        def detach(self):
            return self

        def cpu(self):
            return self

        def bool(self):
            return self.astype(bool)

        def numpy(self):
            return np.asarray(self)

    class FakeBatch(dict):
        def to(self, device):
            return self

    def make_output(**kwargs):
        arr = np.array([[[bad_value, 1.0]]], dtype=np.float32)
        return arr.view(FakeTensor)

    class FakeModel:
        device = "cpu"

        def __call__(self, **kwargs):
            return make_output(**kwargs)

    mask = np.array([[1]]).view(FakeTensor)
    processor = SimpleNamespace(
        process_queries=lambda _: FakeBatch(attention_mask=mask),
        process_images=lambda _: FakeBatch(attention_mask=mask),
    )
    fake_torch = SimpleNamespace(
        bfloat16="bf16",
        float32="f32",
        no_grad=nullcontext,
        nan_to_num=lambda t: np.nan_to_num(np.asarray(t)).view(FakeTensor),
    )
    monkeypatch.setattr(colpali, "attempt_import_or_raise", lambda *a, **kw: fake_torch)

    provider = colpali.ColPaliEmbeddings.model_construct(
        name="colpali",
        model_name="vidore/colpali-v1.3",
        device="cpu",
        batch_size=2,
        pooling_strategy=None,
        _model=FakeModel(),
        _processor=processor,
        _token_pooler=None,
    )
    monkeypatch.setattr(provider, "_prepare_images", lambda _: ["img"])

    generate = (
        provider.generate_text_embeddings
        if kind == "text"
        else provider.generate_image_embeddings
    )
    with pytest.raises(
        ValueError, match="ColPali returned non-finite token embeddings"
    ):
        generate(["input"])

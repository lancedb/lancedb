# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Class Functions, initialization, and the source that travels with a Function."""

from __future__ import annotations

import base64
import importlib
import hashlib
import json
import os
import subprocess
import sys
import textwrap
import types
import warnings
from pathlib import Path
from typing import Annotated, Optional, get_type_hints

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pydantic
import pytest

from lancedb import MCAP, MCAPClip, Video, VideoClip, blob, col
from lancedb.functions import (
    Table,
    BlobWriter,
    FunctionDefinition,
    FunctionVersion,
    function,
    udf,
)

FIXTURES = (
    Path(__file__).parents[3]
    / "rust"
    / "lancedb"
    / "tests"
    / "fixtures"
    / "first_class_functions"
    / "v1"
)


def artifact(definition) -> bytes:
    return base64.b64decode(definition.registration_request.artifact.content.data)


def bundle_files(definition) -> dict[str, str]:
    assert definition.registration_request.artifact.kind == "python_bundle"
    return json.loads(artifact(definition))["files"]


@pytest.fixture
def helper_package(tmp_path, monkeypatch):
    """A local package on sys.path, the way a project's own helpers are."""

    def write(name: str, files: dict[str, str | bytes]):
        root = tmp_path / name
        for path, source in files.items():
            target = root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(source, str):
                source = textwrap.dedent(source).encode("utf-8")
            target.write_bytes(source)
        monkeypatch.syspath_prepend(str(tmp_path))
        for module in [
            module for module in sys.modules if module.split(".")[0] == name
        ]:
            del sys.modules[module]
        importlib.invalidate_caches()
        return importlib.import_module(name)

    return write


@function
class scale:
    def __init__(
        self,
        factor: float,
        label: str,
        offset: float = 0.0,
        tags: Optional[list[str]] = None,
        retry: Annotated[dict, pa.struct([("attempts", pa.int32())])] = None,
    ):
        self.factor, self.offset = factor, offset

    def __call__(self, value: float) -> float:
        return value * self.factor + self.offset


class NoCall:
    pass


class BadClose:
    def __call__(self, value: int) -> int:
        return value

    def close(self, force):
        pass


def test_class_function_declares_inputs_output_and_initialization():
    signature = scale.registration_request.signature
    assert [(p.name, p.arrow_type) for p in signature.inputs] == [("value", "float64")]
    assert [
        (field.name, field.arrow_type, field.nullable)
        for field in signature.initialization
    ] == [
        ("factor", "float64", False),
        ("label", "utf8", False),
        ("offset", "float64", True),
        ("tags", "list<utf8>", True),
        (
            "retry",
            '{"fields":[{"name":"attempts","nullable":true,"type":{"type":"int32"}}],'
            '"type":"struct"}',
            True,
        ),
    ]
    # Calling the definition constructs the class, so local tests are ordinary.
    assert scale(factor=2.0, label="x")(1.5) == 3.0
    assert scale.registration_request.artifact.entrypoint == "scale"
    source = artifact(scale).decode()
    assert source.startswith("from __future__ import annotations\n")
    assert "class scale:" in source and "@function" not in source


class Embed:
    def __init__(self, width: int, scale: float, *, bias: float = 0.0):
        self.width = width
        self.scale = scale
        self.bias = bias

    def __call__(self, x: float | None) -> list[float]:
        return [0.0 if x is None else x * self.scale + self.bias] * self.width


@function(init={"bias": None, "offsets": [2, 3]})
class Shift:
    def __init__(self, offsets: list[int], bias: int = 4):
        self.delta = offsets.pop() + bias

    def __call__(self, x: int) -> int:
        return x + self.delta


def test_definition_fixes_embedding_width_across_instances_and_dry_runs():
    def embedding(width):
        return function(
            Embed, init={"width": width}, output_schema=pa.list_(pa.float32(), width)
        )

    versions = [embedding(384), embedding(512)]
    batch = pa.record_batch({"x": [None, 3.0]})
    for width, definition in zip((384, 512), versions):
        request = definition.registration_request
        assert [f.name for f in request.signature.initialization] == ["scale", "bias"]
        signature = json.loads(request.to_canonical_json())["signature"]
        assert signature["fixed_initialization"] == [
            {
                "field": {"name": "width", "arrow_type": "int64", "nullable": False},
                "value": width,
            }
        ]
        payload = json.loads(
            (FIXTURES / "remote_function_version.canonical.json").read_text()
        )
        version = FunctionVersion.from_json(
            json.dumps({**payload, "signature": signature})
        )
        assert version.signature == request.signature
        assert version(x=col("x"), scale=2).initialization == {"scale": 2}
        with pytest.raises(TypeError, match="width"):
            version(x=col("x"), scale=2, width=width)
        with pytest.raises(TypeError, match="width"):
            definition(2, width=width)
        with pytest.raises(TypeError):
            definition(2, 1)
        with pytest.raises(ValueError, match="width"):
            definition.dry_run(batch, init={"scale": 2, "width": width})
        instance = definition(2, bias=1)
        assert instance(None) == [0.0] * width
        assert instance(3) == [7.0] * width
        result = definition.dry_run(batch, init={"scale": 2, "bias": 1})
        assert result.values.to_pylist() == [[0.0] * width, [7.0] * width]


def test_fixed_initialization_snapshots_values_and_applies_defaults():
    assert Shift()(1) == Shift()(1) == 8
    request = json.loads(Shift.registration_request.to_canonical_json())
    assert "initialization" not in request["signature"]
    assert [p["value"] for p in request["signature"]["fixed_initialization"]] == [
        [2, 3],
        None,
    ]
    schema = pa.schema([pa.field("x", pa.int64(), nullable=False)])
    result = Shift.dry_run(pa.record_batch([[1]], schema=schema))
    assert result.values.to_pylist() == [8]


def test_fixed_initialization_is_checked_at_definition():
    with pytest.raises(TypeError, match="class"):
        function(lambda x: x, init={"width": 1})
    with pytest.raises(ValueError, match="unknown"):
        function(Embed, init={"unknown": 1})
    with pytest.raises(TypeError, match="width"):
        function(Embed, init={"width": True})
    with pytest.raises(TypeError, match="constant"):
        function(Embed, init={"width": col("x")})
    with pytest.raises(ValueError, match="width"):
        function(Embed, init={"width": None})
    assert (
        function(Embed, init={}).registration_request
        == function(Embed).registration_request
    )


def test_function_without_initialization_keeps_its_wire_form():
    @function
    def double(value: int) -> int:
        return value * 2

    request = json.loads(double.registration_request.to_canonical_json())
    assert "initialization" not in request["signature"]
    assert "fixed_initialization" not in request["signature"]
    assert request["artifact"]["kind"] == "python_callable"


_CHUNK = pa.struct([pa.field("text", pa.string(), False), ("ordinal", pa.int64())])
_CHUNK_FIELDS = [
    {"name": "text", "arrow_type": "utf8", "nullable": False},
    {"name": "ordinal", "arrow_type": "int64", "nullable": True},
]


@pytest.mark.parametrize("class_function", [False, True])
def test_generator_function_registers_a_table_output(helper_package, class_function):
    signature = "__call__(self, body: str)" if class_function else "chunk(body: str)"
    source = (
        f"def {signature} -> Table[Chunk]:\n    yield {{'text': body, 'ordinal': 0}}\n"
    )
    if class_function:
        source = "class chunk:\n" + textwrap.indent(source, "    ")
    header = (
        "from typing import Annotated\n"
        "import pyarrow as pa\n"
        "from lancedb.functions import Table\n"
        "Chunk = Annotated[dict, pa.struct([pa.field('text', pa.string(), False), "
        "('ordinal', pa.int64())])]\n"
    )
    module = helper_package("fx_table", {"__init__.py": header + source})
    request = json.loads(
        function(module.chunk).registration_request.to_canonical_json()
    )
    assert request["signature"]["output"] == {"kind": "table", "fields": _CHUNK_FIELDS}


@pytest.mark.parametrize("output_schema", [pa.schema(_CHUNK), _CHUNK])
def test_generator_function_takes_its_rows_from_output_schema(output_schema):
    @function(
        input_schema=pa.schema([pa.field("body", pa.string(), nullable=False)]),
        output_schema=output_schema,
    )
    def chunk(body) -> Table:
        yield {"text": body, "ordinal": 0}

    output = json.loads(chunk.registration_request.to_canonical_json())["signature"][
        "output"
    ]
    assert output == {"kind": "table", "fields": _CHUNK_FIELDS}


def test_generator_function_registers_a_blob_column():
    @function(
        input_schema=pa.schema([pa.field("frames", pa.int64(), nullable=False)]),
        output_schema=pa.schema(
            [
                pa.field("frame", pa.int64(), nullable=False),
                blob("image", nullable=False),
            ]
        ),
    )
    def thumbnails(frames) -> Table:
        for frame in range(frames):
            yield {"frame": frame, "image": bytes([frame])}

    request = json.loads(thumbnails.registration_request.to_canonical_json())
    assert request["signature"]["output"] == {
        "kind": "table",
        "fields": [
            {"name": "frame", "arrow_type": "int64", "nullable": False},
            {"name": "image", "arrow_type": "blob_v2", "nullable": False},
        ],
    }


@pytest.mark.parametrize(
    ("source", "options", "message"),
    [
        ("async def f(value: int) -> int:\n    yield value\n", {}, "async generator"),
        ("def f(value: int) -> int:\n    yield value\n", {}, "returns a table"),
        (
            "def f(value: int) -> Iterator[Chunk]:\n    yield value\n",
            {},
            "returns a table",
        ),
        (
            "def f(value):\n    yield value\n",
            {
                "input_schema": pa.schema([pa.field("value", pa.int64(), False)]),
                "output_schema": pa.schema(_CHUNK),
            },
            "returns a table",
        ),
        ("def f(value: int) -> Table:\n    yield value\n", {}, "needs its columns"),
        (
            "def f(value: int) -> Table[Chunk]:\n    return value\n",
            {},
            "must be a generator",
        ),
        (
            "def f(value: int) -> Table[int]:\n    yield value\n",
            {},
            "rows of a struct type",
        ),
        (
            "def f(value: int) -> Table[Optional[Chunk]]:\n    yield None\n",
            {},
            "cannot yield None rows",
        ),
        (
            "def f(value) -> Table:\n    yield value\n",
            {
                "input_schema": pa.schema([pa.field("value", pa.int64(), False)]),
                "output_schema": pa.int64(),
            },
            "rows of a struct type",
        ),
        (
            "def f(value: pa.Array) -> Table:\n    yield value\n",
            {
                "input_schema": pa.schema([pa.field("value", pa.int64(), False)]),
                "output_schema": pa.schema(_CHUNK),
            },
            "one row per call",
        ),
    ],
)
def test_generator_function_rejects_a_non_table_declaration(
    helper_package, source, options, message
):
    header = (
        "from collections.abc import Iterator\n"
        "from typing import Annotated, Optional\n"
        "import pyarrow as pa\n"
        "from lancedb.functions import Table\n"
        "Chunk = Annotated[dict, pa.struct([('text', pa.string())])]\n"
    )
    module = helper_package("fx_generator", {"__init__.py": header + source})
    with pytest.raises(TypeError, match=message):
        function(**options)(module.f)


@pytest.mark.filterwarnings("ignore:lancedb.udf is deprecated:DeprecationWarning")
@pytest.mark.parametrize("decorator", [function, udf])
@pytest.mark.parametrize("explicit_name", [False, True])
def test_lambda_functions_explain_the_named_alternative(decorator, explicit_name):
    options = {"name": "double"} if explicit_name else {}
    with pytest.raises(TypeError, match="lambda.*use a named def"):
        decorator(**options)(lambda value: value * 2)


@pytest.mark.parametrize("class_function", [False, True])
@pytest.mark.parametrize("cache_decorator", ["lru_cache", "cache"])
def test_cached_functions_explain_where_to_keep_caches(
    helper_package, class_function, cache_decorator
):
    signature = "__call__(self, value: int)" if class_function else "cached(value: int)"
    source = (
        f"@functools.{cache_decorator}\ndef {signature} -> int:\n    return value * 2\n"
    )
    if class_function:
        source = "class cached:\n" + textwrap.indent(source, "    ")
    module = helper_package("fx_cached", {"__init__.py": "import functools\n" + source})
    with pytest.raises(TypeError) as error:
        function(module.cached)
    message = str(error.value)
    assert "decorated wrappers are not supported" in message
    assert "inside the function body" in message
    assert "class Function with a cache in __init__" in message


@pytest.mark.parametrize("class_function", [False, True])
@pytest.mark.parametrize("keyword_only", [False, True])
def test_callable_defaults_explain_class_initialization(
    helper_package, class_function, keyword_only
):
    parameters = "value: float, " + ("*, " if keyword_only else "")
    parameters += "threshold: float = 0.5"
    signature = (
        f"__call__(self, {parameters})"
        if class_function
        else f"thresholded({parameters})"
    )
    source = f"def {signature} -> bool:\n    return value >= threshold\n"
    if class_function:
        source = "class thresholded:\n" + textwrap.indent(source, "    ")
    module = helper_package("fx_defaults", {"__init__.py": source})
    with pytest.raises(TypeError) as error:
        function(module.thresholded)
    message = str(error.value)
    assert "defaults are not supported: 'threshold'" in message
    assert "class Function's __init__" in message
    assert "binding-time initialization values" in message


def test_function_can_return_a_list_from_a_generator_expression():
    @function
    def many(value: int) -> list[int]:
        return list(item * 2 for item in range(value))

    namespace = {}
    exec(compile(artifact(many), "user_function.py", "exec"), namespace)
    assert namespace["many"](3) == [0, 2, 4]
    assert many.registration_request.signature.output.arrow_type == "list<int64>"


def test_multiline_strings_keep_their_text(helper_package):
    text = "Rules:\n    - one\n    \n\t\nend"
    # Bytes, so that the fixture doesn't dedent the strings either
    source = f'''\
from lancedb import function

@function
def top_level(value: int) -> str:
    return """{text}"""

def build():
    if True:
        @function
        def indented(value: int) -> str:
            return """{text}"""

        @function
        def indented_text(value: int) -> str:
            return """
            Rules:
              - one
            """

    return indented, indented_text

@function
class Prompt:
    text = """{text}"""

    def __call__(self, value: int) -> str:
        return self.text
'''
    module = helper_package("fx_multiline", {"__init__.py": source.encode()})
    batch = pa.record_batch(
        [pa.array([1])], schema=pa.schema([pa.field("value", pa.int64(), False)])
    )
    indented, indented_text = module.build()
    for definition, expected in (
        (module.top_level, text),
        (indented, text),
        (indented_text, "\n            Rules:\n              - one\n            "),
        (module.Prompt, text),
    ):
        assert definition.dry_run(batch).values.to_pylist() == [expected]


@pytest.mark.parametrize("kind", ["function", "class"])
@pytest.mark.parametrize(
    ("global_value", "value_type"),
    [
        ("float('inf')", "float"),
        ("{'label': float('nan')}", "float"),
        ("[1, (2, object())]", "object"),
        ("{'labels': range(2)}", "range"),
        ("pa.array([1])", "Int64Array"),
        ("np.array(['label'])", "ndarray with dtype <U5"),
        ("np.array([1.0], dtype=np.longdouble)", "ndarray with dtype"),
        ("np.datetime64('2026-01-01')", "datetime64 with dtype datetime64[D]"),
        ("np.ma.masked_array([1.0])", "MaskedArray"),
    ],
)
def test_unsupported_global_names_value_and_remedy(
    helper_package, kind, global_value, value_type
):
    definition = (
        "class uses_global:\n"
        "    def __call__(self, value: int) -> int:\n"
        "        return value if CAPTURED_VALUE else 0\n"
        if kind == "class"
        else "def uses_global(value: int) -> int:\n"
        "    return value if CAPTURED_VALUE else 0\n"
    )
    module = helper_package(
        "fx_unsupported_global",
        {
            "__init__.py": "import numpy as np\nimport pyarrow as pa\n"
            f"CAPTURED_VALUE = {global_value}\n" + definition
        },
    )
    with pytest.raises(TypeError) as error:
        function(module.uses_global)
    message = str(error.value)
    assert "CAPTURED_VALUE" in message
    assert value_type in message
    assert "finite float" in message
    assert "inside the function or class body" in message


def test_supported_nested_literal_global_still_packages(helper_package):
    module = helper_package(
        "fx_literal_global",
        {
            "__init__.py": "CAPTURED_VALUE = (None, True, 1, 'label', "
            "b'bytes', (1.5,))\n"
            "def uses_global(value: int) -> int:\n"
            "    return value + CAPTURED_VALUE[2]\n"
        },
    )
    definition = function(module.uses_global)
    namespace = {}
    exec(compile(artifact(definition), "user_function.py", "exec"), namespace)
    assert namespace["uses_global"](3) == 4
    assert namespace["CAPTURED_VALUE"] == module.CAPTURED_VALUE


def test_standard_library_imports_use_public_modules(helper_package):
    """Private modules differ between Python versions: 3.13 defines Path in
    pathlib._local, which a worker with an older version cannot import."""
    module = helper_package(
        "fx_public_imports",
        {
            "__init__.py": "from concurrent.futures import Future\n"
            "from pathlib import Path\n"
            "def suffix(value: str) -> str:\n"
            "    future = Future()\n"
            "    future.set_result(Path(value).suffix)\n"
            "    return future.result()\n"
        },
    )
    source = artifact(function(module.suffix)).decode()
    assert "from concurrent.futures import Future as Future" in source
    assert "from pathlib import Path as Path" in source
    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    assert namespace["suffix"]("a.txt") == ".txt"


@pytest.mark.parametrize("kind", ["function", "class"])
def test_arrow_and_structured_globals_are_captured(helper_package, kind):
    body = (
        "    if x is None:\n"
        "        return (LABELS, EMPTY, ARROW, WEIGHTS, NUMPY)\n"
        "    rows = [{'label': 'pick', 'score': LABELS['pick']}] * len(x)\n"
        "    return pa.array(rows, type=OUT_TYPE)\n"
    )
    definition = (
        "class judge:\n    def __call__(self, x: pa.Array) -> pa.Array:\n"
        + textwrap.indent(body, "    ")
        if kind == "class"
        else "def judge(x: pa.Array) -> pa.Array:\n" + body
    )
    module = helper_package(
        "fx_structured_global",
        {
            "__init__.py": textwrap.dedent("""
                import numpy as np
                import pyarrow as pa

                OUT_TYPE = pa.struct(
                    [pa.field("label", pa.string()), pa.field("score", pa.int32())]
                )
                LABELS = {
                    "pick": 0,
                    "place": 1,
                    "nested": [None, (1.5, b"x"), {"deep": frozenset({"b", "a"})}],
                }
                EMPTY = ([], {}, set(), frozenset(), ())
                ARROW = {
                    "field": pa.field(
                        "score", pa.int32(), nullable=False, metadata={"unit": "pts"}
                    ),
                    "schema": pa.schema(
                        [pa.field("label", pa.dictionary(pa.int8(), pa.utf8(), True))],
                        metadata={"version": "1"},
                    ),
                    "tensor": pa.fixed_shape_tensor(pa.float32(), [2, 2]),
                }
                WEIGHTS = np.array([[0.1, 0.2], [0.3, 0.4]], dtype=np.float32)
                NUMPY = (
                    np.float32(0.5),
                    np.True_,
                    np.uint64(2**64 - 1),
                    np.array(1.5),
                    np.zeros((0, 3), dtype=np.int16),
                    np.array([1.0, -0.0], dtype=">f8"),
                )
            """)
            + definition
        },
    )
    out_type = module.OUT_TYPE
    packaged = function(
        input_schema=pa.schema([pa.field("x", pa.int64(), nullable=False)]),
        output_schema=pa.field("out", out_type, nullable=False),
    )(module.judge)
    source = artifact(packaged).decode()
    assert "import numpy as _lancedb_numpy" in source
    assert "import pyarrow as _lancedb_pyarrow" in source

    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    call = namespace["judge"]() if kind == "class" else namespace["judge"]
    result = call(pa.array([1, 2]))
    assert result.type == out_type
    assert result.to_pylist() == [{"label": "pick", "score": 0}] * 2
    assert namespace["OUT_TYPE"] == out_type

    assert namespace["LABELS"] == module.LABELS
    assert list(namespace["LABELS"]) == list(module.LABELS)
    assert namespace["EMPTY"] == module.EMPTY
    assert [type(value) for value in namespace["EMPTY"]] == [
        type(value) for value in module.EMPTY
    ]
    for key, value in module.ARROW.items():
        assert namespace["ARROW"][key].equals(value, check_metadata=True)
        assert type(namespace["ARROW"][key]) is type(value)

    weights = namespace["WEIGHTS"]
    assert weights.dtype == module.WEIGHTS.dtype
    assert np.array_equal(weights, module.WEIGHTS)
    for captured, original in zip(namespace["NUMPY"], module.NUMPY, strict=True):
        assert type(captured) is type(original)
        assert captured.dtype == original.dtype
        assert np.shape(captured) == np.shape(original)
        assert np.array_equal(captured, original)
    assert np.signbit(namespace["NUMPY"][-1][1])


@pytest.mark.parametrize("kind", ["function", "class"])
@pytest.mark.parametrize("shape", [(0,), (0, 3), (2, 0, 3), (500_000, 0)])
def test_empty_numpy_captures_preserve_shape_without_expanding(
    helper_package, kind, shape
):
    definition = (
        "class empty_size:\n    def __call__(self, value: int) -> int:\n"
        "        return value + EMPTY.size\n"
        if kind == "class"
        else "def empty_size(value: int) -> int:\n    return value + EMPTY.size\n"
    )
    module = helper_package(
        "fx_empty_numpy_global",
        {
            "__init__.py": "import numpy as np\n"
            f"EMPTY = np.empty({shape!r}, dtype='>i2')\n" + definition
        },
    )
    source = artifact(function(module.empty_size))
    assert len(source) < 1024
    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    captured = namespace["EMPTY"]
    assert captured.shape == shape
    assert captured.dtype == module.EMPTY.dtype
    assert captured.size == 0
    call = namespace["empty_size"]() if kind == "class" else namespace["empty_size"]
    assert call(7) == 7


def test_captured_containers_are_copied_when_decorated(helper_package):
    module = helper_package(
        "fx_captured_copy",
        {
            "__init__.py": """
                SHARED = [1, 2]
                CONFIG = {"shared": SHARED, "again": SHARED}

                def uses_config(value: int) -> int:
                    return value + len(CONFIG["shared"]) + len(SHARED)
            """
        },
    )
    definition = function(module.uses_config)
    module.SHARED.append(3)

    namespace = {}
    exec(compile(artifact(definition), "user_function.py", "exec"), namespace)
    assert namespace["SHARED"] == [1, 2]
    assert namespace["CONFIG"] == {"shared": [1, 2], "again": [1, 2]}
    assert namespace["CONFIG"]["shared"] is not namespace["CONFIG"]["again"]
    assert namespace["CONFIG"]["shared"] is not namespace["SHARED"]
    assert namespace["uses_config"](1) == 5


def test_captured_sets_package_deterministically(tmp_path):
    script = tmp_path / "sets.py"
    script.write_text(
        textwrap.dedent(
            """
            import json

            from lancedb import function

            WORDS = {f"word{index}" for index in range(20)}
            MIXED = frozenset({("pair", 1), b"bytes", None, 2.5, "text"})

            @function
            def known(word: str) -> bool:
                return word in WORDS or word in MIXED

            print(json.dumps([
                known.registration_request.artifact.digest,
                list(WORDS),
            ]))
            """
        )
    )
    runs = []
    for seed in ("0", "1", "2", "3"):
        result = subprocess.run(
            [sys.executable, str(script)],
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONHASHSEED": seed},
        )
        assert result.returncode == 0, result.stderr
        runs.append(json.loads(result.stdout))
    # Hash randomization reorders the client's set; the artifact must not change.
    assert len({tuple(order) for _, order in runs}) > 1
    assert len({digest for digest, _ in runs}) == 1


@pytest.mark.parametrize(
    ("global_value", "message"),
    [
        ("list(range(300_000))", "too large to capture"),
        ("np.zeros(2_000_000)", "too large to capture"),
        ("'x' * (1024 * 1024)", "too large to capture"),
        ("functools.reduce(lambda inner, _: [inner], range(40), [])", "32 levels"),
        ("_cycle()", "contains itself"),
        ("pa.schema([pa.field('x', pa.list_(_Extension()))])", "defined in Python"),
    ],
)
def test_captured_value_limits_name_the_global(helper_package, global_value, message):
    module = helper_package(
        "fx_captured_limits",
        {
            "__init__.py": textwrap.dedent("""
                import functools

                import numpy as np
                import pyarrow as pa

                class _Extension(pa.ExtensionType):
                    def __init__(self):
                        super().__init__(pa.int64(), "fx.extension")

                    def __arrow_ext_serialize__(self):
                        return b""

                    @classmethod
                    def __arrow_ext_deserialize__(cls, storage_type, serialized):
                        return cls()

                def _cycle():
                    value = []
                    value.append(value)
                    return value
            """)
            + f"CAPTURED_VALUE = {global_value}\n"
            "def uses_global(value: int) -> int:\n"
            "    return value if CAPTURED_VALUE else 0\n"
        },
    )
    with pytest.raises((TypeError, ValueError)) as error:
        function(module.uses_global)
    assert "CAPTURED_VALUE" in str(error.value)
    assert message in str(error.value)
    assert "inside the function or class body" in str(error.value)


def test_captured_sets_keep_their_builtins(helper_package):
    module = helper_package(
        "fx_captured_builtins",
        {
            "__init__.py": """
                STOP = frozenset({"a"})
                frozenset = ("shadowed",)

                def uses_sets(word: str) -> bool:
                    return word in STOP or word in frozenset
            """
        },
    )
    with pytest.raises(ValueError, match="cannot package 'frozenset'"):
        function(module.uses_sets)


@pytest.mark.parametrize("annotation", ["Array", "RecordBatch"])
@pytest.mark.parametrize("kind", ["function", "class"])
def test_batch_annotations_require_explicit_schemas(annotation, kind, helper_package):
    if kind == "class":
        source = f"""
            import pyarrow as pa

            class identity:
                def __call__(self, value: pa.{annotation}) -> pa.{annotation}:
                    return value
        """
    else:
        source = f"""
            import pyarrow as pa

            def identity(value: pa.{annotation}) -> pa.{annotation}:
                return value
        """
    module = helper_package("fx_batch_annotations", {"__init__.py": source})
    with pytest.raises(TypeError, match="input_schema and output_schema"):
        function(module.identity)


def test_array_batch_annotations_accept_explicit_schemas():
    @function(
        input_schema=pa.schema([pa.field("value", pa.int64(), nullable=False)]),
        output_schema=pa.int64(),
    )
    def identity(value: pa.Array) -> pa.Array:
        return value

    signature = identity.registration_request.signature
    assert [(p.name, p.arrow_type, p.nullable) for p in signature.inputs] == [
        ("value", "int64", False)
    ]
    assert signature.output.arrow_type == "int64"
    assert signature.output.nullable is False
    values = pa.array([1, 2, 3])
    assert identity(values).equals(values)


def test_batch_functions_take_one_array_parameter_per_input_column():
    @function(
        input_schema=pa.schema(
            [
                pa.field("value", pa.float64(), nullable=False),
                pa.field("weight", pa.float64(), nullable=False),
            ]
        ),
        output_schema=pa.float64(),
    )
    def weighted_score(value: pa.Array, weight: pa.Array) -> pa.Array:
        return pc.multiply(value, weight)

    signature = weighted_score.registration_request.signature
    assert [parameter.name for parameter in signature.inputs] == ["value", "weight"]
    result = weighted_score(pa.array([1.0, 2.0]), pa.array([3.0, 4.0]))
    assert result.to_pylist() == [3.0, 8.0]


@pytest.mark.parametrize(
    "invoke",
    [
        lambda definition: definition(col("value")),
        lambda definition: definition(value=col("value")),
        lambda definition: definition(value=col("value") * 2),
    ],
    ids=["positional", "keyword", "derived"],
)
def test_definition_calls_reject_expr_inputs_before_user_code(invoke):
    @function
    def double(value: float) -> float:
        raise AssertionError("user code ran")

    with pytest.raises(TypeError, match="registered FunctionVersion"):
        invoke(double)


def test_class_definition_binds_initialization_only_on_a_version():
    with pytest.raises(TypeError, match="registered FunctionVersion"):
        scale(factor=col("factor"), label="x")


def test_blob_writer_scalar_annotation_and_bytes_keep_distinct_wire_shapes():
    @function
    def render(text: str) -> BlobWriter:
        with BlobWriter.open() as output:
            output.write(text.encode())
        return output

    @function(output_schema=blob("image", nullable=False))
    def render_bytes(text: str) -> bytes:
        return text.encode()

    scalar = {"kind": "scalar", "arrow_type": "blob_v2", "nullable": False}
    writer = {**scalar, "kind": "scalar_blob_writer", "blob_writer_paths": [[]]}
    for definition, expected in ((render, writer), (render_bytes, scalar)):
        request = json.loads(definition.registration_request.to_canonical_json())
        assert request["signature"]["output"] == expected
        assert request["artifact"]["adapter"] == {
            "kind": "scalar_to_arrow_batch",
            "version": 1,
        }
    assert render_bytes("text") == b"text"
    with pytest.raises(RuntimeError, match="computed column refresh"):
        render("text")


@pytest.mark.parametrize("input_type", ["Array", "RecordBatch"])
@pytest.mark.parametrize("return_type", ["list[Writer]", "tuple[Writer, ...]"])
def test_blob_writer_vectorized_annotations_resolve_in_the_artifact(
    helper_package, monkeypatch, input_type, return_type
):
    as_tuple = return_type.startswith("tuple")
    result = "tuple(results)" if as_tuple else "results"
    column = "values" if input_type == "Array" else "values.column(0)"
    module = helper_package(
        "fx_blob_writers",
        {
            "__init__.py": f"""
                from __future__ import annotations

                import pyarrow as pa
                from pyarrow import {input_type} as Batch
                from lancedb.functions import BlobWriter as Writer, function

                Output = {return_type}

                @function(input_schema=pa.schema([pa.field("values", pa.string())]))
                def render(values: Batch) -> Output:
                    results = []
                    for text in {column}:
                        with Writer.open() as output:
                            output.write(text.as_py().encode())
                        results.append(output)
                    return {result}
            """,
        },
    )
    assert json.loads(
        module.render.registration_request.signature.output.to_canonical_json()
    ) == {
        "kind": "scalar_blob_writer",
        "arrow_type": "blob_v2",
        "nullable": False,
        "blob_writer_paths": [[]],
    }

    class WorkerWriter:
        def __init__(self):
            self.payload = bytearray()
            self.closed = False

        @classmethod
        def open(cls):
            return cls()

        def write(self, data):
            self.payload.extend(data)
            return len(data)

        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.closed = True

    worker = types.ModuleType("lance_blob")
    worker.BlobWriter = WorkerWriter
    monkeypatch.setitem(sys.modules, "lance_blob", worker)
    namespace = {}
    exec(compile(artifact(module.render), "user_function.py", "exec"), namespace)
    render = namespace["render"]
    input_annotation = getattr(pa, input_type)
    output_annotation = (
        tuple[WorkerWriter, ...]
        if return_type.startswith("tuple")
        else list[WorkerWriter]
    )
    assert get_type_hints(render) == {
        "values": input_annotation,
        "return": output_annotation,
    }
    column = pa.array(["alpha", "", "omega"])
    batch = column if input_type == "Array" else pa.record_batch([column], names=["x"])
    output = render(batch)
    assert [(type(value), value.closed, bytes(value.payload)) for value in output] == [
        (WorkerWriter, True, b"alpha"),
        (WorkerWriter, True, b""),
        (WorkerWriter, True, b"omega"),
    ]


@pytest.mark.parametrize("list_type", [pa.list_, pa.large_list])
def test_blob_writer_nested_paths_keep_logical_arrow_schema(list_type):
    def output_schema(blob_field):
        return list_type(
            pa.field(
                "asset",
                pa.struct(
                    [
                        blob_field("item"),
                        blob("bytes_sibling"),
                        pa.field("checksum", pa.binary(), nullable=False),
                        blob_field("rendered.blob", nullable=False),
                    ]
                ),
            )
        )

    def render_batch(values: pa.Array):
        return [
            [
                {
                    "item": None,
                    "bytes_sibling": b"",
                    "checksum": b"ok",
                    "rendered.blob": b"",
                }
            ]
        ] * len(values)

    input_schema = pa.schema([pa.field("values", pa.string())])
    streaming = function(
        render_batch,
        input_schema=input_schema,
        output_schema=output_schema(BlobWriter.field),
    )
    materialized = function(
        render_batch, input_schema=input_schema, output_schema=output_schema(blob)
    )
    plain = json.loads(
        materialized.registration_request.signature.output.to_canonical_json()
    )
    writer = json.loads(
        streaming.registration_request.signature.output.to_canonical_json()
    )
    assert writer == {
        **plain,
        "kind": "scalar_blob_writer",
        "blob_writer_paths": [
            ["item", {"field": "item"}],
            ["item", {"field": "rendered.blob"}],
        ],
    }
    item = json.loads(writer["arrow_type"])["fields"][0]
    assert item["name"] == "asset"
    assert item["nullable"] is True
    assert item["type"]["fields"][0]["metadata"] == {
        "ARROW:extension:name": "lance.blob.v2"
    }


def test_blob_writer_requires_supported_output_leaves():
    def annotated(value: str) -> BlobWriter:
        return BlobWriter.open()

    def optional(value: str) -> BlobWriter | None:
        return None

    def explicit(value: str):
        return value

    with pytest.raises(TypeError, match="requires a Blob v2 field"):
        function(annotated, output_schema=pa.binary())
    with pytest.raises(ValueError, match="must be non-nullable"):
        function(optional)
    invalid_field = pa.field(
        "value", pa.binary(), metadata={"lance.function.blob_writer": "true"}
    )
    with pytest.raises(TypeError, match="requires a Blob v2 field"):
        function(explicit, output_schema=pa.struct([invalid_field]))
    for schema in (
        pa.list_(BlobWriter.field("item"), 2),
        pa.map_(pa.string(), BlobWriter.field("value")),
    ):
        with pytest.raises(TypeError, match="nested under collection types"):
            function(explicit, output_schema=schema)


@pytest.mark.parametrize("class_function", [False, True])
@pytest.mark.parametrize("postponed", [False, True])
@pytest.mark.parametrize(
    ("annotation", "nullable"),
    [
        ("BlobReader", False),
        ("Reader", False),
        ('"Reader"', False),
        ("Reader | None", True),
        ("Optional[Reader]", True),
        ('Optional["Reader"]', True),
        ("MaybeReader", True),
        ("lancedb.BlobReader", False),
        ("lancedb.BlobReader | None", True),
    ],
)
def test_blob_reader_annotations_resolve_in_the_artifact(
    helper_package, monkeypatch, class_function, postponed, annotation, nullable
):
    definition = (
        f"class read_blob:\n"
        f"    def __call__(self, video: {annotation}) -> int:\n"
        f"        return 0\n"
        if class_function
        else f"def read_blob(video: {annotation}) -> int:\n    return 0\n"
    )
    module = helper_package(
        "fx_blob_annotations",
        {
            "__init__.py": (
                ("from __future__ import annotations\n" if postponed else "")
                + "import lancedb\n"
                "from typing import Optional\n"
                "from lancedb import BlobReader, BlobReader as Reader\n"
                "from lancedb.functions import function\n"
                "MaybeReader = Optional[Reader]\n\n"
                f"@function\n{definition}"
            )
        },
    )
    request = module.read_blob.registration_request
    parameter = request.signature.inputs[0]
    assert parameter.arrow_type == "blob_v2"
    assert parameter.blob_access == "reader"
    assert parameter.nullable is nullable

    # Workers provide lance_blob rather than importing the client SDK's reader.
    worker = types.ModuleType("lance_blob")
    worker.BlobReader = type("BlobReader", (), {})
    monkeypatch.setitem(sys.modules, "lance_blob", worker)
    namespace = {}
    exec(compile(artifact(module.read_blob), "user_function.py", "exec"), namespace)
    packaged = namespace["read_blob"]
    if class_function:
        packaged = packaged.__call__
    assert get_type_hints(packaged) == {
        "video": Optional[worker.BlobReader] if nullable else worker.BlobReader,
        "return": int,
    }


def test_blob_reader_annotation_does_not_shadow_body_globals(
    helper_package, monkeypatch
):
    module = helper_package(
        "fx_blob_annotation_globals",
        {
            "__init__.py": """
                from lancedb import BlobReader
                from lancedb.functions import function

                _lance_blob_reader = 7

                @function
                def read_blob(video: BlobReader) -> int:
                    return _lance_blob_reader
            """
        },
    )
    worker = types.ModuleType("lance_blob")
    worker.BlobReader = type("BlobReader", (), {})
    monkeypatch.setitem(sys.modules, "lance_blob", worker)
    namespace = {}
    exec(compile(artifact(module.read_blob), "user_function.py", "exec"), namespace)
    packaged = namespace["read_blob"]
    assert get_type_hints(packaged)["video"] is worker.BlobReader
    assert packaged(worker.BlobReader()) == 7


def worker_blob_module(monkeypatch):
    """A worker's lance_blob, with distinct reader, file reference and clip
    types."""
    worker = types.ModuleType("lance_blob")
    worker.BlobReader = type("BlobReader", (), {})
    worker.FileRef = type("FileRef", (), {})
    worker.Clip = type("Clip", (), {})
    monkeypatch.setitem(sys.modules, "lance_blob", worker)
    return worker


# The annotations the worker passes by reference, the server parameter type
# each declares, and the worker class each becomes.
REFERENCE_TYPES = [
    ("Video", "video", "FileRef"),
    ("MCAP", "mcap", "FileRef"),
    ("VideoClip", "video_clip", "Clip"),
    ("MCAPClip", "mcap_clip", "Clip"),
]


@pytest.mark.parametrize(("kind", "arrow_type", "worker_class"), REFERENCE_TYPES)
@pytest.mark.parametrize("class_function", [False, True])
@pytest.mark.parametrize("postponed", [False, True])
@pytest.mark.parametrize(
    ("annotation", "nullable"),
    [
        ("{kind}", False),
        ("Alias", False),
        ('"Alias"', False),
        ("Alias | None", True),
        ("Optional[Alias]", True),
        ('Optional["Alias"]', True),
        ("MaybeFile", True),
        ("lancedb.{kind}", False),
        ("lancedb.{kind} | None", True),
    ],
)
def test_reference_annotations_resolve_to_the_worker_class(
    helper_package,
    monkeypatch,
    kind,
    arrow_type,
    worker_class,
    class_function,
    postponed,
    annotation,
    nullable,
):
    # Each type gets its own alias: typing caches `Optional["Alias"]` and the
    # value its forward reference first resolved to.
    annotation = annotation.format(kind=kind).replace("Alias", f"{kind}Alias")
    parameters = f"file: {annotation}, blob: BlobReader, frame: int"
    definition = (
        f"class probe:\n"
        f"    def __call__(self, {parameters}) -> int:\n"
        f"        return frame\n"
        if class_function
        else f"def probe({parameters}) -> int:\n    return frame\n"
    )
    module = helper_package(
        "fx_file_reference_annotations",
        {
            "__init__.py": (
                ("from __future__ import annotations\n" if postponed else "")
                + "import lancedb\n"
                "from typing import Optional\n"
                f"from lancedb import BlobReader, {kind}, {kind} as {kind}Alias\n"
                "from lancedb.functions import function\n"
                f"MaybeFile = Optional[{kind}Alias]\n\n"
                f"@function\n{definition}"
            )
        },
    )
    file, blob, frame = module.probe.registration_request.signature.inputs
    assert (file.name, file.arrow_type, file.nullable, file.blob_access) == (
        "file",
        arrow_type,
        nullable,
        "reader",
    )
    assert (blob.arrow_type, blob.blob_access) == ("blob_v2", "reader")
    assert (frame.arrow_type, frame.blob_access) == ("int64", None)
    encoded = json.loads(module.probe.registration_request.to_canonical_json())
    assert encoded["signature"]["inputs"][0] == {
        "name": "file",
        "arrow_type": arrow_type,
        "nullable": nullable,
        "blob_access": "reader",
    }

    source = artifact(module.probe).decode()
    assert f"from lance_blob import {worker_class} as _lance_{arrow_type}" in source
    assert kind not in source and "lancedb" not in source

    worker = worker_blob_module(monkeypatch)
    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    packaged = namespace["probe"]
    if class_function:
        packaged = packaged.__call__
    worker_type = getattr(worker, worker_class)
    assert get_type_hints(packaged) == {
        "file": Optional[worker_type] if nullable else worker_type,
        "blob": worker.BlobReader,
        "frame": int,
        "return": int,
    }


@pytest.mark.parametrize(("kind", "arrow_type", "worker_class"), REFERENCE_TYPES)
@pytest.mark.parametrize("nullable", [False, True])
def test_table_functions_declare_reference_parameters_like_row_functions(
    helper_package, kind, arrow_type, worker_class, nullable
):
    annotation = f"Optional[{kind}]" if nullable else kind
    header = (
        "from typing import Annotated, Optional\n"
        "import pyarrow as pa\n"
        f"from lancedb import {kind}\n"
        "from lancedb.functions import Table, function\n"
        "Row = Annotated[dict, pa.struct([pa.field('frame', pa.int64(), False)])]\n\n"
        "@function\n"
    )
    row_module = helper_package(
        "fx_file_reference_row",
        {
            "__init__.py": header
            + f"def probe(file: {annotation}, frame: int) -> int:\n    return frame\n"
        },
    )
    table_module = helper_package(
        "fx_file_reference_table",
        {
            "__init__.py": header
            + f"def probe(file: {annotation}, frame: int) -> Table[Row]:\n"
            + "    yield {'frame': frame}\n"
        },
    )
    row = json.loads(row_module.probe.registration_request.to_canonical_json())
    table = json.loads(table_module.probe.registration_request.to_canonical_json())
    assert table["signature"]["output"]["kind"] == "table"
    assert row["signature"]["inputs"][0]["arrow_type"] == arrow_type
    assert table["signature"]["inputs"] == row["signature"]["inputs"]

    binding = f"from lance_blob import {worker_class} as _lance_{arrow_type}"
    for module in (row_module, table_module):
        assert binding in artifact(module.probe).decode()


def test_video_and_mcap_parameters_in_one_function_share_the_file_ref(
    helper_package, monkeypatch
):
    module = helper_package(
        "fx_file_reference_mixed",
        {
            "__init__.py": """
                from lancedb import MCAP, Video
                from lancedb.functions import function

                @function
                def probe(video: Video, recording: MCAP | None) -> int:
                    return 0
            """
        },
    )
    video, recording = module.probe.registration_request.signature.inputs
    assert (video.arrow_type, video.nullable) == ("video", False)
    assert (recording.arrow_type, recording.nullable) == ("mcap", True)
    worker = worker_blob_module(monkeypatch)
    namespace = {}
    exec(compile(artifact(module.probe), "user_function.py", "exec"), namespace)
    assert get_type_hints(namespace["probe"]) == {
        "video": worker.FileRef,
        "recording": Optional[worker.FileRef],
        "return": int,
    }


def test_whole_files_and_clips_in_one_function_bind_their_worker_classes(
    helper_package, monkeypatch
):
    module = helper_package(
        "fx_reference_mixed",
        {
            "__init__.py": """
                from typing import Optional

                from lancedb import MCAPClip, Video, VideoClip
                from lancedb.functions import function

                _lance_video_clip = 7

                @function
                def probe(
                    video: Video,
                    clip: Optional[VideoClip],
                    recording: MCAPClip,
                    other: VideoClip,
                ) -> int:
                    return _lance_video_clip
            """
        },
    )
    inputs = module.probe.registration_request.signature.inputs
    assert [(p.arrow_type, p.nullable, p.blob_access) for p in inputs] == [
        ("video", False, "reader"),
        ("video_clip", True, "reader"),
        ("mcap_clip", False, "reader"),
        ("video_clip", False, "reader"),
    ]
    source = artifact(module.probe).decode()
    # The body's own global keeps its name; the generated alias steps aside.
    assert "from lance_blob import Clip as " in source
    assert "_lance_video_clip = 7" in source
    worker = worker_blob_module(monkeypatch)
    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    packaged = namespace["probe"]
    assert get_type_hints(packaged) == {
        "video": worker.FileRef,
        "clip": Optional[worker.Clip],
        "recording": worker.Clip,
        "other": worker.Clip,
        "return": int,
    }
    assert packaged(None, None, None, None) == 7


@pytest.mark.parametrize(("kind", "arrow_type", "worker_class"), REFERENCE_TYPES)
def test_reference_annotations_in_the_body_bind_the_worker_class(
    helper_package, monkeypatch, kind, arrow_type, worker_class
):
    module = helper_package(
        "fx_file_reference_globals",
        {
            "__init__.py": f"""
                from lancedb import {kind}
                from lancedb.functions import function

                _lance_{arrow_type} = 7

                @function
                def probe(file: {kind}) -> int:
                    return _lance_{arrow_type} if isinstance(file, {kind}) else 0
            """
        },
    )
    worker = worker_blob_module(monkeypatch)
    namespace = {}
    exec(compile(artifact(module.probe), "user_function.py", "exec"), namespace)
    packaged = namespace["probe"]
    worker_type = getattr(worker, worker_class)
    assert get_type_hints(packaged)["file"] is worker_type
    assert packaged(worker_type()) == 7


@pytest.mark.parametrize("kind", [Video, MCAP])
def test_file_reference_parameters_are_called_locally_with_any_reference(kind):
    class LocalFile:
        size = 11

    def file_bytes(file) -> int:
        return file.size

    file_bytes.__annotations__["file"] = kind
    assert function(file_bytes)(LocalFile()) == 11
    for method in (kind().open, kind().as_local_file):
        with pytest.raises(
            NotImplementedError, match=f"a {kind.__name__} is provided by the"
        ):
            method()


@pytest.mark.parametrize("kind", [VideoClip, MCAPClip])
def test_clip_parameters_are_called_locally_with_a_constructed_clip(kind):
    class LocalFile:
        size = 11

    def clip_span(clip) -> Optional[int]:
        if clip is None:
            return None
        assert clip.file.size == 11
        return None if clip.end is None else clip.end - (clip.start or 0)

    clip_span.__annotations__["clip"] = Optional[kind]
    call = function(clip_span)
    file = LocalFile()
    clip = kind(file, np.int64(1_500), 2_000_000_001)
    assert clip.file is file
    assert (clip.start, clip.end) == (1_500, 2_000_000_001)
    assert type(clip.start) is int
    assert call(clip) == 2_000_000_001 - 1_500
    assert call(kind(file, -7, None)) is None
    assert call(kind(file, None, 0)) == 0
    whole = kind(file, None, None)
    assert (whole.start, whole.end) == (None, None)
    assert call(None) is None
    with pytest.raises(AttributeError):
        clip.start = 6
    with pytest.raises(TypeError):
        kind(file, 1.5, None)


@pytest.mark.parametrize(("kind", "arrow_type", "worker_class"), REFERENCE_TYPES)
def test_reference_parameter_refusals(helper_package, kind, arrow_type, worker_class):
    def module(name, body):
        return helper_package(
            name,
            {
                "__init__.py": "from typing import Optional\n"
                f"from lancedb import {kind}\n"
                "from lancedb.functions import function\n" + body
            },
        )

    probe = module(
        "fx_file_reference_probe", f"def probe(file: {kind}) -> int:\n    return 0\n"
    )
    with pytest.raises(TypeError, match="input_schema cannot describe it"):
        function(
            probe.probe,
            input_schema=pa.schema([pa.field("file", pa.int64())]),
            output_schema=pa.field("result", pa.int64(), nullable=False),
        )
    with pytest.raises(
        ValueError, match="cannot open BlobReader, Video, MCAP, VideoClip or MCAPClip"
    ):
        function(probe.probe).dry_run(module_batch([0], name="file"))
    for body in (
        f"@function\ndef files(file: list[{kind}]) -> int:\n    return 0\n",
        f"@function\ndef copy(file: int) -> {kind}:\n    return file\n",
    ):
        with pytest.raises(TypeError, match="unsupported Function annotation"):
            module("fx_file_reference_unsupported", body)

    entry = module(
        "fx_file_reference_module",
        f"def probe(file: Optional[{kind}]) -> int:\n    return 0\n",
    )
    for worker_api in (False, True):
        with pytest.raises(TypeError, match="not supported in a module entry"):
            FunctionDefinition.from_module(
                entry.probe, worker_api=worker_api, code=[entry]
            )


@pytest.mark.parametrize(
    ("init", "message"),
    [
        ("def __init__(self, blob: bytes): pass", "initialization takes booleans"),
        ("def __init__(self, *args: int): pass", "named and non-variadic"),
        ("def __init__(self, factor): pass", "missing Function initialization"),
        ("def __init__(self, value: int): pass", "share names \\['value'\\]"),
    ],
)
def test_class_function_rejects_unsupported_initialization(init, message):
    namespace = {}
    exec(
        textwrap.dedent(
            f"""
            class bad:
                {init}
                def __call__(self, value: int) -> int:
                    return value
            """
        ),
        namespace,
    )
    with pytest.raises((TypeError, ValueError), match=message):
        function(namespace["bad"])


def test_class_function_requires_call_and_a_plain_close():
    with pytest.raises(TypeError, match="synchronous __call__"):
        function(NoCall)
    with pytest.raises(TypeError, match="close must be a method taking no"):
        function(BadClose)


def test_nested_class_and_closure_are_rejected_with_the_reason():
    def build():
        class nested:
            def __call__(self, value: int) -> int:
                return value

        return nested

    with pytest.raises(ValueError, match="defined at module level"):
        function(build())

    factor = 3

    with pytest.raises(ValueError, match="capture closure values"):

        @function
        def closes_over(value: int) -> int:
            return value * factor


@pytest.mark.parametrize(
    "module_name",
    [
        "builtins",
        "importlib",
        "inspect",
        "gc",
        "ctypes",
        "types",
        "ctypes.util",
    ],
)
@pytest.mark.parametrize("import_style", ["import", "from", "global"])
@pytest.mark.parametrize("class_function", [False, True])
def test_namespace_module_errors_explain_the_rule_and_remedy(
    helper_package, module_name, import_style, class_function
):
    statement = f"import {module_name} as namespace_module"
    body = f"{statement}\nreturn value\n"
    preamble = ""
    if import_style == "from":
        body = f"from {module_name} import __name__\nreturn value\n"
    elif import_style == "global":
        preamble = statement + "\n"
        body = "return str(namespace_module)\n"
    if class_function:
        definition = "class blocked:\n    def __call__(self, value: str) -> str:\n"
        source = preamble + definition + textwrap.indent(body, "        ")
    else:
        definition = "def blocked(value: str) -> str:\n"
        source = preamble + definition + textwrap.indent(body, "    ")
    module = helper_package("fx_namespace_import", {"__init__.py": source})

    with pytest.raises(ValueError) as error:
        function(module.blocked)
    message = str(error.value)
    assert "imports from namespace-access modules" in message
    assert repr(module_name) in message
    assert "builtins, ctypes, gc, importlib, inspect, sys, types" in message
    assert "including submodules" in message
    assert "reconstructed module namespace" in message
    assert "importable helper module" in message
    assert "code=, pip=, or conda=" in message
    assert "dynamic namespace access" not in message


@pytest.mark.parametrize("module_level", [False, True], ids=["body", "module"])
@pytest.mark.parametrize(
    ("import_statement", "expression"),
    [
        ("import sys", "sys.stderr"),
        ("import sys as diagnostic", "diagnostic.stderr"),
        ("from sys import stderr", "stderr"),
        ("from sys import stderr as error_stream", "error_stream"),
        ("import sys", "sys.version_info"),
        ("import sys as diagnostic", "diagnostic.version_info"),
        ("from sys import version_info", "version_info"),
        ("from sys import version_info as python_version", "python_version"),
        ("import importlib.metadata", "importlib.metadata.version('pytest')"),
        ("import importlib.metadata as diagnostic", "diagnostic.version('pytest')"),
        ("from importlib import metadata", "metadata.version('pytest')"),
        (
            "from importlib import metadata as diagnostic",
            "diagnostic.version('pytest')",
        ),
        ("from importlib.metadata import version", "version('pytest')"),
        (
            "from importlib.metadata import version as diagnostic",
            "diagnostic('pytest')",
        ),
    ],
)
def test_diagnostic_namespace_operations_package_and_run(
    helper_package, module_level, import_statement, expression
):
    if module_level:
        source = (
            f"{import_statement}\n\n"
            "def probe(value: str) -> str:\n"
            f"    return str({expression}) + value\n"
        )
    else:
        source = (
            "def probe(value: str) -> str:\n"
            f"    {import_statement}\n"
            f"    return str({expression}) + value\n"
        )
    module = helper_package("fx_diagnostic_operation", {"__init__.py": source})

    packaged = artifact(function(module.probe)).decode()
    namespace = {}
    exec(compile(packaged, "user_function.py", "exec"), namespace)
    assert namespace["probe"]("!").endswith("!")


@pytest.mark.parametrize(
    ("body", "operation"),
    [
        ("import sys\nreturn str(sys.modules)", "sys.modules"),
        ("import sys as s\nreturn str(s.path)", "s.path"),
        ("import sys\nreturn str(sys.version)", "sys.version"),
        ("import sys\nreturn str(sys.stdout)", "sys.stdout"),
        ("import sys\nreturn str(getattr(sys, 'stderr'))", "sys"),
        ("import sys\nstream = sys\nreturn str(stream)", "sys"),
        ("import sys\nsys = object()\nreturn str(sys)", "sys"),
        ("from sys import path\nreturn str(path)", "sys.path"),
        (
            "import importlib.metadata\n"
            "return importlib.metadata.distribution('pytest').version",
            "importlib.metadata.distribution",
        ),
        (
            "import importlib.metadata as m\nreturn m.distribution('pytest').version",
            "m.distribution",
        ),
        (
            "from importlib.metadata import distribution\n"
            "return distribution('pytest').version",
            "importlib.metadata.distribution",
        ),
        (
            "from importlib.metadata import version\nreturn str(version.__globals__)",
            "version.__globals__",
        ),
        (
            "import importlib\nreturn str(importlib.import_module('os'))",
            "importlib",
        ),
        (
            "from importlib import import_module\nreturn str(import_module('os'))",
            "importlib",
        ),
        (
            "import importlib.resources\nreturn str(importlib.resources.files('x'))",
            "importlib.resources",
        ),
        ("import inspect\nreturn str(inspect.currentframe())", "inspect"),
        (
            "from ctypes import util\nreturn str(util.find_library('c'))",
            "ctypes",
        ),
        ("import gc\nreturn str(gc.get_objects())", "gc"),
        ("import builtins\nreturn str(builtins)", "builtins"),
        ("import types\nreturn str(types.SimpleNamespace())", "types"),
    ],
)
def test_unsupported_namespace_operations_are_rejected(helper_package, body, operation):
    source = "def blocked(value: str) -> str:\n" + textwrap.indent(body, "    ")
    module = helper_package(
        "fx_unsupported_namespace_operation", {"__init__.py": source}
    )

    with pytest.raises(ValueError) as error:
        function(module.blocked)
    message = str(error.value)
    assert repr(operation) in message
    assert "supported diagnostic operations" in message


@pytest.mark.parametrize(
    ("preamble", "body", "operation"),
    [
        (
            "import sys as diagnostic",
            "return str(diagnostic.modules)",
            "diagnostic.modules",
        ),
        (
            "import importlib.metadata as diagnostic",
            "return diagnostic.distribution('pytest').version",
            "diagnostic.distribution",
        ),
        ("from sys import stderr", "return str(stderr.__class__)", "stderr.__class__"),
    ],
)
def test_module_level_diagnostic_alias_rejects_unsupported_use(
    helper_package, preamble, body, operation
):
    source = f"{preamble}\n\ndef blocked(value: str) -> str:\n    {body}\n"
    module = helper_package("fx_diagnostic_alias", {"__init__.py": source})

    with pytest.raises(ValueError) as error:
        function(module.blocked)
    assert repr(operation) in str(error.value)


@pytest.mark.filterwarnings("ignore:lancedb.udf is deprecated:DeprecationWarning")
def test_udf_namespace_import_error_explains_the_helper_alternative():
    with pytest.raises(ValueError, match="ctypes.util.*importable helper module"):

        @udf
        def probe(value: str) -> str:
            import ctypes.util

            return str(ctypes.util.find_library(value))


@pytest.mark.parametrize(
    "operation", ["globals", "locals", "vars", "eval", "exec", "compile", "__import__"]
)
def test_dynamic_namespace_errors_name_the_operation_and_remedy(
    helper_package, operation
):
    module = helper_package(
        "fx_namespace_operation",
        {
            "__init__.py": (
                f"def blocked(value: str) -> str:\n    return str({operation})\n"
            )
        },
    )
    with pytest.raises(ValueError) as error:
        function(module.blocked)
    message = str(error.value)
    assert f"dynamic namespace access: ['{operation}']" in message
    assert "Reference dependencies explicitly" in message
    assert "importable helper module" in message


@pytest.mark.parametrize("ship_source", [False, True])
def test_namespace_access_in_importable_helpers_keeps_its_module_namespace(
    helper_package, ship_source
):
    helpers = helper_package(
        "fx_namespace_helper",
        {
            "__init__.py": """
                import ctypes.util

                def module_name():
                    return ctypes.util.__name__
            """,
        },
    )
    entry = helper_package(
        "fx_namespace_entry",
        {
            "__init__.py": """
                from fx_namespace_helper import module_name

                def probe(value: str) -> str:
                    return module_name() + value
            """,
        },
    )
    options = {"code": [helpers]} if ship_source else {"pip": ["fx-namespace-helper"]}
    definition = function(**options)(entry.probe)
    if ship_source:
        files = bundle_files(definition)
        assert "import ctypes.util" in files["fx_namespace_helper/__init__.py"]
        source = files["user_function.py"]
    else:
        source = artifact(definition).decode()
    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    assert namespace["probe"]("!") == "ctypes.util!"


def test_binding_passes_initialization_as_constants():
    version = FunctionVersion.from_json(
        json.dumps(
            {
                **json.loads(
                    (FIXTURES / "remote_function_version.canonical.json").read_text()
                ),
                "signature": {
                    "inputs": [
                        {"name": "text", "arrow_type": "utf8", "nullable": True}
                    ],
                    "output": {
                        "kind": "scalar",
                        "arrow_type": "list<float32>",
                        "nullable": False,
                    },
                    "initialization": [
                        {"name": "model", "arrow_type": "utf8", "nullable": False},
                        {"name": "dimensions", "arrow_type": "int32", "nullable": True},
                    ],
                },
            }
        )
    )
    application = version(text=col("body"), model="small", dimensions=(512))
    assert dict(application.initialization) == {"model": "small", "dimensions": 512}
    assert json.loads(application.to_canonical_json())["initialization"] == {
        "dimensions": 512,
        "model": "small",
    }
    assert version(text=col("body"), model="small").initialization == {"model": "small"}

    with pytest.raises(TypeError, match=r"missing initialization: \['model'\]"):
        version(text=col("body"))
    with pytest.raises(TypeError, match="takes a constant"):
        version(text=col("body"), model=col("model"))
    with pytest.raises(ValueError, match="must be finite"):
        version(text=col("body"), model="small", dimensions=float("nan"))
    with pytest.raises(TypeError, match="takes booleans"):
        version(text=col("body"), model=object())


def test_vendored_package_resources_survive_an_isolated_import(
    tmp_path, helper_package
):
    package = helper_package(
        "fx_vendor",
        {
            "__init__.py": "from .vendor.model import predict",
            "vendor/__init__.py": "",
            "vendor/model.py": """
                import hashlib
                import json
                from importlib.resources import files

                def predict(value):
                    root = files("fx_vendor")
                    payload = root.joinpath("label-maps/payload.bin").read_bytes()
                    metadata = json.loads(root.joinpath("models.json").read_text())
                    source = root.joinpath("vendor/model.py").read_bytes()
                    source_digest = hashlib.sha256(source).hexdigest()
                    assert source_digest == metadata["source_sha256"]
                    assert hashlib.sha256(payload).hexdigest() == metadata["sha256"]
                    return value + metadata["offset"]
            """,
            "models.json": "{}",
        },
    )
    payload = b"\x00\xff\r\nvendored model data"
    package_root = Path(package.__file__).parent
    (package_root / "label-maps").mkdir()
    (package_root / "label-maps/payload.bin").write_bytes(payload)
    module_path = package_root / "vendor/model.py"
    module_bytes = (
        module_path.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")
    )
    module_path.write_bytes(module_bytes)
    (package_root / "models.json").write_bytes(
        json.dumps(
            {
                "sha256": hashlib.sha256(payload).hexdigest(),
                "source_sha256": hashlib.sha256(module_bytes).hexdigest(),
                "offset": 7,
            }
        ).encode()
        + b"\r\n"
    )

    entry = helper_package(
        "fx_vendor_entry",
        {
            "__init__.py": """
        import fx_vendor
        from lancedb import function

        @function(code=[fx_vendor])
        def vendored(value: int) -> int:
            return fx_vendor.predict(value)
    """
        },
    )
    vendored = entry.vendored

    first_digest = vendored.registration_request.artifact.digest
    bundle = json.loads(artifact(vendored))
    isolated = tmp_path / "isolated"
    isolated.mkdir()
    for name, content in bundle["files"].items():
        target = isolated / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content.encode("utf-8"))
    for name, content in bundle["resources"].items():
        target = isolated / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(base64.b64decode(content))
    assert (isolated / "fx_vendor/models.json").read_bytes().endswith(b"\r\n")
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "import sys; sys.path.insert(0, sys.argv[1]); "
            "from user_function import vendored; assert vendored(3) == 10",
            str(isolated),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    (package_root / "models.json").write_text('{"offset": 8}')
    assert (
        function(code=[package])(
            vendored._function
        ).registration_request.artifact.digest
        != first_digest
    )


def module_batch(values, name="value"):
    array = pa.array(values)
    schema = pa.schema([pa.field(name, array.type, nullable=False)])
    return pa.record_batch([array], schema=schema)


def test_decorator_module_entry_lazy_snapshot(helper_package, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from lancedb import functions

    package_calls = []
    package = functions._code_files

    def record(modules, **kwargs):
        if kwargs.get("worker_api"):
            package_calls.append(modules)
        return package(modules, **kwargs)

    monkeypatch.setattr(functions, "_code_files", record)
    module = helper_package(
        "fx_declarations",
        {
            "__init__.py": """\
                import sys
                import lancedb

                @lancedb.function
                def legacy(value: int) -> int:
                    return value + 1

                @lancedb.function(source="module", code=[sys.modules[__name__]],
                                   init={"offset": 5})
                class Score:
                    def __init__(self, offset: int, scale: int = 2):
                        self.offset = offset
                        self.scale = scale

                    def __call__(self, value: int) -> int:
                        return value * self.scale + self.offset

                public_alias = Score
            """,
        },
    )
    definition = module.public_alias
    assert isinstance(definition, FunctionDefinition)
    assert not package_calls
    assert definition()(3) == 11
    assert definition(4)(3) == 17
    assert not package_calls

    with monkeypatch.context() as changes:
        changes.setattr(module, "Score", object())
        with pytest.raises(ValueError, match="export the same Function"):
            definition.registration_request
    assert not package_calls

    def materialize(index):
        if index % 2:
            return definition.bind_secrets(None)
        return definition.registration_request

    with ThreadPoolExecutor(max_workers=4) as pool:
        requests = list(pool.map(materialize, range(8)))
    assert len(package_calls) == 1
    assert all(request is requests[0] for request in requests)
    assert requests[0].artifact.kind == "python_module_bundle"
    assert json.loads(artifact(definition))["files"]["user_function.py"] == (
        "from fx_declarations import Score as entry\n"
    )
    assert definition.dry_run(module_batch([3])).values.to_pylist() == [11]
    assert len(package_calls) == 1
    assert definition(4)(3) == 17
    assert module.legacy.registration_request.artifact.kind == "python_callable"


def test_module_factory_worker_api_schema_only_and_legacy_bytes(helper_package):
    module = helper_package(
        "fx_worker_schema",
        {
            "__init__.py": """\
                from __future__ import annotations

                import lancedb
                from lancedb.worker import BlobReader as Reader, BlobWriter, Table

                schema_field = BlobWriter.field("data", nullable=False)

                @lancedb.function(source="module")
                def peer(value: int) -> int:
                    return value * 2

                def score(value: int) -> int:
                    import inspect
                    assert inspect.isfunction(peer)
                    return peer(value)

                def copy(value: Reader | None) -> BlobWriter:
                    raise AssertionError("only available in the worker")

                def rows(value: int) -> Table:
                    yield {"value": value}

                def blob_rows(value: Reader) -> Table:
                    yield {"value": value.size()}

                def binary_rows(value: bytes) -> Table:
                    yield {"value": len(value)}
            """,
        },
    )
    legacy = FunctionDefinition.from_module(module.score, code=[module])
    authored = FunctionDefinition.from_module(
        module, "score", worker_api=True, code=[module]
    )
    assert legacy.registration_request.artifact.kind == "python_bundle"
    assert authored.registration_request.artifact.kind == "python_module_bundle"
    assert artifact(legacy) == artifact(authored)
    assert authored.dry_run(module_batch([4])).values.to_pylist() == [8]
    with pytest.raises(TypeError, match="decorated FunctionDefinition directly"):
        FunctionDefinition.from_module(module, "peer", worker_api=True)

    copy = FunctionDefinition.from_module(module.copy, worker_api=True, code=[module])
    signature = copy.registration_request.signature
    assert signature.inputs[0].nullable and signature.inputs[0].blob_access == "reader"
    assert signature.output.kind == "scalar_blob_writer"
    with pytest.raises(ValueError, match="cannot open BlobReader"):
        copy.dry_run(module_batch([0]))
    schema = pa.schema([pa.field("value", pa.int64(), nullable=False)])
    rows = FunctionDefinition.from_module(
        module.rows, worker_api=True, code=[module], output_schema=schema
    )
    assert rows.registration_request.signature.output.kind == "table"
    blob_rows = FunctionDefinition.from_module(
        module.blob_rows, worker_api=True, code=[module], output_schema=schema
    )
    assert blob_rows.registration_request.signature.output.kind == "table"
    blob_input = blob_rows.registration_request.signature.inputs[0]
    assert blob_input.arrow_type == "blob_v2" and blob_input.blob_access == "reader"
    binary_rows = FunctionDefinition.from_module(
        module.binary_rows, worker_api=True, code=[module], output_schema=schema
    )
    assert binary_rows.registration_request.signature.output.kind == "table"
    assert binary_rows.registration_request.signature.inputs[0].arrow_type == "binary"
    assert binary_rows.registration_request.signature.inputs[0].blob_access is None
    serialized_input = json.loads(binary_rows.registration_request.to_canonical_json())[
        "signature"
    ]["inputs"][0]
    assert serialized_input == {
        "name": "value",
        "arrow_type": "binary",
        "nullable": False,
    }
    assert "blob_access" not in serialized_input
    blob_bytes_rows = FunctionDefinition.from_module(
        module.binary_rows,
        worker_api=True,
        code=[module],
        input_schema=pa.schema(
            [
                module.schema_field.with_name("value").with_metadata(
                    {b"ARROW:extension:name": b"lance.blob.v2"}
                )
            ]
        ),
        output_schema=schema,
    )
    assert blob_bytes_rows.registration_request.signature.output.kind == "table"
    blob_input = blob_bytes_rows.registration_request.signature.inputs[0]
    assert blob_input.arrow_type == "blob_v2" and blob_input.blob_access == "bytes"


def test_module_entry_runs_authored_decorator_and_preserves_traceback(helper_package):
    source = textwrap.dedent("""\
        from functools import wraps

        def increment(fn):
            @wraps(fn)
            def wrapped(*args, **kwargs):
                return fn(*args, **kwargs) + 1
            return wrapped

        # Keep this comment and blank line in the shipped source.

        @increment
        def score(value: int) -> int:
            if value < 0:
                raise ValueError("negative input")
            return 2 * value
    """).replace("\n", "\r\n")
    package = helper_package(
        "fx_scoring",
        {
            "__init__.py": "from . import scoring",
            "scoring.py": source.encode("utf-8"),
        },
    )
    score = package.scoring.score
    fn = FunctionDefinition.from_module(score, code=[package])
    request = fn.registration_request
    assert request.name == "score"
    assert request.artifact.entrypoint == "entry"
    assert bundle_files(fn)["user_function.py"] == (
        "from fx_scoring.scoring import score as entry\n"
    )
    assert bundle_files(fn)["fx_scoring/scoring.py"] == source
    assert fn(2) == 5
    result = fn.dry_run(module_batch([2, -1]), error_policy="skip")
    assert result.values is not None, result
    assert result.values.to_pylist() == [5, None]
    (error,) = result.row_errors
    line = next(i for i, text in enumerate(source.splitlines(), 1) if "raise" in text)
    assert f'scoring.py", line {line}, in score' in error.traceback
    with pytest.raises(TypeError, match="decorated wrappers"):
        function(score)


def test_module_entry_keeps_callable_decorator_state_private(helper_package):
    package = helper_package(
        "fx_decorated",
        {
            "__init__.py": """
        from functools import update_wrapper

        class Increment:
            def __init__(self, fn):
                self._function = fn
                update_wrapper(self, fn)

            def __call__(self, value):
                return self._function(value) + 1

        @Increment
        def score(value: int) -> int:
            return 2 * value
        """
        },
    )
    fn = FunctionDefinition.from_module(package.score, code=[package])
    assert fn(2) == 5
    result = fn.dry_run(module_batch([2]))
    assert result.values is not None, result
    assert result.values.to_pylist() == [5]


def test_decorated_class_keeps_explicit_batch_signature(helper_package):
    helper_package("fx_signature", {"__init__.py": "from inspect import signature"})
    package = helper_package(
        "fx_batch",
        {
            "__init__.py": """
        import fx_signature
        import pyarrow as arrow
        from lancedb import function

        @function(
            code=[fx_signature],
            input_schema=arrow.schema([arrow.field("value", arrow.int64(), False)]),
            output_schema=arrow.int64(),
        )
        class BatchSize:
            def __init__(self):
                self.__wrapped__ = len
                self.__signature__ = fx_signature.signature(self.__call__)

            def __call__(self, value: 'arrow.Array') -> arrow.Array:
                if isinstance(value, arrow.Array):
                    return arrow.array([len(value)] * len(value))
                return 1
        """
        },
    )
    result = package.BatchSize.dry_run(module_batch([2, 7]))
    assert result.values is not None, result
    assert result.values.to_pylist() == [2, 2]


def test_module_entry_checks_decorated_arrow_inputs_before_shipping(helper_package):
    package = helper_package(
        "fx_arrays",
        {
            "decorators.py": """
        from functools import update_wrapper

        class Forward:
            def __init__(self, fn):
                update_wrapper(self, fn)

            def __call__(self, value):
                return self.__wrapped__(value)
        """,
            "__init__.py": """
        from __future__ import annotations
        import pyarrow as pa
        from pyarrow import Array as Values
        from .decorators import Forward

        @Forward
        def aliased(value: Values) -> Values:
            return value.slice(0)

        @Forward
        def score(value: pa.Array) -> pa.Array:
            return value.slice(0)
        """,
        },
    )
    batch = module_batch([2, 7])
    options = dict(code=[package], input_schema=batch.schema, output_schema=pa.int64())
    with pytest.raises(TypeError, match="worker.*value.*pyarrow.Array"):
        FunctionDefinition.from_module(package.aliased, **options)
    fn = FunctionDefinition.from_module(package.score, **options)
    result = fn.dry_run(batch)
    assert result.values is not None, result
    assert result.values.to_pylist() == [2, 7]


def test_module_entry_requires_object_identity_or_explicit_export(helper_package):
    module = helper_package(
        "fx_exports",
        {
            "__init__.py": """
        def build(offset):
            def score(value: int) -> int:
                return value + offset
            return score

        score = build(1)
        other = build(10)
    """
        },
    )
    with pytest.raises(ValueError, match="from_module.*attr"):
        FunctionDefinition.from_module(module.other, code=[module])
    with pytest.raises(ValueError, match="fx_exports.*missing"):
        FunctionDefinition.from_module(module, "missing", code=[module])
    fn = FunctionDefinition.from_module(module, "other", code=[module])
    assert fn.registration_request.name == "other"
    result = fn.dry_run(module_batch([2]))
    assert result.values is not None, result
    assert result.values.to_pylist() == [12]
    assert set(bundle_files(FunctionDefinition.from_module(module.score))) == {
        "user_function.py"
    }


def test_module_entry_imports_installed_wheel_without_bundling_it():
    from packaging.utils import is_normalized_name

    fn = FunctionDefinition.from_module(is_normalized_name, pip=["packaging>=24"])
    assert fn.registration_request.runtime.environment.packages == ("packaging>=24",)
    assert bundle_files(fn) == {
        "user_function.py": "from packaging.utils import is_normalized_name as entry\n"
    }
    result = fn.dry_run(module_batch(["my-package", "My_Package"], name="name"))
    assert result.values is not None, result
    assert result.values.to_pylist() == [True, False]


def test_module_entry_class_and_cached_call(helper_package):
    module = helper_package(
        "fx_model",
        {
            "__init__.py": """
        from functools import cache

        class Scale:
            def __init__(self, factor: int):
                self.factor = factor

            @cache
            def __call__(self, value: int) -> int:
                return self.factor * value
    """
        },
    )
    fn = FunctionDefinition.from_module(module.Scale, name="scale", code=[module])
    assert fn.registration_request.name == "scale"
    assert fn(3)(4) == 12
    result = fn.dry_run(module_batch([4]), init={"factor": 3})
    assert result.values is not None, result
    assert result.values.to_pylist() == [12]

    init = {"factor": 5}
    fixed = FunctionDefinition.from_module(
        module.Scale, name="scale", code=[module], init=init
    )
    init["factor"] = 9
    assert fixed.registration_request.signature.initialization == ()
    assert fixed.registration_request.runtime == fn.registration_request.runtime
    assert fixed.registration_request.artifact == fn.registration_request.artifact
    assert fixed()(4) == 20
    assert fixed.dry_run(module_batch([4])).values.to_pylist() == [20]


@pytest.mark.parametrize("wrapper", ["async def wrapped(value)", "def wrapped()"])
def test_module_entry_checks_actual_wrapper(helper_package, wrapper):
    module = helper_package(
        "fx_bad_wrapper",
        {
            "__init__.py": f"""
        from functools import wraps
        def score(value: int) -> int:
            return value
        @wraps(score)
        {wrapper}:
            return 1
    """
        },
    )
    with pytest.raises(TypeError, match="synchronous|declared parameters"):
        FunctionDefinition.from_module(module, "wrapped", code=[module])


def test_module_entry_checks_callable_instance_signature(helper_package):
    module = helper_package(
        "fx_instance",
        {
            "__init__.py": """
        from functools import update_wrapper

        class ZeroArgs:
            def __init__(self, fn):
                update_wrapper(self, fn)

            def __call__(self):
                return 42

        @ZeroArgs
        def score(value: int) -> int:
            return value
        """
        },
    )
    with pytest.raises(TypeError, match="declared parameters"):
        FunctionDefinition.from_module(module.score, code=[module])


@pytest.mark.parametrize("bad_name", ["not-valid.py", "bad-dir/helper.py", "class.py"])
def test_module_entry_rejects_unshippable_source(helper_package, bad_name):
    module = helper_package(
        "fx_invalid",
        {
            "__init__.py": "def score(value: int) -> int: return value",
            bad_name: "",
        },
    )
    with pytest.raises(ValueError, match="cannot ship") as exc:
        FunctionDefinition.from_module(module.score, code=[module])
    assert bad_name in str(exc.value)


def test_module_entry_rejects_symlink(helper_package, tmp_path):
    module = helper_package(
        "fx_link",
        {
            "__init__.py": "def score(value: int) -> int: return value",
        },
    )
    (tmp_path / "fx_link/alias.py").symlink_to("__init__.py")
    with pytest.raises(ValueError, match="symlink.*alias.py"):
        FunctionDefinition.from_module(module.score, code=[module])


@pytest.mark.parametrize(
    "definition",
    [
        "def score(value: BlobReader | None) -> int: ...",
        "def score(value: BlobWriter) -> int: ...",
        "def score(value: Table[int]) -> int: ...",
        "def score(value: int) -> BlobWriter: ...",
        "def score(value: int) -> Table[int]: yield value",
        "class score:\n    def __init__(self, data: BlobReader): ...\n"
        "    def __call__(self, value: int) -> int: ...",
    ],
)
def test_module_entry_rejects_worker_only_types(helper_package, definition):
    module = helper_package(
        "fx_runtime",
        {
            "__init__.py": (
                "from __future__ import annotations\n"
                "from lancedb.functions import BlobReader, BlobWriter, Table\n"
                + definition
            )
        },
    )
    with pytest.raises(TypeError, match="@lancedb.function.*code="):
        FunctionDefinition.from_module(module.score, code=[module])


def test_code_packages_ship_as_a_bundle_and_version_with_their_source(
    tmp_path, helper_package
):
    files = {
        "__init__.py": "",
        "rate.py": """
            class TokenBucket:
                def __init__(self, tokens_per_minute):
                    self.tokens_per_minute = tokens_per_minute
        """,
        "__pycache__/rate.cpython-312.pyc": "",
        "fixtures/data.json": "{}",
        "not-a-module.py": "",
    }
    helper_package("fx_helpers", files)
    (tmp_path / "fx_helpers_functions.py").write_text(
        textwrap.dedent(
            """
            import fx_helpers
            from fx_helpers.rate import TokenBucket
            from lancedb import function


            @function(code=[fx_helpers])
            class limited:
                def __init__(self, tpm: int):
                    self.limiter = TokenBucket(tpm)

                def __call__(self, value: int) -> int:
                    return value
            """
        )
    )

    def define():
        sys.modules.pop("fx_helpers_functions", None)
        importlib.invalidate_caches()
        return importlib.import_module("fx_helpers_functions").limited

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        first = define()
    assert len(caught) == 1
    warning = str(caught[0].message)
    assert "fx_helpers/fixtures/data.json" not in warning
    assert "fx_helpers/not-a-module.py" in warning

    assert "safe relative names" in warning
    assert "importable Python module names" in warning
    resources = json.loads(artifact(first))["resources"]
    assert base64.b64decode(resources["fx_helpers/fixtures/data.json"]) == b"{}"
    assert "__pycache__" not in warning
    assert ".pyc" not in warning
    shipped = bundle_files(first)
    assert sorted(shipped) == [
        "fx_helpers/__init__.py",
        "fx_helpers/rate.py",
        "user_function.py",
    ]
    assert (
        "from fx_helpers.rate import TokenBucket as TokenBucket"
        in (shipped["user_function.py"])
    )

    # Only the helper changes: a new artifact digest, the same environment.
    helper_package(
        "fx_helpers", {**files, "rate.py": textwrap.dedent(files["rate.py"]) + "# v2\n"}
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        second = define()
    assert len(caught) == 1
    assert (
        first.registration_request.artifact.digest
        != second.registration_request.artifact.digest
    )
    assert first.registration_request.runtime == second.registration_request.runtime


def test_code_package_cache_artifacts_do_not_warn(helper_package):
    cache = helper_package(
        "fx_cache",
        {
            "__init__.py": "",
            "__pycache__/ignored.cpython-312.pyc": "",
            "stale.pyo": "",
        },
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")

        @function(code=[cache])
        def cache_only(value: int) -> int:
            return value

    assert not caught
    assert sorted(bundle_files(cache_only)) == [
        "fx_cache/__init__.py",
        "user_function.py",
    ]


def test_code_package_resources_keep_nonidentifier_directories(helper_package):
    resources = helper_package(
        "fx_resources",
        {
            "__init__.py": "",
            "label-maps/labels.json": "{}",
        },
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")

        @function(code=[resources])
        def resource_boundary(value: int) -> int:
            return value

    assert not caught
    resources = json.loads(artifact(resource_boundary))["resources"]
    assert base64.b64decode(resources["fx_resources/label-maps/labels.json"]) == b"{}"
    assert sorted(bundle_files(resource_boundary)) == [
        "fx_resources/__init__.py",
        "user_function.py",
    ]


def test_code_rejects_submodules_duplicates_and_non_modules(helper_package):
    helpers = helper_package("fx_rejects", {"__init__.py": "", "sub.py": ""})
    import fx_rejects.sub

    for code, message in [
        ([fx_rejects.sub], "top-level modules"),
        ([helpers, helpers], "more than once"),
        (["fx_rejects"], "imported modules"),
        ([json], "cannot ship module 'json'"),
    ]:
        with pytest.raises((TypeError, ValueError), match=message):

            @function(code=code)
            def f(value: int) -> int:
                return value


def test_local_module_outside_code_warns_at_registration(tmp_path, helper_package):
    """The worker most likely cannot import a local module that is neither
    shipped nor declared, but registration still succeeds: a declared
    distribution may install it under another name, and callers may rewrite
    the packaged source before registering it."""
    helper_package(
        "fx_local", {"__init__.py": "def normalize(value):\n    return value\n"}
    )

    def define(name, options):
        (tmp_path / f"{name}.py").write_text(
            textwrap.dedent(
                f"""
                from fx_local import normalize
                from lancedb import function


                @function({options})
                def {name}(value: int) -> int:
                    return normalize(value)
                """
            )
        )
        importlib.invalidate_caches()
        return getattr(importlib.import_module(name), name)

    with pytest.warns(UserWarning, match=r"local module.*code=\[fx_local\]"):
        local = define("fx_uses_local", "")
    assert "from fx_local import normalize" in artifact(local).decode()

    # A declared package that provides the module is trusted to install it.
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        installed = define("fx_uses_installed", "pip=['fx-local==1.0']")
    assert "from fx_local import normalize" in artifact(installed).decode()


def test_local_module_imported_in_function_body_warns_at_registration(
    tmp_path, helper_package
):
    """A direct import inside the packaged definition is checked too."""
    helper_package(
        "fx_body_local",
        {"__init__.py": "def normalize(value):\n    return value\n"},
    )
    sys.modules.pop("fx_body_local", None)

    def define(name, options):
        (tmp_path / f"{name}.py").write_text(
            textwrap.dedent(
                f"""
                from lancedb import function


                @function({options})
                def {name}(value: int) -> int:
                    import fx_body_local

                    return fx_body_local.normalize(value)
                """
            )
        )
        importlib.invalidate_caches()
        return getattr(importlib.import_module(name), name)

    with pytest.warns(UserWarning, match=r"local module.*code=\[fx_body_local\]"):
        local = define("fx_body_uses_local", "")
    assert "import fx_body_local" in artifact(local).decode()

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        installed = define("fx_body_uses_installed", "pip=['fx-body-local==1.0']")
    assert "import fx_body_local" in artifact(installed).decode()


def test_missing_module_without_declared_package_warns_at_registration(
    tmp_path, monkeypatch
):
    package = "fx_missing_remote_package_ent3448"
    monkeypatch.syspath_prepend(str(tmp_path))

    def define(name):
        (tmp_path / f"{name}.py").write_text(
            textwrap.dedent(
                f"""
                from lancedb import function


                @function(pip=())
                def {name}(value: int) -> int:
                    import {package}.plugin

                    return value
                """
            )
        )
        importlib.invalidate_caches()
        return getattr(importlib.import_module(name), name)

    with pytest.warns(UserWarning) as caught:
        definition = define("fx_uses_missing_package")

    message = str(caught[0].message)
    assert f"imports {package!r}" in message
    assert "unavailable in the client environment" in message
    assert "no declared pip/conda dependencies" in message
    assert "Remote availability cannot be verified" in message
    assert "confirm that the base image provides it" in message
    assert "cannot import" not in message
    assert f"import {package}.plugin" in artifact(definition).decode()

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        with pytest.raises(UserWarning, match="Remote availability cannot be verified"):
            define("fx_missing_package_as_error")


def test_resolved_or_declared_module_imports_do_not_warn(tmp_path, helper_package):
    package = "fx_missing_remote_package_ent3448"
    helper_package("fx_declared_code_package", {"__init__.py": ""})

    def define(name, body, options, imports=""):
        (tmp_path / f"{name}.py").write_text(
            textwrap.dedent(
                f"""
                {imports}
                from lancedb import function


                @function({options})
                def {name}(value: int) -> int:
                    {body}
                    return value
                """
            )
        )
        importlib.invalidate_caches()
        return getattr(importlib.import_module(name), name)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        define("fx_imports_stdlib", "import os.path", "")
        # Distribution names need not match the imported top-level module.
        define(
            "fx_imports_declared_pip",
            f"import {package}.plugin",
            "pip=['Pillow>=10']",
        )
        define(
            "fx_imports_declared_conda",
            f"import {package}.plugin",
            "conda=['numpy']",
        )
        define(
            "fx_imports_shipped_code",
            "import fx_declared_code_package",
            "code=[fx_declared_code_package]",
            "import fx_declared_code_package",
        )

    assert not caught


MMLB_HELPERS = {
    "__init__.py": "",
    "rate.py": """
        class TokenBucket:
            constructed = 0

            def __init__(self, tokens_per_minute):
                TokenBucket.constructed += 1
                self.tokens_per_minute = tokens_per_minute
                self.acquired = 0

            def acquire(self, tokens):
                self.acquired += tokens
    """,
    "embedding.py": """
        from fx_mmlb.rate import TokenBucket


        class OpenAIEmbedder:
            def __init__(self, model: str, tpm_limit: int, max_attempts: int = 6):
                self.model = model
                self.limiter = TokenBucket(tpm_limit)
                self.max_attempts = max_attempts

            def embed(self, texts):
                self.limiter.acquire(sum(len(text) for text in texts))
                return [[float(len(text))] for text in texts]
    """,
}

MMLB_FUNCTIONS = """
import pyarrow as pa

import fx_mmlb
from fx_mmlb.embedding import OpenAIEmbedder
from lancedb import function

TEXT = pa.schema([pa.field("text", pa.string())])
EMBEDDING = pa.list_(pa.field("item", pa.float64(), nullable=False))


@function(code=[fx_mmlb], input_schema=TEXT, output_schema=EMBEDDING)
class openai_embedding_batch(OpenAIEmbedder):
    def __call__(self, text: pa.Array) -> pa.Array:
        item = pa.field("item", pa.float64(), nullable=False)
        return pa.array(self.embed(text.to_pylist()), pa.list_(item))


@function(code=[fx_mmlb])
class openai_embedding(OpenAIEmbedder):
    def __call__(self, text: str) -> list[float]:
        return self.embed([text])[0]
"""


def test_shared_helpers_construct_state_on_every_path(tmp_path, helper_package):
    """The MMLB rate limiter, shared by a row and a batch Function: both are
    initialized through the same helper, so neither path can skip it."""
    helper_package("fx_mmlb", MMLB_HELPERS)
    (tmp_path / "fx_mmlb_functions.py").write_text(MMLB_FUNCTIONS)
    importlib.invalidate_caches()
    functions = importlib.import_module("fx_mmlb_functions")

    signatures = [
        functions.openai_embedding_batch.registration_request.signature,
        functions.openai_embedding.registration_request.signature,
    ]
    for signature in signatures:
        assert [field.name for field in signature.initialization] == [
            "model",
            "tpm_limit",
            "max_attempts",
        ]

    # Each bundle imports on its own, in a process that has never seen the
    # client's modules, the way the worker's image code layer does.
    for definition, call in [
        (
            functions.openai_embedding_batch,
            "instance(pa.array(['ab', 'abc'])).to_pylist()",
        ),
        (functions.openai_embedding, "[instance('ab'), instance('abc')]"),
    ]:
        worker = tmp_path / definition.__name__
        for path, source in bundle_files(definition).items():
            (worker / path).parent.mkdir(parents=True, exist_ok=True)
            (worker / path).write_text(source)
        probe = textwrap.dedent(
            f"""
            import sys
            sys.path.insert(0, {str(worker)!r})
            import pyarrow as pa
            import user_function
            from fx_mmlb.rate import TokenBucket
            cls = getattr(user_function, {definition.__name__!r})
            instance = cls(model="small", tpm_limit=1000)
            print(repr(({call}, TokenBucket.constructed, instance.limiter.acquired)))
            """
        )
        result = subprocess.run(
            [sys.executable, "-I", "-c", probe],
            capture_output=True,
            text=True,
            cwd=worker,
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == "([[2.0], [3.0]], 1, 5)"


def test_functions_import_the_methods_that_modules_expose(helper_package):
    """`random.randint` is a method of an object inside its module."""
    module = helper_package(
        "fx_module_methods",
        {
            "__init__.py": """
                import random
                from calendar import month as show_month
                from random import randint as pick
                from random import random as fraction
                from lancedb.functions import function

                own_pick = random.Random(3).randint

                @function
                def roll(value: int) -> str:
                    assert 0 <= fraction() < 1
                    return f"{pick(value, value)} {show_month(2026, value).strip()}"

                def roll_own(value: int) -> int:
                    return own_pick(value, value)
                """
        },
    )
    source = artifact(module.roll).decode()
    assert "from random import randint as pick" in source
    assert "from calendar import month as show_month" in source
    namespace = {}
    exec(source, namespace)
    assert namespace["roll"](7) == module.roll(7)

    with pytest.raises(TypeError, match="of type method in 'own_pick'"):
        function(module.roll_own)


def test_main_functions_load_the_submodules_they_use(tmp_path):
    """`import shop.text.case` binds only `shop`, which doesn't load the rest."""
    package = tmp_path / "shop" / "text"
    package.mkdir(parents=True)
    (tmp_path / "shop" / "__init__.py").write_text("")
    (tmp_path / "shop" / "rates.py").write_text("RATE = 3\n")
    (tmp_path / "shop" / "unused.py").write_text("")
    (package / "__init__.py").write_text("")
    (package / "case.py").write_text("upper = str.upper\n")
    (package / "trim.py").write_text("strip = str.strip\n")
    script = tmp_path / "submodules.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            import os.path

            import shop.rates
            import shop.text as words
            import shop.text.case
            import shop.text.trim
            import shop.unused
            from lancedb import function


            def shout(text):
                return shop.text.case.upper(text) * shop.rates.RATE


            @function
            def label(value: str) -> str:
                return os.path.join(shout(words.trim.strip(value)), "end")


            print(label(" a "))
            content = label.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert expected == os.path.join("AAA", "end")
    assert "shop.unused" not in source
    assert "os.path as" not in source

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(label(' a '))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_definitions_travel_by_source(tmp_path):
    """Notebook cells and scripts define helpers in __main__, which a worker
    cannot import; they are packaged by source, dependencies first."""
    script = tmp_path / "notebook.py"
    script.write_text(
        textwrap.dedent(
            """
            import json
            import math
            from dataclasses import dataclass

            from lancedb import function

            SCALE = 2


            @dataclass
            class Settings:
                factor: int


            def helper(value):
                return math.floor(value) * SCALE


            class Base:
                def run(self, value):
                    return helper(value) * self.settings.factor


            @function
            class scaled(Base):
                def __init__(self, factor: int):
                    self.settings = Settings(factor)

                def __call__(self, value: float) -> int:
                    return self.run(value)


            print(json.dumps(scaled.registration_request.to_canonical_json()))
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    request = json.loads(json.loads(result.stdout))
    assert request["artifact"]["kind"] == "python_callable"
    source = base64.b64decode(request["artifact"]["content"]["data"]).decode()
    assert source.index("def helper") < source.index("class Base")
    assert source.index("class Base") < source.index("class scaled")
    assert source.index("class Settings") < source.index("class scaled")
    assert "@dataclass" in source
    assert "SCALE = 2" in source

    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    assert namespace["scaled"](factor=3)(2.7) == 12


# Runs cells the way IPython does: `__main__` has no file, each cell is compiled
# under its own name, and `_ih` lists them all, even the ones that fail.
NOTEBOOK = """
import json
import linecache
import sys

_ih = [""]
for _cell in json.loads(sys.argv[1]):
    _ih.append(_cell)
    _name = f"<cell {len(_ih)}>"
    linecache.cache[_name] = (len(_cell), None, _cell.splitlines(True), _name)
    try:
        exec(compile(_cell, _name, "exec"), globals())
    except ZeroDivisionError:
        pass
print(json.dumps(scaled.registration_request.to_canonical_json()))
"""


def run_notebook(*cells):
    return subprocess.run(
        [sys.executable, "-c", NOTEBOOK, json.dumps(cells)],
        capture_output=True,
        text=True,
    )


def notebook_function(settings, factor):
    """Cells that define `settings` and then a Function that returns `factor`."""
    imports = """
import enum
import functools
import typing
from dataclasses import dataclass

from lancedb import function
"""
    scaled = f"""
@function
def scaled(value: int) -> int:
    return value * {factor}
"""
    return [imports, *settings, scaled]


def packaged_result(result, value):
    assert result.returncode == 0, result.stderr
    request = json.loads(json.loads(result.stdout))
    source = base64.b64decode(request["artifact"]["content"]["data"]).decode()
    namespace = {}
    exec(compile(source, "user_function.py", "exec"), namespace)
    return namespace["scaled"](value)


@pytest.mark.parametrize(
    "settings, factor",
    [
        ("@dataclass\nclass Settings:\n    factor: int", "Settings(3).factor"),
        (
            "@dataclass(slots=True)\nclass Settings:\n    factor: int = 3",
            "Settings().factor",
        ),
        ("class Settings(enum.Enum):\n    A = 3", "Settings.A.value"),
        (
            "class Settings(typing.NamedTuple):\n    factor: int = 3",
            "Settings().factor",
        ),
        (
            "class Settings(typing.TypedDict):\n    factor: int",
            "Settings(factor=3)['factor']",
        ),
        ("class Settings:\n    factor = 3", "Settings.factor"),
        (
            "class Settings:\n    @property\n    def factor(self):\n        return 3",
            "Settings().factor",
        ),
        ("class Settings(ValueError):\n    pass", "len(Settings('abc').args[0])"),
    ],
    ids=[
        "dataclass",
        "slots",
        "enum",
        "namedtuple",
        "typeddict",
        "constants",
        "property",
        "exception",
    ],
)
def test_notebook_classes_without_methods_travel_by_source(settings, factor):
    """Nothing in these classes records the cell that defined them."""
    result = run_notebook(*notebook_function([settings], factor))
    assert packaged_result(result, 5) == 15


@pytest.mark.parametrize(
    "old, new, factor",
    [
        (
            "class Settings:\n    factor = 3",
            "class Settings:\n    factor = 4",
            "Settings.factor",
        ),
        (
            "class Settings(enum.Enum):\n    A = 3",
            "class Settings(enum.Enum):\n    A = 4",
            "Settings.A.value",
        ),
        (
            "class Settings(typing.NamedTuple):\n    factor: int = 3",
            "class Settings(typing.NamedTuple):\n    factor: int = 4",
            "Settings().factor",
        ),
        (
            "class Settings:\n    @property\n    def factor(self):\n        return 3",
            "class Settings:\n    @property\n    def factor(self):\n        return 4",
            "Settings().factor",
        ),
        (
            "class Settings:\n"
            "    @functools.cached_property\n"
            "    def factor(self):\n"
            "        return 3",
            "class Settings:\n"
            "    @functools.cached_property\n"
            "    def factor(self):\n"
            "        return 4",
            "Settings().factor",
        ),
    ],
    ids=["constants", "enum", "namedtuple", "property", "cached_property"],
)
def test_notebook_class_source_is_the_one_that_ran(old, new, factor):
    edited = run_notebook(*notebook_function([old, new], factor))
    assert packaged_result(edited, 5) == 20

    # The cell with the edit fails before it reaches the class.
    failed = run_notebook(*notebook_function([old, f"1 / 0\n{new}"], factor))
    assert packaged_result(failed, 5) == 15


@pytest.mark.parametrize(
    "old, new, factor",
    [
        (
            "class Settings:\n    factor = 3\n    offset = 1",
            "class Settings:\n    factor = 3",
            "Settings.factor * Settings.offset",
        ),
        (
            "class Base:\n    factor = 3\nclass Settings(Base):\n    pass",
            "class Settings(Base):\n    factor = 4",
            "Settings.factor",
        ),
        (
            "@dataclass\nclass Settings:\n    factor: int",
            "@dataclass\nclass Settings:\n    scale: int",
            "Settings(3).factor",
        ),
        (
            "@dataclass(slots=True)\nclass Settings:\n    factor: int = 3",
            "@dataclass(slots=True)\nclass Settings:\n    factor: int",
            "Settings().factor",
        ),
        (
            "class Settings:\n    factor = 3",
            "class Settings:\n"
            "    factor = 3\n"
            "    def __init_subclass__(cls):\n"
            "        cls.factor = 4",
            "type('Child', (Settings,), {}).factor",
        ),
    ],
    ids=["removed", "added", "renamed_field", "removed_default", "added_method"],
)
def test_notebook_class_ignores_a_failed_edit_of_its_names(old, new, factor):
    result = run_notebook(*notebook_function([old, f"1 / 0\n{new}"], factor))
    assert packaged_result(result, 5) == 15


@pytest.mark.parametrize(
    "old, new, factor",
    [
        (
            "class Settings:\n    factor = 3",
            "class Settings:\n    factor = 4 * 10",
            "Settings.factor",
        ),
        (
            "class A:\n    factor = 3\n"
            "class B:\n    factor = 4\n"
            "class Settings(A):\n    pass",
            "class Settings(B):\n    pass",
            "Settings.factor",
        ),
        (
            "@dataclass\nclass Settings:\n    factor: int",
            "@dataclass\nclass Settings:\n    factor: int = 4",
            "getattr(Settings, 'factor', 3)",
        ),
        (
            "@dataclass\nclass Settings:\n    factor: int",
            "@dataclass(order=True)\nclass Settings:\n    factor: int",
            "(3 if Settings.__lt__ is object.__lt__ else 4)",
        ),
        (
            "@dataclass\nclass Settings:\n    factor: int = 3",
            "@dataclass\nclass Settings:\n    factor: float = 3",
            "(3 if Settings.__annotations__['factor'] == 'int' else 4)",
        ),
        (
            "@dataclass\nclass Settings:\n    factor: int\n    offset: int",
            "@dataclass\nclass Settings:\n    offset: int\n    factor: int",
            "Settings(3, 4).factor",
        ),
        (
            "class Settings:\n    factor = 3",
            "class Settings:\n    factor = 3\n    globals().update(value=9)",
            "Settings.factor",
        ),
        (
            "class Settings:\n    factors = [1, 1.0]",
            "class Settings:\n    factors = [1, True]",
            "(4 if Settings.factors[1] is True else 3)",
        ),
    ],
    ids=[
        "expression",
        "base",
        "added_default",
        "decorator",
        "annotation",
        "field_order",
        "statement",
        "nested_type",
    ],
)
def test_notebook_class_ignores_a_failed_edit_it_cannot_confirm(old, new, factor):
    result = run_notebook(*notebook_function([old, f"1 / 0\n{new}"], factor))
    assert packaged_result(result, 5) == 15


@pytest.mark.parametrize(
    "settings, factor",
    [
        ("class Settings:\n    factor = 1 + 2", "Settings.factor"),
        (
            "class Settings(enum.Enum):\n    A = enum.auto()",
            "Settings.A.value",
        ),
        (
            "import dataclasses\n"
            "@dataclass\n"
            "class Settings:\n"
            "    factors: list = dataclasses.field(default_factory=list)",
            "len(Settings().factors)",
        ),
        ("@enum.unique\nclass Settings(enum.Enum):\n    A = 3", "Settings.A.value"),
        (
            "from pydantic import BaseModel\n"
            "class Settings(BaseModel):\n"
            "    factor: int = 3",
            "Settings().factor",
        ),
        (
            "class Base:\n    factor = 3\n"
            "class Settings(Base):\n    pass\n"
            "class Base:\n    factor = 4",
            "Settings.factor",
        ),
        ("class Settings:\n    factor = 3\nSettings.offset = 1", "Settings.factor"),
    ],
    ids=["expression", "auto", "field", "decorator", "metaclass", "rebound", "changed"],
)
def test_notebook_class_that_cannot_be_confirmed_is_rejected(settings, factor):
    result = run_notebook(*notebook_function([settings], factor))
    assert result.returncode != 0
    assert "requires inspectable Python source for 'Settings'" in result.stderr


@pytest.mark.parametrize(
    "old, new, factor",
    [
        (
            "import pydantic\n@dataclass\nclass Settings:\n    factor: int",
            "@pydantic.dataclasses.dataclass\nclass Settings:\n    factor: int",
            "Settings('3').factor",
        ),
        (
            "import pydantic\n"
            "@pydantic.dataclasses.dataclass\n"
            "class Settings:\n"
            "    factor: int",
            "1 / 0\n@dataclass\nclass Settings:\n    factor: int",
            "Settings('3').factor",
        ),
        (
            "import attrs\nclass Settings:\n    factor: int",
            "@attrs.define\nclass Settings:\n    factor: int",
            "Settings(3).factor",
        ),
        (
            "import attrs\n@attrs.define\nclass Settings:\n    factor: int",
            "1 / 0\nclass Settings:\n    factor: int",
            "Settings(3).factor",
        ),
        (
            "class Base:\n    def __lt__(self, other):\n        return True\n"
            "@functools.total_ordering\nclass Settings(Base):\n    pass",
            "1 / 0\nclass Settings(Base):\n    pass",
            "(4 if Settings.__ge__ is object.__ge__ else 3)",
        ),
        (
            "@enum.global_enum\nclass Settings(enum.Enum):\n    A = 3",
            "1 / 0\nclass Settings(enum.Enum):\n    A = 3",
            "(4 if 'Settings' in str(Settings.A) else 3)",
        ),
        (
            "class Settings(enum.Flag, boundary=enum.KEEP):\n    A = 1",
            "1 / 0\nclass Settings(enum.Flag):\n    A = 1",
            "Settings(3).value",
        ),
        (
            "class Base:\n"
            "    factors = {}\n"
            "    def __init_subclass__(cls, factor=4):\n"
            "        Base.factors[cls.__name__] = factor\n"
            "class Settings(Base, factor=3):\n    pass",
            "1 / 0\nclass Settings(Base):\n    pass",
            "Settings.factors['Settings']",
        ),
        (
            "import dataclasses\n@dataclass\nclass Settings:\n"
            "    factor: int\n    offset: int = dataclasses.field(kw_only=True)",
            "1 / 0\n@dataclass(kw_only=True)\nclass Settings:\n"
            "    factor: int\n    offset: int",
            "Settings(3, offset=1).factor",
        ),
        (
            "class A:\n    factor = 3\nclass Settings:\n    kinds = [A]",
            "class A:\n    factor = 4",
            "Settings.kinds[0].factor",
        ),
        (
            "class Number(int):\n    pass\nclass Settings:\n    factors = [Number(3)]",
            "1 / 0\nclass Settings:\n    factors = [3]",
            "(4 if type(Settings.factors[0]) is int else 3)",
        ),
    ],
    ids=[
        "pydantic_added",
        "pydantic_removed",
        "attrs_added",
        "attrs_removed",
        "total_ordering",
        "global_enum",
        "boundary",
        "class_keyword",
        "kw_only_field",
        "rebound_in_container",
        "subclass_in_container",
    ],
)
def test_notebook_class_that_matches_no_cell_is_rejected(old, new, factor):
    """No definition says what the live class does, although one looks like it."""
    if "attrs" in old:
        pytest.importorskip("attrs")
    result = run_notebook(*notebook_function([old, new], factor))
    assert result.returncode != 0
    assert "requires inspectable Python source for 'Settings'" in result.stderr


@pytest.mark.parametrize(
    "old",
    [
        "class Settings:\n"
        "    def __init__(self, factor):\n"
        "        self.factor = factor",
        "@dataclass\n"
        "class Settings:\n"
        "    factor: int\n"
        "    def __repr__(self):\n"
        "        return 'Settings'",
        "@dataclass\n"
        "class Settings:\n"
        "    factor: int\n"
        "    def __eq__(self, other):\n"
        "        return True",
    ],
    ids=["init", "repr", "eq"],
)
def test_notebook_dataclass_replaces_a_class_with_its_own_methods(old):
    """The dataclass generates the method that the older cell wrote by hand."""
    new = "@dataclass\nclass Settings:\n    factor: int"
    result = run_notebook(*notebook_function([old, new], "Settings(3).factor"))
    assert packaged_result(result, 5) == 15


@pytest.mark.parametrize(
    "created, other",
    [
        (
            "exec('class Settings:\\n    factor = 3')",
            "class Settings:\n    factor = 4",
        ),
        (
            "class Settings:\n    low, high = 1, 5\n    factor = 3",
            "class Settings:\n    factor = 3",
        ),
    ],
    ids=["no_cell", "not_comparable"],
)
def test_notebook_class_without_a_matching_cell_is_rejected(created, other):
    cells = notebook_function([created, f"1 / 0\n{other}"], "Settings.factor")
    result = run_notebook(*cells)
    assert result.returncode != 0
    assert "requires inspectable Python source for 'Settings'" in result.stderr


def test_main_lambdas_are_rejected(tmp_path):
    script = tmp_path / "lambda.py"
    script.write_text(
        textwrap.dedent(
            """
            from lancedb import function

            double = lambda value: value * 2

            @function
            def uses_lambda(value: int) -> int:
                return double(value)
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode != 0
    assert "not lambdas, closures, or nested definitions" in result.stderr


def test_main_classes_keep_the_names_their_fields_need(tmp_path):
    """The artifact postpones annotations, but Pydantic resolves them and
    dataclasses look up markers such as ClassVar."""
    script = tmp_path / "fields.py"
    script.write_text(
        textwrap.dedent(
            """
            import json
            import typing
            from dataclasses import KW_ONLY, InitVar, dataclass
            from decimal import Decimal
            from typing import Annotated, ClassVar, Literal, Optional

            from lancedb import function
            from pydantic import BaseModel

            Alias = Annotated[int, "not captured"]
            ignored = object()


            @dataclass
            class Rate:
                scale: ClassVar[int] = 10
                limit: typing.ClassVar[int] = 5
                base: InitVar[int] = 1
                _: KW_ONLY
                offset: int = 1
                unused: Optional[Decimal] = None

                def __post_init__(self, base):
                    self.offset += base


            class Unit(BaseModel):
                name: Literal["ignored"] = "ignored"


            class Item(BaseModel):
                price: Decimal
                unit: "Optional[Unit]" = None
                total: ClassVar[Alias] = 0


            @function
            def rated(value: int) -> int:
                return Rate(value, offset=2).offset * Rate.scale + Rate.limit


            @function
            def priced(value: int) -> int:
                return int(Item(price=value, unit=Unit()).price)


            print(
                json.dumps(
                    [
                        f.registration_request.artifact.content.data
                        for f in (rated, priced)
                    ]
                )
            )
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    rated, priced = [
        base64.b64decode(source).decode() for source in json.loads(result.stdout)
    ]
    # Dataclasses never resolve the other names, so a worker need not have them.
    assert "Decimal as" not in rated
    assert "ignored =" not in priced

    probe = tmp_path / "probe.py"
    for source, call in ((rated, "rated(7)"), (priced, "priced(7)")):
        probe.write_text(f"{source}\nprint({call})\n")
        result = subprocess.run(
            [sys.executable, str(probe)], capture_output=True, text=True
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == {"rated(7)": "95", "priced(7)": "7"}[call]


def test_main_dataclass_keeps_markers_in_other_spellings(tmp_path):
    """Dataclasses miss a quoted marker, or one from another module, once the artifact
    postpones the annotations. It would become a normal field."""
    script = tmp_path / "markers.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            import dataclasses
            import typing
            from dataclasses import KW_ONLY, InitVar, dataclass

            import typing_extensions
            import typing_extensions as extensions
            from lancedb import function
            from typing_extensions import ClassVar as Shared

            # The artifact needs another name for the marker.
            ClassVar = "not a marker"


            @dataclass
            class Rate:
                a: "Shared[int]" = 1
                b: "Shared" = 2
                c: "typing.ClassVar[int]" = 3
                d: extensions.ClassVar[int] = 4
                e: typing_extensions.ClassVar = 5
                first: "InitVar[int]" = 6
                second: "dataclasses.InitVar[int]" = 7
                _: "KW_ONLY"
                factor: "int" = 8

                def __post_init__(self, first, second):
                    self.factor += first + second


            @function
            def rated(value: int) -> str:
                return f"{Rate(10, 20, factor=value)} {Rate.__match_args__} {ClassVar}"


            print(rated(7))
            content = rated.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert expected == "Rate(factor=37) ('first', 'second') not a marker"

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(rated(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_postponed_dataclass_keeps_its_fields(tmp_path):
    """Dataclasses in the script already miss these markers, so they are fields."""
    script = tmp_path / "postponed.py"
    script.write_text(
        textwrap.dedent(
            """
            from __future__ import annotations

            import base64
            from dataclasses import InitVar, dataclass

            import typing_extensions
            from lancedb import function


            @dataclass
            class Rate:
                offset: typing_extensions.ClassVar[int] = 1
                __hidden: typing_extensions.ClassVar[int] = 2
                factor: int = 3


            @dataclass
            class _Private:
                __hidden: "typing_extensions.ClassVar[int]" = 4
                __first: "InitVar[int]" = 5
                factor: int = 6


            @function
            def rated(value: int) -> str:
                return f"{Rate(value, value)} {_Private(value, value)}"


            print(rated(7))
            content = rated.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert expected == (
        "Rate(offset=7, _Rate__hidden=7, factor=3) "
        "_Private(_Private__hidden=7, _Private__first=7, factor=6)"
    )

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(rated(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_class_fields_do_not_capture_strings(tmp_path):
    """Only a quoted type names a global. Any other string is data, and must not
    put the value of a global with that name into the artifact."""
    script = tmp_path / "strings.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            import json
            import typing as t
            from enum import Enum
            from typing import Annotated, Generic, List, Optional, TypeVar
            from typing import Literal as L

            from lancedb import function
            from pydantic import AfterValidator, BaseModel, Field, PositiveInt

            API_KEY = value = "client-only-secret"
            T = TypeVar("T")


            class Color(Enum):
                RED = "red"


            class Part(BaseModel):
                size: int = 1


            class Shaped:
                def __class_getitem__(cls, item):
                    return int


            class Item(BaseModel):
                tagged: Annotated[int, "API_KEY"] = 1
                aliased: Annotated[int, Field(alias="API_KEY")] = 1
                quoted: "Optional[Annotated[int, 'API_KEY']]" = None
                literal: L["API_KEY"] = "API_KEY"
                nested: List[t.Literal["API_KEY"]] = []
                shaped: Shaped[1:2, "API_KEY"] = 1
                checked: Annotated[int, AfterValidator(lambda value: value)] = 1
                color: L["API_KEY", Color.RED] = Color.RED
                part: Annotated["Part", "API_KEY"] = Part()
                parts: "list['Part'] | None" = None


            class Box(BaseModel, Generic[T]):
                content: Optional[T] = None


            class Unresolved(BaseModel):
                # Neither type can be packaged, but the class itself can.
                box: Optional[Box[int]] = None
                count: PositiveInt = 1


            @function
            def built(value: int) -> int:
                item = Item(API_KEY=value, parts=[{"size": 2}])
                return item.aliased + item.part.size + item.parts[0].size


            @function
            def named(value: int) -> int:
                return value + len(Unresolved.__name__)


            for f in (built, named):
                source = f.registration_request.artifact.content.data
                print(json.dumps(base64.b64decode(source).decode()))
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    built, named = [json.loads(line) for line in result.stdout.splitlines()]
    assert "client-only-secret" not in built

    probe = tmp_path / "probe.py"
    for source, call, expected in (
        (built, "built(7)", "10"),
        (named, "named(7)", "17"),
    ):
        probe.write_text(f"{source}\nprint({call})\n")
        result = subprocess.run(
            [sys.executable, str(probe)], capture_output=True, text=True
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == expected


def test_main_models_keep_the_names_serializers_return(tmp_path):
    """Pydantic also reads what computed fields and serializers return."""
    script = tmp_path / "serializers.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            from datetime import date
            from decimal import Decimal
            from fractions import Fraction
            from typing import Annotated, Any, Optional
            from uuid import UUID

            from lancedb import function
            from pydantic import BaseModel, PlainSerializer, computed_field
            from pydantic import field_serializer, model_serializer

            Secret = "not captured"


            class Total(BaseModel):
                value: int

                @model_serializer
                def dump(self) -> dict[str, Any]:
                    return {"total": self.value}


            def double(value: int) -> Optional[Decimal]:
                return Decimal(value * 2)


            class Item(BaseModel):
                day: int
                price: Annotated[int, PlainSerializer(double)]

                @computed_field
                @property
                def total(self) -> "Total":
                    return Total(value=self.price)

                @field_serializer("day")
                def __as_date(self, day) -> date | tuple[UUID, ...]:
                    return date(2024, 1, day)

                def plain(self) -> Fraction:
                    return "Secret"


            @function
            def dumped(value: int) -> str:
                return Item(day=value, price=value).model_dump_json()


            print(dumped(7))
            content = dumped.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert json.loads(expected) == {
        "day": "2024-01-07",
        "price": "14",
        "total": {"total": 7},
    }
    assert "not captured" not in source
    assert "import Fraction" not in source

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(dumped(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_models_keep_the_names_nested_field_types_need(tmp_path):
    """Pydantic also resolves the annotations of the dataclasses, typed dicts and named
    tuples in a model, and of the types in those."""
    script = tmp_path / "nested.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            from dataclasses import dataclass
            from decimal import Decimal
            from typing import NamedTuple, Optional

            from lancedb import function
            from pydantic import BaseModel
            from pydantic.dataclasses import dataclass as pydantic_dataclass
            from typing_extensions import TypedDict

            Count = int
            ignored = "not captured"


            class Leaf(TypedDict):
                count: Count


            @dataclass
            class Base:
                price: Decimal


            @dataclass
            class Item(Base):
                leaf: Leaf
                parent: "Optional[Item]" = None


            class Pair(NamedTuple):
                item: Item
                name: str = "ignored"


            class Order(BaseModel):
                pair: Pair


            @pydantic_dataclass
            class Checked(Base):
                count: int = 1


            @dataclass
            class Plain:
                price: Decimal


            @function
            def ordered(value: int) -> str:
                item = {"price": "1.5", "leaf": {"count": str(value)}}
                return f"{Order(pair=(item | {'parent': item},))} {Checked('2.5')}"


            @function
            def plain(value: int) -> str:
                return str(Plain(value))


            print(ordered(7))
            for f in (ordered, plain):
                content = f.registration_request.artifact.content.data
                print(base64.b64decode(content).decode() + "# end")
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, sources = result.stdout.split("\n", 1)
    ordered, plain, _ = sources.split("# end\n")
    assert "count': 7" in expected
    assert "ignored =" not in ordered
    # A dataclass outside a model never resolves its fields.
    assert "Decimal as" not in plain

    probe = tmp_path / "probe.py"
    probe.write_text(f"{ordered}\nprint(ordered(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


@pytest.mark.parametrize(
    ("statement", "adapter"),
    [
        ("from pydantic import TypeAdapter as Adapter", "Adapter"),
        ("import pydantic", "pydantic.TypeAdapter"),
    ],
)
def test_main_type_adapters_keep_the_names_field_types_need(
    tmp_path, statement, adapter
):
    script = tmp_path / "adapters.py"
    script.write_text(
        textwrap.dedent(
            f"""
            import base64
            from dataclasses import dataclass
            from decimal import Decimal
            from typing import Optional
            from uuid import UUID

            from lancedb import function
            {statement}


            @dataclass
            class Price:
                amount: Decimal


            @dataclass
            class Item:
                price: Price
                id: Optional[UUID] = None


            @function
            def parsed(value: str) -> str:
                items = {adapter}(list[Item]).validate_json(value)
                return str(items)


            print(parsed('[{{"price": {{"amount": "1.5"}}}}]'))
            content = parsed.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert "Decimal('1.5')" in expected

    probe = tmp_path / "probe.py"
    call = """print(parsed('[{"price": {"amount": "1.5"}}]'))"""
    probe.write_text(f"{source}\n{call}\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_models_keep_pydantic_types(tmp_path):
    """Types such as PositiveInt don't know their own name."""
    script = tmp_path / "constrained.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            from typing import Optional

            from lancedb import function
            from pydantic import BaseModel, HttpUrl, OnErrorOmit, TypeAdapter
            from pydantic import PositiveInt
            from pydantic import NonNegativeFloat as Score


            class Item(BaseModel):
                count: PositiveInt
                url: HttpUrl
                score: "Optional[Score]" = None
                values: list[OnErrorOmit[int]] = []


            @function
            def checked(value: int) -> str:
                try:
                    count = TypeAdapter(PositiveInt).validate_python(value)
                    url = "https://example.com"
                    return str(Item(count=count, url=url, score=1, values=["a", 2]))
                except ValueError as error:
                    return type(error).__name__


            print(checked(7), checked(-7))
            content = checked.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert "from pydantic import NonNegativeFloat as Score\n" in source

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(checked(7), checked(-7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected
    assert expected.endswith(" ValidationError")


def test_main_models_keep_type_aliases(tmp_path):
    """A type such as `list[int]` has no import of its own."""
    (tmp_path / "shared_types.py").write_text(
        "from typing import Annotated\n\n"
        "from pydantic import AfterValidator\n\n\n"
        "def double(value):\n    return value * 2\n\n\n"
        "Doubled = Annotated[int, AfterValidator(double)]\n"
    )
    script = tmp_path / "aliases.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            from collections.abc import Callable
            from dataclasses import dataclass
            from datetime import date
            from decimal import Decimal
            from enum import Enum
            from typing import Annotated, Any, Dict, Literal, NewType, Optional, Union

            from lancedb import function
            from pydantic import AfterValidator, BaseModel, Field, PositiveInt
            from pydantic import StringConstraints, TypeAdapter, condecimal
            from shared_types import Doubled
            from typing_extensions import TypeAliasType

            API_KEY = "client-only-secret"


            def odd(value):
                assert value % 2, "even"
                return value


            class Color(Enum):
                RED = "red"


            class Cat(BaseModel):
                kind: Literal["cat"]


            class Dog(BaseModel):
                kind: Literal["dog"]


            @dataclass
            class Part:
                price: Decimal


            @dataclass
            class Bill:
                day: date


            Numbers = list[int]
            ByName = Dict[str, Numbers]
            Maybe = Optional[float]
            Either = str | int
            Status = Literal["ok", "API_KEY", Color.RED, None]
            Odd = Annotated[int, AfterValidator(odd)]
            Name = Annotated[
                str,
                StringConstraints(max_length=3, strip_whitespace=True),
                Field(min_length=2, description="API_KEY"),
            ]
            Price = Annotated[Decimal, Field(gt=0, max_digits=4, decimal_places=2)]
            Cost = condecimal(max_digits=4)
            UserId = NewType("UserId", int)
            SameId = UserId
            Users = dict[UserId, tuple[PositiveInt, ...]]
            Pet = Annotated[Union[Cat, Dog], Field(discriminator="kind")]
            Parts = list[Part]
            Bills = list[Bill]
            Tree = TypeAliasType("Tree", dict[str, Numbers])
            Hook = Callable[[int], Any]
            Unusable = Annotated[int, AfterValidator(lambda value: value)]


            class Node(BaseModel):
                children: "Optional[Nodes]" = None


            Nodes = list[Node]


            class Item(BaseModel):
                numbers: Numbers = []
                by_name: ByName = {}
                maybe: Maybe = None
                either: Either = 0
                status: Status = None
                odd: Odd = 1
                name: "Name" = "abc"
                price: Price = 1
                cost: Cost = 1
                user: UserId = 1
                users: Users = {}
                pets: list[Pet] = []
                parts: Parts = []
                tree: Tree = {}
                hook: Optional[Hook] = None
                doubled: Doubled = 1
                node: Node = Node()

                def bills(self, days):
                    bills = [{"day": day} for day in days]
                    return TypeAdapter(Bills).validate_python(bills)


            class Unused(BaseModel):
                value: Unusable


            @function
            def checked(value: int) -> str:
                fields = {
                    "numbers": ["1"],
                    "by_name": {"a": ["1"]},
                    "maybe": "1.5",
                    "either": "1",
                    "status": Color.RED,
                    "odd": "3",
                    "name": " ab ",
                    "price": "1.25",
                    "cost": "1.5",
                    "user": "1",
                    "users": {"1": ["2"]},
                    "pets": [{"kind": "dog"}],
                    "parts": [{"price": "2.5"}],
                    "tree": {"a": ["1"]},
                    "doubled": "2",
                    "node": {"children": [{"children": []}]},
                }
                wrong = {
                    "numbers": ["a"],
                    "by_name": {"a": ["b"]},
                    "status": "key",
                    "odd": 2,
                    "name": "a",
                    "price": "0",
                    "cost": "12345",
                    "users": {"1": [0]},
                    "pets": [{"kind": "cow"}],
                    "tree": {"a": 1},
                    "hook": 1,
                }
                results = [repr(Item(**fields))]
                for name, field in wrong.items():
                    try:
                        Item(**{name: field})
                        results.append("accepted " + name)
                    except ValueError as error:
                        results.append(f"{name}: {error.errors()[0]['type']}")
                results.append(repr(TypeAdapter(Parts).validate_python([{"price": 1}])))
                results.append(repr(Item().bills(["2026-01-02"])))
                results.append(str(isinstance(value, Either) and SameId is UserId))
                return " ".join(results)


            @function
            def unused(value: int) -> str:
                return Unused.__name__


            print(checked(7))
            for f in (checked, unused):
                content = f.registration_request.artifact.content.data
                print(base64.b64decode(content).decode() + "# end")
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, sources = result.stdout.split("\n", 1)
    assert "accepted" not in expected
    source, unused = sources.split("# end\n")[:2]
    assert "client-only-secret" not in source
    assert "Unusable = " not in unused

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(checked(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_models_keep_alias_choices_and_alias_path(tmp_path):
    """AliasChoices and AliasPath take positional arguments rather than dataclass
    keyword arguments, so Annotated aliases using them must rebuild positionally."""
    script = tmp_path / "validation_aliases.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            from typing import Annotated

            from lancedb import function
            from pydantic import (
                AliasChoices,
                AliasPath,
                BaseModel,
                ConfigDict,
                Field,
                TypeAdapter,
                ValidationError,
            )

            ChoiceValue = Annotated[int, Field(validation_alias=AliasChoices("a", "b"))]
            PathValue = Annotated[
                int, Field(validation_alias=AliasPath("nested", 0, "x"))
            ]
            LastValue = Annotated[int, Field(validation_alias=AliasPath("items", -1))]
            CombinedValue = Annotated[
                int,
                Field(
                    validation_alias=AliasChoices(
                        "direct", AliasPath("deep", 1, "val")
                    ),
                    gt=0,
                    serialization_alias="out",
                ),
            ]
            empty_path = AliasPath("placeholder")
            empty_path.path.clear()
            empty_choices = AliasChoices("placeholder")
            empty_choices.choices.clear()
            mutated_path = AliasPath("items", 0)
            mutated_nested = AliasChoices("direct", mutated_path)
            mutated_choices = AliasChoices("a", "b")
            bad_path_elem = AliasPath("a", 1.5)
            bad_choices_elem = AliasChoices("a", 1)
            overflow_path = AliasPath("items", 0)
            overflow_choices = AliasChoices("a", overflow_path)
            surrogate_choices = AliasChoices("a", "b")
            convert_calls = 0
            meta_eq_calls = 0
            repr_calls = 0


            class EvilMeta(type):
                def __eq__(cls, other):
                    raise SystemExit(9)


            class CountingMeta(type):
                def __eq__(cls, other):
                    global meta_eq_calls
                    meta_eq_calls += 1
                    return super().__eq__(other)


            class EvilInt(int, metaclass=EvilMeta):
                pass


            class CountingInt(int, metaclass=CountingMeta):
                pass


            class SpecialPath(AliasPath):
                def convert_to_aliases(self):
                    raise SystemExit(9)


            class CountingPath(AliasPath):
                def convert_to_aliases(self):
                    global convert_calls
                    convert_calls += 1
                    return super().convert_to_aliases()


            class ExplodingReprPath(AliasPath):
                def __repr__(self):
                    raise SystemExit(9)


            class CountingReprPath(AliasPath):
                def __repr__(self):
                    global repr_calls
                    repr_calls += 1
                    return super().__repr__()


            special_nested_choices = AliasChoices("a", SpecialPath("nested", 0))
            counting_nested_choices = AliasChoices("a", CountingPath("nested", 0))
            evil_meta_path = AliasPath("items", EvilInt(0))
            evil_meta_choices = AliasChoices("a", AliasPath("items", EvilInt(0)))
            counting_meta_path = AliasPath("items", CountingInt(0))
            exploding_repr_choices = AliasChoices(
                "a", ExplodingReprPath("nested", 0)
            )
            counting_repr_choices = AliasChoices("a", CountingReprPath("nested", 0))
            mutated_exploding_field = Field()
            mutated_exploding_field.validation_alias = AliasChoices(
                "x", ExplodingReprPath("a", 0)
            )
            mutated_counting_field = Field()
            mutated_counting_field.validation_alias = AliasChoices(
                "x", CountingReprPath("a", 0)
            )
            BrokenPath = Annotated[int, Field(validation_alias=empty_path)]
            BrokenChoices = Annotated[int, Field(validation_alias=empty_choices)]
            MutatedNested = Annotated[int, Field(validation_alias=mutated_nested)]
            MutatedChoices = Annotated[int, Field(validation_alias=mutated_choices)]
            BadPathElem = Annotated[int, Field(validation_alias=bad_path_elem)]
            BadChoicesElem = Annotated[int, Field(validation_alias=bad_choices_elem)]
            OverflowChoices = Annotated[int, Field(validation_alias=overflow_choices)]
            SurrogateChoices = Annotated[int, Field(validation_alias=surrogate_choices)]
            SpecialNestedChoices = Annotated[
                int, Field(validation_alias=special_nested_choices)
            ]
            CountingNestedChoices = Annotated[
                int, Field(validation_alias=counting_nested_choices)
            ]
            EvilMetaPath = Annotated[int, Field(validation_alias=evil_meta_path)]
            EvilMetaChoices = Annotated[int, Field(validation_alias=evil_meta_choices)]
            CountingMetaPath = Annotated[
                int, Field(validation_alias=counting_meta_path)
            ]
            ExplodingReprChoices = Annotated[
                int, Field(validation_alias=exploding_repr_choices)
            ]
            CountingReprChoices = Annotated[
                int, Field(validation_alias=counting_repr_choices)
            ]
            MutatedExplodingField = Annotated[int, mutated_exploding_field]
            MutatedCountingField = Annotated[int, mutated_counting_field]


            class Item(BaseModel):
                choice: ChoiceValue
                path: PathValue
                last: LastValue
                combined: CombinedValue


            class Unused(BaseModel):
                model_config = ConfigDict(defer_build=True)

                broken_path: BrokenPath
                broken_choices: BrokenChoices
                mutated_nested: MutatedNested
                mutated_choices: MutatedChoices
                bad_path_elem: BadPathElem
                bad_choices_elem: BadChoicesElem
                overflow_choices: OverflowChoices
                surrogate_choices: SurrogateChoices
                special_nested_choices: SpecialNestedChoices
                counting_nested_choices: CountingNestedChoices
                evil_meta_path: EvilMetaPath
                evil_meta_choices: EvilMetaChoices
                counting_meta_path: CountingMetaPath
                exploding_repr_choices: ExplodingReprChoices
                counting_repr_choices: CountingReprChoices
                mutated_exploding_field: MutatedExplodingField
                mutated_counting_field: MutatedCountingField


            mutated_path.path.pop(0)
            mutated_choices.choices[:] = [None]
            overflow_path.path[1] = 2**64
            surrogate_choices.choices[0] = "\\ud800"


            @function
            def checked(value: int) -> str:
                first = Item.model_validate(
                    {
                        "b": value,
                        "nested": [{"x": value + 1}],
                        "items": [10, value + 2],
                        "deep": [{}, {"val": value + 3}],
                    }
                )
                second = Item.model_validate(
                    {
                        "a": value,
                        "nested": [{"x": value + 4}],
                        "items": [value + 5],
                        "direct": value + 6,
                    }
                )
                try:
                    Item.model_validate(
                        {
                            "a": value,
                            "nested": [{"x": 1}],
                            "items": [1],
                            "direct": 0,
                        }
                    )
                    rejected = "accepted"
                except ValidationError as error:
                    rejected = error.errors()[0]["type"]
                adapted = TypeAdapter(Item).validate_python(
                    {
                        "b": value,
                        "nested": [{"x": value}],
                        "items": [value],
                        "direct": value,
                    }
                )
                return (
                    f"{first.model_dump(by_alias=True)}|"
                    f"{second.model_dump(by_alias=True)}|"
                    f"{rejected}|"
                    f"{adapted.combined}|"
                    f"{Unused.__name__}"
                )


            print(checked(7))
            assert convert_calls == 0
            assert meta_eq_calls == 0
            assert repr_calls == 0
            content = checked.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert "accepted" not in expected
    assert "BrokenPath = " not in source
    assert "BrokenChoices = " not in source
    assert "MutatedNested = " not in source
    assert "MutatedChoices = " not in source
    assert "BadPathElem = " not in source
    assert "BadChoicesElem = " not in source
    assert "OverflowChoices = " not in source
    assert "SurrogateChoices = " not in source
    assert "SpecialNestedChoices = " not in source
    assert "CountingNestedChoices = " not in source
    assert "EvilMetaPath = " not in source
    assert "EvilMetaChoices = " not in source
    assert "CountingMetaPath = " not in source
    assert "ExplodingReprChoices = " not in source
    assert "CountingReprChoices = " not in source
    assert "MutatedExplodingField = " not in source
    assert "MutatedCountingField = " not in source

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(checked(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_type_aliases_leave_other_globals_alone(tmp_path):
    """A model may never use its aliases, so one that cannot be rebuilt must not stop
    the Function, take the name of another global or send the value of one."""
    script = tmp_path / "unused.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            import enum
            import types
            from typing import Annotated, Generic, List, Literal, NewType, TypeVar

            import numpy as np
            from lancedb import function
            from pydantic import BaseModel, ConfigDict, Field

            T = TypeVar("T")


            class Box(Generic[T]):
                pass


            class Mode(enum.Flag):
                READ = 1
                WRITE = 2


            Sets = Annotated[int, Field(examples=[set(), frozenset({1})])]
            list = [10, 20, 30]
            set = frozenset = "ab"
            user_id = "global"
            secret = np.array([987654321])
            Numbers = List[int]
            UserId = NewType("user_id", int)
            Users = List[UserId]
            Modes = Literal[Mode.READ | Mode.WRITE]
            Boxed = Annotated[int, types.GenericAlias(Box, ([int],))]
            Quoted = List["secret"]


            class Unused(BaseModel):
                model_config = ConfigDict(defer_build=True)

                numbers: Numbers
                sets: Sets
                users: Users
                modes: Modes
                boxed: Boxed
                quoted: Quoted


            @function
            def checked(value: int) -> str:
                return f"{Unused.__name__}{len(list)}{set}{frozenset}{user_id}{value}"


            print(checked(7))
            content = checked.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)
    assert "987654321" not in source

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(checked(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected == "Unused3ababglobal7"


@pytest.mark.skipif(sys.version_info < (3, 12), reason="needs the type statement")
@pytest.mark.skipif(
    tuple(map(int, pydantic.VERSION.split(".")[:2])) < (2, 10),
    reason="older Pydantic versions reject recursive type statements",
)
def test_main_models_keep_type_statements(tmp_path):
    (tmp_path / "shared_types.py").write_text("type Shared = list[int]\n")
    script = tmp_path / "statements.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            from decimal import Decimal
            from typing import Annotated

            from lancedb import function
            from pydantic import BaseModel, BeforeValidator
            from shared_types import Shared

            type Json = dict[str, Json] | list[Json] | int
            type Prices = dict[str, Decimal]
            type Nodes = list[Node]
            type Name = Annotated[str, BeforeValidator(str.strip)]
            Renamed = Prices


            class Page[T](BaseModel):
                items: list[T]


            Numbers = Page[int]


            class Node(BaseModel):
                nodes: Nodes


            class Item(BaseModel):
                json_: Json
                prices: Renamed
                shared: Shared
                node: Node
                numbers: Numbers
                name: Name


            @function
            def checked(value: int) -> str:
                return repr(
                    Item(
                        json_={"a": [1]},
                        prices={"a": "1.5"},
                        shared=["1"],
                        node={"nodes": [{"nodes": []}]},
                        numbers={"items": [str(value)]},
                        name=" a ",
                    )
                )


            print(checked(7))
            content = checked.registration_request.artifact.content.data
            print(base64.b64decode(content).decode())
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = result.stdout.split("\n", 1)

    probe = tmp_path / "probe.py"
    probe.write_text(f"{source}\nprint(checked(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


def test_main_class_fields_look_in_the_class_before_the_module(tmp_path):
    """Pydantic resolves field types in the class first, so a global that a class
    name hides must neither be captured nor decide what a string means."""
    script = tmp_path / "scopes.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            import json
            from dataclasses import InitVar
            from typing import Annotated, ClassVar, List, Literal

            from lancedb import function
            from pydantic import AfterValidator, BaseModel
            from pydantic.dataclasses import dataclass

            API_KEY = "client-only-secret"
            LIMIT = 3
            Alias = List
            Rebound = Literal


            class Part(BaseModel):
                size: int = 1


            class Shape(type):
                def __getitem__(cls, item):
                    return int


            class Shaped(list, metaclass=Shape):
                pass


            class Hidden(BaseModel):
                API_KEY: ClassVar[type] = int
                Alias: ClassVar = Literal
                LIMIT: ClassVar[int] = 5
                bare: API_KEY
                quoted: "API_KEY | None" = None
                literal: Alias["API_KEY"] = "API_KEY"
                rebound: Rebound["API_KEY"] = "API_KEY"
                shaped: Shaped["API_KEY"] = 1
                # A lambda cannot see the class, so this is the module's LIMIT.
                checked: Annotated[int, AfterValidator(lambda v: v + LIMIT)] = 0


            class Default(BaseModel):
                API_KEY: type = int
                value: API_KEY = 1


            @dataclass
            class Item:
                Alias = Literal
                part: InitVar["Part"]
                literal: Alias["API_KEY"] = "API_KEY"
                size: int = 0

                def __post_init__(self, part):
                    self.size = part.size


            Rebound = List


            @function
            def built(value: int) -> int:
                hidden = Hidden(bare=value, checked=value)
                item = Item({"size": value})
                return hidden.bare + hidden.checked + item.size + Default().value


            source = built.registration_request.artifact.content.data
            print(json.dumps([built(7), base64.b64decode(source).decode()]))
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, built = json.loads(result.stdout)
    assert expected == 25
    assert "client-only-secret" not in built

    probe = tmp_path / "probe.py"
    probe.write_text(f"{built}\nprint(built(7))\n")
    result = subprocess.run(
        [sys.executable, str(probe)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(expected)


def test_udf_alias_warns_and_packages_like_function(helper_package):
    def source(decorator: str) -> str:
        return f"""
            import lancedb
            from lancedb import function, udf

            @{decorator}
            def double(value: int) -> int:
                return value * 2
        """

    current = helper_package("fx_alias_current", {"__init__.py": source("function")})
    expected = current.double.registration_request.artifact.digest
    for name, decorator in (("fx_alias_bare", "udf"), ("fx_alias_attr", "lancedb.udf")):
        with pytest.warns(DeprecationWarning, match="lancedb.udf is deprecated"):
            module = helper_package(name, {"__init__.py": source(decorator)})
        assert isinstance(module.double, FunctionDefinition)
        assert "udf" not in artifact(module.double).decode()
        assert module.double.registration_request.artifact.digest == expected


def test_class_attribute_with_the_name_of_a_global(tmp_path):
    """A class body reads the global until it assigns the name."""
    script = tmp_path / "class_body.py"
    script.write_text(
        textwrap.dedent(
            """
            import base64
            import json
            from dataclasses import dataclass

            from lancedb import function

            limit = 5
            factor = "client-only-secret"


            @dataclass
            class Config:
                limit: int = limit


            class Scale:
                factor = 2
                doubled = factor * 2


            @function
            def built(value: int) -> int:
                class Local:
                    limit = limit + 1

                return value * Config().limit * Scale.doubled + Local.limit

            source = built.registration_request.artifact.content.data
            print(json.dumps([built(7), base64.b64decode(source).decode()]))
            """
        )
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    expected, source = json.loads(result.stdout)
    assert expected == 146
    assert "client-only-secret" not in source

    (tmp_path / "user_function.py").write_text(source)
    probe = "from user_function import built; print(built(7))"
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, cwd=tmp_path
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(expected)


def test_udf_definition_alias_warns():
    with pytest.warns(DeprecationWarning, match="UdfDefinition is deprecated"):
        from lancedb import UdfDefinition
    assert UdfDefinition is FunctionDefinition
    with pytest.warns(DeprecationWarning, match="UdfDefinition is deprecated"):
        from lancedb.functions import UdfDefinition as module_alias
    assert module_alias is FunctionDefinition

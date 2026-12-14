# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from collections.abc import Mapping
from typing import assert_type

import pyarrow as pa
from lancedb.embeddings import EmbeddingFunctionConfig, EmbeddingFunctionRegistry


def check_parse_functions_types(
    registry: EmbeddingFunctionRegistry,
    schema: pa.Schema,
    bytes_bytes: dict[bytes, bytes],
    bytes_str: dict[bytes, str],
    str_bytes: dict[str, bytes],
    str_str: dict[str, str],
    mixed: dict[bytes | str, bytes | str],
    optional_bytes_bytes: dict[bytes, bytes] | None,
    readonly_bytes: Mapping[bytes, bytes],
    readonly_str: Mapping[str, str],
) -> None:
    assert_type(
        registry.parse_functions(schema.metadata), dict[str, EmbeddingFunctionConfig]
    )
    assert_type(
        registry.parse_functions(optional_bytes_bytes),
        dict[str, EmbeddingFunctionConfig],
    )
    assert_type(
        registry.parse_functions(bytes_bytes), dict[str, EmbeddingFunctionConfig]
    )
    assert_type(registry.parse_functions(bytes_str), dict[str, EmbeddingFunctionConfig])
    assert_type(registry.parse_functions(str_bytes), dict[str, EmbeddingFunctionConfig])
    assert_type(registry.parse_functions(str_str), dict[str, EmbeddingFunctionConfig])
    assert_type(registry.parse_functions(mixed), dict[str, EmbeddingFunctionConfig])
    assert_type(
        registry.parse_functions(readonly_bytes), dict[str, EmbeddingFunctionConfig]
    )
    assert_type(
        registry.parse_functions(readonly_str), dict[str, EmbeddingFunctionConfig]
    )
    assert_type(registry.parse_functions(None), dict[str, EmbeddingFunctionConfig])

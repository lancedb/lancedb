# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

from typing import Annotated, Dict, List, Literal, Optional, Tuple, Union

from pydantic import GetPydanticSchema
from pydantic_core import core_schema

from .expr import Expr

# Query type literals
QueryType = Literal["vector", "fts", "hybrid", "auto"]

BlobMode = Literal["lazy", "bytes", "descriptions"]

SqlOrExpr = Annotated[
    Union[str, Expr],
    GetPydanticSchema(
        lambda source, handler: core_schema.json_or_python_schema(
            json_schema=core_schema.str_schema(), python_schema=handler(source)
        )
    ),
]
QueryProjectionSpec = Union[
    List[str],
    List[Tuple[str, SqlOrExpr]],
    Dict[str, SqlOrExpr],
]
QueryProjection = Optional[QueryProjectionSpec]

# Distance type literals
DistanceType = Literal["l2", "cosine", "dot"]
DistanceTypeWithHamming = Literal["l2", "cosine", "dot", "hamming"]

# Vector handling literals
OnBadVectorsType = Literal["error", "drop", "fill", "null"]

# Mode literals
AddMode = Literal["append", "overwrite"]
CreateMode = Literal["create", "overwrite"]

# Index type literals
VectorIndexType = Literal[
    "IVF_FLAT",
    "IVF_SQ",
    "IVF_PQ",
    "IVF_HNSW_SQ",
    "IVF_HNSW_PQ",
    "IVF_HNSW_FLAT",
    "IVF_RQ",
]
ScalarIndexType = Literal["BTREE", "BITMAP", "LABEL_LIST"]
IndexType = Literal[
    "IVF_PQ",
    "IVF_HNSW_PQ",
    "IVF_HNSW_SQ",
    "IVF_HNSW_FLAT",
    "IVF_SQ",
    "FTS",
    "BTREE",
    "BITMAP",
    "LABEL_LIST",
    "NGRAM",
    "RTREE",
    "IVF_RQ",
]

# Tokenizer literals
BuiltinTokenizerType = Literal[
    "simple", "raw", "whitespace", "ngram", "icu", "icu/split"
]
BaseTokenizerType = BuiltinTokenizerType | str

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import MappingProxyType

import numpy as np
from numpy.typing import NDArray
import pyarrow as pa

import lancedb


def check_columnar_mapping_types(
    ndarray_dict: dict[str, NDArray[np.float32]],
    pa_dict: dict[str, pa.DoubleArray],
) -> None:
    db = lancedb.connect("memory://")
    mixed = {
        "id": np.array([1, 2], dtype=np.int64),
        "vector": pa.array([[1.0, 2.0], [3.0, 4.0]]),
    }
    table = db.create_table("typed_cols", data=mixed)
    table.add(ndarray_dict)
    table.add(pa_dict)
    table.add(MappingProxyType(mixed))
    table.add(iter([ndarray_dict, mixed]))
    table.merge_insert("id").execute(pa_dict)
    table.add_columns({"extra": np.array([10, 20], dtype=np.int64)})

    bad_row = {"id": 1, "name": "alice"}
    db.create_table("bad_row", bad_row)  # type: ignore[arg-type]

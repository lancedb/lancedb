# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pyarrow as pa
import pytest

from lancedb.common import Credential, validate_schema


@pytest.mark.parametrize("format_spec", [">20", ".4", "^20"])
def test_credential_format_masks_value(format_spec):
    credential = Credential("top-secret")

    assert format(credential, format_spec) == format("********", format_spec)


def test_schema_metadata_rejects_non_utf8_key():
    schema = pa.schema({"id": pa.int64()}, metadata={b"\xff": b"value"})

    with pytest.raises(ValueError, match="Metadata key.*is not valid utf8"):
        validate_schema(schema)

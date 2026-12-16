# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pytest

from lancedb.common import Credential


@pytest.mark.parametrize("format_spec", [">20", ".4", "^20"])
def test_credential_format_masks_value(format_spec):
    credential = Credential("top-secret")

    assert format(credential, format_spec) == format("********", format_spec)

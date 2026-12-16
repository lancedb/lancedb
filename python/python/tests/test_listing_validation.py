# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import lancedb
import pytest


@pytest.mark.parametrize("limit", [False, True])
def test_name_listings_reject_boolean_limit(tmp_path, limit):
    db = lancedb.connect(tmp_path)

    for method in (db.list_tables, db.list_namespaces):
        with pytest.raises(ValueError, match="limit must be between"):
            method(limit=limit)

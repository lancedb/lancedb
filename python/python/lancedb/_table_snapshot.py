# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from .background_loop import LOOP

if TYPE_CHECKING:
    import pyarrow as pa

    from .table import LanceTable


QUERY_VERSION_METADATA_KEY = b"lancedb:query_version"
QUERY_SNAPSHOT_METADATA_KEY = b"lancedb:query_snapshot"


def _query_snapshot_metadata(schema: pa.Schema) -> tuple[int | None, str | None]:
    """Read the authoritative selectors attached to a remote query result."""
    metadata = schema.metadata or {}
    raw_version = metadata.get(QUERY_VERSION_METADATA_KEY, b"")
    version = int(raw_version) if raw_version.isdigit() else 0
    raw_identity = metadata.get(QUERY_SNAPSHOT_METADATA_KEY, b"")
    identity = None
    if re.fullmatch(rb"v1:[0-9a-f]{64}", raw_identity):
        identity = raw_identity.decode("ascii")
    return version if 0 < version < 2**64 else None, identity


def _embedded_generation(table: LanceTable, version: int) -> str | None:
    """Read the checkpoint-style generation from the table's visible manifest."""

    async def read_commit():
        return await table._table._inner._manifest_transaction_id()

    commit = LOOP.run(read_commit())
    if commit is None or commit[0] != version:
        return None
    return f"tx:{version}:{commit[1]}"

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from .background_loop import LOOP

if TYPE_CHECKING:
    import pyarrow as pa

    from .table import LanceTable, Table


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


def _identify_snapshot(
    table: Table, *, strict: bool = False
) -> tuple[int, tuple[str, str | None] | None]:
    """The selected version, and what identifies its commit if anything does.

    Version numbers start over when a table is dropped and created again, so only
    the second value tells whether a later read reaches the same rows. If
    ``strict``, not finding one is an error.
    """

    async def identify():
        return await table._table._inner._identify_snapshot(strict)

    return LOOP.run(identify())


def _require_snapshot(
    table: Table, version: int, snapshot: tuple[str, str | None], *, strict: bool
) -> None:
    """Make reads of ``table``, checked out to ``version``, fail if they reach
    another commit than `_identify_snapshot` found. If ``strict``, they also fail
    if that cannot be verified: the server does not say which one they reached, or
    only one of the two handles reads through a server."""

    async def require():
        return await table._table._inner._require_snapshot(version, *snapshot, strict)

    table._table._inner = LOOP.run(require())


def _embedded_generation(table: LanceTable, version: int) -> str | None:
    """Read the checkpoint-style generation from the table's visible manifest."""

    async def read_commit():
        return await table._table._inner._manifest_transaction_id()

    commit = LOOP.run(read_commit())
    if commit is None or commit[0] != version:
        return None
    return f"tx:{version}:{commit[1]}"

# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


from __future__ import annotations

import copy
from datetime import timedelta
from typing import TYPE_CHECKING, List, Literal, Optional, Union

from .expr import Expr

if TYPE_CHECKING:
    from ._lancedb import MergeResult
    from .common import DATA
    from .table import Table
    from .types import OnBadVectorsType


class LanceMergeInsertBuilder(object):
    """Builder for a LanceDB merge insert operation

    See [`merge_insert`][lancedb.table.Table.merge_insert] for
    more context
    """

    def __init__(self, table: "Table", on: List[str]):
        # Do not put a docstring here.  This method should be hidden
        # from API docs.  Users should use merge_insert to create
        # this object.
        self._table = table
        self._on = on
        self._when_matched_update_all = False
        self._when_matched_update_all_condition = None
        self._when_not_matched_insert_all = False
        self._when_not_matched_by_source_delete = False
        self._when_not_matched_by_source_condition = None
        self._when_not_matched_by_source_condition_expr = None
        self._timeout = None
        self._use_index = True
        self._write_mode: Optional[
            Literal["auto", "rewrite_rows", "rewrite_columns"]
        ] = None
        self._use_rte = None
        self._validate_single_shard = None
        self._allow_external_blob_outside_bases = False

    def when_matched_update_all(
        self, *, where: Optional[str] = None
    ) -> LanceMergeInsertBuilder:
        """
        Rows that exist in both the source table (new data) and
        the target table (old data) will be updated, replacing
        the old row with the corresponding matching row.

        If there are multiple matches then the behavior is undefined.
        Currently this causes multiple copies of the row to be created
        but that behavior is subject to change.

        Parameters
        ----------
        where: Optional[str], default None
            An optional filter to limit which rows are updated. Column
            references in this expression must be prefixed with "target."
            to refer to the existing table data. For example, to only
            update rows where the existing color is red, use:
            ``where="target.color = 'red'"``
        """
        self._when_matched_update_all = True
        self._when_matched_update_all_condition = where
        return self

    def when_not_matched_insert_all(self) -> LanceMergeInsertBuilder:
        """
        Rows that exist only in the source table (new data) should
        be inserted into the target table.
        """
        self._when_not_matched_insert_all = True
        return self

    def when_not_matched_by_source_delete(
        self, condition: Union[str, Expr, None] = None
    ) -> LanceMergeInsertBuilder:
        """
        Rows that exist only in the target table (old data) will be
        deleted.  An optional condition can be provided to limit what
        data is deleted.

        Parameters
        ----------
        condition: str or :class:`~lancedb.expr.Expr` or None, default None
            If None then all such rows will be deleted.  Otherwise the
            condition will be used as a filter to limit what rows are deleted.
            Can be a SQL string or a type-safe :class:`~lancedb.expr.Expr`
            built with :func:`~lancedb.expr.col` and :func:`~lancedb.expr.lit`.
        """
        self._when_not_matched_by_source_delete = True
        if isinstance(condition, Expr):
            self._when_not_matched_by_source_condition_expr = condition._inner
            self._when_not_matched_by_source_condition = None
        else:
            self._when_not_matched_by_source_condition = condition
            self._when_not_matched_by_source_condition_expr = None
        return self

    def use_index(self, use_index: bool) -> LanceMergeInsertBuilder:
        """
        Allow the join to use scalar indexes on its keys when supported.
        Defaults to ``True``. With ``False``, the join can require scanning the
        entire target. Use ``write_mode`` to choose how the rows are written.
        """
        self._use_index = use_index
        return self

    def write_mode(
        self, mode: Literal["auto", "rewrite_rows", "rewrite_columns"]
    ) -> LanceMergeInsertBuilder:
        """Choose how matched rows are written. The default is ``"auto"``.

        ``"rewrite_rows"`` writes complete rows into new fragments and can
        leave the rewritten rows unindexed until index maintenance.
        For partial updates, supplied columns must match the target types,
        including nested field nullability.

        ``"rewrite_columns"`` patches non-key columns for matched partial updates
        and preserves existing join-key scalar index coverage. It requires a
        source that supplies a non-key column and omits a target column or, in
        LanceDB Embedded, fields within a struct. Insert and delete arms and
        sources containing blob columns are rejected.
        Explicit rewrites require a supporting Enterprise server and a
        base-table write.

        ```python
        (
            table.merge_insert("id")
            .when_matched_update_all()
            .write_mode("rewrite_columns")
            .execute([{"id": 7, "status": "reviewed"}])
        )
        ```
        """
        if mode not in ("auto", "rewrite_rows", "rewrite_columns"):
            raise ValueError(f"Invalid merge write mode: {mode!r}")
        self._write_mode = mode
        return self

    def use_rte(self, enable: bool) -> LanceMergeInsertBuilder:
        """
        Control RTE routing for this merge.

        By default (unset), a `merge_insert` on a table with an RTE write spec is
        routed through Lance's MemWAL shard writer, and a table without one uses
        the standard path.

        Parameters
        ----------
        enable: bool
            ``True`` forces RTE routing and errors if the table has no RTE
            write spec. ``False`` forces the standard write path even when a spec
            is set.
        """
        self._use_rte = enable
        return self

    def validate_single_shard(
        self, validate_single_shard: bool
    ) -> LanceMergeInsertBuilder:
        """
        Controls how an LSM merge checks that its input targets a single shard.

        When a table has an RTE write spec, every row in a `merge_insert` call
        must route to the same shard. When `True` (the default), every row is
        inspected to verify this. When `False`, only the first row is inspected
        and the shard it routes to is used for the whole input — a faster path
        for callers that have already pre-sharded their input.

        Has no effect on tables without an RTE write spec.

        Parameters
        ----------
        validate_single_shard: bool
            Whether to check every row routes to one shard. Defaults to `True`.
        """
        self._validate_single_shard = validate_single_shard
        return self

    def execute(
        self,
        new_data: DATA,
        on_bad_vectors: OnBadVectorsType = "error",
        fill_value: float = 0.0,
        timeout: Optional[timedelta] = None,
        *,
        retries: Optional[int] = None,
        allow_external_blob_outside_bases: bool = False,
    ) -> MergeResult:
        """Execute the merge insert operation and return its write statistics.

        Parameters
        ----------
        new_data: DATA
            New records which will be matched against the existing records
            to potentially insert or update into the table.  This parameter
            can be anything you use for [`add`][lancedb.table.Table.add]
        on_bad_vectors: {"error", "drop", "fill", "null"}, default "error"
            What to do if any of the vectors are not the same size or contains NaNs.
            For a multivector column (a list of vectors per row), a row is bad if
            any of its non-null vectors is bad, and "fill" repairs each non-null
            vector while keeping null inner vectors null. Null and empty
            multivector rows are kept.
        fill_value: float, default 0.
            The value to use when filling vectors. Only used if on_bad_vectors="fill".
        timeout: Optional[timedelta], default None
            Maximum time to run the operation before cancelling it.

            By default, there is a 30-second timeout that is only enforced after the
            first attempt. This is to prevent spending too long retrying to resolve
            conflicts. For example, if a write attempt takes 20 seconds and fails,
            the second attempt will be cancelled after 10 seconds, hitting the
            30-second timeout. However, a write that takes one hour and succeeds on the
            first attempt will not be cancelled.

            When this is set, the timeout is enforced on all attempts, including
            the first. For remote tables it is sent as a server execution timeout;
            it does not extend HTTP read or proxy idle timeouts, or prove that a
            failed request did not commit.
        retries: int, optional
            Override the remote retry budget for this execution only (0 to 255).
            Use ``execute(new_data, retries=0)`` to disable even retries after
            precommit conflicts (409) or rate limits (429). This does not change
            connection-wide/read budgets or local transaction conflict retries.

            By default, remote calls use the connection's
            [RetryConfig][lancedb.remote.RetryConfig]. Its ``statuses`` (also set
            through ``LANCE_CLIENT_RETRY_STATUSES``) selects candidates within
            the retry budget; it never permits replay of ambiguous merge outcomes.
            In particular, 502, ordinary 503, and 504 are never replayed, even if
            configured. Reconcile table contents before manually repeating a merge
            whose commit outcome is unknown.
        allow_external_blob_outside_bases: bool, default False
            Store blob URIs that sit outside registered blob bases. The row
            keeps a reference, so the object has to stay readable. Applies to
            this execution only. LanceDB Embedded only.

            Has no effect on writes routed through an RTE write spec, which
            already store these URIs without it.

        Returns
        -------
        MergeResult
            The commit `version`, the counts `num_inserted_rows`,
            `num_updated_rows`, and `num_deleted_rows`, and `num_attempts`
            including the initial attempt and any retries. `num_rows` counts
            inserted and updated rows. A zero `version` or `num_attempts`
            indicates that the corresponding value is unavailable.

            On the RTE write path, `num_rows` is the total number of rows
            written to the shard. The other fields are zero because that path
            does not report a commit version, attempt count, or row breakdown.
        """
        merge = copy.copy(self)
        merge._timeout = timeout
        merge._allow_external_blob_outside_bases = allow_external_blob_outside_bases
        return self._table._do_merge(
            merge, new_data, on_bad_vectors, fill_value, retries=retries
        )

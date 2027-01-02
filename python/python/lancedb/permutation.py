# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import copy
import json
import operator
import os
import sys
from dataclasses import dataclass, field as dataclass_field, replace

from deprecation import deprecated
import numpy as np
import pyarrow as pa

from ._lancedb import Connection as NativeConnection
from ._lancedb import (
    _parse_field_path,
    async_permutation_builder,
    PermutationReader,
)
from .table import LanceTable, Table
from .background_loop import LOOP
from .util import (
    arrow_to_polars,
    batch_to_tensor,
    batch_to_tensor_columns,
    batch_to_tensor_dict,
    batch_to_tensor_rows,
    get_uri_scheme,
)
from typing import (
    Any,
    Callable,
    Iterable,
    Iterator,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    TYPE_CHECKING,
    Union,
    overload,
)

if TYPE_CHECKING:
    from lancedb.dependencies import pandas as pd, polars as pl
    from .db import DBConnection


def _native_connection(db: Any) -> Any:
    """Return the native connection wrapped by a sync or async connection."""
    async_connection = getattr(db, "_conn", None)
    if async_connection is not None:
        return _native_connection(async_connection)
    inner = getattr(db, "_inner", None)
    if inner is not None:
        return _native_connection(inner)
    if isinstance(db, NativeConnection):
        return db
    raise TypeError("db must be a LanceDB connection")


def _validate_count(value: int, name: str, *, minimum: int, maximum: int) -> int:
    try:
        if isinstance(value, (bool, np.bool_)):
            raise TypeError
        value = operator.index(value)
    except TypeError:
        raise TypeError(f"{name} must be an integer") from None
    if value < minimum:
        raise ValueError(f"{name} must be greater than {minimum - 1}")
    if value > maximum:
        raise OverflowError(f"{name} exceeds maximum supported value ({maximum})")
    return value


class PermutationBuilder:
    """
    A utility for creating a "permutation table" which is a table that defines an
    ordering on a base table.

    The permutation table does not store the actual data.  It only stores row
    ids (or window offsets) and split ids to define the ordering.  The [Permutation]
    class can be used to read the data from the base table in the order defined by the
    permutation table.

    Permutations can split, shuffle, and filter the data in the base table.

    A filter limits the rows that are included in the permutation.
    Splits divide the data into subsets (for example, a test/train split, or K
    different splits for cross-validation).
    Shuffling randomizes the order of the rows in the permutation.

    An entry can also be a *window*: consecutive rows that make up one training
    sample, as with time series and robot episodes.  See
    [windows][lancedb.permutation.PermutationBuilder.windows].  Splits and shuffles
    then apply to whole windows.

    Splits can optionally be named.  If names are provided it will enable them to
    be referenced by name in the future.  If names are not provided then they can only
    be referenced by their ordinal index.  There is no requirement to name every split.

    The permutation is stored in memory and will be lost when the program exits,
    unless [persist][lancedb.permutation.PermutationBuilder.persist] is called before
    [execute][lancedb.permutation.PermutationBuilder.execute].
    """

    def __init__(self, table: Table):
        """
        Creates a new permutation builder for the given table.

        By default, the permutation builder will create a single split that contains all
        rows in the same order as the base table.

        For an RTE-enabled table, the permutation uses the published base snapshot
        selected at build time. A new permutation can include pending WAL writes
        once they reach the base table.
        """
        self._async = async_permutation_builder(table)
        self._persist_connection: Optional[Any] = None
        self._persist_table_name: Optional[str] = None
        self._persist_namespace_path: list[str] = []

    def split_random(
        self,
        *,
        ratios: Optional[list[float]] = None,
        counts: Optional[list[int]] = None,
        fixed: Optional[int] = None,
        seed: Optional[int] = None,
        clump_size: Optional[int] = None,
        split_names: Optional[list[str]] = None,
    ) -> "PermutationBuilder":
        """
        Configure random splits for the permutation.

        One of ratios, counts, or fixed must be provided.

        If ratios are provided, they will be used to determine the relative size of each
        split. For example, if ratios are [0.3, 0.7] then the first split will contain
        30% of the rows and the second split will contain 70% of the rows.

        If counts are provided, they will be used to determine the absolute number of
        rows in each split. For example, if counts are [100, 200] then the first split
        will contain 100 rows and the second split will contain 200 rows.

        If fixed is provided, it will be used to determine the number of splits.
        For example, if fixed is 3 then the permutation will be split evenly into 3
        splits.

        Rows will be randomly assigned to splits.  The optional seed can be provided to
        make the assignment deterministic.

        If clump_size is provided, rows are shuffled as contiguous groups of that size,
        preserving I/O locality while still randomising the split assignment.

        The optional split_names can be provided to name the splits.  If not provided,
        the splits can only be referenced by their index.
        """
        self._async.split_random(
            ratios=ratios,
            counts=counts,
            fixed=fixed,
            seed=seed,
            clump_size=clump_size,
            split_names=split_names,
        )
        return self

    def split_hash(
        self,
        columns: list[str],
        split_weights: list[int],
        *,
        discard_weight: Optional[int] = None,
        split_names: Optional[list[str]] = None,
    ) -> "PermutationBuilder":
        """
        Configure hash-based splits for the permutation.

        First, a hash will be calculated over the specified columns.  The splits weights
        are then used to determine how many rows to assign to each split.  For example,
        if split weights are [1, 2] then the first split will contain 1/3 of the rows
        and the second split will contain 2/3 of the rows.

        The optional discard weight can be provided to determine what percentage of rows
        should be discarded.  For example, if split weights are [1, 2] and discard
        weight is 1 then 25% of the rows will be discarded.

        Hash-based splits are useful if you want the split to be more or less random but
        you don't want the split assignments to change if rows are added or removed
        from the table.

        The optional split_names can be provided to name the splits.  If not provided,
        the splits can only be referenced by their index.
        """
        self._async.split_hash(
            columns,
            split_weights,
            discard_weight=discard_weight,
            split_names=split_names,
        )
        return self

    def split_sequential(
        self,
        *,
        ratios: Optional[list[float]] = None,
        counts: Optional[list[int]] = None,
        fixed: Optional[int] = None,
        split_names: Optional[list[str]] = None,
    ) -> "PermutationBuilder":
        """
        Configure sequential splits for the permutation.

        One of ratios, counts, or fixed must be provided.

        If ratios are provided, they will be used to determine the relative size of each
        split. For example, if ratios are [0.3, 0.7] then the first split will contain
        30% of the rows and the second split will contain 70% of the rows.

        If counts are provided, they will be used to determine the absolute number of
        rows in each split. For example, if counts are [100, 200] then the first split
        will contain 100 rows and the second split will contain 200 rows.

        If fixed is provided, it will be used to determine the number of splits.
        For example, if fixed is 3 then the permutation will be split evenly into 3
        splits.

        Rows will be assigned to splits sequentially.  The first N1 rows are assigned to
        split 1, the next N2 rows are assigned to split 2, etc.

        The optional split_names can be provided to name the splits.  If not provided,
        the splits can only be referenced by their index.
        """
        self._async.split_sequential(
            ratios=ratios, counts=counts, fixed=fixed, split_names=split_names
        )
        return self

    def bootstrap_sample(
        self,
        num_samples: int,
        *,
        ratios: Optional[list[float]] = None,
        counts: Optional[list[int]] = None,
        fixed: Optional[int] = None,
        seed: Optional[int] = None,
        split_names: Optional[list[str]] = None,
    ) -> "PermutationBuilder":
        """
        Sample rows uniformly **with replacement**, independently per split.

        Unlike the ``split_*`` strategies, the number of output rows is
        ``num_samples``, not the number of (optionally filtered) input rows: the
        same row can appear zero, one, or many times, and ``num_samples`` may be
        larger or smaller than the input row count. Useful for bootstrap
        resampling, or any training workload that wants a fixed-size stream of
        random draws rather than a single deterministic pass over every row. To
        draw some rows more often than others, for example to oversample rare
        classes, use
        [weighted_sample][lancedb.permutation.PermutationBuilder.weighted_sample].
        Combine with :meth:`filter` to restrict the eligible population.

        One of ratios, counts, or fixed must be provided, with the same meaning
        as in :meth:`split_random`, except they divide ``num_samples`` across
        splits rather than the input row count: if fixed is 4, each split gets
        ``num_samples // 4`` samples.

        Each split draws its own sample using a seed derived independently from
        ``(seed, split_index)``, so a split's content does not change if the samples are
        later redistributed across a different number of splits.

        The optional split_names can be provided to name the splits.  If not provided,
        the splits can only be referenced by their index.
        """
        self._async.bootstrap_sample(
            num_samples,
            ratios=ratios,
            counts=counts,
            fixed=fixed,
            seed=seed,
            split_names=split_names,
        )
        return self

    def weighted_sample(
        self,
        num_samples: int,
        weight: str,
        *,
        replacement: bool = True,
        ratios: Optional[list[float]] = None,
        counts: Optional[list[int]] = None,
        fixed: Optional[int] = None,
        seed: Optional[int] = None,
        split_names: Optional[list[str]] = None,
    ) -> "PermutationBuilder":
        """
        Sample rows in proportion to a weight.

        Use this to show some rows to the model more often than others, for example to
        balance classes or to favor high-quality samples.  A row with weight 2 is twice
        as likely to be drawn as a row with weight 1, and a row with weight 0 is never
        drawn.  The weights do not need to sum to 1.

        The same table version, builder settings and seed always produce the same rows
        in the same order.

        Parameters
        ----------
        num_samples: int
            The number of rows to draw in total, for all splits.
        weight: str
            The name of a numeric column, or a SQL expression that returns a number for
            each row.  A null, negative, NaN or infinite weight raises an error.  Use
            `coalesce(weight, 0)` to leave out rows without a weight.  With
            [windows][lancedb.permutation.PermutationBuilder.windows], the expression
            can use the window `key` and `window_start`, or `window_anchor` with
            `offsets`.
        replacement: bool, default True
            If True, a row can be drawn many times, and `num_samples` can be larger
            than the table.  Each split draws its own sample.  If False, a row is drawn
            at most once across all splits, so there must be enough rows with a weight
            above 0.
        ratios: list[float], optional
            The share of `num_samples` in each split.  Exactly one of `ratios`,
            `counts` and `fixed` is required.
        counts: list[int], optional
            The number of samples in each split.
        fixed: int, optional
            The number of equally sized splits.
        seed: int, optional
            Makes the sample reproducible.
        split_names: list[str], optional
            Names for the splits.  Without names, splits can only be referenced by
            their index.

        Examples
        --------
        >>> import lancedb
        >>> from lancedb.permutation import Permutation, permutation_builder
        >>> db = lancedb.connect("memory:///")
        >>> images = db.create_table(
        ...     "images",
        ...     [
        ...         {"label": "cat", "sample_weight": 1.0},
        ...         {"label": "dog", "sample_weight": 0.0},
        ...     ],
        ... )
        >>> plan = (
        ...     permutation_builder(images)
        ...     .weighted_sample(3, "sample_weight", fixed=1, seed=42)
        ...     .execute()
        ... )
        >>> samples = Permutation.from_tables(images, plan).select_columns(["label"])
        >>> samples.take_offsets([0, 1, 2])
        [{'label': 'cat'}, {'label': 'cat'}, {'label': 'cat'}]
        """
        self._async.weighted_sample(
            num_samples,
            weight,
            replacement=replacement,
            ratios=ratios,
            counts=counts,
            fixed=fixed,
            seed=seed,
            split_names=split_names,
        )
        return self

    def split_calculated(
        self, calculation: str, split_names: Optional[list[str]] = None
    ) -> "PermutationBuilder":
        """
        Use pre-calculated splits for the permutation.

        The calculation should be an SQL statement that returns an integer value between
        0 and the number of splits - 1.  For example, if you have 3 splits then the
        calculation should return 0 for the first split, 1 for the second split, and 2
        for the third split.

        This can be used to implement any kind of user-defined split strategy.

        The optional split_names can be provided to name the splits.  If not provided,
        the splits can only be referenced by their index.
        """
        self._async.split_calculated(calculation, split_names=split_names)
        return self

    def shuffle(
        self, *, seed: Optional[int] = None, clump_size: Optional[int] = None
    ) -> "PermutationBuilder":
        """
        Randomly shuffle the rows in the permutation.

        An optional seed can be provided to make the shuffle deterministic.

        If a clump size is provided, then data will be shuffled as small "clumps"
        of contiguous rows.  This allows for a balance between randomization and
        I/O performance.  It can be useful when reading from cloud storage.
        """
        self._async.shuffle(seed=seed, clump_size=clump_size)
        return self

    def windows(
        self,
        length: Optional[int] = None,
        *,
        offsets: Optional[Mapping[str, Iterable[int]]] = None,
        at_ends: Optional[Literal["pad", "drop"]] = None,
        stride: Optional[int] = None,
        key: Optional[str] = None,
        time_column: Optional[str] = None,
    ) -> "PermutationBuilder":
        """
        Make each entry of the permutation a window of consecutive rows.

        Use this when one training sample is a stretch of rows, such as part of a
        time series or a robot episode.  Splits, shuffles,
        [with_skip][lancedb.permutation.Permutation.with_skip] and
        [with_take][lancedb.permutation.Permutation.with_take] count and move whole
        windows.

        Pass `length` to give every column the same window.  Each entry then reads as
        one row whose columns are lists of `length` values, in table order.

        Pass `offsets` to give each column a window of its own, relative to an
        *anchor* row.  For example, a policy may use the last two states to predict
        the next 16 actions: `{"state": [-1, 0], "action": range(16)}`.  Columns
        without offsets read as the anchor row's value.

        The table must be stored in the order the model should see: by run, then by
        time.  The permutation stores only where each window is, and reads the
        table at the version it was built on.

        This API is experimental and may change.

        Parameters
        ----------
        length: int, optional
            The number of rows in every window.  Pass either this or `offsets`.
        offsets: Mapping[str, Iterable[int]], optional
            The rows to read for each column, counted from the anchor row.  `0` is
            the anchor row and `-1` the row before it.  Offsets can skip or repeat
            rows and be in any order.
        at_ends: {"pad", "drop"}, default "pad"
            With `offsets`, what to do when a window reaches past an end of its run.
            `"pad"` keeps the window.  The run's first or last row stands in for each
            missing one, and an extra column, `pad.time.<column>`, is true in those
            places.  `"drop"` leaves the window out.
        stride: int, optional
            The distance, in rows, between the starts, or the anchors, of consecutive
            windows.  Windows overlap when this is less than `length`.  The default is
            `length`, or 1 with `offsets`.  With `length`, rows left at the end of a
            run, too few to fill a window, are not used.
        key: str, optional
            The column that identifies a run, such as an episode id.  Windows never
            cross from one run into the next.  The rows of a run must be stored
            together, or building the permutation raises an error.
        time_column: str, optional
            A column that must not decrease within a run, such as a timestamp.
            Building the permutation raises an error if a row is earlier than the row
            before it, or has no time.  Equal times are accepted.

        Notes
        -----
        Overlapping windows share rows, so `split_random` can put the same row in two
        splits.  To hold out whole runs, split by the key:
        `split_hash(["episode_id"], [9, 1])`.  `key` is the only column that
        `split_hash` accepts here.  A `split_calculated` expression can use `key` and
        `window_start`, or `window_anchor` with `offsets`.

        With [filter][lancedb.permutation.PermutationBuilder.filter], windows contain
        only matching rows and never span a gap between them.  A gap ends a run, so
        with `at_ends="pad"` the rows next to it are padded.  To choose whole runs,
        filter by the key.

        Offsets count rows, not time.  After a dropped frame, the row before the
        anchor is further back in time than usual.

        A mask is a column like any other: `select_columns(["action"])` leaves it
        out, and `select_columns(["action", "pad.time.action"])` keeps it.  SQL in
        `select_columns` gets the window of the columns it uses, which must have the
        same offsets.  Columns with the same offsets are read together, so a batch
        takes one read for each distinct list of offsets, plus one if it has columns
        without offsets.

        Every column with a window is a fixed-size list.  Its items keep the type and
        metadata of the base table's column, except that text and binary values use
        64-bit offsets (`large_string` and `large_binary`).  Lists, maps and extension
        types such as JSON keep 32-bit offsets, so one batch of windows can hold at
        most 2 GiB of nested text or binary, or 2**31 - 1 list items, per column.
        Reading more raises an error that asks for a smaller batch size.

        Examples
        --------
        >>> import lancedb
        >>> from lancedb.permutation import Permutation, permutation_builder
        >>> db = lancedb.connect("memory:///")
        >>> frames = db.create_table(
        ...     "frames",
        ...     [{"episode": e, "t": t} for e in range(2) for t in range(4)],
        ... )
        >>> plan = (
        ...     permutation_builder(frames)
        ...     .windows(3, stride=1, key="episode")
        ...     .execute()
        ... )
        >>> windows = Permutation.from_tables(frames, plan).select_columns(["t"])
        >>> len(windows)
        4
        >>> windows[1]
        {'t': [1, 2, 3]}
        >>> windows.schema.field("t").type
        FixedSizeListType(fixed_size_list<item: int64>[3])

        The row before each anchor, the anchor, and a mask for the first row of an
        episode, which has no row before it:

        >>> plan = (
        ...     permutation_builder(frames)
        ...     .windows(offsets={"t": [-1, 0]}, key="episode", time_column="t")
        ...     .execute()
        ... )
        >>> windows = Permutation.from_tables(frames, plan)
        >>> windows[4]
        {'episode': 1, 't': [0, 0], 'pad.time.t': [True, False]}
        >>> windows[5]
        {'episode': 1, 't': [0, 1], 'pad.time.t': [False, False]}
        """
        if (length is None) == (offsets is None):
            raise ValueError("Pass either length or offsets to windows")
        if length is not None:
            if at_ends is not None:
                raise ValueError(
                    "at_ends needs offsets; windows of one length are full"
                )
            length = _validate_count(length, "length", minimum=1, maximum=2**31 - 1)
        else:
            if at_ends not in (None, "pad", "drop"):
                raise ValueError(f"Invalid at_ends {at_ends!r}; use 'pad' or 'drop'")
            offsets = {
                column: [
                    _validate_count(
                        offset,
                        f"offset of {column}",
                        minimum=-(2**63),
                        maximum=2**63 - 1,
                    )
                    for offset in values
                ]
                for column, values in offsets.items()
            }
        if stride is None:
            stride = 1 if length is None else length
        stride = _validate_count(stride, "stride", minimum=1, maximum=2**64 - 1)
        self._async.windows(
            stride,
            length=length,
            offsets=offsets,
            pad=at_ends != "drop",
            key=key,
            time_column=time_column,
        )
        return self

    def filter(self, filter: str) -> "PermutationBuilder":
        """
        Configure a filter for the permutation.

        The filter should be an SQL statement that returns a boolean value for each row.
        Only rows where the filter is true will be included in the permutation.
        """
        self._async.filter(filter)
        return self

    def use_scalar_index(self, enabled: bool = True) -> "PermutationBuilder":
        """
        Control whether the filter may be evaluated with scalar indexes.

        By default, a scalar index on a filtered column is used when one is
        available.  ``use_scalar_index(False)`` evaluates the filter by scanning
        the column data instead, which can be faster for filters that select a
        large share of the table.  The permutation contains the same rows
        either way.  LanceDB Enterprise tables do not support
        ``use_scalar_index(False)`` yet and raise an error.
        """
        self._async.use_scalar_index(enabled)
        return self

    def strict_snapshot(self, enabled: bool = True) -> "PermutationBuilder":
        """
        Require every response to confirm which snapshot of the table it read.

        A permutation is always planned against one version of the table, and
        building it raises
        [SnapshotVerificationError][lancedb.exceptions.SnapshotVerificationError]
        if a server reports that the table was dropped and created again. By
        default, a server that does not report which snapshot it read is trusted
        to have read that version. With ``strict_snapshot()``, that is an error
        too, and so is a table whose snapshots cannot be identified, such as one
        in memory.

        This applies to building. To read strictly as well, pass
        ``strict_snapshot=True`` to
        [Permutation.from_tables][lancedb.permutation.Permutation.from_tables].
        """
        self._async.strict_snapshot(enabled)
        return self

    def persist(
        self,
        db: "DBConnection",
        table_name: str,
        *,
        namespace_path: Optional[list[str]] = None,
        mode: Literal["create", "overwrite"] = "create",
    ) -> "PermutationBuilder":
        """
        Store the permutation table in an embedded database.

        The base table can be Embedded or Enterprise; this connection is only the
        plan destination. Persisting a plan makes the same split available to
        another process or another machine with access to the destination storage.
        The plan is an ordinary LanceDB table that can be opened with
        [open_table][lancedb.db.DBConnection.open_table] and passed to
        [Permutation.from_tables][lancedb.permutation.Permutation.from_tables].
        The table returned by ``execute`` keeps the destination connection and
        namespace context, so it can be pickled and reopened directly.

        Parameters
        ----------
        db: DBConnection
            An embedded LanceDB connection for the plan destination. Local files
            and object storage are supported. The base table may be Embedded or
            Enterprise; persisting the plan itself to Enterprise is not supported
            yet.
        table_name: str
            The name of the permutation table to create.
        namespace_path: list[str], optional
            The namespace to create the table in. The default is the root
            namespace.
        mode: {"create", "overwrite"}, default "create"
            ``create`` fails if the destination table already exists.
            ``overwrite`` writes a new version of the table. Readers that already
            opened the previous version keep reading that snapshot.

        Returns
        -------
        PermutationBuilder
            This builder, so ``persist`` can be chained with the split, filter,
            and execute methods.
        """
        if mode not in ("create", "overwrite"):
            raise ValueError(f"Invalid mode {mode!r}; expected 'create' or 'overwrite'")

        uri = getattr(db, "uri", None)
        if uri is None:
            raise TypeError("db must be a LanceDB connection")
        if get_uri_scheme(str(uri)) == "db":
            raise NotImplementedError(
                "Permutation persistence is not supported for LanceDB Enterprise "
                "connections yet; reproducible Enterprise plan ordering requires "
                "deterministic remote row ordering."
            )

        if namespace_path is None:
            namespace_path = []
        elif not isinstance(namespace_path, (list, tuple)):
            raise TypeError("namespace_path must be a list of strings or None")

        namespace_path = list(namespace_path)
        self._async.persist(
            _native_connection(db),
            table_name,
            namespace_path=namespace_path,
            mode=mode,
        )
        self._persist_connection = db
        self._persist_table_name = table_name
        self._persist_namespace_path = namespace_path
        return self

    def execute(self) -> LanceTable:
        """
        Execute the configuration and create the permutation table.
        """

        async def do_execute():
            inner_tbl = await self._async.execute()
            if self._persist_connection is None:
                return await LanceTable.from_inner(inner_tbl)
            return await LanceTable.from_inner(
                inner_tbl,
                connection=self._persist_connection,
                name=self._persist_table_name,
                namespace_path=self._persist_namespace_path,
            )

        return LOOP.run(do_execute())


def permutation_builder(table: Table) -> PermutationBuilder:
    return PermutationBuilder(table)


class Permutations:
    """
    A collection of permutations indexed by name or ordinal index.

    Splits are defined when the permutation is created.  Splits can always be referenced
    by their ordinal index.  If names were provided when the permutation was created
    then they can also be referenced by name.

    Each permutation or "split" is a view of a portion of the base table.  For more
    details see [Permutation].

    A persisted plan is pinned when the collection is created so that split
    names and rows come from the same version. Create a new collection to
    read a replacement plan.

    Attributes
    ----------
    base_table: Table
        The base table that the permutations are based on.
    permutation_table: LanceTable
        The permutation table that defines the splits.
    strict_snapshot: bool
        Whether reads of every split are strict. See
        [from_tables][lancedb.permutation.Permutation.from_tables].
    split_names: list[str]
        The names of the splits.
    split_dict: dict[str, int]
        A dictionary mapping split names to their ordinal index.

    Examples
    --------
    >>> # Initial data
    >>> import lancedb
    >>> db = lancedb.connect("memory:///")
    >>> tbl = db.create_table("tbl", data=[{"x": x} for x in range(1000)])
    >>> # Create a permutation
    >>> perm_tbl = (
    ...    permutation_builder(tbl)
    ...    .split_random(ratios=[0.95, 0.05], split_names=["train", "test"])
    ...    .shuffle()
    ...    .execute()
    ... )
    >>> # Read the permutations
    >>> permutations = Permutations(tbl, perm_tbl)
    >>> permutations["train"]
    <lancedb.permutation.Permutation ...>
    >>> permutations[0]
    <lancedb.permutation.Permutation ...>
    >>> permutations.split_names
    ['train', 'test']
    >>> permutations.split_dict
    {'train': 0, 'test': 1}
    """

    def __init__(
        self,
        base_table: Table,
        permutation_table: LanceTable,
        *,
        strict_snapshot: bool = False,
    ):
        self.base_table = base_table
        self.strict_snapshot = strict_snapshot
        if _is_persisted_plan(permutation_table):
            permutation_table = permutation_table._pin_current_snapshot()
        self.permutation_table = permutation_table

        if permutation_table.schema.metadata is not None:
            raw = permutation_table.schema.metadata.get(b"split_names")
            split_names = raw.decode("utf-8") if raw is not None else None
            if split_names is not None:
                self.split_names = json.loads(split_names)
                self.split_dict = {
                    name: idx for idx, name in enumerate(self.split_names)
                }
            else:
                # No split names are defined in the permutation table
                self.split_names = []
                self.split_dict = {}
        else:
            # No metadata is defined in the permutation table
            self.split_names = []
            self.split_dict = {}

    def get_by_name(self, name: str) -> "Permutation":
        """
        Get a permutation by name.

        If no split named `name` is found then an error will be raised.
        """
        idx = self.split_dict.get(name, None)
        if idx is None:
            raise ValueError(f"No split named `{name}` found")
        return self.get_by_index(idx)

    def get_by_index(self, index: int) -> "Permutation":
        """
        Get a permutation by index.
        """
        return Permutation.from_tables(
            self.base_table,
            self.permutation_table,
            index,
            strict_snapshot=self.strict_snapshot,
        )

    def __getitem__(self, name: Union[str, int]) -> "Permutation":
        if isinstance(name, str):
            return self.get_by_name(name)
        try:
            index = operator.index(name)
        except TypeError:
            raise TypeError(f"Invalid split name or index: {name}") from None
        return self.get_by_index(index)

    def __getstate__(self) -> dict[str, Any]:
        state = self.__dict__.copy()
        base_state = _table_to_pickle_state(
            self.base_table,
            permutation_table=self.permutation_table,
            preserve_memory_row_ids=True,
        )
        if base_state["kind"] == "memory":
            # A table in memory is rebuilt from its rows, so carry the rows the plan
            # was made for, with their row ids.
            del state["base_table"], state["permutation_table"]
            state["base_table_state"] = base_state
            state["permutation_data"] = self.permutation_table.to_arrow()
        return state

    def __setstate__(self, state: dict[str, Any]) -> None:
        from . import connect

        state = dict(state)
        if "base_table_state" in state:
            base_table = _table_from_pickle_state(state.pop("base_table_state"))
            plan = _rebase_plan(state.pop("permutation_data"), base_table)
            state["base_table"] = base_table
            state["permutation_table"] = connect("memory://").create_table(
                "permutation", plan
            )
        # Absent from pickles written by earlier releases.
        state.setdefault("strict_snapshot", False)
        self.__dict__.update(state)

    def __copy__(self) -> "Permutations":
        """Return a shallow copy without going through the pickle path."""
        new = type(self).__new__(type(self))
        new.__dict__.update(self.__dict__)
        return new


_UNSET = object()


def _arrow2polars(batch: pa.RecordBatch) -> "pl.DataFrame":
    return arrow_to_polars(batch)


class Transforms:
    """
    Namespace for common transformation functions
    """

    @staticmethod
    def arrow2python(batch: pa.RecordBatch) -> list[dict[str, Any]]:
        return batch.to_pylist()

    @staticmethod
    def arrow2pythoncol(batch: pa.RecordBatch) -> dict[str, list[Any]]:
        return batch.to_pydict()

    @staticmethod
    def arrow2arrow(batch: pa.RecordBatch) -> pa.RecordBatch:
        return batch

    @staticmethod
    def arrow2numpy(batch: pa.RecordBatch) -> "np.ndarray":
        return batch.to_pandas().to_numpy()

    @staticmethod
    def arrow2pandas(batch: pa.RecordBatch) -> "pd.DataFrame":
        return batch.to_pandas()

    @overload
    @staticmethod
    def arrow2polars() -> Callable[[pa.RecordBatch], "pl.DataFrame"]: ...

    @overload
    @staticmethod
    def arrow2polars(batch: pa.RecordBatch) -> "pl.DataFrame": ...

    @staticmethod
    def arrow2polars(
        batch: Any = _UNSET,
    ) -> Union["pl.DataFrame", Callable[[pa.RecordBatch], "pl.DataFrame"]]:
        """Convert a RecordBatch to a polars DataFrame, or return a picklable converter.

        When called with a batch (for example via
        ``with_transform(Transforms.arrow2polars)``), converts ``batch`` directly.
        When called with no arguments, eagerly imports ``polars`` and returns a
        picklable converter callable.
        """
        import polars  # noqa: F401

        if batch is _UNSET:
            return _arrow2polars
        return _arrow2polars(batch)


# HuggingFace uses 10 which is pretty small
DEFAULT_BATCH_SIZE = 100

_MAP_FORMAT_ERROR = (
    "map cannot be combined with with_format or with_transform; convert the "
    "output inside the map callback or in the DataLoader collate_fn instead"
)


def _map_rows(data: Any, num_rows: int) -> list[dict[str, Any]]:
    """Return the data flowing through a map chain as a list of row dicts."""
    if isinstance(data, pa.RecordBatch):
        return data.to_pylist()
    if isinstance(data, dict):
        # A pandas Series uses labels for integer keys, even when the labels
        # happen to be a permutation of the batch positions.
        columns = {
            name: getattr(values, "iloc", values) for name, values in data.items()
        }
        return [
            {name: values[i] for name, values in columns.items()}
            for i in range(num_rows)
        ]
    return data


def _map_columns(data: Any) -> dict[str, Any]:
    """Return the data flowing through a map chain as a dict of columns."""
    if isinstance(data, pa.RecordBatch):
        return data.to_pydict()
    if isinstance(data, list):
        names = data[0].keys()
        if any(row.keys() != names for row in data):
            raise ValueError(
                "Cannot pass rows to a batched map callback because the previous "
                "callback did not return the same keys for every row"
            )
        return {name: [row[name] for row in data] for name in names}
    return data


class _MapTransform:
    """
    The transform installed by [map][lancedb.permutation.Permutation.map]

    Each step is a ``(fn, batched)`` pair.  This is a module-level class, and not a
    closure, so that a mapped permutation pickles whenever its callbacks do.
    """

    def __init__(self, steps: tuple[tuple[Callable, bool], ...]):
        self.steps = steps

    def __call__(self, batch: pa.RecordBatch) -> list[dict[str, Any]]:
        num_rows = batch.num_rows
        if num_rows == 0:
            return []

        # The layout is only converted when a callback needs the other one
        data = batch
        for fn, batched in self.steps:
            if batched:
                data = fn(_map_columns(data))
                if not isinstance(data, dict):
                    raise TypeError(
                        "A batched map callback must return a dict of columns, "
                        f"got {type(data).__name__}"
                    )
                for name, values in data.items():
                    # A str or dict can be indexed but is not a column of values
                    if isinstance(values, (str, bytes, dict)) or not hasattr(
                        values, "__getitem__"
                    ):
                        raise TypeError(
                            "A batched map callback must return a list of values "
                            f"for column `{name}`, got {type(values).__name__}"
                        )
                    if len(values) != num_rows:
                        raise ValueError(
                            f"A batched map callback returned {len(values)} values "
                            f"for column `{name}` but the batch has {num_rows} rows"
                        )
            else:
                data = [fn(row) for row in _map_rows(data, num_rows)]
                for row in data:
                    if not isinstance(row, dict):
                        raise TypeError(
                            "A map callback must return a dict for each row, "
                            f"got {type(row).__name__}"
                        )
        return _map_rows(data, num_rows)


def _is_persisted_plan(table: Table) -> bool:
    """Whether a permutation table lives in reopenable storage rather than memory."""
    return isinstance(table, LanceTable) and not table._conn.uri.startswith("memory://")


def _extract_plan_base_pin(
    perm_table: Optional[Table],
) -> tuple[Optional[int], Optional[str]]:
    """Read ``base_version`` and ``base_branch`` pinned in a permutation table."""
    if perm_table is None:
        return None, None
    metadata = dict(perm_table.schema.metadata or {})
    raw_version = metadata.get(b"base_version")
    base_version: Optional[int] = None
    if raw_version is not None:
        try:
            base_version = int(raw_version.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            base_version = None
    raw_branch = metadata.get(b"base_branch")
    base_branch: Optional[str] = None
    if raw_branch is not None:
        try:
            decoded = raw_branch.decode("utf-8")
            base_branch = decoded or None
        except UnicodeDecodeError:
            base_branch = None
    return base_version, base_branch


def _extract_plan_base_snapshot(
    perm_table: Table,
) -> Optional[tuple[str, Optional[str]]]:
    """Read what identifies the commit of the pinned version, if it was recorded."""
    metadata = dict(perm_table.schema.metadata or {})
    identity = metadata.get(b"base_snapshot")
    if identity is None:
        return None
    commit = metadata.get(b"base_commit")
    return identity.decode(), commit.decode() if commit is not None else None


def _table_to_pickle_state(
    table: Table,
    *,
    permutation_table: Optional[Table] = None,
    preserve_memory_row_ids: bool = False,
) -> dict[str, Any]:
    from .remote.table import RemoteTable

    if isinstance(table, RemoteTable):
        # RemoteTable already owns its reopen state; keep the table object so
        # pickle delegates to its __getstate__ without duplicating the fields.
        return {
            "kind": "remote",
            "table": table,
        }

    if not isinstance(table, LanceTable):
        raise ValueError(f"Cannot pickle table of type {type(table)!r}")

    if table._conn.uri.startswith("memory://") and (
        permutation_table is not None or preserve_memory_row_ids
    ):
        version, branch = None, None
        if permutation_table is not None:
            version, branch = _extract_plan_base_pin(permutation_table)
        if version is not None or preserve_memory_row_ids:
            # Export from an independent handle, so a concurrent RTE enable
            # or write cannot race the check.
            table = table._pin_current_snapshot()
            plan_base = table
            if version is not None and (table.version, table.current_branch()) != (
                version,
                branch,
            ):
                plan_base = table.branches.checkout(branch or "main", version)
            if table.get_rte_spec() is not None or plan_base.get_rte_spec() is not None:
                raise ValueError(
                    "Cannot serialize a permutation over an in-memory RTE table "
                    "for workers. Use a table in reopenable storage."
                )

            if preserve_memory_row_ids:
                # Arrow materialization omits deleted rows and repacks fragments.
                # Keep the IDs matched to their rows in this one snapshot scan.
                query = plan_base.search().with_row_id(True).use_rte(False)
                data = query.to_arrow(blob_mode="bytes")
                return {
                    "kind": "memory",
                    "state": plan_base._memory_state(data.drop_columns(["_rowid"])),
                    "row_ids": data["_rowid"],
                }

    state = table.__getstate__()
    if state.get("kind") == "memory":
        return {
            "kind": "memory",
            "state": state,
        }
    return {
        "kind": "lance",
        "state": state,
    }


@dataclass(frozen=True, eq=False)
class WindowBatch:
    """
    A batch of windows that holds each of their rows once.

    Read these with
    [Permutation.with_shared_rows][lancedb.permutation.Permutation.with_shared_rows].
    Window `w` of column `c` is `rows[c][indices[c][w]]`, and for tensors
    `rows[c][indices[c]]` is the whole batch, of shape ``(B, length, *S)``.

    This API is experimental and may change.

    Attributes
    ----------
    rows: Any
        The distinct rows of the windows, in table order, as returned by the
        permutation's format or transform.  If columns have windows of their own,
        these are all the rows that any of the columns needs.
    indices: dict[str, np.ndarray]
        For each column of `rows`, under the name it has there, the positions of
        every window's values: an int64 array of shape ``(B, length)``.  The length is
        the column's own if windows have
        [offsets][lancedb.permutation.PermutationBuilder.windows] for each column, and
        a column without offsets has an array of shape ``(B,)``, the positions of the
        anchor rows.  If a transform returns something without column names, such as
        one tensor, the keys are the selected columns.
    masks: dict[str, np.ndarray]
        The selected `pad.time.<column>` masks: bool arrays of shape ``(B, length)``,
        true where a row stands in for one that the run does not have.  A row can be
        padding in one window and not in another, so these are not columns of `rows`,
        and transforms do not get them.
    """

    rows: Any
    indices: dict[str, np.ndarray]
    masks: dict[str, np.ndarray] = dataclass_field(default_factory=dict)
    # The names of the selected columns and masks, in order
    _selected: tuple[str, ...] = dataclass_field(default=(), repr=False)

    @classmethod
    def _from_arrow(
        cls, rows: pa.RecordBatch, windows: pa.RecordBatch, same_windows: bool
    ) -> "WindowBatch":
        """What `PermutationReader.take_window_rows` returns.

        With `same_windows`, every column has the same array of indices.
        """
        indices, masks = {}, {}
        for name, column in zip(windows.schema.names, windows.columns):
            if not pa.types.is_fixed_size_list(column.type):
                indices[name] = column.to_numpy().astype(np.int64)
                continue
            shape = (len(column), column.type.list_size)
            values = column.flatten().to_numpy(zero_copy_only=False).reshape(shape)
            if pa.types.is_boolean(column.type.value_type):
                masks[name] = values
            else:
                indices[name] = values.astype(np.int64)
        if same_windows and indices:
            indices = dict.fromkeys(indices, next(iter(indices.values())))
        return cls(rows, indices, masks, tuple(windows.schema.names))

    def __len__(self) -> int:
        """The number of windows"""
        return len(next(iter(self.indices.values())))

    def _with_rows(self, rows: Any) -> "WindowBatch":
        """The same windows of transformed rows, whose columns can have new names."""
        names = _column_names(rows) or list(self.indices)
        first, *others = self.indices.values()
        if all(positions is first for positions in others):
            indices = dict.fromkeys(names, first)
        else:
            unknown = [name for name in names if name not in self.indices]
            if unknown:
                raise ValueError(
                    f"The transform returned columns {unknown}, which it did not "
                    "receive, so their windows are unknown. Columns have windows of "
                    "their own here, so a transform must keep the name of the column "
                    f"each output comes from: {list(self.indices)}"
                )
            indices = {name: self.indices[name] for name in names}
        masks = [name for name in names if name in self.masks]
        if masks:
            raise ValueError(
                f"The transform returned columns named like masks: {masks}"
            )
        return replace(self, rows=rows, indices=indices)

    def _map_indices(
        self, function: Callable[[np.ndarray], np.ndarray]
    ) -> "WindowBatch":
        """Change every array of indices. Columns that share one still do after it."""
        arrays = {id(positions): positions for positions in self.indices.values()}
        arrays = {key: function(positions) for key, positions in arrays.items()}
        indices = {name: arrays[id(idx)] for name, idx in self.indices.items()}
        return replace(self, indices=indices)

    def _window(self, window: int) -> "WindowBatch":
        """One window, as a batch with the same rows."""
        one = slice(window, window + 1)
        masks = {name: mask[one] for name, mask in self.masks.items()}
        return replace(self._map_indices(lambda idx: idx[one]), masks=masks)

    def _used_rows(self) -> list[int]:
        """The positions of the rows that any window uses, in ascending order."""
        return np.unique(
            np.concatenate([idx.ravel() for idx in self.indices.values()])
        ).tolist()

    def assemble(self) -> Any:
        """
        Build the batch that the permutation returns without shared rows.

        Works if `rows` is a RecordBatch, a dict of columns, or a list with one dict
        per row, which covers the "arrow", "python", "python_col", "torch" and
        "torch_dict" formats and [map][lancedb.permutation.Permutation.map].  For
        anything else, use `indices` and `masks`.

        Tensors and arrays are copied, so changing one window does not change another.
        Other Python objects are not, including any tensors and arrays in them, so
        windows that share a row share its objects.  Masks are tensors if any column
        is, or else arrays if any column is, or else lists.

        Raises a ValueError if the rows of one window are dicts with different keys.
        """
        rows = self.rows
        if isinstance(rows, pa.RecordBatch):
            return PermutationReader._rows_to_windows(rows, self._to_arrow())
        if isinstance(rows, dict):
            windows = {
                name: _gather(values, self.indices[name])
                for name, values in rows.items()
            }
            return {**windows, **_masks_like(self.masks, rows.values())}
        if isinstance(rows, list) and all(isinstance(row, dict) for row in rows):
            positions = {name: idx.tolist() for name, idx in self.indices.items()}
            masks = _masks_like(self.masks, rows[0].values() if rows else ())
            windows = []
            for window in range(len(self)):
                # A list of positions, or one position for a column without a window
                at = {name: idx[window] for name, idx in positions.items()}
                used = dict.fromkeys(
                    i for p in at.values() for i in (p if isinstance(p, list) else [p])
                )
                names = rows[next(iter(used))].keys()
                if any(rows[i].keys() != names for i in used):
                    raise ValueError(
                        "Cannot assemble a window because the transform did not "
                        "return the same keys for each of its rows"
                    )
                columns = {
                    name: _stack([rows[i][name] for i in at[name]])
                    if isinstance(at[name], list)
                    else _copy(rows[at[name]][name])
                    for name in names
                }
                columns.update((name, mask[window]) for name, mask in masks.items())
                windows.append(columns)
            return windows
        raise TypeError(
            "Can only assemble windows from a RecordBatch, a dict of columns, or a "
            f"list with one dict per row, not {type(rows).__name__}; "
            "use indices instead"
        )

    def _to_arrow(self) -> pa.RecordBatch:
        """One row per window, with the positions and masks of each column."""
        names = self.rows.schema.names
        # Masks stay where they were selected, unless the transform moved the columns.
        if [name for name in self._selected if name not in self.masks] == names:
            names = self._selected
        else:
            names = [*names, *self.masks]
        fields, columns = [], []
        for name in names:
            is_mask = name in self.masks
            values = self.masks[name] if is_mask else self.indices[name]
            column = pa.array(values.ravel(), pa.bool_() if is_mask else pa.uint64())
            if values.ndim == 2:
                item = pa.field("item", column.type, nullable=False)
                list_type = pa.list_(item, values.shape[1])
                column = pa.FixedSizeListArray.from_arrays(column, type=list_type)
            fields.append(pa.field(name, column.type, nullable=False))
            columns.append(column)
        return pa.RecordBatch.from_arrays(columns, schema=pa.schema(fields))


def _masks_like(masks: dict[str, np.ndarray], values: Iterable[Any]) -> dict[str, Any]:
    """Copies of the masks as tensors, arrays or lists, whichever `values` has."""
    values = list(values)
    torch = sys.modules.get("torch")
    if torch is not None and any(isinstance(value, torch.Tensor) for value in values):
        return {name: torch.from_numpy(mask.copy()) for name, mask in masks.items()}
    if any(isinstance(value, np.ndarray) for value in values):
        return {name: mask.copy() for name, mask in masks.items()}
    return {name: mask.tolist() for name, mask in masks.items()}


def _column_names(rows: Any) -> list[str]:
    """The names of the columns in the output of a transform, if it has any."""
    if isinstance(rows, (pa.RecordBatch, pa.Table)):
        return rows.schema.names
    if isinstance(rows, dict):
        return list(rows)
    if isinstance(rows, list) and all(isinstance(row, dict) for row in rows):
        return list(dict.fromkeys(name for row in rows for name in row))
    return list(getattr(rows, "columns", ()))


def _gather(values: Any, positions: np.ndarray) -> Any:
    """The values of a column at `positions`, in the same shape."""
    if not isinstance(values, list):
        return values[positions]
    if positions.ndim == 1:
        return [_copy(values[i]) for i in positions.tolist()]
    return [[_copy(values[i]) for i in window] for window in positions.tolist()]


def _stack(values: list[Any]) -> Any:
    """One window of a column, given its value in each row."""
    if all(isinstance(value, np.ndarray) for value in values):
        return np.stack(values)
    torch = sys.modules.get("torch")
    if torch is not None and all(isinstance(value, torch.Tensor) for value in values):
        return torch.stack(values)
    return [_copy(value) for value in values]


def _copy(value: Any) -> Any:
    """A copy of a tensor or array. Any other value is returned as it is."""
    if isinstance(value, np.ndarray):
        return value.copy()
    torch = sys.modules.get("torch")
    if torch is not None and isinstance(value, torch.Tensor):
        return value.clone()
    return value


def _is_window_plan(schema: pa.Schema) -> bool:
    """Whether a permutation table's entries are windows of rows."""
    return "window_start" in schema.names or "window_anchor" in schema.names


def _rebase_plan(permutation_data: pa.Table, base_table: Table) -> pa.Table:
    """Fit a plan to a base table that was rebuilt from its pinned rows.

    The recorded version does not exist on the rebuilt table. Row ids were restored,
    so row plans are read unpinned. Windows are offsets into the same rows in the same
    order, so they stay valid at the rebuilt table's version.
    """
    metadata = dict(permutation_data.schema.metadata or {})
    if metadata.pop(b"base_version", None) is None:
        return permutation_data
    for key in (b"base_branch", b"base_snapshot", b"base_commit"):
        metadata.pop(key, None)
    if _is_window_plan(permutation_data.schema):
        metadata[b"base_version"] = str(base_table.version).encode()
    return permutation_data.replace_schema_metadata(metadata)


def _lance_table_from_pickle_state(state: dict[str, Any]) -> LanceTable:
    table = LanceTable.__new__(LanceTable)
    table.__setstate__(state)
    return table


def _ensure_tables_open(*tables: Optional[Table]) -> None:
    """Reopen tables that were unpickled or inherited through a fork.

    Reopening blocks on the background event loop, so call this before starting
    a coroutine on that loop that reads the tables.
    """
    for table in tables:
        if hasattr(table, "_ensure_open"):
            table._ensure_open()


def _table_from_pickle_state(state: dict[str, Any]) -> Table:
    from . import connect

    kind = state["kind"]
    if kind == "remote":
        return state["table"]
    if kind == "lance":
        return _lance_table_from_pickle_state(state["state"])
    if kind == "memory":
        if "state" in state:
            table = _lance_table_from_pickle_state(state["state"])
            if "row_ids" in state:

                async def restore_row_ids():
                    await PermutationReader._restore_memory_row_ids(
                        table, state["row_ids"].combine_chunks()
                    )

                LOOP.run(restore_row_ids())
            return table
        # Backward compatibility for pickles written before tables carried
        # their own state.
        return connect("memory://").create_table(state["name"], state["data"])
    if kind == "local":
        db = connect(state["uri"], storage_options=state["storage_options"])
        return db.open_table(state["name"], namespace_path=state["namespace"] or None)
    raise ValueError(f"Unknown table pickle state kind: {kind}")


class Permutation:
    """
    A Permutation is a view of a dataset that can be used as input to model training
    and evaluation.

    A Permutation fulfills the pytorch Dataset contract and is loosely modeled after the
    huggingface Dataset so it should be easy to use with existing code.

    A permutation is not a "materialized view" or copy of the underlying data.  It is
    calculated on the fly from the base table.  As a result, it is truly "lazy" and does
    not require materializing the entire dataset in memory.

    When the permutation table was built from
    [windows][lancedb.permutation.PermutationBuilder.windows], each item is one window
    instead of one row, and every column is a list with the window's values.  If the
    windows were built with `offsets`, only the columns with offsets are lists.
    Lengths, offsets and batch sizes count windows, and transforms and formats work
    as they do for a table of list columns.  With the `"torch"` format, a DataLoader
    stacks windows into tensors of shape ``(B, length, *S)``:

    ```python
    plan = (
        permutation_builder(frames)
        .windows(16, stride=4, key="episode_id")
        .split_hash(["episode_id"], [9, 1], split_names=["train", "val"])
        .shuffle(seed=0)
        .execute()
    )
    train = Permutation.from_tables(frames, plan, "train").with_format("torch")
    loader = torch.utils.data.DataLoader(train, batch_size=32, shuffle=True)
    ```
    """

    def __init__(
        self,
        base_table: Table,
        permutation_table: Optional[Table],
        split: int,
        selection: dict[str, str],
        batch_size: int,
        transform_fn: Callable[pa.RecordBatch, Any],
        offset: Optional[int] = None,
        limit: Optional[int] = None,
        connection_factory: Optional[Callable[[str], Table]] = None,
        _reader: Optional[PermutationReader] = None,
        _plan_metadata: Optional[dict[bytes, bytes]] = None,
        _plan_version: Optional[int] = None,
        _plan_branch: Optional[str] = None,
        _strict_snapshot: bool = False,
        _base_snapshot: Optional[tuple] = None,
    ):
        """
        Internal constructor.  Use
        [from_tables][lancedb.permutation.Permutation.from_tables] instead.
        """
        assert base_table is not None, "base_table is required"
        assert selection is not None, "selection is required"
        if _reader is None and permutation_table is None:
            base_table = base_table._pin_current_snapshot()
        self.base_table = base_table
        self.permutation_table = permutation_table
        self.split = split
        self.selection = selection
        self.transform_fn = transform_fn
        # Whether the default transform was replaced, by with_format, by
        # with_transform, or by a caller passing its own transform here
        self._explicit_transform = transform_fn is not Transforms.arrow2python
        self.batch_size = batch_size
        self.offset = offset
        self.limit = limit
        self.connection_factory = connection_factory
        self._shared_rows = False
        self._plan_metadata = _plan_metadata
        self._plan_version = _plan_version
        self._plan_branch = _plan_branch
        self._strict_snapshot = _strict_snapshot
        # The snapshot that an identity permutation reads, if anything identifies
        # it. Permutation tables record it themselves.
        self._base_snapshot = _base_snapshot
        if _reader is None:
            _reader = LOOP.run(self._build_reader())
        self.reader: PermutationReader = _reader
        self._pid = os.getpid()

    async def _build_reader(self) -> PermutationReader:
        reader = await PermutationReader.from_tables(
            self.base_table,
            self.permutation_table,
            self.split,
            strict_snapshot=self._strict_snapshot,
            _base_snapshot=self._base_snapshot,
        )
        if self.offset is not None:
            reader = await reader.with_offset(self.offset)
        if self.limit is not None:
            reader = await reader.with_limit(self.limit)
        return reader

    def _with_selection(self, selection: dict[str, str]) -> "Permutation":
        """
        Creates a new permutation with the given selection

        Does not validation of the selection and it replaces it entirely.  This is not
        intended for public use.
        """
        new = copy.copy(self)
        new.selection = selection
        return new

    def with_batch_size(self, batch_size: int) -> "Permutation":
        """Create a permutation with the given batch size.

        `batch_size` must be an integer from 1 through `2**32 - 1`.
        Python and NumPy booleans raise `TypeError`.
        """
        size = _validate_count(batch_size, "batch_size", minimum=1, maximum=2**32 - 1)
        new = copy.copy(self)
        new.batch_size = size
        return new

    def with_shared_rows(self, enabled: bool = True) -> "Permutation":
        """
        Read each row of a batch once, even if several of its windows contain it.

        Overlapping [windows][lancedb.permutation.PermutationBuilder.windows] share
        rows.  By default every window gets its own copy, so a transform that decodes
        images decodes a frame again for each window it is in.  With shared rows, the
        format or transform receives every distinct row of the batch once, as an
        ordinary batch of rows, and the result is a
        [WindowBatch][lancedb.permutation.WindowBatch]: those rows, and the positions
        of each window's rows among them.  A transform must return as many rows as it
        receives, in the same order, because the positions are those of its input.

        Rows are shared within a batch, so this helps when windows of the same batch
        overlap.  To shuffle and still keep neighboring windows together, pass a
        `clump_size` to
        [shuffle][lancedb.permutation.PermutationBuilder.shuffle], and also to
        [split_random][lancedb.permutation.PermutationBuilder.split_random] if you
        use it.

        If columns have windows of their own, the transform receives every selected
        column of every row that any of the columns needs.  Decoding is then only
        shared, not reduced to the rows whose image is used: with
        `{"image": [0], "action": range(16)}`, it decodes the images of 16 rows around
        each anchor.  The transform must keep the name of the column each of its outputs
        comes from, so that it gets that column's window.  Masks are in
        [WindowBatch.masks][lancedb.permutation.WindowBatch], not in the batch that the
        transform receives.

        Lengths, offsets and batch sizes still count windows, and
        [schema][lancedb.permutation.Permutation.schema] still describes the assembled
        windows.  Raises a ValueError if the permutation is not made of windows.

        This API is experimental and may change.

        Examples
        --------
        >>> import lancedb
        >>> from lancedb.permutation import Permutation, permutation_builder
        >>> db = lancedb.connect("memory:///")
        >>> frames = db.create_table("frames", [{"t": t} for t in range(5)])
        >>> plan = permutation_builder(frames).windows(3, stride=1).execute()
        >>> windows = Permutation.from_tables(frames, plan).with_shared_rows()
        >>> batch = windows.take_offsets([0, 1])
        >>> batch.rows
        [{'t': 0}, {'t': 1}, {'t': 2}, {'t': 3}]
        >>> batch.indices["t"].tolist()
        [[0, 1, 2], [1, 2, 3]]
        >>> batch.assemble()
        [{'t': [0, 1, 2]}, {'t': [1, 2, 3]}]

        A DataLoader can decode each frame once and still return whole windows::

            loader = torch.utils.data.DataLoader(
                windows.with_transform(decode_frames),
                batch_size=32,
                collate_fn=WindowBatch.assemble,
            )
        """
        if enabled and (
            self.permutation_table is None
            or not _is_window_plan(self.permutation_table.schema)
        ):
            raise ValueError("Only a permutation of windows has shared rows")
        new = copy.copy(self)
        new._shared_rows = enabled
        return new

    def with_connection_factory(
        self, connection_factory: Callable[[str], Table]
    ) -> "Permutation":
        """
        Creates a new permutation that will use ``connection_factory`` to reopen
        the base table when this permutation is unpickled in a worker process.

        The factory is a callable that takes a single argument, the base table
        name, and returns a LanceDB table. It must be picklable; the worker
        will pickle it via standard ``pickle`` and call it to recover the base
        table. Picklable callables in practice means top-level (module-level)
        functions, ``functools.partial`` of such functions, or instances of
        picklable classes implementing ``__call__``. Lambdas and closures over
        local variables don't pickle with the default protocol.

        A factory is optional for normal LanceDB Embedded and Enterprise connections:
        if not set, ``__getstate__`` captures the table's own picklable reopen
        state. Use a factory when that default state is not enough, for example
        when credentials should be loaded from the worker environment instead
        of being embedded in the pickle.

        Examples
        --------
        Basic native (file-system path), parameterized via ``functools.partial``::

            import functools, lancedb
            from lancedb.permutation import Permutation

            def open_native_table(uri: str, table_name: str):
                return lancedb.connect(uri).open_table(table_name)

            factory = functools.partial(open_native_table, "/data/lance_db")
            permutation = Permutation.identity(
                factory("training")
            ).with_connection_factory(factory)

        Native via :func:`lancedb.connect_namespace` (e.g. a directory- or
        REST-backed namespace client). The factory takes the
        implementation name and properties dict as partial-bound args so
        the worker can rebuild the same namespace connection::

            def open_via_namespace(
                impl: str, properties: dict[str, str], table_name: str,
            ):
                return lancedb.connect_namespace(impl, properties).open_table(
                    table_name,
                )

            factory = functools.partial(
                open_via_namespace,
                "dir",
                {"root": "/data/lance_db"},
            )

        LanceDB Enterprise, reading credentials from env vars at worker startup
        so secrets aren't pickled into the dataset::

            import os, lancedb

            def open_remote_table(table_name: str):
                db = lancedb.connect(
                    "db://my-database",
                    api_key=os.environ["LANCEDB_API_KEY"],
                    region=os.environ.get("LANCEDB_REGION", "us-east-1"),
                )
                return db.open_table(table_name)

            permutation = Permutation.identity(
                open_remote_table("training")
            ).with_connection_factory(open_remote_table)
        """
        assert connection_factory is not None, "connection_factory is required"
        new = copy.copy(self)
        new.connection_factory = connection_factory
        return new

    @classmethod
    def identity(cls, table: Table) -> "Permutation":
        """
        Reads the table's selected version in storage order.

        The permutation pins that version at construction and keeps it across
        table writes and worker restarts. Reads raise
        [SnapshotVerificationError][lancedb.exceptions.SnapshotVerificationError]
        if the table is found to have been dropped and created again since. If a
        namespace runs the queries (``QueryTable`` pushdown) and a branch was
        deleted and recreated, they raise a ``RuntimeError`` instead.
        """
        return Permutation.from_tables(table, None, None)

    @classmethod
    def from_tables(
        cls,
        base_table: Table,
        permutation_table: Optional[Table] = None,
        split: Optional[Union[str, int]] = None,
        *,
        strict_snapshot: bool = False,
    ) -> "Permutation":
        """
        Creates a permutation from the given base table and permutation table.

        A permutation table identifies which rows, and in what order, the data should
        be read from the base table.  For more details see the [PermutationBuilder]
        class.

        If no permutation table is provided, then the identity permutation will be
        created. It reads all rows in the base table's selected version in storage
        order and pins that version at construction.

        The split parameter identifies which split to use.  If no split is provided
        then the first split will be used.

        Reads use the version of the base table that the permutation was built for,
        and raise
        [SnapshotVerificationError][lancedb.exceptions.SnapshotVerificationError]
        if the table is found to have been dropped and created again, or to be
        stored at a different location.  By default, a server that does not report
        which snapshot it read, for example during a rolling upgrade, is trusted to
        have read that version.  With ``strict_snapshot=True``, that is an error
        too, and so is a permutation table that does not record the snapshot, such
        as one built by an earlier release or from a table in memory, or that was
        built from a table opened directly and is read through a server, or the
        other way round.  The setting is kept when the
        permutation is pickled, so DataLoader workers use it too.  It requires a
        permutation table.
        """
        assert base_table is not None, "base_table is required"
        persisted_plan = permutation_table is not None and _is_persisted_plan(
            permutation_table
        )
        if persisted_plan:
            # Pin before reading metadata or constructing the reader. The caller's
            # handle may keep tracking latest, but the live reader and pickle must
            # share one immutable plan snapshot.
            permutation_table = permutation_table._pin_current_snapshot()
        plan_metadata = None if permutation_table is not None else {}
        if permutation_table is not None and (isinstance(split, str) or persisted_plan):
            plan_metadata = dict(permutation_table.schema.metadata or {})
        if split is not None:
            if permutation_table is None:
                raise ValueError(
                    f"Cannot create a permutation on split `{split}`"
                    " because no permutation table is provided"
                )
            if isinstance(split, str):
                raw = (plan_metadata or {}).get(b"split_names")
                split_names = raw.decode("utf-8") if raw is not None else None
                if split_names is None:
                    raise ValueError(
                        f"Cannot create a permutation on split `{split}`"
                        " because no split names are defined in the permutation table"
                    )
                split_names = json.loads(split_names)
                try:
                    split = split_names.index(split)
                except ValueError:
                    raise ValueError(
                        f"Cannot create a permutation on split `{split}`"
                        f" because split `{split}` is not defined in the "
                        "permutation table"
                    )
            else:
                try:
                    split = operator.index(split)
                except TypeError:
                    raise TypeError(f"Invalid split: {split}") from None
        else:
            split = 0

        plan_version = None
        plan_branch = None
        if persisted_plan:
            # Pin the pickled plan to the snapshot this object was created from,
            # not what the destination name points at after an overwrite.
            plan_version = permutation_table.version
            plan_branch = permutation_table.current_branch()

        if permutation_table is None:
            base_table = base_table._pin_current_snapshot()
        _ensure_tables_open(base_table, permutation_table)

        async def do_from_tables():
            reader = await PermutationReader.from_tables(
                base_table,
                permutation_table,
                split,
                strict_snapshot=strict_snapshot,
            )
            schema = await reader.output_schema(None)
            initial_selection = {name: name for name in schema.names}
            return cls(
                base_table,
                permutation_table,
                split,
                initial_selection,
                DEFAULT_BATCH_SIZE,
                Transforms.arrow2python,
                _reader=reader,
                _plan_metadata=plan_metadata,
                _plan_version=plan_version,
                _plan_branch=plan_branch,
                _strict_snapshot=strict_snapshot,
                _base_snapshot=await reader._identity_snapshot(),
            )

        return LOOP.run(do_from_tables())

    def __getstate__(self) -> dict[str, Any]:
        """Build a picklable state dict for this permutation.

        The base table is captured either via a user-supplied
        ``connection_factory`` (see [with_connection_factory]) or, as a
        fallback, by the table's own picklable reopen state. A permutation
        table in memory is captured as a pyarrow Table (which pickles via Arrow
        IPC natively). A persisted plan is reopened by reference and pinned to
        the plan snapshot this object was built from. The reader is dropped
        from the wire format and rebuilt lazily on first use.
        """
        base_table_state = (
            None
            if self.connection_factory is not None
            else _table_to_pickle_state(
                self.base_table,
                permutation_table=self.permutation_table,
                preserve_memory_row_ids=True,
            )
        )
        base_is_memory = (
            base_table_state is not None and base_table_state["kind"] == "memory"
        )

        permutation_data: Optional[pa.Table] = None
        permutation_table_state: Optional[dict[str, Any]] = None
        if (
            self.permutation_table is not None
            and _is_persisted_plan(self.permutation_table)
            and not base_is_memory
        ):
            plan_state = _table_to_pickle_state(self.permutation_table)
            # Keep the plan's own branch/version coordinate. A later overwrite
            # of the destination must not change what this pickle reads.
            table_state = plan_state["state"]
            if self._plan_version is not None:
                table_state["checkout_version"] = self._plan_version
                # None is the main branch. Restore it explicitly because the
                # live handle may have moved to another branch since capture.
                table_state["branch"] = self._plan_branch
            permutation_table_state = plan_state
        elif self.permutation_table is not None:
            permutation_data = self.permutation_table.to_arrow()

        base_snapshot = self._base_snapshot
        if self.reader is not None and self._pid == os.getpid():
            # A reader that was built on first use identified the snapshot then.
            async def do_identity_snapshot():
                return await self.reader._identity_snapshot()

            base_snapshot = LOOP.run(do_identity_snapshot())

        common = {
            "base_table_name": self.base_table.name,
            "split": self.split,
            "selection": self.selection,
            "batch_size": self.batch_size,
            "transform_fn": self.transform_fn,
            "explicit_transform": self._explicit_transform,
            "offset": self.offset,
            "limit": self.limit,
            "connection_factory": self.connection_factory,
            "strict_snapshot": self._strict_snapshot,
            "base_snapshot": base_snapshot,
            "shared_rows": self._shared_rows,
        }
        if permutation_table_state is not None:
            common["permutation_table_state"] = permutation_table_state
        else:
            common["permutation_data"] = permutation_data
        if base_table_state is not None:
            common["base_table_state"] = base_table_state
        elif self.permutation_table is None:
            # The factory reopens by name, so its state needs the identity pin.
            version = self.base_table._checkout_version
            if version is not None:
                common["identity_snapshot"] = (
                    self.base_table.current_branch(),
                    version,
                )
        return common

    def __setstate__(self, state: dict[str, Any]) -> None:
        from . import connect

        connection_factory = state["connection_factory"]
        rebuilt_base = False
        if connection_factory is not None:
            base_table = connection_factory(state["base_table_name"])
            if (snapshot := state.get("identity_snapshot")) is not None:
                branch, version = snapshot
                base_table = base_table.branches.checkout(branch or "main", version)
        elif "base_table_state" in state:
            base_state = state["base_table_state"]
            rebuilt_base = base_state["kind"] == "memory"
            base_table = _table_from_pickle_state(base_state)
        elif "base_table_data" in state:
            rebuilt_base = True
            # In-memory base table inlined into the pickle; rebuild the same
            # way we rebuild the in-memory permutation table.
            mem_db = connect("memory://")
            base_table = mem_db.create_table(
                state["base_table_name"], state["base_table_data"]
            )
        else:
            base_db = connect(
                state["base_table_uri"],
                storage_options=state["base_table_storage_options"],
            )
            base_table = base_db.open_table(
                state["base_table_name"],
                namespace_path=state["base_table_namespace"] or None,
            )

        permutation_table: Optional[Table] = None
        plan_metadata: dict[bytes, bytes] = {}
        plan_version = None
        plan_branch = None
        if "permutation_table_state" in state:
            plan_state = state["permutation_table_state"]
            permutation_table = _table_from_pickle_state(plan_state)
            nested_state = plan_state.get("state", {})
            plan_version = nested_state.get("checkout_version")
            plan_branch = nested_state.get("branch")
            plan_metadata = dict(permutation_table.schema.metadata or {})
        else:
            permutation_data = state.get("permutation_data")
            if permutation_data is not None:
                if rebuilt_base:
                    # The base table was materialized from Arrow, so it is a fresh
                    # dataset and the recorded pin cannot resolve on it.
                    permutation_data = _rebase_plan(permutation_data, base_table)
                mem_db = connect("memory://")
                permutation_table = mem_db.create_table("permutation", permutation_data)
                plan_metadata = dict(permutation_table.schema.metadata or {})

        self.base_table = base_table
        self.permutation_table = permutation_table
        self._plan_metadata = plan_metadata
        self._plan_version = plan_version
        self._plan_branch = plan_branch
        # Absent from pickles written by earlier releases.
        self._strict_snapshot = state.get("strict_snapshot", False)
        self._base_snapshot = state.get("base_snapshot")
        self.split = state["split"]
        self.selection = state["selection"]
        self.batch_size = state["batch_size"]
        self.transform_fn = state["transform_fn"]
        # Pickles written before this flag existed still carry their transform.
        # Anything but the default must have been set explicitly.
        self._explicit_transform = state.get(
            "explicit_transform", self.transform_fn is not Transforms.arrow2python
        )
        self.offset = state["offset"]
        self.limit = state["limit"]
        self.connection_factory = connection_factory
        self._shared_rows = state.get("shared_rows", False)
        self.reader = None
        self._pid = None

    def __copy__(self) -> "Permutation":
        """Return a shallow copy without going through the pickle path.

        The ``with_*`` builders use ``copy.copy`` to derive a new permutation.
        The default copy protocol would use ``__getstate__``/``__setstate__``,
        which materializes the permutation table with ``to_arrow()`` (not
        supported for remote tables) and rebuilds the base table and reader.
        A shallow copy instead keeps the existing table handles and reader;
        the caller replaces only the attribute it is changing.
        """
        new = self.__class__.__new__(self.__class__)
        new.__dict__ = self.__dict__.copy()
        return new

    def _loaded_plan_metadata(self) -> dict[bytes, bytes]:
        if self._plan_metadata is None:
            self._plan_metadata = (
                dict(self.permutation_table.schema.metadata or {})
                if self.permutation_table is not None
                else {}
            )
        return self._plan_metadata

    @property
    def base_version(self) -> Optional[int]:
        """The base table version recorded in the plan, or ``None`` for legacy plans.

        This value comes from the plan's schema metadata, so reading it does not
        query the base table. Version numbers are per-branch; see
        [base_branch][lancedb.permutation.Permutation.base_branch].
        """
        raw = self._loaded_plan_metadata().get(b"base_version")
        if raw is None:
            return None
        try:
            return int(raw)
        except ValueError as error:
            raise ValueError(
                f"Permutation table has an unreadable base_version of {raw!r}"
            ) from error

    @property
    def base_branch(self) -> Optional[str]:
        """The base table branch recorded in the plan, or ``None`` for main.

        Legacy plans recorded no branch and therefore also return ``None``.
        """
        raw = self._loaded_plan_metadata().get(b"base_branch")
        if raw is None:
            return None
        return raw.decode("utf-8")

    def _ensure_open(self) -> None:
        pid = os.getpid()
        if self.reader is not None and getattr(self, "_pid", None) == pid:
            return
        # The reader owns Rust-side table handles. Rebuild it after unpickle or
        # fork even though the Python table wrappers reopen themselves.
        _ensure_tables_open(self.base_table, self.permutation_table)
        if self.permutation_table is None and self.base_table._checkout_version is None:
            # Older pickles and rebuilt in-memory tables may have no version pin.
            self.base_table = self.base_table._pin_current_snapshot()
        self.reader = LOOP.run(self._build_reader())
        self._pid = pid

    @property
    def schema(self) -> pa.Schema:
        self._ensure_open()

        async def do_output_schema():
            return await self.reader.output_schema(self.selection)

        return LOOP.run(do_output_schema())

    @property
    def num_columns(self) -> int:
        """
        The number of columns in the permutation
        """
        return len(self.schema)

    @property
    def num_rows(self) -> int:
        """
        The number of rows, or windows, in the permutation
        """
        self._ensure_open()
        return self.reader.count_rows()

    @property
    def column_names(self) -> list[str]:
        """
        The names of the columns in the permutation
        """
        return self.schema.names

    @property
    def shape(self) -> tuple[int, int]:
        """
        The shape of the permutation

        This will return self.num_rows, self.num_columns
        """
        return self.num_rows, self.num_columns

    def __len__(self) -> int:
        """
        The number of rows, or windows, in the permutation

        This is an alias for [num_rows][lancedb.permutation.Permutation.num_rows]
        """
        return self.num_rows

    def unique(self, _column: str) -> list[Any]:
        """
        Get the unique values in the given column
        """
        raise Exception("unique is not yet implemented")

    def flatten(self) -> "Permutation":
        """
        Flatten the permutation

        Each column with a struct type will be flattened into multiple columns.

        This flattening operation happens at read time as a post-processing step
        so this call is cheap and no data is copied or modified in the underlying
        dataset.
        """
        raise Exception("flatten is not yet implemented")

    def remove_columns(self, columns: list[str]) -> "Permutation":
        """
        Remove the given columns from the permutation

        Note: this does not actually modify the underlying dataset.  It only changes
        which columns are visible from this permutation.  Also, this does not introduce
        a post-processing step.  Instead, we simply do not read those columns in the
        first place.

        If any of the provided columns does not exist in the current permutation then it
        will be ignored (no error is raised for missing columns)

        Returns a new permutation with the given columns removed.  This does not modify
        self.
        """
        assert columns is not None, "columns is required"
        if isinstance(columns, (str, bytes, bytearray)):
            raise TypeError("columns must be a sequence of column names")

        removed_names = set(columns)
        new_selection = {
            name: value
            for name, value in self.selection.items()
            if name not in removed_names
        }

        if len(new_selection) == 0:
            raise ValueError("Cannot remove all columns")

        return self._with_selection(new_selection)

    def rename_column(self, old_name: str, new_name: str) -> "Permutation":
        """
        Rename a column in the permutation

        If there is no column named old_name then an error will be raised
        If there is already a column named new_name then an error will be raised

        Note: this does not actually modify the underlying dataset.  It only changes
        the name of the column that is visible from this permutation.  This is a
        post-processing step but done at the batch level and so it is very cheap.
        No data will be copied.
        """
        assert old_name is not None, "old_name is required"
        assert new_name is not None, "new_name is required"
        if old_name not in self.selection:
            raise ValueError(
                f"Cannot rename column `{old_name}` because it does not exist"
            )
        if new_name in self.selection:
            raise ValueError(
                f"Cannot rename column `{old_name}` to `{new_name}` because a column "
                "with that name already exists"
            )
        # Rebuild the mapping so the renamed column keeps its position
        new_selection = {
            (new_name if name == old_name else name): value
            for name, value in self.selection.items()
        }
        return self._with_selection(new_selection)

    def rename_columns(self, column_map: dict[str, str]) -> "Permutation":
        """
        Rename the given columns in the permutation

        If any of the columns do not exist then an error will be raised
        If any of the new names already exist then an error will be raised, unless
        that name is itself renamed by the same call

        The map is applied as one rename, so a name freed by the same call can be
        reused: ``rename_columns({"a": "b", "b": "c"})`` yields ``b`` and ``c``
        rather than failing because ``b`` still exists part-way through.

        Every key must name a column that exists in the input selection. A name
        created by another entry in the same map is not a valid source:
        ``rename_columns({"a": "x", "x": "y"})`` raises when ``x`` is absent from
        the input. Use successive ``rename_column`` calls for ordered renames:
        ``rename_column("a", "x")`` then ``rename_column("x", "y")``.

        An empty map returns this permutation unchanged.

        Note: this does not actually modify the underlying dataset.  It only changes
        the name of the column that is visible from this permutation.  This is a
        post-processing step but done at the batch level and so it is very cheap.
        No data will be copied.
        """
        assert column_map is not None, "column_map is required"
        if not column_map:
            # Rebuilding the selection would copy the permutation and drop the
            # version it is pinned to, so a map that renames nothing is a no-op.
            return self

        new_selection = {}
        occupied = {name for name in self.selection if name not in column_map}
        for old_name, new_name in column_map.items():
            if old_name is None or new_name is None:
                raise ValueError("Cannot rename a column to or from `None`")
            if old_name not in self.selection:
                raise ValueError(
                    f"Cannot rename column `{old_name}` because it does not exist"
                )
            if new_name in occupied:
                raise ValueError(
                    f"Cannot rename column `{old_name}` to `{new_name}` because a "
                    "column with that name already exists"
                )
            occupied.add(new_name)

        for name, value in self.selection.items():
            new_selection[column_map.get(name, name)] = value
        return self._with_selection(new_selection)

    def select_columns(self, columns: list[str] | dict[str, str]) -> "Permutation":
        """
        Select the given columns from the permutation

        A list selects names from the current output, including renamed or
        computed columns. A path such as ``meta.a`` selects a field inside a
        struct column and keeps the path as its name. After that,
        ``meta.a.b`` selects a field inside ``meta.a``. A dictionary replaces the
        projection and maps output names to SQL expressions over the base table.
        The reader evaluates the expressions before applying the Python transform
        or output format.

        For example, ``perm.select_columns({"total": "price * quantity"})``
        reads the calculated sales total.
        """
        assert columns is not None, "columns is required"
        if isinstance(columns, (str, bytes, bytearray)):
            raise TypeError("columns must be a sequence of column names or a dict")
        if len(columns) == 0:
            raise ValueError("Must select at least one column")
        if isinstance(columns, dict):
            return self._with_selection(columns.copy())

        new_selection = {}
        schema = None
        for name in columns:
            value = self.selection.get(name, None)
            if value is None:
                if name == "_rowid":
                    # _rowid is a system column not in the default schema
                    # but can be explicitly selected
                    value = "_rowid"
                else:
                    if schema is None:
                        schema = self.schema
                        stored_names = self._stored_names()
                    value = self._field_path_sql(name, schema, stored_names)
                if value is None:
                    raise ValueError(
                        f"Cannot select column `{name}` because it does not exist"
                    )
            new_selection[name] = value
        return self._with_selection(new_selection)

    def _stored_names(self) -> list[str]:
        """The column names of the base table"""

        async def do_output_schema():
            return await self.reader.output_schema(None)

        return LOOP.run(do_output_schema()).names

    def _field_path_sql(
        self, path: str, schema: pa.Schema, stored_names: list[str]
    ) -> Optional[str]:
        """
        SQL that reads a field path such as ``meta.a`` from the current output, whose
        schema is `schema`, or None if the output has no such field
        """
        try:
            parts = _parse_field_path(path)
        except ValueError:
            return None
        windowed = self.permutation_table is not None and _is_window_plan(
            self.permutation_table.schema
        )

        def has_fields(column: str, fields: list[str]) -> bool:
            data_type = schema.field(column).type
            if windowed and pa.types.is_fixed_size_list(data_type):
                # A window holds a list of rows, but the SQL runs on each row
                data_type = data_type.value_type
            for field in fields:
                if not pa.types.is_struct(data_type):
                    return False
                index = data_type.get_field_index(field)
                if index < 0:
                    return False
                data_type = data_type.field(index).type
            return True

        def path_length(name: str) -> int:
            """The number of parts of `path` that the output column `name` covers,
            if its name is a path too, such as `meta.a`"""
            if not path.startswith(f"{name}."):
                return 0
            try:
                head = _parse_field_path(name)
            except ValueError:
                return 0
            return len(head) if len(head) > 1 and parts[: len(head)] == head else 0

        column, fields = parts[0], parts[1:]
        if column not in self.selection or not has_fields(column, fields):
            column = max(self.selection, key=path_length, default="")
            covered = path_length(column)
            fields = parts[covered:]
            if not covered or not has_fields(column, fields):
                return None

        def quote(name: str) -> str:
            return "`" + name.replace("`", "``") + "`"

        source = self.selection[column]
        # The reader takes the literal name of a stored column before trying SQL, so
        # `meta-data` is that column here too and not a subtraction
        if source.lower() in (name.lower() for name in stored_names):
            source = quote(source)
        else:
            source = f"({source})"
        return ".".join([source, *map(quote, fields)])

    def __iter__(self) -> Iterator[dict[str, Any]]:
        """
        Iterate over the permutation
        """
        return self.iter(self.batch_size, skip_last_batch=True)

    def iter(
        self, batch_size: int, skip_last_batch: bool = False
    ) -> Iterator[dict[str, Any]]:
        """
        Iterate over the permutation in batches

        `batch_size` must be an integer from 1 through `2**32 - 1`.
        Python and NumPy booleans raise `TypeError`.

        Every batch except the last one has exactly batch_size rows. If
        skip_last_batch is True, the last batch will be skipped if it has fewer
        than batch_size rows.
        """
        batch_size = _validate_count(
            batch_size, "batch_size", minimum=1, maximum=2**32 - 1
        )
        self._ensure_open()

        if self._shared_rows:
            stop = len(self)
            if skip_last_batch:
                stop -= stop % batch_size
            for start in range(0, stop, batch_size):
                yield self.take_offsets(
                    list(range(start, min(start + batch_size, stop)))
                )
            return

        async def get_iter():
            return await self.reader.read(self.selection, batch_size=batch_size)

        async_iter = LOOP.run(get_iter())

        async def get_next():
            return await async_iter.__anext__()

        def reader_batches():
            try:
                while True:
                    yield LOOP.run(get_next())
            except StopAsyncIteration:
                return

        for batch in _rebatch(reader_batches(), batch_size, skip_last_batch):
            yield self.transform_fn(batch)

    def with_format(
        self,
        format: Literal[
            "numpy",
            "python",
            "python_col",
            "pandas",
            "arrow",
            "torch",
            "torch_dict",
            "torch_row",
            "torch_col",
            "polars",
        ],
    ) -> "Permutation":
        """
        Set the format for batches

        If this method is not called, the "python" format will be used.

        The format can be one of:
        - "numpy" - a single NumPy ndarray built with
          ``batch.to_pandas().to_numpy()``. This conversion may copy data and
          may promote mixed numeric columns to a common numeric dtype, for
          example int64 and float32 to float64. Nested or incompatible columns
          produce an object array.
        - "python" - the batch will be a list of dicts (one per row)
        - "python_col" - the batch will be a dict of lists (one entry per column)
        - "pandas" - the batch will be a pandas DataFrame
        - "arrow" - the batch will be a pyarrow RecordBatch
        - "torch" - a list of per-row dicts mapping column names to tensors with
          shape ``(*S)``. The default DataLoader collate stacks these into a
          dict of ``(B, *S)`` tensors.
        - "torch_dict" - a dict mapping each column name to one tensor with
          shape ``(B, *S)``. Columns may have different sample shapes ``S``.
          Use an identity collate to consume the batch directly. Tensors share
          Arrow storage where the layout allows.
        - "torch_row" - a list of per-row tensors with shape ``(C, *S)``. All
          columns must have the same sample shape ``S``. A single scalar column
          produces ``(1,)`` tensors. Numeric dtypes are combined with
          ``torch.promote_types``.
        - "torch_col" - one tensor with shape ``(C, B, *S)``. All columns must
          have the same sample shape ``S``. For one column this is an
          ``unsqueeze(0)`` view of the column tensor.
        - "polars" - the batch will be a polars DataFrame

        For torch formats, ``S`` is the shape of one sample. Scalar columns have
        ``S = ()``. A fixed-size-list column of width ``D`` contributes a
        dimension ``D``, and nested fixed-size lists contribute one dimension
        per level. Fixed-shape tensors use their logical shape, including any
        axis permutation. "torch_dict", "torch", and "torch_col" reject nulls;
        use the "python" or "arrow" format for nullable columns. "torch_row"
        preserves the previous NaN behavior for nullable scalar integer and
        floating columns, but rejects nulls in nested fixed-size-list and tensor
        columns. If a null integer would promote the row to float64 and lose
        precision in a scalar integer column, use "arrow" for exact values.

        PyTorch versions before 2.3 use the corresponding signed integer dtype
        for uint16, uint32, or uint64 tensors when every value fits. Larger
        values require PyTorch 2.3 or newer.

        ``lance.bfloat16`` values become ``torch.bfloat16`` tensors when the
        leaf field is ``fixed_size_binary[2]`` and carries the
        ``ARROW:extension:name`` metadata value ``lance.bfloat16``. Unmarked
        binary columns are rejected.

        Conversion may or may not involve a data copy. Lance uses Arrow
        internally and can zero-copy to the arrow and polars formats.
        "torch_dict", "torch", and a single-column "torch_col" produce
        numeric and fixed-size-list tensors without copying where the Arrow
        layout allows. Multi-column "torch_col" and "torch_row" stack columns
        and therefore copy. Conversion to numpy and/or pandas can copy even
        homogeneous numeric columns. Conversion of strings, lists, and structs
        will require creating Python objects and this is not zero-copy.

        For custom formatting, use
        [with_transform][lancedb.permutation.Permutation.with_transform] which
        overrides this method.

        A format cannot be combined with
        [map][lancedb.permutation.Permutation.map], which always yields a list
        of dicts.  Doing so raises a ValueError.
        """
        assert format is not None, "format is required"
        # Checked before with_transform does, so that a format with an optional
        # dependency cannot fail on its import first
        if isinstance(self.transform_fn, _MapTransform):
            raise ValueError(_MAP_FORMAT_ERROR)
        if format == "python":
            return self.with_transform(Transforms.arrow2python)
        if format == "python_col":
            return self.with_transform(Transforms.arrow2pythoncol)
        elif format == "numpy":
            return self.with_transform(Transforms.arrow2numpy)
        elif format == "pandas":
            return self.with_transform(Transforms.arrow2pandas)
        elif format == "arrow":
            return self.with_transform(Transforms.arrow2arrow)
        elif format == "torch":
            return self.with_transform(batch_to_tensor_dict)
        elif format == "torch_dict":
            return self.with_transform(batch_to_tensor_columns)
        elif format == "torch_row":
            return self.with_transform(batch_to_tensor_rows)
        elif format == "torch_col":
            return self.with_transform(batch_to_tensor)
        elif format == "polars":
            return self.with_transform(Transforms.arrow2polars())
        else:
            raise ValueError(f"Invalid format: {format}")

    def with_transform(self, transform: Callable[pa.RecordBatch, Any]) -> "Permutation":
        """
        Set a custom transform for the permutation

        The transform is a callable that will be invoked with each record batch.  The
        return value will be used as the batch for iteration.

        To evaluate SQL expressions before the callback, pass a dictionary to
        [select_columns][lancedb.permutation.Permutation.select_columns].

        Note: transforms are not invoked in parallel.  This method is not a good place
        for expensive operations such as image decoding.

        For a higher-level API that works with Python dicts, see
        [map][lancedb.permutation.Permutation.map].  A transform cannot be combined
        with ``map``.  Doing so raises a ValueError.
        """
        assert transform is not None, "transform is required"
        if isinstance(self.transform_fn, _MapTransform):
            raise ValueError(_MAP_FORMAT_ERROR)
        new = copy.copy(self)
        new.transform_fn = transform
        new._explicit_transform = True
        return new

    def map(
        self,
        fn: Callable[[dict[str, Any]], dict[str, Any]],
        *,
        batched: bool = False,
    ) -> "Permutation":
        """
        Apply a function to the rows of the permutation

        This is a dict-based alternative to
        [with_transform][lancedb.permutation.Permutation.with_transform], loosely
        modeled after the huggingface ``Dataset.map``.  It is lazy: ``fn`` is not
        called until data is read.

        Calls to ``map`` can be chained.  The callbacks run in order and the dict
        returned by a callback replaces the row entirely, so the next callback only
        sees what the previous one returned.  Unlike the huggingface method, the
        returned dict is not merged into the row: return every column to keep.

        A mapped permutation always yields a list of dicts (one per row) for each
        batch, which is the same shape as the default "python" format.  An integer
        index unwraps that list and returns the one dict.  ``take_offsets`` and
        ``__getitems__`` still return the list.  ``batched`` only controls what
        ``fn`` receives.  Rows keep their position, so a callback cannot add, drop,
        or reorder rows.

        Since ``map`` decides the output format it cannot be combined with
        [with_format][lancedb.permutation.Permutation.with_format] or
        [with_transform][lancedb.permutation.Permutation.with_transform].  Calling
        one after the other, in either order, raises a ValueError.  Convert the
        mapped rows to tensors in the DataLoader ``collate_fn`` instead.

        [select_columns][lancedb.permutation.Permutation.select_columns],
        [remove_columns][lancedb.permutation.Permutation.remove_columns],
        [rename_column][lancedb.permutation.Permutation.rename_column] and
        [schema][lancedb.permutation.Permutation.schema] describe the columns read
        from the base table, which are the input of the first callback.  They do
        not describe the output of ``map``, whether they are used before or after it.

        Parameters
        ----------
        fn: Callable
            The function to apply.  It receives and returns a single row as a dict
            mapping column names to values.  If ``batched`` is True it instead
            receives and returns a whole batch as a dict mapping column names to
            lists of values, and every returned column must have one value per
            input row.

            DataLoader workers started with ``spawn`` or ``forkserver`` receive a
            pickled copy of the permutation, so ``fn`` must then be picklable.
            Use a top-level function; lambdas and local functions do not pickle.
        batched: bool, default False
            Whether ``fn`` is called once per batch instead of once per row.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory:///")
        >>> tbl = db.create_table("tbl", data=[{"x": x} for x in range(3)])
        >>> def add_y(row):
        ...     return {**row, "y": row["x"] * 2}
        >>> def add_z(batch):
        ...     return {**batch, "z": [x + y for x, y in zip(batch["x"], batch["y"])]}
        >>> permutation = Permutation.identity(tbl).map(add_y).map(add_z, batched=True)
        >>> permutation.take_offsets([0, 1])
        [{'x': 0, 'y': 0, 'z': 0}, {'x': 1, 'y': 2, 'z': 3}]

        With a PyTorch DataLoader, a ``collate_fn`` turns the mapped rows of each
        batch into tensors::

            import torch

            def collate(rows):
                return {
                    "x": torch.tensor([row["x"] for row in rows]),
                    "z": torch.tensor([row["z"] for row in rows]),
                }

            dataloader = torch.utils.data.DataLoader(
                permutation, batch_size=32, shuffle=True, collate_fn=collate
            )
        """
        if not callable(fn):
            raise TypeError("fn must be callable")
        if self._explicit_transform:
            raise ValueError(_MAP_FORMAT_ERROR)

        steps = ((fn, batched),)
        if isinstance(self.transform_fn, _MapTransform):
            steps = self.transform_fn.steps + steps
        new = copy.copy(self)
        new.transform_fn = _MapTransform(steps)
        return new

    def take_offsets(self, offsets: list[int]) -> Any:
        """
        Take rows from the permutation by offset

        The returned value is passed through the permutation's current transform,
        so `with_format`, `with_transform`, and `map` affect this method in the
        same way they affect iteration. Offsets are positions in the current
        permutation, including any `with_skip` or `with_take` window, for both an
        identity permutation and one backed by a permutation table. An offset
        outside that window raises an error. The batch is returned as-is,
        including a one-element list. For a single row, use
        [__getitem__][lancedb.permutation.Permutation.__getitem__].

        After [with_shared_rows][lancedb.permutation.Permutation.with_shared_rows],
        this returns a [WindowBatch][lancedb.permutation.WindowBatch] that holds the
        transformed rows.
        """
        self._ensure_open()

        if self._shared_rows:

            async def do_take_window_rows():
                return await self.reader.take_window_rows(
                    offsets, selection=self.selection
                )

            rows, windows = LOOP.run(do_take_window_rows())
            # Only offsets give columns windows of their own.
            same_windows = "window_start" in self.permutation_table.schema.names
            batch = WindowBatch._from_arrow(rows, windows, same_windows)
            return batch._with_rows(self.transform_fn(rows))

        async def do_take_offsets():
            return await self.reader.take_offsets(offsets, selection=self.selection)

        batch = LOOP.run(do_take_offsets())
        return self.transform_fn(batch)

    def take_range(self, start: int, length: int) -> Any:
        """Read `length` consecutive rows from an identity permutation.

        `start` is a zero-based offset among the live rows of the current
        permutation, including any `with_skip` and `with_take` bounds. Rows are
        returned in storage order. The selected columns, output format, and
        transforms apply to the batch as they do for `take_offsets`.

        A zero-length span returns an empty batch through the current
        transform. `start` may equal the length of the permutation for an
        empty span. Negative values, spans outside the current permutation,
        and calls on a permutation backed by a plan raise an error.

        The read uses the version pinned when the permutation was created.
        Call `checkout(version)` on the table before construction to select a
        specific retained version.

        Examples
        --------
        ```python
        table.checkout(version)
        permutation = (
            Permutation.identity(table).select_columns(["frame"]).with_format("arrow")
        )
        batch = permutation.take_range(start=0, length=4096)
        ```
        """
        start, length = operator.index(start), operator.index(length)
        if start < 0 or length < 0:
            raise ValueError("start and length must be nonnegative")
        self._ensure_open()

        async def do_take_range():
            return await self.reader.take_range(start, length, selection=self.selection)

        batch = LOOP.run(do_take_range())
        return self.transform_fn(batch)

    def __getitem__(self, index: int) -> Any:
        """
        Return the row at `index`.

        `index` follows Python sequence indexing. `0` is the first row and a
        negative value counts from the end. An index past either end raises
        `IndexError`. A non-integer, such as a slice or a list, raises
        `TypeError`.

        The row is read with
        [take_offsets][lancedb.permutation.Permutation.take_offsets] and passed
        through the current transform
        ([with_format][lancedb.permutation.Permutation.with_format],
        [with_transform][lancedb.permutation.Permutation.with_transform], or
        [map][lancedb.permutation.Permutation.map]).

        A transform that returns a `list` is treated as one item per row, and
        this method returns that single item. The default `"python"` format and
        [map][lancedb.permutation.Permutation.map] therefore return one `dict`.
        `"torch"` returns one per-row dict of tensors and `"torch_row"` returns
        one tensor. If the list length is not one, the list is returned
        unchanged. That keeps a custom transform which does not emit one value
        per row intact.

        Every other return type is returned as the transform produced it, for
        the one requested row. `"arrow"` stays a one-row RecordBatch.
        `"pandas"` and `"polars"` stay one-row frames. `"numpy"` stays a
        one-row ndarray. `"python_col"`, `"torch_dict"`, and `"torch_col"`
        stay a dict or tensor covering that single row.

        After [with_shared_rows][lancedb.permutation.Permutation.with_shared_rows],
        this returns a [WindowBatch][lancedb.permutation.WindowBatch] of one window
        for every transform.

        [__getitems__][lancedb.permutation.Permutation.__getitems__] and
        `take_offsets` still return the transformed batch. A list-producing
        transform stays a list there, including when only one offset is
        requested, and negative offsets are not accepted.
        """
        resolved = operator.index(index)
        length = len(self)
        if resolved < 0:
            resolved += length
        if resolved < 0 or resolved >= length:
            raise IndexError(f"permutation index {index} is out of range")

        result = self.take_offsets([resolved])
        if isinstance(result, list) and len(result) == 1:
            return result[0]
        return result

    def __getitems__(self, indices: list[int]) -> Any:
        """
        Return rows for `indices` as one transformed batch.

        Unlike [__getitem__][lancedb.permutation.Permutation.__getitem__], this
        does not unwrap a one-element list into a single row.
        """
        return self.take_offsets(indices)

    @deprecated(details="Use with_skip instead")
    def skip(self, skip: int) -> "Permutation":
        """
        Skip the first `skip` rows of the permutation

        Note: this method returns a new permutation and does not modify `self`
        It is provided for compatibility with the huggingface Dataset API.

        Use [with_skip][lancedb.permutation.Permutation.with_skip] instead to
        avoid confusion.
        """
        return self.with_skip(skip)

    def with_skip(self, skip: int | None) -> "Permutation":
        """Skip the first `skip` rows, or windows, of the permutation.

        `skip` must be an integer from 0 through `2**64 - 1` or `None` to clear
        the skip. Python and NumPy booleans raise `TypeError`.
        """
        if skip is not None:
            skip = _validate_count(skip, "skip", minimum=0, maximum=2**64 - 1)
        self._ensure_open()
        new = copy.copy(self)
        new.offset = skip
        new.reader = LOOP.run(new._build_reader())
        new._pid = os.getpid()
        return new

    @deprecated(details="Use with_take instead")
    def take(self, limit: int) -> "Permutation":
        """
        Limit the permutation to `limit` rows (following any `skip`)

        Note: this method returns a new permutation and does not modify `self`
        It is provided for compatibility with the huggingface Dataset API.

        Use [with_take][lancedb.permutation.Permutation.with_take] instead to
        avoid confusion.
        """
        return self.with_take(limit)

    def with_take(self, limit: int | None) -> "Permutation":
        """Limit the permutation to `limit` rows, or windows, after any skip.

        `limit` must be an integer from 0 through `2**64 - 1` or `None` to clear
        the limit. Python and NumPy booleans raise `TypeError`.
        """
        if limit is not None:
            limit = _validate_count(limit, "limit", minimum=0, maximum=2**64 - 1)
        self._ensure_open()
        new = copy.copy(self)
        new.limit = limit
        new.reader = LOOP.run(new._build_reader())
        new._pid = os.getpid()
        return new

    @deprecated(details="Use with_repeat instead")
    def repeat(self, times: int) -> "Permutation":
        """
        Repeat the permutation `times` times

        Note: this method returns a new permutation and does not modify `self`
        It is provided for compatibility with the huggingface Dataset API.

        Use [with_repeat][lancedb.permutation.Permutation.with_repeat] instead
        to avoid confusion.
        """
        return self.with_repeat(times)

    def with_repeat(self, times: int) -> "Permutation":
        """
        Repeat the permutation `times` times
        """
        raise Exception("with_repeat is not yet implemented")


class SourceSample(NamedTuple):
    """
    One sample read by a [MultiSource][lancedb.permutation.MultiSource].

    Attributes
    ----------
    source: str
        The name of the source the sample came from.
    index: int
        The sample's index in that source.
    data: Any
        The sample, in the format of the source's permutation.
    """

    source: str
    index: int
    data: Any


class MultiSource:
    """
    Reads samples from several tables, in exactly the order asked for.

    Use this to train on a mix of datasets that live in separate tables.  Each source
    is a [Permutation][lancedb.permutation.Permutation] with its own filter, split,
    windows, columns and format, so the tables do not need the same schema.  The
    tables can be on different connections.

    A sample is requested by the name of its source and its index in that source.  The
    order of the samples is always the caller's.  This class never shuffles, never
    chooses how much to read from each source, and never divides samples between
    ranks, so a training framework's own sampler can do all three.

    Each source is asked once per batch; a source with per-field offsets reads its
    table once per distinct offset list, plus once if it has columns without offsets.

    It fulfills the pytorch Dataset contract for samplers that yield
    `(source, index)` pairs.  It has no length, because only the sampler knows how many
    samples there are.  Use `lengths` to build a sampler.

    This API is experimental and may change.

    Parameters
    ----------
    sources: Mapping[str, Permutation]
        The permutation to read for each source name.  Each must give one item per
        row, as the default `"python"` format, the `"torch"` and `"torch_row"`
        formats, and [map][lancedb.permutation.Permutation.map] do.  A function
        passed to [with_transform][lancedb.permutation.Permutation.with_transform]
        must return a list with one item per row.  Permutations with
        [shared rows][lancedb.permutation.Permutation.with_shared_rows] are not
        supported yet and raise an error.

    Examples
    --------
    >>> import lancedb
    >>> from lancedb.permutation import MultiSource, Permutation
    >>> db = lancedb.connect("memory:///")
    >>> kitchen = db.create_table("kitchen", [{"grip": i / 10} for i in range(3)])
    >>> garage = db.create_table("garage", [{"torque": i} for i in range(5)])
    >>> reader = MultiSource(
    ...     {
    ...         "kitchen": Permutation.identity(kitchen),
    ...         "garage": Permutation.identity(garage),
    ...     }
    ... )
    >>> reader.lengths
    {'kitchen': 3, 'garage': 5}
    >>> for sample in reader.__getitems__([("garage", 4), ("kitchen", 1)]):
    ...     print(sample)
    SourceSample(source='garage', index=4, data={'torque': 4})
    SourceSample(source='kitchen', index=1, data={'grip': 0.1})

    With a PyTorch DataLoader, pass a sampler that yields the pairs::

        sampler = [("garage", 4), ("kitchen", 1), ("garage", 0)]
        loader = torch.utils.data.DataLoader(
            reader, sampler=sampler, batch_size=2, collate_fn=list
        )
    """

    def __init__(self, sources: Mapping[str, Permutation]):
        if not sources:
            raise ValueError("MultiSource needs at least one source")
        for name, source in sources.items():
            if not isinstance(source, Permutation):
                raise TypeError(
                    f"source {name!r} must be a Permutation, got "
                    f"{type(source).__name__}; use Permutation.identity(table) to read "
                    "a whole table"
                )
            if source._shared_rows:
                raise ValueError(
                    f"source {name!r} has shared rows, which MultiSource cannot read "
                    "yet; use with_shared_rows(False)"
                )
        self._sources = dict(sources)

    @property
    def lengths(self) -> dict[str, int]:
        """The number of samples in each source"""
        return {name: len(source) for name, source in self._sources.items()}

    def __getitem__(self, request: tuple[str, int]) -> SourceSample:
        """Return the sample for one `(source, index)` pair."""
        return self.__getitems__([request])[0]

    def __getitems__(self, requests: Sequence[tuple[str, int]]) -> list[SourceSample]:
        """
        Return one sample for each `(source, index)` pair, in the order given.

        Pairs can repeat.  An unknown source raises `KeyError`, and an index outside
        its source raises `IndexError`.  A row that is no longer in the table is an
        error too, so a batch is never shorter than the request.

        Each source is asked once per batch, for all of its samples, and the sources
        are read at the same time.  A source with per-field offsets reads its table once
        per distinct offset list, plus once if it has columns without offsets.
        """
        # For each source, the indices to read and their positions in the result
        wanted: dict[str, tuple[list[int], list[int]]] = {}
        lengths: dict[str, int] = {}
        for position, (name, index) in enumerate(requests):
            if name not in wanted:
                if name not in self._sources:
                    raise KeyError(
                        f"unknown source {name!r}; the sources are "
                        f"{list(self._sources)}"
                    )
                wanted[name] = ([], [])
                lengths[name] = len(self._sources[name])
            index = operator.index(index)
            if not 0 <= index < lengths[name]:
                raise IndexError(
                    f"index {index} is out of range for source {name!r}, which has "
                    f"{lengths[name]} samples"
                )
            indices, positions = wanted[name]
            indices.append(index)
            positions.append(position)

        async def read_all():
            reads = [
                self._sources[name].reader.take_offsets(
                    indices, selection=self._sources[name].selection
                )
                for name, (indices, _) in wanted.items()
            ]
            # Let every read end, so that none is left running after an error
            return await asyncio.gather(*reads, return_exceptions=True)

        samples: list[Any] = [None] * len(requests)
        for (name, (indices, positions)), batch in zip(
            wanted.items(), LOOP.run(read_all())
        ):
            if isinstance(batch, BaseException):
                if hasattr(batch, "add_note"):
                    batch.add_note(f"while reading source {name!r}")
                raise batch
            if batch.num_rows != len(indices):
                raise ValueError(
                    f"source {name!r} returned {batch.num_rows} rows instead of "
                    f"{len(indices)}; some rows may have been deleted"
                )
            rows = self._sources[name].transform_fn(batch)
            if not isinstance(rows, (list, tuple)) or len(rows) != len(indices):
                raise TypeError(
                    f"source {name!r} must give a list with one item per row; use the "
                    "'python' or 'torch' format, map, or a transform that returns one"
                )
            for index, position, row in zip(indices, positions, rows):
                samples[position] = SourceSample(name, index, row)
        return samples


def _rebatch(
    batches: Iterator[pa.RecordBatch], batch_size: int, skip_last_batch: bool = False
) -> Iterator[pa.RecordBatch]:
    """Regroup batches so every batch except the last has batch_size rows.

    The permutation reader only bounds batches by batch_size; a filtered
    split read can yield short batches before the end of the stream. With
    skip_last_batch, a final batch shorter than batch_size is dropped
    without being built.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than 0")
    pending: list[pa.RecordBatch] = []
    pending_rows = 0
    for batch in batches:
        if batch.num_rows == 0:
            continue
        if not pending and batch.num_rows == batch_size:
            yield batch
            continue
        pending.append(batch)
        pending_rows += batch.num_rows
        if pending_rows < batch_size:
            continue
        table = pa.Table.from_batches(pending)
        offset = 0
        while pending_rows - offset >= batch_size:
            yield _single_batch(table.slice(offset, batch_size))
            offset += batch_size
        rest = table.slice(offset)
        pending = rest.to_batches() if rest.num_rows else []
        pending_rows = rest.num_rows
    if pending_rows and not skip_last_batch:
        yield _single_batch(pa.Table.from_batches(pending))


def _single_batch(table: pa.Table) -> pa.RecordBatch:
    batches = table.combine_chunks().to_batches()
    if len(batches) != 1 or batches[0].num_rows != table.num_rows:
        raise ValueError(
            f"A batch of {table.num_rows} rows cannot be represented as a single "
            "Arrow record batch (column data exceeds Arrow's size limits); "
            "use a smaller batch_size"
        )
    return batches[0]

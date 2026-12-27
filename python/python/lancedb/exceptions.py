# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Custom exception handling"""

from typing import Optional


class MissingValueError(ValueError):
    """Exception raised when a required value is missing."""

    pass


class MissingColumnError(KeyError):
    """
    Exception raised when a column name specified is not in
    the  DataFrame object
    """

    def __init__(self, column_name):
        self.column_name = column_name

    def __str__(self):
        return (
            f"Error: Column '{self.column_name}' does not exist in the DataFrame object"
        )


class ColumnNotFoundError(ValueError):
    """A requested table column does not exist.

    Remote HTTP and SQL errors inherit this type and carry request metadata.
    Locally rejected queries have no request or job identifiers.
    """

    def __init__(self, message: str):
        super().__init__(message)
        self.request_id: Optional[str] = None
        self.job_id: Optional[str] = None
        self.job_request_id: Optional[str] = None


class ReferenceNotFoundError(ValueError):
    """A requested branch or table reference does not exist."""

    request_id: Optional[str] = None
    job_id: Optional[str] = None
    job_request_id: Optional[str] = None


class SchemaMismatchError(ValueError):
    """Input data does not match the table's schema."""

    request_id: Optional[str] = None
    job_id: Optional[str] = None
    job_request_id: Optional[str] = None


class JobFailedError(RuntimeError):
    """Exception raised when an asynchronous job reaches the failed state.

    ``job_id`` identifies the failed job when available. ``sql_job_id`` preserves
    the SQL execution identity reported by the server, which may differ from
    the outer job's identity. ``request_id`` and ``job_request_id`` identify the
    current request and isolated worker request. A typed SQL cause is available
    through ``__cause__`` when the server reports one.
    """

    def __init__(
        self,
        message: str,
        job_id: Optional[str] = None,
        sql_job_id: Optional[str] = None,
        request_id: Optional[str] = None,
        job_request_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.job_id = job_id
        self.sql_job_id = sql_job_id
        self.request_id = request_id
        self.job_request_id = job_request_id


class JobCancelledError(RuntimeError):
    """Exception raised when an asynchronous job was cancelled."""

    pass


class JobNotFoundError(ValueError):
    """Exception raised when opening a job the server does not have."""

    pass


class BlobSourceChangedError(IOError):
    """The file that a blob points to is not the file the table was built from.

    Raise it from a ``StreamingDataset`` transform that checks its bytes, for
    example against a digest stored in the table. The dataset then stops
    whatever ``on_transform_error`` says, because every row that uses the file
    is out of date.

    Name the file, column and row in the message. It is all that survives when
    PyTorch passes the error from a worker process to the training process.

    Examples
    --------
    ```python
    def decode(batch):
        for row in batch.to_pylist():
            if hashlib.sha256(row["video"]).hexdigest() != row["digest"]:
                raise BlobSourceChangedError(
                    f"{row['uri']} changed after it was recorded in this table "
                    f'(column "video", row {row["id"]})'
                )
        ...
    ```
    """


class BlobSourceNotFoundError(RuntimeError):
    """The file that holds a blob's bytes does not exist.

    On ``db://`` tables, the fetch methods raise an HTTP error for a missing file
    instead. A ``StreamingDataset`` transform that reads from such a table must
    raise this error or ``FileNotFoundError`` itself for ``stop_on_missing_file``
    to apply.
    """


class UnsupportedMetadata(NotImplementedError):
    """This execution cannot produce the requested metadata."""


class SnapshotVerificationError(NotImplementedError):
    """A read could not be confirmed to come from the snapshot it was planned for.

    Either the table or branch was dropped and created again, possibly at the same
    version number, or it is now stored at a different location, or the snapshot
    that the read reached could not be compared, for example because the server did
    not report it. None of the rows or bytes that the read reached are returned.
    Plan the read again, for example by building a new permutation from the current
    table.

    If a namespace runs the queries (``QueryTable`` pushdown), this is also raised
    if the version disappears or changes after the namespace has answered. If the
    version was already cleaned up before the request, the namespace usually fails
    first, and its own not-found error is raised instead. If a branch was deleted
    and recreated, the read raises a plain ``RuntimeError``. In every case the read
    is refused and no rows are returned.

    Building a permutation through a server also raises this if the server counts
    another number of rows than it then returns, as can happen with a filter that
    uses ``now()`` or ``random()``. Use a filter that always selects the same rows.

    This is a ``NotImplementedError`` because blob reads raised that before this
    type existed.
    """


class MetadataPending(RuntimeError):
    """The consumer has not observed successful end of stream."""


class MetadataCancelled(RuntimeError):
    """The result was closed before end of stream."""


class PaginationError(RuntimeError):
    """Base exception for cursor-based snapshot pagination failures."""

    code: str = "pagination_error"


class InvalidPageTokenError(PaginationError, ValueError):
    """The supplied page token is malformed, oversized, or invalid."""

    code: str = "invalid_token"


class SnapshotExpiredError(PaginationError):
    """The dataset snapshot pinned by the page token is no longer available."""

    code: str = "snapshot_expired"

    def __init__(self, message: str, version: Optional[int] = None):
        super().__init__(message)
        self.version = version


class SnapshotMismatchError(PaginationError):
    """The opened table does not match the snapshot bound by the page token."""

    code: str = "snapshot_mismatch"


class QueryMismatchError(PaginationError):
    """Query-defining parameters changed between paginated requests."""

    code: str = "query_mismatch"


class PaginationUnsupportedError(PaginationError, NotImplementedError):
    """Cursor pagination is not supported for this query shape or backend."""

    code: str = "unsupported"

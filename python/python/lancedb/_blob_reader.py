# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Seekable binary input for Functions that consume Blob V2 values lazily,
and the ``Video``, ``MCAP``, ``VideoClip`` and ``MCAPClip`` parameter types."""

import io
import operator
import pathlib
import urllib.request
from collections.abc import Callable
from http import HTTPStatus
from typing import Optional

_READ_CHUNK_BYTES = 1024 * 1024
_READ_TIMEOUT_SECONDS = 300


class BlobReader(io.RawIOBase):
    """Read a blob incrementally inside a Function.

    Annotating a Function input with ``BlobReader`` requests a lazy, seekable
    reader. Annotating it with ``bytes`` requests materialized bytes instead.
    ``read_range`` does not change the sequential cursor. Readers are scoped
    to the invocation and must not be retained for a later call.

    A packaged Function's source imports the worker's ``lance_blob.BlobReader``
    in place of this class.

    For local calls, construct a reader from a range-reading callable and the
    blob's size. The callable accepts an offset and length and returns bytes.
    This is also the interface for a reader backed by another engine.

    Examples
    --------
    ```python
    payload = b"hello world"

    def read_range(offset, length):
        return payload[offset : offset + length]

    with BlobReader(read_range, len(payload)) as reader:
        assert reader.read_range(6, 5) == b"world"
        assert reader.tell() == 0
        assert reader.read(5) == b"hello"
        assert reader.tell() == 5
    ```

    ``read_range`` does not change the sequential cursor. Use ``size()`` for
    the declared payload size and close the reader when done; a local reader
    owns no server state.
    """

    def __init__(self, read_range: Callable[[int, int], bytes], size: int):
        super().__init__()
        self._read_range = read_range
        self._size = operator.index(size)
        if self._size < 0:
            raise ValueError("blob size must be nonnegative")
        self._position = 0

    @classmethod
    def _from_uri(cls, uri: str, size: int):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def read_range(offset, length):
            request = urllib.request.Request(
                uri, headers={"Range": f"bytes={offset}-{offset + length - 1}"}
            )
            with opener.open(request, timeout=_READ_TIMEOUT_SECONDS) as response:
                if response.status != HTTPStatus.PARTIAL_CONTENT:
                    raise OSError(
                        "blob range service did not return a partial response"
                    )
                try:
                    unit, span = (response.headers.get("Content-Range") or "").split()
                    bounds, total = span.split("/")
                    start, end = bounds.split("-")
                    if unit.lower() != "bytes" or tuple(
                        map(int, (start, end, total))
                    ) != (
                        offset,
                        offset + length - 1,
                        size,
                    ):
                        raise ValueError
                except ValueError:
                    raise OSError(
                        "blob range service returned an invalid Content-Range"
                    ) from None
                data = response.read(length + 1)
                if len(data) != length:
                    raise OSError(
                        "blob range service returned an invalid payload length"
                    )
                return data

        return cls(read_range, size)

    def readable(self) -> bool:
        self._checkClosed()
        return True

    def seekable(self) -> bool:
        self._checkClosed()
        return True

    def size(self) -> int:
        """Return the blob size without reading its payload."""
        self._checkClosed()
        return self._size

    def tell(self) -> int:
        self._checkClosed()
        return self._position

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        self._checkClosed()
        offset = operator.index(offset)
        if whence == io.SEEK_SET:
            position = offset
        elif whence == io.SEEK_CUR:
            position = self._position + offset
        elif whence == io.SEEK_END:
            position = self._size + offset
        else:
            raise ValueError(f"invalid whence: {whence}")
        if position < 0:
            raise ValueError("negative seek position")
        self._position = position
        return position

    def read_range(self, offset: int, length: int) -> bytes:
        """Read a byte range without changing the cursor; truncate at EOF."""
        self._checkClosed()
        offset, length = operator.index(offset), operator.index(length)
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be nonnegative")
        remaining = min(length, max(0, self._size - offset))
        chunks = []
        while remaining:
            count = min(remaining, _READ_CHUNK_BYTES)
            chunk = self._read_range(offset, count)
            if len(chunk) != count:
                raise OSError("blob range reader returned an invalid payload length")
            chunks.append(chunk)
            offset += count
            remaining -= count
        return b"".join(chunks)

    def read(self, size: int = -1) -> bytes:
        self._checkClosed()
        size = -1 if size is None else operator.index(size)
        if size < 0:
            size = max(0, self._size - self._position)
        data = self.read_range(self._position, size)
        self._position += len(data)
        return data

    def readline(self, size: Optional[int] = -1) -> bytes:
        """Read through the next newline, with bounded range reads.

        Bytes fetched beyond the newline do not advance the cursor.
        Use a buffered reader when reading many short lines in sequence.
        """
        self._checkClosed()
        size = -1 if size is None else operator.index(size)
        remaining = max(0, self._size - self._position)
        if size >= 0:
            remaining = min(remaining, size)

        chunks = []
        while remaining:
            count = min(remaining, io.DEFAULT_BUFFER_SIZE)
            chunk = self.read_range(self._position, count)
            newline = chunk.find(b"\n")
            if newline >= 0:
                line_end = newline + 1
                chunks.append(chunk[:line_end])
                self._position += line_end
                break
            chunks.append(chunk)
            self._position += count
            remaining -= count

        return b"".join(chunks)

    def readinto(self, buffer) -> int:
        with memoryview(buffer) as view:
            if view.readonly:
                raise TypeError(
                    "readinto() argument must be read-write bytes-like object, "
                    f"not {type(buffer).__name__}"
                )
            with view.cast("B") as byte_view:
                data = self.read(len(byte_view))
                byte_view[: len(data)] = data
                return len(data)


class _FileReference:
    """A stored file the Function worker passes by reference.

    The worker passes an object that reads the file on demand. Its ``size``
    attribute gives the file size in bytes without reading it. ``open()``
    returns a new seekable, read-only binary file with its own position.
    ``as_local_file()`` copies the whole file to the worker's temporary
    storage and returns its ``pathlib.Path``, for tools that take only a
    path. The object is valid only during the call that received it: when
    the call returns, the files it opened are closed and its local copy is
    removed.

    A packaged Function's source refers to the worker's ``lance_blob.FileRef``
    in place of this class. This class only declares the parameter type: it
    does not open files on the client, so a local call needs an object with
    the same interface.
    """

    #: The file size in bytes, known without reading the file.
    size: int

    def open(self) -> BlobReader:
        """Open the file for binary reading; each call has its own position."""
        raise NotImplementedError(
            f"a {type(self).__name__} is provided by the Function worker"
        )

    def as_local_file(self) -> pathlib.Path:
        """Copy the whole file to local temporary storage and return its path."""
        raise NotImplementedError(
            f"a {type(self).__name__} is provided by the Function worker"
        )


class Video(_FileReference):
    """A stored video passed to a Function by reference.

    Annotate a Function parameter ``Video`` (or ``Optional[Video]`` for a
    nullable column) to declare the server's ``video`` parameter type. The
    argument must be a whole stored ``VIDEO`` column; a null value arrives as
    ``None``. The parameter is input-only: lists of videos and video results
    are not supported.

    The worker passes an object that reads the video on demand. Its ``size``
    attribute gives the file size in bytes without reading it. ``open()``
    returns a new seekable, read-only binary file with its own position,
    which libraries such as PyAV accept. ``as_local_file()`` copies the whole
    video to the worker's temporary storage and returns its
    ``pathlib.Path``, for tools that take only a path. The object is valid
    only during the call that received it: when the call returns, the files
    it opened are closed and its local copy is removed.

    A packaged Function's source refers to the worker's ``lance_blob.FileRef``
    in place of this class. This class only declares the parameter type: it
    does not open videos on the client, so a local call needs an object with
    the same interface.

    Examples
    --------
    ```python
    from lancedb import Video, function

    @function
    def video_bytes(video: Video) -> int:
        return video.size
    ```
    """


class MCAP(_FileReference):
    """A stored MCAP recording passed to a Function by reference.

    Annotate a Function parameter ``MCAP`` (or ``Optional[MCAP]`` for a
    nullable column) to declare the server's ``mcap`` parameter type. The
    argument must be a stored ``MCAP`` column holding a whole recording; a
    null value arrives as ``None``. The parameter is input-only: lists of
    recordings and recording results are not supported. To read a time
    window, pass its bounds as ordinary arguments.

    The worker passes the same kind of object as for ``Video``: ``size``,
    ``open()`` for a seekable binary file that reads on demand, and
    ``as_local_file()`` for a local copy, all valid only during the call.
    A packaged Function's source refers to the worker's ``lance_blob.FileRef``
    in place of this class; the class does not open recordings on the client.

    Examples
    --------
    ```python
    from typing import Optional

    from lancedb import MCAP, function

    @function(pip=["mcap==1.7.0"])
    def message_count(
        recording: MCAP, start_ns: Optional[int], end_ns: Optional[int]
    ) -> int:
        import io

        from mcap.reader import make_reader

        with recording.open() as raw:
            # mcap closes an unbuffered stream after reading its summary.
            file = io.BufferedReader(raw, 1 << 20)
            messages = make_reader(file).iter_messages(
                start_time=start_ns, end_time=end_ns
            )
            return sum(1 for _ in messages)
    ```
    """


class _Clip:
    """A clip of a stored file the Function worker passes as one object.

    ``file`` is the whole stored file. ``start`` and ``end`` are the clip's
    bounds in integer nanoseconds, ``[start, end)``, with ``None`` for an open
    side; a whole value has both bounds ``None``. The bounds are information
    only: ``file`` is never narrowed to them, and the Function applies them
    with its own library.

    A packaged Function's source refers to the worker's ``lance_blob.Clip``
    in place of this class. A local call can construct one around any object
    with the file interface, as the worker does.
    """

    __slots__ = ("_file", "_start", "_end")

    def __init__(self, file: _FileReference, start: Optional[int], end: Optional[int]):
        self._file = file
        self._start = None if start is None else operator.index(start)
        self._end = None if end is None else operator.index(end)

    @property
    def file(self) -> _FileReference:
        """The whole stored file the clip is taken from."""
        return self._file

    @property
    def start(self) -> Optional[int]:
        """The inclusive start bound in nanoseconds, or ``None`` when open."""
        return self._start

    @property
    def end(self) -> Optional[int]:
        """The exclusive end bound in nanoseconds, or ``None`` when open."""
        return self._end


class VideoClip(_Clip):
    """A clip of a stored video passed to a Function.

    Annotate a Function parameter ``VideoClip`` (or ``Optional[VideoClip]``
    for a nullable argument) to declare the server's ``video_clip`` parameter
    type. The argument is a ``VIDEO`` value, whole or a clip; a null value
    arrives as ``None``. The parameter is input-only: lists of clips and clip
    results are not supported.

    ``file`` is the whole stored video, with the same interface as ``Video``
    and valid only during the call. ``start`` and ``end`` are media time in
    nanoseconds from the start of the file, ``[start, end)``, with ``None``
    for an open side. The bounds are information only: the Function seeks or
    filters with its own library.

    Examples
    --------
    ```python
    from typing import Optional

    from lancedb import VideoClip, function

    @function
    def clip_ns(clip: VideoClip) -> Optional[int]:
        # An open start is the start of the file; an open end is unknown.
        if clip.end is None:
            return None
        return clip.end - (clip.start or 0)
    ```
    """

    __slots__ = ()


class MCAPClip(_Clip):
    """A clip of a stored MCAP recording passed to a Function.

    Annotate a Function parameter ``MCAPClip`` (or ``Optional[MCAPClip]``
    for a nullable argument) to declare the server's ``mcap_clip`` parameter
    type. The argument is an ``MCAP`` value, whole or a clip; a null value
    arrives as ``None``. The parameter is input-only: lists of clips and clip
    results are not supported.

    ``file`` is the whole stored recording, with the same interface as
    ``MCAP`` and valid only during the call. ``start`` and ``end`` are Unix
    epoch nanoseconds on each message's log time, ``[start, end)``, with
    ``None`` for an open side. The bounds are information only: the Function
    filters messages with its own library.

    Examples
    --------
    ```python
    from lancedb import MCAPClip, function

    @function(pip=["mcap==1.7.0"])
    def message_count(clip: MCAPClip) -> int:
        import io

        from mcap.reader import make_reader

        with clip.file.open() as raw:
            # mcap closes an unbuffered stream after reading its summary.
            file = io.BufferedReader(raw, 1 << 20)
            messages = make_reader(file).iter_messages(
                start_time=clip.start, end_time=clip.end
            )
            return sum(1 for _ in messages)
    ```
    """

    __slots__ = ()

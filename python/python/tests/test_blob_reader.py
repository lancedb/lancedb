# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import io
from array import array
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from lancedb import BlobReader


@pytest.fixture
def blob_range_server():
    requests = []
    response = {"status": 206, "range": "bytes 2-4/6", "body": b"cde"}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.headers.get("Range"))
            self.send_response(response["status"])
            if response["range"] is not None:
                self.send_header("Content-Range", response["range"])
            self.send_header("Content-Length", str(len(response["body"])))
            self.end_headers()
            self.wfile.write(response["body"])

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=lambda: server.serve_forever(poll_interval=0.01))
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/blob", requests, response
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize(
    "content_range", ["bytes 2-4/6", "bytes 02-04/06", "Bytes 2-4/6"]
)
def test_http_reader_checks_the_requested_range(blob_range_server, content_range):
    uri, requests, response = blob_range_server
    response["range"] = content_range
    with BlobReader._from_uri(uri, 6) as reader:
        assert requests == []
        reader.seek(2)
        assert reader.read(3) == b"cde"
        assert reader.tell() == 5
    assert requests == ["bytes=2-4"]


@pytest.mark.parametrize(
    "status,body,error",
    [
        (200, b"cde", "partial response"),
        (206, b"cd", "payload length"),
        (206, b"cdef", "payload length"),
    ],
)
def test_http_reader_rejects_invalid_payload(blob_range_server, status, body, error):
    uri, _, response = blob_range_server
    response.update(status=status, body=body)
    with BlobReader._from_uri(uri, 6) as reader:
        reader.seek(2)
        with pytest.raises(OSError, match=error):
            reader.read(3)
        assert reader.tell() == 2


@pytest.mark.parametrize(
    "content_range",
    [
        None,
        "",
        "invalid",
        "items 2-4/6",
        "bytes 0-2/6",
        "bytes 2-3/6",
        "bytes 2-4/7",
        "bytes 2-4/*",
    ],
)
def test_http_reader_rejects_invalid_content_range(blob_range_server, content_range):
    uri, requests, response = blob_range_server
    response["range"] = content_range
    # A same-length body must not make a different range look successful.
    response["body"] = b"abc"
    with BlobReader._from_uri(uri, 6) as reader:
        reader.seek(2)
        with pytest.raises(OSError, match="Content-Range"):
            reader.read(3)
        assert reader.tell() == 2
    assert requests == ["bytes=2-4"]


def test_reader_is_lazy_and_seekable():
    requests = []
    size = 64 * 1024 * 1024

    def read_range(offset, length):
        requests.append((offset, length))
        return bytes((index % 251 for index in range(offset, offset + length)))

    with BlobReader(read_range, size) as reader:
        assert requests == []
        assert reader.size() == size
        reader.seek(-4, io.SEEK_END)
        assert reader.read(10) == bytes(index % 251 for index in range(size - 4, size))
        assert reader.read(1) == b""
        assert requests == [(size - 4, 4)]
        assert reader.read_range(1, 3) == b"\x01\x02\x03"
        assert reader.tell() == size
        reader.seek(2)
        target = bytearray(3)
        assert reader.readinto(target) == 3
        assert target == b"\x02\x03\x04"
        reader.seek(-1, io.SEEK_CUR)
        assert reader.tell() == 4
    with pytest.raises(ValueError, match="closed"):
        reader.read(1)


@pytest.mark.parametrize("target", [b"xx", memoryview(b"xx")])
def test_readinto_rejects_readonly_buffers_without_consuming_data(target):
    requests = []
    payload = b"abcd"

    def read_range(offset, length):
        requests.append((offset, length))
        return payload[offset : offset + length]

    with BlobReader(read_range, len(payload)) as reader:
        reader.seek(1)
        with pytest.raises(TypeError):
            reader.readinto(target)
        assert reader.tell() == 1
        assert requests == []
        assert reader.read() == b"bcd"


def test_readinto_writable_views_and_eof():
    words = array("I", [0])
    word_bytes = b"c" * words.itemsize
    payload = b"ab" + word_bytes
    with BlobReader(
        lambda offset, length: payload[offset : offset + length], len(payload)
    ) as reader:
        target = bytearray(b"----")
        with memoryview(target) as view:
            with pytest.raises(TypeError):
                reader.readinto(view[::2])
            assert reader.tell() == 0
            assert reader.readinto(view[:0]) == 0
            assert reader.tell() == 0
            assert reader.readinto(view[1:3]) == 2
        assert target == b"-ab-"

        assert reader.readinto(words) == words.itemsize
        assert words.tobytes() == word_bytes
        assert reader.readinto(target) == 0
        assert target == b"-ab-"


def test_reader_supports_buffered_io_and_bounds_range_requests():
    requests = []
    payload = b"x" * (3 * 1024 * 1024 + 7)

    def read_range(offset, length):
        requests.append((offset, length))
        return payload[offset : offset + length]

    with io.BufferedReader(BlobReader(read_range, len(payload))) as reader:
        assert reader.read() == payload
    assert requests
    assert all(length <= 1024 * 1024 for _, length in requests)


def test_reader_rejects_invalid_ranges_and_short_reads():
    reader = BlobReader(lambda offset, length: b"", 10)
    with pytest.raises(ValueError):
        reader.seek(-1)
    with pytest.raises(ValueError):
        reader.read_range(-1, 1)
    with pytest.raises(OSError, match="payload length"):
        reader.read(1)


def test_closed_reader_capability_checks_raise_value_error():
    reader = BlobReader(lambda offset, length: b"abc"[offset : offset + length], 3)
    assert reader.readable() is True
    assert reader.seekable() is True
    reader.close()
    with pytest.raises(ValueError, match="closed"):
        reader.readable()
    with pytest.raises(ValueError, match="closed"):
        reader.seekable()
    with pytest.raises(ValueError, match="closed"):
        io.BufferedReader(reader)


def test_readline_reads_bounded_ranges_and_preserves_cursor():
    chunk_size = io.DEFAULT_BUFFER_SIZE
    line = b"x" * (4 * chunk_size) + b"\n"
    payload = line + b"next\ntail"
    requests = []

    def read_range(offset, length):
        requests.append((offset, length))
        return payload[offset : offset + length]

    with BlobReader(read_range, len(payload)) as reader:
        assert reader.readline() == line
        assert reader.tell() == len(line)
        assert len(requests) == 5
        assert all(0 < length <= chunk_size for _, length in requests)
        assert reader.readline(2) == b"ne"
        assert reader.tell() == len(line) + 2
        assert reader.readline(None) == b"xt\n"
        assert reader.read() == b"tail"
        assert reader.readline() == b""
        reader.seek(0)
        assert reader.readline(0) == b""
        assert reader.tell() == 0


def test_readline_preserves_binary_line_boundaries():
    payload = b"\n\r\nlast line without a newline"
    with (
        BlobReader(
            lambda offset, length: payload[offset : offset + length], len(payload)
        ) as reader,
        io.BytesIO(payload) as reference,
    ):
        for size in (1, -1, 4, -1, -1):
            assert reader.readline(size) == reference.readline(size)
            assert reader.tell() == reference.tell()
        reader.seek(100)
        assert reader.readline() == b""
        assert reader.tell() == 100
    with pytest.raises(ValueError, match="closed"):
        reader.readline()

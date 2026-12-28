# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import base64
import io
import ntpath
import os
import ssl
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import Request

import pytest
from pydantic import ValidationError

from lancedb.embeddings import (
    ColPaliEmbeddings,
    JinaEmbeddings,
    OpenClipEmbeddings,
    SigLipEmbeddings,
)
from lancedb.embeddings.utils import (
    _HTTPOnlyRedirectHandler,
    retry_with_exponential_backoff,
    url_retrieve,
)


@pytest.fixture
def image_bytes():
    Image = pytest.importorskip("PIL.Image")
    buffer = io.BytesIO()
    Image.new("RGB", (4, 4), color="red").save(buffer, format="PNG")
    return buffer.getvalue()


@pytest.fixture(scope="module")
def tls_files(tmp_path_factory):
    directory = tmp_path_factory.mktemp("image-server-tls")
    cert = directory / "cert.pem"
    key = directory / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
    )
    return cert, key


@pytest.fixture
def image_server(image_bytes, request, monkeypatch):
    monkeypatch.setattr("urllib.request.getproxies", dict)
    release = threading.Event()
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if self.path == "/redirect-cookie":
                self.send_response(302)
                self.send_header("Location", "/cookie/image")
                self.send_header("Set-Cookie", "image_token=allowed; Path=/cookie")
                self.send_header("Set-Cookie", "secure_only=1; Path=/cookie; Secure")
                self.send_header("Set-Cookie", "other_path=1; Path=/elsewhere")
                self.send_header(
                    "Set-Cookie", "other_host=1; Domain=example.com; Path=/"
                )
                self.end_headers()
                return
            if self.path == "/cookie/image":
                expected = "image_token=allowed"
                if isinstance(self.connection, ssl.SSLSocket):
                    expected += "; secure_only=1"
                if self.headers.get("Cookie") != expected:
                    self.send_error(403)
                    return
            if self.path == "/slow-headers":
                release.wait(5)
            if self.path.startswith("/redirect"):
                self.send_response(302)
                location = (
                    "asset://image.invalid/sample.png"
                    if self.path == "/redirect-unsupported"
                    else "/image"
                )
                self.send_header("Location", location)
                if self.path == "/redirect-body":
                    self.send_header("Content-Length", str(len(image_bytes)))
                self.end_headers()
                if self.path == "/redirect-body":
                    release.wait(5)
                return
            if self.path == "/not-found":
                self.send_error(404)
                return
            if self.path == "/unavailable-once" and requests.count(self.path) == 1:
                self.send_error(503)
                return
            self.send_response(200)
            if self.path == "/chunked":
                self.send_header("Transfer-Encoding", "chunked")
            elif self.path not in ("/no-length", "/invalid-length"):
                self.send_header("Content-Length", str(len(image_bytes)))
            elif self.path == "/invalid-length":
                self.send_header("Content-Length", "invalid")
            self.end_headers()
            if self.path == "/slow-body" or (
                self.path == "/slow-body-once" and requests.count(self.path) == 1
            ):
                # Send one byte before delaying the rest of the image.
                self.wfile.write(image_bytes[:1])
                self.wfile.flush()
                release.wait(5)
                return
            try:
                if self.path == "/chunked":
                    self.wfile.write(
                        f"{len(image_bytes):x}\r\n".encode()
                        + image_bytes
                        + b"\r\n0\r\n\r\n"
                    )
                else:
                    self.wfile.write(image_bytes)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    scheme = getattr(request, "param", "http")
    if scheme == "https":
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(*request.getfixturevalue("tls_files"))
        server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    try:
        yield f"{scheme}://127.0.0.1:{server.server_port}", requests
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize(
    "path", ["/image", "/no-length", "/chunked", "/invalid-length"]
)
def test_download_accepts_exact_size(image_server, image_bytes, path):
    url, _ = image_server
    assert url_retrieve(url + path, max_bytes=len(image_bytes)) == image_bytes


@pytest.mark.parametrize(
    "path", ["/large", "/no-length", "/chunked", "/invalid-length"]
)
def test_download_rejects_oversized_response(image_server, path):
    url, _ = image_server
    with pytest.raises(ValueError, match="maximum size of 32 bytes"):
        url_retrieve(url + path, max_bytes=32)


@pytest.mark.parametrize("path", ["/slow-headers", "/slow-body"])
def test_download_times_out(image_server, path):
    url, _ = image_server
    with pytest.raises(ConnectionError, match="Could not download image"):
        url_retrieve(url + path, timeout=0.05)


def test_redirect_drops_proxy_authorization():
    request = Request(
        "https://images.example/old",
        headers={"Proxy-Authorization": "test-marker", "Accept": "image/png"},
    )
    redirect = _HTTPOnlyRedirectHandler().redirect_request(
        request, None, 302, "Found", {}, "https://images.example/new"
    )
    assert not redirect.has_header("Proxy-authorization")
    assert redirect.get_header("Accept") == "image/png"


def test_download_redirects(image_server, image_bytes):
    url, requests = image_server
    assert url_retrieve(url + "/redirect", max_bytes=len(image_bytes)) == image_bytes
    assert requests == ["/redirect", "/image"]
    with pytest.raises(ValueError, match="maximum size"):
        url_retrieve(url + "/redirect", max_bytes=32)


def test_download_does_not_drain_redirect_bodies(image_server, image_bytes):
    url, requests = image_server
    assert url_retrieve(url + "/redirect-body", timeout=0.5) == image_bytes
    assert requests == ["/redirect-body", "/image"]


@pytest.mark.parametrize("image_server", ["https"], indirect=True)
@pytest.mark.parametrize("ca_variable", ["REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"])
@pytest.mark.parametrize("ca_kind", ["file", "directory"])
def test_colpali_honors_ca_bundle(
    image_server, ca_variable, ca_kind, monkeypatch, tmp_path, tls_files
):
    url, _ = image_server
    for name in (
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
    ):
        monkeypatch.delenv(name, raising=False)
    # The test server's self-signed certificate must not be trusted by default.
    with pytest.raises(ConnectionError) as exc:
        url_retrieve(url + "/image")
    assert isinstance(exc.value.__cause__.reason, ssl.SSLCertVerificationError)

    certificate, _ = tls_files
    ca_bundle = certificate
    if ca_kind == "directory":
        ca_bundle = tmp_path / "ca"
        ca_bundle.mkdir()
        subject_hash = subprocess.check_output(
            ["openssl", "x509", "-in", str(certificate), "-noout", "-subject_hash"],
            text=True,
        ).strip()
        (ca_bundle / f"{subject_hash}.0").write_bytes(certificate.read_bytes())
    monkeypatch.setenv(ca_variable, str(ca_bundle))
    if ca_variable == "REQUESTS_CA_BUNDLE":
        # Requests gives its own variable precedence over the cURL fallback.
        monkeypatch.setenv("CURL_CA_BUNDLE", str(certificate.with_name("missing.pem")))
    provider = ColPaliEmbeddings.model_construct()
    with prepare_image(provider, url + "/image") as image:
        assert image.size == (4, 4)
    provider.image_download_max_bytes = 32
    with pytest.raises(ValueError, match="maximum size of 32 bytes"):
        prepare_image(provider, url + "/image")
    provider.image_download_max_bytes = 50 * 1024 * 1024
    provider.image_download_timeout = 0.05
    with pytest.raises(ConnectionError, match="Could not download image"):
        prepare_image(provider, url + "/slow-body")


@pytest.mark.parametrize("image_server", ["http", "https"], indirect=True)
def test_colpali_redirect_cookies_are_scoped_to_one_download(
    image_server, monkeypatch, tls_files
):
    url, requests = image_server
    certificate, _ = tls_files
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(certificate))
    provider = ColPaliEmbeddings.model_construct()
    with prepare_image(provider, url + "/redirect-cookie") as image:
        assert image.size == (4, 4)
    assert requests == ["/redirect-cookie", "/cookie/image"]
    # A fresh download must not reuse the redirect chain's authentication cookie.
    with pytest.raises(HTTPError) as exc:
        prepare_image(provider, url + "/cookie/image")
    assert exc.value.code == 403


@pytest.mark.parametrize("scheme", ["file", "ftp", "data", "httpx"])
def test_download_rejects_other_schemes_before_io(monkeypatch, scheme):
    opener = Mock()
    monkeypatch.setattr("urllib.request.build_opener", opener)
    with pytest.raises(ValueError, match="only support http and https"):
        url_retrieve(f"{scheme}://example.com/image")
    opener.assert_not_called()


def test_download_bounds_reads_and_closes_response(monkeypatch):
    class Response(io.BytesIO):
        headers = {}
        bytes_read = 0

        def read(self, size=-1):
            assert 0 < size <= 64 * 1024
            data = super().read(size)
            self.bytes_read += len(data)
            return data

    response = Response(b"x" * 200000)
    opener = Mock()
    opener.open.return_value = response
    monkeypatch.setattr("urllib.request.build_opener", Mock(return_value=opener))
    with pytest.raises(ValueError, match="maximum size"):
        url_retrieve("https://example.com/image", timeout=2, max_bytes=100000)
    assert response.closed
    assert response.bytes_read == 100001
    opener.open.assert_called_once_with("https://example.com/image", timeout=2)


def test_download_defaults_are_bounded(monkeypatch):
    response = Mock()
    response.headers = {"Content-Length": str(50 * 1024 * 1024 + 1)}
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    response.read.side_effect = AssertionError("Oversized body should not be read")
    opener = Mock()
    opener.open.return_value = response
    # Patch urlopen too so the original implementation fails without network I/O.
    monkeypatch.setattr("urllib.request.urlopen", Mock(return_value=response))
    monkeypatch.setattr("urllib.request.build_opener", Mock(return_value=opener))
    with pytest.raises(ValueError, match="maximum size of 52428800 bytes"):
        url_retrieve("https://example.com/image")
    opener.open.assert_called_once_with("https://example.com/image", timeout=10.0)
    response.read.assert_not_called()
    response.__exit__.assert_called_once()


PROVIDERS = [OpenClipEmbeddings, SigLipEmbeddings, JinaEmbeddings, ColPaliEmbeddings]


@pytest.fixture(params=PROVIDERS, ids=lambda cls: cls.__name__)
def provider(request):
    # Exercise image preparation without loading models or contacting model hubs.
    return request.param.model_construct()


def prepare_image(provider, image):
    if isinstance(provider, JinaEmbeddings):
        result = provider._generate_image_input_dict(image)
        return pytest.importorskip("PIL.Image").open(
            io.BytesIO(base64.b64decode(result["image"]))
        )
    if isinstance(provider, ColPaliEmbeddings):
        return provider._prepare_images([image])[0]
    return provider._to_pil(image)


def test_providers_download_images(provider, image_server):
    url, _ = image_server
    with prepare_image(provider, url + "/image") as image:
        assert image.size == (4, 4)


def test_providers_apply_size_limit(provider, image_server):
    url, _ = image_server
    provider.image_download_max_bytes = 32
    with pytest.raises(ValueError, match="maximum size of 32 bytes"):
        prepare_image(provider, url + "/no-length")


def test_providers_apply_timeout(provider, image_server):
    url, _ = image_server
    provider.image_download_timeout = 0.05
    with pytest.raises(ConnectionError, match="Could not download image"):
        prepare_image(provider, url + "/slow-body")


def test_providers_can_disable_downloads_without_retrying(
    provider, image_server, monkeypatch
):
    url, requests = image_server
    provider.allow_image_downloads = False
    sleep = Mock()
    monkeypatch.setattr("lancedb.embeddings.utils.time.sleep", sleep)
    with pytest.raises(ValueError, match="URL downloads are disabled"):
        retry_with_exponential_backoff(
            lambda: prepare_image(provider, url + "/image")
        )()
    assert requests == []
    sleep.assert_not_called()


def test_providers_do_not_retry_size_failures(provider, image_server, monkeypatch):
    url, requests = image_server
    provider.image_download_max_bytes = 32
    sleep = Mock()
    monkeypatch.setattr("lancedb.embeddings.utils.time.sleep", sleep)
    with pytest.raises(ValueError, match="maximum size"):
        retry_with_exponential_backoff(
            lambda: prepare_image(provider, url + "/large")
        )()
    assert requests == ["/large"]
    sleep.assert_not_called()


def test_local_images_still_work_when_downloads_disabled(
    provider, image_bytes, tmp_path
):
    provider.allow_image_downloads = False
    Image = pytest.importorskip("PIL.Image")
    image_path = tmp_path / "image.png"
    image_path.write_bytes(image_bytes)
    for source in (str(image_path), image_bytes, Image.open(io.BytesIO(image_bytes))):
        with prepare_image(provider, source) as image:
            assert image.size == (4, 4)


@pytest.mark.parametrize(
    "cls", [OpenClipEmbeddings, SigLipEmbeddings, ColPaliEmbeddings]
)
@pytest.mark.parametrize(
    ("filename", "as_uri"),
    [
        ("test image.png", True),
        ("image #1.png", False),
        pytest.param(
            "image?query=1.png",
            False,
            marks=pytest.mark.skipif(
                os.name == "nt", reason="'?' is not valid in Windows filenames"
            ),
        ),
        pytest.param(
            "image #1?query=1.png",
            False,
            marks=pytest.mark.skipif(
                os.name == "nt", reason="'?' is not valid in Windows filenames"
            ),
        ),
        pytest.param(
            "image #1?query=1.png",
            True,
            marks=pytest.mark.skipif(
                os.name == "nt", reason="'?' is not valid in Windows filenames"
            ),
        ),
    ],
)
def test_image_paths_and_file_uris_preserve_special_characters(
    cls, filename, as_uri, image_bytes, tmp_path
):
    provider = cls.model_construct(allow_image_downloads=False)
    image_path = tmp_path / filename
    image_path.write_bytes(image_bytes)
    source = image_path.as_uri() if as_uri else str(image_path)

    with prepare_image(provider, source) as image:
        assert image.size == (4, 4)


@pytest.mark.parametrize("cls", [OpenClipEmbeddings, SigLipEmbeddings, JinaEmbeddings])
def test_image_file_uri_nonlocal_authority_cannot_select_local_file(
    cls, image_bytes, tmp_path, monkeypatch
):
    Image = pytest.importorskip("PIL.Image")
    from lancedb.embeddings import utils

    provider = cls.model_construct(allow_image_downloads=False)
    path = tmp_path / "sample.png"
    path.write_bytes(image_bytes)
    uri = path.as_uri().replace("file://", "file://server", 1)
    # Simulate POSIX even on a Windows CI runner.
    monkeypatch.setattr(utils, "os", SimpleNamespace(name="posix"))
    open_image = Mock(wraps=Image.open)
    monkeypatch.setattr(Image, "open", open_image)
    with pytest.raises(ValueError, match="authority must be localhost"):
        prepare_image(provider, uri)
    open_image.assert_not_called()


@pytest.mark.parametrize("authority", ["", "localhost", "LOCALHOST"])
def test_shared_file_uri_resolves_local_authority(authority, monkeypatch):
    from urllib.parse import urlparse
    from lancedb.embeddings import utils

    converter = Mock(return_value="decoded")
    monkeypatch.setattr(utils.urllib.request, "url2pathname", converter)
    assert (
        utils._file_uri_to_path(urlparse(f"file://{authority}/dir/image%20name.png"))
        == "decoded"
    )
    converter.assert_called_once_with("/dir/image%20name.png")


def test_shared_file_uri_preserves_windows_unc_authority(monkeypatch):
    from urllib.parse import urlparse
    from lancedb.embeddings import utils

    monkeypatch.setattr(utils, "os", SimpleNamespace(name="nt"))
    converter = Mock(return_value="decoded UNC")
    monkeypatch.setattr(utils.urllib.request, "url2pathname", converter)
    path = utils._file_uri_to_path(urlparse("file://server/share/image%20name.png"))
    assert path == "decoded UNC"
    converter.assert_called_once_with("//server/share/image%20name.png")


@pytest.mark.parametrize("cls", [OpenClipEmbeddings, SigLipEmbeddings])
@pytest.mark.parametrize(
    "path", [r"C:\images\photo #1%.png", "D:/images/photo #1%.png", r"C:photo.png"]
)
@pytest.mark.parametrize("allow_image_downloads", [True, False])
def test_windows_image_paths_do_not_download(
    cls, path, allow_image_downloads, monkeypatch
):
    Image = pytest.importorskip("PIL.Image")
    provider = cls.model_construct(allow_image_downloads=allow_image_downloads)
    # Simulate Windows without changing os.name for pytest or pathlib.
    monkeypatch.setattr(
        f"{cls.__module__}.os",
        SimpleNamespace(name="nt", path=ntpath, PathLike=os.PathLike),
    )
    open_image = Mock(return_value=Image.new("RGB", (4, 4), color="red"))
    monkeypatch.setattr(Image, "open", open_image)
    fetch = Mock(side_effect=AssertionError("Local paths must not be downloaded"))
    monkeypatch.setattr(cls, "_fetch_image_url", fetch)

    with provider._to_pil(path) as image:
        assert image.size == (4, 4)

    open_image.assert_called_once_with(path)
    fetch.assert_not_called()


@pytest.mark.parametrize(
    "options",
    [
        {"image_download_timeout": 0},
        {"image_download_timeout": -1},
        {"image_download_timeout": float("inf")},
        {"image_download_timeout": float("nan")},
        {"image_download_timeout": True},
        {"image_download_timeout": False},
        {"image_download_max_bytes": 0},
        {"image_download_max_bytes": -1},
        {"image_download_max_bytes": True},
        {"image_download_max_bytes": False},
    ],
)
@pytest.mark.parametrize("cls", PROVIDERS)
def test_invalid_download_configuration(cls, options):
    # Validation fails in the base __init__, before model dependencies are loaded.
    with pytest.raises(ValidationError):
        cls(**options)


@pytest.mark.parametrize(
    "kwargs,match",
    [
        ({"timeout": True}, "timeout must be positive and finite"),
        ({"timeout": False}, "timeout must be positive and finite"),
        ({"max_bytes": True}, "max_bytes must be a positive integer"),
        ({"max_bytes": False}, "max_bytes must be a positive integer"),
    ],
)
def test_url_retrieve_rejects_bool_limits(kwargs, match):
    with pytest.raises(ValueError, match=match):
        url_retrieve("http://127.0.0.1:1/nope", **kwargs)


def test_download_configuration_roundtrips_through_metadata():
    from lancedb.embeddings import EmbeddingFunctionConfig, EmbeddingFunctionRegistry

    registry = EmbeddingFunctionRegistry.get_instance()
    func = JinaEmbeddings.create(
        allow_image_downloads=False,
        image_download_timeout=2,
        image_download_max_bytes=1024,
    )
    metadata = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column="image", vector_column="vector", function=func
            )
        ]
    )
    restored = registry.parse_functions(metadata)["vector"].function
    assert restored.allow_image_downloads is False
    assert restored.image_download_timeout == 2
    assert restored.image_download_max_bytes == 1024


@pytest.fixture
def colpali_embedder(monkeypatch):
    # Exercise the source embedding retry entry point without loading a model.
    def embed_images(self, images):
        with self._prepare_images(images)[0] as image:
            assert image.size == (4, 4)
        return [[[1.0]]]

    monkeypatch.setattr(ColPaliEmbeddings, "generate_image_embeddings", embed_images)
    return ColPaliEmbeddings.model_construct(max_retries=2)


@pytest.mark.parametrize(
    "path,error,message",
    [
        ("/large", ValueError, "maximum size"),
        (
            "/redirect-unsupported",
            ValueError,
            "Could not follow image download redirect",
        ),
        ("/not-found", HTTPError, "404"),
    ],
)
def test_colpali_does_not_retry_permanent_download_failures(
    colpali_embedder, image_server, monkeypatch, path, error, message
):
    url, requests = image_server
    colpali_embedder.image_download_max_bytes = 32
    sleep = Mock()
    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", sleep)
    with pytest.raises(error, match=message) as exc:
        colpali_embedder.compute_source_embeddings_with_retry([url + path])
    if isinstance(exc.value, HTTPError):
        assert exc.value.code == 404
        assert exc.value.closed
    assert requests == [path]
    sleep.assert_not_called()


@pytest.mark.parametrize("path", ["/unavailable-once", "/slow-body-once"])
def test_colpali_retries_transient_download_failures(
    colpali_embedder, image_server, monkeypatch, path
):
    url, requests = image_server
    colpali_embedder.image_download_timeout = 0.25
    sleep = Mock()
    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", sleep)
    assert colpali_embedder.compute_source_embeddings_with_retry([url + path]) == [
        [[1.0]]
    ]
    assert requests == [path, path]
    sleep.assert_called_once()


@pytest.mark.parametrize("download", [False, True])
def test_colpali_detaches_images_from_owned_streams(image_bytes, monkeypatch, download):
    Image = pytest.importorskip("PIL.Image")
    provider = ColPaliEmbeddings.model_construct()
    monkeypatch.setattr(
        ColPaliEmbeddings, "_fetch_image_url", lambda self, url: image_bytes
    )
    streams = []
    original_open = Image.open

    def record(stream):
        streams.append(stream)
        return original_open(stream)

    monkeypatch.setattr(Image, "open", record)
    source = "https://example.com/image.png" if download else image_bytes
    with Image.new("RGB", (1, 1)) as supplied:
        prepared, existing = provider._prepare_images([source, supplied])
        with prepared:
            assert streams[0].closed
            assert prepared.getpixel((0, 0)) == (255, 0, 0)
        assert existing is supplied
        assert supplied.getpixel((0, 0)) == (0, 0, 0)


@pytest.mark.parametrize("authority", ["", "localhost", "LOCALHOST"])
def test_colpali_local_file_uri_authorities(authority, image_bytes, tmp_path):
    provider = ColPaliEmbeddings.model_construct()
    path = tmp_path / "sample image.png"
    path.write_bytes(image_bytes)
    uri = path.as_uri().replace("file://", f"file://{authority}", 1)
    with prepare_image(provider, uri) as image:
        assert image.size == (4, 4)


def test_colpali_file_uri_authority_is_not_dropped(monkeypatch):
    import lancedb.embeddings.colpali as colpali

    Image = pytest.importorskip("PIL.Image")
    provider = ColPaliEmbeddings.model_construct()
    open_image = Mock(return_value=Image.new("RGB", (4, 4)))
    monkeypatch.setattr(Image, "open", open_image)
    monkeypatch.setattr(colpali, "os", SimpleNamespace(name="posix"))
    with pytest.raises(ValueError, match="authority must be localhost"):
        prepare_image(provider, "file://server/share/photo.png")
    open_image.assert_not_called()

    monkeypatch.setattr(colpali, "os", SimpleNamespace(name="nt"))
    convert_path = Mock(return_value=r"\\server\share\photo.png")
    monkeypatch.setattr(colpali, "url2pathname", convert_path)
    with prepare_image(provider, "file://server/share/photo.png") as image:
        assert image.size == (4, 4)
    convert_path.assert_called_once_with("//server/share/photo.png")
    open_image.assert_called_once_with(convert_path.return_value)

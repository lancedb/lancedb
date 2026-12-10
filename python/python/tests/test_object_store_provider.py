# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Object store providers registered on a Session for extra URI schemes.

The provider under test comes from a test-only capsule producer compiled into
debug builds. It wraps Lance's local file provider, so a table at
``<SCHEME>:///abs/path`` is stored at ``/abs/path``, but the scheme itself is
unknown to Lance until it is registered.
"""

import functools
import pathlib
import tomllib

import lancedb
import pyarrow as pa
import pytest
from lancedb import _lancedb
from lancedb.permutation import Permutation, permutation_builder

_test_capsule = getattr(_lancedb, "_test_object_store_provider_capsule", None)

pytestmark = pytest.mark.skipif(
    _test_capsule is None,
    reason="the test provider capsule is only compiled into debug builds",
)

SCHEME = "lancedbtestfs"
NUM_ROWS = 24


def _session(scheme: str = SCHEME) -> lancedb.Session:
    registry = lancedb.ObjectStoreRegistry()
    provider = lancedb.ObjectStoreProvider.from_capsule(_test_capsule())
    registry.register_provider(scheme, provider)
    return lancedb.Session(store_registry=registry)


def _uri(path: pathlib.Path, scheme: str = SCHEME) -> str:
    # file:///abs/path (or file:///C:/abs/path) with the test scheme instead.
    return scheme + path.as_uri()[len("file") :]


def _open_table(uri: str, name: str, scheme: str = SCHEME):
    # Module-level so it pickles: a worker would rebuild its own session.
    return lancedb.connect(uri, session=_session(scheme)).open_table(name)


def _connect_namespace(root: str):
    return lancedb.connect(
        namespace_client_impl="dir",
        namespace_client_properties={"root": root},
        session=_session(),
    )


def _open_namespace_table(root: str, name: str):
    # Module-level so it pickles, like _open_table.
    return _connect_namespace(root).open_table(name)


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "db"
    path.mkdir()
    return path


@pytest.fixture
def table(db_path):
    db = lancedb.connect(_uri(db_path), session=_session())
    return db.create_table("t", pa.table({"id": list(range(NUM_ROWS))}))


def test_registry_lists_registered_schemes():
    registry = lancedb.ObjectStoreRegistry()
    assert registry.registered_schemes == []

    provider = lancedb.ObjectStoreProvider.from_capsule(_test_capsule())
    registry.register_provider("ZetaFS", provider)
    registry.register_provider("alpha+fs", provider)
    assert registry.registered_schemes == ["alpha+fs", "zetafs"]

    for bad in ["", "1fs", "my fs", "myfs://"]:
        with pytest.raises(ValueError, match="invalid URI scheme"):
            registry.register_provider(bad, provider)

    session = lancedb.Session(store_registry=registry)
    assert session.store_registry.registered_schemes == ["alpha+fs", "zetafs"]
    assert lancedb.Session().store_registry.registered_schemes == []


def test_connection_writes_and_reads_through_provider(db_path):
    session = _session()
    db = lancedb.connect(_uri(db_path), session=session)
    assert db.uri.startswith(f"{SCHEME}://")

    table = db.create_table("t", pa.table({"id": list(range(NUM_ROWS))}))
    table.add(pa.table({"id": [NUM_ROWS]}))
    assert table.count_rows() == NUM_ROWS + 1
    assert db.table_exists(["t"])

    # The provider stored the table in the directory the URI names.
    assert (db_path / "t.lance").is_dir()

    reopened = lancedb.connect(_uri(db_path), session=session).open_table("t")
    assert sorted(reopened.to_arrow()["id"].to_pylist()) == list(range(NUM_ROWS + 1))


def test_provider_registered_after_connect_is_used(db_path):
    registry = lancedb.ObjectStoreRegistry()
    session = lancedb.Session(store_registry=registry)
    registry.register_provider(
        SCHEME, lancedb.ObjectStoreProvider.from_capsule(_test_capsule())
    )
    db = lancedb.connect(_uri(db_path), session=session)
    db.create_table("t", pa.table({"id": [1, 2, 3]}))
    assert db.open_table("t").count_rows() == 3


def test_unregistered_scheme_is_refused(db_path):
    with pytest.raises(Exception, match=SCHEME):
        lancedb.connect(_uri(db_path)).create_table("t", pa.table({"id": [1]}))


def test_permutation_reads_through_provider(table, db_path):
    expected = list(range(NUM_ROWS))

    identity = Permutation.identity(table)
    assert [row["id"] for batch in identity.iter(5) for row in batch] == expected

    plan_db = lancedb.connect(_uri(db_path), session=_session())
    plan = permutation_builder(table).shuffle(seed=7).persist(plan_db, "plan").execute()
    assert (db_path / "plan.lance").is_dir()
    shuffled = Permutation.from_tables(table, plan)
    ids = [
        row["id"] for batch in shuffled.iter(5, skip_last_batch=False) for row in batch
    ]
    assert sorted(ids) == expected
    assert ids != expected


# "s3a" has no built-in provider in Lance or pylance, and get_uri_scheme()
# reports it as "s3", so it checks that the scheme is matched as registered.
@pytest.mark.parametrize("scheme", [SCHEME, "s3a"])
@pytest.mark.parametrize("block_size", [None, 4])
def test_streaming_dataset_reads_through_provider(db_path, scheme, block_size):
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    uri = _uri(db_path, scheme)
    table = lancedb.connect(uri, session=_session(scheme)).create_table(
        "t", pa.table({"id": list(range(NUM_ROWS))})
    )
    factory = functools.partial(_open_table, uri, scheme=scheme)
    ds = StreamingDataset(
        table, block_size=block_size, shuffle=False, connection_factory=factory
    )
    assert [row["id"] for row in ds] == list(range(NUM_ROWS))


# A namespace connection's URI is namespace://<impl>, so only the table's own
# location shows that it is stored under the provider's scheme.
@pytest.mark.parametrize("block_size", [None, 4])
def test_streaming_dataset_reads_namespace_table_through_provider(db_path, block_size):
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    root = _uri(db_path)
    table = _connect_namespace(root).create_table(
        "t", pa.table({"id": list(range(NUM_ROWS))})
    )
    assert table.uri.startswith(f"{SCHEME}://")
    factory = functools.partial(_open_namespace_table, root)
    ds = StreamingDataset(
        table, block_size=block_size, shuffle=False, connection_factory=factory
    )
    assert [row["id"] for row in ds] == list(range(NUM_ROWS))


def _fingerprint() -> dict:
    return dict(
        part.split("=", 1)
        for part in lancedb.ObjectStoreProvider.BUILD_FINGERPRINT.split(";")
    )


def _capsule_name(**overrides) -> str:
    parts = {**_fingerprint(), **overrides}
    return "lancedb_object_store_provider:" + ";".join(
        f"{key}={value}" for key, value in parts.items()
    )


def _locked_lance_io_versions() -> tuple:
    """lance-io's version and the object_store version it depends on, read
    from the workspace Cargo.lock that this extension was built from."""
    lock_path = pathlib.Path(__file__).resolve().parents[3] / "Cargo.lock"
    packages = tomllib.loads(lock_path.read_text())["package"]
    (lance_io,) = [p for p in packages if p["name"] == "lance-io"]
    (dependency,) = [
        d for d in lance_io["dependencies"] if d.split()[0] == "object_store"
    ]
    # Cargo.lock writes "name version" only when several versions are locked.
    versions = dependency.split()[1:2] or [
        p["version"] for p in packages if p["name"] == "object_store"
    ]
    (object_store,) = versions
    return lance_io["version"], object_store


def test_build_fingerprint_matches_locked_versions():
    lance_io, object_store = _locked_lance_io_versions()
    fingerprint = _fingerprint()
    assert list(fingerprint) == ["lance", "object_store", "rustc"]
    assert fingerprint["lance"] == lance_io
    assert fingerprint["object_store"] == object_store
    assert fingerprint["rustc"]
    assert not fingerprint["rustc"].startswith("rustc")


def test_capsule_named_with_documented_format_is_accepted():
    # from_capsule documents the name as the prefix plus BUILD_FINGERPRINT.
    name = (
        "lancedb_object_store_provider:" + lancedb.ObjectStoreProvider.BUILD_FINGERPRINT
    )
    provider = lancedb.ObjectStoreProvider.from_capsule(_test_capsule(name))
    assert isinstance(provider, lancedb.ObjectStoreProvider)


@pytest.mark.parametrize("part", ["lance", "object_store", "rustc"])
def test_provider_from_other_build_is_refused(part):
    capsule = _test_capsule(_capsule_name(**{part: "0.0.1"}))
    ours = _fingerprint()[part]
    with pytest.raises(ValueError, match="lockstep") as exc:
        lancedb.ObjectStoreProvider.from_capsule(capsule)
    assert f"{part} 0.0.1 (provider) vs {ours} (lancedb)" in str(exc.value)


def test_pylance_provider_capsule_is_refused():
    capsule = _test_capsule("lance_object_store_provider")
    with pytest.raises(ValueError, match="pylance"):
        lancedb.ObjectStoreProvider.from_capsule(capsule)


def test_foreign_capsule_is_refused():
    with pytest.raises(ValueError, match="lancedb_object_store_provider"):
        lancedb.ObjectStoreProvider.from_capsule(_test_capsule("something.else"))
    with pytest.raises(TypeError, match="PyCapsule"):
        lancedb.ObjectStoreProvider.from_capsule(object())

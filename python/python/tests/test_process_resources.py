# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import os
import subprocess
import sys
import textwrap

import pytest

import lancedb
from lancedb import _lancedb
from lancedb.background_loop import LOOP, reset_background_loop


def _run_in_subprocess(code: str, timeout: int = 60) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(path for path in sys.path if path)
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=timeout,
    )


def _assert_subprocess_ok(result: subprocess.CompletedProcess) -> None:
    assert result.returncode == 0, result.stderr or result.stdout


_THREAD_HELPERS = """
import ctypes
import glob
import sys
import threading
import time


def os_thread_names():
    if sys.platform == "linux":
        names = []
        for path in glob.glob("/proc/self/task/*/comm"):
            try:
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    names.append(f.read().strip())
            except OSError:
                pass
        return names
    if sys.platform == "darwin":
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        lib.mach_task_self.restype = ctypes.c_uint
        lib.task_threads.argtypes = [
            ctypes.c_uint,
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.POINTER(ctypes.c_uint),
        ]
        lib.pthread_from_mach_thread_np.restype = ctypes.c_void_p
        lib.pthread_from_mach_thread_np.argtypes = [ctypes.c_uint]
        lib.pthread_getname_np.argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_size_t,
        ]
        lib.mach_port_deallocate.argtypes = [ctypes.c_uint, ctypes.c_uint]
        lib.vm_deallocate.argtypes = [
            ctypes.c_uint,
            ctypes.c_void_p,
            ctypes.c_size_t,
        ]
        task = lib.mach_task_self()
        threads = ctypes.c_void_p()
        count = ctypes.c_uint()
        if lib.task_threads(task, ctypes.byref(threads), ctypes.byref(count)) != 0:
            return []
        names = []
        arr = (ctypes.c_uint * count.value).from_address(threads.value)
        buf = ctypes.create_string_buffer(64)
        for i in range(count.value):
            pt = lib.pthread_from_mach_thread_np(arr[i])
            if pt:
                buf.value = b""
                lib.pthread_getname_np(pt, buf, 64)
                names.append(buf.value.decode("utf-8", errors="replace"))
            lib.mach_port_deallocate(task, arr[i])
        lib.vm_deallocate(task, threads, count.value * ctypes.sizeof(ctypes.c_uint))
        return names
    return [t.name for t in threading.enumerate()]


def lancedb_thread_snapshot():
    py_names = [t.name for t in threading.enumerate()]
    os_names = os_thread_names()
    all_names = py_names + os_names
    return {
        "bg": [n for n in py_names if n == "LanceDBBackgroundEventLoop"],
        "emb": [n for n in py_names if n.startswith("lancedb-embedding")],
        "tokio": [n for n in os_names if n.startswith("lancedb-tokio")],
        "all": all_names,
    }


def wait_for_no_lancedb_threads(timeout=2.0):
    deadline = time.monotonic() + timeout
    while True:
        snap = lancedb_thread_snapshot()
        if not snap["bg"] and not snap["emb"] and not snap["tokio"]:
            return snap
        if time.monotonic() >= deadline:
            return snap
        time.sleep(0.02)
"""


def test_reset_background_loop_releases_threads_and_reinitializes_lazily():
    code = (
        textwrap.dedent(_THREAD_HELPERS)
        + "\n"
        + textwrap.dedent(
            """
        import asyncio
        import pyarrow as pa
        import lancedb
        from lancedb.background_loop import LOOP, reset_background_loop
        from lancedb.conftest import MockTextEmbeddingFunction
        from lancedb.embeddings import EmbeddingFunctionConfig, get_registry

        initial = lancedb_thread_snapshot()
        assert initial["bg"] == []
        assert initial["emb"] == []
        assert initial["tokio"] == []
        assert LOOP.thread is None
        assert LOOP.loop is None

        registry = get_registry()
        func = MockTextEmbeddingFunction.create()
        metadata = registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text",
                    vector_column="vector",
                    function=func,
                )
            ]
        )
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("text", pa.string()),
                pa.field("vector", pa.list_(pa.float32(), 10)),
            ],
            metadata=metadata,
        )

        async def run_async_cycle(table_name):
            async with await lancedb.connect_async("memory://") as adb:
                assert adb.is_open()
                atbl = await adb.create_table(table_name, schema=schema)
                await atbl.add(
                    [
                        {"id": 1, "text": "hello world one"},
                        {"id": 2, "text": "goodbye world two"},
                    ]
                )
                rows = await (await atbl.search("hello world")).limit(1).to_arrow()
                assert rows.num_rows == 1
            assert not adb.is_open()

        def run_sync_cycle(table_name):
            with lancedb.connect("memory://") as db:
                tbl = db.create_table(table_name, schema=schema)
                tbl.add(
                    [
                        {"id": 1, "text": "alpha beta gamma"},
                        {"id": 2, "text": "delta epsilon zeta"},
                    ]
                )
                rows = tbl.search("alpha beta").limit(1).to_arrow()
                assert rows.num_rows == 1

        run_sync_cycle("sync_items_1")
        asyncio.run(run_async_cycle("async_items_1"))

        active = lancedb_thread_snapshot()
        assert LOOP.thread is not None and LOOP.thread.is_alive()
        assert len(active["bg"]) == 1
        assert len(active["emb"]) >= 1
        if sys.platform in ("linux", "darwin"):
            assert len(active["tokio"]) >= 1

        reset_background_loop()

        assert LOOP.thread is None
        assert LOOP.loop is None
        after_reset = wait_for_no_lancedb_threads()
        assert after_reset["bg"] == []
        assert after_reset["emb"] == []
        assert after_reset["tokio"] == []

        # Second cycle lazily re-initializes all pools and completes cleanly.
        run_sync_cycle("sync_items_2")
        asyncio.run(run_async_cycle("async_items_2"))

        restarted = lancedb_thread_snapshot()
        assert LOOP.thread is not None and LOOP.thread.is_alive()
        assert len(restarted["bg"]) == 1
        assert len(restarted["emb"]) >= 1
        if sys.platform in ("linux", "darwin"):
            assert len(restarted["tokio"]) >= 1

        reset_background_loop()
        assert LOOP.thread is None
        assert LOOP.loop is None
        after_second_reset = wait_for_no_lancedb_threads()
        assert after_second_reset["bg"] == []
        assert after_second_reset["emb"] == []
        assert after_second_reset["tokio"] == []
        print("WORKLOAD_COMPLETED")
        """
        )
    )
    result = _run_in_subprocess(code)
    _assert_subprocess_ok(result)
    assert "WORKLOAD_COMPLETED" in result.stdout


def test_repeated_reset_cycles_sequential_and_concurrent():
    code = (
        textwrap.dedent(_THREAD_HELPERS)
        + "\n"
        + textwrap.dedent(
            """
        import asyncio
        import threading
        import pyarrow as pa
        import lancedb
        from lancedb.background_loop import LOOP, reset_background_loop
        from lancedb.conftest import MockTextEmbeddingFunction
        from lancedb.embeddings import EmbeddingFunctionConfig, get_registry

        func = MockTextEmbeddingFunction.create()
        metadata = get_registry().get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text",
                    vector_column="vector",
                    function=func,
                )
            ]
        )
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("text", pa.string()),
                pa.field("vector", pa.list_(pa.float32(), 10)),
            ],
            metadata=metadata,
        )

        # Repeated sequential cycles including an idempotent second reset.
        reset_background_loop()
        for idx in range(3):
            with lancedb.connect("memory://") as db:
                tbl = db.create_table(f"seq_{idx}", schema=schema)
                tbl.add([{"id": idx, "text": f"sequential row {idx} extra"}])
                assert tbl.search("sequential").limit(1).to_arrow().num_rows == 1

            async def async_step():
                async with await lancedb.connect_async("memory://") as adb:
                    atbl = await adb.create_table(f"aseq_{idx}", schema=schema)
                    await atbl.add([{"id": idx, "text": f"async row {idx} extra"}])
                    assert (
                        await (await atbl.search("async row")).limit(1).to_arrow()
                    ).num_rows == 1

            asyncio.run(async_step())
            reset_background_loop()
            reset_background_loop()
            assert LOOP.thread is None
            snap = wait_for_no_lancedb_threads()
            assert snap["bg"] == []
            assert snap["emb"] == []
            assert snap["tokio"] == []

        # Concurrent workers followed by reset and another concurrent wave.
        for wave in range(2):
            errors = []
            lock = threading.Lock()
            barrier = threading.Barrier(4)

            def worker(worker_id):
                try:
                    barrier.wait(timeout=10)
                    with lancedb.connect("memory://") as db:
                        tbl = db.create_table(
                            f"w_{wave}_{worker_id}",
                            [{"id": worker_id, "vector": [1.0, 2.0]}],
                        )
                        assert len(tbl.search([1.0, 2.0]).limit(1).to_list()) == 1
                except BaseException as exc:
                    with lock:
                        errors.append(repr(exc))

            threads = [
                threading.Thread(target=worker, args=(i,)) for i in range(4)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=20)
            assert all(not t.is_alive() for t in threads)
            assert errors == []
            reset_background_loop()
            assert LOOP.thread is None
            snap = wait_for_no_lancedb_threads()
            assert snap["bg"] == []
            assert snap["emb"] == []
            assert snap["tokio"] == []
        print("WORKLOAD_COMPLETED")
        """
        )
    )
    result = _run_in_subprocess(code)
    _assert_subprocess_ok(result)
    assert "WORKLOAD_COMPLETED" in result.stdout


def test_reset_background_loop_from_inside_loop_raises_runtime_error():
    async def call_reset():
        reset_background_loop()

    with pytest.raises(RuntimeError, match="background event loop"):
        LOOP.run(call_reset())

    # LOOP remains usable after the rejected call.
    assert LOOP.run(asyncio.sleep(0, result="ok")) == "ok"


@pytest.mark.parametrize(
    "bad_timeout",
    [-1.0, -0.001, float("nan"), float("inf"), float("-inf"), 1e12, 1e19, 1e100],
)
def test_invalid_timeout_raises_value_error(bad_timeout):
    with pytest.raises(ValueError):
        reset_background_loop(timeout=bad_timeout)
    with pytest.raises(ValueError):
        LOOP.stop(timeout=bad_timeout)
    with pytest.raises(ValueError):
        _lancedb.shutdown_runtime(bad_timeout)


@pytest.mark.parametrize("bad_type", [True, False, None])
def test_invalid_timeout_type_raises_type_error(bad_type):
    with pytest.raises(TypeError):
        reset_background_loop(timeout=bad_type)
    with pytest.raises(TypeError):
        LOOP.stop(timeout=bad_type)
    with pytest.raises(TypeError):
        _lancedb.shutdown_runtime(bad_type)


def test_stop_unblocks_in_flight_run_and_recovers_after_timeout():
    import concurrent.futures
    import threading

    # Stopping while a task awaits unblocks the caller without hanging.
    started = threading.Event()
    caller_result: list[object] = []

    async def waiting_task():
        started.set()
        await asyncio.sleep(10.0)

    def caller():
        try:
            caller_result.append(LOOP.run(waiting_task()))
        except BaseException as exc:
            caller_result.append(exc)

    caller_thread = threading.Thread(target=caller)
    caller_thread.start()
    assert started.wait(timeout=5.0)
    LOOP.stop(timeout=5.0)
    caller_thread.join(timeout=5.0)
    assert not caller_thread.is_alive()
    assert len(caller_result) == 1
    assert isinstance(caller_result[0], concurrent.futures.CancelledError)

    # Zero timeout when idle recovers cleanly on retry, and a blocked callback
    # timeout preserves _stopping_thread instead of spawning a duplicate thread.
    LOOP.run(asyncio.sleep(0))
    try:
        LOOP.stop(timeout=0.0)
    except RuntimeError:
        pass
    reset_background_loop(timeout=5.0)

    block_enter = threading.Event()
    block_release = threading.Event()

    async def blocking_coro():
        block_enter.set()
        block_release.wait(timeout=5.0)

    blocker = threading.Thread(target=lambda: LOOP.run(blocking_coro()))
    blocker.start()
    assert block_enter.wait(timeout=5.0)

    try:
        with pytest.raises(RuntimeError, match="did not exit"):
            LOOP.stop(timeout=0.01)

        coro = asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="still stopping"):
            LOOP.run(coro)
    finally:
        block_release.set()
        blocker.join(timeout=5.0)

    assert not blocker.is_alive()
    reset_background_loop(timeout=5.0)
    assert LOOP.run(asyncio.sleep(0, result="ok")) == "ok"
    reset_background_loop(timeout=5.0)


@pytest.mark.asyncio
async def test_reset_inside_tokio_worker_thread_raises_runtime_error():
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import threading
    from lancedb.remote import ClientConfig, HeaderProvider

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"tables": []}')

        def log_message(self, format, *args):
            return

    captured_errors: list[Exception] = []

    class ReentrantResetProvider(HeaderProvider):
        def get_headers(self):
            for fn in (reset_background_loop, _lancedb.shutdown_runtime):
                try:
                    fn()
                except Exception as exc:
                    captured_errors.append(exc)
            return {}

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    try:
        port = server.server_address[1]
        async with await lancedb.connect_async(
            "db://test",
            api_key="test-key",
            host_override=f"http://127.0.0.1:{port}",
            client_config=ClientConfig(header_provider=ReentrantResetProvider()),
        ) as db:
            result = await db.list_tables()
            assert result.tables == []
    finally:
        server.shutdown()
        server_thread.join(timeout=5.0)
        server.server_close()

    assert len(captured_errors) == 2
    assert all(isinstance(err, RuntimeError) for err in captured_errors)
    reset_background_loop()


@pytest.mark.asyncio
@pytest.mark.parametrize("raise_error", [False, True])
async def test_async_connection_context_manager(raise_error):
    conn_ref = None
    if raise_error:
        with pytest.raises(ValueError, match="boom"):
            async with await lancedb.connect_async("memory://") as db:
                conn_ref = db
                assert db.is_open()
                await db.create_table("items", [{"id": 1, "vector": [1.0, 2.0]}])
                raise ValueError("boom")
    else:
        async with await lancedb.connect_async("memory://") as db:
            conn_ref = db
            assert db.is_open()
            tbl = await db.create_table("items", [{"id": 1, "vector": [1.0, 2.0]}])
            assert await tbl.count_rows() == 1

    assert conn_ref is not None
    assert not conn_ref.is_open()
    with pytest.raises(RuntimeError, match="is closed"):
        await conn_ref.list_tables()


def test_reset_from_inside_embedding_executor_raises_runtime_error():
    from lancedb.background_loop import embedding_executor

    with pytest.raises(RuntimeError, match="embedding executor"):
        embedding_executor().submit(reset_background_loop).result(timeout=5.0)
    reset_background_loop()


def test_reset_does_not_hang_on_cancelled_async_embedding_and_shuts_down_tokio():
    code = (
        textwrap.dedent(_THREAD_HELPERS)
        + "\n"
        + textwrap.dedent(
            """
        import asyncio
        import threading
        import time
        import warnings
        import pyarrow as pa
        import lancedb
        from lancedb.background_loop import LOOP, reset_background_loop
        from lancedb.embeddings import (
            EmbeddingFunctionConfig,
            TextEmbeddingFunction,
            get_registry,
        )

        embedding_started = threading.Event()
        release_embedding = threading.Event()
        registry = get_registry()

        @registry.register("blocking-query-test")
        class BlockingQueryEmbeddingFunction(TextEmbeddingFunction):
            def ndims(self):
                return 2

            def generate_embeddings(self, texts):
                return [[1.0, 0.0] for _ in texts]

            def compute_query_embeddings(self, query, *args, **kwargs):
                embedding_started.set()
                release_embedding.wait(timeout=10.0)
                return [[1.0, 0.0]]

        func = BlockingQueryEmbeddingFunction.create()
        metadata = registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text",
                    vector_column="vector",
                    function=func,
                )
            ]
        )
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("text", pa.string()),
                pa.field("vector", pa.list_(pa.float32(), 2)),
            ],
            metadata=metadata,
        )

        async def run_cancelled_search():
            async with await lancedb.connect_async("memory://") as adb:
                atbl = await adb.create_table("items", schema=schema)
                await atbl.add([{"id": 1, "text": "hello world"}])
                search_task = asyncio.create_task(atbl.search("hello"))
                while not embedding_started.is_set():
                    await asyncio.sleep(0.01)
                search_task.cancel()
                try:
                    await search_task
                except asyncio.CancelledError:
                    pass
            assert not adb.is_open()

        try:
            asyncio.run(run_cancelled_search())
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                start = time.monotonic()
                reset_background_loop(timeout=0.1)
                elapsed = time.monotonic() - start

            assert elapsed < 2.0, f"reset blocked for {elapsed:.2f}s"
            assert any(
                issubclass(w.category, RuntimeWarning)
                and "embedding executor" in str(w.message)
                for w in caught
            ), f"expected RuntimeWarning, got {[str(w.message) for w in caught]}"
            assert LOOP.thread is None
            assert LOOP.loop is None
            assert lancedb_thread_snapshot()["bg"] == []
            if sys.platform in ("linux", "darwin"):
                deadline = time.monotonic() + 2.0
                snap = lancedb_thread_snapshot()
                while time.monotonic() < deadline and snap["tokio"]:
                    time.sleep(0.02)
                    snap = lancedb_thread_snapshot()
                assert snap["tokio"] == []
        finally:
            release_embedding.set()

        after_release = wait_for_no_lancedb_threads()
        assert after_release["bg"] == []
        assert after_release["emb"] == []
        assert after_release["tokio"] == []

        with lancedb.connect("memory://") as db:
            tbl = db.create_table("recovered", [{"id": 1, "vector": [1.0, 2.0]}])
            assert tbl.count_rows() == 1
        reset_background_loop()
        print("WORKLOAD_COMPLETED")
        """
        )
    )
    result = _run_in_subprocess(code)
    _assert_subprocess_ok(result)
    assert "WORKLOAD_COMPLETED" in result.stdout

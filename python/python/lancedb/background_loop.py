# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import concurrent.futures
import inspect
import math
import os
import threading
import time
import warnings

from . import _lancedb

__all__ = ["reset_background_loop"]

_MAX_TIMEOUT = min(float(threading.TIMEOUT_MAX), 1_000_000_000.0)


def _validate_timeout(timeout: float) -> float:
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError("timeout must be a real number")
    value = float(timeout)
    if not math.isfinite(value) or value < 0.0 or value > _MAX_TIMEOUT:
        raise ValueError(
            f"timeout must be a finite number between 0 and {_MAX_TIMEOUT}"
        )
    return value


def _close_unscheduled(future: object) -> None:
    if inspect.iscoroutine(future):
        future.close()


class BackgroundEventLoop:
    """
    A background event loop that can run futures.

    Used to bridge sync and async code, without messing with users event loops.

    The loop and its thread are created by the first call to :meth:`run`, not
    by constructing this object, so importing lancedb does not leave an idle
    background thread behind.
    """

    def __init__(self):
        self.loop: asyncio.AbstractEventLoop | None = None
        self.thread: threading.Thread | None = None
        self._stopping_thread: threading.Thread | None = None
        self._start_lock = threading.Lock()

    def _run_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        try:
            loop.run_forever()
            pending = [task for task in asyncio.all_tasks(loop) if not task.done()]
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()

    def _start_locked(self) -> asyncio.AbstractEventLoop:
        if self._stopping_thread is not None:
            if self._stopping_thread.is_alive():
                raise RuntimeError("Background event loop is still stopping")
            self._stopping_thread = None
        loop = self.loop
        if loop is not None:
            return loop
        loop = asyncio.new_event_loop()
        thread = threading.Thread(
            target=self._run_loop,
            args=(loop,),
            name="LanceDBBackgroundEventLoop",
            daemon=True,
        )
        thread.start()
        # Publish the loop first and the thread last under _start_lock so
        # callers cannot observe a half-initialized loop/thread pair.
        self.loop = loop
        self.thread = thread
        return loop

    def _start(self) -> asyncio.AbstractEventLoop:
        loop = self.loop
        if loop is not None:
            return loop
        with self._start_lock:
            return self._start_locked()

    def _reset_after_fork(self):
        # Threads do not survive fork(). Reset to the unstarted state without
        # calling into the inherited loop or thread: the thread is gone, and
        # it may have held _start_lock when the fork happened. A fresh lock
        # lets the child start a new loop on its first run().
        self.loop = None
        self.thread = None
        self._stopping_thread = None
        self._start_lock = threading.Lock()

    def stop(self, timeout: float = 5.0) -> None:
        """Stop the background event loop thread and close its event loop.

        Parameters
        ----------
        timeout : float, default 5.0
            Maximum time in seconds to wait for the background thread to exit.

        Raises
        ------
        TypeError
            If ``timeout`` is not a real number (including booleans or ``None``).
        ValueError
            If ``timeout`` is negative, NaN, infinite, or exceeds the platform
            threading timeout limit.
        RuntimeError
            If called from inside the background event loop thread, or if the
            background thread does not exit within ``timeout``.
        """
        timeout = _validate_timeout(timeout)
        deadline = time.monotonic() + timeout
        current = threading.current_thread()
        if current is self.thread or current is self._stopping_thread:
            raise RuntimeError(
                "Cannot stop the background event loop from inside its own thread"
            )
        with self._start_lock:
            if current is self.thread or current is self._stopping_thread:
                raise RuntimeError(
                    "Cannot stop the background event loop from inside its own thread"
                )
            if self.loop is not None or self.thread is not None:
                loop = self.loop
                thread = self.thread
                self.loop = None
                self.thread = None
                if thread is not None:
                    self._stopping_thread = thread
                if loop is not None and not loop.is_closed():
                    try:
                        loop.call_soon_threadsafe(loop.stop)
                    except RuntimeError:
                        pass
            stopping = self._stopping_thread

        if stopping is None:
            return
        stopping.join(timeout=max(0.0, deadline - time.monotonic()))
        if stopping.is_alive():
            raise RuntimeError(
                f"Background event loop thread did not exit within {timeout}s"
            )
        with self._start_lock:
            if self._stopping_thread is stopping:
                self._stopping_thread = None

    def run(self, future):
        with self._start_lock:
            try:
                if threading.current_thread() is self.thread:
                    raise RuntimeError(
                        "Cannot run a coroutine on the background event loop "
                        "from inside its own thread"
                    )
                loop = self._start_locked()
                concurrent_future = asyncio.run_coroutine_threadsafe(future, loop)
            except BaseException:
                _close_unscheduled(future)
                raise
        try:
            return concurrent_future.result()
        except BaseException:
            concurrent_future.cancel()
            raise
        finally:
            # The raised exception's traceback holds this frame; dropping the
            # future breaks the cycle that pins every caller frame until GC.
            del concurrent_future


LOOP = BackgroundEventLoop()


_EMBEDDING_EXECUTOR_LOCAL = threading.local()


def _init_embedding_worker() -> None:
    _EMBEDDING_EXECUTOR_LOCAL.active = True


def _new_embedding_executor() -> concurrent.futures.ThreadPoolExecutor:
    return concurrent.futures.ThreadPoolExecutor(
        thread_name_prefix="lancedb-embedding",
        initializer=_init_embedding_worker,
    )


# Embedding functions can block for a long time -- a heavy local model or an
# HTTP request to a remote embeddings API. Running them on asyncio's default
# executor lets them starve the unrelated blocking I/O that shares that pool,
# so they get a dedicated one. See
# https://github.com/lancedb/lancedb/issues/3310.
_EXECUTOR_LOCK = threading.Lock()
_EMBEDDING_EXECUTOR: concurrent.futures.ThreadPoolExecutor | None = None


def embedding_executor() -> concurrent.futures.ThreadPoolExecutor:
    """Return the executor dedicated to running blocking embedding calls."""
    global _EMBEDDING_EXECUTOR
    executor = _EMBEDDING_EXECUTOR
    if executor is not None:
        return executor
    with _EXECUTOR_LOCK:
        if _EMBEDDING_EXECUTOR is None:
            _EMBEDDING_EXECUTOR = _new_embedding_executor()
        return _EMBEDDING_EXECUTOR


def _join_embedding_executor(
    executor: concurrent.futures.ThreadPoolExecutor,
    deadline: float,
) -> None:
    workers = getattr(executor, "_threads", None)
    if workers is not None:
        current = threading.current_thread()
        worker_list = [w for w in list(workers) if w is not current]
        for worker in worker_list:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            worker.join(timeout=remaining)
        timed_out = any(w.is_alive() for w in worker_list)
    else:
        joiner = threading.Thread(
            target=executor.shutdown,
            kwargs={"wait": True},
            daemon=True,
        )
        joiner.start()
        joiner.join(timeout=max(0.0, deadline - time.monotonic()))
        timed_out = joiner.is_alive()
    if timed_out:
        warnings.warn(
            "LanceDB embedding executor worker thread(s) did not exit within the "
            "reset timeout; remaining workers will exit once their in-flight "
            "embedding call finishes.",
            RuntimeWarning,
            stacklevel=3,
        )


def reset_background_loop(timeout: float = 5.0) -> None:
    """Release LanceDB background, embedding, and Tokio runtime threads.

    Stops the shared background event loop thread used by synchronous APIs,
    shuts down the dedicated embedding thread pool, and shuts down the shared
    Rust Tokio runtime. Subsequent LanceDB calls lazily create fresh threads as
    needed.

    Works with both LanceDB Embedded and LanceDB Enterprise connections. Close
    open connections and active operations before calling this function, and do
    not call it from inside the background event loop thread, a Tokio runtime
    worker thread, or an embedding executor worker thread. If a cancelled async
    operation left a synchronous embedding call running past ``timeout``, the
    embedding executor is detached and signalled to shut down, the Tokio
    runtime still shuts down within the timeout budget, and a ``RuntimeWarning``
    is emitted while the remaining worker exits once its call finishes. Calling
    this function releases LanceDB-owned worker threads without exiting Python,
    though external ``lance-core`` pools (such as ``lance-cpu``) and memory
    retained by loaded shared libraries or allocators remain managed at
    process level.

    Parameters
    ----------
    timeout : float, default 5.0
        Maximum time in seconds shared across stopping the background event
        loop thread, shutting down the Tokio runtime, and waiting for embedding
        executor workers to exit.

    Raises
    ------
    TypeError
        If ``timeout`` is not a real number (including booleans or ``None``).
    ValueError
        If ``timeout`` is negative, NaN, infinite, or exceeds the platform
        threading timeout limit.
    RuntimeError
        If called from inside the background event loop thread, a Tokio
        runtime thread, or an embedding executor worker thread, or if the
        background event loop thread does not exit within ``timeout``.

    Examples
    --------
    >>> import lancedb
    >>> from lancedb.background_loop import reset_background_loop
    >>> with lancedb.connect("memory://") as db:
    ...     pass
    >>> reset_background_loop()
    >>> with lancedb.connect("memory://") as db2:
    ...     pass
    """
    global _EMBEDDING_EXECUTOR
    timeout = _validate_timeout(timeout)
    if _lancedb._is_runtime_thread():
        raise RuntimeError(
            "Cannot reset LanceDB background resources from inside "
            "a Tokio runtime thread"
        )
    if getattr(_EMBEDDING_EXECUTOR_LOCAL, "active", False):
        raise RuntimeError(
            "Cannot reset LanceDB background resources from inside "
            "an embedding executor worker thread"
        )
    deadline = time.monotonic() + timeout
    LOOP.stop(timeout=timeout)
    with _EXECUTOR_LOCK:
        executor = _EMBEDDING_EXECUTOR
        _EMBEDDING_EXECUTOR = None
    if executor is not None:
        executor.shutdown(wait=False, cancel_futures=True)
    _lancedb.shutdown_runtime(max(0.0, deadline - time.monotonic()))
    if executor is not None:
        _join_embedding_executor(executor, deadline)


_FORK_WARNED = False


def _reset_after_fork():
    # Threads do not survive fork(), so the loop in LOOP.thread is dead in
    # the child. Reset the singleton in place so existing
    # `from .background_loop import LOOP` references in other modules see
    # the unstarted state and create a fresh loop on their first run(). Do
    # not restart it here: the child may never use LanceDB, and the at-fork
    # handler must not touch the vanished thread or acquire inherited locks.
    # The Rust-side tokio runtime is reset analogously by a pthread_atfork
    # hook installed in the _lancedb extension.
    LOOP._reset_after_fork()
    # The embedding executor's worker threads are dead in the child as well.
    # Reset to None and replace the lock so the next embedding_executor() call
    # lazily builds a fresh pool; we don't shut down the old one, since joining
    # its dead workers could hang.
    global _EMBEDDING_EXECUTOR, _EXECUTOR_LOCK
    _EMBEDDING_EXECUTOR = None
    _EXECUTOR_LOCK = threading.Lock()
    global _FORK_WARNED
    if not _FORK_WARNED:
        _FORK_WARNED = True
        warnings.warn(
            "lancedb fork support is experimental: the internal async "
            "runtime has been reset in the forked child, but a small chance "
            "of deadlock remains if other state was mid-operation at fork "
            "time. The 'forkserver' or 'spawn' multiprocessing start method "
            "is likely a safer alternative.",
            RuntimeWarning,
            stacklevel=2,
        )


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)

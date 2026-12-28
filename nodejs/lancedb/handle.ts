// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

/**
 * Closing native handles while calls on them are still running.
 *
 * A native async method looks up its table or connection when its future is
 * first polled, on another thread and possibly after the JavaScript call has
 * returned. Emptying the handle before that would fail a call that was already
 * made, so the native `close()` only runs once no call uses the handle.
 */

/**
 * Usage of a native handle, stored on the handle itself so that every SDK load
 * sharing the native module sees the same count.
 */
const USAGE = Symbol.for("lancedb.handleUsage");

type Usage = { calls: number; closing: boolean };

type NativeHandle = { [USAGE]?: Usage };

type ClosableHandle<T> = NativeHandle & {
  close(): void;
  /** Another handle to the same resource that is already closed. */
  closedHandle(): T;
};

/**
 * Keep `handle` open until the returned function is called, even if it is
 * closed in the meantime. Values without a `close` method are ignored.
 */
export function holdHandle(handle: unknown): () => void {
  if (
    typeof (handle as { close?: unknown } | undefined)?.close !== "function"
  ) {
    return () => undefined;
  }
  const held = handle as NativeHandle & { close(): unknown };
  held[USAGE] ??= { calls: 0, closing: false };
  const usage = held[USAGE];
  usage.calls += 1;
  return () => {
    usage.calls -= 1;
    if (usage.calls === 0 && usage.closing) {
      held.close();
    }
  };
}

/** Run `call` on `handle`, keeping it open until `call` settles. */
export async function withHandle<H, T>(
  handle: H,
  call: (handle: H) => Promise<T>,
): Promise<T> {
  const release = holdHandle(handle);
  try {
    return await call(handle);
  } finally {
    release();
  }
}

/**
 * Close `handle` and return the handle to use in its place.
 *
 * If calls are still running, `handle` closes after the last one and a closed
 * handle takes its place right away, so later calls fail as usual.
 */
export function closeHandle<H extends ClosableHandle<H>>(handle: H): H {
  const usage = handle[USAGE];
  if (usage === undefined || usage.calls === 0) {
    handle.close();
    return handle;
  }
  usage.closing = true;
  return handle.closedHandle();
}

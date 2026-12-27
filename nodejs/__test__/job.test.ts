// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  Table as ArrowTable,
  Field,
  Schema,
  Utf8,
  tableToIPC,
} from "apache-arrow";
import { Job, type JobEventsOptions } from "../lancedb/job";
import type { Job as NativeJob } from "../lancedb/native";

describe("Job attempt contract", () => {
  test("preserves lineage and unknown detailed states", async () => {
    const inner = {
      jobId: "attempt-2",
      operationId: "attempt-1",
      attempt: 2,
      retryOf: "attempt-1",
      lifecycleState: "future_publication_state",
      sourceTableVersion: 7,
      executionEpoch: 3,
      status: jest.fn().mockResolvedValue("future_publication_state"),
    } as unknown as NativeJob;
    const job = new Job(inner);
    expect(job.jobId).toBe("attempt-2");
    expect(job.operationId).toBe("attempt-1");
    expect(job.attempt).toBe(2);
    expect(job.retryOf).toBe("attempt-1");
    expect(await job.statusTyped()).toBe("future_publication_state");
    expect(job.sourceTableVersion).toBe(7);
    expect(job.executionEpoch).toBe(3);
  });

  test("passes wait deadlines through without cancelling execution", async () => {
    const wait = jest.fn().mockRejectedValue(new Error("Timeout error"));
    const cancel = jest.fn();
    const job = new Job({ wait, cancel } as unknown as NativeJob);
    await expect(job.wait({ timeoutMs: 1 })).rejects.toThrow("Timeout");
    expect(wait).toHaveBeenCalledWith(undefined, 1);
    expect(cancel).not.toHaveBeenCalled();
  });

  test("logs rejected progress observers without waiting for them", async () => {
    const error = new Error("observer failed");
    let reject!: (reason: Error) => void;
    const pending = new Promise<void>((_resolve, rejectPromise) => {
      reject = rejectPromise;
    });
    // Keep Jest running on the old implementation so the missing warning
    // is the regression assertion, not an unrelated unhandled rejection.
    pending.catch(() => undefined);
    const onProgress = jest.fn().mockReturnValue(pending);
    const wait = jest.fn(async (observe: (progress: object) => void) => {
      observe({ state: "in_progress" });
    });
    const job = new Job({ wait } as unknown as NativeJob);
    const warn = jest
      .spyOn(console, "warn")
      .mockImplementation(() => undefined);

    try {
      await expect(job.wait({ onProgress })).resolves.toBeUndefined();
      expect(onProgress).toHaveBeenCalledWith({ state: "in_progress" });
      reject(error);
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(warn).toHaveBeenCalledWith("Job progress callback threw:", error);
    } finally {
      warn.mockRestore();
    }
  });

  test("retry retains the typed result decoder", async () => {
    const successor = {
      waitResult: jest.fn().mockResolvedValue({ value: 7 }),
    } as unknown as NativeJob;
    const inner = {
      retry: jest.fn().mockResolvedValue(successor),
    } as unknown as NativeJob;
    const job = new Job(inner, (value) => (value as { value: number }).value);
    const retry = await job.retry();
    expect(await retry.wait()).toBe(7);
  });

  test("rejects invalid events and history limit values", async () => {
    const events = jest.fn().mockResolvedValue(Buffer.alloc(0));
    const job = new Job({ events } as unknown as NativeJob);

    for (const limit of [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      2 ** 32,
    ]) {
      await expect(job.events({ limit })).rejects.toThrow(RangeError);
      await expect(job.history({ limit }).next()).rejects.toThrow(RangeError);
    }
    expect(events).not.toHaveBeenCalled();

    for (const limit of [undefined, 0, 1, 0xffffffff]) {
      await job.events({ limit });
      await job.history({ limit }).next();
    }
    expect(events).toHaveBeenCalledTimes(8);
    expect(events).toHaveBeenNthCalledWith(1, undefined, undefined, undefined);
    expect(events).toHaveBeenNthCalledWith(2, undefined, undefined, undefined);
    expect(events).toHaveBeenNthCalledWith(3, 0, undefined, undefined);
    expect(events).toHaveBeenNthCalledWith(4, 0, undefined, undefined);
    expect(events).toHaveBeenNthCalledWith(5, 1, undefined, undefined);
    expect(events).toHaveBeenNthCalledWith(6, 1, undefined, undefined);
    expect(events).toHaveBeenNthCalledWith(7, 0xffffffff, undefined, undefined);
    expect(events).toHaveBeenNthCalledWith(8, 0xffffffff, undefined, undefined);
  });

  function eventPage(token: string): Buffer {
    return Buffer.from(
      tableToIPC(
        new ArrowTable(
          new Schema(
            [new Field("state", new Utf8(), true)],
            new Map([["lancedb.job_coordinator.page_token", token]]),
          ),
        ),
        "stream",
      ),
    );
  }

  test("rejects history cycles back to the initial page token", async () => {
    const events = jest
      .fn()
      .mockResolvedValueOnce(eventPage("b"))
      .mockResolvedValueOnce(eventPage("a"))
      .mockResolvedValue(Buffer.alloc(0));
    const job = new Job({ events } as unknown as NativeJob);
    const history = job.history({ pageToken: "a" });
    await history.next();
    await history.next();
    await expect(history.next()).rejects.toThrow(
      "Job history repeated its page token",
    );
    expect(events).toHaveBeenCalledTimes(2);
  });

  test("forwards prototype getters on history options and validates every page", async () => {
    const events = jest.fn().mockResolvedValue(eventPage("page-2"));
    const job = new Job({ events } as unknown as NativeJob);

    class DynamicEventsOptions implements JobEventsOptions {
      private calls = 0;

      get limit(): number {
        this.calls += 1;
        return this.calls === 1 ? 1 : -1;
      }
    }

    const history = job.history(new DynamicEventsOptions());
    const first = await history.next();
    expect(first.done).toBe(false);
    expect(events).toHaveBeenCalledTimes(1);
    expect(events).toHaveBeenNthCalledWith(1, 1, undefined, undefined);

    await expect(history.next()).rejects.toThrow(RangeError);
    expect(events).toHaveBeenCalledTimes(1);
  });

  test("validates non-enumerable limit on history options before calling inner.events", async () => {
    const events = jest.fn().mockResolvedValue(Buffer.alloc(0));
    const job = new Job({ events } as unknown as NativeJob);
    const options: JobEventsOptions = Object.defineProperty({}, "limit", {
      value: -1,
      enumerable: false,
    });

    await expect(job.history(options).next()).rejects.toThrow(RangeError);
    expect(events).not.toHaveBeenCalled();
  });
});

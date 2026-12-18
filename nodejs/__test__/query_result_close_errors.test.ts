// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { HttpError, MetadataCancelledError, QueryResult } from "../lancedb";
import { fromDataToBuffer } from "../lancedb/arrow";
import type { NativeQueryResult, NativeTotalHits } from "../lancedb/native";

class FakeNativeQueryResult {
  constructor(
    private readonly handlers: {
      nextBatch: () => Promise<Buffer | null>;
      close: () => Promise<void>;
      totalHits?: () => NativeTotalHits | null;
      nextPageToken?: () => string | null;
      schema?: () => Buffer;
    },
  ) {}

  nextBatch(): Promise<Buffer | null> {
    return this.handlers.nextBatch();
  }

  totalHits(): NativeTotalHits | null {
    return this.handlers.totalHits?.() ?? null;
  }

  nextPageToken(): string | null {
    return this.handlers.nextPageToken?.() ?? null;
  }

  schema(): Buffer {
    return this.handlers.schema?.() ?? Buffer.alloc(0);
  }

  close(): Promise<void> {
    return this.handlers.close();
  }
}

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe("QueryResult close error preservation", () => {
  it("preserves the primary nextBatch error when native.close() rejects in next()", async () => {
    const primaryError = new Error("query stream failed");
    const closeError = new Error("transport teardown failed");
    let closeCalls = 0;
    let closeSettled = false;

    const native = new FakeNativeQueryResult({
      nextBatch: async () => {
        throw primaryError;
      },
      close: async () => {
        closeCalls += 1;
        await Promise.resolve();
        closeSettled = true;
        throw closeError;
      },
    });

    const result = new QueryResult(native as unknown as NativeQueryResult);

    let nextError: unknown;
    try {
      await result.next();
    } catch (error) {
      nextError = error;
    }

    expect(closeCalls).toBe(1);
    expect(closeSettled).toBe(true);
    expect(nextError).toBe(primaryError);

    let metadataError: unknown;
    try {
      result.metadata();
    } catch (error) {
      metadataError = error;
    }
    expect(metadataError).toBe(primaryError);
    expect(metadataError).toBe(nextError);

    let secondNextError: unknown;
    try {
      await result.next();
    } catch (error) {
      secondNextError = error;
    }
    expect(secondNextError).toBe(primaryError);
    expect(closeCalls).toBe(1);
  });

  it("preserves a materialized LanceError when native.close() rejects in next()", async () => {
    const rawLanceError = new Error(
      'LanceError {"code":"Http","requestId":"req-close-1","statusCode":503}\nupstream unavailable',
    );
    const closeError = new Error("socket close failed");
    let closeCalls = 0;
    let closeSettled = false;

    const native = new FakeNativeQueryResult({
      nextBatch: async () => {
        throw rawLanceError;
      },
      close: async () => {
        closeCalls += 1;
        await Promise.resolve();
        closeSettled = true;
        throw closeError;
      },
    });

    const result = new QueryResult(native as unknown as NativeQueryResult);

    let nextError: unknown;
    try {
      await result.next();
    } catch (error) {
      nextError = error;
    }

    expect(closeCalls).toBe(1);
    expect(closeSettled).toBe(true);
    expect(nextError).toBeInstanceOf(HttpError);
    if (!(nextError instanceof HttpError)) {
      throw nextError;
    }
    expect(nextError.requestId).toBe("req-close-1");
    expect(nextError.statusCode).toBe(503);

    let metadataError: unknown;
    try {
      result.metadata();
    } catch (error) {
      metadataError = error;
    }
    expect(metadataError).toBe(nextError);
  });

  it("preserves the primary error when native.close() rejects during finish()", async () => {
    const firstBatch = await fromDataToBuffer([{ id: 1 }]);
    const primaryError = new Error("second batch failed");
    const closeError = new Error("close failed after finish error");
    let batchReads = 0;
    let closeCalls = 0;
    let closeSettled = false;

    const native = new FakeNativeQueryResult({
      nextBatch: async () => {
        batchReads += 1;
        if (batchReads === 1) {
          return firstBatch;
        }
        throw primaryError;
      },
      close: async () => {
        closeCalls += 1;
        await Promise.resolve();
        closeSettled = true;
        throw closeError;
      },
    });

    const result = new QueryResult(native as unknown as NativeQueryResult);

    let finishError: unknown;
    try {
      await result.finish();
    } catch (error) {
      finishError = error;
    }

    expect(batchReads).toBe(2);
    expect(closeCalls).toBe(1);
    expect(closeSettled).toBe(true);
    expect(finishError).toBe(primaryError);

    let metadataError: unknown;
    try {
      result.metadata();
    } catch (error) {
      metadataError = error;
    }
    expect(metadataError).toBe(primaryError);
    expect(metadataError).toBe(finishError);
  });

  it("preserves MetadataCancelledError when concurrent close() rejects while nextBatch() is in flight", async () => {
    const inFlightBatch = deferred<Buffer | null>();
    const closeGate = deferred<void>();
    const closeError = new Error("concurrent close failed");
    let closeCalls = 0;
    let settledCloseCalls = 0;

    const native = new FakeNativeQueryResult({
      nextBatch: () => inFlightBatch.promise,
      close: async () => {
        const callIndex = ++closeCalls;
        await closeGate.promise;
        settledCloseCalls = callIndex;
        throw closeError;
      },
    });

    const result = new QueryResult(native as unknown as NativeQueryResult);

    const nextPromise = result.next();
    await Promise.resolve();

    const closePromise = result.close();
    const closeRejection = closePromise.catch((error: unknown) => error);

    // Resolve the in-flight batch after close() recorded MetadataCancelledError.
    inFlightBatch.resolve(null);
    await Promise.resolve();
    expect(settledCloseCalls).toBe(0);

    closeGate.resolve();

    let nextError: unknown;
    try {
      await nextPromise;
    } catch (error) {
      nextError = error;
    }

    expect(await closeRejection).toBe(closeError);
    expect(closeCalls).toBe(2);
    expect(settledCloseCalls).toBe(2);
    expect(nextError).toBeInstanceOf(MetadataCancelledError);

    let metadataError: unknown;
    try {
      result.metadata();
    } catch (error) {
      metadataError = error;
    }
    expect(metadataError).toBeInstanceOf(MetadataCancelledError);
    expect(metadataError).toBe(nextError);
  });
});

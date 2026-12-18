// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { MergeInsertBuilder } from "../lancedb";
import { Field, Int32, Schema } from "../lancedb/arrow";
import type { MergeResult, NativeMergeInsertBuilder } from "../lancedb/native";

const SCHEMA = new Schema([new Field("id", new Int32(), false)]);

function makeMockResult(): MergeResult {
  return {
    version: 2,
    numInsertedRows: 1,
    numUpdatedRows: 0,
    numDeletedRows: 0,
    numAttempts: 1,
    numRows: 1,
  };
}

describe("MergeInsertBuilder.execute timeoutMs validation", () => {
  it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 32])(
    "rejects invalid timeoutMs (%p) before calling native execute",
    async (timeoutMs) => {
      const execute = jest.fn<Promise<MergeResult>, unknown[]>();
      const builder = new MergeInsertBuilder(
        { execute } as unknown as NativeMergeInsertBuilder,
        SCHEMA,
      );

      await expect(builder.execute([{ id: 1 }], { timeoutMs })).rejects.toThrow(
        "timeoutMs must be an integer between 0 and 4294967295",
      );
      expect(execute).not.toHaveBeenCalled();
    },
  );

  it.each([undefined, 0, 10_000])(
    "passes valid timeoutMs (%p) through to native execute",
    async (timeoutMs) => {
      const expected = makeMockResult();
      const execute = jest.fn().mockResolvedValue(expected);
      const builder = new MergeInsertBuilder(
        { execute } as unknown as NativeMergeInsertBuilder,
        SCHEMA,
      );

      const result = await builder.execute([{ id: 1 }], { timeoutMs });

      expect(result).toEqual(expected);
      expect(execute).toHaveBeenCalledTimes(1);
      expect(execute).toHaveBeenCalledWith(
        expect.any(Buffer),
        undefined,
        timeoutMs,
        undefined,
      );
    },
  );

  it("uses timeoutMs captured before schema resolution when options are mutated", async () => {
    const expected = makeMockResult();
    const execute = jest.fn().mockResolvedValue(expected);
    let resolveSchema!: (schema: Schema) => void;
    const schemaPromise = new Promise<Schema>((resolve) => {
      resolveSchema = resolve;
    });
    const builder = new MergeInsertBuilder(
      { execute } as unknown as NativeMergeInsertBuilder,
      schemaPromise,
    );
    const options = { timeoutMs: 10_000 };

    const resultPromise = builder.execute([{ id: 1 }], options);
    options.timeoutMs = 2 ** 32;
    resolveSchema(SCHEMA);

    const result = await resultPromise;
    expect(result).toEqual(expected);
    expect(execute).toHaveBeenCalledTimes(1);
    expect(execute).toHaveBeenCalledWith(
      expect.any(Buffer),
      undefined,
      10_000,
      undefined,
    );
  });

  it("reads a timeoutMs getter only once", async () => {
    const expected = makeMockResult();
    const execute = jest.fn().mockResolvedValue(expected);
    const builder = new MergeInsertBuilder(
      { execute } as unknown as NativeMergeInsertBuilder,
      SCHEMA,
    );
    let reads = 0;
    const options = {
      get timeoutMs(): number {
        reads += 1;
        return reads === 1 ? 10_000 : 2 ** 32;
      },
    };

    const result = await builder.execute([{ id: 1 }], options);
    expect(result).toEqual(expected);
    expect(reads).toBe(1);
    expect(execute).toHaveBeenCalledTimes(1);
    expect(execute).toHaveBeenCalledWith(
      expect.any(Buffer),
      undefined,
      10_000,
      undefined,
    );
  });

  it("does not emit unhandledRejection when schema or schemaBytes rejects before early timeoutMs failure", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);
    try {
      const execute = jest.fn<Promise<MergeResult>, unknown[]>();
      const schemaBytesError = new Error("schemaBytes fetch failed");
      const schemaError = new Error("schema fetch failed");

      const bytesBuilder = new MergeInsertBuilder(
        { execute } as unknown as NativeMergeInsertBuilder,
        undefined,
        Promise.reject(schemaBytesError),
      );
      const schemaBuilder = new MergeInsertBuilder(
        { execute } as unknown as NativeMergeInsertBuilder,
        Promise.reject(schemaError),
      );

      await expect(
        bytesBuilder.execute([{ id: 1 }], { timeoutMs: -1 }),
      ).rejects.toThrow(
        "timeoutMs must be an integer between 0 and 4294967295",
      );
      await expect(
        schemaBuilder.execute([{ id: 1 }], { timeoutMs: -1 }),
      ).rejects.toThrow(
        "timeoutMs must be an integer between 0 and 4294967295",
      );

      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(unhandled).toEqual([]);
      expect(execute).not.toHaveBeenCalled();
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("still rejects valid execute calls with the original schemaBytes fetch error", async () => {
    const execute = jest.fn<Promise<MergeResult>, unknown[]>();
    const builder = new MergeInsertBuilder(
      { execute } as unknown as NativeMergeInsertBuilder,
      undefined,
      Promise.reject(new Error("schemaBytes fetch failed")),
    );

    await expect(
      builder.execute([{ id: 1 }], { timeoutMs: 10_000 }),
    ).rejects.toThrow("schemaBytes fetch failed");
    expect(execute).not.toHaveBeenCalled();
  });
});

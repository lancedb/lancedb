// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { spawn } from "node:child_process";
import * as path from "node:path";
import {
  Field,
  Float16,
  Int32,
  type RecordBatch,
  RecordBatchReader,
  Schema,
  tableToIPC,
} from "apache-arrow";
import { makeArrowTable, makeEmptyTable } from "../lancedb/arrow";
import { Scannable } from "../lancedb/scannable";

function makeTable() {
  return makeArrowTable(
    [
      { id: 1, name: "a" },
      { id: 2, name: "b" },
      { id: 3, name: "c" },
    ],
    { vectorColumns: {} },
  );
}

async function makeReader(): Promise<RecordBatchReader> {
  // `RecordBatchReader.from()` returns an unopened reader; `.schema` is only
  // populated after `.open()`. Opening sync readers is synchronous.
  const reader = RecordBatchReader.from(tableToIPC(makeTable()));
  return reader.open() as RecordBatchReader;
}

describe("Scannable", () => {
  describe("fromTable", () => {
    test("reflects schema, numRows, and defaults rescannable=true", async () => {
      const table = makeTable();
      const scannable = await Scannable.fromTable(table);

      expect(scannable.schema).toBe(table.schema);
      expect(scannable.numRows).toBe(table.numRows);
      expect(scannable.rescannable).toBe(true);
    });

    test("throws when opts.numRows does not match table.numRows", async () => {
      await expect(
        Scannable.fromTable(makeTable(), { numRows: 42 }),
      ).rejects.toThrow(/does not match table\.numRows/);
    });

    test("throws when opts.rescannable is false", async () => {
      await expect(
        Scannable.fromTable(makeTable(), { rescannable: false }),
      ).rejects.toThrow(/always rescannable/);
    });
  });

  describe("fromRecordBatchReader", () => {
    test("reflects schema and defaults numRows=null, rescannable=false", async () => {
      const reader = await makeReader();
      const scannable = await Scannable.fromRecordBatchReader(reader);

      expect(scannable.schema).toBe(reader.schema);
      expect(scannable.numRows).toBeNull();
      expect(scannable.rescannable).toBe(false);
    });

    test("honors numRows override", async () => {
      const scannable = await Scannable.fromRecordBatchReader(
        await makeReader(),
        { numRows: 3 },
      );

      expect(scannable.numRows).toBe(3);
      expect(scannable.rescannable).toBe(false);
    });

    test("rescannable: false explicit does not throw", async () => {
      const reader = await makeReader();
      const scannable = await Scannable.fromRecordBatchReader(reader, {
        rescannable: false,
      });
      expect(scannable.rescannable).toBe(false);
    });

    test("throws when opts.rescannable is true", async () => {
      const reader = await makeReader();
      await expect(
        Scannable.fromRecordBatchReader(reader, { rescannable: true }),
      ).rejects.toThrow(/does not accept rescannable/);
    });

    test("throws when opts.rescannable is true even alongside numRows", async () => {
      const reader = await makeReader();
      await expect(
        Scannable.fromRecordBatchReader(reader, {
          numRows: 3,
          rescannable: true,
        }),
      ).rejects.toThrow(/does not accept rescannable/);
    });
  });

  describe("fromIterable", () => {
    test("accepts a sync iterable of batches", async () => {
      const table = makeTable();
      const scannable = await Scannable.fromIterable(
        table.schema,
        table.batches,
      );

      expect(scannable.schema).toBe(table.schema);
      expect(scannable.numRows).toBeNull();
      expect(scannable.rescannable).toBe(false);
    });

    test("accepts an async iterable of batches", async () => {
      const table = makeTable();
      async function* generator(): AsyncGenerator<RecordBatch> {
        for (const batch of table.batches) {
          yield batch;
        }
      }

      const scannable = await Scannable.fromIterable(table.schema, generator());
      expect(scannable.schema).toBe(table.schema);
      expect(scannable.rescannable).toBe(false);
    });

    describe("rescannable: true detection", () => {
      // Replayable inputs: [Symbol.iterator]() / [Symbol.asyncIterator]()
      // returns a fresh iterator each call. Must NOT throw.

      test("Array passes (fresh ArrayIterator each call)", async () => {
        const table = makeTable();
        const scannable = await Scannable.fromIterable(
          table.schema,
          table.batches,
          { rescannable: true },
        );
        expect(scannable.rescannable).toBe(true);
      });

      test("Set passes (fresh SetIterator each call)", async () => {
        const table = makeTable();
        const set = new Set<RecordBatch>(table.batches);
        const scannable = await Scannable.fromIterable(table.schema, set, {
          rescannable: true,
        });
        expect(scannable.rescannable).toBe(true);
      });

      test("closes a fresh sync probe without pulling a batch", async () => {
        const table = makeTable();
        const close = jest.fn(() => ({
          done: true as const,
          value: undefined,
        }));
        const next = jest.fn();
        const replayable: Iterable<RecordBatch> = {
          [Symbol.iterator]() {
            return { next, return: close };
          },
        };
        const scannable = await Scannable.fromIterable(
          table.schema,
          replayable,
          { rescannable: true },
        );
        expect(scannable.rescannable).toBe(true);
        expect(close).toHaveBeenCalledTimes(1);
        expect(next).not.toHaveBeenCalled();
      });

      test("awaits cleanup of a fresh async probe", async () => {
        const failure = new Error("probe cleanup failed");
        const replayable: AsyncIterable<RecordBatch> = {
          [Symbol.asyncIterator]() {
            return {
              next: jest.fn(),
              async return() {
                throw failure;
              },
            };
          },
        };
        await expect(
          Scannable.fromIterable(makeTable().schema, replayable, {
            rescannable: true,
          }),
        ).rejects.toBe(failure);
      });

      test("object with generator method passes (fresh generator each call)", async () => {
        const table = makeTable();
        const replayable: Iterable<RecordBatch> = {
          *[Symbol.iterator]() {
            for (const batch of table.batches) yield batch;
          },
        };
        const scannable = await Scannable.fromIterable(
          table.schema,
          replayable,
          { rescannable: true },
        );
        expect(scannable.rescannable).toBe(true);
      });

      test("empty Array passes (replayable degenerate case)", async () => {
        const schema = makeTable().schema;
        const scannable = await Scannable.fromIterable(
          schema,
          [] as RecordBatch[],
          { rescannable: true },
        );
        expect(scannable.rescannable).toBe(true);
      });

      // One-shot inputs: [Symbol.iterator]() / [Symbol.asyncIterator]()
      // returns the same object, or the input is already-an-iterator.
      // Must throw with a /one-shot/ message.

      test("sync generator throws", async () => {
        const table = makeTable();
        function* generator(): Generator<RecordBatch> {
          for (const batch of table.batches) yield batch;
        }
        const iter = generator();
        await expect(
          Scannable.fromIterable(table.schema, iter, {
            rescannable: true,
          }),
        ).rejects.toThrow(/one-shot/);
        expect(iter.next().value).toBe(table.batches[0]);
      });

      test("async generator throws", async () => {
        const table = makeTable();
        async function* generator(): AsyncGenerator<RecordBatch> {
          for (const batch of table.batches) yield batch;
        }
        const iter = generator();
        await expect(
          Scannable.fromIterable(table.schema, iter, {
            rescannable: true,
          }),
        ).rejects.toThrow(/one-shot/);
        expect((await iter.next()).value).toBe(table.batches[0]);
      });

      test("empty generator throws (one-shot degenerate case)", async () => {
        const schema = makeTable().schema;
        function* generator(): Generator<RecordBatch> {
          // intentionally empty; yields nothing.
        }
        await expect(
          Scannable.fromIterable(schema, generator(), { rescannable: true }),
        ).rejects.toThrow(/one-shot/);
      });

      test("custom self-iterator throws", async () => {
        const table = makeTable();
        const batches = table.batches;
        let i = 0;
        const oneShot: Iterable<RecordBatch> & Iterator<RecordBatch> = {
          [Symbol.iterator]() {
            return this;
          },
          next() {
            if (i >= batches.length) {
              return { done: true, value: undefined };
            }
            return { done: false, value: batches[i++] };
          },
        };
        await expect(
          Scannable.fromIterable(table.schema, oneShot, { rescannable: true }),
        ).rejects.toThrow(/one-shot/);
      });

      test("Array.values() (IterableIterator) throws", async () => {
        const table = makeTable();
        const iter = table.batches.values();
        await expect(
          Scannable.fromIterable(table.schema, iter, { rescannable: true }),
        ).rejects.toThrow(/one-shot/);
      });

      test("raw iterator (only `.next`) throws", async () => {
        const table = makeTable();
        const batches = table.batches;
        let i = 0;
        const rawIter = {
          next(): IteratorResult<RecordBatch> {
            if (i >= batches.length) {
              return { done: true, value: undefined };
            }
            return { done: false, value: batches[i++] };
          },
        };
        await expect(
          Scannable.fromIterable(
            table.schema,
            rawIter as unknown as Iterable<RecordBatch>,
            { rescannable: true },
          ),
        ).rejects.toThrow(/one-shot/);
      });

      // Edge: null/undefined must not crash the detection helper. The
      // null check belongs to `normalizeIterator` and only fires when a
      // scan starts.

      test("null input does not crash detection at construction", async () => {
        const schema = makeTable().schema;
        await expect(
          Scannable.fromIterable(
            schema,
            null as unknown as Iterable<RecordBatch>,
            {
              rescannable: true,
            },
          ),
        ).resolves.toBeDefined();
      });

      test("undefined input does not crash detection at construction", async () => {
        const schema = makeTable().schema;
        await expect(
          Scannable.fromIterable(
            schema,
            undefined as unknown as Iterable<RecordBatch>,
            { rescannable: true },
          ),
        ).resolves.toBeDefined();
      });

      // Default (rescannable omitted) skips the check entirely, so even
      // pathological inputs construct without throwing here.

      test("rescannable omitted skips detection entirely (generator passes)", async () => {
        const table = makeTable();
        function* generator(): Generator<RecordBatch> {
          for (const batch of table.batches) yield batch;
        }
        const scannable = await Scannable.fromIterable(
          table.schema,
          generator(),
        );
        expect(scannable.rescannable).toBe(false);
      });

      test("rescannable: false explicit skips detection entirely (generator passes)", async () => {
        const table = makeTable();
        function* generator(): Generator<RecordBatch> {
          for (const batch of table.batches) yield batch;
        }
        const scannable = await Scannable.fromIterable(
          table.schema,
          generator(),
          { rescannable: false },
        );
        expect(scannable.rescannable).toBe(false);
      });
    });
  });

  describe("fromFactory", () => {
    test("closes an unfinished scan before starting its replacement", async () => {
      const table = makeTable();
      const events: string[] = [];
      async function* batches() {
        events.push("start");
        try {
          yield* table.batches;
        } finally {
          await Promise.resolve();
          events.push("close");
        }
      }

      // Drive the pull callback just as the native consumer would.
      const native = jest.requireActual<typeof import("../lancedb/native.js")>(
        "../lancedb/native.js",
      );
      const { NapiScannable } = native;
      const nativeSpy = jest
        .spyOn(native, "NapiScannable")
        .mockImplementation((...args) => new NapiScannable(...args));
      try {
        await Scannable.fromFactory(table.schema, batches);
        const getNextBatch = nativeSpy.mock.calls[0][3];
        await getNextBatch(true);
        await getNextBatch(true);
        expect(events).toEqual(["start", "close", "start"]);
        expect(await getNextBatch(false)).toBeNull();
      } finally {
        nativeSpy.mockRestore();
      }
    });

    test.each([
      { source: "iterator", cleanupFails: false },
      { source: "serialization", cleanupFails: false },
      { source: "iterator", cleanupFails: true },
      { source: "serialization", cleanupFails: true },
    ])(
      "closes after a $source error (cleanup fails: $cleanupFails)",
      async ({ source, cleanupFails }) => {
        const table = makeTable();
        const failure = new Error(`${source} failed`);
        const invalidBatch = {
          get schema(): Schema {
            throw failure;
          },
        } as RecordBatch;
        const close = jest.fn(async () => {
          if (cleanupFails) {
            throw new Error("cleanup failed");
          }
          return { done: true as const, value: undefined };
        });
        const next = jest
          .fn<Promise<IteratorResult<RecordBatch>>, []>()
          .mockResolvedValueOnce({ done: false, value: table.batches[0] });
        if (source === "iterator") {
          next.mockRejectedValueOnce(failure);
        } else {
          next.mockResolvedValueOnce({ done: false, value: invalidBatch });
        }
        const factory = jest
          .fn<AsyncIterator<RecordBatch> | Iterable<RecordBatch>, []>(
            () => table.batches,
          )
          .mockReturnValueOnce({ next, return: close });

        const native = jest.requireActual<
          typeof import("../lancedb/native.js")
        >("../lancedb/native.js");
        const { NapiScannable } = native;
        const nativeSpy = jest
          .spyOn(native, "NapiScannable")
          .mockImplementation((...args) => new NapiScannable(...args));
        try {
          await Scannable.fromFactory(table.schema, factory);
          const getNextBatch = nativeSpy.mock.calls[0][3];
          expect(await getNextBatch(true)).toBeInstanceOf(Buffer);
          await expect(getNextBatch(false)).rejects.toBe(failure);
          expect(close).toHaveBeenCalledTimes(1);

          expect(await getNextBatch(true)).toBeInstanceOf(Buffer);
          expect(await getNextBatch(false)).toBeNull();
          expect(factory).toHaveBeenCalledTimes(2);
          expect(close).toHaveBeenCalledTimes(1);
        } finally {
          nativeSpy.mockRestore();
        }
      },
    );

    test("defaults rescannable=true and does not invoke the factory eagerly", async () => {
      const table = makeTable();
      const factory = jest.fn(() => table.batches);

      const scannable = await Scannable.fromFactory(table.schema, factory);

      expect(scannable.schema).toBe(table.schema);
      expect(scannable.rescannable).toBe(true);
      expect(factory).not.toHaveBeenCalled();
    });

    test("honors rescannable and numRows overrides", async () => {
      const table = makeTable();
      const scannable = await Scannable.fromFactory(
        table.schema,
        () => table.batches,
        { numRows: 7, rescannable: false },
      );

      expect(scannable.numRows).toBe(7);
      expect(scannable.rescannable).toBe(false);
    });
  });

  describe("validation", () => {
    test.each([-1, 3.5, Number.NaN, Number.MAX_SAFE_INTEGER + 2, 1e20])(
      "rejects invalid numRows %s",
      async (numRows) => {
        const result = Scannable.fromFactory(makeTable().schema, () => [], {
          numRows,
        });
        await expect(result).rejects.toThrow(TypeError);
        await expect(result).rejects.toThrow(/non-negative.*integer/);
      },
    );

    test.each([0, Number.MAX_SAFE_INTEGER])(
      "accepts numRows %s",
      async (numRows) => {
        const scannable = await Scannable.fromFactory(
          makeTable().schema,
          () => [],
          {
            numRows,
          },
        );
        expect(scannable.numRows).toBe(numRows);
      },
    );
  });

  describe("native handle", () => {
    test("exposes a native handle via inner", async () => {
      const scannable = await Scannable.fromTable(makeTable());
      expect(scannable.inner).toBeDefined();
      expect(typeof scannable.inner).toBe("object");
      expect(scannable.inner).not.toBeNull();
    });
  });

  // Schema-variety construction tests. Each asserts that construction
  // succeeds against a richer Arrow schema, which transitively exercises
  // schema serialization and the Rust-side `ipc_file_to_schema` for types
  // beyond flat primitives.
  describe("schema variety", () => {
    test("accepts an empty table", async () => {
      const schema = new Schema([new Field("id", new Int32(), true)]);
      const table = makeEmptyTable(schema);
      const scannable = await Scannable.fromTable(table);

      expect(scannable.numRows).toBe(0);
      expect(scannable.schema).toBe(table.schema);
    });

    test("accepts nested struct and list columns", async () => {
      const table = makeArrowTable(
        [
          { id: 1, point: { x: 0, y: 0 }, tags: ["a", "b"] },
          { id: 2, point: { x: 1, y: 2 }, tags: ["c"] },
        ],
        { vectorColumns: {} },
      );
      const scannable = await Scannable.fromTable(table);

      expect(scannable.schema).toBe(table.schema);
      expect(scannable.numRows).toBe(2);
    });

    test("accepts a FixedSizeList (vector) column", async () => {
      const table = makeArrowTable(
        [
          { id: 1, vec: [1, 2, 3] },
          { id: 2, vec: [4, 5, 6] },
        ],
        { vectorColumns: { vec: { type: new Float16() } } },
      );
      const scannable = await Scannable.fromTable(table);

      expect(scannable.schema).toBe(table.schema);
      expect(scannable.numRows).toBe(2);
    });

    test("accepts a table with many columns", async () => {
      const row: Record<string, number> = {};
      for (let i = 0; i < 50; i++) row[`c${i}`] = i;
      const table = makeArrowTable([row, row], { vectorColumns: {} });
      const scannable = await Scannable.fromTable(table);

      expect(scannable.schema.fields.length).toBe(50);
      expect(scannable.numRows).toBe(2);
    });
  });

  test("does not keep the Node.js event loop alive after construction", async () => {
    const script = `
import { Scannable, makeArrowTable } from "./dist/index.js";

const table = makeArrowTable([{ id: 1, name: "a" }], { vectorColumns: {} });
const scannable = await Scannable.fromTable(table);
if (scannable.numRows !== 1) {
  throw new Error(\`unexpected numRows: \${scannable.numRows}\`);
}
`;

    await new Promise<void>((resolve, reject) => {
      const child = spawn(
        process.execPath,
        ["--input-type=module", "-e", script],
        {
          cwd: path.resolve(__dirname, ".."),
          stdio: ["ignore", "pipe", "pipe"],
        },
      );

      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (chunk) => {
        stdout += chunk.toString();
      });
      child.stderr.on("data", (chunk) => {
        stderr += chunk.toString();
      });

      const timeout = setTimeout(() => {
        child.kill();
        reject(
          new Error(
            `child process did not exit in time\nstdout:\n${stdout}\nstderr:\n${stderr}`,
          ),
        );
      }, 20_000);

      child.on("error", (err) => {
        clearTimeout(timeout);
        reject(err);
      });

      child.on("exit", (code, signal) => {
        clearTimeout(timeout);
        if (signal !== null) {
          reject(
            new Error(
              `child process exited with signal ${signal}\nstdout:\n${stdout}\nstderr:\n${stderr}`,
            ),
          );
          return;
        }
        if (code !== 0) {
          reject(
            new Error(
              `child process exited with code ${code}\nstdout:\n${stdout}\nstderr:\n${stderr}`,
            ),
          );
          return;
        }
        resolve();
      });
    });
  });
});

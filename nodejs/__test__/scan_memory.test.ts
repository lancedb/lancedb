// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as http from "http";
import * as tmp from "tmp";

import { NotSupportedError, connect } from "../lancedb";
import { Field, Int64, Schema } from "../lancedb/arrow";
import { Index } from "../lancedb/indices";
import { type QueryBase, type VectorQuery } from "../lancedb/query";

const OPTIONS = [
  "ioBufferSize",
  "batchReadahead",
  "fragmentReadahead",
  "batchSizeBytes",
] as const;

// biome-ignore lint/suspicious/noExplicitAny: every query builder kind
type AnyQuery = QueryBase<any>;

function setAll(query: AnyQuery): AnyQuery {
  return query
    .ioBufferSize(1024 * 1024)
    .batchReadahead(1)
    .fragmentReadahead(1)
    .batchSizeBytes(4096);
}

// Each terminal call, so an option ignored by one of them shows up.
const TERMINALS: Array<[string, (query: AnyQuery) => Promise<unknown>]> = [
  ["toArray", (query) => query.toArray()],
  ["toArrow", (query) => query.toArrow()],
  [
    "iteration",
    async (query) => {
      for await (const _ of query) {
        // drain
      }
    },
  ],
  ["toResult", async (query) => (await query.toResult()).finish()],
  ["explainPlan", (query) => query.explainPlan(true)],
  ["analyzePlan", (query) => query.analyzePlan()],
  ["outputSchema", (query) => query.outputSchema()],
];

describe("scan memory options", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  async function makeTable() {
    const db = await connect(tmpDir.name);
    const rows = (start: number) =>
      Array.from({ length: 20 }, (_, i) => ({
        id: start + i,
        vector: [start + i, 1],
        text: `robot ${"word ".repeat((start + i) % 5)}doc${start + i}`,
      }));
    const table = await db.createTable("items", rows(0));
    await table.add(rows(20));
    await table.createIndex("text", { config: Index.fts() });
    await table.add(rows(40));
    return table;
  }

  it("rejects invalid values when set and keeps the builder usable", async () => {
    const table = await makeTable();
    const builders: Array<() => AnyQuery> = [
      () => table.query(),
      () => table.query().nearestTo([1, 1]),
      () => table.query().nearestToText("robot"),
      () => table.query().nearestTo([1, 1]).fullTextSearch("robot"),
      () => table.search("robot"),
      () => table.takeOffsets([0, 1]),
    ];
    const typeErrors: unknown[] = [true, "1024", {}, [1]];
    const rangeErrors: unknown[] = [
      0,
      0n,
      -1,
      -1n,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
      1n << 64n,
    ];

    for (const make of builders) {
      for (const option of OPTIONS) {
        const query = make();
        // biome-ignore lint/suspicious/noExplicitAny: invalid input on purpose
        const set = (value: unknown) => query[option](value as any);
        for (const value of typeErrors) {
          expect(() => set(value)).toThrow(TypeError);
        }
        for (const value of rangeErrors) {
          expect(() => set(value)).toThrow(RangeError);
        }
        expect(() => set(0)).toThrow(`${option} must be a positive`);
        expect(set(1)).toBe(query);
        expect(set((1n << 64n) - 1n)).toBe(query);
        expect(set(Number.MAX_SAFE_INTEGER)).toBe(query);
        expect(set(null)).toBe(query);
        expect(set(undefined)).toBe(query);
      }
    }

    // A rejected value is never stored: on a table with an RTE write spec any
    // stored bound would make the query fail.
    const db = await connect(tmpDir.name);
    const rte = await db.createEmptyTable(
      "rte",
      new Schema([new Field("id", new Int64(), false)]),
    );
    await rte.setUnenforcedPrimaryKey("id");
    await rte.enableRTE({ specType: "unsharded" });
    for (const option of OPTIONS) {
      const query = rte.query();
      expect(() => query[option](0)).toThrow(RangeError);
      expect(await query.toArray()).toEqual([]);
    }
  });

  it("passes each option to Embedded execution", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createEmptyTable(
      "rte",
      new Schema([new Field("id", new Int64(), false)]),
    );
    await table.setUnenforcedPrimaryKey("id");
    await table.enableRTE({ specType: "unsharded" });

    // Scans through an RTE reject explicit bounds, so a rejection shows that
    // the option reached execution.
    for (const option of OPTIONS) {
      for (const [, run] of TERMINALS) {
        const rejected = run(table.query()[option](2));
        await expect(rejected).rejects.toThrow(NotSupportedError);
        await expect(rejected).rejects.toThrow("use_rte(false)");

        // Resetting with null, or scanning the base table, succeeds.
        await run(table.query()[option](2)[option](null));
        await run(table.query().useRTE(false)[option](2));
      }

      const page = table.query().paginate(2)[option](2).toPage();
      await expect(page).rejects.toThrow(NotSupportedError);
      await expect(page).rejects.toThrow("use_rte(false)");
      // Without the bound, pagination fails for its own reason on this table.
      const unbounded = table.query().paginate(2)[option](2)[option](null);
      await expect(unbounded.toPage()).rejects.toThrow("cursor pagination");
    }
  });

  it("passes each value to the matching native method", async () => {
    const table = await makeTable();
    const builders: Array<[string, AnyQuery]> = [
      ["plain", table.query()],
      ["vector", table.query().nearestTo([1, 1])],
      ["take", table.takeOffsets([0])],
    ];
    const large = (1n << 63n) + 1n;

    for (const [name, query] of builders) {
      const native = (
        query as unknown as {
          inner: Record<string, (...args: unknown[]) => unknown>;
        }
      ).inner;
      const calls: unknown[][] = [];
      for (const option of OPTIONS) {
        const original = native[option];
        Object.defineProperty(native, option, {
          configurable: true,
          value: (...args: unknown[]) => {
            calls.push([option, ...args]);
            return original.apply(native, args);
          },
        });
      }

      query
        .ioBufferSize(11)
        .batchReadahead(12n)
        .fragmentReadahead(13)
        .batchSizeBytes(large)
        .ioBufferSize(null)
        .fragmentReadahead(undefined);
      expect([name, calls]).toEqual([
        name,
        [
          ["ioBufferSize", 11n],
          ["batchReadahead", 12n],
          ["fragmentReadahead", 13n],
          ["batchSizeBytes", large],
          ["ioBufferSize", undefined],
          ["fragmentReadahead", undefined],
        ],
      ]);
    }
  });

  it("applies batchSizeBytes to Embedded batches", async () => {
    const db = await connect(tmpDir.name);
    const payload = "x".repeat(16 * 1024);
    const table = await db.createTable(
      "wide",
      Array.from({ length: 64 }, (_, id) => ({ id, payload })),
    );
    const batchSizes = async (query: AnyQuery) => {
      const sizes: number[] = [];
      for await (const batch of query) {
        sizes.push(batch.numRows);
      }
      return sizes;
    };

    const unbounded = await batchSizes(table.query());
    const bounded = await batchSizes(table.query().batchSizeBytes(64 * 1024));
    expect(bounded.length).toBeGreaterThan(unbounded.length);
    expect(bounded.reduce((a, b) => a + b, 0)).toBe(64);
    // A target smaller than one row still returns every row.
    const tiny = await batchSizes(table.query().batchSizeBytes(1));
    expect(tiny.reduce((a, b) => a + b, 0)).toBe(64);
    expect(
      await batchSizes(
        table
          .query()
          .batchSizeBytes(64 * 1024)
          .batchSizeBytes(null),
      ),
    ).toEqual(unbounded);
  });

  it("returns the same rows with options set", async () => {
    const table = await makeTable();
    const byId = (rows: Array<{ id: number }>) =>
      rows.map((row) => row.id).sort((a, b) => a - b);
    const cases: Array<[string, () => AnyQuery, boolean]> = [
      ["plain", () => table.query().select(["id"]), false],
      [
        "filtered",
        () => table.query().where("id % 3 = 0").select(["id"]),
        false,
      ],
      [
        "vector",
        () => table.query().nearestTo([7.2, 1]).limit(100).select(["id"]),
        true,
      ],
      [
        "fts",
        () => table.query().nearestToText("robot").limit(100).select(["id"]),
        false,
      ],
      [
        "hybrid",
        () =>
          table
            .query()
            .nearestTo([7.2, 1])
            .fullTextSearch("word")
            .limit(100)
            .select(["id"]),
        false,
      ],
      ["take", () => table.takeOffsets([5, 25, 45]).select(["id"]), false],
    ];

    for (const [name, make, ordered] of cases) {
      const expected = await make().toArray();
      const actual = await setAll(make()).toArray();
      if (ordered) {
        expect([name, actual.map((row) => row.id)]).toEqual([
          name,
          expected.map((row) => row.id),
        ]);
      } else {
        expect([name, byId(actual)]).toEqual([name, byId(expected)]);
      }
    }
  });
});

describe("scan memory options on Enterprise", () => {
  it("fail before sending a request", async () => {
    const requests: string[] = [];
    const server = http.createServer((req, res) => {
      requests.push(`${req.method} ${req.url}`);
      req.resume();
      req.on("end", () => {
        if (req.url === "/v1/table/test/describe/") {
          res
            .writeHead(200, { "Content-Type": "application/json" })
            .end('{"version":1,"schema":{"fields":[]}}');
          return;
        }
        res.writeHead(500).end("unexpected request");
      });
    });
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve()),
    );
    const address = server.address();
    if (address === null || typeof address === "string") {
      throw new Error("mock server did not bind a TCP port");
    }

    try {
      const db = await connect("db://dev", {
        apiKey: "fake",
        hostOverride: `http://127.0.0.1:${address.port}`,
      });
      const table = await db.openTable("test");
      const opened = requests.length;
      // A string vector search on a table that may compute embeddings.
      const embedding = () => table.search("robot", "vector") as VectorQuery;
      const builders: Array<[string, () => AnyQuery]> = [
        ["plain", () => table.query()],
        ["vector", () => table.query().nearestTo([1, 1])],
        ["fts", () => table.query().nearestToText("robot")],
        [
          "hybrid",
          () => table.query().nearestTo([1, 1]).fullTextSearch("robot"),
        ],
        ["auto", () => table.search("robot")],
        ["search vector", () => table.search("robot", "vector")],
        ["search hybrid", () => table.search("robot", "hybrid")],
        ["take", () => table.takeOffsets([0])],
      ];

      for (const option of OPTIONS) {
        for (const [builder, make] of builders) {
          for (const [terminal, run] of TERMINALS) {
            const rejected = run(make()[option](4096));
            await expect(rejected).rejects.toThrow(NotSupportedError);
            expect([option, builder, terminal, requests.slice(opened)]).toEqual(
              [option, builder, terminal, []],
            );
          }
        }
        const page = table.query().paginate(2)[option](4096).toPage();
        await expect(page).rejects.toThrow(NotSupportedError);
        // Options set before nearestTo carry over to the vector query.
        const carried = table.query()[option](4096).nearestTo([1, 1]);
        await expect(carried.toArray()).rejects.toThrow(NotSupportedError);
        // Bounds set before or after addQueryVector(promise) are checked.
        const vector = Promise.resolve([1, 1]);
        const before = embedding()[option](4096);
        await expect(before.addQueryVector(vector).toArray()).rejects.toThrow(
          NotSupportedError,
        );
        const after = embedding().addQueryVector(vector);
        await expect(after[option](4096).toArray()).rejects.toThrow(
          NotSupportedError,
        );
        // A bound set on the source after addQueryVector(promise) is checked
        // too, because the new query prepares from the source.
        const source = embedding();
        const batch = source.addQueryVector(Promise.resolve([1, 1]));
        source[option](4096);
        await expect(batch.toArray()).rejects.toThrow(NotSupportedError);
        const root = embedding();
        const chained = root
          .addQueryVector(Promise.resolve([1, 1]))
          .addQueryVector(Promise.resolve([1, 1]));
        root[option](4096);
        await expect(chained.toArray()).rejects.toThrow(NotSupportedError);
        const childBoundSource = embedding();
        const childBound = childBoundSource
          .addQueryVector(Promise.resolve([1, 1]))
          [option](4096);
        childBoundSource[option](null);
        await expect(childBound.toArray()).rejects.toThrow(NotSupportedError);
        expect(requests.slice(opened)).toEqual([]);
      }

      // A bound reset after addQueryVector(promise) is not rejected. This query
      // then reads the schema, which has no embedding function.
      const reset = embedding()
        .ioBufferSize(4096)
        .addQueryVector(Promise.resolve([1, 1]))
        .ioBufferSize(null);
      await expect(reset.toArray()).rejects.not.toThrow(NotSupportedError);
      expect(requests.length).toBeGreaterThan(opened);

      // The same holds when the source resets the bound after the call.
      const resetSource = embedding().ioBufferSize(4096);
      const resetBatch = resetSource.addQueryVector(Promise.resolve([1, 1]));
      resetSource.ioBufferSize(null);
      const beforeResetBatch = requests.length;
      await expect(resetBatch.toArray()).rejects.not.toThrow(NotSupportedError);
      expect(requests.length).toBeGreaterThan(beforeResetBatch);

      // The new query replays its own calls last, so its reset wins over a
      // bound the source sets later.
      const laterSource = embedding();
      const laterBatch = laterSource
        .addQueryVector(Promise.resolve([1, 1]))
        .ioBufferSize(null);
      laterSource.ioBufferSize(4096);
      const beforeLaterBatch = requests.length;
      await expect(laterBatch.toArray()).rejects.not.toThrow(NotSupportedError);
      expect(requests.length).toBeGreaterThan(beforeLaterBatch);
    } finally {
      await new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      });
    }
  });
});

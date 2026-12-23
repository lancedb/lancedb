// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import timers = require("node:timers/promises");
import * as tmp from "tmp";

import { Index, connect } from "../lancedb";
import * as arrow from "../lancedb/arrow";
import { LanceSchema, TextEmbeddingFunction } from "../lancedb/embedding";
import { getRegistry, register } from "../lancedb/embedding/registry";
import { TimeoutError as LanceTimeoutError } from "../lancedb/errors";
import type { Table as NativeTable } from "../lancedb/native";
import {
  type QueryBase,
  type QueryExecutionOptions,
  VectorQuery,
  createAutoQuery,
  createEmbeddingQuery,
} from "../lancedb/query";
import { LocalTable } from "../lancedb/table";

type ExecutableQueryLike = {
  execute(
    options?: Partial<QueryExecutionOptions>,
  ): AsyncGenerator<arrow.RecordBatch>;
};

function callExecute(
  query: QueryBase<never> | unknown,
  options?: Partial<QueryExecutionOptions>,
): AsyncGenerator<arrow.RecordBatch> {
  return (query as ExecutableQueryLike).execute(options);
}

async function consumeExecute(
  query: unknown,
  options?: Partial<QueryExecutionOptions>,
): Promise<arrow.RecordBatch[]> {
  const batches: arrow.RecordBatch[] = [];
  for await (const batch of callExecute(query, options)) {
    batches.push(batch);
  }
  return batches;
}

function createDeferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function makeFakeTable(options: {
  snapshotDelayMs?: number;
  snapshotGate?: Promise<void>;
  versionDelayMs?: number;
  blobColumnsDelayMs?: number;
  embeddingMetadata?: string;
  onExecute?: (
    maxBatchLength?: number,
    timeoutMs?: number,
    withRowId?: boolean,
  ) => void;
}) {
  let snapshotCalls = 0;
  let versionCalls = 0;
  let blobColumnsCalls = 0;
  const schemaFields = [new arrow.Field("id", new arrow.Int32())];
  const schemaMetadata = new Map<string, string>();
  if (options.embeddingMetadata !== undefined) {
    schemaMetadata.set("embedding_functions", options.embeddingMetadata);
  }
  const emptyTable = arrow.createEmptyTable(
    new arrow.Schema(schemaFields, schemaMetadata),
  );
  const schemaBuffer = Buffer.from(arrow.tableToIPC(emptyTable, "file"));

  const makeFakeInner = () => {
    const noop = () => undefined;
    return {
      limit: noop,
      offset: noop,
      where: noop,
      select: noop,
      fullTextSearch: noop,
      nearestTo() {
        return this;
      },
      column: noop,
      onQuerySnapshot() {
        return this;
      },
      distanceType: noop,
      addQueryVector: noop,
      addQueryVectorRaw: noop,
      execute(
        maxBatchLength?: number,
        timeoutMs?: number,
        withRowId?: boolean,
      ) {
        options.onExecute?.(maxBatchLength, timeoutMs, withRowId);
        let done = false;
        return Promise.resolve({
          schema: () => schemaBuffer,
          next: async () => {
            if (done) return null;
            done = true;
            return null;
          },
        });
      },
      executeWithMetadata() {
        throw new Error("unused");
      },
      executePageWithMetadata() {
        throw new Error("unused");
      },
    };
  };

  const table = {
    isNative: () => true,
    query: () => makeFakeInner(),
    querySnapshot: async () => {
      snapshotCalls += 1;
      if (options.snapshotGate) {
        await options.snapshotGate;
      }
      if (options.snapshotDelayMs && options.snapshotDelayMs > 0) {
        await sleep(options.snapshotDelayMs);
      }
      return table;
    },
    version: async () => {
      versionCalls += 1;
      if (options.versionDelayMs && options.versionDelayMs > 0) {
        await sleep(options.versionDelayMs);
      }
      return 1n;
    },
    blobColumns: async () => {
      blobColumnsCalls += 1;
      if (options.blobColumnsDelayMs && options.blobColumnsDelayMs > 0) {
        await sleep(options.blobColumnsDelayMs);
      }
      return [];
    },
    schema: async () => schemaBuffer,
  };

  return {
    table: table as unknown as NativeTable,
    makeFakeInner,
    getSnapshotCalls: () => snapshotCalls,
    getVersionCalls: () => versionCalls,
    getBlobColumnsCalls: () => blobColumnsCalls,
  };
}

describe("query preparation timeout enforcement", () => {
  let tmpDir: tmp.DirResult;
  const pendingReleases: Array<() => void> = [];

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    while (pendingReleases.length > 0) {
      const release = pendingReleases.pop();
      release?.();
    }
    tmpDir.removeCallback();
    getRegistry().reset();
  });

  async function createSlowComputeTable(
    name: string,
    opts?: { withFtsIndex?: boolean },
  ) {
    let totalComputeCalls = 0;
    let activeComputeCalls = 0;
    let computeFinished = createDeferred<void>();
    let currentGate = createDeferred<void>();
    const initialGate = currentGate;
    pendingReleases.push(() => initialGate.resolve());

    const regName = `slow_prep_embed_${name}_${Date.now()}_${Math.random()}`;
    @register(regName)
    class SlowPrepEmbedding extends TextEmbeddingFunction {
      ndims(): number {
        return 2;
      }

      async generateEmbeddings(texts: string[]): Promise<number[][]> {
        return texts.map(() => [1, 0]);
      }

      override async computeQueryEmbeddings(_data: string): Promise<number[]> {
        totalComputeCalls += 1;
        activeComputeCalls += 1;
        try {
          await currentGate.promise;
          return [1, 0];
        } finally {
          activeComputeCalls -= 1;
          computeFinished.resolve();
        }
      }
    }
    void SlowPrepEmbedding;

    const func = getRegistry().get(regName)!.create();
    const schema = LanceSchema({
      id: new arrow.Int32(),
      text: func.sourceField(new arrow.Utf8()),
      vector: func.vectorField(),
    });
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      `tbl_${name}`,
      [
        { id: 1, text: "hello world" },
        { id: 2, text: "goodbye world" },
      ],
      { schema },
    );
    if (opts?.withFtsIndex) {
      await table.createIndex("text", { config: Index.fts() });
    }

    return {
      table,
      getTotalComputeCalls: () => totalComputeCalls,
      getActiveComputeCalls: () => activeComputeCalls,
      waitForCompute: () => computeFinished.promise,
      resetComputeCalls: () => {
        totalComputeCalls = 0;
        computeFinished = createDeferred<void>();
      },
      pauseCompute: () => {
        const gate = createDeferred<void>();
        currentGate = gate;
        pendingReleases.push(() => gate.resolve());
        return () => gate.resolve();
      },
      releaseCompute: () => {
        currentGate.resolve();
      },
    };
  }

  it("times out slow computeQueryEmbeddings across toArray, toArrow, execute, and hybrid", async () => {
    const { table, getTotalComputeCalls, resetComputeCalls, pauseCompute } =
      await createSlowComputeTable("compute_timeout", { withFtsIndex: true });

    const cases: Array<{
      label: string;
      run: (builder: unknown, timeoutMs: number) => Promise<unknown>;
      route: "auto" | "vector" | "hybrid";
    }> = [
      {
        label: "auto toArray",
        route: "auto",
        run: (b, t) => (b as VectorQuery).toArray({ timeoutMs: t }),
      },
      {
        label: "vector toArray",
        route: "vector",
        run: (b, t) => (b as VectorQuery).toArray({ timeoutMs: t }),
      },
      {
        label: "auto toArrow",
        route: "auto",
        run: (b, t) => (b as VectorQuery).toArrow({ timeoutMs: t }),
      },
      {
        label: "vector toArrow",
        route: "vector",
        run: (b, t) => (b as VectorQuery).toArrow({ timeoutMs: t }),
      },
      {
        label: "auto execute",
        route: "auto",
        run: (b, t) => consumeExecute(b, { timeoutMs: t }),
      },
      {
        label: "vector execute",
        route: "vector",
        run: (b, t) => consumeExecute(b, { timeoutMs: t }),
      },
      {
        label: "hybrid toArray",
        route: "hybrid",
        run: (b, t) => (b as VectorQuery).toArray({ timeoutMs: t }),
      },
      {
        label: "hybrid toArrow",
        route: "hybrid",
        run: (b, t) => (b as VectorQuery).toArrow({ timeoutMs: t }),
      },
      {
        label: "hybrid execute",
        route: "hybrid",
        run: (b, t) => consumeExecute(b, { timeoutMs: t }),
      },
    ];

    for (const c of cases) {
      resetComputeCalls();
      const release = pauseCompute();
      const builder =
        c.route === "hybrid"
          ? table.search("hello", "hybrid", ["text"])
          : table.search("hello", c.route);

      const startedAt = Date.now();
      await expect(c.run(builder, 30)).rejects.toThrow(LanceTimeoutError);
      const elapsedMs = Date.now() - startedAt;
      expect(elapsedMs).toBeLessThan(1500);
      expect(getTotalComputeCalls()).toBe(1);

      // Reusing the same builder after timeout shares the in-flight provider call.
      const retryPromise = c.run(builder, 5000);
      setTimeout(release, 20);
      await retryPromise;
      expect(getTotalComputeCalls()).toBe(1);
    }
  });

  it("times out slow IntoVector promises across toArray, toArrow, and execute", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("vec_promise", [
      { id: 1, vector: [1, 0] },
      { id: 2, vector: [0, 1] },
    ]);

    const slowVec = createDeferred<number[]>();
    pendingReleases.push(() => slowVec.resolve([1, 0]));

    const startedAt = Date.now();
    await expect(
      table.query().nearestTo(slowVec.promise).toArray({ timeoutMs: 30 }),
    ).rejects.toThrow(LanceTimeoutError);
    await expect(
      table.query().nearestTo(slowVec.promise).toArrow({ timeoutMs: 30 }),
    ).rejects.toThrow(LanceTimeoutError);
    await expect(
      consumeExecute(table.query().nearestTo(slowVec.promise), {
        timeoutMs: 30,
      }),
    ).rejects.toThrow(LanceTimeoutError);
    expect(Date.now() - startedAt).toBeLessThan(1500);

    slowVec.resolve([1, 0]);
    const rows = await table
      .query()
      .nearestTo(slowVec.promise)
      .toArray({ timeoutMs: 5000 });
    expect(rows.length).toBeGreaterThan(0);
  });

  it("fast-fails timeoutMs: 0 before querySnapshot, parseFunctions, or computeQueryEmbeddings", async () => {
    const { table, getTotalComputeCalls, resetComputeCalls } =
      await createSlowComputeTable("zero_timeout", { withFtsIndex: true });

    const registry = getRegistry();
    const origParseFunctions = registry.parseFunctions.bind(registry);
    let parseCalls = 0;
    registry.parseFunctions = async (metadata) => {
      parseCalls += 1;
      return origParseFunctions(metadata);
    };

    try {
      resetComputeCalls();
      await expect(
        table.search("hello", "auto").toArray({ timeoutMs: 0 }),
      ).rejects.toThrow(LanceTimeoutError);
      await expect(
        table.search("hello", "vector").toArrow({ timeoutMs: 0 }),
      ).rejects.toThrow(LanceTimeoutError);
      await expect(
        consumeExecute(table.search("hello", "hybrid", ["text"]), {
          timeoutMs: 0,
        }),
      ).rejects.toThrow(LanceTimeoutError);

      const deferredVec = createDeferred<number[]>();
      pendingReleases.push(() => deferredVec.resolve([0, 1]));
      await expect(
        (table.search("hello", "vector") as VectorQuery)
          .addQueryVector(deferredVec.promise)
          .toArray({ timeoutMs: 0 }),
      ).rejects.toThrow(LanceTimeoutError);

      expect(parseCalls).toBe(0);
      expect(getTotalComputeCalls()).toBe(0);
    } finally {
      registry.parseFunctions = origParseFunctions;
    }

    const fake = makeFakeTable({ snapshotDelayMs: 50 });
    const auto = createAutoQuery(fake.table, "hello", null, async () => {
      throw new Error("should not be called");
    });
    await expect(auto.toArray({ timeoutMs: 0 })).rejects.toThrow(
      "Query timeout after 0 ms",
    );
    await expect(auto.toArrow({ timeoutMs: 0 })).rejects.toThrow(
      "Query timeout after 0 ms",
    );
    await expect(consumeExecute(auto, { timeoutMs: 0 })).rejects.toThrow(
      "Query timeout after 0 ms",
    );
    expect(fake.getSnapshotCalls()).toBe(0);
  });

  it("subtracts elapsed preparation time from the timeout passed to inner.execute", async () => {
    const recordedTimeouts: Array<number | undefined> = [];
    const fake = makeFakeTable({
      snapshotDelayMs: 80,
      onExecute: (_maxBatchLength, timeoutMs) => {
        recordedTimeouts.push(timeoutMs);
      },
    });

    const auto = createAutoQuery(fake.table, "hello", null, async () => {
      throw new Error("unused");
    });

    await auto.toArray({ timeoutMs: 1000 });
    await auto.toArrow({ timeoutMs: 1000 });
    await consumeExecute(auto, { timeoutMs: 1000 });

    expect(recordedTimeouts).toHaveLength(3);
    for (const remaining of recordedTimeouts) {
      expect(remaining).toBeDefined();
      expect(remaining!).toBeGreaterThan(0);
      expect(remaining!).toBeLessThan(950);
    }

    // Max u32 timeoutMs must not overflow Node timers.
    recordedTimeouts.length = 0;
    const maxU32 = 0xffffffff;
    const fastFake = makeFakeTable({
      snapshotDelayMs: 10,
      onExecute: (_maxBatchLength, timeoutMs) => {
        recordedTimeouts.push(timeoutMs);
      },
    });
    const fastAuto = createAutoQuery(
      fastFake.table,
      "hello",
      null,
      async () => {
        throw new Error("unused");
      },
    );
    await fastAuto.toArray({ timeoutMs: maxU32 });
    await fastAuto.toArrow({ timeoutMs: maxU32 });
    await consumeExecute(fastAuto, { timeoutMs: maxU32 });
    expect(recordedTimeouts).toHaveLength(3);
    for (const remaining of recordedTimeouts) {
      expect(remaining).toBeGreaterThan(0x7fffffff);
      expect(remaining).toBeLessThanOrEqual(maxU32);
    }
  });

  it("propagates deadlineMs through VectorQuery.addQueryVector for toResult, toPage, and toArray", async () => {
    const {
      table,
      getTotalComputeCalls,
      getActiveComputeCalls,
      resetComputeCalls,
      waitForCompute,
      releaseCompute,
    } = await createSlowComputeTable("add_query_vector");
    const registry = getRegistry();
    const origParseFunctions = registry.parseFunctions.bind(registry);

    // Native snapshot and schema reads can take longer than the query budget.
    // Advance the deadline only once preparation reaches the stage under test.
    jest.useFakeTimers({
      doNotFake: ["nextTick", "setImmediate", "queueMicrotask"],
    });
    try {
      const terminals: Array<{
        label: string;
        run: (q: VectorQuery, timeoutMs: number) => Promise<unknown>;
      }> = [
        { label: "toResult", run: (q, t) => q.toResult({ timeoutMs: t }) },
        { label: "toPage", run: (q, t) => q.toPage({ timeoutMs: t }) },
        { label: "toArray", run: (q, t) => q.toArray({ timeoutMs: t }) },
      ];

      // 1. Slow parseFunctions() across timeoutMs must NOT call computeQueryEmbeddings()
      //    once parseFunctions() eventually resolves.
      for (const term of terminals) {
        resetComputeCalls();
        const parseReady = createDeferred<void>();
        const parseGate = createDeferred<void>();
        pendingReleases.push(() => parseGate.resolve());
        registry.parseFunctions = async (metadata) => {
          const parsed = await origParseFunctions(metadata);
          parseReady.resolve();
          await parseGate.promise;
          return parsed;
        };
        const vecPromise = Promise.resolve([0, 1]);
        const query = (
          table.search("hello", "vector") as VectorQuery
        ).addQueryVector(vecPromise);
        const timeout = expect(term.run(query, 30)).rejects.toThrow(
          LanceTimeoutError,
        );
        await parseReady.promise;
        await jest.advanceTimersByTimeAsync(30);
        await timeout;
        expect(getTotalComputeCalls()).toBe(0);
        parseGate.resolve();
        await jest.advanceTimersByTimeAsync(0);
        expect(getTotalComputeCalls()).toBe(0);
      }

      // 2. Slow vector promise after fast embedding preparation must time out cleanly.
      registry.parseFunctions = origParseFunctions;
      releaseCompute();
      for (const term of terminals) {
        resetComputeCalls();
        const slowVec = createDeferred<number[]>();
        pendingReleases.push(() => slowVec.resolve([0, 1]));
        const query = (
          table.search("hello", "vector") as VectorQuery
        ).addQueryVector(slowVec.promise);
        const timeout = expect(term.run(query, 30)).rejects.toThrow(
          LanceTimeoutError,
        );
        await waitForCompute();
        await jest.advanceTimersByTimeAsync(30);
        await timeout;
        expect(getTotalComputeCalls()).toBe(1);
        expect(getActiveComputeCalls()).toBe(0);
        slowVec.resolve([0, 1]);
      }

      // 3. Direct unit check verifying deadlineMs reaches createEmbeddingQuery's callback.
      const snapshotGate = createDeferred<void>();
      pendingReleases.push(() => snapshotGate.resolve());
      const fake = makeFakeTable({
        snapshotGate: snapshotGate.promise,
        embeddingMetadata: "[]",
      });
      let embeddingCalled = false;
      const embQuery = createEmbeddingQuery(fake.table, async () => {
        embeddingCalled = true;
        return { column: "vector", vector: [1, 0] };
      }).addQueryVector(Promise.resolve([0, 1]));
      const timeout = expect(
        embQuery.toResult({ timeoutMs: 25 }),
      ).rejects.toThrow(LanceTimeoutError);
      await jest.advanceTimersByTimeAsync(25);
      await timeout;
      snapshotGate.resolve();
      await jest.advanceTimersByTimeAsync(0);
      expect(embeddingCalled).toBe(false);
    } finally {
      jest.useRealTimers();
      registry.parseFunctions = origParseFunctions;
    }
  });

  it("does not emit unhandledRejection when execute rejects before iteration starts", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);
    try {
      const { table, pauseCompute } = await createSlowComputeTable(
        "delayed_execute_iter",
      );

      // Case 1: timeoutMs: 0 rejects in the first microtask.
      const zeroIter = callExecute(table.search("hello", "vector"), {
        timeoutMs: 0,
      });
      await sleep(25);
      expect(unhandled).toHaveLength(0);
      await expect(zeroIter.next()).rejects.toThrow(LanceTimeoutError);

      // Case 2: fast preparation timeout rejects before iteration begins.
      const release = pauseCompute();
      const fastIter = callExecute(table.search("hello", "vector"), {
        timeoutMs: 20,
      });
      await sleep(60);
      expect(unhandled).toHaveLength(0);
      await expect(fastIter.next()).rejects.toThrow(LanceTimeoutError);
      release();
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it.each([3000, undefined])(
    "preserves shared embedding backoff when a caller joins with timeout %s",
    async (timeoutMs) => {
      const compute = jest
        .fn()
        .mockRejectedValueOnce(new Error("Transient"))
        .mockResolvedValue([1, 0]);
      @register("shared-retry", { safeToRestore: true })
      class SharedEmbedding extends TextEmbeddingFunction {
        async generateEmbeddings() {
          return [await compute()];
        }
      }
      void SharedEmbedding;
      const { table } = makeFakeTable({
        embeddingMetadata: JSON.stringify([
          {
            name: "shared-retry",
            sourceColumn: "text",
            vectorColumn: "vector",
            model: {},
          },
        ]),
      });
      const builder = new LocalTable(table).search("hello");
      jest.useFakeTimers();
      try {
        jest.spyOn(Math, "random").mockReturnValue(0.5);
        jest
          .spyOn(timers, "setTimeout")
          .mockImplementation(
            (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
          );
        const first = expect(
          builder.toArray({ timeoutMs: 100 }),
        ).rejects.toThrow(LanceTimeoutError);
        await jest.advanceTimersByTimeAsync(50);
        expect(compute).toHaveBeenCalledTimes(1);
        const second = builder.toArray({ timeoutMs });
        await jest.advanceTimersByTimeAsync(1449);
        await first;
        expect(compute).toHaveBeenCalledTimes(1);
        await jest.advanceTimersByTimeAsync(1);
        await second;
        expect(compute).toHaveBeenCalledTimes(2);
      } finally {
        jest.restoreAllMocks();
        jest.useRealTimers();
      }
    },
  );

  it("times out non-deferred addQueryVector(promise) cleanly", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("non_deferred_add_vec", [
      { id: 1, vector: [1, 0] },
      { id: 2, vector: [0, 1] },
    ]);

    const slowVec = createDeferred<number[]>();
    pendingReleases.push(() => slowVec.resolve([0, 1]));

    const query = (
      table.query().nearestTo([1, 0]) as VectorQuery
    ).addQueryVector(slowVec.promise);
    const startedAt = Date.now();
    await expect(query.toArray({ timeoutMs: 30 })).rejects.toThrow(
      LanceTimeoutError,
    );
    expect(Date.now() - startedAt).toBeLessThan(1500);

    slowVec.resolve([0, 1]);
    const rows = await query.toArray({ timeoutMs: 5000 });
    expect(rows.length).toBeGreaterThan(0);
  });

  it("enforces timeoutMs on Embedded toArrow blobMode bytes snapshot calls", async () => {
    // 1. timeoutMs: 0 fast-fails before querySnapshot, version, or blobColumns.
    const zeroFake = makeFakeTable({ snapshotDelayMs: 50 });
    const zeroQuery = new VectorQuery(
      async () => zeroFake.makeFakeInner() as never,
      { table: zeroFake.table, withRowId: false },
    );
    await expect(
      zeroQuery.toArrow({ blobMode: "bytes", timeoutMs: 0 }),
    ).rejects.toThrow("Query timeout after 0 ms");
    expect(zeroFake.getSnapshotCalls()).toBe(0);
    expect(zeroFake.getVersionCalls()).toBe(0);
    expect(zeroFake.getBlobColumnsCalls()).toBe(0);

    // 2. Invalid timeoutMs fails before snapshot setup.
    await expect(
      zeroQuery.toArrow({ blobMode: "bytes", timeoutMs: -1 }),
    ).rejects.toThrow(/timeoutMs/);
    expect(zeroFake.getSnapshotCalls()).toBe(0);

    // 3. Slow querySnapshot() is bounded by timeoutMs.
    const gate = createDeferred<void>();
    pendingReleases.push(() => gate.resolve());
    const slowFake = makeFakeTable({ snapshotGate: gate.promise });
    const slowQuery = new VectorQuery(
      async () => slowFake.makeFakeInner() as never,
      { table: slowFake.table, withRowId: false },
    );
    const startedAt = Date.now();
    await expect(
      slowQuery.toArrow({ blobMode: "bytes", timeoutMs: 30 }),
    ).rejects.toThrow(LanceTimeoutError);
    expect(Date.now() - startedAt).toBeLessThan(1500);
    expect(slowFake.getSnapshotCalls()).toBe(1);
    expect(slowFake.getVersionCalls()).toBe(0);
    gate.resolve();

    // 4. Elapsed snapshot time is subtracted from timeoutMs passed to collect().
    const recordedTimeouts: Array<number | undefined> = [];
    const budgetFake = makeFakeTable({
      snapshotDelayMs: 80,
      onExecute: (_maxBatchLength, timeoutMs) => {
        recordedTimeouts.push(timeoutMs);
      },
    });
    const budgetQuery = new VectorQuery(
      async () => budgetFake.makeFakeInner() as never,
      { table: budgetFake.table, withRowId: false },
    );
    await budgetQuery.toArrow({ blobMode: "bytes", timeoutMs: 1000 });
    expect(recordedTimeouts).toHaveLength(1);
    expect(recordedTimeouts[0]).toBeDefined();
    expect(recordedTimeouts[0]!).toBeGreaterThan(0);
    expect(recordedTimeouts[0]!).toBeLessThan(950);
  });

  it("enforces one deadline across Blob bytes collection and payload lookup", async () => {
    const blobField = new arrow.Field(
      "image",
      new arrow.Struct([
        new arrow.Field("kind", new arrow.Uint8(), false),
        new arrow.Field("position", new arrow.Uint64(), true),
        new arrow.Field("size", new arrow.Uint64(), true),
        new arrow.Field("blob_id", new arrow.Uint32(), false),
        new arrow.Field("blob_uri", new arrow.Utf8(), false),
      ]),
      true,
      new Map([
        ["lance-encoding:blob", "true"],
        ["lance-encoding:packed", "true"],
      ]),
    );
    const makeBlobBatchBuffer = (withSnapshotMeta: boolean) => {
      const metadata = new Map<string, string>();
      if (withSnapshotMeta) {
        metadata.set("lancedb:query_version", "1");
        metadata.set("lancedb:query_snapshot", `v1:${"a".repeat(64)}`);
      }
      const schema = new arrow.Schema(
        [new arrow.Field("_rowid", new arrow.Uint64(), false), blobField],
        metadata,
      );
      const batchTable = arrow.makeArrowTable(
        [
          {
            _rowid: 0n,
            image: Object.fromEntries([
              ["kind", 0],
              ["position", 0n],
              ["size", 1n],
              ["blob_id", 0],
              ["blob_uri", ""],
            ]),
          },
        ],
        { schema },
      );
      return Buffer.from(arrow.tableToIPC(batchTable, "file"));
    };

    const makeBlobFakeTable = (opts: {
      isNative: boolean;
      fetchBlobsGate?: Promise<void>;
      snapshotIdentityGate?: Promise<void>;
      onCollectComplete?: () => void;
      onIdentityComplete?: () => void;
    }) => {
      const batchBuffer = makeBlobBatchBuffer(!opts.isNative);
      let versionCalls = 0;
      let snapshotCalls = 0;
      let querySnapshotBindings = 0;
      let executeCalls = 0;
      let fetchBlobsCalls = 0;
      let identityCalls = 0;

      const makeFakeInner = () => ({
        onQuerySnapshot(pinned: NativeTable) {
          expect(pinned).toBe(snapshot);
          querySnapshotBindings += 1;
          return this;
        },
        execute() {
          executeCalls += 1;
          let sent = false;
          return Promise.resolve({
            schema: () => batchBuffer,
            next: async () => {
              if (sent) {
                opts.onCollectComplete?.();
                return null;
              }
              sent = true;
              return batchBuffer;
            },
          });
        },
      });

      const version = async () => {
        versionCalls += 1;
        return 1n;
      };
      const snapshot = {
        version,
        blobColumns: async () => ["image"],
        fetchBlobs: async () => {
          fetchBlobsCalls += 1;
          if (opts.fetchBlobsGate) {
            await opts.fetchBlobsGate;
          }
          return [Buffer.from("A")];
        },
      };

      const table = {
        isNative: () => opts.isNative,
        querySnapshot: async () => {
          snapshotCalls += 1;
          return snapshot;
        },
        querySnapshotWithIdentity: async () => {
          identityCalls += 1;
          if (opts.snapshotIdentityGate) {
            await opts.snapshotIdentityGate;
          }
          await Promise.resolve();
          opts.onIdentityComplete?.();
          return snapshot;
        },
        version,
      };

      return {
        table: table as unknown as NativeTable,
        makeFakeInner,
        getVersionCalls: () => versionCalls,
        getSnapshotCalls: () => snapshotCalls,
        getQuerySnapshotBindings: () => querySnapshotBindings,
        getExecuteCalls: () => executeCalls,
        getFetchBlobsCalls: () => fetchBlobsCalls,
        getIdentityCalls: () => identityCalls,
      };
    };

    // 1. Embedded binds the query and payload reads to the same snapshot
    //    without looking up a numeric version (before or after collecting).
    const embeddedFake = makeBlobFakeTable({ isNative: true });
    const embeddedQuery = new VectorQuery(
      async () => embeddedFake.makeFakeInner() as never,
      { table: embeddedFake.table, withRowId: false },
    );
    const embeddedRows = await embeddedQuery.toArrow({
      blobMode: "bytes",
      timeoutMs: 1000,
    });
    expect(embeddedRows.getChild("image")?.get(0)).toEqual(
      new Uint8Array([65]),
    );
    expect(embeddedFake.getSnapshotCalls()).toBe(1);
    expect(embeddedFake.getQuerySnapshotBindings()).toBe(1);
    expect(embeddedFake.getVersionCalls()).toBe(0);
    expect(embeddedFake.getFetchBlobsCalls()).toBe(1);

    // 2. Embedded snapshot.fetchBlobs() is bounded by timeoutMs.
    const fetchGate = createDeferred<void>();
    pendingReleases.push(() => fetchGate.resolve());
    const slowFetchFake = makeBlobFakeTable({
      isNative: true,
      fetchBlobsGate: fetchGate.promise,
    });
    const slowFetchQuery = new VectorQuery(
      async () => slowFetchFake.makeFakeInner() as never,
      { table: slowFetchFake.table, withRowId: false },
    );
    const fetchStart = Date.now();
    await expect(
      slowFetchQuery.toArrow({ blobMode: "bytes", timeoutMs: 30 }),
    ).rejects.toThrow(LanceTimeoutError);
    expect(Date.now() - fetchStart).toBeLessThan(1500);
    expect(slowFetchFake.getFetchBlobsCalls()).toBe(1);
    fetchGate.resolve();

    // 3. Enterprise timeoutMs: 0 fast-fails before collect(), and slow
    //    querySnapshotWithIdentity() and fetchBlobs() are bounded by timeoutMs.
    const zeroRemoteFake = makeBlobFakeTable({ isNative: false });
    const zeroRemoteQuery = new VectorQuery(
      async () => zeroRemoteFake.makeFakeInner() as never,
      { table: zeroRemoteFake.table, withRowId: false },
    );
    await expect(
      zeroRemoteQuery.toArrow({ blobMode: "bytes", timeoutMs: 0 }),
    ).rejects.toThrow("Query timeout after 0 ms");
    expect(zeroRemoteFake.getExecuteCalls()).toBe(0);

    const identityGate = createDeferred<void>();
    pendingReleases.push(() => identityGate.resolve());
    const slowIdentityFake = makeBlobFakeTable({
      isNative: false,
      snapshotIdentityGate: identityGate.promise,
    });
    const slowIdentityQuery = new VectorQuery(
      async () => slowIdentityFake.makeFakeInner() as never,
      { table: slowIdentityFake.table, withRowId: false },
    );
    const identityStart = Date.now();
    await expect(
      slowIdentityQuery.toArrow({ blobMode: "bytes", timeoutMs: 30 }),
    ).rejects.toThrow(LanceTimeoutError);
    expect(Date.now() - identityStart).toBeLessThan(1500);
    expect(slowIdentityFake.getIdentityCalls()).toBe(1);
    expect(slowIdentityFake.getFetchBlobsCalls()).toBe(0);
    identityGate.resolve();

    const remoteFetchGate = createDeferred<void>();
    pendingReleases.push(() => remoteFetchGate.resolve());
    const slowRemoteFetchFake = makeBlobFakeTable({
      isNative: false,
      fetchBlobsGate: remoteFetchGate.promise,
    });
    const slowRemoteFetchQuery = new VectorQuery(
      async () => slowRemoteFetchFake.makeFakeInner() as never,
      { table: slowRemoteFetchFake.table, withRowId: false },
    );
    const remoteFetchStart = Date.now();
    await expect(
      slowRemoteFetchQuery.toArrow({ blobMode: "bytes", timeoutMs: 30 }),
    ).rejects.toThrow(LanceTimeoutError);
    expect(Date.now() - remoteFetchStart).toBeLessThan(1500);
    expect(slowRemoteFetchFake.getFetchBlobsCalls()).toBe(1);
    remoteFetchGate.resolve();

    // 4. Finishing a stage after the deadline must not start the next call
    //    or reset the timeout. Control the clock instead of sleeping.
    let now = Date.now();
    const clock = jest.spyOn(Date, "now").mockImplementation(() => now);
    try {
      const spentEmbeddedFake = makeBlobFakeTable({
        isNative: true,
        onCollectComplete: () => {
          now += 100;
        },
      });
      const spentEmbeddedQuery = new VectorQuery(
        async () => spentEmbeddedFake.makeFakeInner() as never,
        { table: spentEmbeddedFake.table, withRowId: false },
      );
      await expect(
        spentEmbeddedQuery.toArrow({ blobMode: "bytes", timeoutMs: 100 }),
      ).rejects.toThrow("Query timeout after 100 ms");
      expect(spentEmbeddedFake.getExecuteCalls()).toBe(1);
      expect(spentEmbeddedFake.getFetchBlobsCalls()).toBe(0);

      const spentRemoteFake = makeBlobFakeTable({
        isNative: false,
        onCollectComplete: () => {
          now += 100;
        },
      });
      const spentRemoteQuery = new VectorQuery(
        async () => spentRemoteFake.makeFakeInner() as never,
        { table: spentRemoteFake.table, withRowId: false },
      );
      await expect(
        spentRemoteQuery.toArrow({ blobMode: "bytes", timeoutMs: 100 }),
      ).rejects.toThrow("Query timeout after 100 ms");
      expect(spentRemoteFake.getExecuteCalls()).toBe(1);
      expect(spentRemoteFake.getIdentityCalls()).toBe(0);

      const partialRemoteFake = makeBlobFakeTable({
        isNative: false,
        onCollectComplete: () => {
          now += 70;
        },
        onIdentityComplete: () => {
          now += 30;
        },
      });
      const partialRemoteQuery = new VectorQuery(
        async () => partialRemoteFake.makeFakeInner() as never,
        { table: partialRemoteFake.table, withRowId: false },
      );
      await expect(
        partialRemoteQuery.toArrow({ blobMode: "bytes", timeoutMs: 100 }),
      ).rejects.toThrow("Query timeout after 100 ms");
      expect(partialRemoteFake.getExecuteCalls()).toBe(1);
      expect(partialRemoteFake.getIdentityCalls()).toBe(1);
      expect(partialRemoteFake.getFetchBlobsCalls()).toBe(0);
    } finally {
      clock.mockRestore();
    }
  });
});

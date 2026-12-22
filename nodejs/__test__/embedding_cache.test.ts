// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { Float32, Int32, Utf8, makeArrowTable } from "../lancedb/arrow";
import {
  LanceSchema,
  TextEmbeddingFunction,
  UntrustedEmbeddingFunction,
  getRegistry,
} from "../lancedb/embedding";
import { TableEmbeddingFunctionCache } from "../lancedb/embedding/cache";
import { connect } from "../lancedb/index";

describe("table-scoped embedding function cache", () => {
  let tmpDir: string;

  beforeEach(() => {
    getRegistry().reset();
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "lancedb-emb-cache-"));
  });

  afterEach(() => {
    getRegistry().reset();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  function registerCounting(
    name: string,
    opts?: {
      onInit?: (instance: TextEmbeddingFunction) => Promise<void> | void;
      safeToRestore?: boolean;
      loadedModels?: (
        options: Record<string, unknown>,
      ) => [string, string | undefined][];
      endpoints?: (options: Record<string, unknown>) => string[];
    },
  ) {
    let initCount = 0;
    let queryCount = 0;
    let computeCount = 0;
    const instances: Array<
      TextEmbeddingFunction & { model: string; initCalls: number }
    > = [];

    class CountingEmbedding extends TextEmbeddingFunction {
      rawModel?: string;
      model: string;
      rawBaseUrl?: string;
      baseUrl?: string;
      initCalls = 0;

      constructor(options: { model?: string; baseUrl?: string } = {}) {
        super();
        this.rawModel = options.model;
        this.rawBaseUrl = options.baseUrl;
        const resolved = this.resolveVariables(options);
        this.model = (resolved.model as string) ?? "default-model";
        this.baseUrl = resolved.baseUrl as string | undefined;
        instances.push(this);
      }

      static loadedModels(
        options: Record<string, unknown>,
      ): [string, string | undefined][] {
        if (opts?.loadedModels) {
          return opts.loadedModels(options);
        }
        return [];
      }

      static endpoints(options: Record<string, unknown>): string[] {
        if (opts?.endpoints) {
          return opts.endpoints(options);
        }
        return [];
      }

      async init(): Promise<void> {
        initCount += 1;
        this.initCalls += 1;
        await opts?.onInit?.(this);
      }

      ndims(): number {
        return 2;
      }

      override toJSON() {
        return {
          model: this.rawModel ?? this.model,
          ...(this.rawBaseUrl !== undefined
            ? { baseUrl: this.rawBaseUrl }
            : {}),
        };
      }

      async generateEmbeddings(texts: string[]): Promise<number[][]> {
        computeCount += texts.length;
        return texts.map((t) => [t.length, 1]);
      }

      override async computeQueryEmbeddings(data: string): Promise<number[]> {
        queryCount += 1;
        return [data.length, 1];
      }
    }

    getRegistry().register(name, {
      safeToRestore: opts?.safeToRestore ?? true,
    })(CountingEmbedding);

    return {
      CountingEmbedding,
      get initCount() {
        return initCount;
      },
      set initCount(v: number) {
        initCount = v;
      },
      get queryCount() {
        return queryCount;
      },
      set queryCount(v: number) {
        queryCount = v;
      },
      get computeCount() {
        return computeCount;
      },
      instances,
    };
  }

  it("reuses two embedding columns across repeated add calls", async () => {
    const first = registerCounting("cache_multi_a");
    const second = registerCounting("cache_multi_b");
    const registry = getRegistry();
    const funcA = await registry.get("cache_multi_a")!.create();
    const funcB = await registry.get("cache_multi_b")!.create();
    const schema = LanceSchema({
      id: new Int32(),
      textA: funcA.sourceField(new Utf8()),
      vectorA: funcA.vectorField({ datatype: new Float32(), dims: 2 }),
      textB: funcB.sourceField(new Utf8()),
      vectorB: funcB.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const table = await db.createTable(
      "multi_docs",
      [{ id: 1, textA: "seed a", textB: "seed b" }],
      { schema },
    );

    first.initCount = 0;
    second.initCount = 0;

    await table.add([{ id: 2, textA: "a2", textB: "b2" }]);
    await table.add([{ id: 3, textA: "a3", textB: "b3" }]);
    await table.add([{ id: 4, textA: "a4", textB: "b4" }]);

    // 2 init calls total (1 per column), not 6.
    expect(first.initCount).toBe(1);
    expect(second.initCount).toBe(1);
    expect(await table.countRows()).toBe(4);
    table.close();
  });

  it("shares cached embedding function between add and search", async () => {
    const counter = registerCounting("cache_add_search");
    const func = await getRegistry().get("cache_add_search")!.create();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const table = await db.createTable("docs", [{ id: 1, text: "seed" }], {
      schema,
    });

    counter.initCount = 0;
    await table.add([{ id: 2, text: "hello" }]);
    await table.search("hello", "vector").limit(1).toArray();
    await table.search("seed", "auto").limit(1).toArray();
    await table.add([{ id: 3, text: "world" }]);

    expect(counter.initCount).toBe(1);
    expect(counter.queryCount).toBe(2);
    table.close();
  });

  it("reuses cached embedding functions across mergeInsert and stagedWrite", async () => {
    const first = registerCounting("cache_merge_a");
    const second = registerCounting("cache_merge_b");
    const registry = getRegistry();
    const funcA = await registry.get("cache_merge_a")!.create();
    const funcB = await registry.get("cache_merge_b")!.create();
    const schema = LanceSchema({
      id: new Int32(),
      textA: funcA.sourceField(new Utf8()),
      vectorA: funcA.vectorField({ datatype: new Float32(), dims: 2 }),
      textB: funcB.sourceField(new Utf8()),
      vectorB: funcB.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const table = await db.createTable(
      "merge_docs",
      [{ id: 1, textA: "seed a", textB: "seed b" }],
      { schema },
    );

    first.initCount = 0;
    second.initCount = 0;

    await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute([{ id: 2, textA: "m2a", textB: "m2b" }]);

    // Partial merge touching only textA must not evict vectorB from cache.
    await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .execute([{ id: 1, textA: "updated a" }]);

    const staged = await table.beginWrite("append");
    await staged.add([{ id: 3, textA: "s3a", textB: "s3b" }]);
    await staged.add([{ id: 4, textA: "s4a", textB: "s4b" }]);
    await staged.commit();

    const reopened = await table.beginWrite("append");
    const handle = await table.openWrite(reopened.id);
    await handle.add([{ id: 5, textA: "s5a", textB: "s5b" }]);
    await handle.commit();

    expect(first.initCount).toBe(1);
    expect(second.initCount).toBe(1);
    expect(await table.countRows()).toBe(5);
    table.close();
  });

  it("deduplicates concurrent init calls and retries after rejected init", async () => {
    let failNext = true;
    let releaseInit: (() => void) | undefined;
    let initStarted = 0;
    const counter = registerCounting("cache_concurrent", {
      onInit: async () => {
        initStarted += 1;
        await new Promise<void>((resolve) => {
          releaseInit = resolve;
        });
        if (failNext) {
          throw new Error("transient init failure");
        }
      },
    });
    const func = new counter.CountingEmbedding();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const seed = makeArrowTable(
      [
        {
          id: 1,
          text: "seed",
          vector: [1, 1],
        },
      ],
      { schema },
    );
    const table = await db.createTable("concurrent_docs", seed);

    counter.initCount = 0;
    initStarted = 0;

    // Two concurrent searches share the single failing init attempt.
    const failingA = table.search("a", "vector").limit(1).toArray();
    const failingB = table.search("b", "vector").limit(1).toArray();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(initStarted).toBe(1);
    releaseInit!();

    await expect(failingA).rejects.toThrow("transient init failure");
    await expect(failingB).rejects.toThrow("transient init failure");

    // Failed init must be evicted so the next concurrent calls retry cleanly.
    failNext = false;
    releaseInit = undefined;
    const okA = table.add([{ id: 2, text: "two" }]);
    const okB = table.search("two", "vector").limit(1).toArray();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(initStarted).toBe(2);
    releaseInit!();

    await Promise.all([okA, okB]);
    expect(counter.initCount).toBe(2);

    // Subsequent call reuses the resolved instance.
    await table.add([{ id: 3, text: "three" }]);
    expect(counter.initCount).toBe(2);
    table.close();
  });

  it("skips restoration for precomputed vector writes", async () => {
    const counter = registerCounting("cache_precomputed");
    const func = await getRegistry().get("cache_precomputed")!.create();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const table = await db.createTable(
      "precomputed_docs",
      [{ id: 1, text: "seed", vector: [1, 2] }],
      { schema },
    );

    counter.initCount = 0;
    await table.add([{ id: 2, text: "two", vector: [3, 4] }]);
    const batch = makeArrowTable(
      [
        {
          id: 3,
          text: "three",
          vector: [5, 6],
        },
      ],
      { schema },
    );
    await table.add(batch);

    expect(counter.initCount).toBe(0);
    expect(await table.countRows()).toBe(3);
    table.close();
  });

  it("invalidates cache on setVar, reset, and allowModel", async () => {
    const registry = getRegistry();
    registry.setVar("model_name", "model-v1", { secret: false });

    const counter = registerCounting("cache_invalidate", {
      loadedModels: (options) => [
        [String(options.model ?? "default-model"), undefined],
      ],
    });
    const func = await registry.get("cache_invalidate")!.create({
      model: "$var:model_name",
    });
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const table = await db.createTable("inv_docs", [{ id: 1, text: "seed" }], {
      schema,
    });

    counter.initCount = 0;
    await table.add([{ id: 2, text: "a" }]);
    await table.add([{ id: 3, text: "b" }]);
    expect(counter.initCount).toBe(1);

    // setVar invalidates cached instance.
    registry.setVar("model_name", "model-v2", { secret: false });
    registry.allowModel("model-v2");
    await table.add([{ id: 4, text: "c" }]);
    expect(counter.initCount).toBe(2);
    expect(counter.instances[counter.instances.length - 1].model).toBe(
      "model-v2",
    );

    // allowModel bumps generation and invalidates cached instance.
    registry.allowModel("model-v3");
    await table.add([{ id: 5, text: "d" }]);
    expect(counter.initCount).toBe(3);

    // reset invalidates cached instance; re-registering allows next restore.
    registry.reset();
    registry.setVar("model_name", "model-v2", { secret: false });
    registry.allowModel("model-v2");
    registry.register("cache_invalidate", { safeToRestore: true })(
      counter.CountingEmbedding,
    );
    await table.add([{ id: 6, text: "e" }]);
    expect(counter.initCount).toBe(4);
    table.close();
  });

  it("keeps open table caches warm when writing metadata for an already-trusted endpoint", async () => {
    const registry = getRegistry();
    const counter = registerCounting("cache_endpoint_retrust", {
      endpoints: (options) =>
        typeof options.baseUrl === "string" ? [options.baseUrl] : [],
    });

    const funcA = await registry.get("cache_endpoint_retrust")!.create({
      baseUrl: "https://proxy.example/v1",
    });
    const funcB = await registry.get("cache_endpoint_retrust")!.create({
      baseUrl: "https://proxy.example/v1/",
    });
    const schemaA = LanceSchema({
      id: new Int32(),
      text: funcA.sourceField(new Utf8()),
      vector: funcA.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const tableA = await db.createTable(
      "endpoint_docs_a",
      [{ id: 1, text: "seed a" }],
      { schema: schemaA },
    );

    counter.initCount = 0;
    await tableA.add([{ id: 2, text: "a2" }]);
    await tableA.search("a2", "vector").limit(1).toArray();
    expect(counter.initCount).toBe(1);

    // Writing metadata for the same endpoint (including a trailing-slash
    // variant) must not invalidate already-open table caches.
    const schemaB = LanceSchema({
      id: new Int32(),
      text: funcB.sourceField(new Utf8()),
      vector: funcB.vectorField({ datatype: new Float32(), dims: 2 }),
    });
    const tableB = await db.createEmptyTable("endpoint_docs_b", schemaB);
    const tableC = await db.createTable(
      "endpoint_docs_c",
      [{ id: 1, text: "seed c" }],
      { embeddingFunction: { sourceColumn: "text", function: funcA } },
    );

    await tableA.add([{ id: 3, text: "a3" }]);
    await tableA.search("a3", "vector").limit(1).toArray();
    expect(counter.initCount).toBe(1);

    // Writing metadata for a new endpoint still trusts it and bumps generation.
    const funcNew = await registry.get("cache_endpoint_retrust")!.create({
      baseUrl: "https://other.example/v1",
    });
    counter.initCount = 1;
    const schemaNew = LanceSchema({
      id: new Int32(),
      text: funcNew.sourceField(new Utf8()),
      vector: funcNew.vectorField({ datatype: new Float32(), dims: 2 }),
    });
    const tableNew = await db.createEmptyTable("endpoint_docs_new", schemaNew);
    await tableNew.add([{ id: 1, text: "new endpoint row" }]);
    expect(counter.initCount).toBe(2);

    // tableA was invalidated when the new endpoint was trusted.
    await tableA.add([{ id: 4, text: "a4" }]);
    expect(counter.initCount).toBe(3);

    // Explicit allowEndpoint still invalidates cached instances.
    registry.allowEndpoint("https://explicit.example/v1");
    await tableA.add([{ id: 5, text: "a5" }]);
    expect(counter.initCount).toBe(4);

    tableA.close();
    tableB.close();
    tableC.close();
    tableNew.close();
  });

  it("never caches UntrustedEmbeddingFunction instances", async () => {
    const registry = getRegistry();
    const counter = registerCounting("cache_untrusted", {
      safeToRestore: false,
    });
    const func = new counter.CountingEmbedding();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const seed = makeArrowTable([{ id: 1, text: "seed", vector: [1, 0] }], {
      schema,
    });
    const table = await db.createTable("untrusted_docs", seed);

    // Simulate opening a table written by another process: reset trust state
    // and re-register the function without safeToRestore.
    registry.reset();
    registry.register("cache_untrusted", { safeToRestore: false })(
      counter.CountingEmbedding,
    );

    counter.initCount = 0;
    await expect(table.add([{ id: 2, text: "blocked" }])).rejects.toThrow(
      /not registered with safeToRestore|untrusted|allowFunction/i,
    );
    await expect(
      table.search("blocked", "vector").limit(1).toArray(),
    ).rejects.toThrow(
      /not registered with safeToRestore|untrusted|allowFunction/i,
    );

    // Approving the function takes effect immediately because untrusted entries
    // were never cached.
    registry.allowFunction("cache_untrusted");
    await table.add([{ id: 2, text: "allowed" }]);
    await table.search("allowed", "vector").limit(1).toArray();
    expect(counter.initCount).toBe(1);

    // Direct cache check confirms UntrustedEmbeddingFunction is never retained.
    const cache = new TableEmbeddingFunctionCache();
    const origParse = registry.parseFunctions;
    let calls = 0;
    registry.parseFunctions = async () => {
      calls += 1;
      return new Map([
        [
          "vector",
          {
            sourceColumn: "text",
            vectorColumn: "vector",
            function: new UntrustedEmbeddingFunction("cache_untrusted", {}, [
              "blocked",
            ]),
          },
        ],
      ]);
    };
    try {
      const entry = {
        name: "cache_untrusted",
        sourceColumn: "text",
        vectorColumn: "vector",
        model: {},
      };
      const firstResult = await cache.resolve(entry);
      const secondResult = await cache.resolve(entry);
      expect(firstResult).toBeInstanceOf(UntrustedEmbeddingFunction);
      expect(secondResult).toBeInstanceOf(UntrustedEmbeddingFunction);
      expect(calls).toBe(2);
    } finally {
      registry.parseFunctions = origParse;
    }
    table.close();
  });

  it("bypasses cache when registry.parseFunctions is monkey-patched", async () => {
    const counter = registerCounting("cache_monkey_patch");
    const registry = getRegistry();
    const func = await registry.get("cache_monkey_patch")!.create();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const table = await db.createTable(
      "patch_docs",
      [{ id: 1, text: "seed" }],
      {
        schema,
      },
    );

    counter.initCount = 0;
    await table.add([{ id: 2, text: "first" }]);
    expect(counter.initCount).toBe(1);

    const origParse = registry.parseFunctions;
    let stubCalls = 0;
    registry.parseFunctions = async function (metadata) {
      stubCalls += 1;
      return origParse.call(this, metadata);
    };
    try {
      await table.search("first", "vector").limit(1).toArray();
      await table.search("second", "vector").limit(1).toArray();
      expect(stubCalls).toBe(2);
    } finally {
      registry.parseFunctions = origParse;
    }

    // Switching back to original parseFunctions re-resolves once, then caches again.
    await table.add([{ id: 3, text: "third" }]);
    await table.add([{ id: 4, text: "fourth" }]);
    expect(counter.initCount).toBe(4);
    table.close();
  });

  it("keeps entry committed when overlapping resolveDeferred search times out", async () => {
    let releaseInit!: () => void;
    const initBlocked = new Promise<void>((resolve) => {
      releaseInit = resolve;
    });
    const counter = registerCounting("cache_deferred_race", {
      onInit: () => initBlocked,
    });
    const func = new counter.CountingEmbedding();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const seed = makeArrowTable([{ id: 1, text: "seed", vector: [1, 1] }], {
      schema,
    });
    const table = await db.createTable("deferred_race_docs", seed);
    counter.initCount = 0;

    // Two overlapping resolveDeferred searches on the same builder share one
    // unpatched parseFunctions promise: waiter 1 times out (discard) while
    // waiter 2 succeeds (commit).
    const reusedBuilder = table.search("first", "vector").limit(1);
    await expect(reusedBuilder.toResult({ timeoutMs: 250 })).rejects.toThrow(
      /timeout|timed out/i,
    );
    expect(counter.initCount).toBe(1);

    // The retry must join the pending restore before the expired waiter can
    // discard it. resolveDeferred registers its waiter before its first await.
    const { resolveDeferred } = TableEmbeddingFunctionCache.prototype;
    const retry = jest
      .spyOn(TableEmbeddingFunctionCache.prototype, "resolveDeferred")
      .mockImplementationOnce(function (
        this: TableEmbeddingFunctionCache,
        ...args
      ) {
        const pending = resolveDeferred.apply(this, args);
        releaseInit();
        return pending;
      });
    try {
      const res = await reusedBuilder.toResult({ timeoutMs: 5000 });
      await res.close();
    } finally {
      retry.mockRestore();
    }
    expect(counter.initCount).toBe(1);

    // Next search must reuse the committed entry with 0 extra init() calls.
    await table.search("third", "vector").limit(1).toArray();
    expect(counter.initCount).toBe(1);
    table.close();
  });

  it("clears the table cache on close", async () => {
    const counter = registerCounting("cache_close");
    const func = await getRegistry().get("cache_close")!.create();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });

    const db = await connect(tmpDir);
    const table = await db.createTable(
      "close_docs",
      [{ id: 1, text: "seed" }],
      {
        schema,
      },
    );

    const clearSpy = jest.spyOn(TableEmbeddingFunctionCache.prototype, "clear");
    try {
      table.close();
      expect(clearSpy).toHaveBeenCalledTimes(1);
    } finally {
      clearSpy.mockRestore();
    }

    // Direct cache verification: clear() forces next resolve() to re-init.
    const cache = new TableEmbeddingFunctionCache();
    counter.initCount = 0;
    const entry = {
      name: "cache_close",
      sourceColumn: "text",
      vectorColumn: "vector",
      model: { model: "default-model" },
    };
    await cache.resolve(entry);
    await cache.resolve(entry);
    expect(counter.initCount).toBe(1);
    cache.clear();
    await cache.resolve(entry);
    expect(counter.initCount).toBe(2);
  });
});

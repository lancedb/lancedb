// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { randomUUID } from "node:crypto";
import * as tmp from "tmp";

import {
  Index,
  InvalidInputError,
  TimeoutError as LanceTimeoutError,
  MetadataCancelledError,
  MetadataPendingError,
  PaginationError,
  QueryPage,
  type Table,
  UnsupportedMetadataError,
  connect,
} from "../lancedb";

const conformanceTargets = ["embedded"];
const testPort = process.env.LANCEDB_PAGINATION_TEST_PORT;
if (testPort !== undefined) conformanceTargets.push("enterprise");

function connectConformance(target: string, dir: string) {
  if (target === "embedded") {
    return connect(dir);
  }
  return connect("db://dev", {
    apiKey: "sk_localtest",
    region: "us-east-1",
    hostOverride: `http://127.0.0.1:${Number(testPort)}`,
  });
}

it.each(conformanceTargets)(
  "paginates scans and ordered filters on %s",
  async (target) => {
    const dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connectConformance(target, dir.name);
    const name = `pagination_${randomUUID().replaceAll("-", "")}`;
    const table = await db.createTable(name, [
      { id: 1, tenant: 8, score: 1 },
      { id: 2, tenant: 7, score: 20 },
      { id: 3, tenant: 7, score: 10 },
      { id: 4, tenant: 7, score: null },
      { id: 5, tenant: 7, score: 20 },
    ]);
    try {
      const firstScan = await table.query().select(["id"]).paginate(2).toPage();
      expect(firstScan.toArray().map((row) => row.id)).toEqual([1, 2]);
      expect(firstScan.hasMore).toBe(true);
      const scan = await table
        .query()
        .select(["id"])
        .paginate(3, { pageToken: firstScan.nextPageToken })
        .toPage();
      expect(scan.toArray().map((row) => row.id)).toEqual([3, 4, 5]);
      expect(scan.nextPageToken).toBeUndefined();

      // --8<-- [start:ordered]
      let pageToken: string | undefined;
      const pages: number[][] = [];
      do {
        const page = await table
          .query()
          .where("tenant = 7")
          .orderBy({ columnName: "score", ascending: true, nullsFirst: false })
          .select(["id"])
          .paginate(2, { pageToken, maxResults: 3 })
          .toPage();
        pages.push(page.toArray().map((row) => row.id));
        pageToken = page.nextPageToken;
      } while (pageToken !== undefined);
      // --8<-- [end:ordered]
      expect(pages).toEqual([[3, 2], [5]]);

      const capped = await table
        .query()
        .where("tenant = 7")
        .select(["id"])
        .paginate(10, { maxResults: 1 })
        .toPage();
      expect(capped.toArray().map((row) => row.id)).toEqual([2]);
      expect(capped.hasMore).toBe(false);
    } finally {
      try {
        await db.dropTable(name);
      } finally {
        dir.removeCallback();
      }
    }
  },
);

it.each(conformanceTargets)(
  "paginates flat vector queries on %s",
  async (target) => {
    const dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connectConformance(target, dir.name);
    const name = `vector_pagination_${randomUUID().replaceAll("-", "")}`;
    const table = await db.createTable(name, [
      { id: 99, tenant: 8, vector: [0, 0] },
      { id: 80, tenant: 7, vector: [2, 0] },
      { id: 90, tenant: 7, vector: [1, 0] },
      { id: 20, tenant: 7, vector: [-2, 0] },
      { id: 70, tenant: 7, vector: [4, 0] },
      { id: 60, tenant: 7, vector: [3, 0] },
      ...Array.from({ length: 7 }, (_, i) => ({
        id: i + 5,
        tenant: 7,
        vector: [i + 5, 0],
      })),
    ]);
    try {
      // --8<-- [start:flat_vector]
      const vectorQuery = (vector: number[]) =>
        table
          .vectorSearch(vector)
          .column("vector")
          .distanceType("l2")
          .bypassVectorIndex()
          .where("tenant = 7");

      const queryVector = [0, 0];
      const first = await vectorQuery(queryVector)
        .select(["id"])
        .paginate(2)
        .toPage();
      // --8<-- [end:flat_vector]
      expect(first.toArray().map((row) => row.id)).toEqual([90, 80]);
      const pageToken = first.nextPageToken;
      expect(pageToken).toBeDefined();

      await table.add([{ id: 77, tenant: 7, vector: [2.5, 0] }]);
      const fresh = await vectorQuery(queryVector)
        .select(["id"])
        .paginate(10, { maxResults: 4 })
        .toPage();
      expect(fresh.toArray().map((row) => row.id)).toEqual([90, 80, 20, 77]);
      expect(fresh.nextPageToken).toBeUndefined();

      await expect(
        vectorQuery([1, 0]).paginate(10, { pageToken }).toPage(),
      ).rejects.toMatchObject({ code: "query_mismatch" });
      await expect(
        vectorQuery(queryVector).postfilter().paginate(2).toPage(),
      ).rejects.toMatchObject({ code: "unsupported" });

      const last = await vectorQuery(queryVector)
        .select(["id", "tenant"])
        .paginate(10, { pageToken })
        .toPage();
      expect(last.toArray().map((row) => row.id)).toEqual([
        20, 60, 70, 5, 6, 7, 8, 9, 10, 11,
      ]);
      expect(last.toArray().every((row) => row.tenant === 7)).toBe(true);
      expect(last.nextPageToken).toBeUndefined();
    } finally {
      try {
        await db.dropTable(name);
      } finally {
        dir.removeCallback();
      }
    }
  },
);

describe("Cursor pagination", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    table = await db.createTable("items", [
      { id: 10, label: "a", score: 30, vector: [1.0, 0.0] },
      { id: 20, label: "b", score: 10, vector: [0.0, 1.0] },
      { id: 30, label: "c", score: 20, vector: [1.0, 1.0] },
    ]);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("returns every equal-score match across Embedded FTS pages", async () => {
    const db = await connect(tmpDir.name);
    const expectedIds = Array.from({ length: 12 }, (_, id) => id);
    const documents = await db.createTable(
      "documents",
      expectedIds.map((id) => ({ id, text: "alpha" })),
    );
    await documents.createIndex("text", { config: Index.fts() });

    let pageToken: string | undefined;
    const ids: number[] = [];
    const scores = new Set<number>();
    for (const size of [5, 3, 4]) {
      const page = await documents
        .query()
        .fullTextSearch("alpha", { columns: "text" })
        .select(["id", "_score"])
        .paginate(size, { pageToken })
        .toPage();
      const rows = page.toArray();
      expect(rows).toHaveLength(size);
      ids.push(...rows.map((row) => row.id));
      for (const row of rows) scores.add(row._score);
      pageToken = page.nextPageToken;
      expect(page.hasMore).toBe(ids.length < expectedIds.length);
    }
    expect(pageToken).toBeUndefined();
    expect(ids).toEqual(expectedIds);
    expect([...scores]).toEqual([expect.any(Number)]);
  });

  it("emits nextPageToken on pages 1-2, undefined on page 3, and none on cancellation with default trackTotalHits", async () => {
    let token: string | undefined;
    const seenIds: number[] = [];
    const tokens: Array<string | undefined> = [];

    for (let i = 0; i < 3; i++) {
      const query = table
        .query()
        .paginate(1, token ? { pageToken: token } : {});
      const result = await query.toResult();
      expect(() => result.metadata()).toThrow(MetadataPendingError);
      for await (const batch of result) {
        const col = batch.getChild("id");
        for (let row = 0; row < batch.numRows; row++) {
          seenIds.push(Number(col?.get(row)));
        }
      }
      const meta = result.metadata();
      expect(meta.totalHits).toBeUndefined();
      tokens.push(meta.nextPageToken);
      token = meta.nextPageToken;
    }

    expect(seenIds).toEqual([10, 20, 30]);
    expect(tokens[0]).toBeDefined();
    expect(tokens[1]).toBeDefined();
    expect(tokens[2]).toBeUndefined();

    // Early close/return must NOT publish nextPageToken.
    const cancelled = await table.query().paginate(1).toResult();
    await cancelled.return();
    expect(() => cancelled.metadata()).toThrow(MetadataCancelledError);
  });

  it("supports toPage with ORDER BY, maxResults, totalHits, and empty-page schema preservation", async () => {
    const p1 = await table
      .query()
      .orderBy({ columnName: "score", ascending: true })
      .select(["id", "score"])
      .paginate(1, { maxResults: 2 })
      .toPage({ trackTotalHits: true });
    expect(p1).toBeInstanceOf(QueryPage);
    expect(p1.hasMore).toBe(true);
    expect(p1.nextPageToken).toBeDefined();
    expect(p1.metadata.totalHits).toEqual({ value: 3n, relation: "eq" });
    expect(p1.toArray().map((row) => row.id)).toEqual([20]);
    expect(p1.toArrow().numRows).toBe(1);

    const p2 = await table
      .query()
      .orderBy({ columnName: "score", ascending: true })
      .select(["id"])
      .paginate(2)
      .pageToken(p1.nextPageToken!)
      .maxResults(2)
      .toPage();
    expect(p2.hasMore).toBe(false);
    expect(p2.nextPageToken).toBeUndefined();
    expect(p2.toArray().map((row) => row.id)).toEqual([30]);
    expect(p2.schema.fields.map((f) => f.name)).toEqual(["id"]);

    const empty = await table.query().where("id > 999").paginate(2).toPage();
    expect(empty.hasMore).toBe(false);
    expect(empty.nextPageToken).toBeUndefined();
    expect(empty.toArray()).toEqual([]);
    expect(empty.toArrow().schema.fields.map((f) => f.name)).toContain("id");
  });

  it("enforces D1 limit/offset mutual exclusion, terminal guards, and typed PaginationError codes", async () => {
    await expect(table.query().limit(10).paginate(2).toPage()).rejects.toThrow(
      InvalidInputError,
    );
    await expect(table.query().paginate(2).limit(0).toPage()).rejects.toThrow(
      InvalidInputError,
    );
    await expect(table.query().offset(0).paginate(2).toPage()).rejects.toThrow(
      InvalidInputError,
    );
    await expect(table.query().paginate(2).offset(0).toPage()).rejects.toThrow(
      InvalidInputError,
    );
    await expect(table.query().toPage()).rejects.toThrow(InvalidInputError);
    await expect(table.query().paginate(2).toArray()).rejects.toThrow(
      InvalidInputError,
    );
    await expect(table.query().paginate(2).toArrow()).rejects.toThrow(
      InvalidInputError,
    );

    // Single-vector search paginates end-to-end; hybrid & multi-vector fail closed.
    const vp1 = await table.vectorSearch([1.0, 0.0]).paginate(2).toPage();
    expect(vp1.toArray().length).toBe(2);
    expect(vp1.hasMore).toBe(true);
    const vp2 = await table
      .vectorSearch([1.0, 0.0])
      .paginate(2, { pageToken: vp1.nextPageToken })
      .toPage();
    expect(vp2.toArray().length).toBe(1);
    expect(vp2.hasMore).toBe(false);
    expect(
      [...vp1.toArray(), ...vp2.toArray()]
        .map((r) => r.id)
        .sort((a, b) => a - b),
    ).toEqual([10, 20, 30]);

    try {
      await table
        .vectorSearch([1.0, 0.0])
        .addQueryVector([0.0, 1.0])
        .paginate(2)
        .toPage();
      throw new Error("expected PaginationError");
    } catch (error) {
      expect(error).toBeInstanceOf(PaginationError);
      expect((error as PaginationError).code).toBe("unsupported");
    }

    // Snapshot pin across concurrent write + query mismatch + invalid token.
    const p1 = await table.query().paginate(2).toPage();
    await table.add([{ id: 40, label: "d", score: 40, vector: [0.5, 0.5] }]);
    const p2 = await table
      .query()
      .paginate(2, { pageToken: p1.nextPageToken })
      .toPage();
    expect(p2.toArray().map((row) => row.id)).toEqual([30]);
    expect(p2.hasMore).toBe(false);

    try {
      await table
        .query()
        .where("id > 0")
        .paginate(2, { pageToken: p1.nextPageToken })
        .toPage();
      throw new Error("expected PaginationError");
    } catch (error) {
      expect(error).toBeInstanceOf(PaginationError);
      expect((error as PaginationError).code).toBe("query_mismatch");
    }

    try {
      await table.query().paginate(2, { pageToken: "bad-token" }).toPage();
      throw new Error("expected PaginationError");
    } catch (error) {
      expect(error).toBeInstanceOf(PaginationError);
      expect((error as PaginationError).code).toBe("invalid_token");
    }
  });

  it("keeps native pagination state across async conversions, hides internal markers, rejects plan inspection, and skips AutoQuery snapshot re-routing on continuation", async () => {
    // Internal markPaginated helper must not exist on public query builders.
    expect("markPaginated" in table.query()).toBe(false);

    // Async multi-vector conversion preserves pagination and fails closed as unsupported.
    try {
      await table
        .vectorSearch([1.0, 0.0])
        .paginate(1)
        .addQueryVector(Promise.resolve([0.0, 1.0]))
        .toPage();
      throw new Error("expected PaginationError");
    } catch (error) {
      expect(error).toBeInstanceOf(PaginationError);
      expect((error as PaginationError).code).toBe("unsupported");
    }

    // Async single-vector conversion preserves pagination state and executes cleanly.
    const asyncVec = table
      .query()
      .paginate(1)
      .nearestTo(Promise.resolve([1.0, 0.0]));
    await expect(asyncVec.toArrow()).rejects.toThrow(InvalidInputError);
    const asyncVecPage = await asyncVec.toPage();
    expect(asyncVecPage.toArray().length).toBe(1);
    expect(asyncVecPage.hasMore).toBe(true);

    // Plan inspection rejects paginated queries while outputSchema() succeeds.
    const schema = await table.query().paginate(1).outputSchema();
    expect(schema.fields.map((f) => f.name)).toContain("id");
    for (const planCall of [
      () => table.query().paginate(1).explainPlan(),
      () => table.query().paginate(1).analyzePlan(),
    ]) {
      try {
        await planCall();
        throw new Error("expected PaginationError");
      } catch (error) {
        expect(error).toBeInstanceOf(PaginationError);
        expect((error as PaginationError).code).toBe("unsupported");
      }
    }

    // AutoQuery continuation must NOT call querySnapshot() (which would pin the
    // latest version and risk conflicting with the token or re-routing to vector).
    type SnapshotCountingNative = {
      querySnapshot: () => Promise<unknown>;
    };
    const native = (table as unknown as { inner: SnapshotCountingNative })
      .inner;
    const origQuerySnapshot = native.querySnapshot.bind(native);
    let snapshotCalls = 0;
    native.querySnapshot = async () => {
      snapshotCalls += 1;
      return await origQuerySnapshot();
    };
    try {
      // Non-empty pageToken skips querySnapshot() on AutoQuery continuation.
      try {
        await table
          .search("a")
          .paginate(1, { pageToken: "bad-token" })
          .toPage();
        throw new Error("expected PaginationError");
      } catch (error) {
        expect(error).toBeInstanceOf(PaginationError);
        expect((error as PaginationError).code).toBe("invalid_token");
      }
      expect(snapshotCalls).toBe(0);

      // Empty pageToken "" is treated as page 1, so AutoQuery still resolves
      // initial routing via querySnapshot().
      try {
        await table.search("a").paginate(1, { pageToken: "" }).toPage();
      } catch {
        // FTS index is not built on this fixture; only snapshot routing matters.
      }
      expect(snapshotCalls).toBe(1);

      // timeoutMs must bound AutoQuery querySnapshot() preparation for both
      // toPage() and toResult().
      let releaseSnapshot!: () => void;
      native.querySnapshot = async () => {
        await new Promise<void>((resolve) => {
          releaseSnapshot = resolve;
        });
        return await origQuerySnapshot();
      };
      const startPage = Date.now();
      await expect(
        table.search("a").paginate(1).toPage({ timeoutMs: 15 }),
      ).rejects.toThrow(LanceTimeoutError);
      expect(Date.now() - startPage).toBeLessThan(500);
      releaseSnapshot();

      const startResult = Date.now();
      await expect(
        table.search("a").paginate(1).toResult({ timeoutMs: 15 }),
      ).rejects.toThrow(LanceTimeoutError);
      expect(Date.now() - startResult).toBeLessThan(500);
      releaseSnapshot();

      // Max u32 timeoutMs (0xffffffff) must NOT overflow Node setTimeout into a 1ms timeout.
      native.querySnapshot = origQuerySnapshot;
      const hugeTimeoutPage = await table
        .query()
        .paginate(2)
        .toPage({ timeoutMs: 0xffffffff });
      expect(hugeTimeoutPage.toArray().length).toBe(2);
    } finally {
      native.querySnapshot = origQuerySnapshot;
    }

    // AutoQuery must NOT invoke embedding provider after timeoutMs already expired.
    const { createAutoQuery } = await import("../lancedb/query");
    let releaseSlowSnapshot!: () => void;
    let embeddingCalls = 0;
    const fakeSchema = await table.schema();
    fakeSchema.metadata.set("embedding_functions", '[{"name":"fake"}]');
    // Build an IPC buffer whose schema carries embedding_functions metadata.
    const arrow = await import("apache-arrow");
    const fakeArrowTbl = new arrow.Table(fakeSchema, []);
    const fakeSchemaIpc = Buffer.from(arrow.tableToIPC(fakeArrowTbl, "stream"));
    const fakeNativeTable = {
      isNative: () => true,
      querySnapshot: async () => {
        await new Promise<void>((resolve) => {
          releaseSlowSnapshot = resolve;
        });
        return {
          schema: async () => fakeSchemaIpc,
          query: () => {
            throw new Error("should not reach query after timeout");
          },
        };
      },
    };
    const auto = createAutoQuery(
      fakeNativeTable as never,
      "hello",
      null,
      async () => {
        embeddingCalls += 1;
        return { column: "vector", vector: [1, 0] };
      },
    );
    await expect(auto.paginate(1).toPage({ timeoutMs: 15 })).rejects.toThrow(
      LanceTimeoutError,
    );
    expect(embeddingCalls).toBe(0);
    releaseSlowSnapshot();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(embeddingCalls).toBe(0);

    // Pausing getRegistry().parseFunctions() across timeoutMs via public
    // table.search("hello", "auto" | "vector") must NOT call
    // computeQueryEmbeddings() once parseFunctions() resolves after timeout.
    const { LanceSchema, getRegistry, register, TextEmbeddingFunction } =
      await import("../lancedb/embedding");
    let computeQueryCalls = 0;
    const providerName = `slow_init_timeout_${Date.now()}`;
    @register(providerName)
    class SlowInitEmbedding extends TextEmbeddingFunction {
      ndims(): number {
        return 2;
      }
      async generateEmbeddings(texts: string[]): Promise<number[][]> {
        return texts.map(() => [1, 0]);
      }
      override async computeQueryEmbeddings(_data: string): Promise<number[]> {
        computeQueryCalls += 1;
        return [1, 0];
      }
    }
    const embDb = await connect(tmpDir.name);
    const func = getRegistry().get(providerName)!.create();
    const embSchema = LanceSchema({
      text: func.sourceField(new arrow.Utf8()),
      vector: func.vectorField(),
    });
    const embTable = await embDb.createTable(
      `emb_timeout_${Date.now()}`,
      [{ text: "hello" }],
      { schema: embSchema },
    );
    const registry = getRegistry();
    const origParseFunctions = registry.parseFunctions.bind(registry);
    try {
      for (const route of ["auto", "vector"] as const) {
        let releaseParse!: () => void;
        registry.parseFunctions = async (metadata) => {
          await new Promise<void>((resolve) => {
            releaseParse = resolve;
          });
          return origParseFunctions(metadata);
        };
        await expect(
          embTable.search("hello", route).paginate(1).toPage({ timeoutMs: 30 }),
        ).rejects.toThrow(LanceTimeoutError);
        expect(computeQueryCalls).toBe(0);
        releaseParse();
        await new Promise((resolve) => setTimeout(resolve, 30));
        expect(computeQueryCalls).toBe(0);

        // Immediately retrying on the SAME builder while the first call's
        // parseFunctions() is still pending must use the retry's own deadline
        // instead of inheriting the first call's expired TimeoutError.
        const resolvers: Array<() => void> = [];
        registry.parseFunctions = async (metadata) => {
          await new Promise<void>((resolve) => {
            resolvers.push(resolve);
          });
          return origParseFunctions(metadata);
        };
        const reusedBuilder = embTable.search("hello", route);
        await expect(reusedBuilder.toResult({ timeoutMs: 30 })).rejects.toThrow(
          LanceTimeoutError,
        );
        expect(computeQueryCalls).toBe(0);
        const retryPromise = reusedBuilder.toResult({ timeoutMs: 5000 });
        setTimeout(() => {
          for (const resolve of resolvers.splice(0)) resolve();
        }, 40);
        const retryRes = await retryPromise;
        await retryRes.close();
        expect(computeQueryCalls).toBe(1);
        computeQueryCalls = 0;

        // Same immediate retry check with paginate(1).toPage(): must succeed
        // after preparation unblocks, not surface stale TimeoutError.
        const pagedBuilder = embTable.search("hello", route).paginate(1);
        await expect(pagedBuilder.toPage({ timeoutMs: 30 })).rejects.toThrow(
          LanceTimeoutError,
        );
        expect(computeQueryCalls).toBe(0);
        const pagedRetryPromise = pagedBuilder.toPage({ timeoutMs: 5000 });
        setTimeout(() => {
          for (const resolve of resolvers.splice(0)) resolve();
        }, 40);
        const pagedRetryRes = await pagedRetryPromise;
        expect(pagedRetryRes.toArray().length).toBe(1);
        expect(computeQueryCalls).toBe(1);
        computeQueryCalls = 0;
      }

      // Pausing INSIDE computeQueryEmbeddings() across timeoutMs and retrying
      // immediately on the same builder must share the in-flight provider call
      // (total provider calls === 1, never launching a concurrent duplicate).
      registry.parseFunctions = origParseFunctions;
      let activeProviderCalls = 0;
      let totalComputeCalls = 0;
      let releaseCompute!: () => void;
      const slowComputeName = `slow_compute_timeout_${Date.now()}`;
      @register(slowComputeName)
      class SlowComputeEmbedding extends TextEmbeddingFunction {
        ndims(): number {
          return 2;
        }
        async generateEmbeddings(texts: string[]): Promise<number[][]> {
          return texts.map(() => [1, 0]);
        }
        override async computeQueryEmbeddings(
          _data: string,
        ): Promise<number[]> {
          totalComputeCalls += 1;
          activeProviderCalls += 1;
          if (activeProviderCalls > 1) {
            activeProviderCalls -= 1;
            throw new Error("concurrent provider calls exceeded limit 1");
          }
          try {
            await new Promise<void>((resolve) => {
              releaseCompute = resolve;
            });
            return [1, 0];
          } finally {
            activeProviderCalls -= 1;
          }
        }
      }
      const computeFunc = getRegistry().get(slowComputeName)!.create();
      const computeSchema = LanceSchema({
        text: computeFunc.sourceField(new arrow.Utf8()),
        vector: computeFunc.vectorField(),
      });
      const computeTable = await embDb.createTable(
        `emb_compute_timeout_${Date.now()}`,
        [{ text: "hello" }],
        { schema: computeSchema },
      );
      for (const route of ["auto", "vector"] as const) {
        totalComputeCalls = 0;
        const builder = computeTable.search("hello", route);
        await expect(builder.toResult({ timeoutMs: 30 })).rejects.toThrow(
          LanceTimeoutError,
        );
        expect(totalComputeCalls).toBe(1);
        const retryPromise = builder.toResult({ timeoutMs: 5000 });
        setTimeout(() => releaseCompute(), 30);
        const retryResult = await retryPromise;
        await retryResult.close();
        expect(totalComputeCalls).toBe(1);
      }
      void SlowComputeEmbedding;
    } finally {
      registry.parseFunctions = origParseFunctions;
    }
    void SlowInitEmbedding;
  });

  it("preserves route, pinned snapshot, and snapshot_id verification for Node embedding continuations", async () => {
    const arrow = await import("apache-arrow");
    const { LanceSchema, getRegistry, register, TextEmbeddingFunction } =
      await import("../lancedb/embedding");
    const { createAutoQuery, createEmbeddingQuery, VectorQuery } = await import(
      "../lancedb/query"
    );
    const embDir = tmp.dirSync({ unsafeCleanup: true }).name;
    const embDb = await connect(embDir);
    let embedCalls = 0;
    const fnName = `paged_emb_${Date.now()}`;

    @register(fnName)
    class PagedEmbedding extends TextEmbeddingFunction {
      ndims(): number {
        return 2;
      }
      async generateEmbeddings(texts: string[]): Promise<number[][]> {
        return texts.map((t, i) => [i * 1.0, t.length * 0.01]);
      }
      override async computeQueryEmbeddings(_data: string): Promise<number[]> {
        embedCalls += 1;
        return [0.0, 0.0];
      }
    }

    const fn = getRegistry().get(fnName)!.create();
    const embSchema = LanceSchema({
      id: new arrow.Int32(),
      text: fn.sourceField(new arrow.Utf8()),
      vector: fn.vectorField(),
    });
    const embTable = await embDb.createTable(
      "emb_paged",
      [
        { id: 1, text: "a" },
        { id: 2, text: "bb" },
        { id: 3, text: "ccc" },
      ],
      { schema: embSchema },
    );

    // 0. Deferred embedding query + addQueryVector(Promise) + paginate must reject
    //    with PaginationError("unsupported") BEFORE invoking the embedding provider.
    embedCalls = 0;
    try {
      const vecQuery = embTable.search("hello", "vector");
      expect(vecQuery).toBeInstanceOf(VectorQuery);
      await (vecQuery as InstanceType<typeof VectorQuery>)
        .addQueryVector(Promise.resolve([0.0, 1.0]))
        .paginate(1)
        .toPage();
      throw new Error("expected PaginationError");
    } catch (error) {
      expect(error).toBeInstanceOf(PaginationError);
      expect((error as PaginationError).code).toBe("unsupported");
    }
    expect(embedCalls).toBe(0);

    // 0b. Enterprise Page 1 client-side embedding pagination must fail closed
    //     BEFORE invoking the embedding provider or any query RPC.
    const embMetadata = new Map<string, string>([
      [
        "embedding_functions",
        JSON.stringify([
          { sourceColumn: "text", vectorColumn: "vector", name: fnName },
        ]),
      ],
    ]);
    const fakeEnterpriseSchema = new arrow.Schema(
      [
        new arrow.Field("id", new arrow.Int32(), false),
        new arrow.Field("text", new arrow.Utf8(), false),
        new arrow.Field(
          "vector",
          new arrow.FixedSizeList(
            2,
            new arrow.Field("item", new arrow.Float32(), true),
          ),
          false,
        ),
      ],
      embMetadata,
    );
    const fakeEnterpriseSchemaIpc = Buffer.from(
      arrow.tableToIPC(new arrow.Table(fakeEnterpriseSchema), "stream"),
    );
    const fakeEnterpriseNativeTable = {
      isNative: () => false,
      querySnapshot: async () => fakeEnterpriseNativeTable,
      schema: async () => fakeEnterpriseSchemaIpc,
      schemaForPageToken: async () => {
        throw new PaginationError(
          "client-side embedding pagination is not supported on Enterprise tables",
          { code: "unsupported" },
        );
      },
      query: () => {
        throw new Error("enterprise query RPC must not be called");
      },
    };
    let enterpriseEmbedCalls = 0;
    for (const q of [
      createAutoQuery(
        fakeEnterpriseNativeTable as never,
        "hello",
        null,
        async () => {
          enterpriseEmbedCalls += 1;
          return { column: "vector", vector: [1, 0] };
        },
      ),
      createEmbeddingQuery(fakeEnterpriseNativeTable as never, async () => {
        enterpriseEmbedCalls += 1;
        return { column: "vector", vector: [1, 0] };
      }),
    ]) {
      try {
        await q.paginate(1).toPage();
        throw new Error("expected PaginationError");
      } catch (error) {
        expect(error).toBeInstanceOf(PaginationError);
        expect((error as PaginationError).code).toBe("unsupported");
      }
    }
    expect(enterpriseEmbedCalls).toBe(0);

    // 1. Passing a scan_keyset token to AutoQuery must fail with query_mismatch
    //    and NEVER execute an ordinary scan.
    const scanPage = await embTable.query().paginate(1).toPage();
    try {
      await embTable
        .search("hello", "auto")
        .paginate(1, { pageToken: scanPage.nextPageToken })
        .toPage();
      throw new Error("expected PaginationError");
    } catch (error) {
      expect(error).toBeInstanceOf(PaginationError);
      expect((error as PaginationError).code).toBe("query_mismatch");
    }

    // 2. Both AutoQuery ("auto") and createEmbeddingQuery ("vector") preserve
    //    the pinned snapshot across an intervening append and across an
    //    intervening overwrite removing embedding_functions (fresh Page 2 builder).
    for (const route of ["auto", "vector"] as const) {
      const tName = `emb_cont_${route}_${Date.now()}`;
      const tbl = await embDb.createTable(
        tName,
        [
          { id: 1, text: "one" },
          { id: 2, text: "two" },
          { id: 3, text: "three" },
        ],
        { schema: embSchema },
      );

      const p1 = await tbl.search("query", route).paginate(2).toPage();
      expect(p1.toArray().length).toBe(2);
      expect(p1.hasMore).toBe(true);
      const p1Ids = p1.toArray().map((r) => r.id);

      // Intervening append must NOT appear in Page 2.
      await tbl.add([{ id: 99, text: "appended" }]);
      const p2AfterAppend = await tbl
        .search("query", route)
        .paginate(2, { pageToken: p1.nextPageToken })
        .toPage();
      expect(p2AfterAppend.hasMore).toBe(false);
      expect(
        [...p1Ids, ...p2AfterAppend.toArray().map((r) => r.id)].sort(),
      ).toEqual([1, 2, 3]);

      // Closing the table lets a page that is still being prepared finish.
      const closing = await embDb.openTable(tName);
      const p2WhileClosing = closing
        .search("query", route)
        .paginate(2, { pageToken: p1.nextPageToken })
        .toPage();
      closing.close();
      expect((await p2WhileClosing).toArray()).toHaveLength(1);

      // Intervening overwrite with a plain Arrow table WITHOUT embedding_functions
      // metadata: verify metadata removal, then verify a fresh Page 2 builder
      // resolves the pinned snapshot schema and succeeds.
      const plainVectorData = arrow.makeData({
        type: new arrow.FixedSizeList(
          2,
          new arrow.Field("item", new arrow.Float32(), true),
        ),
        length: 1,
        child: arrow.vectorFromArray([0.0, 0.0], new arrow.Float32()).data[0],
      });
      const plainArrowTable = new arrow.Table({
        id: arrow.vectorFromArray([200], new arrow.Int32()),
        text: arrow.vectorFromArray(["plain"], new arrow.Utf8()),
        vector: arrow.makeVector(plainVectorData),
      });
      await tbl.add(plainArrowTable, { mode: "overwrite" });
      expect(
        (await tbl.schema()).metadata.get("embedding_functions"),
      ).toBeUndefined();

      const p2AfterOverwrite = await tbl
        .search("query", route)
        .paginate(2, { pageToken: p1.nextPageToken })
        .toPage();
      expect(p2AfterOverwrite.hasMore).toBe(false);
      expect(
        [...p1Ids, ...p2AfterOverwrite.toArray().map((r) => r.id)].sort(),
      ).toEqual([1, 2, 3]);

      // 3. Same-version drop-and-recreate replacement must fail with
      //    snapshot_mismatch and invoke ZERO embedding provider calls.
      const savedToken = p1.nextPageToken!;
      await embDb.dropTable(tName);
      const recreated = await embDb.createTable(
        tName,
        [
          { id: 500, text: "replaced" },
          { id: 501, text: "replaced2" },
        ],
        { schema: embSchema },
      );
      embedCalls = 0;
      try {
        await recreated
          .search("query", route)
          .paginate(2, { pageToken: savedToken })
          .toPage();
        throw new Error("expected PaginationError");
      } catch (error) {
        expect(error).toBeInstanceOf(PaginationError);
        expect((error as PaginationError).code).toBe("snapshot_mismatch");
      }
      expect(embedCalls).toBe(0);
    }

    void PagedEmbedding;
  });

  it("delegates cursor-kind inspection to Rust SSOT, preserves pre-inspection guards, and hides internal napi exports", async () => {
    const arrow = await import("apache-arrow");
    const publicExports = await import("../lancedb");
    const { LanceSchema, getRegistry, register, TextEmbeddingFunction } =
      await import("../lancedb/embedding");
    const { createAutoQuery, createEmbeddingQuery } = await import(
      "../lancedb/query"
    );

    // Internal napi cursor-inspection plumbing must never leak into the public API.
    expect("inspectPageTokenCursorKind" in publicExports).toBe(false);
    expect("PageTokenCursorInspection" in publicExports).toBe(false);

    const dir = tmp.dirSync({ unsafeCleanup: true }).name;
    const db = await connect(dir);
    const fnName = `ssot_cursor_${Date.now()}`;
    @register(fnName)
    class SsotCursorEmbedding extends TextEmbeddingFunction {
      ndims(): number {
        return 2;
      }
      async generateEmbeddings(texts: string[]): Promise<number[][]> {
        return texts.map((_, i) => [1.0, i * 0.1]);
      }
      override async computeQueryEmbeddings(_data: string): Promise<number[]> {
        return [1.0, 0.0];
      }
    }

    const fn = getRegistry().get(fnName)!.create();
    const embSchema = LanceSchema({
      id: new arrow.Int32(),
      text: fn.sourceField(new arrow.Utf8()),
      vector: fn.vectorField(),
    });
    const embTable = await db.createTable(
      "ssot_cursor_table",
      [
        { id: 1, text: "alpha one" },
        { id: 2, text: "alpha two" },
        { id: 3, text: "alpha three" },
      ],
      { schema: embSchema },
    );
    await embTable.createIndex("text", { config: Index.fts() });

    const vectorPage = await embTable
      .search("alpha", "vector")
      .paginate(1)
      .toPage();
    const ftsPage = await embTable
      .query()
      .fullTextSearch("alpha", { columns: "text" })
      .paginate(1)
      .toPage();
    const scanPage = await embTable.query().paginate(1).toPage();

    const vectorToken = vectorPage.nextPageToken!;
    const ftsToken = ftsPage.nextPageToken!;
    const scanToken = scanPage.nextPageToken!;
    expect(vectorToken).toBeDefined();
    expect(ftsToken).toBeDefined();
    expect(scanToken).toBeDefined();

    // 1. Enterprise AutoQuery continuation: valid fts_search_after dispatches FTS
    //    directly via table.query().fullTextSearch(...) without snapshot/schema calls,
    //    while valid vector_frontier fails closed as unsupported with 0 embedding calls.
    const enterpriseSchemaIpc = Buffer.from(
      arrow.tableToIPC(
        new arrow.Table(
          new arrow.Schema([new arrow.Field("id", new arrow.Int32())]),
        ),
        "stream",
      ),
    );
    let enterpriseQueryCalls = 0;
    let enterpriseSnapshotCalls = 0;
    let enterpriseSchemaForTokenCalls = 0;
    const ftsDispatches: Array<{ query: string; columns: string[] | null }> =
      [];
    const dispatchedPageSizes: number[] = [];
    const dispatchedTokens: string[] = [];
    const enterpriseMock = {
      isNative: () => false,
      querySnapshot: async () => {
        enterpriseSnapshotCalls += 1;
        throw new Error("querySnapshot must not be called on continuation");
      },
      schema: async () => enterpriseSchemaIpc,
      schemaForPageToken: async () => {
        enterpriseSchemaForTokenCalls += 1;
        throw new Error("schemaForPageToken must not be called on Enterprise");
      },
      query: () => {
        enterpriseQueryCalls += 1;
        return {
          fullTextSearch: (fts: {
            query: string;
            columns: string[] | null;
          }) => {
            ftsDispatches.push(fts);
          },
          paginate: (size: number) => {
            dispatchedPageSizes.push(size);
          },
          pageToken: (tok: string) => {
            dispatchedTokens.push(tok);
          },
          executePageWithMetadata: async () => ({
            nextBatch: async () => null,
            totalHits: () => null,
            nextPageToken: () => null,
            schema: () => enterpriseSchemaIpc,
            close: async () => {
              // Mock stream has no native resources to release.
            },
          }),
        };
      },
    };

    let enterpriseEmbedCalls = 0;
    const entFtsPage = await createAutoQuery(
      enterpriseMock as never,
      "alpha",
      ["text"],
      async () => {
        enterpriseEmbedCalls += 1;
        return { column: "vector", vector: [1, 0] };
      },
    )
      .paginate(1, { pageToken: ftsToken })
      .toPage();
    expect(entFtsPage.toArray()).toEqual([]);
    expect(enterpriseQueryCalls).toBe(1);
    expect(ftsDispatches).toEqual([{ query: "alpha", columns: ["text"] }]);
    expect(dispatchedPageSizes).toEqual([1]);
    expect(dispatchedTokens).toEqual([ftsToken]);
    expect(enterpriseSnapshotCalls).toBe(0);
    expect(enterpriseSchemaForTokenCalls).toBe(0);
    expect(enterpriseEmbedCalls).toBe(0);

    try {
      await createAutoQuery(
        enterpriseMock as never,
        "alpha",
        null,
        async () => {
          enterpriseEmbedCalls += 1;
          return { column: "vector", vector: [1, 0] };
        },
      )
        .paginate(1, { pageToken: vectorToken })
        .toPage();
      throw new Error("expected PaginationError");
    } catch (error) {
      expect(error).toBeInstanceOf(PaginationError);
      expect((error as PaginationError).code).toBe("unsupported");
    }
    expect(enterpriseQueryCalls).toBe(1);
    expect(enterpriseEmbedCalls).toBe(0);

    // 2. Valid-token error precedence:
    //    - Embedded auto + valid vector_frontier + trackTotalHits -> UnsupportedMetadataError
    //      before calling schemaForPageToken.
    //    - Embedded vector + valid fts_search_after -> query_mismatch (0 embedding calls).
    //    - Embedded auto + valid scan_keyset -> query_mismatch.
    type InspectableNative = {
      isNative: () => boolean;
      schemaForPageToken: (tok: string) => Promise<Buffer>;
      query: () => unknown;
    };
    const embNative = (embTable as unknown as { inner: InspectableNative })
      .inner;
    const origSchemaForPageToken = embNative.schemaForPageToken.bind(embNative);
    let schemaForTokenCalls = 0;
    embNative.schemaForPageToken = async (tok: string) => {
      schemaForTokenCalls += 1;
      return await origSchemaForPageToken(tok);
    };
    try {
      await expect(
        embTable
          .search("alpha", "auto")
          .paginate(1, { pageToken: vectorToken })
          .toPage({ trackTotalHits: true }),
      ).rejects.toThrow(UnsupportedMetadataError);
      expect(schemaForTokenCalls).toBe(0);

      let vecEmbedCalls = 0;
      try {
        await createEmbeddingQuery(embNative as never, async () => {
          vecEmbedCalls += 1;
          return { column: "vector", vector: [1, 0] };
        })
          .paginate(1, { pageToken: ftsToken })
          .toPage();
        throw new Error("expected PaginationError");
      } catch (error) {
        expect(error).toBeInstanceOf(PaginationError);
        expect((error as PaginationError).code).toBe("query_mismatch");
      }
      expect(vecEmbedCalls).toBe(0);

      try {
        await embTable
          .search("alpha", "auto")
          .paginate(1, { pageToken: scanToken })
          .toPage();
        throw new Error("expected PaginationError");
      } catch (error) {
        expect(error).toBeInstanceOf(PaginationError);
        expect((error as PaginationError).code).toBe("query_mismatch");
      }

      // 3. Malformed lpt1. tokens retaining v=1 and cursor.kind:
      //    - Routes reaching cursor inspection fail closed with invalid_token and
      //      Rust's detailed "Invalid page token: ..." message (0 embedding calls).
      //    - Pre-inspection-guarded routes (Enterprise vector, Enterprise auto +
      //      trackTotalHits, Embedded hybrid vector) preserve their existing guards.
      const malformedTokens = [
        `lpt1.${Buffer.from(
          JSON.stringify({ v: 1, cursor: { kind: "vector_frontier" } }),
        ).toString("base64url")}`,
        `lpt1.${Buffer.from(
          JSON.stringify({ v: 1, cursor: { kind: "fts_search_after" } }),
        ).toString("base64url")}`,
        `lpt1.${Buffer.from(
          `{"v":1,"snapshot_version":1,"snapshot_id":"v1:${"a".repeat(64)}","query_fp":"${"b".repeat(64)}","emitted":1,"extra":true,"cursor":{"kind":"scan_keyset","frag_ord":0,"frag_id":0,"row_off":1}}`,
        ).toString("base64url")}`,
        `lpt1.${"a".repeat(4096)}`,
      ];

      for (const badToken of malformedTokens) {
        let embedCalls = 0;
        const onEmbed = async () => {
          embedCalls += 1;
          return { column: "vector", vector: [1, 0] };
        };

        // Embedded auto (reaches inspection)
        try {
          await createAutoQuery(embNative as never, "alpha", null, onEmbed)
            .paginate(1, { pageToken: badToken })
            .toPage();
          throw new Error("expected PaginationError");
        } catch (error) {
          expect(error).toBeInstanceOf(PaginationError);
          expect((error as PaginationError).code).toBe("invalid_token");
          expect((error as PaginationError).message).toMatch(
            /^Invalid page token: /,
          );
        }

        // Enterprise auto without trackTotalHits (reaches inspection)
        const prevEntQueries = enterpriseQueryCalls;
        try {
          await createAutoQuery(enterpriseMock as never, "alpha", null, onEmbed)
            .paginate(1, { pageToken: badToken })
            .toPage();
          throw new Error("expected PaginationError");
        } catch (error) {
          expect(error).toBeInstanceOf(PaginationError);
          expect((error as PaginationError).code).toBe("invalid_token");
          expect((error as PaginationError).message).toMatch(
            /^Invalid page token: /,
          );
        }
        expect(enterpriseQueryCalls).toBe(prevEntQueries);

        // Embedded non-hybrid vector (reaches inspection)
        try {
          await createEmbeddingQuery(embNative as never, onEmbed)
            .paginate(1, { pageToken: badToken })
            .toPage();
          throw new Error("expected PaginationError");
        } catch (error) {
          expect(error).toBeInstanceOf(PaginationError);
          expect((error as PaginationError).code).toBe("invalid_token");
          expect((error as PaginationError).message).toMatch(
            /^Invalid page token: /,
          );
        }

        // Enterprise vector (pre-inspection guard -> unsupported)
        try {
          await createEmbeddingQuery(enterpriseMock as never, onEmbed)
            .paginate(1, { pageToken: badToken })
            .toPage();
          throw new Error("expected PaginationError");
        } catch (error) {
          expect(error).toBeInstanceOf(PaginationError);
          expect((error as PaginationError).code).toBe("unsupported");
        }

        // Enterprise auto + trackTotalHits (pre-inspection guard -> UnsupportedMetadataError)
        await expect(
          createAutoQuery(enterpriseMock as never, "alpha", null, onEmbed)
            .paginate(1, { pageToken: badToken })
            .toPage({ trackTotalHits: true }),
        ).rejects.toThrow(UnsupportedMetadataError);

        // Embedded hybrid vector (pre-inspection guard -> unsupported)
        try {
          await createEmbeddingQuery(embNative as never, onEmbed, {
            query: "alpha",
            columns: null,
          })
            .paginate(1, { pageToken: badToken })
            .toPage();
          throw new Error("expected PaginationError");
        } catch (error) {
          expect(error).toBeInstanceOf(PaginationError);
          expect((error as PaginationError).code).toBe("unsupported");
        }

        expect(embedCalls).toBe(0);
        expect(schemaForTokenCalls).toBe(0);
      }
    } finally {
      embNative.schemaForPageToken = origSchemaForPageToken;
    }

    void SsotCursorEmbedding;
  });
});

describe("pagination argument validation atomicity", () => {
  it("validates paginate, pageToken, and maxResults before mutating query state", async () => {
    const dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(dir.name);
    const name = `pagination_validate_${randomUUID().replaceAll("-", "")}`;
    const table = await db.createTable(name, [
      { id: 1, text: "alpha", vector: [1, 0] },
      { id: 2, text: "beta", vector: [0.9, 0.1] },
      { id: 3, text: "gamma", vector: [0, 1] },
    ]);
    try {
      const builders = [
        () => table.query(),
        () => table.vectorSearch([1, 0]),
        () => table.vectorSearch(Promise.resolve([1, 0])),
        () => table.search([1, 0]),
      ];

      for (const make of builders) {
        for (const badPageSize of [
          0,
          -1,
          1.5,
          Number.NaN,
          Number.POSITIVE_INFINITY,
          4294967296,
          "2",
          null,
          undefined,
        ]) {
          const q = make();
          expect(() => q.paginate(badPageSize as unknown as number)).toThrow(
            badPageSize === 0 ? InvalidInputError : Error,
          );
          await expect(q.toPage()).rejects.toThrow(InvalidInputError);
          expect((await q.limit(1).toArray()).length).toBe(1);
        }

        for (const badMax of [
          -1,
          1.5,
          Number.NaN,
          Number.POSITIVE_INFINITY,
          Number.NEGATIVE_INFINITY,
          4294967296,
          "2",
          null,
        ]) {
          const q = make();
          expect(() =>
            q.paginate(2, { maxResults: badMax as unknown as number }),
          ).toThrow(Error);
          await expect(q.toPage()).rejects.toThrow(InvalidInputError);
          expect((await q.limit(1).toArray()).length).toBe(1);
        }

        for (const badToken of [null, 123, true, {}, ["tok"]]) {
          const q = make();
          expect(() =>
            q.paginate(2, { pageToken: badToken as unknown as string }),
          ).toThrow(TypeError);
          await expect(q.toPage()).rejects.toThrow(InvalidInputError);
          expect((await q.limit(1).toArray()).length).toBe(1);
        }

        const mixed = make();
        expect(() =>
          mixed.paginate(2, { pageToken: "tok", maxResults: -1 }),
        ).toThrow(Error);
        await expect(mixed.toPage()).rejects.toThrow(InvalidInputError);
        expect((await mixed.limit(1).toArray()).length).toBe(1);

        const p1 = await make().paginate(1).toPage();
        expect(p1.nextPageToken).toBeDefined();
        const expectedPage2Ids = (
          await make().paginate(1, { pageToken: p1.nextPageToken }).toPage()
        )
          .toArray()
          .map((row) => row.id);

        // Failed pageToken() must preserve an existing token and page size.
        const resumed = make().paginate(1, { pageToken: p1.nextPageToken });
        expect(() => resumed.pageToken(123 as unknown as string)).toThrow(
          TypeError,
        );
        expect((await resumed.toPage()).toArray().map((row) => row.id)).toEqual(
          expectedPage2Ids,
        );

        // Failed paginate() with valid pageToken + invalid maxResults must preserve
        // pageSize, pageToken, and maxResults on an already-paginated builder.
        const active = make().paginate(1, { pageToken: p1.nextPageToken });
        expect(() =>
          active.paginate(2, { pageToken: "other-tok", maxResults: -1 }),
        ).toThrow(Error);
        expect((await active.toPage()).toArray().map((row) => row.id)).toEqual(
          expectedPage2Ids,
        );

        const directMax = make();
        expect(() =>
          directMax.maxResults(undefined as unknown as number),
        ).toThrow(Error);
        await expect(directMax.toPage()).rejects.toThrow(InvalidInputError);
        expect((await directMax.limit(1).toArray()).length).toBe(1);

        const directTok = make();
        expect(() =>
          directTok.pageToken(undefined as unknown as string),
        ).toThrow(TypeError);
        await expect(directTok.toPage()).rejects.toThrow(InvalidInputError);
        expect((await directTok.limit(1).toArray()).length).toBe(1);

        // Explicitly undefined optional fields behave as omitted.
        const optUndef = await make()
          .paginate(1, { pageToken: undefined, maxResults: undefined })
          .toPage();
        expect(optUndef.toArray().length).toBe(1);

        const emptyTok = await make().paginate(1, { pageToken: "" }).toPage();
        expect(emptyTok.toArray().length).toBe(1);
      }
    } finally {
      dir.removeCallback();
    }
  });

  it("preserves pagination state across Query.nearestTo", async () => {
    const dir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const db = await connect(dir.name);
      const table = await db.createTable("nearest_to_pagination", [
        { id: 1, vector: [1, 0] },
        { id: 2, vector: [0.9, 0.1] },
        { id: 3, vector: [0, 1] },
      ]);

      // Single-vector pagination and continuation through Query.nearestTo
      const p1 = await table.query().paginate(1).nearestTo([1, 0]).toPage();
      expect(p1.toArray().map((row) => row.id)).toEqual([1]);
      expect(p1.nextPageToken).toBeDefined();

      const p2 = await table
        .query()
        .paginate(1)
        .pageToken(p1.nextPageToken!)
        .nearestTo(Promise.resolve([1, 0]))
        .toPage();
      expect(p2.toArray().map((row) => row.id)).toEqual([2]);

      // Multi-vector batch queries after paginate()/maxResults().nearestTo()
      // must fail with PaginationError("unsupported") rather than InvalidInputError
      // or waiting on a rejecting/pending vector promise.
      for (const build of [
        () =>
          table
            .query()
            .paginate(1)
            .nearestTo([1, 0])
            .addQueryVector([0, 1])
            .toArrow(),
        () =>
          table
            .query()
            .paginate(1)
            .nearestTo(Promise.resolve([1, 0]))
            .addQueryVector([0, 1])
            .toPage(),
        () =>
          table
            .query()
            .maxResults(1)
            .nearestTo([1, 0])
            .addQueryVector([0, 1])
            .toArrow(),
        () =>
          table
            .query()
            .paginate(1)
            .nearestTo([1, 0])
            .addQueryVector(Promise.reject(new Error("vec boom")))
            .toPage(),
        () =>
          table
            .query()
            .paginate(1)
            .nearestTo([1, 0])
            .addQueryVector(
              new Promise<number[]>(() => {
                // Intentionally never settles; pagination guard must reject first.
              }),
            )
            .toPage(),
      ]) {
        try {
          await build();
          throw new Error("expected PaginationError");
        } catch (error) {
          expect(error).toBeInstanceOf(PaginationError);
          expect((error as PaginationError).code).toBe("unsupported");
        }
      }
    } finally {
      dir.removeCallback();
    }
  });
});

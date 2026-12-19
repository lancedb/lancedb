// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { execFileSync, spawn } from "node:child_process";
import * as path from "node:path";
import {
  Field,
  Float64,
  RecordBatch,
  Schema,
  Type,
  tableFromArrays,
} from "apache-arrow";
import * as tmp from "tmp";
import {
  Connection,
  Index,
  Table,
  TimeoutError,
  connect,
  makeArrowTable,
} from "../lancedb";
import { LinearCombinationReranker, RRFReranker } from "../lancedb/rerankers";
import { sanitizeTable } from "../lancedb/sanitize";
import { latestArrow } from "./arrow_versions";

it("reranks record batches created by an ESM Arrow import", () => {
  const script = `
import assert from "node:assert/strict";
import { tableFromArrays } from "apache-arrow";
import { rerankers } from "./dist/index.js";

const ids = [1n, 9007199254740993n];
const batch = tableFromArrays({ _rowid: new BigUint64Array(ids) }).batches[0];
const reranker = await rerankers.RRFReranker.create();
const result = await reranker.rerankHybrid("", batch, batch);

assert.equal(result.numRows, 2);
assert.deepEqual(Array.from(result.getChild("_rowid").toArray()), ids);
const scores = result.getChild("_relevance_score").toArray();
assert.ok(Math.abs(scores[0] - 2 / 61) < 1e-8);
assert.ok(Math.abs(scores[1] - 2 / 62) < 1e-8);

const oneSide = await reranker.rerankHybrid("", batch, batch.slice(0, 0));
assert.deepEqual(Array.from(oneSide.getChild("_rowid").toArray()), ids);
const oneSideScores = oneSide.getChild("_relevance_score").toArray();
assert.ok(Math.abs(oneSideScores[0] - 1 / 61) < 1e-8);
assert.ok(Math.abs(oneSideScores[1] - 1 / 62) < 1e-8);
`;
  execFileSync(process.execPath, ["--input-type=module", "-e", script], {
    cwd: path.resolve(__dirname, ".."),
    timeout: 10_000,
  });
});

describe("multi-vector RRF", () => {
  const ranking = (...ids: bigint[]) =>
    tableFromArrays({ _rowid: new BigUint64Array(ids) });

  // View types were introduced in Arrow JS 21.
  ("Utf8View" in Type ? it : it.skip)(
    "materializes view columns consistently for tables and record batches",
    async () => {
      const views = (ids: bigint[]) =>
        sanitizeTable(
          new latestArrow.Table({
            _rowid: latestArrow.vectorFromArray(ids, new latestArrow.Uint64()),
            text: latestArrow.vectorFromArray(
              ids.map(String),
              new latestArrow.Utf8View(),
            ),
            bytes: latestArrow.vectorFromArray(
              ids.map((id) => Uint8Array.of(Number(id))),
              new latestArrow.BinaryView(),
            ),
          }),
        );
      const first = views([3n, 1n]);
      const second = views([1n, 2n]);
      const reranker = await RRFReranker.create();
      for (const left of [first, first.batches[0]]) {
        for (const right of [second, second.batches[0]]) {
          const result = await reranker.rerankMultivector([left, right]);
          expect(
            result.schema.fields.map((f) => [f.name, f.type.toString()]),
          ).toEqual([
            ["_rowid", "Uint64"],
            ["text", "Utf8"],
            ["bytes", "Binary"],
            ["_relevance_score", "Float32"],
          ]);
          expect(result.getChild("_rowid")?.toArray()).toEqual(
            new BigUint64Array([1n, 3n, 2n]),
          );
          expect(result.getChild("text")?.toArray()).toEqual(["1", "3", "2"]);
          expect(result.getChild("bytes")?.toArray()).toEqual([
            Uint8Array.of(1),
            Uint8Array.of(3),
            Uint8Array.of(2),
          ]);
          expect(result.getChild("_relevance_score")?.toArray()).toEqual(
            new Float32Array([1 / 62 + 1 / 61, 1 / 61, 1 / 62]),
          );
        }
      }
    },
  );

  it("rejects mismatched fields across tables and record batches", async () => {
    const reranker = await RRFReranker.create();
    const extra = tableFromArrays({
      _rowid: new BigUint64Array([1n]),
      value: [0],
    });
    await expect(
      reranker.rerankMultivector([ranking(1n), extra.batches[0]]),
    ).rejects.toThrow(/different fields/);
  });

  it("keeps ranks across Arrow batches and counts only the first hit per list", async () => {
    const high = 9007199254740993n;
    const first = ranking(high, high).concat(ranking(2n));
    const second = ranking(2n, high).batches[0];
    const third = ranking(2n);
    const reranker = await RRFReranker.create(1);
    const fused = await reranker.rerankMultivector([first, second, third]);
    expect(Array.from(fused.getChild("_rowid")?.toArray() ?? [])).toEqual([
      2n,
      high,
    ]);
    expect(fused.getChild("_relevance_score")?.toArray()).toEqual(
      new Float32Array([1 / 4 + 1 / 2 + 1 / 2, 1 / 2 + 1 / 3]),
    );
    const all = await reranker.rerankMultivector([first, second, third], {
      deduplicate: false,
    });
    expect(Array.from(all.getChild("_rowid")?.toArray() ?? [])).toEqual([
      2n,
      2n,
      2n,
      high,
      high,
      high,
    ]);
  });

  it("returns a scored empty batch and rejects missing inputs or row IDs", async () => {
    const reranker = await RRFReranker.create();
    const empty = await reranker.rerankMultivector([ranking()]);
    expect(empty.numRows).toBe(0);
    expect(empty.getChild("_relevance_score")).not.toBeNull();
    await expect(reranker.rerankMultivector([])).rejects.toThrow(
      /at least one/,
    );
    await expect(
      reranker.rerankMultivector([tableFromArrays({ id: [1] })]),
    ).rejects.toThrow(/_rowid/);
  });
});

describe("rerankers", function () {
  let tmpDir: tmp.DirResult;
  let conn: Connection;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    conn = await connect(tmpDir.name);
    table = await conn.createTable("mytable", [
      { vector: [0.1, 0.1], text: "dog" },
      { vector: [0.2, 0.2], text: "cat" },
    ]);
    await table.createIndex("text", {
      config: Index.fts(),
      replace: true,
    });
  });

  it("fuses independent vector searches by row ID", async () => {
    await table.add([{ vector: [0.15, 0.15], text: "both" }]);
    const lists = await Promise.all(
      [0.1, 0.2].map((v) =>
        table.vectorSearch([v, v]).withRowId().limit(2).toArrow(),
      ),
    );
    const reranker = await RRFReranker.create();
    const result = await reranker.rerankMultivector(lists);
    expect(result.getChild("text")?.toArray()).toEqual(["both", "dog", "cat"]);
    expect(result.getChild("_relevance_score")?.toArray()).toEqual(
      new Float32Array([2 / 62, 1 / 61, 1 / 61]),
    );
  });

  it("accepts a filtered search with no hits alongside a nonempty search", async () => {
    const empty = await table
      .vectorSearch([0.2, 0.2])
      .where("text = 'missing'")
      .withRowId()
      .toArrow();
    const hits = await table.vectorSearch([0.1, 0.1]).withRowId().toArrow();
    const reranker = await RRFReranker.create();
    const result = await reranker.rerankMultivector([empty, hits]);
    expect(result.getChild("text")?.toArray()).toEqual(["dog", "cat"]);
    expect(result.getChild("_relevance_score")?.toArray()).toEqual(
      new Float32Array([1 / 61, 1 / 62]),
    );
  });

  it("will query with the custom reranker", async function () {
    const expectedResult = [
      {
        text: "albert",
        // biome-ignore lint/style/useNamingConvention: this is the lance field name
        _relevance_score: 0.99,
      },
    ];
    class MyCustomReranker {
      async rerankHybrid(
        _query: string,
        _vecResults: RecordBatch,
        _ftsResults: RecordBatch,
      ): Promise<RecordBatch> {
        // no reranker logic, just return some static data
        const table = makeArrowTable(expectedResult);
        return table.batches[0];
      }
    }

    let result = await table
      .query()
      .nearestTo([0.1, 0.1])
      .fullTextSearch("dog")
      .rerank(new MyCustomReranker())
      .select(["text"])
      .limit(5)
      .toArray();

    result = JSON.parse(JSON.stringify(result)); // convert StructRow to Object
    expect(result).toEqual([
      {
        text: "albert",
        // biome-ignore lint/style/useNamingConvention: this is the lance field name
        _relevance_score: 0.99,
      },
    ]);
  });

  it("will query with RRFReranker", async function () {
    // smoke test to see if the Rust wrapping Typescript is wired up correctly
    const result = await table
      .query()
      .nearestTo([0.1, 0.1])
      .fullTextSearch("dog")
      .rerank(await RRFReranker.create())
      .select(["text"])
      .limit(5)
      .toArray();

    expect(result).toHaveLength(2);
  });

  it("returns original hybrid distances and scores with RRF only", async () => {
    const byText = (rows: Record<string, unknown>[], column: string) =>
      Object.fromEntries(rows.map((row) => [row.text, row[column] ?? null]));
    const distances = byText(
      await table.query().nearestTo([0.1, 0.1]).toArray(),
      "_distance",
    );
    const scores = byText(
      await table.query().fullTextSearch("dog").toArray(),
      "_score",
    );

    for (const reranker of [undefined, await RRFReranker.create()]) {
      let query = table.query().nearestTo([0.1, 0.1]).fullTextSearch("dog");
      if (reranker) query = query.rerank(reranker);
      const rows = await query.toArray();
      expect(byText(rows, "_distance")).toEqual(distances);
      expect(byText(rows, "_score")).toEqual({ dog: scores.dog, cat: null });
    }

    class OwnScoreReranker {
      async rerankHybrid(
        query: string,
        vecResults: RecordBatch,
        ftsResults: RecordBatch,
      ): Promise<RecordBatch> {
        const rrf = await RRFReranker.create();
        const fused = await rrf.rerankHybrid(query, vecResults, ftsResults);
        return makeArrowTable(
          fused.toArray().map((row) => ({
            text: row.text,
            _rowid: row._rowid,
            _score: 0,
            // biome-ignore lint/style/useNamingConvention: this is the lance field name
            _relevance_score: row._relevance_score,
          })),
        ).batches[0];
      }
    }
    const custom = await table
      .query()
      .nearestTo([0.1, 0.1])
      .fullTextSearch("dog")
      .rerank(new OwnScoreReranker())
      .toArray();
    expect(byText(custom, "_score")).toEqual({ dog: 0, cat: 0 });
  });

  it.each([0, -1, Number.NaN, Number.POSITIVE_INFINITY, 1e40, 1e-50])(
    "rejects invalid RRF k %p",
    async (k) => {
      await expect(RRFReranker.create(k)).rejects.toThrow(
        "RRF Reranker k must be a finite number greater than 0",
      );
    },
  );

  it.each([undefined, 1])("creates an RRF reranker with k %p", async (k) => {
    await expect(RRFReranker.create(k)).resolves.toBeInstanceOf(RRFReranker);
  });

  it("returns one-based RRF scores and the declared vector query schema", async function () {
    const query = table
      .vectorSearch([0.1, 0.1])
      .limit(2)
      .select(["text"])
      .rerank(await RRFReranker.create());
    const schema = await query.outputSchema();
    const result = await query.toArrow();

    expect(result.schema.fields).toEqual(schema.fields);
    expect(schema.fields.map((field) => field.name)).toEqual([
      "text",
      "_distance",
      "_relevance_score",
    ]);
    expect(result.getChild("text")?.toArray()).toEqual(["dog", "cat"]);
    const scores = result.getChild("_relevance_score")?.toArray();
    expect(scores?.[0]).toBeCloseTo(1 / 61, 8);
    expect(scores?.[1]).toBeCloseTo(1 / 62, 8);
  });

  it("reranks full-text results with the built-in RRF reranker", async () => {
    const query = table
      .query()
      .fullTextSearch("dog")
      .select(["text"])
      .rerank(await RRFReranker.create());
    const schema = await query.outputSchema();
    const result = await query.toArrow();

    expect(result.schema.fields).toEqual(schema.fields);
    expect(schema.fields.map((field) => field.name)).toEqual([
      "text",
      "_score",
      "_relevance_score",
    ]);
    expect(result.getChild("text")?.toArray()).toEqual(["dog"]);
    expect(result.getChild("_relevance_score")?.get(0)).toBeCloseTo(1 / 61, 8);
  });

  it("dispatches only to the full-text callback with the original query and scores", async () => {
    const declared = new Schema([
      new Field("_relevance_score", new Float64(), false),
    ]);
    const rerankFts = jest.fn(async (query: string, results: RecordBatch) => {
      expect(query).toBe("dog");
      expect(results.getChild("text")?.toArray()).toEqual(["dog"]);
      expect(results.getChild("_score")?.length).toBe(1);
      return makeArrowTable(
        // biome-ignore lint/style/useNamingConvention: this is the lance field name
        [{ _relevance_score: 0.75 }],
        { schema: declared },
      ).batches[0];
    });
    const rerankHybrid = jest.fn(async () => {
      throw new Error("unexpected hybrid callback");
    });
    const query = table
      .query()
      .fullTextSearch("dog")
      .select(["text"])
      .rerank({ rerankFts, rerankHybrid, outputSchema: () => declared });

    expect((await query.outputSchema()).fields).toEqual(declared.fields);
    expect(rerankFts).not.toHaveBeenCalled();
    const result = await query.toArrow();
    expect(result.getChild("_relevance_score")?.toArray()).toEqual(
      new Float64Array([0.75]),
    );
    expect(rerankFts).toHaveBeenCalledTimes(1);
    expect(rerankHybrid).not.toHaveBeenCalled();
  });

  it("preserves the reranked schema for an empty full-text result", async () => {
    const query = table
      .query()
      .fullTextSearch("absent")
      .rerank(await RRFReranker.create());
    const schema = await query.outputSchema();
    const result = await query.toArrow();
    expect(result.numRows).toBe(0);
    expect(result.schema.fields).toEqual(schema.fields);
    expect(schema.fields.map((field) => field.name)).toContain(
      "_relevance_score",
    );
  });

  it("validates the full-text search and reranker before attaching callbacks", async () => {
    const reranker = await RRFReranker.create();
    expect(() => table.query().rerank(reranker)).toThrow(
      "call fullTextSearch or nearestToText before rerank",
    );
    expect(() =>
      table
        .query()
        .fullTextSearch("dog")
        .rerank({ rerankHybrid: reranker.rerankHybrid.bind(reranker) }),
    ).toThrow("The reranker must implement rerankFts for full-text search");
  });

  it("preserves the reranked schema for an empty vector result", async function () {
    const query = table
      .vectorSearch([0.1, 0.1])
      .where("text = 'absent'")
      .withRowId()
      .rerank(await RRFReranker.create());
    const schema = await query.outputSchema();
    const result = await query.toArrow();

    expect(result.numRows).toBe(0);
    expect(result.schema.fields).toEqual(schema.fields);
    expect(result.schema.fields.map((field) => field.name)).toEqual(
      expect.arrayContaining(["_rowid", "_relevance_score"]),
    );
  });

  it("dispatches to a custom vector callback with its declared output fields", async function () {
    const rerankedScore = 0.75;
    const declared = new Schema([
      new Field("_relevance_score", new Float64(), false),
    ]);
    const rerankVector = jest.fn(
      async (_query: string, results: RecordBatch) => {
        expect(results.numRows).toBe(2);
        return makeArrowTable(
          // biome-ignore lint/style/useNamingConvention: this is the lance field name
          [{ _relevance_score: rerankedScore }],
          { schema: declared },
        ).batches[0];
      },
    );
    const rerankHybrid = jest.fn(async () => {
      throw new Error("unexpected hybrid callback");
    });
    const query = table
      .vectorSearch([0.1, 0.1])
      .limit(2)
      .rerank({
        rerankVector,
        rerankHybrid,
        outputSchema: () => declared,
      });
    expect((await query.outputSchema()).fields).toEqual(declared.fields);
    expect(rerankVector).not.toHaveBeenCalled();
    const result = await query.toArrow();
    expect(result.getChild("_relevance_score")?.toArray()).toEqual(
      new Float64Array([rerankedScore]),
    );
    expect(rerankVector).toHaveBeenCalledTimes(1);
    expect(rerankHybrid).not.toHaveBeenCalled();
  });

  it("reports a rejected rerankVector callback to the query caller", async function () {
    const rerankVector = jest.fn(async () => {
      throw new Error("vector scoring failed");
    });
    const rerankHybrid = jest.fn(async () => {
      throw new Error("unexpected hybrid callback");
    });
    const query = table
      .vectorSearch([0.1, 0.1])
      .rerank({ rerankVector, rerankHybrid });

    await expect(query.toArrow()).rejects.toThrow("vector scoring failed");
    expect(rerankVector).toHaveBeenCalledTimes(1);
    expect(rerankHybrid).not.toHaveBeenCalled();
  });

  it("applies the query timeout while rerankVector is pending", async function () {
    let rejectPending: ((error: Error) => void) | undefined;
    const rerankVector = jest.fn(
      () =>
        new Promise<RecordBatch>((_resolve, reject) => {
          rejectPending = reject;
        }),
    );
    const rerankHybrid = jest.fn(async () => {
      throw new Error("unexpected hybrid callback");
    });
    const query = table
      .vectorSearch([0.1, 0.1])
      .rerank({ rerankVector, rerankHybrid });

    try {
      await expect(query.toArrow({ timeoutMs: 500 })).rejects.toThrow(
        TimeoutError,
      );
      expect(rerankVector).toHaveBeenCalledTimes(1);
      expect(rerankHybrid).not.toHaveBeenCalled();
    } finally {
      rejectPending?.(new Error("callback rejected after query timeout"));
    }
    await new Promise<void>((resolve) => setImmediate(resolve));
  });

  it("does not keep process alive after rerank query", async function () {
    const script = `
import * as lancedb from "./dist/index.js";
import * as os from "node:os";
import * as path from "node:path";
import * as fs from "node:fs/promises";

const dir = await fs.mkdtemp(path.join(os.tmpdir(), "lancedb-rerank-exit-"));
const db = await lancedb.connect(dir);
const table = await db.createTable("test", [{ text: "hello", vector: [1, 2, 3] }], {
  mode: "overwrite",
});
await table.createIndex("text", { config: lancedb.Index.fts() });
await table.waitForIndex(["text_idx"], 30);

const reranker = await lancedb.rerankers.RRFReranker.create();
await table
  .query()
  .nearestTo([1, 2, 3])
  .fullTextSearch("hello")
  .rerank(reranker)
  .toArray();

table.close();
db.close();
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

describe("LinearCombinationReranker", function () {
  let tmpDir: tmp.DirResult;
  let conn: Connection;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    conn = await connect(tmpDir.name);
    table = await conn.createTable("mytable", [
      { vector: [0.1, 0.1], text: "dog" },
      { vector: [0.2, 0.2], text: "cat" },
    ]);
    await table.createIndex("text", {
      config: Index.fts(),
      replace: true,
    });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("validates weight, fill, and returnScore", async () => {
    for (const weight of [-0.1, 1.1, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(
        LinearCombinationReranker.create({ weight }),
      ).rejects.toThrow(/weight/);
    }
    for (const fill of [Number.NaN, Number.POSITIVE_INFINITY, 1e40]) {
      await expect(LinearCombinationReranker.create({ fill })).rejects.toThrow(
        /fill/,
      );
    }
    await expect(
      LinearCombinationReranker.create({
        returnScore: "invalid" as "relevance",
      }),
    ).rejects.toThrow(/return_score/);
  });

  it("combines normalized scores and supports returnScore relevance vs all", async () => {
    const vec = tableFromArrays({
      _rowid: new BigUint64Array([1n, 2n, 3n]),
      _distance: new Float32Array([0.0, 0.5, 0.9]),
      name: ["a", "b", "c"],
    }).batches[0];
    const fts = tableFromArrays({
      _rowid: new BigUint64Array([1n, 4n]),
      _score: new Float32Array([1.0, 0.8]),
      name: ["a", "d"],
    }).batches[0];

    const reranker = await LinearCombinationReranker.create();
    const relevanceOnly = await reranker.rerankHybrid("query", vec, fts);
    expect(relevanceOnly.getChild("_distance")).toBeNull();
    expect(relevanceOnly.getChild("_score")).toBeNull();
    expect(
      Array.from(relevanceOnly.getChild("_rowid")?.toArray() ?? []),
    ).toEqual([1n, 2n, 4n, 3n]);
    const scores = relevanceOnly.getChild("_relevance_score")?.toArray();
    expect(scores?.[0]).toBeCloseTo(1.0, 5);
    expect(scores?.[1]).toBeCloseTo(0.35, 5);
    expect(scores?.[2]).toBeCloseTo(0.24, 5);
    expect(scores?.[3]).toBeCloseTo(0.07, 5);

    const allScores = await LinearCombinationReranker.create(0.7, 1.0, "all");
    const withAll = await allScores.rerankHybrid("query", vec, fts);
    const distances = Array.from(withAll.getChild("_distance") ?? []);
    expect(distances[0]).toBe(0);
    expect(distances[1]).toBe(0.5);
    expect(distances[2]).toBeNull();
    expect(distances[3]).toBeCloseTo(0.9, 5);
    const ftsScores = Array.from(withAll.getChild("_score") ?? []);
    expect(ftsScores[0]).toBe(1);
    expect(ftsScores[1]).toBeNull();
    expect(ftsScores[2]).toBeCloseTo(0.8, 5);
    expect(ftsScores[3]).toBeNull();

    const defaultWeight = await LinearCombinationReranker.create(
      undefined,
      0.4,
      "all",
    );
    const withDefaultWeight = await defaultWeight.rerankHybrid(
      "query",
      vec,
      fts,
    );
    expect(withDefaultWeight.getChild("_distance")).not.toBeNull();
    expect(withDefaultWeight.getChild("_score")).not.toBeNull();
    expect(Array.from(withDefaultWeight.getChild("_rowid") ?? [])).toEqual([
      1n,
      4n,
      2n,
      3n,
    ]);
    expect(withDefaultWeight.getChild("_relevance_score")?.get(1)).toBeCloseTo(
      0.66,
      5,
    );

    const hybridQuery = table
      .query()
      .nearestTo([0.1, 0.1])
      .fullTextSearch("dog")
      .rerank(reranker);
    const outputSchema = await hybridQuery.outputSchema();
    expect(outputSchema.fields.map((field) => field.name)).toEqual([
      "vector",
      "text",
      "_relevance_score",
    ]);
    const hybridArrow = await hybridQuery.toArrow();
    expect(hybridArrow.schema.fields).toEqual(outputSchema.fields);

    const allOutputSchema = await table
      .query()
      .nearestTo([0.1, 0.1])
      .fullTextSearch("dog")
      .rerank(allScores)
      .outputSchema();
    expect(allOutputSchema.fields.map((field) => field.name)).toEqual([
      "vector",
      "text",
      "_distance",
      "_score",
      "_relevance_score",
    ]);
  });

  it("runs hybrid search and restores original scores when returnScore is all", async () => {
    const byText = (rows: Record<string, unknown>[], column: string) =>
      Object.fromEntries(rows.map((row) => [row.text, row[column] ?? null]));
    const distances = byText(
      await table.query().nearestTo([0.1, 0.1]).toArray(),
      "_distance",
    );
    const ftsScores = byText(
      await table.query().fullTextSearch("dog").toArray(),
      "_score",
    );

    const relRows = await table
      .query()
      .nearestTo([0.1, 0.1])
      .fullTextSearch("dog")
      .rerank(await LinearCombinationReranker.create())
      .toArray();
    expect(relRows[0].text).toBe("dog");
    expect(relRows[0]._relevance_score).toBeGreaterThan(
      relRows[1]._relevance_score,
    );
    expect("_distance" in relRows[0]).toBe(false);
    expect("_score" in relRows[0]).toBe(false);

    const allRows = await table
      .query()
      .nearestTo([0.1, 0.1])
      .fullTextSearch("dog")
      .rerank(await LinearCombinationReranker.create({ returnScore: "all" }))
      .toArray();
    expect(byText(allRows, "_distance")).toEqual(distances);
    expect(byText(allRows, "_score")).toEqual({
      dog: ftsScores.dog,
      cat: null,
    });
  });
});

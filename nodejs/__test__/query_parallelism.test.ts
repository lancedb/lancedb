// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as http from "http";
import { tableFromArrays, tableToIPC } from "apache-arrow";
import * as tmp from "tmp";

import {
  NotSupportedError,
  PaginationError,
  type Table,
  connect,
} from "../lancedb";
import {
  TextEmbeddingFunction,
  getRegistry,
  register,
} from "../lancedb/embedding";
import { Index } from "../lancedb/indices";
import type { VectorQuery } from "../lancedb/query";

const QUERY = [3.25, 1.5];
const SECOND_QUERY = [9, 2];
const EXPLICIT_SETTINGS = [0, 1, -1, 4];

describe("vector query partition parallelism", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const rows = Array.from({ length: 256 }, (_, id) => ({
      id,
      text: id % 2 ? "dog" : "cat",
      vector: [id, id % 7],
    }));
    table = await db.createTable("vectors", rows);
    await table.createIndex("vector", {
      config: Index.ivfFlat({ numPartitions: 4 }),
    });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  const search = () => table.vectorSearch(QUERY).nprobes(4).limit(8);

  async function rows(query: ReturnType<typeof search>) {
    return (await query.toArray()).map((row) => [row.id, row._distance]);
  }

  it("returns the same rows as the default for every valid setting", async () => {
    const baseline = await rows(search());
    expect(baseline).toHaveLength(8);
    for (const setting of [null, 0, 1, 2, -1]) {
      expect(await rows(search().queryParallelism(setting))).toEqual(baseline);
    }
  });

  it("rejects an explicit setting on the batch IVF plan", async () => {
    const batch = () => search().addQueryVector(SECOND_QUERY);

    expect(await batch().toArray()).toHaveLength(16);
    for (const setting of EXPLICIT_SETTINGS) {
      const result = batch().queryParallelism(setting).toArray();
      await expect(result).rejects.toThrow(NotSupportedError);
      await expect(result).rejects.toThrow("batch IVF");
    }
    // Passing null resets an earlier setting, so the batch plan runs again.
    const reset = batch().queryParallelism(4).queryParallelism(null);
    expect(await reset.toArray()).toHaveLength(16);
  });

  it("accepts the setting on a hybrid search", async () => {
    await table.createIndex("text", { config: Index.fts() });
    const hybrid = () => search().fullTextSearch("dog");
    const ids = async (query: ReturnType<typeof search>) =>
      (await query.toArray()).map((row) => row.id);

    const baseline = await ids(hybrid());
    expect(baseline).toHaveLength(8);
    expect(await ids(hybrid().queryParallelism(1))).toEqual(baseline);
    // The setting reaches the vector side: the batch IVF plan rejects it.
    await expect(
      hybrid().addQueryVector(SECOND_QUERY).queryParallelism(1).toArray(),
    ).rejects.toThrow("batch IVF");
  });

  it("rejects invalid values", () => {
    for (const value of [
      -2,
      1.9,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      2 ** 31,
      "1",
      true,
    ]) {
      expect(() => search().queryParallelism(value as number)).toThrow(
        "queryParallelism must be null or an integer between -1 and 2147483647",
      );
    }
  });
});

describe("vector query partition parallelism on Enterprise", () => {
  let server: http.Server;
  let table: Table;
  let requests: string[];
  let bodies: Record<string, unknown>[];
  let embeddingCalls: number;

  beforeEach(async () => {
    requests = [];
    bodies = [];
    embeddingCalls = 0;

    @register("parallelism_embedding", { safeToRestore: true })
    // biome-ignore lint/correctness/noUnusedVariables: used through the registry
    class ParallelismEmbedding extends TextEmbeddingFunction {
      ndims() {
        return 2;
      }
      async generateEmbeddings(texts: string[]) {
        embeddingCalls += 1;
        return texts.map(() => QUERY);
      }
    }

    const description = JSON.stringify({
      version: 1,
      schema: {
        fields: [],
        metadata: {
          // biome-ignore lint/style/useNamingConvention: schema metadata key
          embedding_functions: JSON.stringify([
            {
              name: "parallelism_embedding",
              sourceColumn: "text",
              vectorColumn: "vector",
            },
          ]),
        },
      },
    });
    const response = Buffer.from(
      tableToIPC(
        tableFromArrays({ id: [1], _distance: new Float32Array([0.5]) }),
        "stream",
      ),
    );
    server = http.createServer((req, res) => {
      let body = "";
      req.setEncoding("utf8");
      req.on("data", (chunk: string) => {
        body += chunk;
      });
      req.on("end", () => {
        requests.push(`${req.method} ${req.url}`);
        if (req.url === "/v1/table/test/describe/") {
          res.writeHead(200).end(description);
        } else if (req.url === "/v1/table/test/query/") {
          bodies.push(JSON.parse(body) as Record<string, unknown>);
          res
            .writeHead(200, {
              "Content-Type": "application/vnd.apache.arrow.stream",
            })
            .end(response);
        } else {
          res.writeHead(404).end();
        }
      });
    });
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve()),
    );
    const address = server.address() as { port: number };
    const db = await connect("db://dev", {
      apiKey: "fake",
      hostOverride: `http://127.0.0.1:${address.port}`,
    });
    table = await db.openTable("test");
    requests.length = 0;
  });

  afterEach(async () => {
    getRegistry().reset();
    await new Promise<void>((resolve) => {
      server.closeAllConnections();
      server.close(() => resolve());
    });
  });

  async function expectUnsupported(result: Promise<unknown>) {
    await expect(result).rejects.toThrow(NotSupportedError);
    await expect(result).rejects.toThrow(
      "Enterprise vector search does not support query_parallelism",
    );
  }

  it("rejects an explicit setting before sending the query", async () => {
    for (const setting of EXPLICIT_SETTINGS) {
      await expectUnsupported(
        table.vectorSearch(QUERY).queryParallelism(setting).toArray(),
      );
    }
    // A hybrid search must not send its full-text side either.
    await expectUnsupported(
      table
        .vectorSearch(QUERY)
        .queryParallelism(1)
        .fullTextSearch("dog")
        .toArray(),
    );
    expect(bodies).toEqual([]);

    // Leaving the option unset keeps Enterprise search working.
    expect(await table.vectorSearch(QUERY).toArray()).toHaveLength(1);
    expect(bodies).toHaveLength(1);
    expect(bodies[0]).not.toHaveProperty("query_parallelism");
  });

  const embeddingSearch = (queryType = "vector") =>
    table.search("hello", queryType) as VectorQuery;

  it.each(["vector", "hybrid"])(
    "rejects an explicit setting before preparing a %s embedding search",
    async (queryType) => {
      for (const setting of EXPLICIT_SETTINGS) {
        await expectUnsupported(
          embeddingSearch(queryType).queryParallelism(setting).toArray(),
        );
      }
      const query = () => embeddingSearch(queryType).queryParallelism(1);
      await expectUnsupported(query().explainPlan());
      await expectUnsupported(query().outputSchema());
      // Cursor pagination keeps its own error.
      await expect(query().paginate(1).toPage()).rejects.toThrow(
        PaginationError,
      );
      expect({ requests, embeddingCalls }).toEqual({
        requests: [],
        embeddingCalls: 0,
      });
    },
  );

  it("rejects a setting carried through addQueryVector(promise)", async () => {
    const vector = () => Promise.resolve(SECOND_QUERY);

    const before = embeddingSearch().queryParallelism(1);
    await expectUnsupported(before.addQueryVector(vector()).toArray());

    const after = embeddingSearch().addQueryVector(vector());
    await expectUnsupported(after.queryParallelism(1).toArray());

    // The new query prepares from its source, so later source calls count.
    const source = embeddingSearch();
    const chained = source.addQueryVector(vector()).addQueryVector(vector());
    source.queryParallelism(1);
    await expectUnsupported(chained.toArray());

    expect({ requests, embeddingCalls }).toEqual({
      requests: [],
      embeddingCalls: 0,
    });
  });

  it("runs an embedding search when the setting is reset", async () => {
    const reset = embeddingSearch().queryParallelism(1).queryParallelism(null);
    expect(await reset.toArray()).toHaveLength(1);
    expect(embeddingCalls).toBe(1);
    expect(bodies).toHaveLength(1);

    // The new query replays its own calls last, so its reset wins.
    const source = embeddingSearch();
    const batch = source
      .addQueryVector(Promise.resolve(SECOND_QUERY))
      .queryParallelism(null);
    source.queryParallelism(1);
    await batch.toArray();
    expect(embeddingCalls).toBe(2);
    expect(bodies.length).toBeGreaterThan(1);
    for (const body of bodies) {
      expect(body).not.toHaveProperty("query_parallelism");
    }
  });
});

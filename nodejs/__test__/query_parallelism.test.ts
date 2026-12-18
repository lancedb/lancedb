// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as http from "http";
import { tableFromArrays, tableToIPC } from "apache-arrow";
import * as tmp from "tmp";

import { NotSupportedError, type Table, connect } from "../lancedb";
import { Index } from "../lancedb/indices";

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
  it("rejects an explicit setting before sending the query", async () => {
    const bodies: Record<string, unknown>[] = [];
    const response = Buffer.from(
      tableToIPC(
        tableFromArrays({ id: [1], _distance: new Float32Array([0.5]) }),
        "stream",
      ),
    );
    const server = http.createServer((req, res) => {
      let body = "";
      req.setEncoding("utf8");
      req.on("data", (chunk: string) => {
        body += chunk;
      });
      req.on("end", () => {
        if (req.url === "/v1/table/test/describe/") {
          res.writeHead(200).end('{"version":1,"schema":{"fields":[]}}');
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
    try {
      const address = server.address() as { port: number };
      const db = await connect("db://dev", {
        apiKey: "fake",
        hostOverride: `http://127.0.0.1:${address.port}`,
      });
      const table = await db.openTable("test");

      for (const setting of EXPLICIT_SETTINGS) {
        const result = table
          .vectorSearch(QUERY)
          .queryParallelism(setting)
          .toArray();
        await expect(result).rejects.toThrow(NotSupportedError);
        await expect(result).rejects.toThrow(
          "Enterprise vector search does not support query_parallelism",
        );
      }
      // A hybrid search must not send its full-text side either.
      const hybrid = table
        .vectorSearch(QUERY)
        .queryParallelism(1)
        .fullTextSearch("dog")
        .toArray();
      await expect(hybrid).rejects.toThrow(NotSupportedError);
      await expect(hybrid).rejects.toThrow(
        "Enterprise vector search does not support query_parallelism",
      );
      expect(bodies).toEqual([]);

      // Leaving the option unset keeps Enterprise search working.
      expect(await table.vectorSearch(QUERY).toArray()).toHaveLength(1);
      expect(bodies).toHaveLength(1);
      expect(bodies[0]).not.toHaveProperty("query_parallelism");
    } finally {
      await new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      });
    }
  });
});

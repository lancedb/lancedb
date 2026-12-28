// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  type IncomingMessage,
  type ServerResponse,
  createServer,
} from "node:http";
import type { AddressInfo } from "node:net";
import * as tmp from "tmp";
import {
  NotSupportedError,
  PermutationReader,
  type Table,
  connect,
  permutationBuilder,
} from "../lancedb";
import {
  Field,
  Int64,
  type RecordBatch,
  Schema,
  Uint64,
  makeArrowTable,
  tableToIPC,
} from "../lancedb/arrow";

const ROW_OFFSET = "_rowoffset";
const WINDOW_START_COL = "window_start";
const SPLIT_ID_COL = "split_id";

interface RecordedRequest {
  path: string;
  body: Record<string, unknown>;
}

function parseInList(filterSql: string): number[] {
  const match = /\bIN\s*\(([^)]*)\)/i.exec(filterSql);
  if (match === null) {
    throw new Error(`expected an IN list, got: ${filterSql}`);
  }
  const stripped = match[1].replace(/\bU?Int\d+\b/gi, "");
  return (stripped.match(/-?\d+/g) ?? []).map((n) => Number(n));
}

function isRowIdTake(body: Record<string, unknown>): boolean {
  return typeof body.filter === "string" && body.filter.includes("_rowid");
}

function sendJson(res: ServerResponse, status: number, payload: unknown) {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(payload));
}

function sendArrowFile(
  res: ServerResponse,
  arrowTable: ReturnType<typeof makeArrowTable>,
) {
  const bytes = tableToIPC(arrowTable, "file");
  res.writeHead(200, {
    "content-type": "application/vnd.apache.arrow.file",
    "content-length": String(bytes.byteLength),
  });
  res.end(bytes);
}

async function readBody(
  req: IncomingMessage,
): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const raw = Buffer.concat(chunks).toString("utf8");
  return raw.length > 0 ? (JSON.parse(raw) as Record<string, unknown>) : {};
}

function createMockEnterpriseServer(tableName: string, numRows: number) {
  let latestVersion = 1;
  const versionRows = new Map<number, number[]>([
    [1, Array.from({ length: numRows }, (_, i) => i)],
  ]);
  const missingVersions = new Set<number>();
  const describeBodies: Record<string, unknown>[] = [];
  const queryBodies: Record<string, unknown>[] = [];
  const requests: RecordedRequest[] = [];

  const server = createServer((req, res) => {
    void (async () => {
      try {
        const path = req.url ?? "";
        const body = await readBody(req);
        requests.push({ path, body });

        if (path === `/v1/table/${tableName}/describe/`) {
          describeBodies.push(body);
          const requested =
            typeof body.version === "number" ? body.version : latestVersion;
          if (missingVersions.has(requested) || !versionRows.has(requested)) {
            sendJson(res, 404, { message: `version ${requested} not found` });
            return;
          }
          sendJson(res, 200, {
            version: requested,
            schema: {
              fields: [
                { name: "id", type: { type: "int64" }, nullable: false },
              ],
            },
          });
          return;
        }

        if (path === `/v1/table/${tableName}/get_rte_spec/`) {
          // biome-ignore lint/style/useNamingConvention: server wire format
          sendJson(res, 200, { rte_spec: null });
          return;
        }

        if (path === `/v1/table/${tableName}/count_rows/`) {
          const requested =
            typeof body.version === "number" ? body.version : latestVersion;
          const rows = versionRows.get(requested);
          if (missingVersions.has(requested) || rows === undefined) {
            sendJson(res, 404, { message: `version ${requested} not found` });
            return;
          }
          sendJson(res, 200, rows.length);
          return;
        }

        if (path === `/v1/table/${tableName}/query/`) {
          queryBodies.push(body);
          const requested =
            typeof body.version === "number" ? body.version : latestVersion;
          const rows = versionRows.get(requested);
          if (missingVersions.has(requested) || rows === undefined) {
            sendJson(res, 404, { message: `version ${requested} not found` });
            return;
          }

          if (isRowIdTake(body)) {
            const rowIdSet = new Set(rows);
            const matched = parseInList(String(body.filter))
              .filter((id) => rowIdSet.has(id))
              .sort((a, b) => a - b);
            const schema = new Schema([
              new Field("id", new Int64(), false),
              new Field("_rowid", new Uint64(), false),
            ]);
            sendArrowFile(
              res,
              makeArrowTable(
                matched.map((id) => ({ id: BigInt(id), _rowid: BigInt(id) })),
                { schema },
              ),
            );
            return;
          }

          if (
            Array.isArray(body.columns) &&
            body.columns.includes(ROW_OFFSET)
          ) {
            const schema = new Schema([
              new Field("id", new Int64(), false),
              new Field(ROW_OFFSET, new Uint64(), false),
            ]);
            sendArrowFile(
              res,
              makeArrowTable(
                rows
                  .map((id, offset) => ({
                    id: BigInt(id),
                    [ROW_OFFSET]: BigInt(offset),
                  }))
                  .reverse(),
                { schema },
              ),
            );
            return;
          }

          if (
            Array.isArray(body.columns) &&
            body.columns.length === 1 &&
            body.columns[0] === "_rowid"
          ) {
            const schema = new Schema([
              new Field("_rowid", new Uint64(), false),
            ]);
            sendArrowFile(
              res,
              makeArrowTable(
                rows.map((id) => ({ _rowid: BigInt(id) })),
                { schema },
              ),
            );
            return;
          }

          const schema = new Schema([new Field("id", new Int64(), false)]);
          sendArrowFile(res, makeArrowTable([], { schema }));
          return;
        }

        sendJson(res, 404, { message: `unexpected route: ${path}` });
      } catch (error) {
        sendJson(res, 500, { message: String(error) });
      }
    })();
  });

  return {
    server,
    requests,
    describeBodies,
    queryBodies,
    publishVersion(version: number, rowIds: number[]) {
      latestVersion = version;
      versionRows.set(version, [...rowIds]);
    },
    markVersionMissing(version: number) {
      missingVersions.add(version);
    },
    get scans() {
      return queryBodies.filter(
        (b) =>
          Array.isArray(b.columns) &&
          b.columns.length === 1 &&
          b.columns[0] === "_rowid",
      );
    },
    get takes() {
      return queryBodies.filter(isRowIdTake);
    },
  };
}

function idsFromBatches(batches: readonly RecordBatch[]): number[] {
  const out: number[] = [];
  for (const batch of batches) {
    const col = batch.getChild("id");
    for (let i = 0; i < batch.numRows; i++) {
      out.push(Number(col?.get(i)));
    }
  }
  return out;
}

describe("PermutationReader with Enterprise base", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  async function withEnterpriseTable(
    mock: ReturnType<typeof createMockEnterpriseServer>,
    fn: (
      enterpriseDb: Awaited<ReturnType<typeof connect>>,
      table: Table,
    ) => Promise<void>,
  ) {
    await new Promise<void>((resolve) =>
      mock.server.listen(0, "127.0.0.1", resolve),
    );
    try {
      const enterpriseDb = await connect("db://dev", {
        apiKey: "fake",
        hostOverride: `http://127.0.0.1:${
          (mock.server.address() as AddressInfo).port
        }`,
      });
      await fn(enterpriseDb, await enterpriseDb.openTable("enterprise_data"));
    } finally {
      mock.server.closeAllConnections();
      await new Promise<void>((resolve) => mock.server.close(() => resolve()));
    }
  }

  test("reads Embedded plan pinned to Enterprise v1 after server advances to v2", async () => {
    const mock = createMockEnterpriseServer("enterprise_data", 8);
    const embeddedDb = await connect(tmpDir.name);

    await withEnterpriseTable(mock, async (enterpriseDb, enterpriseTable) => {
      await permutationBuilder(enterpriseTable)
        .shuffle({ seed: 7 })
        .persist(embeddedDb, "plan")
        .execute();

      const plan = await embeddedDb.openTable("plan");
      const planIds = await plan.query().select(["row_id"]).toArrow();
      const rowIdCol = planIds.getChild("row_id");
      const expectedIds: number[] = [];
      for (let i = 0; i < planIds.numRows; i++) {
        expectedIds.push(Number(rowIdCol?.get(i)));
      }
      expect(expectedIds).not.toEqual([0, 1, 2, 3, 4, 5, 6, 7]);

      mock.publishVersion(
        2,
        Array.from({ length: 8 }, (_, i) => 100 + i),
      );
      const freshHandle = await enterpriseDb.openTable("enterprise_data");
      expect(await freshHandle.version()).toBe(2);

      const reader = await PermutationReader.fromTables(freshHandle, plan, {
        batchSize: 3,
      });
      const batches: RecordBatch[] = [];
      for await (const batch of reader.read()) {
        batches.push(batch);
      }
      expect(idsFromBatches(batches)).toEqual(expectedIds);

      const sample = await reader.takeOffsets([2, 0, 2]);
      expect(idsFromBatches([sample])).toEqual([
        expectedIds[2],
        expectedIds[0],
        expectedIds[2],
      ]);

      expect(mock.scans.length).toBeGreaterThan(0);
      expect(mock.takes.length).toBeGreaterThan(0);
      for (const body of mock.takes) {
        expect(body.with_row_id).toBe(true);
        expect(body.version).toBe(1);
        expect(body.branch ?? null).toBeNull();
      }
      for (const body of mock.scans) {
        expect(body.version).toBe(1);
        expect(body.branch ?? null).toBeNull();
      }

      // Enterprise handle in the plan slot is rejected before making extra requests.
      const beforeReject = mock.requests.length;
      await expect(
        PermutationReader.fromTables(freshHandle, freshHandle),
      ).rejects.toThrow(NotSupportedError);
      expect(mock.requests.length).toBe(beforeReject);

      // Unavailable recorded version fails without falling back to v2.
      mock.markVersionMissing(1);
      await expect(
        PermutationReader.fromTables(freshHandle, plan),
      ).rejects.toThrow();
      expect(mock.scans.filter((body) => body.version === 2)).toEqual([]);
      expect(mock.takes.filter((body) => body.version === 2)).toEqual([]);
    });
  });

  test("reads fixed-length windows from a pinned Enterprise base", async () => {
    const mock = createMockEnterpriseServer("enterprise_data", 8);
    const embeddedDb = await connect(tmpDir.name);

    await withEnterpriseTable(mock, async (enterpriseDb, enterpriseTable) => {
      const plan = await embeddedDb.createTable(
        "window_plan",
        makeArrowTable(
          [5n, 0n, 2n].map((start) => ({
            [WINDOW_START_COL]: start,
            [SPLIT_ID_COL]: 0n,
          })),
          {
            schema: new Schema([
              new Field(WINDOW_START_COL, new Uint64(), false),
              new Field(SPLIT_ID_COL, new Uint64(), false),
            ]),
          },
          new Map([
            ["base_version", String(await enterpriseTable.version())],
            ["window_length", "2"],
          ]),
        ),
      );

      mock.publishVersion(2, [100, 101, 102, 103, 104, 105, 106, 107]);
      const freshHandle = await enterpriseDb.openTable("enterprise_data");
      expect(await freshHandle.version()).toBe(2);
      const reader = await PermutationReader.fromTables(freshHandle, plan, {
        columns: ["id"],
        batchSize: 2,
      });
      expect(reader.countRows()).toBe(3n);
      const windows = (batch: RecordBatch) =>
        Array.from(batch.getChild("id") ?? [], (ids) => Array.from(ids));
      const batches: RecordBatch[] = [];
      for await (const batch of reader.read()) {
        batches.push(batch);
      }
      expect(batches.map((batch) => batch.numRows)).toEqual([2, 1]);
      expect(batches.flatMap(windows)).toEqual([
        [5n, 6n],
        [0n, 1n],
        [2n, 3n],
      ]);
      expect(windows(await reader.takeOffsets([2, 0, 2]))).toEqual([
        [2n, 3n],
        [5n, 6n],
        [2n, 3n],
      ]);

      const offsetQueries = mock.queryBodies.filter(
        (body) =>
          Array.isArray(body.columns) && body.columns.includes(ROW_OFFSET),
      );
      expect(offsetQueries.length).toBeGreaterThan(0);
      for (const body of offsetQueries) {
        expect(body.columns).toEqual(["id", ROW_OFFSET]);
        expect(body.version).toBe(1);
        expect(body.use_rte).toBe(false);
      }
      expect(mock.takes).toHaveLength(0);
      expect(await freshHandle.version()).toBe(2);
    });
  });
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as http from "http";
import type { AddressInfo } from "net";
import { Field, Int64, Schema } from "apache-arrow";
import * as tmp from "tmp";
import {
  type Connection,
  InvalidInputError,
  NotSupportedError,
  Session,
  connect,
} from "../lancedb";

async function withMockEnterpriseDb(
  callback: (db: Connection) => Promise<void>,
  requests: string[],
) {
  const server = http.createServer((req, res) => {
    requests.push(req.url ?? "");
    res.writeHead(200, { "Content-Type": "application/json" }).end("{}");
  });
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const port = (server.address() as AddressInfo).port;
  const db = await connect("db://dev", {
    apiKey: "fake",
    hostOverride: `http://127.0.0.1:${port}`,
  });

  try {
    await callback(db);
  } finally {
    db.close();
    await new Promise<void>((resolve) => {
      server.closeAllConnections();
      server.close(() => resolve());
    });
  }
}

describe("writeParams and readParams", () => {
  let tmpDir: tmp.DirResult;
  let db: Connection;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(tmpDir.name);
  });

  afterEach(() => {
    db.close();
    tmpDir.removeCallback();
  });

  it("applies writeParams on createTable alongside storageOptions", async () => {
    const rows = Array.from({ length: 10 }, (_, i) => ({
      id: i,
      payload: `row-${i}`,
    }));
    const table = await db.createTable("chunked", rows, {
      writeParams: {
        maxRowsPerFile: 2,
        maxRowsPerGroup: 1,
      },
      storageOptions: {
        timeout: "30s",
      },
    });

    const stats = await table.stats();
    expect(stats.numRows).toBe(10);
    expect(stats.fragmentStats.numFragments).toBe(5);
    expect(await table.initialStorageOptions()).toMatchObject({
      timeout: "30s",
    });
  });

  it("applies maxBytesPerFile on createTable", async () => {
    const rows = Array.from({ length: 4 }, (_, i) => ({
      id: i,
      payload: "x".repeat(64),
    }));
    const table = await db.createTable("byte_chunked", rows, {
      dataStorageVersion: "legacy",
      writeParams: {
        maxRowsPerGroup: 1,
        maxBytesPerFile: 1,
      },
    });

    const stats = await table.stats();
    expect(stats.numRows).toBe(4);
    expect(stats.fragmentStats.numFragments).toBeGreaterThan(1);
  });

  it("supports writeParams on createEmptyTable alongside storageOptions", async () => {
    const schema = new Schema([new Field("id", new Int64(), true)]);
    const table = await db.createEmptyTable("empty_with_params", schema, {
      writeParams: {
        maxRowsPerFile: 2,
        maxRowsPerGroup: 1,
      },
      storageOptions: {
        timeout: "30s",
      },
    });

    expect(await table.countRows()).toBe(0);
    expect(await table.initialStorageOptions()).toMatchObject({
      timeout: "30s",
    });
  });

  it("applies readParams on openTable alongside storageOptions", async () => {
    const rows = Array.from({ length: 10 }, (_, i) => ({ id: i }));
    const setupDb = await connect(tmpDir.name);
    try {
      await setupDb.createTable("readable", rows);
    } finally {
      setupDb.close();
    }

    const session = Session.default();
    const cachedDb = await connect(tmpDir.name, { session });
    try {
      const baselineSize = Number(session.sizeBytes());
      expect(session.approxNumItems()).toBe(0);

      const reopened = await cachedDb.openTable("readable", undefined, {
        readParams: {
          indexCacheSizeBytes: 0,
          metadataCacheSizeBytes: 0,
        },
        storageOptions: {
          timeout: "30s",
        },
        allowExternalBlobOutsideBases: true,
      });
      expect(await reopened.query().toArray()).toHaveLength(10);
      expect(await reopened.initialStorageOptions()).toMatchObject({
        timeout: "30s",
      });
      expect(Number(session.sizeBytes())).toBe(baselineSize);
      expect(session.approxNumItems()).toBe(0);

      const overrideIndexCache = await cachedDb.openTable(
        "readable",
        undefined,
        {
          indexCacheSize: 10,
          readParams: { indexCacheSizeBytes: 0 },
        },
      );
      expect(await overrideIndexCache.query().toArray()).toHaveLength(10);
      expect(Number(session.sizeBytes())).toBe(baselineSize);
      expect(session.approxNumItems()).toBe(0);

      const preserveIndexCache = await cachedDb.openTable(
        "readable",
        undefined,
        {
          indexCacheSize: 10,
          readParams: { metadataCacheSizeBytes: 0 },
        },
      );
      expect(await preserveIndexCache.query().toArray()).toHaveLength(10);
      expect(Number(session.sizeBytes())).toBe(baselineSize);
      expect(session.approxNumItems()).toBe(0);

      const defaultTable = await cachedDb.openTable("readable");
      expect(await defaultTable.query().toArray()).toHaveLength(10);
      expect(Number(session.sizeBytes())).toBeGreaterThan(baselineSize);
      expect(session.approxNumItems()).toBeGreaterThan(0);
    } finally {
      cachedDb.close();
    }
  });

  it("rejects invalid writeParams values with InvalidInputError", async () => {
    const schema = new Schema([new Field("id", new Int64(), true)]);
    const invalidValues = [
      0,
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
    ];

    for (const field of [
      "maxRowsPerFile",
      "maxRowsPerGroup",
      "maxBytesPerFile",
    ] as const) {
      for (const bad of invalidValues) {
        await expect(
          db.createTable("bad_write", [{ id: 1 }], {
            writeParams: { [field]: bad },
          }),
        ).rejects.toThrow(InvalidInputError);

        await expect(
          db.createEmptyTable("bad_empty_write", schema, {
            writeParams: { [field]: bad },
          }),
        ).rejects.toThrow(InvalidInputError);
      }
    }

    await expect(
      db.createTable("bad_u32_write", [{ id: 1 }], {
        writeParams: { maxRowsPerFile: 4_294_967_296 },
      }),
    ).rejects.toThrow(InvalidInputError);
  });

  it("accepts 0 and rejects invalid readParams values with InvalidInputError", async () => {
    await db.createTable("valid_table", [{ id: 1 }]);

    for (const field of [
      "indexCacheSizeBytes",
      "metadataCacheSizeBytes",
    ] as const) {
      const zeroOpened = await db.openTable("valid_table", undefined, {
        readParams: { [field]: 0 },
      });
      expect(await zeroOpened.query().toArray()).toHaveLength(1);
    }

    const invalidValues = [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
    ];

    for (const field of [
      "indexCacheSizeBytes",
      "metadataCacheSizeBytes",
    ] as const) {
      for (const bad of invalidValues) {
        await expect(
          db.openTable("valid_table", undefined, {
            readParams: { [field]: bad },
          }),
        ).rejects.toThrow(InvalidInputError);
      }
    }
  });

  it("rejects non-empty writeParams and readParams on LanceDB Enterprise connections", async () => {
    const requests: string[] = [];
    const schema = new Schema([new Field("id", new Int64(), true)]);

    await withMockEnterpriseDb(async (enterpriseDb) => {
      await expect(
        enterpriseDb.createTable("t", [{ id: 1 }], {
          writeParams: { maxRowsPerFile: 2 },
        }),
      ).rejects.toThrow(NotSupportedError);

      await expect(
        enterpriseDb.createEmptyTable("t", schema, {
          writeParams: { maxRowsPerFile: 2 },
        }),
      ).rejects.toThrow(NotSupportedError);

      await expect(
        enterpriseDb.openTable("t", undefined, {
          readParams: { indexCacheSizeBytes: 1024 },
        }),
      ).rejects.toThrow(NotSupportedError);

      expect(requests).toEqual([]);

      await expect(
        enterpriseDb.createTable("t", [{ id: 1 }], { writeParams: {} }),
      ).resolves.toBeDefined();
      await expect(
        enterpriseDb.createTable("t", [{ id: 1 }], {
          writeParams: { maxRowsPerFile: undefined },
        }),
      ).resolves.toBeDefined();
      await expect(
        enterpriseDb.createEmptyTable("t", schema, { writeParams: {} }),
      ).resolves.toBeDefined();
      await expect(
        enterpriseDb.openTable("t", undefined, { readParams: {} }),
      ).resolves.toBeDefined();
      await expect(
        enterpriseDb.openTable("t", undefined, {
          readParams: { indexCacheSizeBytes: undefined },
        }),
      ).resolves.toBeDefined();
    }, requests);

    expect(requests.length).toBe(5);
  });
});

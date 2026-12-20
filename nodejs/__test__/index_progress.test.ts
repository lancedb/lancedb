// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as http from "http";
import * as tmp from "tmp";
import {
  Index,
  type IndexBuildProgressEvent,
  NotSupportedError,
  type Table,
  connect,
} from "../lancedb";

function vectorRows(count: number) {
  return Array.from({ length: count }, (_, id) => ({
    id,
    vector: Array.from({ length: 16 }, () => Math.random()),
  }));
}

describe("createIndex progress on LanceDB Embedded", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    table = await db.createTable("test", vectorRows(512));
  });

  afterEach(() => {
    table.close();
    tmpDir.removeCallback();
  });

  it.each(["createIndex", "createIndexAsync"] as const)(
    "reports stage events from %s",
    async (method) => {
      const events: IndexBuildProgressEvent[] = [];
      const options = {
        config: Index.ivfFlat({ numPartitions: 2 }),
        progress: (event: IndexBuildProgressEvent) => {
          events.push(event);
        },
      };
      if (method === "createIndex") {
        await table.createIndex("vector", options);
      } else {
        await (await table.createIndexAsync("vector", options)).wait();
      }

      const starts = events.filter((event) => event.event === "start");
      const updates = events.filter((event) => event.event === "progress");
      const completes = events.filter((event) => event.event === "complete");
      expect(starts.length).toBeGreaterThan(0);
      expect(updates.length).toBeGreaterThan(0);
      expect(completes.length).toBeGreaterThan(0);
      expect(events.every((event) => event.unit !== "")).toBe(true);
      expect(starts.map((event) => event.stage)).toEqual(
        completes.map((event) => event.stage),
      );

      // A stage with a known total keeps its total and unit on every event,
      // and completion repeats the last reported count.
      const training = events.filter((event) => event.stage === "train_ivf");
      expect(training.length).toBeGreaterThanOrEqual(3);
      const [start, ...rest] = training;
      const complete = rest.pop() as IndexBuildProgressEvent;
      expect(start.event).toBe("start");
      expect(start.completed).toBe(0);
      expect(start.total).toBeGreaterThan(0);
      expect(start.unit).toBe("iterations");
      expect(rest.every((event) => event.event === "progress")).toBe(true);
      for (const event of training) {
        expect(event.total).toBe(start.total);
        expect(event.unit).toBe(start.unit);
      }
      expect(complete.event).toBe("complete");
      expect(complete.completed).toBe(rest[rest.length - 1].completed);
      expect(complete.completed).toBeGreaterThan(0);

      expect((await table.listIndices()).map((index) => index.name)).toEqual([
        "vector_idx",
      ]);
    },
  );

  it("rejects a progress value that is not a function", async () => {
    await expect(
      table.createIndex("id", {
        config: Index.btree(),
        // biome-ignore lint/suspicious/noExplicitAny: testing a bad input
        progress: true as any,
      }),
    ).rejects.toThrow(new TypeError("progress must be a function"));
    expect(await table.listIndices()).toEqual([]);
  });

  it.each(["createIndex", "createIndexAsync"] as const)(
    "finishes the build from %s when the callback throws",
    async (method) => {
      const warn = jest
        .spyOn(console, "warn")
        .mockImplementation(() => undefined);
      const error = new Error("observer failed");
      let calls = 0;
      const options = {
        config: Index.btree(),
        progress: () => {
          calls++;
          throw error;
        },
      };
      try {
        if (method === "createIndex") {
          await table.createIndex("id", options);
        } else {
          await (await table.createIndexAsync("id", options)).wait();
        }
        expect(calls).toBeGreaterThan(0);
        expect(warn).toHaveBeenCalledWith(
          `Table.${method} progress callback threw:`,
          error,
        );
        expect((await table.listIndices()).map((index) => index.name)).toEqual([
          "id_idx",
        ]);
      } finally {
        warn.mockRestore();
      }
    },
  );

  it("finishes the build when the callback and console.warn both throw", async () => {
    const warn = jest.spyOn(console, "warn").mockImplementation(() => {
      throw new Error("logger failed");
    });
    let calls = 0;
    try {
      await table.createIndex("id", {
        config: Index.btree(),
        progress: () => {
          calls++;
          throw new Error("observer failed");
        },
      });
      expect(calls).toBeGreaterThan(0);
      expect(warn).toHaveBeenCalled();
      expect((await table.listIndices()).map((index) => index.name)).toEqual([
        "id_idx",
      ]);
    } finally {
      warn.mockRestore();
    }
  });

  it("reports a rejected callback promise without failing the build", async () => {
    const warn = jest
      .spyOn(console, "warn")
      .mockImplementation(() => undefined);
    const error = new Error("async observer failed");
    try {
      await table.createIndex("id", {
        config: Index.btree(),
        progress: async () => {
          throw error;
        },
      });
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(warn).toHaveBeenCalledWith(
        "Table.createIndex progress callback threw:",
        error,
      );
      expect((await table.listIndices()).map((index) => index.name)).toEqual([
        "id_idx",
      ]);
    } finally {
      warn.mockRestore();
    }
  });
});

describe("createIndex progress on LanceDB Enterprise", () => {
  it.each(["createIndex", "createIndexAsync"] as const)(
    "%s rejects the callback before sending a request",
    async (method) => {
      const requests: string[] = [];
      const server = http.createServer((req, res) => {
        requests.push(req.url ?? "");
        res.writeHead(200, { "Content-Type": "application/json" }).end(
          JSON.stringify({
            version: 1,
            schema: {
              fields: [
                { name: "id", type: { type: "int64" }, nullable: false },
              ],
            },
          }),
        );
      });
      await new Promise<void>((resolve) =>
        server.listen(0, "127.0.0.1", resolve),
      );
      const address = server.address();
      if (address === null || typeof address === "string") {
        throw new Error("mock server did not bind a TCP port");
      }
      let table: Table | undefined;
      try {
        const db = await connect("db://dev", {
          apiKey: "fake",
          hostOverride: `http://127.0.0.1:${address.port}`,
        });
        table = await db.openTable("test");
        const progress = jest.fn();
        const run =
          method === "createIndex"
            ? table.createIndex("id", { config: Index.btree(), progress })
            : table.createIndexAsync("id", { config: Index.btree(), progress });
        await expect(run).rejects.toThrow(NotSupportedError);
        await expect(run).rejects.toThrow(
          "progress is only supported for LanceDB Embedded tables",
        );
        expect(requests).toEqual(["/v1/table/test/describe/"]);
        expect(progress).not.toHaveBeenCalled();
      } finally {
        table?.close();
        await new Promise<void>((resolve) => {
          server.closeAllConnections();
          server.close(() => resolve());
        });
      }
    },
  );
});

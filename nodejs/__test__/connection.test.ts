// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { mkdirSync, readdirSync } from "fs";
import { join } from "path";
import { Field, Float64, Int32, Schema, Struct, Utf8 } from "apache-arrow";
import * as tmp from "tmp";
import { Connection, Table, connect, connectNamespace } from "../lancedb";
import { LocalConnection } from "../lancedb/connection";
import { LocalTable } from "../lancedb/table";

async function collectNames(items: AsyncIterable<string>): Promise<string[]> {
  const names: string[] = [];
  for await (const name of items) names.push(name);
  return names;
}

describe("when connecting", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("should connect", async () => {
    const db = await connect(tmpDir.name);
    expect(db.display()).toBe(
      `ListingDatabase(uri=${tmpDir.name}, read_consistency_interval=None)`,
    );
  });

  it("should allow read consistency interval to be specified", async () => {
    const db = await connect(tmpDir.name, { readConsistencyInterval: 5 });
    expect(db.display()).toBe(
      `ListingDatabase(uri=${tmpDir.name}, read_consistency_interval=5s)`,
    );
  });
});

describe.each([
  [
    "URI overload",
    (uri: string, options: { storageOptions?: Record<string, string> }) =>
      connect(uri, options),
  ],
  [
    "object overload",
    async (
      uri: string,
      options: { storageOptions?: Record<string, string> },
    ) => {
      const input = { uri, ...options };
      if (Object.isFrozen(options)) {
        Object.freeze(input);
      }
      const db = await connect(input);
      expect(input).toEqual({ uri, ...options });
      expect(input.storageOptions).toBe(options.storageOptions);
      return db;
    },
  ],
  [
    "namespace",
    (uri: string, options: { storageOptions?: Record<string, string> }) =>
      connectNamespace("dir", { root: uri }, options),
  ],
])("%s connection options", (_name, open) => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("should accept frozen options without storage options", async () => {
    const options = Object.freeze({});
    const db = await open(tmpDir.name, options);
    try {
      await db.createTable("frozen", [{ id: 1 }]);
      await expect(db.tableNames()).resolves.toContain("frozen");
      expect(options).toEqual({});
    } finally {
      await db.close();
    }
  });

  it("should accept frozen options with storage options", async () => {
    const storageOptions = Object.freeze({
      newTableDataStorageVersion: "stable",
    });
    const options = Object.freeze({ storageOptions });
    const db = await open(tmpDir.name, options);
    try {
      const table = await db.createTable("frozen", [{ id: 1 }]);
      await expect(table.countRows()).resolves.toBe(1);
      expect(options.storageOptions).toBe(storageOptions);
      expect(storageOptions).toEqual({ newTableDataStorageVersion: "stable" });
    } finally {
      await db.close();
    }
  });

  it("should preserve reused options and their storage options", async () => {
    const storageOptions = { newTableDataStorageVersion: "stable" };
    const options = { storageOptions };
    for (let i = 0; i < 2; i++) {
      const db = await open(tmpDir.name, options);
      try {
        const table = await db.createTable(`reused_${i}`, [{ id: i }]);
        await expect(table.countRows()).resolves.toBe(1);
        expect(options.storageOptions).toBe(storageOptions);
        expect(storageOptions).toEqual({
          newTableDataStorageVersion: "stable",
        });
      } finally {
        await db.close();
      }
    }
  });
});

describe("given a connection", () => {
  let tmpDir: tmp.DirResult;
  let db: Connection;
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(tmpDir.name);
  });
  afterEach(() => tmpDir.removeCallback());

  it("should raise an error if opening a non-existent table", async () => {
    await expect(db.openTable("non-existent")).rejects.toThrow("was not found");
  });

  it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 32])(
    "should reject an invalid index cache size (%s) when opening a table",
    async (indexCacheSize) => {
      await db.createTable("samples", [{ id: 1 }]);
      await expect(
        db.openTable("samples", undefined, { indexCacheSize }),
      ).rejects.toThrow(/indexCacheSize must be an integer/);
    },
  );

  it.each([0, 16])(
    "should open a table with a valid index cache size (%s)",
    async (indexCacheSize) => {
      await db.createTable("samples", [{ id: 1 }]);
      const table = await db.openTable("samples", undefined, {
        indexCacheSize,
      });
      await expect(table.countRows()).resolves.toBe(1);
    },
  );

  it("should raise an error if any operation is tried after it is closed", async () => {
    expect(db.isOpen()).toBe(true);
    await db.close();
    expect(db.isOpen()).toBe(false);
    await expect(db.tableNames()).rejects.toThrow("Connection is closed");
    expect(() => db.listTables()).toThrow("Connection is closed");
    await expect(db.renameTable("a", "b")).rejects.toThrow(
      "Connection is closed",
    );
  });

  it("should let running calls finish when it is closed", async () => {
    await db.createTable("a", [{ id: 1 }]);
    const handle = (db as LocalConnection).inner;
    const listing = Array.from({ length: 20 }, () => db.tableNames());
    const missing = expect(db.openTable("missing")).rejects.toThrow("missing");
    const creating = db.createTable("b", [{ id: 1 }, { id: 2 }]);
    const creatingEmpty = db.createEmptyTable(
      "c",
      new Schema([new Field("id", new Int32())]),
    );

    db.close();
    expect(db.isOpen()).toBe(false);
    expect(() => db.close()).not.toThrow();
    await expect(db.tableNames()).rejects.toThrow("Connection is closed");

    for (const names of await Promise.all(listing)) {
      expect(names).toContain("a");
    }
    await missing;
    await expect((await creating).countRows()).resolves.toBe(2);
    await expect((await creatingEmpty).countRows()).resolves.toBe(0);
    expect(handle.isOpen()).toBe(false);
  });

  it("should report renameTable as unsupported on an OSS connection", async () => {
    await db.createTable("a", [{ id: 1 }]);
    await expect(db.renameTable("a", "b")).rejects.toThrow(/not supported/);
  });
  it("should be able to create a table from an object arg `createTable(options)`, or args `createTable(name, data, options)`", async () => {
    let tbl = await db.createTable("test", [{ id: 1 }, { id: 2 }]);
    await expect(tbl.countRows()).resolves.toBe(2);

    tbl = await db.createTable({
      name: "test",
      data: [{ id: 3 }],
      mode: "overwrite",
    });

    await expect(tbl.countRows()).resolves.toBe(1);
  });

  it("should isolate local object-form table creation across connections", async () => {
    const otherTmpDir = tmp.dirSync({ unsafeCleanup: true });
    const otherDb = await connect(otherTmpDir.name);

    try {
      const firstTable = await db.createTable({
        name: "defaultTable",
        data: [{ rowId: "id1", vector: Array(384).fill(0) }],
      });
      const secondTable = await otherDb.createTable({
        name: "defaultTable",
        data: [{ rowId: "id2", vector: Array(384).fill(0) }],
      });

      await expect(db.tableNames()).resolves.toEqual(["defaultTable"]);
      await expect(otherDb.tableNames()).resolves.toEqual(["defaultTable"]);

      const firstRows = await firstTable.query().select(["rowId"]).toArray();
      const secondRows = await secondTable.query().select(["rowId"]).toArray();
      expect(firstRows.map((row) => row.rowId)).toEqual(["id1"]);
      expect(secondRows.map((row) => row.rowId)).toEqual(["id2"]);
    } finally {
      otherDb.close();
      otherTmpDir.removeCallback();
    }
  });

  it("should be able to drop tables`", async () => {
    await db.createTable("test", [{ id: 1 }, { id: 2 }]);
    await db.createTable("test2", [{ id: 1 }, { id: 2 }]);
    await db.createTable("test3", [{ id: 1 }, { id: 2 }]);

    await expect(db.tableNames()).resolves.toEqual(["test", "test2", "test3"]);

    await db.dropTable("test2");

    await expect(db.tableNames()).resolves.toEqual(["test", "test3"]);

    await db.dropAllTables();

    await expect(db.tableNames()).resolves.toEqual([]);

    // Make sure we can still create more tables after dropping all

    await db.createTable("test4", [{ id: 1 }, { id: 2 }]);
  });

  it("should return a completed job when dropping a local table", async () => {
    await db.createTable("async-drop", [{ id: 1 }]);

    const job = await db.dropTableAsync("async-drop");
    expect(job.id).toBeNull();
    await expect(job.status()).resolves.toBe("finished");
    await expect(job.progress()).resolves.toBeNull();
    await job.wait();
    await expect(db.tableNames()).resolves.toEqual([]);
  });

  it("should fail if creating table twice, unless overwrite is true", async () => {
    let tbl = await db.createTable("test", [{ id: 1 }, { id: 2 }]);
    await expect(tbl.countRows()).resolves.toBe(2);
    await expect(
      db.createTable("test", [{ id: 1 }, { id: 2 }]),
    ).rejects.toThrow();
    tbl = await db.createTable("test", [{ id: 3 }], { mode: "overwrite" });
    await expect(tbl.countRows()).resolves.toBe(1);
  });

  describe.each([undefined, []])("root namespace %p", (namespacePath) => {
    it("should preserve createTable options after the namespace", async () => {
      await db.createTable("test", [{ id: 1 }, { id: 2 }]);

      const table = await db.createTable("test", [{ id: 3 }], namespacePath, {
        mode: "overwrite",
      });

      const rows = await table.query().toArray();
      expect(rows.map((row) => row.id)).toEqual([3]);
    });

    it("should preserve createEmptyTable overwrite after the namespace", async () => {
      await db.createTable("test", [{ id: 1 }]);
      const schema = new Schema([new Field("id", new Float64(), true)]);

      const table = await db.createEmptyTable("test", schema, namespacePath, {
        mode: "overwrite",
      });

      await expect(table.countRows()).resolves.toBe(0);
    });

    it("should preserve createEmptyTable existOk after the namespace", async () => {
      await db.createTable("test", [{ id: 1 }]);
      const schema = new Schema([new Field("id", new Float64(), true)]);

      const table = await db.createEmptyTable("test", schema, namespacePath, {
        existOk: true,
      });

      await expect(table.countRows()).resolves.toBe(1);
    });

    it("should preserve tableNames options after the namespace", async () => {
      for (const name of ["a", "b", "c"]) {
        await db.createTable(name, [{ id: 1 }]);
      }

      await expect(
        db.tableNames(namespacePath, { limit: 1, startAfter: "a" }),
      ).resolves.toEqual(["b"]);
    });

    it("should preserve listTables options after the namespace", async () => {
      for (const name of ["a", "b", "c"]) {
        await db.createTable(name, [{ id: 1 }]);
      }

      const first = db.listTables(namespacePath, { pageLimit: 1 });
      expect(await first.next()).toEqual({ done: false, value: "a" });
      expect(first.pageToken()).toBeDefined();

      const second = db.listTables(namespacePath, {
        pageLimit: 1,
        pageToken: first.pageToken(),
      });
      expect(await second.next()).toEqual({ done: false, value: "b" });
    });
  });
  it("should keep the existing table when mode is exist_ok", async () => {
    const created = await db.createTable("test", [{ id: 1 }, { id: 2 }], {
      mode: "exist_ok",
    });
    await expect(created.countRows()).resolves.toBe(2);

    const reopened = await db.createTable("test", [{ id: 9 }], {
      mode: "exist_ok",
    });
    await expect(reopened.countRows()).resolves.toBe(2);
    const rows = (await reopened.query().toArray()) as { id: number }[];
    expect(rows.map((row) => row.id).sort()).toEqual([1, 2]);
  });

  it("should keep schema fields that no record sets", async () => {
    const schema = new Schema([
      new Field("id", new Int32(), false),
      new Field("label", new Utf8(), true),
      new Field(
        "meta",
        new Struct([
          new Field("a", new Int32(), true),
          new Field("b", new Utf8(), true),
        ]),
        true,
      ),
    ]);
    const table = await db.createTable("test", [{ id: 1, meta: { a: 1 } }], {
      schema,
    });
    expect(String(await table.schema())).toBe(String(schema));

    await table.add([{ id: 2, label: "x", meta: { a: 2, b: "y" } }]);
    const rows = await table.query().where("id = 2").toArray();
    expect(rows[0].label).toBe("x");
    expect(rows[0].meta.b).toBe("y");
  });

  it("should reject non-record values for struct fields in a schema", async () => {
    const schema = new Schema([
      new Field("id", new Int32(), false),
      new Field(
        "meta",
        new Struct([
          new Field("a", new Int32(), true),
          new Field("inner", new Struct([new Field("b", new Int32(), true)])),
        ]),
        true,
      ),
    ]);
    for (const [meta, path] of [
      [[], "meta"],
      [new Int32Array(0), "meta"],
      [5, "meta"],
      [{ a: 1, inner: [] }, "meta.inner"],
    ]) {
      await expect(
        db.createTable("test", [{ id: 1, meta }], { schema }),
      ).rejects.toThrow(`Expected a struct value for field ${path} at row 0`);
    }
    for (const [meta, path] of [
      [new Uint8Array([104]).buffer, "meta"],
      [new URL("https://example.com"), "meta"],
      [{ a: 1, inner: new Uint8Array([104]).buffer }, "meta.inner"],
    ]) {
      await expect(
        db.createTable("test", [{ id: 1, meta }], { schema }),
      ).rejects.toThrow(`Unsupported object value for field ${path} at row 0`);
    }
  });

  it("should respect limit and page token when listing tables", async () => {
    const db = await connect(tmpDir.name);

    await db.createTable("b", [{ id: 1 }]);
    await db.createTable("a", [{ id: 1 }]);
    await db.createTable("c", [{ id: 1 }]);

    let tables = await db.tableNames();
    expect(tables).toEqual(["a", "b", "c"]);

    tables = await db.tableNames({ limit: 1 });
    expect(tables).toEqual(["a"]);

    tables = await db.tableNames({ limit: 1, startAfter: "a" });
    expect(tables).toEqual(["b"]);

    tables = await db.tableNames({ startAfter: "a" });
    expect(tables).toEqual(["b", "c"]);
  });

  it("should respect limit and page token when listing tables", async () => {
    const db = await connect(tmpDir.name);

    await db.createTable("b", [{ id: 1 }]);
    await db.createTable("a", [{ id: 1 }]);
    await db.createTable("c", [{ id: 1 }]);

    expect(await collectNames(db.listTables())).toEqual(["a", "b", "c"]);

    const first = db.listTables([], { pageLimit: 1 });
    expect(first.numPageResults()).toBe(0);
    expect(await first.next()).toEqual({ done: false, value: "a" });
    expect(first.pageToken()).toBeDefined();

    const second = db.listTables([], {
      pageLimit: 1,
      pageToken: first.pageToken(),
    });
    expect(await second.next()).toEqual({ done: false, value: "b" });
  });

  it("should visit every table exactly once when walking pages", async () => {
    const db = await connect(tmpDir.name);

    const created = ["a", "b", "c", "d", "e"];
    for (const name of created) {
      await db.createTable(name, [{ id: 1 }]);
    }

    expect(await collectNames(db.listTables([], { pageLimit: 2 }))).toEqual(
      created,
    );
  });

  it.each([2 ** 32, 2 ** 32 + 1, Number.MAX_SAFE_INTEGER])(
    "should not wrap a large table listing limit %s",
    async (limit) => {
      await db.createTable("a", [{ id: 1 }]);
      await db.createTable("b", [{ id: 2 }]);
      for (const names of [
        db.tableNames({ limit }),
        db.tableNames([], { limit }),
      ]) {
        await expect(names).resolves.toEqual(["a", "b"]);
      }
      for (const namespacePath of [undefined, []]) {
        expect(() =>
          db.listTables(namespacePath, { pageLimit: limit }),
        ).toThrow(/limit/);
      }
    },
  );

  it.each([
    -1,
    1.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
    Number.MAX_SAFE_INTEGER + 1,
  ])("should reject an invalid table listing limit %s", async (limit) => {
    await expect(db.tableNames({ limit })).rejects.toThrow(/limit/);
    await expect(db.tableNames([], { limit })).rejects.toThrow(/limit/);
    for (const namespacePath of [undefined, []]) {
      expect(() => db.listTables(namespacePath, { pageLimit: limit })).toThrow(
        /limit/,
      );
    }
  });

  it("should preserve zero, small and unsigned-32-bit table listing limits", async () => {
    await db.createTable("a", [{ id: 1 }]);
    await db.createTable("b", [{ id: 2 }]);
    for (const [limit, names] of [
      [0, []],
      [1, ["a"]],
      [2 ** 32 - 1, ["a", "b"]],
    ] as const) {
      await expect(db.tableNames({ limit })).resolves.toEqual(names);
    }
    await expect(db.tableNames()).resolves.toEqual(["a", "b"]);
    for (const namespacePath of [undefined, []]) {
      for (const pageLimit of [1, 2 ** 31 - 1]) {
        expect(
          await collectNames(db.listTables(namespacePath, { pageLimit })),
        ).toEqual(["a", "b"]);
      }
      for (const pageLimit of [0, 2 ** 31, 2 ** 32 - 1]) {
        expect(() => db.listTables(namespacePath, { pageLimit })).toThrow(
          /limit/,
        );
      }
    }
    expect(await collectNames(db.listTables())).toEqual(["a", "b"]);
  });

  it("should list all names and use a default page size of 100", async () => {
    const names = Array.from(
      { length: 130 },
      (_, i) => `t${i.toString().padStart(3, "0")}`,
    );
    for (const name of names) {
      mkdirSync(join(tmpDir.name, `${name}.lance`));
    }
    await expect(db.tableNames()).resolves.toEqual(names);
    await expect(db.tableNames({ limit: 0 })).resolves.toEqual([]);
    const first = db.listTables();
    const firstPage: string[] = [];
    for (let i = 0; i < 100; i++) firstPage.push((await first.next()).value!);
    expect(firstPage).toEqual(names.slice(0, 100));
    expect(first.pageToken()).toBeDefined();
    expect(first.numPageResults()).toBe(0);
    expect(await collectNames(first)).toEqual(names.slice(100));
    expect(await collectNames(db.listTables([], { pageLimit: 200 }))).toEqual(
      names,
    );
    expect(() => db.listTables([], { pageLimit: 0 })).toThrow(/limit/);
  });

  it("should list tables in a namespace", async () => {
    const db = await connect(tmpDir.name, {
      // biome-ignore lint/style/useNamingConvention: opaque backend property key, must match Rust
      namespaceClientProperties: { manifest_enabled: "true" },
    });
    await db.createNamespace(["child"]);
    await db.createTable("nested", [{ id: 1 }], ["child"]);

    expect(await collectNames(db.listTables(["child"]))).toEqual(["nested"]);
    expect(await collectNames(db.listTables())).toEqual([]);
  });

  it("should create tables in v2 mode", async () => {
    const db = await connect(tmpDir.name);
    const data = [...Array(10000).keys()].map((i) => ({ id: i }));

    // Create in v1 mode
    let table = await db.createTable("test", data, {
      storageOptions: { newTableDataStorageVersion: "legacy" },
    });

    const isV2 = async (table: Table) => {
      const data = await table
        .query()
        .limit(10000)
        .toArrow({ maxBatchLength: 100000 });
      return data.batches.length < 5;
    };

    await expect(isV2(table)).resolves.toBe(false);

    // Create in v2 mode
    table = await db.createTable("test_v2", data);

    await expect(isV2(table)).resolves.toBe(true);

    await table.add(data);

    await expect(isV2(table)).resolves.toBe(true);

    // Create empty in v2 mode
    const schema = new Schema([new Field("id", new Float64(), true)]);

    table = await db.createEmptyTable("test_v2_empty", schema, {
      storageOptions: { newTableDataStorageVersion: "stable" },
    });

    await table.add(data);
    await expect(isV2(table)).resolves.toBe(true);
  });

  it("should be able to create tables with V2 manifest paths", async () => {
    const db = await connect(tmpDir.name);
    let table = (await db.createEmptyTable(
      "test_manifest_paths_v2_empty",
      new Schema([new Field("id", new Float64(), true)]),
      {
        enableV2ManifestPaths: true,
      },
    )) as LocalTable;
    expect(await table.usesV2ManifestPaths()).toBe(true);

    let manifestDir =
      tmpDir.name + "/test_manifest_paths_v2_empty.lance/_versions";
    readdirSync(manifestDir)
      .filter((f) => f.endsWith(".manifest"))
      .forEach((file) => {
        expect(file).toMatch(/^\d{20}\.manifest$/);
      });

    table = (await db.createTable("test_manifest_paths_v2", [{ id: 1 }], {
      enableV2ManifestPaths: true,
    })) as LocalTable;
    expect(await table.usesV2ManifestPaths()).toBe(true);
    manifestDir = tmpDir.name + "/test_manifest_paths_v2.lance/_versions";
    readdirSync(manifestDir)
      .filter((f) => f.endsWith(".manifest"))
      .forEach((file) => {
        expect(file).toMatch(/^\d{20}\.manifest$/);
      });
  });

  describe.each(["createTable", "createEmptyTable"] as const)(
    "%s storage options",
    (method) => {
      const schema = new Schema([new Field("id", new Float64(), true)]);

      it("should accept frozen creation options without storage options", async () => {
        const options = Object.freeze({
          dataStorageVersion: "stable",
          enableV2ManifestPaths: true,
        });
        const table =
          method === "createTable"
            ? await db.createTable("frozen_options", [{ id: 1 }], options)
            : await db.createEmptyTable("frozen_options", schema, options);
        expect(await (table as LocalTable).usesV2ManifestPaths()).toBe(true);
        expect(options).not.toHaveProperty("storageOptions");
      });

      it("should accept frozen storage options and preserve override precedence", async () => {
        const storageOptions = Object.freeze({
          newTableDataStorageVersion: "legacy",
          newTableEnableV2ManifestPaths: "false",
        });
        const options = Object.freeze({
          storageOptions,
          dataStorageVersion: "stable",
          enableV2ManifestPaths: true,
        });
        const table =
          method === "createTable"
            ? await db.createTable("frozen_storage", [{ id: 1 }], options)
            : await db.createEmptyTable("frozen_storage", schema, options);
        expect(await (table as LocalTable).usesV2ManifestPaths()).toBe(true);
        expect(options.storageOptions).toBe(storageOptions);
        expect(storageOptions).toEqual({
          newTableDataStorageVersion: "legacy",
          newTableEnableV2ManifestPaths: "false",
        });
      });

      it("should not retain a previous override when reusing storage options", async () => {
        const storageOptions = { newTableEnableV2ManifestPaths: "false" };
        const create = async (name: string, enableV2ManifestPaths?: boolean) =>
          method === "createTable"
            ? db.createTable(name, [{ id: 1 }], {
                storageOptions,
                enableV2ManifestPaths,
              })
            : db.createEmptyTable(name, schema, {
                storageOptions,
                enableV2ManifestPaths,
              });
        const first = await create("override", true);
        expect(await (first as LocalTable).usesV2ManifestPaths()).toBe(true);
        const second = await create("without_override");
        expect(await (second as LocalTable).usesV2ManifestPaths()).toBe(false);
        expect(storageOptions).toEqual({
          newTableEnableV2ManifestPaths: "false",
        });
      });
    },
  );

  it("should be able to migrate tables to the V2 manifest paths", async () => {
    const db = await connect(tmpDir.name);
    const table = (await db.createEmptyTable(
      "test_manifest_path_migration",
      new Schema([new Field("id", new Float64(), true)]),
      {
        enableV2ManifestPaths: false,
      },
    )) as LocalTable;

    expect(await table.usesV2ManifestPaths()).toBe(false);

    const manifestDir =
      tmpDir.name + "/test_manifest_path_migration.lance/_versions";
    readdirSync(manifestDir)
      .filter((f) => f.endsWith(".manifest"))
      .forEach((file) => {
        expect(file).toMatch(/^\d\.manifest$/);
      });

    await table.migrateManifestPathsV2();
    expect(await table.usesV2ManifestPaths()).toBe(true);

    readdirSync(manifestDir)
      .filter((f) => f.endsWith(".manifest"))
      .forEach((file) => {
        expect(file).toMatch(/^\d{20}\.manifest$/);
      });
  });
});

describe("clone table functionality", () => {
  let tmpDir: tmp.DirResult;
  let db: Connection;
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(tmpDir.name);
  });
  afterEach(() => tmpDir.removeCallback());

  it("should clone a table with latest version (default behavior)", async () => {
    // Create source table with some data
    const data = [
      { id: 1, text: "hello", vector: [1.0, 2.0] },
      { id: 2, text: "world", vector: [3.0, 4.0] },
    ];
    const sourceTable = await db.createTable("source", data);

    // Add more data to create a new version
    const moreData = [{ id: 3, text: "test", vector: [5.0, 6.0] }];
    await sourceTable.add(moreData);

    // Clone the table (should get latest version with 3 rows)
    const sourceUri = `${tmpDir.name}/source.lance`;
    const clonedTable = await db.cloneTable("cloned", sourceUri);

    // Verify cloned table has all 3 rows
    expect(await clonedTable.countRows()).toBe(3);
    expect((await db.tableNames()).includes("cloned")).toBe(true);
  });

  it("should clone a table from a specific version", async () => {
    // Create source table with initial data
    const data = [
      { id: 1, text: "hello", vector: [1.0, 2.0] },
      { id: 2, text: "world", vector: [3.0, 4.0] },
    ];
    const sourceTable = await db.createTable("source", data);

    // Get the initial version
    const initialVersion = await sourceTable.version();

    // Add more data to create a new version
    const moreData = [{ id: 3, text: "test", vector: [5.0, 6.0] }];
    await sourceTable.add(moreData);

    // Verify source now has 3 rows
    expect(await sourceTable.countRows()).toBe(3);

    // Clone from the initial version (should have only 2 rows)
    const sourceUri = `${tmpDir.name}/source.lance`;
    const clonedTable = await db.cloneTable("cloned", sourceUri, {
      sourceVersion: initialVersion,
    });

    // Verify cloned table has only the initial 2 rows
    expect(await clonedTable.countRows()).toBe(2);
  });

  it("should clone a table from a tagged version", async () => {
    // Create source table with initial data
    const data = [
      { id: 1, text: "hello", vector: [1.0, 2.0] },
      { id: 2, text: "world", vector: [3.0, 4.0] },
    ];
    const sourceTable = await db.createTable("source", data);

    // Create a tag for the current version
    const tags = await sourceTable.tags();
    await tags.create("v1.0", await sourceTable.version());

    // Add more data after the tag
    const moreData = [{ id: 3, text: "test", vector: [5.0, 6.0] }];
    await sourceTable.add(moreData);

    // Verify source now has 3 rows
    expect(await sourceTable.countRows()).toBe(3);

    // Clone from the tagged version (should have only 2 rows)
    const sourceUri = `${tmpDir.name}/source.lance`;
    const clonedTable = await db.cloneTable("cloned", sourceUri, {
      sourceTag: "v1.0",
    });

    // Verify cloned table has only the tagged version's 2 rows
    expect(await clonedTable.countRows()).toBe(2);
  });

  it("should reopen same-authority clones directly and require baseStoreParams for cross-authority bases", async () => {
    const sourceTmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const sourceDb = await connect(sourceTmpDir.name);
      await sourceDb.createTable("source", [
        { id: 1, text: "hello", vector: [1.0, 2.0] },
        { id: 2, text: "world", vector: [3.0, 4.0] },
      ]);

      const sourceUri = `${sourceTmpDir.name}/source.lance`;
      const clonedTable = await db.cloneTable("ext_cloned", sourceUri);
      expect(await clonedTable.countRows()).toBe(2);

      // Both sourceDb and db use local file:// (same storage authority).
      const reopened = await db.openTable("ext_cloned");
      expect(await reopened.countRows()).toBe(2);

      const reopenedExplicit = await db.openTable("ext_cloned", undefined, {
        baseStoreParams: { [sourceUri]: {} },
      });
      expect(await reopenedExplicit.countRows()).toBe(2);

      const crossAuthorityBase = "s3://external-bucket/media";
      await clonedTable.addBases(crossAuthorityBase);
      await expect(db.openTable("ext_cloned")).rejects.toThrow(
        "base_store_params",
      );

      const reopenedCross = await db.openTable("ext_cloned", undefined, {
        baseStoreParams: { [crossAuthorityBase]: {} },
      });
      expect(await reopenedCross.countRows()).toBe(2);
    } finally {
      sourceTmpDir.removeCallback();
    }
  });

  it("should reject invalid sourceVersion values and read sourceVersion and existOk once", async () => {
    const source = await db.createTable("source", [{ id: 1 }]);
    await source.add([{ id: 2 }]);
    const sourceUri = `${tmpDir.name}/source.lance`;

    for (const bad of [
      -1,
      1.9,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
    ]) {
      await expect(
        db.cloneTable("bad_clone", sourceUri, { sourceVersion: bad }),
      ).rejects.toThrow("sourceVersion must be a non-negative integer");
    }

    // Getter TOCTOU: sourceVersion and existOk must each only be read once.
    let versionReads = 0;
    let existOkReads = 0;
    const opts = {
      get sourceVersion() {
        versionReads += 1;
        return versionReads === 1 ? 1 : -1;
      },
      get existOk() {
        existOkReads += 1;
        return existOkReads === 1;
      },
    };
    const cloned = await db.cloneTable("cloned_once", sourceUri, opts);
    expect(versionReads).toBe(1);
    expect(existOkReads).toBe(1);
    expect(await cloned.countRows()).toBe(1);
  });
});

describe("namespaces", () => {
  let tmpDir: tmp.DirResult;
  let db: Connection;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    // The local DirectoryNamespace backend only supports child namespaces
    // when manifest mode is enabled (see lance-namespace-impls/src/dir.rs).
    db = await connect(tmpDir.name, {
      // biome-ignore lint/style/useNamingConvention: opaque backend property key, must match Rust
      namespaceClientProperties: { manifest_enabled: "true" },
    });
  });
  afterEach(() => tmpDir.removeCallback());

  it("should create and describe a namespace", async () => {
    await db.createNamespace(["myns"]);
    const desc = await db.describeNamespace(["myns"]);
    expect(desc).toBeDefined();
  });

  it("should list namespaces created at the root", async () => {
    await db.createNamespace(["alpha"]);
    await db.createNamespace(["beta"]);
    const list = await collectNames(db.listNamespaces());
    expect(list).toEqual(expect.arrayContaining(["alpha", "beta"]));
  });

  it("should list child namespaces under a parent", async () => {
    await db.createNamespace(["parent"]);
    await db.createNamespace(["parent", "child"]);
    const list = await collectNames(db.listNamespaces(["parent"]));
    expect(list).toContain("child");
  });

  it("should resume a namespace listing from its page token", async () => {
    await db.createNamespace(["alpha"]);
    await db.createNamespace(["beta"]);
    const first = db.listNamespaces([], { pageLimit: 1 });
    expect(first.numPageResults()).toBe(0);
    expect((await first.next()).value).toBe("alpha");
    const second = db.listNamespaces([], {
      pageLimit: 1,
      pageToken: first.pageToken(),
    });
    expect(await collectNames(second)).toEqual(["beta"]);
  });

  it("should drop a namespace", async () => {
    await db.createNamespace(["ephemeral"]);
    await db.dropNamespace(["ephemeral"]);
    const list = await collectNames(db.listNamespaces());
    expect(list).not.toContain("ephemeral");
  });

  it("should raise an error on any namespace op after close", async () => {
    await db.close();
    await expect(db.describeNamespace(["foo"])).rejects.toThrow(
      "Connection is closed",
    );
    expect(() => db.listNamespaces()).toThrow("Connection is closed");
    await expect(db.createNamespace(["foo"])).rejects.toThrow(
      "Connection is closed",
    );
    await expect(db.dropNamespace(["foo"])).rejects.toThrow(
      "Connection is closed",
    );
  });

  it("should raise an understandable error when describing a non-existent namespace", async () => {
    await expect(db.describeNamespace(["does-not-exist"])).rejects.toThrow(
      /not found/i,
    );
  });

  it("should raise an error when creating a namespace that already exists", async () => {
    await db.createNamespace(["dup"]);
    await expect(db.createNamespace(["dup"])).rejects.toThrow();
  });

  it("should reject an unrecognized createNamespace mode with a clear error", async () => {
    await expect(
      // biome-ignore lint/suspicious/noExplicitAny: deliberately bypass TS to test runtime validation
      db.createNamespace(["x"], { mode: "frobnicate" as any }),
    ).rejects.toThrow(/Invalid mode 'frobnicate'/);
  });

  it("should reject an unrecognized dropNamespace mode with a clear error", async () => {
    await db.createNamespace(["x"]);
    await expect(
      // biome-ignore lint/suspicious/noExplicitAny: deliberately bypass TS to test runtime validation
      db.dropNamespace(["x"], { mode: "frobnicate" as any }),
    ).rejects.toThrow(/Invalid mode 'frobnicate'/);
  });

  it("should reject an unrecognized dropNamespace behavior with a clear error", async () => {
    await db.createNamespace(["x"]);
    await expect(
      // biome-ignore lint/suspicious/noExplicitAny: deliberately bypass TS to test runtime validation
      db.dropNamespace(["x"], { behavior: "frobnicate" as any }),
    ).rejects.toThrow(/Invalid behavior 'frobnicate'/);
  });
});

describe("connectNamespace", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("connects via the dir implementation and supports table ops", async () => {
    const db = await connectNamespace("dir", { root: tmpDir.name });
    await db.createTable("users", [{ id: 1 }, { id: 2 }]);
    await expect(db.tableNames()).resolves.toContain("users");
  });

  it("throws a clear error when implName is empty", async () => {
    await expect(connectNamespace("", {})).rejects.toThrow(
      "implName must be a non-empty string",
    );
  });

  it("throws when the namespace implementation is unknown", async () => {
    await expect(connectNamespace("not-a-real-impl", {})).rejects.toThrow();
  });

  it("passes storage options through to the namespace", async () => {
    const db = await connectNamespace(
      "dir",
      { root: tmpDir.name },
      { storageOptions: { newTableDataStorageVersion: "stable" } },
    );
    await db.createTable("plumbing", [{ id: 1 }]);
    await expect(db.tableNames()).resolves.toContain("plumbing");
  });

  it("supports child namespaces when manifestEnabled is true on the dir config", async () => {
    const writer = await connectNamespace("dir", {
      root: tmpDir.name,
      manifestEnabled: true,
    });
    await writer.createNamespace(["analytics"]);
    await writer.createTable("orders", [{ id: 1 }, { id: 2 }], ["analytics"]);
    await writer.close();

    const reader = await connectNamespace("dir", {
      root: tmpDir.name,
      manifestEnabled: true,
    });
    await expect(reader.tableNames(["analytics"])).resolves.toContain("orders");
    const orders = await reader.openTable("orders", ["analytics"]);
    await expect(orders.countRows()).resolves.toBe(2);
  });

  it("merges extraProperties into the dir config and is overridden by typed fields", async () => {
    // Two observable assertions:
    // - Typed `root` overrides extraProperties.root: createTable would fail
    //   under the bogus path if the override didn't happen.
    // - extraProperties.manifest_enabled="false" is honored end-to-end. Child
    //   namespaces require manifest mode (default true), so explicitly
    //   disabling it via extraProperties must make createNamespace reject. If
    //   extraProperties pass-through were silently broken, the default would
    //   let createNamespace succeed.
    const db = await connectNamespace("dir", {
      root: tmpDir.name,
      extraProperties: {
        root: "/should/be/overridden",
        // biome-ignore lint/style/useNamingConvention: backend property key
        manifest_enabled: "false",
      },
    });
    await db.createTable("base", [{ id: 1 }]);
    await expect(db.tableNames()).resolves.toContain("base");
    await expect(db.createNamespace(["analytics"])).rejects.toThrow();
  });

  it("flows unknown top-level keys through when implName is dynamic (no silent drop)", async () => {
    // Routes via the third overload because `impl` is `string`, not the
    // literal `"dir"`. The dispatcher still notices the runtime value is
    // "dir", but unknown keys like `manifest_enabled` must not be silently
    // dropped during the conversion.
    //
    // Asserting a *negative* outcome (manifest disabled -> createNamespace
    // rejects) is required for observability, since the backend default for
    // `manifest_enabled` is true.
    const impl: string = "dir";
    const db = await connectNamespace(impl, {
      root: tmpDir.name,
      // biome-ignore lint/style/useNamingConvention: backend property key
      manifest_enabled: "false",
    });
    await expect(db.createNamespace(["mixed"])).rejects.toThrow();
  });

  it("keeps omitted newNamespacePath in source namespace and moves explicit [] to root", async () => {
    const defaultDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const defaultDb = await connectNamespace("dir", {
        root: defaultDir.name,
      });
      await defaultDb.createNamespace(["test_ns"]);
      await defaultDb.createTable("src", [{ id: 1 }], ["test_ns"]);
      await defaultDb.renameTable("src", "dst", {
        namespacePath: ["test_ns"],
      });
      await expect(defaultDb.tableNames(["test_ns"])).resolves.toEqual(["dst"]);
      await expect(defaultDb.tableNames()).resolves.toEqual([]);
    } finally {
      defaultDir.removeCallback();
    }

    const manifestDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const db = await connectNamespace("dir", {
        root: manifestDir.name,
        extraProperties: {
          // biome-ignore lint/style/useNamingConvention: backend property key
          manifest_enabled: "true",
          // biome-ignore lint/style/useNamingConvention: backend property key
          dir_listing_enabled: "false",
        },
      });
      await db.createNamespace(["test_ns"]);
      await db.createTable("src", [{ id: 1 }], ["test_ns"]);

      await db.renameTable("src", "in_place", {
        namespacePath: ["test_ns"],
      });
      await expect(db.tableNames(["test_ns"])).resolves.toEqual(["in_place"]);
      await expect(db.tableNames()).resolves.toEqual([]);

      await db.renameTable("in_place", "moved_root", {
        namespacePath: ["test_ns"],
        newNamespacePath: [],
      });
      await expect(db.tableNames(["test_ns"])).resolves.toEqual([]);
      await expect(db.tableNames()).resolves.toEqual(["moved_root"]);
    } finally {
      manifestDir.removeCallback();
    }
  });
});

describe("duration and timeout validation", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("rejects invalid readConsistencyInterval without panicking", async () => {
    for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY, 1e30]) {
      const err = await connect("memory://invalid-interval", {
        readConsistencyInterval: bad,
      }).catch((e) => e);
      expect(typeof err?.message).toBe("string");
      expect(err.message).not.toContain("Panic");
      expect(err.message).toMatch(/readConsistencyInterval/i);

      const nsErr = await connectNamespace(
        "dir",
        { root: tmpDir.name },
        { readConsistencyInterval: bad },
      ).catch((e) => e);
      expect(typeof nsErr?.message).toBe("string");
      expect(nsErr.message).not.toContain("Panic");
      expect(nsErr.message).toMatch(/readConsistencyInterval/i);
    }
  });

  it("rejects invalid client timeoutConfig durations without panicking", async () => {
    for (const field of [
      "timeout",
      "connectTimeout",
      "readTimeout",
      "poolIdleTimeout",
      "overallTimeout",
    ] as const) {
      for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
        const err = await connect("db://test", {
          apiKey: "test-key",
          region: "us-east-1",
          clientConfig: {
            timeoutConfig: { [field]: bad },
          },
        }).catch((e) => e);
        expect(typeof err?.message).toBe("string");
        expect(err.message).not.toContain("Panic");
        expect(err.message).toMatch(new RegExp(field, "i"));
      }
    }
  });

  it("rejects negative or non-integer index wait timeouts without panicking", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("idx_timeouts", [{ id: 1 }, { id: 2 }]);

    for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY, 1.5]) {
      const ciErr = await table
        .createIndex("id", { waitTimeoutSeconds: bad })
        .catch((e) => e);
      expect(typeof ciErr?.message).toBe("string");
      expect(ciErr.message).not.toContain("Panic");

      const ciaErr = await table
        .createIndexAsync("id", { waitTimeoutSeconds: bad })
        .catch((e) => e);
      expect(typeof ciaErr?.message).toBe("string");
      expect(ciaErr.message).not.toContain("Panic");

      const wfErr = await table.waitForIndex(["id_idx"], bad).catch((e) => e);
      expect(typeof wfErr?.message).toBe("string");
      expect(wfErr.message).not.toContain("Panic");
    }
  });
});

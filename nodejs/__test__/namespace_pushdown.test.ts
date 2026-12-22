// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import {
  type ConnectNamespaceOptions,
  type Connection,
  InvalidInputError,
  NotSupportedError,
  connectNamespace,
} from "../lancedb";
import {
  type EventRow,
  INITIAL_ROWS,
  createFixture,
  readRows,
  sortRows,
} from "./namespace_pushdown_fixture";

const allWrites = [
  "InsertIntoTable",
  "DeleteFromTable",
  "UpdateTable",
  "MergeInsertIntoTable",
  "CreateTableIndex",
] as const;

describe("namespace write pushdown", () => {
  it("accepts typed arrays, readonly tuples, and rejects invalid inputs before connecting", async () => {
    const fixture = await createFixture();
    const openedConnections: Connection[] = [];
    try {
      const readonlyOps = [
        "InsertIntoTable",
        "MergeInsertIntoTable",
      ] as const satisfies ConnectNamespaceOptions["pushdownOperations"];
      const mutableOps: Array<
        NonNullable<ConnectNamespaceOptions["pushdownOperations"]>[number]
      > = ["InsertIntoTable", "DeleteFromTable"];

      for (const pushdownOperations of [
        readonlyOps,
        mutableOps,
        Object.freeze(["InsertIntoTable"] as const),
      ]) {
        openedConnections.push(
          await connectNamespace(
            "rest",
            { uri: fixture.uri },
            { pushdownOperations },
          ),
        );
      }

      let reads = 0;
      const getterOptions: Partial<ConnectNamespaceOptions> = {};
      Object.defineProperty(getterOptions, "pushdownOperations", {
        enumerable: true,
        get() {
          reads += 1;
          return ["InsertIntoTable"];
        },
      });
      openedConnections.push(
        await connectNamespace("rest", { uri: fixture.uri }, getterOptions),
      );
      expect(reads).toBe(1);

      const invalidOpOptions: Partial<ConnectNamespaceOptions> = {
        // @ts-expect-error invalid literal must fail typecheck
        pushdownOperations: ["NotARealOperation"],
      };
      await expect(
        connectNamespace("rest", { uri: fixture.uri }, invalidOpOptions),
      ).rejects.toThrow(InvalidInputError);

      const sentinel = "SENTINEL_SECRET_VALUE";
      const sparse = new Array<string>(2);
      sparse[0] = "InsertIntoTable";

      const invalidCases: Array<[unknown, string]> = [
        ["InsertIntoTable", "pushdownOperations must be an array of strings"],
        [null, "pushdownOperations must be an array of strings"],
        [sparse, "pushdownOperations[1]"],
        [["InsertIntoTable", 42], "pushdownOperations[1]"],
        [["insertIntoTable"], "pushdownOperations[0]"],
        [["QueryTable"], "pushdownOperations[0]"],
        [["CreateTable"], "pushdownOperations[0]"],
        [["InsertIntoTable", sentinel], "pushdownOperations[1]"],
      ];
      for (const [badInput, expectedText] of invalidCases) {
        let caught: unknown;
        try {
          await connectNamespace("rest", { uri: fixture.uri }, {
            pushdownOperations: badInput,
          } as unknown as Partial<ConnectNamespaceOptions>);
        } catch (err) {
          caught = err;
        }
        expect(caught).toBeInstanceOf(InvalidInputError);
        expect((caught as Error).message).toContain(expectedText);
        expect((caught as Error).message).not.toContain(sentinel);
      }

      await expect(
        connectNamespace("no.such.Namespace", {}, {
          pushdownOperations: ["UnknownWrite"],
        } as unknown as Partial<ConnectNamespaceOptions>),
      ).rejects.toThrow("pushdownOperations[0]");

      expect(fixture.requests).toHaveLength(0);
      expect(fixture.errors).toEqual([]);
    } finally {
      for (const conn of openedConnections) {
        conn.close();
      }
      await fixture.close();
    }
  });

  it("keeps routing defaults, deduplicates options, isolates handles, and applies to created tables", async () => {
    const fixture = await createFixture();
    const dirTmp = tmp.dirSync({ unsafeCleanup: true });
    let omittedDb: Connection | undefined;
    let emptyDb: Connection | undefined;
    let pushdownDb: Connection | undefined;
    let defaultDb: Connection | undefined;
    let dirDb: Connection | undefined;
    try {
      omittedDb = await connectNamespace("rest", { uri: fixture.uri });
      const omittedTable = await omittedDb.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });
      await omittedTable.add([{ id: 2, kind: "a", label: "direct-1" }]);
      expect(fixture.mutations()).toHaveLength(0);

      emptyDb = await connectNamespace(
        "rest",
        { uri: fixture.uri },
        { pushdownOperations: [] },
      );
      const emptyTable = await emptyDb.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });
      await emptyTable.add([{ id: 3, kind: "a", label: "direct-2" }]);
      expect(fixture.mutations()).toHaveLength(0);

      const beforePushdown = await (await fixture.openDirectBranch()).version();
      pushdownDb = await connectNamespace(
        "rest",
        { uri: fixture.uri },
        { pushdownOperations: ["InsertIntoTable", "InsertIntoTable"] },
      );
      const pushedTable = await pushdownDb.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });
      const addResult = await pushedTable.add([
        { id: 4, kind: "a", label: "pushed" },
      ]);
      expect(addResult.version).toBe(beforePushdown + 1);
      expect(fixture.mutations()).toHaveLength(1);
      expect(fixture.mutations()[0].route).toBe("insert");
      expect(fixture.mutations()[0].query.get("mode")).toBe("append");
      expect(fixture.mutations()[0].query.get("branch")).toBe(
        fixture.branchName,
      );

      // Unselected delete executes without sending a mutation request.
      const deleteResult = await pushedTable.delete("id = 2");
      expect(deleteResult.version).toBe(beforePushdown + 2);
      expect(fixture.mutations()).toHaveLength(1);

      // A second default connection does not inherit pushdown state.
      defaultDb = await connectNamespace("rest", { uri: fixture.uri });
      const defaultTable = await defaultDb.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });
      await defaultTable.add([{ id: 5, kind: "a", label: "isolated" }]);
      expect(fixture.mutations()).toHaveLength(1);

      const reopened = await fixture.openDirectBranch();
      expect(await readRows(reopened)).toEqual(
        sortRows([
          ...INITIAL_ROWS,
          { id: 3, kind: "a", label: "direct-2" },
          { id: 4, kind: "a", label: "pushed" },
          { id: 5, kind: "a", label: "isolated" },
        ]),
      );

      // Overwrite pushdown replaces rows through the namespace.
      const overwriteResult = await pushedTable.add(
        [{ id: 9, kind: "z", label: "replaced" }],
        { mode: "overwrite" },
      );
      expect(overwriteResult.version).toBe(await pushedTable.version());
      expect(fixture.mutations()).toHaveLength(2);
      expect(fixture.mutations()[1].query.get("mode")).toBe("overwrite");
      expect(await readRows(await fixture.openDirectBranch())).toEqual([
        { id: 9, kind: "z", label: "replaced" },
      ]);

      // Create path preserves pushdown on the returned handle.
      dirDb = await connectNamespace(
        "dir",
        { root: dirTmp.name },
        { pushdownOperations: ["InsertIntoTable"] },
      );
      const created = await dirDb.createTable("items", [
        { id: 1, label: "init" },
      ]);
      await expect(
        created.add([{ id: 2, label: "nope" }], { retries: 0 }),
      ).rejects.toThrow(NotSupportedError);
      expect(fixture.errors).toEqual([]);
    } finally {
      omittedDb?.close();
      emptyDb?.close();
      pushdownDb?.close();
      defaultDb?.close();
      dirDb?.close();
      dirTmp.removeCallback();
      await fixture.close();
    }
  });

  it("pushes branch-scoped update and compound merge insert with full fidelity", async () => {
    const fixture = await createFixture();
    let db: Connection | undefined;
    try {
      db = await connectNamespace(
        "rest",
        { uri: fixture.uri },
        { pushdownOperations: allWrites },
      );
      const table = await db.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });

      const updateResult = await table.update({
        valuesSql: { label: "'changed'" },
        where: "kind = 'a'",
      });
      expect(updateResult.rowsUpdated).toBe(1);
      expect(updateResult.version).toBe(await table.version());

      const updateRequests = fixture
        .mutations()
        .filter((req) => req.route === "update");
      expect(updateRequests).toHaveLength(1);
      expect(updateRequests[0].json?.branch).toBe(fixture.branchName);
      expect(updateRequests[0].json?.predicate).toBe("kind = 'a'");
      expect(updateRequests[0].json?.updates).toEqual([["label", "'changed'"]]);

      const mergeRows: EventRow[] = [
        { id: 1, kind: "a", label: "new" },
        { id: 2, kind: "a", label: "skip" },
      ];
      const mergeResult = await table
        .mergeInsert(["id", "kind"])
        .whenMatchedUpdateAll()
        .useIndex(false)
        .execute(mergeRows);

      const mergeRequests = fixture
        .mutations()
        .filter((req) => req.route === "merge_insert");
      expect(mergeRequests).toHaveLength(1);
      const mergeReq = mergeRequests[0];
      expect(mergeReq.query.get("branch")).toBe(fixture.branchName);
      expect(mergeReq.query.getAll("on")).toEqual(["id", "kind"]);
      expect(mergeReq.query.get("when_matched_update_all")).toBe("true");
      expect(mergeReq.query.get("when_not_matched_insert_all")).toBe("false");
      expect(mergeReq.query.get("when_not_matched_by_source_delete")).toBe(
        "false",
      );
      expect(mergeReq.query.get("use_index")).toBe("false");
      expect(mergeReq.rows).toEqual(mergeRows);

      expect(mergeResult.numUpdatedRows).toBe(1);
      expect(mergeResult.numInsertedRows).toBe(0);
      expect(mergeResult.numDeletedRows).toBe(0);
      expect(mergeResult.numRows).toBe(1);
      expect(mergeResult.version).toBe(await table.version());

      const expectedRows = sortRows([
        { id: 1, kind: "a", label: "new" },
        { id: 1, kind: "b", label: "keep" },
      ]);
      expect(await readRows(table)).toEqual(expectedRows);

      const reopened = await db.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });
      expect(await reopened.version()).toBe(mergeResult.version);
      expect(await readRows(reopened)).toEqual(expectedRows);

      // Main branch remains untouched.
      expect(await readRows(await fixture.openDirectMain())).toEqual(
        sortRows(INITIAL_ROWS),
      );
      expect(fixture.errors).toEqual([]);
    } finally {
      db?.close();
      await fixture.close();
    }
  });

  it("pushes delete and both sync and async index creation", async () => {
    const fixture = await createFixture();
    let db: Connection | undefined;
    try {
      db = await connectNamespace(
        "rest",
        { uri: fixture.uri },
        {
          pushdownOperations: ["DeleteFromTable", "CreateTableIndex"],
        },
      );
      const table = await db.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });

      const deleteResult = await table.delete("id = 1 AND kind = 'b'");
      expect(deleteResult.numDeletedRows).toBe(1);
      expect(deleteResult.version).toBe(await table.version());

      const deleteRequests = fixture
        .mutations()
        .filter((req) => req.route === "delete");
      expect(deleteRequests).toHaveLength(1);
      expect(deleteRequests[0].json?.branch).toBe(fixture.branchName);
      expect(typeof deleteRequests[0].json?.predicate).toBe("string");
      expect(deleteRequests[0].json?.predicate).toContain("id");
      expect(deleteRequests[0].json?.predicate).toContain("kind");

      await table.createIndex("id", { name: "by_id" });
      await (await table.createIndexAsync("kind", { name: "by_kind" })).wait();

      const indexRequests = fixture
        .mutations()
        .filter((req) => req.route === "create_index");
      expect(indexRequests).toHaveLength(2);
      expect(indexRequests[0].json?.branch).toBe(fixture.branchName);
      expect(indexRequests[0].json?.column).toBe("id");
      expect(indexRequests[0].json?.name).toBe("by_id");
      expect(indexRequests[0].json?.["index_type"]).toBe("BTREE");
      expect(indexRequests[1].json?.branch).toBe(fixture.branchName);
      expect(indexRequests[1].json?.column).toBe("kind");
      expect(indexRequests[1].json?.name).toBe("by_kind");
      expect(indexRequests[1].json?.["index_type"]).toBe("BTREE");

      const reopened = await db.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });
      const indexNames = (await reopened.listIndices())
        .map((index) => index.name)
        .sort();
      expect(indexNames).toEqual(["by_id", "by_kind"]);
      expect(fixture.errors).toEqual([]);
    } finally {
      db?.close();
      await fixture.close();
    }
  });

  it("rejects pinned handles and unsupported options without sending mutations", async () => {
    const fixture = await createFixture();
    let db: Connection | undefined;
    try {
      db = await connectNamespace(
        "rest",
        { uri: fixture.uri },
        { pushdownOperations: allWrites },
      );
      const table = await db.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });
      await table.checkout(fixture.initialVersion);

      const pinnedCalls = [
        () => table.add([{ id: 9, kind: "x", label: "blocked" }]),
        () => table.delete("id = 1"),
        () =>
          table.update({ valuesSql: { label: "'blocked'" }, where: "id = 1" }),
        () =>
          table
            .mergeInsert(["id", "kind"])
            .whenMatchedUpdateAll()
            .execute([{ id: 1, kind: "a", label: "blocked" }]),
        () => table.createIndex("id", { name: "blocked_sync" }),
        () => table.createIndexAsync("kind", { name: "blocked_async" }),
      ];
      for (const run of pinnedCalls) {
        const result = Promise.resolve().then(async () => run());
        await expect(result).rejects.toBeInstanceOf(InvalidInputError);
        await expect(result).rejects.toThrow("specific version is checked out");
      }
      expect(fixture.mutations()).toHaveLength(0);

      await table.checkoutLatest();

      const unsupportedCases: Array<[() => Promise<unknown>, string, string]> =
        [
          [
            () =>
              table.add([{ id: 9, kind: "x", label: "blocked" }], {
                retries: 0,
              }),
            "InsertIntoTable",
            "retries",
          ],
          [
            () =>
              table
                .mergeInsert(["id", "kind"])
                .whenMatchedUpdateAll()
                .execute([{ id: 1, kind: "a", label: "blocked" }], {
                  timeoutMs: 100,
                }),
            "MergeInsertIntoTable",
            "timeout",
          ],
          [
            () => table.createIndex("id", { waitTimeoutSeconds: 1 }),
            "CreateTableIndex",
            "wait_timeout",
          ],
        ];
      for (const [run, operation, option] of unsupportedCases) {
        const result = Promise.resolve().then(async () => run());
        await expect(result).rejects.toBeInstanceOf(NotSupportedError);
        await expect(result).rejects.toThrow(operation);
        await expect(result).rejects.toThrow(option);
      }

      expect(fixture.mutations()).toHaveLength(0);
      const fresh = await fixture.openDirectBranch();
      expect(await fresh.version()).toBe(fixture.initialVersion);
      expect(await readRows(fresh)).toEqual(sortRows(INITIAL_ROWS));
      expect(await fresh.listIndices()).toEqual([]);
      expect(fixture.errors).toEqual([]);
    } finally {
      db?.close();
      await fixture.close();
    }
  });

  it("propagates server write rejection without falling back to storage", async () => {
    const fixture = await createFixture({ rejectInsert: true });
    let db: Connection | undefined;
    try {
      db = await connectNamespace(
        "rest",
        { uri: fixture.uri },
        { pushdownOperations: ["InsertIntoTable"] },
      );
      const table = await db.openTable("events", ["analytics"], {
        branch: fixture.branchName,
      });

      await expect(
        table.add([{ id: 10, kind: "err", label: "fail" }]),
      ).rejects.toThrow();

      expect(fixture.mutations()).toHaveLength(1);
      expect(fixture.mutations()[0].route).toBe("insert");

      const fresh = await fixture.openDirectBranch();
      expect(await fresh.version()).toBe(fixture.initialVersion);
      expect(await readRows(fresh)).toEqual(sortRows(INITIAL_ROWS));
      expect(fixture.errors).toEqual([]);
    } finally {
      db?.close();
      await fixture.close();
    }
  });
});

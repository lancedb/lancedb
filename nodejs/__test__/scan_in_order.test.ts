// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";

import { InvalidInputError, NotSupportedError, connect } from "../lancedb";
import { Field, Int64, Schema } from "../lancedb/arrow";
import { Index } from "../lancedb/indices";

describe("scanInOrder", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  // Manifest order differs from sorted order, so a sort would be visible.
  async function makeTable() {
    const db = await connect(tmpDir.name);
    const rows = (...ids: number[]) =>
      ids.map((id) => ({ id, vector: [id, 1], text: "match" }));
    const table = await db.createTable("items", rows(4, 5));
    await table.add(rows(2, 3));
    await table.add(rows(0, 1));
    expect((await table.stats()).fragmentStats.numFragments).toBe(3);
    return table;
  }

  const ids = (rows: Array<{ id: number }>) => rows.map((row) => row.id);

  it("keeps manifest order for a filtered scan", async () => {
    const table = await makeTable();
    await table.createIndex("id", { config: Index.btree() });
    const usesScalarIndex = (plan: string) =>
      plan.includes("ScalarIndexQuery") || plan.includes("MaterializeIndex");
    const query = () => table.query().where("id != 3");

    for (const ordered of [query().scanInOrder(), query().scanInOrder(true)]) {
      const plan = await ordered.explainPlan(true);
      expect(usesScalarIndex(plan)).toBe(false);
      expect(plan).not.toContain("SortExec");
      expect(ids(await ordered.toArray())).toEqual([4, 5, 2, 0, 1]);
    }

    // Unset and `false` leave scalar index planning alone.
    for (const other of [query(), query().scanInOrder(false)]) {
      expect(usesScalarIndex(await other.explainPlan(true))).toBe(true);
      expect(ids(await other.toArray()).sort()).toEqual([0, 1, 2, 4, 5]);
    }
  });

  it("only blocks cursor pagination when false", async () => {
    const table = await makeTable();

    for (const query of [table.query(), table.query().scanInOrder()]) {
      const page = await query.paginate(2).toPage();
      expect(ids(page.toArray())).toEqual([4, 5]);
    }
    await expect(
      table.query().scanInOrder(false).paginate(2).toPage(),
    ).rejects.toThrow("cursor pagination requires deterministic ordering");

    const sorted = table
      .query()
      .scanInOrder(false)
      .orderBy({ columnName: "id" });
    expect(ids(await sorted.toArray())).toEqual([0, 1, 2, 3, 4, 5]);
  });

  it("rejects sorted and ranked queries", async () => {
    const table = await makeTable();
    await table.createIndex("text", { config: Index.fts() });
    const ordered = () => table.query().scanInOrder();

    for (const [query, message] of [
      [ordered().orderBy({ columnName: "id" }), "nonempty order_by"],
      [ordered().nearestTo([0, 0]), "ranked results"],
      [ordered().nearestToText("match"), "ranked results"],
    ] as const) {
      const rejected = query.toArray();
      await expect(rejected).rejects.toThrow(InvalidInputError);
      await expect(rejected).rejects.toThrow(message);
    }
  });

  it("rejects RTE reads unless they use the base table", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createEmptyTable(
      "rte",
      new Schema([new Field("id", new Int64(), false)]),
    );
    await table.setUnenforcedPrimaryKey("id");
    await table.enableRTE({ specType: "unsharded" });

    const rejected = table.query().scanInOrder().toArray();
    await expect(rejected).rejects.toThrow(NotSupportedError);
    await expect(rejected).rejects.toThrow("use_rte(false)");
    expect(await table.query().scanInOrder().useRTE(false).toArray()).toEqual(
      [],
    );
  });
});

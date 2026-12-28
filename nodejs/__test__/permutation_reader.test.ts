// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import {
  InvalidInputError,
  LanceError,
  PermutationReader,
  type Table,
  connect,
  permutationBuilder,
} from "../lancedb";
import {
  Field,
  Int32,
  Int64,
  type RecordBatch,
  Schema,
  Uint64,
  Utf8,
  isFixedSizeList,
  isLargeUtf8,
  makeArrowTable,
} from "../lancedb/arrow";

type LanceDbModule = typeof import("../lancedb");

async function readAllBatches(
  reader: PermutationReader,
): Promise<RecordBatch[]> {
  const batches: RecordBatch[] = [];
  for await (const batch of reader.read()) {
    batches.push(batch);
  }
  return batches;
}

function columnNumbers(
  batches: readonly RecordBatch[],
  name: string,
): number[] {
  const values: number[] = [];
  for (const batch of batches) {
    const col = batch.getChild(name);
    expect(col).not.toBeNull();
    for (let i = 0; i < batch.numRows; i++) {
      values.push(Number(col?.get(i)));
    }
  }
  return values;
}

function columnStrings(
  batches: readonly RecordBatch[],
  name: string,
): (string | null)[] {
  const values: (string | null)[] = [];
  for (const batch of batches) {
    const col = batch.getChild(name);
    expect(col).not.toBeNull();
    for (let i = 0; i < batch.numRows; i++) {
      const value = col?.get(i);
      values.push(value == null ? null : String(value));
    }
  }
  return values;
}

const ROW_ID_COL = "row_id";
const SPLIT_ID_COL = "split_id";
const GROUP_ID_COL = "group_id";
const WINDOW_START_COL = "window_start";
const WINDOW_ANCHOR_COL = "window_anchor";
const RUN_START_COL = "run_start";
const RUN_END_COL = "run_end";

async function createBaseTable(db: Awaited<ReturnType<typeof connect>>) {
  const schema = new Schema([
    new Field("id", new Int64(), false),
    new Field("label", new Utf8(), true),
    new Field(GROUP_ID_COL, new Int32(), false),
  ]);
  const rows = Array.from({ length: 8 }, (_, i) => ({
    id: BigInt(i),
    label: i === 2 ? null : `row-${i}`,
    [GROUP_ID_COL]: i % 2,
  }));
  return db.createTable("base", makeArrowTable(rows, { schema }));
}

describe("PermutationReader", () => {
  let tmpDir: tmp.DirResult;
  let db: Awaited<ReturnType<typeof connect>>;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(tmpDir.name);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  test("reads recorded branch and version without mutating caller base handle", async () => {
    const initialSchema = new Schema([
      new Field("id", new Int64(), false),
      new Field("label", new Utf8(), false),
    ]);
    const base = await db.createTable(
      "branched",
      makeArrowTable(
        Array.from({ length: 4 }, (_, i) => ({
          id: BigInt(i),
          label: `shared-${i}`,
        })),
        { schema: initialSchema },
      ),
    );

    const branch = await (await base.branches()).create("train");
    await branch.add(
      makeArrowTable(
        Array.from({ length: 4 }, (_, i) => ({
          id: BigInt(100 + i),
          label: `branch-${i}`,
        })),
        { schema: initialSchema },
      ),
    );

    // Advance main to the same version number with distinct payloads.
    await base.add(
      makeArrowTable(
        Array.from({ length: 4 }, (_, i) => ({
          id: BigInt(200 + i),
          label: `main-${i}`,
        })),
        { schema: initialSchema },
      ),
    );

    const mainVersion = await base.version();

    await permutationBuilder(branch)
      .splitSequential({ counts: [6, 2], splitNames: ["train", "validation"] })
      .persist(db, "branch_plan")
      .execute();

    // Mutate both splits on the branch after the plan was written.
    await branch.delete("id IN (0, 102)");

    const reopenedBase = await db.openTable("branched");
    const plan = await db.openTable("branch_plan");

    const trainByName = await PermutationReader.fromTables(reopenedBase, plan, {
      split: "train",
    });
    const trainByIndex = await PermutationReader.fromTables(
      reopenedBase,
      plan,
      { split: 0 },
    );
    const valByName = await PermutationReader.fromTables(reopenedBase, plan, {
      split: "validation",
    });
    const valByIndex = await PermutationReader.fromTables(reopenedBase, plan, {
      split: 1,
    });

    const expectedTrain = [0, 1, 2, 3, 100, 101];
    const expectedVal = [102, 103];

    expect(columnNumbers(await readAllBatches(trainByName), "id")).toEqual(
      expectedTrain,
    );
    expect(columnNumbers(await readAllBatches(trainByIndex), "id")).toEqual(
      expectedTrain,
    );
    expect(columnNumbers(await readAllBatches(valByName), "id")).toEqual(
      expectedVal,
    );
    expect(columnNumbers(await readAllBatches(valByIndex), "id")).toEqual(
      expectedVal,
    );
    expect(await reopenedBase.version()).toBe(mainVersion);
    const reopenedTable = await reopenedBase.query().toArrow();
    expect(
      columnNumbers(reopenedTable.batches, "id").sort((a, b) => a - b),
    ).toEqual([0, 1, 2, 3, 200, 201, 202, 203]);
  });

  test("pins plan snapshot for warm and cold readers after plan mutations and closed caller handles", async () => {
    const base = await createBaseTable(db);
    await permutationBuilder(base)
      .splitSequential({ counts: [5, 3], splitNames: ["train", "val"] })
      .persist(db, "pinned_plan")
      .execute();

    const plan = await db.openTable("pinned_plan");
    const warm = await PermutationReader.fromTables(base, plan, {
      split: "train",
      columns: ["id"],
    });
    const cold = await PermutationReader.fromTables(base, plan, {
      split: "train",
      columns: ["id"],
    });

    // Populate the row-ID cache on `warm` before mutating the caller plan handle.
    const initialTake = await warm.takeOffsets([4, 0, 2]);
    expect(columnNumbers([initialTake], "id")).toEqual([4, 0, 2]);

    await plan.delete("split_id = 0");
    expect(await plan.countRows("split_id = 0")).toBe(0);

    expect(columnNumbers(await readAllBatches(warm), "id")).toEqual([
      0, 1, 2, 3, 4,
    ]);
    expect(columnNumbers(await readAllBatches(cold), "id")).toEqual([
      0, 1, 2, 3, 4,
    ]);
    expect(columnNumbers([await cold.takeOffsets([1, 3])], "id")).toEqual([
      1, 3,
    ]);

    await expect(
      PermutationReader.fromTables(base, plan, { split: "train" }),
    ).rejects.toThrow(InvalidInputError);

    base.close();
    plan.close();
    expect(columnNumbers(await readAllBatches(warm), "id")).toEqual([
      0, 1, 2, 3, 4,
    ]);
    expect(columnNumbers([await cold.takeOffsets([0, 4])], "id")).toEqual([
      0, 4,
    ]);
  });

  test("applies split, offset, limit, batchSize, projection, nullability, and explicit _rowid", async () => {
    const base = await createBaseTable(db);
    await permutationBuilder(base)
      .splitSequential({ counts: [6, 2], splitNames: ["train", "validation"] })
      .persist(db, "training_order")
      .execute();

    const plan = await db.openTable("training_order");
    const reader = await PermutationReader.fromTables(base, plan, {
      split: "train",
      columns: ["label", "id"],
      offset: 1,
      limit: 5,
      batchSize: 2,
    });

    expect(reader.countRows()).toBe(5n);
    const schema = reader.schema();
    expect(schema.fields.map((f) => f.name)).toEqual(["label", "id"]);
    expect(schema.fields[0].nullable).toBe(true);
    expect(schema.fields[1].nullable).toBe(false);

    const batches = await readAllBatches(reader);
    expect(batches.every((b) => b.numRows <= 2)).toBe(true);
    expect(batches.some((b) => b.numRows < 2)).toBe(true);
    expect(columnNumbers(batches, "id")).toEqual([1, 2, 3, 4, 5]);
    expect(columnStrings(batches, "label")).toEqual([
      "row-1",
      null,
      "row-3",
      "row-4",
      "row-5",
    ]);

    const sample = await reader.takeOffsets([2, 0, 2]);
    expect(sample.schema.fields.map((f) => f.name)).toEqual(["label", "id"]);
    expect(columnNumbers([sample], "id")).toEqual([3, 1, 3]);
    expect(columnStrings([sample], "label")).toEqual([
      "row-3",
      "row-1",
      "row-3",
    ]);

    const empty = await reader.takeOffsets([]);
    expect(empty.numRows).toBe(0);
    expect(empty.schema.fields.map((f) => f.name)).toEqual(["label", "id"]);

    const withRowId = await PermutationReader.fromTables(base, plan, {
      split: 0,
      columns: ["_rowid", "id"],
      limit: 2,
    });
    expect(withRowId.schema().fields.map((f) => f.name)).toEqual([
      "_rowid",
      "id",
    ]);
    const rowIdBatch = await withRowId.takeOffsets([0, 1]);
    expect(rowIdBatch.getChild("_rowid")).not.toBeNull();
  });

  test("preserves shuffled in-memory order and supports calculated splits", async () => {
    const base = await createBaseTable(db);
    const idMap = new Map<bigint, number>();
    const baseRows = await base.query().select(["_rowid", "id"]).toArrow();
    const rowIds = baseRows.getChild("_rowid");
    const ids = baseRows.getChild("id");
    for (let i = 0; i < baseRows.numRows; i++) {
      idMap.set(BigInt(rowIds?.get(i)), Number(ids?.get(i)));
    }

    const plan = await permutationBuilder(base).shuffle({ seed: 42 }).execute();
    const planRows = await plan.query().select(["row_id"]).toArrow();
    const planCol = planRows.getChild("row_id");
    const expectedOrder: number[] = [];
    for (let i = 0; i < planRows.numRows; i++) {
      expectedOrder.push(idMap.get(BigInt(planCol?.get(i))) as number);
    }
    expect(expectedOrder).not.toEqual([0, 1, 2, 3, 4, 5, 6, 7]);

    const reader = await PermutationReader.fromTables(base, plan, {
      batchSize: 3,
    });
    expect(columnNumbers(await readAllBatches(reader), "id")).toEqual(
      expectedOrder,
    );
    expect(columnNumbers(await readAllBatches(reader), "id")).toEqual(
      expectedOrder,
    );
    expect(
      columnNumbers([await reader.takeOffsets([5, 0, 5, 2])], "id"),
    ).toEqual([
      expectedOrder[5],
      expectedOrder[0],
      expectedOrder[5],
      expectedOrder[2],
    ]);

    const calcPlan = await permutationBuilder(base)
      .splitCalculated({ calculation: "group_id" })
      .execute();
    const oddReader = await PermutationReader.fromTables(base, calcPlan, {
      split: 1,
      columns: ["id", "group_id"],
    });
    const oddIds = columnNumbers(await readAllBatches(oddReader), "id");
    expect(oddIds.sort((a, b) => a - b)).toEqual([1, 3, 5, 7]);
  });

  test("handles zero-row windows, out-of-range offsets, early break, and consumer throws", async () => {
    const base = await createBaseTable(db);
    const plan = await permutationBuilder(base)
      .splitSequential({ counts: [5, 3], splitNames: ["train", "val"] })
      .execute();

    await expect(
      PermutationReader.fromTables(base, plan, { split: 9 }),
    ).rejects.toThrow(InvalidInputError);
    await expect(
      PermutationReader.fromTables(base, plan, { split: 0, offset: 6 }),
    ).rejects.toThrow(InvalidInputError);
    await expect(
      PermutationReader.fromTables(base, plan, { split: 0, limit: 6 }),
    ).rejects.toThrow(InvalidInputError);
    await expect(
      PermutationReader.fromTables(base, plan, {
        split: 0,
        offset: 3,
        limit: 3,
      }),
    ).rejects.toThrow(InvalidInputError);

    for (const opts of [
      { split: 0, limit: 0 },
      { split: 0, offset: 5 },
    ]) {
      const zeroReader = await PermutationReader.fromTables(base, plan, opts);
      expect(zeroReader.countRows()).toBe(0n);
      expect(await readAllBatches(zeroReader)).toEqual([]);
      const empty = await zeroReader.takeOffsets([]);
      expect(empty.numRows).toBe(0);
      expect(empty.schema.fields.map((f) => f.name)).toEqual([
        "id",
        "label",
        "group_id",
      ]);
      await expect(zeroReader.takeOffsets([0])).rejects.toThrow(
        InvalidInputError,
      );
    }

    const reader = await PermutationReader.fromTables(base, plan, {
      split: 0,
      columns: ["id"],
      batchSize: 2,
    });
    await expect(reader.takeOffsets([0, 5])).rejects.toThrow(InvalidInputError);
    expect(columnNumbers([await reader.takeOffsets([0, 4])], "id")).toEqual([
      0, 4,
    ]);

    const gen = reader.read();
    const first = await gen.next();
    expect(first.done).toBe(false);
    await gen.return(undefined);
    expect((await gen.next()).done).toBe(true);
    expect(columnNumbers(await readAllBatches(reader), "id")).toEqual([
      0, 1, 2, 3, 4,
    ]);

    const boom = new Error("consumer failed");
    await expect(
      (async () => {
        for await (const _batch of reader.read()) {
          throw boom;
        }
      })(),
    ).rejects.toBe(boom);
    expect(columnNumbers([await reader.takeOffsets([2])], "id")).toEqual([2]);
  });

  test("streams and gathers fixed-length windows from an Embedded plan", async () => {
    const base = await createBaseTable(db);
    const plan = await db.createTable(
      "plan_windows",
      makeArrowTable(
        [
          { [WINDOW_START_COL]: 0n, [SPLIT_ID_COL]: 0n },
          { [WINDOW_START_COL]: 6n, [SPLIT_ID_COL]: 1n },
          { [WINDOW_START_COL]: 4n, [SPLIT_ID_COL]: 0n },
          { [WINDOW_START_COL]: 1n, [SPLIT_ID_COL]: 0n },
          { [WINDOW_START_COL]: 3n, [SPLIT_ID_COL]: 0n },
        ],
        {
          schema: new Schema([
            new Field(WINDOW_START_COL, new Uint64(), false),
            new Field(SPLIT_ID_COL, new Uint64(), false),
          ]),
        },
        new Map([
          ["base_version", String(await base.version())],
          ["split_names", JSON.stringify(["train", "validation"])],
          ["window_length", "2"],
        ]),
      ),
    );
    const reader = await PermutationReader.fromTables(base, plan, {
      split: "train",
      columns: ["label", "id"],
      offset: 1,
      limit: 2,
      batchSize: 1,
    });

    expect(reader.countRows()).toBe(2n);
    const { fields } = reader.schema();
    expect(fields.map((field) => field.name)).toEqual(["label", "id"]);
    const [labelType, idType] = fields.map((field) => field.type);
    if (!isFixedSizeList(labelType) || !isFixedSizeList(idType)) {
      throw new Error("Expected fixed-size list columns");
    }
    expect(labelType.listSize).toBe(2);
    expect(idType.listSize).toBe(2);
    expect(isLargeUtf8(labelType.children[0].type)).toBe(true);
    expect(labelType.children[0].nullable).toBe(true);
    expect(idType.children[0].type.toString()).toBe("Int64");

    const values = (batch: RecordBatch, name: string) =>
      Array.from(batch.getChild(name) ?? [], (window) => Array.from(window));
    const batches = await readAllBatches(reader);
    expect(batches.map((batch) => batch.numRows)).toEqual([1, 1]);
    expect(batches.flatMap((batch) => values(batch, "id"))).toEqual([
      [4n, 5n],
      [1n, 2n],
    ]);
    expect(batches.flatMap((batch) => values(batch, "label"))).toEqual([
      ["row-4", "row-5"],
      ["row-1", null],
    ]);

    const gathered = await reader.takeOffsets([1, 0, 1]);
    expect(gathered.schema.fields).toEqual(fields);
    expect(values(gathered, "id")).toEqual([
      [1n, 2n],
      [4n, 5n],
      [1n, 2n],
    ]);

    const empty = await reader.takeOffsets([]);
    expect(empty.numRows).toBe(0);
    expect(empty.schema.fields).toEqual(fields);
    await expect(reader.takeOffsets([0, 2])).rejects.toThrow(InvalidInputError);

    const emptyReader = await PermutationReader.fromTables(base, plan, {
      split: "train",
      offset: 4,
    });
    expect(emptyReader.countRows()).toBe(0n);
    expect(await readAllBatches(emptyReader)).toEqual([]);
  });

  test("rejects plans with per-column window offsets", async () => {
    const base = await createBaseTable(db);
    const plan = await db.createTable(
      "plan_column_windows",
      makeArrowTable(
        [
          {
            [WINDOW_ANCHOR_COL]: 0n,
            [RUN_START_COL]: 0n,
            [RUN_END_COL]: 8n,
            [SPLIT_ID_COL]: 0n,
          },
        ],
        {
          schema: new Schema([
            new Field(WINDOW_ANCHOR_COL, new Uint64(), false),
            new Field(RUN_START_COL, new Uint64(), false),
            new Field(RUN_END_COL, new Uint64(), false),
            new Field(SPLIT_ID_COL, new Uint64(), false),
          ]),
        },
        new Map([
          ["base_version", String(await base.version())],
          ["window_offsets", '{"offsets":{"id":[0,1]},"at_ends":"pad"}'],
        ]),
      ),
    );
    await expect(PermutationReader.fromTables(base, plan)).rejects.toThrow(
      InvalidInputError,
    );
  });

  test("rejects malformed plans and keeps legacy plans without base_version unpinned", async () => {
    const base = await createBaseTable(db);
    const validRowIds = await base.query().select(["_rowid", "id"]).toArrow();
    const rowId0 = BigInt(validRowIds.getChild("_rowid")?.get(0));
    const rowId1 = BigInt(validRowIds.getChild("_rowid")?.get(1));

    const missingCol = await db.createTable(
      "plan_missing_col",
      makeArrowTable([{ [ROW_ID_COL]: rowId0 }], {
        schema: new Schema([new Field(ROW_ID_COL, new Uint64(), false)]),
      }),
    );
    await expect(
      PermutationReader.fromTables(base, missingCol),
    ).rejects.toThrow(InvalidInputError);

    const wrongType = await db.createTable(
      "plan_wrong_type",
      makeArrowTable([{ [ROW_ID_COL]: 0n, [SPLIT_ID_COL]: 0 }], {
        schema: new Schema([
          new Field(ROW_ID_COL, new Int64(), false),
          new Field(SPLIT_ID_COL, new Int32(), false),
        ]),
      }),
    );
    await expect(PermutationReader.fromTables(base, wrongType)).rejects.toThrow(
      InvalidInputError,
    );

    const nullRowId = await db.createTable(
      "plan_null_row_id",
      makeArrowTable(
        [
          { [ROW_ID_COL]: rowId0, [SPLIT_ID_COL]: 0 },
          { [ROW_ID_COL]: null, [SPLIT_ID_COL]: 0 },
        ],
        {
          schema: new Schema([
            new Field(ROW_ID_COL, new Uint64(), true),
            new Field(SPLIT_ID_COL, new Int32(), false),
          ]),
        },
      ),
    );
    await expect(PermutationReader.fromTables(base, nullRowId)).rejects.toThrow(
      InvalidInputError,
    );

    const badBaseVersion = await db.createTable(
      "plan_bad_version",
      makeArrowTable(
        [{ [ROW_ID_COL]: rowId0, [SPLIT_ID_COL]: 0 }],
        {
          schema: new Schema([
            new Field(ROW_ID_COL, new Uint64(), false),
            new Field(SPLIT_ID_COL, new Int32(), false),
          ]),
        },
        new Map([["base_version", "not-a-number"]]),
      ),
    );
    await expect(
      PermutationReader.fromTables(base, badBaseVersion),
    ).rejects.toThrow(InvalidInputError);

    const badSplitNames = await db.createTable(
      "plan_bad_split_names",
      makeArrowTable(
        [{ [ROW_ID_COL]: rowId0, [SPLIT_ID_COL]: 0 }],
        {
          schema: new Schema([
            new Field(ROW_ID_COL, new Uint64(), false),
            new Field(SPLIT_ID_COL, new Int32(), false),
          ]),
        },
        new Map([["split_names", "{invalid"]]),
      ),
    );
    await expect(
      PermutationReader.fromTables(base, badSplitNames, { split: "train" }),
    ).rejects.toThrow(InvalidInputError);
    const numericFallback = await PermutationReader.fromTables(
      base,
      badSplitNames,
      { split: 0 },
    );
    expect(numericFallback.countRows()).toBe(1n);

    const dupSplitNames = await db.createTable(
      "plan_dup_split_names",
      makeArrowTable(
        [
          { [ROW_ID_COL]: rowId0, [SPLIT_ID_COL]: 0 },
          { [ROW_ID_COL]: rowId1, [SPLIT_ID_COL]: 1 },
        ],
        {
          schema: new Schema([
            new Field(ROW_ID_COL, new Uint64(), false),
            new Field(SPLIT_ID_COL, new Int32(), false),
          ]),
        },
        new Map([["split_names", JSON.stringify(["dup", "dup"])]]),
      ),
    );
    const firstDup = await PermutationReader.fromTables(base, dupSplitNames, {
      split: "dup",
      columns: ["id"],
    });
    expect(columnNumbers(await readAllBatches(firstDup), "id")).toEqual([0]);

    await expect(
      PermutationReader.fromTables(base, dupSplitNames, { split: "missing" }),
    ).rejects.toThrow(InvalidInputError);
    await expect(
      PermutationReader.fromTables(base, dupSplitNames, {
        columns: ["no_such_column"],
      }),
    ).rejects.toThrow();

    // Legacy plan with no base_version uses the supplied base handle checkout.
    const legacyPlan = await db.createTable(
      "plan_legacy",
      makeArrowTable([{ [ROW_ID_COL]: rowId0, [SPLIT_ID_COL]: 0 }], {
        schema: new Schema([
          new Field(ROW_ID_COL, new Uint64(), false),
          new Field(SPLIT_ID_COL, new Int32(), false),
        ]),
      }),
    );
    const legacyReader = await PermutationReader.fromTables(base, legacyPlan, {
      columns: ["id"],
    });
    expect(columnNumbers(await readAllBatches(legacyReader), "id")).toEqual([
      0,
    ]);
  });

  test("validates runtime options, closed handles, and cross-load error ownership", async () => {
    const base = await createBaseTable(db);
    const plan = await permutationBuilder(base).execute();

    for (const bad of [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
    ]) {
      await expect(
        PermutationReader.fromTables(base, plan, { split: bad }),
      ).rejects.toThrow(InvalidInputError);
      await expect(
        PermutationReader.fromTables(base, plan, { offset: bad }),
      ).rejects.toThrow(InvalidInputError);
      await expect(
        PermutationReader.fromTables(base, plan, { limit: bad }),
      ).rejects.toThrow(InvalidInputError);
      await expect(
        PermutationReader.fromTables(base, plan, { batchSize: bad }),
      ).rejects.toThrow(InvalidInputError);
    }

    await expect(
      PermutationReader.fromTables(base, plan, { batchSize: 0 }),
    ).rejects.toThrow(InvalidInputError);
    await expect(
      PermutationReader.fromTables(base, plan, { batchSize: 2 ** 32 }),
    ).rejects.toThrow(InvalidInputError);
    await expect(
      PermutationReader.fromTables(base, plan, { columns: [] }),
    ).rejects.toThrow(RangeError);
    await expect(
      PermutationReader.fromTables(base, plan, { columns: ["id", "id"] }),
    ).rejects.toThrow(RangeError);
    await expect(
      PermutationReader.fromTables(base, plan, {
        options: true,
      } as unknown as Record<string, never>),
    ).resolves.toBeDefined();
    await expect(
      PermutationReader.fromTables(
        base,
        plan,
        null as unknown as Record<string, never>,
      ),
    ).rejects.toThrow(TypeError);
    await expect(
      PermutationReader.fromTables(base, {} as unknown as Table),
    ).rejects.toThrow(TypeError);

    const reader = await PermutationReader.fromTables(base, plan);
    const sparseOffsets = new Array<number>(1);
    await expect(reader.takeOffsets(sparseOffsets)).rejects.toThrow(TypeError);

    // Getter capture test: options getter runs once and mutating the source array later has no effect.
    const cols = ["id"];
    const readCols = jest
      .fn()
      .mockReturnValueOnce(cols)
      .mockReturnValue(["missing"]);
    const capturedReader = await PermutationReader.fromTables(base, plan, {
      get columns() {
        return readCols();
      },
      get offset() {
        cols[0] = "missing";
        return 0;
      },
    });
    expect(readCols).toHaveBeenCalledTimes(1);
    expect(capturedReader.schema().fields.map((f) => f.name)).toEqual(["id"]);

    const closedBase = await db.openTable("base");
    closedBase.close();
    await expect(
      PermutationReader.fromTables(closedBase, plan),
    ).rejects.toThrow();

    const closedPlan = await db.openTable("base");
    closedPlan.close();
    await expect(
      PermutationReader.fromTables(base, closedPlan),
    ).rejects.toThrow();

    let firstReader!: PermutationReader;
    let firstLanceError!: LanceDbModule["LanceError"];
    let firstInvalidInputError!: LanceDbModule["InvalidInputError"];
    let secondInvalidInputError!: LanceDbModule["InvalidInputError"];

    let initFirst!: () => Promise<void>;
    jest.isolateModules(() => {
      const mod = require("../lancedb") as LanceDbModule;
      firstLanceError = mod.LanceError;
      firstInvalidInputError = mod.InvalidInputError;
      initFirst = async () => {
        const firstDb = await mod.connect(tmpDir.name);
        const firstBase = await firstDb.openTable("base");
        const firstPlan = await mod.permutationBuilder(firstBase).execute();
        firstReader = await mod.PermutationReader.fromTables(
          firstBase,
          firstPlan,
        );
      };
    });
    await initFirst();

    jest.isolateModules(() => {
      const mod = require("../lancedb") as LanceDbModule;
      secondInvalidInputError = mod.InvalidInputError;
    });

    let caught: unknown;
    try {
      await firstReader.takeOffsets([999]);
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(firstLanceError);
    expect(caught).toBeInstanceOf(firstInvalidInputError);
    expect(caught).not.toBeInstanceOf(secondInvalidInputError);
    expect(caught).not.toBeInstanceOf(LanceError);
    expect(caught).not.toBeInstanceOf(InvalidInputError);
  });
});

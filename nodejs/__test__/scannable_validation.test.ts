// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { runInNewContext } from "node:vm";
import { RecordBatchReader, tableToIPC } from "apache-arrow";
import { makeArrowTable } from "../lancedb/arrow";
import { Scannable, type ScannableOptions } from "../lancedb/scannable";

function makeSampleTable() {
  return makeArrowTable([{ id: 1, name: "a" }], { vectorColumns: {} });
}

async function makeSampleReader(): Promise<RecordBatchReader> {
  const reader = RecordBatchReader.from(tableToIPC(makeSampleTable()));
  return reader.open() as RecordBatchReader;
}

describe("Scannable options validation", () => {
  test("accepts omitted, plain, and cross-realm options objects", async () => {
    const table = makeSampleTable();
    const fromTable = await Scannable.fromTable(
      table,
      runInNewContext("({ numRows: 1, rescannable: true })"),
    );
    expect(fromTable.numRows).toBe(1);
    expect(fromTable.rescannable).toBe(true);

    const fromFactory = await Scannable.fromFactory(
      table.schema,
      () => table.batches,
      Object.create(null),
    );
    expect(fromFactory.numRows).toBeNull();
    expect(fromFactory.rescannable).toBe(true);
  });

  test.each([
    null,
    42,
    "opts",
    true,
    [],
    new Date(),
    new Map(),
    new Set(),
    /pattern/,
    new Error("err"),
    Promise.resolve(),
    new Uint8Array(4),
    Object("abc"),
    Object(1),
    Object.create({ numRows: 1 }),
  ])("rejects non-plain options %p across all constructors", async (bad) => {
    const table = makeSampleTable();
    const reader = await makeSampleReader();
    const opts = bad as unknown as ScannableOptions;

    await expect(
      Scannable.fromFactory(table.schema, () => table.batches, opts),
    ).rejects.toThrow("Scannable options must be a plain object");
    await expect(Scannable.fromTable(table, opts)).rejects.toThrow(
      "Scannable options must be a plain object",
    );
    await expect(
      Scannable.fromIterable(table.schema, table.batches, opts),
    ).rejects.toThrow("Scannable options must be a plain object");
    await expect(Scannable.fromRecordBatchReader(reader, opts)).rejects.toThrow(
      "Scannable options must be a plain object",
    );
  });

  test.each(["false", 0, 1, null, {}])(
    "rejects non-boolean rescannable %p",
    async (badRescannable) => {
      const table = makeSampleTable();
      const reader = await makeSampleReader();
      const opts = {
        rescannable: badRescannable as unknown as boolean,
      };

      await expect(
        Scannable.fromFactory(table.schema, () => table.batches, opts),
      ).rejects.toThrow("rescannable must be a boolean");
      await expect(Scannable.fromTable(table, opts)).rejects.toThrow(
        "rescannable must be a boolean",
      );
      await expect(
        Scannable.fromIterable(table.schema, table.batches, opts),
      ).rejects.toThrow("rescannable must be a boolean");
      await expect(
        Scannable.fromRecordBatchReader(reader, opts),
      ).rejects.toThrow("rescannable must be a boolean");
    },
  );

  test("fromIterable reads rescannable once so getters cannot bypass one-shot check", async () => {
    const table = makeSampleTable();
    function* oneShot() {
      yield* table.batches;
    }
    let reads = 0;
    const opts: ScannableOptions = {
      get rescannable() {
        reads += 1;
        return reads > 1;
      },
    };

    const scannable = await Scannable.fromIterable(
      table.schema,
      oneShot(),
      opts,
    );
    expect(reads).toBe(1);
    expect(scannable.rescannable).toBe(false);
  });
});

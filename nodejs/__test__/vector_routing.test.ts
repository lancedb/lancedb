// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

jest.mock("apache-arrow", () => {
  const actual = jest.requireActual("apache-arrow");
  return { ...actual, vectorFromArray: jest.fn(actual.vectorFromArray) };
});

import * as arrow from "apache-arrow";
import * as tmp from "tmp";

import { connect } from "../lancedb";
import {
  Field,
  FixedSizeList,
  Float32,
  Int32,
  Schema,
  isFixedStrideRuntime,
  makeArrowTable,
} from "../lancedb/arrow";

const vectorFromArraySpy = arrow.vectorFromArray as unknown as jest.Mock;
const fslFallbackCalls = () =>
  vectorFromArraySpy.mock.calls.filter(([, type]) =>
    arrow.DataType.isFixedSizeList(type),
  ).length;

const makeRows = (
  idStart: number,
  colName: "vector" | "embedding" = "vector",
): Record<string, unknown>[] =>
  Array.from({ length: 4 }, (_, i) => ({
    id: idStart + i,
    [colName]: Array.from({ length: 8 }, (_, j) => (idStart + i) * 0.5 + j),
  }));

describe("vector write-path routing", () => {
  let tmpDir: tmp.DirResult;
  let expected: number;

  beforeAll(() => {
    isFixedStrideRuntime();
    vectorFromArraySpy.mockClear();
    expected = isFixedStrideRuntime() ? 0 : 1;
  });

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    vectorFromArraySpy.mockClear();
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("routes createTable with default vector and name-heuristic embedding columns", async () => {
    const db = await connect(tmpDir.name);
    const vecTable = await db.createTable("vec_tbl", makeRows(0, "vector"));
    expect(fslFallbackCalls()).toBe(expected);

    vectorFromArraySpy.mockClear();
    const embTable = await db.createTable("emb_tbl", makeRows(0, "embedding"));
    expect(fslFallbackCalls()).toBe(expected);

    vecTable.close();
    embTable.close();
    db.close();
  });

  it("routes table.add and stagedWrite.add", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("add_tbl", makeRows(0));
    vectorFromArraySpy.mockClear();

    await table.add(makeRows(10));
    expect(fslFallbackCalls()).toBe(expected);

    vectorFromArraySpy.mockClear();
    const staged = await table.beginWrite();
    await staged.add(makeRows(20));
    await staged.commit();
    expect(fslFallbackCalls()).toBe(expected);

    table.close();
    db.close();
  });

  it("routes mergeInsert across repeated executes and reuse after table.close()", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("merge_tbl", makeRows(0));
    const publicSchemaSpy = jest.spyOn(table, "schema");

    const builder = table.mergeInsert("id").whenNotMatchedInsertAll();

    vectorFromArraySpy.mockClear();
    await builder.execute(makeRows(10));
    expect(fslFallbackCalls()).toBe(expected);

    vectorFromArraySpy.mockClear();
    await builder.execute(makeRows(20));
    expect(fslFallbackCalls()).toBe(expected);

    // Close the JS table handle: any further inner.schema() call would fail.
    table.close();
    await expect(table.schema()).rejects.toThrow(/closed/i);

    vectorFromArraySpy.mockClear();
    await builder.execute(makeRows(30));
    expect(fslFallbackCalls()).toBe(expected);
    // Only our explicit closed-table assertion above called public table.schema().
    expect(publicSchemaSpy).toHaveBeenCalledTimes(1);

    const reopened = await db.openTable("merge_tbl");
    expect(await reopened.countRows()).toBe(16);

    reopened.close();
    db.close();
  });

  it("always falls back to Arrow for an untrusted caller schema", () => {
    const callerSchema = new Schema([
      new Field("id", new Int32(), false),
      new Field(
        "vector",
        new FixedSizeList(8, new Field("item", new Float32(), true)),
        true,
      ),
    ]);
    makeArrowTable(makeRows(0), { schema: callerSchema });
    expect(fslFallbackCalls()).toBe(1);
  });
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Field, Int32, Schema, Table, vectorFromArray } from "apache-arrow";
import { connect } from "../lancedb";
import {
  fromDataToBuffer,
  fromRecordsToBuffer,
  tableFromIPC,
} from "../lancedb/arrow";

const makeSchema = (metadata?: Map<string, string>) =>
  new Schema(
    [
      new Field("baseline", new Int32(), true),
      new Field("2025", new Int32(), true),
      new Field("current", new Int32(), true),
    ],
    metadata,
  );

const initialRow = { baseline: 10, "2025": 20, current: 30 };
const nextRow = { baseline: 40, "2025": 50, current: 60 };

function rows(table: Table) {
  return table.toArray().map((row) => row.toJSON());
}

it("keeps row values in their columns when the schema has a numeric name", async () => {
  const schema = makeSchema();
  const table = tableFromIPC(
    await fromRecordsToBuffer([initialRow], undefined, schema),
  );

  expect(table.schema.fields.map(({ name }) => name)).toEqual([
    "baseline",
    "2025",
    "current",
  ]);
  expect(rows(table)).toEqual([initialRow]);
});

it("keeps numeric column values when aligning chunked Arrow input to the target schema", async () => {
  const schema = makeSchema(new Map([["embedding_functions", "[]"]]));
  const batch = (row: typeof initialRow) =>
    new Table({
      baseline: vectorFromArray([row.baseline], new Int32()),
      "2025": vectorFromArray([row["2025"]], new Int32()),
      current: vectorFromArray([row.current], new Int32()),
    });
  const input = batch(initialRow).concat(batch(nextRow));

  const result = tableFromIPC(await fromDataToBuffer(input, undefined, schema));

  expect(result.schema.fields.map(({ name }) => name)).toEqual([
    "baseline",
    "2025",
    "current",
  ]);
  expect(result.schema.metadata.get("embedding_functions")).toBe("[]");
  expect(result.batches).toHaveLength(2);
  expect(rows(result)).toEqual([initialRow, nextRow]);
});

it("preserves numeric column values on embedded table create and append", async () => {
  const path = await mkdtemp(join(tmpdir(), "lancedb-numeric-columns-"));
  try {
    const db = await connect(path);
    const table = await db.createTable("metrics", [initialRow], {
      schema: makeSchema(),
    });
    await table.add([nextRow]);
    expect(rows(await table.query().toArrow())).toEqual([initialRow, nextRow]);
    table.close();
    db.close();
  } finally {
    await rm(path, { recursive: true, force: true });
  }
});

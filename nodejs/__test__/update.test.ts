// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { type IntoSql, type Table, connect } from "../lancedb";
import {
  Field,
  FixedSizeList,
  Float32,
  Int32,
  Int64,
  Schema,
} from "../lancedb/arrow";

describe("Embedded update with Arrow values", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int32(), false),
      new Field("big", new Int64(), false),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32())),
      ),
    ]);
    table = await db.createTable(
      "updates",
      [
        { id: 1, big: 1n, vector: [0.25, 0.5] },
        { id: 2, big: 9_007_199_254_740_993n, vector: [-1, 2 ** 63] },
      ],
      { schema },
    );
  });

  afterEach(() => tmpDir.removeCallback());

  it("round trips a query-returned Int64 beyond Number precision", async () => {
    const [source] = await table.query().where("id = 2").toArray();
    expect(source.big).toBe(9_007_199_254_740_993n);

    await expect(
      table.update({ where: "id = 1", values: { big: source.big } }),
    ).resolves.toMatchObject({ rowsUpdated: 1 });

    const [target] = await table.query().where("id = 1").toArray();
    expect(target.big).toBe(9_007_199_254_740_993n);
    expect((await table.query().where("id = 2").toArray())[0].big).toBe(
      9_007_199_254_740_993n,
    );
  });

  it("round trips a Float32Array from an Arrow vector", async () => {
    const [source] = await table.query().where("id = 2").toArray();
    const vector: Float32Array = source.vector.toArray();
    expect(vector).toEqual(Float32Array.of(-1, 2 ** 63));

    await expect(
      table.update({ where: "id = 1", values: new Map([["vector", vector]]) }),
    ).resolves.toMatchObject({ rowsUpdated: 1 });

    const [target] = await table.query().where("id = 1").toArray();
    expect(target.vector.toArray()).toEqual(vector);
  });

  it("updates from the visible Float32Array subview and preserves signed zero", async () => {
    const vector = Float32Array.of(123, -0, -0.6, 456).subarray(1, 3);

    await table.update({ where: "id = 1", values: { vector } });

    const [target] = await table.query().where("id = 1").toArray();
    expect(target.vector.toArray()).toEqual(vector);
    expect(target.vector.get(0)).toBe(-0);
  });

  it.each([-(1n << 63n), (1n << 63n) - 1n])(
    "round trips signed Int64 bound %p",
    async (big) => {
      await table.update({ where: "id = 1", values: { big } });

      const [target] = await table.query().where("id = 1").toArray();
      expect(target.big).toBe(big);
    },
  );

  it("continues to accept ordinary arrays typed as IntoSql[]", async () => {
    const vector: IntoSql[] = [0.75, -0.5];
    await table.update({ where: "id = 1", values: { vector } });

    const [target] = await table.query().where("id = 1").toArray();
    expect(Array.from(target.vector.toArray())).toEqual(vector);
  });

  it("leaves the row and version intact when an update value is unsupported", async () => {
    const version = await table.version();
    const where = "id = 1";
    const min = -(1n << 63n);
    const max = (1n << 63n) - 1n;

    for (const big of [min - 1n, max + 1n]) {
      await expect(
        table.update({ where, values: { vector: [0.75, -0.5], big } }),
      ).rejects.toThrow("must fit in a signed 64-bit integer");
    }
    for (const coordinate of [NaN, Infinity, -Infinity]) {
      await expect(
        table.update({
          where,
          values: { big: 3, vector: Float32Array.of(1, coordinate) },
        }),
      ).rejects.toThrow("must contain only finite numbers");
    }
    const values = { big: 3, vector: [9_007_199_254_740_993n, min] };
    await expect(
      // @ts-expect-error Bigint is only supported as a direct column value.
      table.update({ where, values }),
    ).rejects.toThrow("Unsupported value type: bigint");
    await expect(
      table.update({
        where,
        values: { big: 3, vector: [Float32Array.of(1, 2)] },
      }),
    ).rejects.toThrow("Unsupported value type: object");

    expect(await table.version()).toBe(version);
    const [target] = await table.query().where(where).toArray();
    expect(target.big).toBe(1n);
    expect(target.vector.toArray()).toEqual(Float32Array.of(0.25, 0.5));
  });
});

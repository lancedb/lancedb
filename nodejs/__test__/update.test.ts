// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { type IntoSql, type Table, connect } from "../lancedb";
import {
  Binary,
  Bool,
  type DataType,
  Decimal,
  Field,
  FixedSizeBinary,
  FixedSizeList,
  Float32,
  Float64,
  Int32,
  Int64,
  LargeBinary,
  List,
  Schema,
  Struct,
  TimestampMicrosecond,
  Uint64,
  Utf8,
  vectorFromArray,
} from "../lancedb/arrow";

const exactNumbers = (_: string, value: unknown) =>
  typeof value === "bigint" ? `${value}n` : Object.is(value, -0) ? "-0" : value;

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

  it("round trips Uint64 values above the Int64 maximum", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int32()),
      new Field("hash", new Uint64()),
    ]);
    const hashes = [1n << 63n, (1n << 64n) - 1n];
    const rows = hashes.map((hash, id) => ({ id, hash }));
    const hashTable = await db.createTable(
      "hashes",
      [...rows, { id: 9, hash: 0n }],
      { schema },
    );

    for (const id of [0, 1]) {
      const [source] = await hashTable.query().where(`id = ${id}`).toArray();
      await hashTable.update({
        where: "id = 9",
        values: { hash: source.hash },
      });
      const [target] = await hashTable.query().where("id = 9").toArray();
      expect(target.hash).toBe(hashes[id]);
    }
  });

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

    for (const [big, error] of [
      [min - 1n, "must fit in a 64-bit integer"],
      [1n << 64n, "must fit in a 64-bit integer"],
      // Fits in a Uint64, but not in this Int64 column.
      [max + 1n, "Can't cast value 9223372036854775808 to type Int64"],
    ] as const) {
      await expect(
        table.update({ where, values: { vector: [0.75, -0.5], big } }),
      ).rejects.toThrow(error);
    }
    for (const coordinate of [NaN, Infinity, -Infinity]) {
      await expect(
        table.update({
          where,
          values: { big: 3, vector: Float32Array.of(1, coordinate) },
        }),
      ).rejects.toThrow("must contain only finite numbers");
    }
    for (const [vector, error] of [
      [[1n << 64n, 0n], "must fit in a 64-bit integer"],
      [[Float32Array.of(1, NaN)], "must contain only finite numbers"],
      [[Int16Array.of(1, 2)], "Unsupported value type: object"],
    ] as [IntoSql, string][]) {
      await expect(
        table.update({ where, values: { big: 3, vector } }),
      ).rejects.toThrow(error);
    }

    expect(await table.version()).toBe(version);
    const [target] = await table.query().where(where).toArray();
    expect(target.big).toBe(1n);
    expect(target.vector.toArray()).toEqual(Float32Array.of(0.25, 0.5));
  });

  describe("with the Arrow vectors that queries return", () => {
    const item = (type: DataType) => new Field("item", type, true);
    const fixed = (type: DataType) => new FixedSizeList(2, item(type));
    const list = (type: DataType) => new List(item(type));

    const columns: [string, DataType, unknown][] = [
      ["f32", fixed(new Float32()), [0.1, -0]],
      ["f32_null", fixed(new Float32()), [null, 2]],
      ["f32_nan", fixed(new Float32()), [NaN, -Infinity]],
      ["f64", fixed(new Float64()), [5e-324, 1.7976931348623157e308]],
      ["i32", list(new Int32()), [-(2 ** 31), null, 7]],
      ["i64", list(new Int64()), [-(1n << 63n), null, (1n << 63n) - 1n]],
      ["u64", list(new Uint64()), [1n, (1n << 64n) - 1n]],
      ["text", list(new Utf8()), ["O'Reilly", null, ""]],
      ["bool", list(new Bool()), [true, null, false]],
      ["binary", list(new Binary()), [Buffer.from([0, 255]), null]],
      [
        "nested_binary",
        list(list(new Binary())),
        [[Buffer.from([0, 255]), null], [null, Buffer.alloc(0)], null, []],
      ],
      [
        "nested_large_binary",
        list(list(new LargeBinary())),
        [[Buffer.from("ab"), null]],
      ],
      [
        "nested_fsb",
        list(list(new FixedSizeBinary(4))),
        [[Buffer.from("abcd"), null]],
      ],
      ["all_null", list(new Utf8()), [null, null]],
      ["empty", list(new Float32()), []],
      ["nested", list(list(new Int64())), [[1n, null], null, []]],
      ["multi", list(fixed(new Float32())), [[0.5, 1], null, [NaN, -0]]],
    ];

    it("writes every element back", async () => {
      const db = await connect(tmpDir.name);
      const schema = new Schema([
        new Field("id", new Int32()),
        ...columns.map(([name, type]) => new Field(name, type, true)),
      ]);
      const values = Object.fromEntries(
        columns.map(([name, , value]) => [name, value]),
      );
      const lists = await db.createTable(
        "lists",
        [{ id: 1 }, { id: 2, ...values }],
        { schema },
      );
      const [source] = await lists.query().where("id = 2").toArray();

      await lists.update({
        where: "id = 1",
        values: Object.fromEntries(
          columns.map(([name]) => [name, source[name]]),
        ),
      });

      const [target] = await lists.query().where("id = 1").toArray();
      const plain = (value: unknown): unknown =>
        value instanceof Uint8Array || typeof value !== "object" || !value
          ? value
          : Array.from(value as Iterable<unknown>, plain);
      for (const [name, , value] of columns) {
        expect([name, plain(target[name])]).toEqual([
          name,
          plain(source[name]),
        ]);
        expect(target[name]).toHaveLength((value as unknown[]).length);
      }
      expect(target.f32.get(1)).toBe(-0);
      expect(target.i64.get(2)).toBe((1n << 63n) - 1n);
    });

    const int64s = list(new Int64());
    const vectors = list(fixed(new Float32()));
    // Next to a float, these would be rounded to a double.
    const odd = (1n << 53n) + 1n;
    const max = (1n << 64n) - 1n;
    it.each<[string, DataType, IntoSql]>([
      ["bigints and -0", int64s, [odd, -0, null]],
      ["uint64s and -0", list(new Uint64()), [max, -0]],
      ["bigints and a large number", int64s, [odd, 2 ** 62]],
      ["decimals", list(new Decimal(1, 20)), [odd, 1.5, -0]],
      ["small decimals", list(new Decimal(9, 30)), [odd, 1e-7, -1.25e-7]],
      ["doubles", list(new Float64()), [odd, 1.5, -0, 1e-7, -1.25e-7, 5e-324]],
      ["Float32Arrays and bigints", list(int64s), [Float32Array.of(1), [odd]]],
      [
        "Arrow vectors",
        list(int64s),
        [vectorFromArray([odd], new Int64()), [-0], null],
      ],
      [
        "Arrow vectors of floats",
        list(list(new Uint64())),
        [[max, 1], vectorFromArray([2, -0], new Float64())],
      ],
      ["bigints", int64s, [-(1n << 63n), null, (1n << 63n) - 1n]],
      ["bigints and numbers", int64s, [1, (1n << 53n) + 1n]],
      ["uint64s", list(new Uint64()), [0n, (1n << 64n) - 1n]],
      ["nested bigints", list(int64s), [[1n], [], null, [2n, 3n]]],
      ["Float32Arrays", vectors, [Float32Array.of(0.1, -0), null, [1e20, 2]]],
    ])("updates a list of %s", async (_, type, value) => {
      const db = await connect(tmpDir.name);
      const schema = new Schema([new Field("id", new Int32()), item(type)]);
      const lists = await db.createTable(
        "elements",
        [{ id: 1 }, { id: 2, item: value }],
        { schema },
      );

      await lists.update({ where: "id = 1", values: { item: value } });

      const [updated, added] = await lists.query().toArray();
      expect([updated.id, added.id].sort()).toEqual([1, 2]);
      expect(JSON.stringify(updated.item, exactNumbers)).toBe(
        JSON.stringify(added.item, exactNumbers),
      );
    });

    it("rejects a fraction next to a bigint in an integer list", async () => {
      const db = await connect(tmpDir.name);
      const schema = new Schema([item(int64s)]);
      const lists = await db.createTable("fraction", [{ item: [1n] }], {
        schema,
      });
      const version = await lists.version();

      for (const value of [1.5, Number.NaN]) {
        await expect(
          lists.update({ values: { item: [odd, value] } }),
        ).rejects.toThrow("Int64");
      }
      expect(await lists.version()).toBe(version);
    });

    it("appends to the elements of a row that a query returned", async () => {
      const db = await connect(tmpDir.name);
      const schema = new Schema([
        new Field("tags", int64s),
        new Field("vectors", vectors),
      ]);
      const lists = await db.createTable(
        "appended",
        [{ tags: [1n], vectors: [[0.5, 1]] }],
        { schema },
      );
      const [row] = await lists.query().toArray();

      await lists.update({
        values: {
          tags: [...row.tags, 2n],
          vectors: [...row.vectors, Float32Array.of(2, 3)],
        },
      });

      const [target] = await lists.query().toArray();
      expect([...target.tags]).toEqual([1n, 2n]);
      expect([...target.vectors].map((vector) => [...vector])).toEqual([
        [0.5, 1],
        [2, 3],
      ]);
    });

    it("updates flat and nested binary list columns mixing bytes and null", async () => {
      const db = await connect(tmpDir.name);
      const schema = new Schema([
        new Field("id", new Int32(), false),
        new Field("flatBin", list(new Binary()), true),
        new Field("flatLarge", list(new LargeBinary()), true),
        new Field("flatFsb", list(new FixedSizeBinary(4)), true),
        new Field("flatText", list(new Utf8()), true),
        new Field("nestedBin", list(list(new Binary())), true),
        new Field("nestedLarge", list(list(new LargeBinary())), true),
        new Field("nestedFsb", list(list(new FixedSizeBinary(4))), true),
        new Field("nestedFixed", list(fixed(new FixedSizeBinary(4))), true),
      ]);
      const zeros = Buffer.from("0000");
      const binTable = await db.createTable(
        "binary_null_lists",
        [
          {
            id: 1,
            flatBin: [zeros],
            flatLarge: [zeros],
            flatFsb: [zeros],
            flatText: ["x"],
            nestedBin: [[zeros]],
            nestedLarge: [[zeros]],
            nestedFsb: [[zeros]],
            nestedFixed: [[zeros, zeros]],
          },
          {
            id: 2,
            flatBin: [zeros],
            flatLarge: [zeros],
            flatFsb: [zeros],
            flatText: ["y"],
            nestedBin: [[zeros]],
            nestedLarge: [[zeros]],
            nestedFsb: [[zeros]],
            nestedFixed: [[zeros, zeros]],
          },
        ],
        { schema },
      );

      const ab = Uint8Array.from([0x61, 0x62, 0x63, 0x64]).buffer;
      await binTable.update({
        where: "id = 1",
        values: {
          flatBin: [Buffer.from("abcd"), null],
          flatLarge: [Buffer.from("abcd"), null],
          flatFsb: [Buffer.from("abcd"), null],
          flatText: [Buffer.from("a"), null],
          nestedBin: [[Buffer.from("b"), null], [null, Buffer.alloc(0)], []],
          nestedLarge: [[null, new Uint8Array([0x62, 0x63])]],
          nestedFsb: [[ab, null]],
          nestedFixed: [[null, Buffer.from("abcd")]],
        },
      });

      const plain = (value: unknown): unknown =>
        value instanceof Uint8Array
          ? Array.from(value)
          : value && typeof value === "object"
            ? Array.from(value as Iterable<unknown>, plain)
            : value;
      const rows = (await binTable.query().toArray()).sort(
        (a, b) => a.id - b.id,
      );
      expect(plain(rows[0].flatBin)).toEqual([[0x61, 0x62, 0x63, 0x64], null]);
      expect(plain(rows[0].flatLarge)).toEqual([
        [0x61, 0x62, 0x63, 0x64],
        null,
      ]);
      expect(plain(rows[0].flatFsb)).toEqual([[0x61, 0x62, 0x63, 0x64], null]);
      expect(plain(rows[0].flatText)).toEqual(["a", null]);
      expect(plain(rows[0].nestedBin)).toEqual([
        [[0x62], null],
        [null, []],
        [],
      ]);
      expect(plain(rows[0].nestedLarge)).toEqual([[null, [0x62, 0x63]]]);
      expect(plain(rows[0].nestedFsb)).toEqual([
        [[0x61, 0x62, 0x63, 0x64], null],
      ]);
      expect(plain(rows[0].nestedFixed)).toEqual([
        [null, [0x61, 0x62, 0x63, 0x64]],
      ]);
      expect(plain(rows[1].flatText)).toEqual(["y"]);
    });

    it.each([
      ["timestamps", new TimestampMicrosecond(), [new Date(0)]],
      ["null timestamps", new TimestampMicrosecond(), [null]],
      ["no timestamps", new TimestampMicrosecond(), []],
      ["structs", new Struct([new Field("a", new Int32(), true)]), [{ a: 1 }]],
    ])("rejects a list of %s", async (_, type, items) => {
      const db = await connect(tmpDir.name);
      const schema = new Schema([
        new Field("id", new Int32()),
        new Field("items", list(type), true),
      ]);
      const lists = await db.createTable("lists", [{ id: 1, items }], {
        schema,
      });
      const version = await lists.version();
      const [row] = await lists.query().toArray();

      await expect(
        lists.update({ values: { id: 2, items: row.items } }),
      ).rejects.toThrow("Cannot update a column from an Arrow vector of");
      expect(await lists.version()).toBe(version);
    });
  });
});

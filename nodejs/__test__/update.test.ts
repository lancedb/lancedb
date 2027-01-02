// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as arrow from "apache-arrow";
import * as tmp from "tmp";
import { type IntoSql, type Table, connect } from "../lancedb";
import {
  Binary,
  Bool,
  type DataType,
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
  TimestampMillisecond,
  Uint64,
  Utf8,
} from "../lancedb/arrow";

import { latestArrow } from "./arrow_versions";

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

  describe("plain object struct values", () => {
    const edge = new Struct([
      new Field("src", new Utf8(), true),
      new Field("dst", new Utf8(), true),
    ]);
    const item = new Field("item", edge, true);
    const lists: DataType[] = [new List(item), new FixedSizeList(1, item)];
    if ("LargeList" in arrow) {
      lists.push(
        new latestArrow.LargeList(item as never) as unknown as DataType,
      );
    }

    it.each(lists)("checks struct keys before updating %s", async (type) => {
      const db = await connect(tmpDir.name);
      const edges = await db.createTable(
        "edges",
        [{ links: [{ src: "old", dst: "value" }] }],
        { schema: new Schema([new Field("links", type)]) },
      );
      const version = await edges.version();
      const read = async () =>
        (await edges.query().toArray())[0].links.get(0).toJSON();
      await expect(
        edges.update({ values: { links: [{ src: "S", label: "L" }] } }),
      ).rejects.toThrow("Unknown struct field 'label'");
      expect(await edges.version()).toBe(version);
      expect(await read()).toEqual({ src: "old", dst: "value" });

      await edges.update({ values: { links: [{ dst: "D", src: "S" }] } });
      expect(await read()).toEqual({ src: "S", dst: "D" });
    });

    describe("nested field paths", () => {
      const initial = {
        links: [{ src: "old", dst: "value" }],
        nested: { a: "old", b: "value" },
        "with.dot": { x: "old", y: "value" },
        "tick`.s": { x: "old", y: "value" },
        at: new Date(0),
      };
      let nested: Table;

      const readMeta = async () => {
        const [row] = await nested.query().toArray();
        return JSON.parse(JSON.stringify(row.meta));
      };

      beforeEach(async () => {
        const pair = (...names: string[]) =>
          new Struct(names.map((name) => new Field(name, new Utf8(), true)));
        const db = await connect(tmpDir.name);
        nested = await db.createTable("nested_paths", [{ meta: initial }], {
          schema: new Schema([
            new Field(
              "meta",
              new Struct([
                new Field("links", new FixedSizeList(1, item), true),
                new Field("nested", pair("a", "b"), true),
                new Field("with.dot", pair("x", "y"), true),
                new Field("tick`.s", pair("x", "y"), true),
                new Field("at", new TimestampMillisecond("UTC"), true),
              ]),
              true,
            ),
          ]),
        });
      });

      it.each<[string, IntoSql, string]>([
        ["meta.links", [{ src: "S", label: "L" }], "label"],
        ["`meta`.`links`", [{ src: "S", label: "L" }], "label"],
        ["`meta`", { links: [{ src: "S", label: "L" }] }, "label"],
        ["meta.nested", { a: "A", extra: "X" }, "extra"],
        ["meta.`with.dot`", { x: "X", bad: "Z" }, "bad"],
        ["meta.`tick``.s`", { x: "X", bad: "Z" }, "bad"],
      ])("rejects unknown struct keys in %s", async (path, value, key) => {
        const before = await readMeta();
        const version = await nested.version();
        for (const values of [{ [path]: value }, new Map([[path, value]])]) {
          await expect(nested.update({ values })).rejects.toThrow(
            `Unknown struct field '${key}'`,
          );
        }
        expect(await nested.version()).toBe(version);
        expect(await readMeta()).toEqual(before);
      });

      it.each<[string, string, IntoSql, unknown]>([
        [
          "meta.links",
          "links",
          [{ dst: "D", src: "S" }],
          [{ src: "S", dst: "D" }],
        ],
        ["`meta`.`links`", "links", [{ dst: "D" }], [{ src: null, dst: "D" }]],
        ["meta.nested", "nested", { b: "B" }, { a: null, b: "B" }],
        ["meta.`with.dot`", "with.dot", { y: "Y", x: "X" }, { x: "X", y: "Y" }],
        ["meta.`tick``.s`", "tick`.s", { y: "Y" }, { x: null, y: "Y" }],
      ])("updates only %s", async (path, name, value, expected) => {
        const before = await readMeta();
        await nested.update({ values: { [path]: value } });
        expect(await readMeta()).toEqual({ ...before, [name]: expected });
      });

      it("serializes extended dates with the nested field type", async () => {
        const at = new Date("+010000-01-01T00:00:00.000Z");
        await nested.update({ values: { "meta.at": at } });
        expect((await readMeta()).at).toBe(at.getTime());
      });

      it.each(["meta.missing", "meta.", "meta..nested", "meta.`nested"])(
        "rejects the unresolvable path %s",
        async (path) => {
          const version = await nested.version();
          await expect(
            nested.update({ values: { [path]: { a: "A" } } }),
          ).rejects.toThrow("does not exist");
          expect(await nested.version()).toBe(version);
        },
      );
    });

    it("updates struct columns with plain objects, nested structs, and lists of structs", async () => {
      const db = await connect(tmpDir.name);
      const itemStruct = new Struct([
        new Field("k", new Utf8(), true),
        new Field("v", new Int32(), true),
      ]);
      const schema = new Schema([
        new Field("id", new Int32(), false),
        new Field(
          "meta",
          new Struct([
            new Field("x", new Int32(), true),
            new Field("y", new Utf8(), true),
            new Field("d", new TimestampMillisecond("UTC"), true),
            new Field(
              "nested",
              new Struct([new Field("q", new Float64(), true)]),
              true,
            ),
            new Field(
              "tags",
              new List(new Field("item", new Utf8(), true)),
              true,
            ),
          ]),
          true,
        ),
        new Field("items", new List(new Field("item", itemStruct, true)), true),
      ]);
      const structTable = await db.createTable(
        "structs",
        [
          {
            id: 1,
            meta: {
              x: 1,
              y: "a",
              d: new Date(0),
              nested: { q: 0 },
              tags: ["init"],
            },
            items: [{ k: "a", v: 1 }],
          },
        ],
        { schema },
      );

      await structTable.update({
        where: "id = 1",
        values: {
          meta: {
            y: "it's",
            x: 9,
            d: new Date("+010000-01-01T00:00:00.000Z"),
            nested: { q: Number.NaN },
            tags: ["z"],
          },
          items: [
            { k: "b", v: 2 },
            { k: "c", v: undefined },
          ],
        },
      });

      const [updated] = await structTable.query().where("id = 1").toArray();
      const meta = updated.meta.toJSON();
      expect(meta.x).toBe(9);
      expect(meta.y).toBe("it's");
      expect(meta.d).toBe(new Date("+010000-01-01T00:00:00.000Z").getTime());
      expect(Number.isNaN(meta.nested.toJSON().q)).toBe(true);
      expect(Array.from(meta.tags)).toEqual(["z"]);
      expect(
        Array.from(updated.items, (item: { toJSON(): unknown }) =>
          item.toJSON(),
        ),
      ).toEqual([
        { k: "b", v: 2 },
        { k: "c", v: null },
      ]);

      // Omitted subfields become null, matching Python behavior.
      await structTable.update({
        where: "id = 1",
        values: { meta: { x: 42 } },
      });
      const [partial] = await structTable.query().where("id = 1").toArray();
      expect(partial.meta.toJSON()).toEqual({
        x: 42,
        y: null,
        d: null,
        nested: null,
        tags: null,
      });

      // Lists of structs with omitted or reordered keys unify to a common struct type.
      await structTable.update({
        where: "id = 1",
        values: {
          items: [{ k: "b", v: 2 }, { k: "c" }, { v: 4, k: "d" }],
        },
      });
      const [unified] = await structTable.query().where("id = 1").toArray();
      expect(
        Array.from(unified.items, (item: { toJSON(): unknown }) =>
          item.toJSON(),
        ),
      ).toEqual([
        { k: "b", v: 2 },
        { k: "c", v: null },
        { k: "d", v: 4 },
      ]);

      // Nested structs and nested lists of structs unify keys recursively.
      const nestedStructSchema = new Schema([
        new Field("id", new Int32(), false),
        new Field(
          "nestedStructs",
          new List(
            new Field(
              "item",
              new Struct([
                new Field(
                  "a",
                  new Struct([
                    new Field("x", new Int32(), true),
                    new Field("y", new Int32(), true),
                  ]),
                  true,
                ),
              ]),
              true,
            ),
          ),
          true,
        ),
        new Field(
          "nestedLists",
          new List(
            new Field(
              "item",
              new List(new Field("item", itemStruct, true)),
              true,
            ),
          ),
          true,
        ),
      ]);
      const nestedTable = await db.createTable(
        "nested_structs",
        [
          {
            id: 1,
            nestedStructs: [{ a: { x: 0, y: 0 } }],
            nestedLists: [[{ k: "init", v: 0 }]],
          },
        ],
        { schema: nestedStructSchema },
      );

      await nestedTable.update({
        where: "id = 1",
        values: {
          nestedStructs: [{ a: { x: 1 } }, { a: { x: 1, y: 2 } }],
          nestedLists: [[{ k: "a" }], [{ k: "b", v: 1 }]],
        },
      });

      const [nestedUpdated] = await nestedTable
        .query()
        .where("id = 1")
        .toArray();
      expect(
        Array.from(
          nestedUpdated.nestedStructs,
          (item: { toJSON(): { a: { toJSON(): unknown } } }) => ({
            a: item.toJSON().a.toJSON(),
          }),
        ),
      ).toEqual([{ a: { x: 1, y: null } }, { a: { x: 1, y: 2 } }]);
      expect(
        Array.from(
          nestedUpdated.nestedLists,
          (inner: Iterable<{ toJSON(): unknown }>) =>
            Array.from(inner, (item) => item.toJSON()),
        ),
      ).toEqual([[{ k: "a", v: null }], [{ k: "b", v: 1 }]]);

      const extendedTs = new Date("+010000-01-01T00:00:00.000Z");
      const isoTs = "2024-01-01T00:00:00.000Z";
      const temporalStructSchema = new Schema([
        new Field("id", new Int32(), false),
        new Field(
          "events",
          new List(
            new Field(
              "item",
              new Struct([
                new Field("ts", new TimestampMillisecond("UTC"), true),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);
      const temporalTable = await db.createTable(
        "update_struct_temporal_list",
        [{ id: 1, events: [{ ts: new Date("2020-01-01T00:00:00.000Z") }] }],
        { schema: temporalStructSchema },
      );
      await temporalTable.update({
        where: "id = 1",
        values: {
          events: [{ ts: extendedTs }, { ts: isoTs }],
        },
      });
      const [temporalUpdated] = await temporalTable
        .query()
        .where("id = 1")
        .toArray();
      expect(
        Array.from(
          temporalUpdated.events,
          (item: { toJSON(): { ts: number } }) => item.toJSON().ts,
        ),
      ).toEqual([extendedTs.getTime(), new Date(isoTs).getTime()]);
    });
  });
});

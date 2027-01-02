// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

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
  LargeList,
  List,
  Schema,
  Struct,
  TimestampMicrosecond,
  Uint64,
  Utf8,
} from "../lancedb/arrow";
import {
  LanceSchema,
  TextEmbeddingFunction,
  getRegistry,
  register,
} from "../lancedb/embedding";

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
});

// The Rust SDK stores one definition per column. An embedding without a
// destination column writes to `<source column>_embedding`.
const DEFAULT_VECTOR_COLUMN = "title_embedding";
const RUST_COLUMN_DEFINITIONS = `[
  {"kind": "Physical"},
  {"kind": "Physical"},
  {"kind": {"Embedding": {
    "source_column": "title", "dest_column": "vector", "embedding_name": "animals"
  }}},
  {"kind": {"Embedding": {
    "source_column": "title", "dest_column": null, "embedding_name": "animals"
  }}}
]`;
const NESTED_DEFINITIONS = `[
  {"kind": "Physical"},
  {"kind": {"Embedding": {
    "source_column": "info", "dest_column": "vector", "embedding_name": "animals"
  }}}
]`;
const HYBRID_DEFINITIONS = `[
  {"kind": "Physical"},
  {"kind": {"Embedding": {
    "source_column": "title", "dest_column": "vector", "embedding_name": "animals"
  }}}
]`;
const BACKTICK_DEFINITIONS = `[
  {"kind": "Physical"},
  {"kind": "Physical"},
  {"kind": {"Embedding": {
    "source_column": "title", "dest_column": "\`vector\`", "embedding_name": "animals"
  }}}
]`;

describe("update of an embedding source column", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    getRegistry().reset();
    tmpDir.removeCallback();
  });

  async function createArticles() {
    @register("animals")
    class AnimalEmbedding extends TextEmbeddingFunction {
      ndims() {
        return 2;
      }
      embeddingDataType() {
        return new Float32();
      }
      async generateEmbeddings(texts: string[]) {
        return texts.map((text) => (text.includes("cat") ? [1, 0] : [0, 1]));
      }
    }
    const animals = new AnimalEmbedding();
    const db = await connect(tmpDir.name);
    return await db.createTable(
      "articles",
      [
        { id: 1, title: "a cat", views: 0 },
        { id: 2, title: "a dog", views: 0 },
      ],
      {
        schema: LanceSchema({
          id: new Int32(),
          title: animals.sourceField(),
          views: new Int32(),
          vector: animals.vectorField(),
        }),
      },
    );
  }

  async function createRustArticles() {
    const vectorType = new FixedSizeList(2, new Field("item", new Float32()));
    const db = await connect(tmpDir.name);
    return await db.createTable(
      "rust_articles",
      [
        {
          id: 1,
          title: "a cat",
          vector: [1, 0],
          [DEFAULT_VECTOR_COLUMN]: [1, 0],
        },
      ],
      {
        schema: new Schema(
          [
            new Field("id", new Int32()),
            new Field("title", new Utf8()),
            new Field("vector", vectorType),
            new Field(DEFAULT_VECTOR_COLUMN, vectorType),
          ],
          new Map([["lancedb::column_definitions", RUST_COLUMN_DEFINITIONS]]),
        ),
      },
    );
  }

  async function readArticles(table: Table) {
    const rows = await table.query().toArray();
    return rows
      .map((row) => ({
        id: row.id,
        title: row.title,
        vector: Array.from(row.vector),
      }))
      .sort((a, b) => a.id - b.id);
  }

  it.each<[string, (table: Table) => Promise<unknown>]>([
    [
      "values",
      (table) => table.update({ where: "id = 1", values: { title: "a dog" } }),
    ],
    [
      "a Map of values",
      (table) =>
        table.update({
          where: "id = 1",
          values: new Map([["title", "a dog"]]),
        }),
    ],
    [
      "valuesSql",
      (table) =>
        table.update({ where: "id = 1", valuesSql: { title: "'a dog'" } }),
    ],
    [
      "SQL updates",
      (table) => table.update({ title: "'a dog'" }, { where: "id = 1" }),
    ],
    [
      "a quoted column name",
      (table) =>
        table.update({ where: "id = 1", values: { "`title`": "a dog" } }),
    ],
  ])("rejects %s without the vector column", async (_input, update) => {
    const table = await createArticles();
    const version = await table.version();

    await expect(update(table)).rejects.toThrow(
      'Updating embedding source column "title" requires updating vector column "vector" in the same call',
    );

    expect(await table.version()).toBe(version);
    expect(await readArticles(table)).toEqual([
      { id: 1, title: "a cat", vector: [1, 0] },
      { id: 2, title: "a dog", vector: [0, 1] },
    ]);
  });

  it.each([
    [{ title: "a dog", vector: [0, 1] }, "a dog", [0, 1]],
    [{ "`title`": "a dog", "`vector`": [0, 1] }, "a dog", [0, 1]],
    [{ vector: [0.5, 0.5] }, "a cat", [0.5, 0.5]],
    [{ views: 7 }, "a cat", [1, 0]],
  ])("accepts %j", async (values, title, vector) => {
    const table = await createArticles();

    await table.update({ where: "id = 1", values });

    expect(await readArticles(table)).toEqual([
      { id: 1, title, vector },
      { id: 2, title: "a dog", vector: [0, 1] },
    ]);
  });

  it.each(["info.title", "`info`.`title`"])(
    "rejects a change of the nested source field %s",
    async (path) => {
      const db = await connect(tmpDir.name);
      const infoType = new Struct([new Field("title", new Utf8())]);
      const vectorType = new FixedSizeList(2, new Field("item", new Float32()));
      const table = await db.createTable(
        "nested",
        [{ info: { title: "a cat" }, vector: [1, 0] }],
        {
          schema: new Schema(
            [new Field("info", infoType), new Field("vector", vectorType)],
            new Map([["lancedb::column_definitions", NESTED_DEFINITIONS]]),
          ),
        },
      );

      const update = table.update({ values: { [path]: "a dog" } });

      await expect(update).rejects.toThrow('embedding source column "info"');
      const [row] = await table.query().toArray();
      expect(row.info.title).toBe("a cat");
    },
  );

  it("rejects a change of only one field of the vector column", async () => {
    const vectorType = new FixedSizeList(2, new Field("item", new Float32()));
    const hybridType = new Struct([
      new Field("dense", vectorType),
      new Field("model", new Utf8()),
    ]);
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "hybrid",
      [{ title: "a cat", vector: { dense: [1, 0], model: "v1" } }],
      {
        schema: new Schema(
          [new Field("title", new Utf8()), new Field("vector", hybridType)],
          new Map([["lancedb::column_definitions", HYBRID_DEFINITIONS]]),
        ),
      },
    );

    const update = table.update({
      values: { title: "a dog", "vector.model": "v2" },
    });

    await expect(update).rejects.toThrow('vector column "vector"');
    const [row] = await table.query().toArray();
    expect(row.title).toBe("a cat");
  });

  it("uses the options from the time of the call", async () => {
    const table = await createArticles();
    const options: { where?: string; values: { views: number } } = {
      where: "id = 1",
      values: { views: 7 },
    };

    const update = table.update(options);
    options.where = undefined;
    options.values.views = 9;
    await update;

    const rows = await table.query().select(["id", "views"]).toArray();
    expect(new Map(rows.map(({ id, views }) => [id, views]))).toEqual(
      new Map([
        [1, 7],
        [2, 0],
      ]),
    );
  });

  it("tells a quoted name from a column name with backticks", async () => {
    const vectorType = new FixedSizeList(2, new Field("item", new Float32()));
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "backticks",
      [{ title: "a cat", vector: [1, 0], "`vector`": [1, 0] }],
      {
        schema: new Schema(
          [
            new Field("title", new Utf8()),
            new Field("vector", vectorType),
            new Field("`vector`", vectorType),
          ],
          new Map([["lancedb::column_definitions", BACKTICK_DEFINITIONS]]),
        ),
      },
    );

    const update = table.update({
      values: { title: "a dog", "`vector`": [0, 1] },
    });

    await expect(update).rejects.toThrow('vector column "`vector`"');
  });

  it("accepts empty embedding metadata of an old Python table", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("notes", [{ title: "a cat" }], {
      schema: new Schema(
        [new Field("title", new Utf8())],
        new Map([["embedding_functions", "{}"]]),
      ),
    });

    await table.update({ values: { title: "a dog" } });

    const rows = await table.query().toArray();
    expect(rows.map(({ title }) => title)).toEqual(["a dog"]);
  });

  it("updates a table with a column type that apache-arrow does not know", async () => {
    const db = await connect(tmpDir.name);
    const tags = new LargeList(new Field("item", new Int32()));
    await db.createTable("tagged", [{ id: 1, tags: [1] }], {
      schema: new Schema([
        new Field("id", new Int32()),
        new Field("tags", tags),
      ]),
    });
    jest.resetModules();
    jest.doMock("apache-arrow", () => jest.requireActual("apache-arrow-15"));
    const { connect: connectWithArrow15 } =
      require("../lancedb") as typeof import("../lancedb");
    jest.dontMock("apache-arrow");
    jest.resetModules();
    const oldDb = await connectWithArrow15(tmpDir.name);
    const table = await oldDb.openTable("tagged");

    await table.update({ values: { id: 2 } });

    expect(await table.countRows("id = 2")).toBe(1);
  });

  it("requires every vector column of a table created in Rust", async () => {
    const table = await createRustArticles();
    const title = "a dog";
    const vector = [0, 1];

    await expect(
      table.update({ values: { title, [DEFAULT_VECTOR_COLUMN]: vector } }),
    ).rejects.toThrow('vector column "vector"');
    await expect(table.update({ values: { title, vector } })).rejects.toThrow(
      `vector column "${DEFAULT_VECTOR_COLUMN}"`,
    );
    await table.update({
      values: { title, vector, [DEFAULT_VECTOR_COLUMN]: vector },
    });

    expect(await readArticles(table)).toEqual([{ id: 1, title, vector }]);
  });
});

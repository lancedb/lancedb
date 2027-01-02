// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  Binary,
  Data,
  Decimal,
  Dictionary,
  Field,
  FixedSizeList,
  Float32,
  Int32,
  Int64,
  List,
  Schema,
  Struct,
  Table,
  Utf8,
  Vector,
  makeData,
  tableFromArrays,
  tableFromIPC,
  tableToIPC,
  vectorFromArray,
} from "apache-arrow";
import * as tmp from "tmp";
import { type Connection, connect } from "../lancedb";
import {
  convertDeclaredExtensions,
  makeArrowTable,
  makeJsonField,
} from "../lancedb/arrow";
import { blob } from "../lancedb/blob";
import { TextEmbeddingFunction } from "../lancedb/embedding";

describe("createTable with an Arrow table and a schema", () => {
  let tmpDir: tmp.DirResult;
  let db: Connection;
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(tmpDir.name);
  });
  afterEach(() => tmpDir.removeCallback());

  it("stores blob and JSON columns as the schema declares them", async () => {
    const schema = new Schema([
      new Field("id", new Int32()),
      blob("raw"),
      makeJsonField("payload"),
      makeJsonField("text"),
    ]);
    const data = new Table({
      id: vectorFromArray([1, 2], new Int32()),
      raw: vectorFromArray([Buffer.from("hello"), null], new Binary()),
      // The strings of tableFromArrays are dictionaries.
      payload: tableFromArrays({ payload: ['{"k":1}', '{"k":2}'] }).getChild(
        "payload",
      )!,
      text: vectorFromArray(["[1]", null], new Utf8()),
    });

    const table = await db.createTable("extensions", data, { schema });

    const [file, missing] = await table.takeBlobFiles("raw", [0, 1]);
    expect(Buffer.from(await file!.read()).toString()).toBe("hello");
    expect(missing).toBeNull();
    const rows = await table
      .query()
      .select(["id", "payload", "text"])
      .toArray({ parseJson: true });
    expect(rows.map((row) => ({ ...row }))).toEqual([
      { id: 1, payload: { k: 1 }, text: [1] },
      { id: 2, payload: { k: 2 }, text: null },
    ]);
  });

  it("converts nested fields and leaves the fields next to them alone", async () => {
    const large = 2n ** 60n + 1n;
    const plain = new Struct([
      new Field("note", new Utf8(), true),
      new Field("size", new Int64(), true),
      new Field("price", new Decimal(2, 10, 128), true),
      new Field("thumb", new Binary(), true),
      new Field("meta", new Utf8(), true),
    ]);
    const data = makeArrowTable(
      [
        {
          info: {
            note: "a",
            size: large,
            price: "1.25",
            thumb: Buffer.from("small"),
            meta: '{"m":1}',
          },
        },
        { info: null },
      ],
      { schema: new Schema([new Field("info", plain, true)]) },
    );
    // Another order, other types and a field that the data does not have.
    const declared = new Struct([
      makeJsonField("meta"),
      blob("thumb"),
      new Field("added", new Utf8(), true),
      new Field("size", new Int32(), true),
      new Field("price", new Decimal(4, 10, 128), true),
    ]);

    const table = await db.createTable("nested", data, {
      schema: new Schema([new Field("info", declared, true)]),
    });

    const stored = (await table.schema()).fields[0].type as Struct;
    expect(stored.children.map(({ name }) => name)).toEqual(
      plain.children.map(({ name }) => name),
    );
    expect(
      stored.children.slice(0, 3).map(({ type }) => type.toString()),
    ).toEqual(plain.children.slice(0, 3).map(({ type }) => type.toString()));
    const [thumb] = await table.takeBlobFiles("info.thumb", [0]);
    expect(Buffer.from(await thumb!.read()).toString()).toBe("small");
    const [first, second] = await table.query().toArray();
    expect(first.info.size).toBe(large);
    expect(first.info.price.toString()).toBe("125");
    expect(second.info).toBeNull();
  });

  it("ignores text below a null struct or list", async () => {
    // A null row can have any text in its children.
    const text = vectorFromArray(["no JSON", '{"a":1}', "{"], new Utf8());
    const nulls = { nullCount: 2, nullBitmap: new Uint8Array(8).fill(0b010) };
    const nest = (item: Field) => {
      const struct = new Struct([item]);
      const list = new List(item);
      const structs = new List(new Field("item", struct, true));
      return [struct, list, structs].map(
        (type, i) => new Field(`c${i}`, type, true),
      );
    };
    const source = nest(new Field("json", new Utf8(), false));
    const [struct, list, structs] = source.map(({ type }) => type);
    const valueOffsets = Int32Array.of(0, 1, 2, 3);
    const children = [text.data[0]];
    const columns: Data[] = [
      makeData({ type: struct as Struct, length: 3, ...nulls, children }),
      makeData({
        type: list as List,
        length: 3,
        ...nulls,
        valueOffsets,
        child: text.data[0],
      }),
      makeData({
        type: structs as List,
        length: 3,
        ...nulls,
        valueOffsets,
        child: makeData({
          type: structs.children[0].type as Struct,
          length: 3,
          nullCount: 0,
          children,
        }),
      }),
    ];
    const data = new Table(
      new Schema(source),
      Object.fromEntries(columns.map((c, i) => [`c${i}`, new Vector([c])])),
    );

    const table = await db.createTable("hidden", data, {
      schema: new Schema(nest(makeJsonField("json", false))),
    });

    const rows = (await table.query().toArrow()).toArray();
    const values = rows.map(({ c0, c1, c2 }) => [
      c0?.json,
      c1?.get(0),
      c2?.get(0).json,
    ]);
    expect(values).toEqual([
      [undefined, undefined, undefined],
      ['{"a":1}', '{"a":1}', '{"a":1}'],
      [undefined, undefined, undefined],
    ]);
  });

  it("converts a blob column of a table without rows", async () => {
    const data = new Table(new Schema([new Field("raw", new Binary(), true)]));

    const table = await db.createTable("empty", data, {
      schema: new Schema([blob("raw")]),
    });

    await table.add([{ raw: Buffer.from("hello") }]);
    const [file] = await table.takeBlobFiles("raw", [0]);
    expect(Buffer.from(await file!.read()).toString()).toBe("hello");
  });

  it("converts lists that are all empty", async () => {
    const data = new Table({
      raw: vectorFromArray(
        [[], null],
        new List(new Field("item", new Binary(), true)),
      ),
      json: vectorFromArray(
        [null, []],
        new List(new Field("item", new Utf8(), true)),
      ),
    });
    const schema = new Schema([
      new Field("raw", new List(blob("item")), true),
      new Field("json", new List(makeJsonField("item")), true),
    ]);

    const items = convertDeclaredExtensions(data, schema).schema.fields.map(
      ({ type }) => type.children[0].metadata.get("ARROW:extension:name"),
    );
    expect(items).toEqual(["lance.blob.v2", "arrow.json"]);
    const table = await db.createTable("empty_lists", data, { schema });

    const rows = (await table.query().toArrow()).toArray();
    expect(rows.map(({ raw, json }) => [raw?.length, json?.length])).toEqual([
      [0, undefined],
      [undefined, 0],
    ]);
    await table.add([{ raw: [Buffer.from("a")], json: ["1"] }]);
    expect(await table.countRows()).toBe(3);
  });

  it("finds nulls in the values of a dictionary", async () => {
    const type = new Dictionary(new Utf8(), new Int32());
    const dictionary = vectorFromArray(["[1]", null], new Utf8());
    const keys = new Int32Array([0, 1]);
    const data = new Table({
      json: new Vector([
        makeData({ type, length: 2, nullCount: 0, data: keys, dictionary }),
      ]),
    });

    const table = await db.createTable("dictionary", data, {
      schema: new Schema([makeJsonField("json", false)]),
    });

    const rows = await table.query().toArray({ parseJson: true });
    expect(rows.map(({ json }) => json)).toEqual([[1], null]);
  });

  it("converts columns next to an embedding function", async () => {
    class Length extends TextEmbeddingFunction {
      ndims() {
        return 1;
      }
      async generateEmbeddings(texts: string[]) {
        return texts.map((text) => [text.length]);
      }
    }
    const item = new Field("item", new Float32(), true);
    const data = new Table({
      text: vectorFromArray(["abc"], new Utf8()),
      raw: vectorFromArray([Buffer.from("hello")], new Binary()),
    });

    const table = await db.createTable("embedding", data, {
      schema: new Schema([
        new Field("text", new Utf8(), true),
        blob("raw"),
        new Field("vector", new FixedSizeList(1, item), true),
      ]),
      embeddingFunction: { function: new Length(), sourceColumn: "text" },
    });

    const [file] = await table.takeBlobFiles("raw", [0]);
    expect(Buffer.from(await file!.read()).toString()).toBe("hello");
    const [row] = await table.query().select(["vector"]).toArray();
    expect([...row.vector]).toEqual([3]);
  });

  it("converts every batch, also of a slice", () => {
    const part = (...ids: number[]) =>
      new Table({
        id: vectorFromArray(ids, new Int32()),
        items: vectorFromArray(
          ids.map((id) => [Buffer.from([id]), null]),
          new List(new Field("item", new Binary(), true)),
        ),
      });
    const data = part(1, 2, 3).concat(part(4, 5), part(6)).slice(1, 5);
    const schema = new Schema([
      new Field("items", new List(blob("item")), true),
    ]);

    const result = tableFromIPC(
      tableToIPC(convertDeclaredExtensions(data, schema), "file"),
    );

    expect(result.schema.names).toEqual(["id", "items"]);
    expect(
      result
        .toArray()
        .map(({ id, items }) => [
          id,
          [...items].map((item) => item && [...item.data]),
        ]),
    ).toEqual([2, 3, 4, 5].map((id) => [id, [[id], null]]));
  });

  it("writes an empty list of lists after a slice", () => {
    const lists = [[[Buffer.from("a")]], []];
    const inner = new List(new Field("item", new Binary(), true));
    const data = new Table({
      raw: vectorFromArray(lists, new List(new Field("item", inner, true))),
    }).slice(1);
    const nested = new Field("item", new List(blob("item")), true);
    const schema = new Schema([new Field("raw", new List(nested), true)]);

    const converted = convertDeclaredExtensions(data, schema);

    const raw = tableFromIPC(tableToIPC(converted)).getChild("raw")!;
    const [item] = raw.type.children[0].type.children;
    expect(item.metadata.get("ARROW:extension:name")).toBe("lance.blob.v2");
    expect(raw.length).toBe(1);
    expect(raw.get(0).length).toBe(0);
  });

  it("returns a table without such columns as it is", () => {
    const data = new Table({
      raw: vectorFromArray([1], new Int32()),
      json: vectorFromArray([Buffer.from("1")], new Binary()),
      done: makeArrowTable([{ done: "1" }], {
        schema: new Schema([makeJsonField("done")]),
      }).getChild("done")!,
    });
    const schema = new Schema([blob("raw"), makeJsonField("json")]);

    expect(convertDeclaredExtensions(data, schema)).toBe(data);
  });
});

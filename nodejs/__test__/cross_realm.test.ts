// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as vm from "node:vm";
import {
  DateDay,
  Field,
  Int32,
  Int64,
  List,
  Map_,
  Schema,
  Struct,
  TimestampMillisecond,
  Utf8,
} from "apache-arrow";
import { blob, connect, makeArrowTable } from "../lancedb";

describe("cross-realm Date and Map support", () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "lancedb-cross-realm-"));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it("infers schema and writes cross-realm Date values for Timestamp and DateDay columns", () => {
    const crossRealmDate = vm.runInNewContext(
      "new Date('2025-01-02T00:00:00.000Z')",
    ) as Date;
    expect(crossRealmDate instanceof Date).toBe(false);

    // Schema inference
    const inferred = makeArrowTable([{ ts: crossRealmDate }]);
    expect(inferred.schema.fields[0].type).toBeInstanceOf(TimestampMillisecond);
    expect(inferred.getChild("ts")?.get(0)).toBe(crossRealmDate.getTime());

    // Explicit DateDay schema
    const dateSchema = new Schema([new Field("d", new DateDay(), true)]);
    const dateTable = makeArrowTable([{ d: crossRealmDate }], {
      schema: dateSchema,
    });
    expect(dateTable.getChild("d")?.get(0)).toBe(crossRealmDate.getTime());

    // Invalid cross-realm Date still triggers timestamp safety validation
    const invalidCrossRealmDate = vm.runInNewContext(
      "new Date('invalid')",
    ) as Date;
    expect(() =>
      makeArrowTable([{ ts: invalidCrossRealmDate }], {
        schema: new Schema([new Field("ts", new TimestampMillisecond(), true)]),
      }),
    ).toThrow("Cannot store an Invalid Date in a timestamp column");
    expect(() =>
      makeArrowTable([{ d: invalidCrossRealmDate }], {
        schema: dateSchema,
      }),
    ).toThrow("Cannot store an Invalid Date in a date column");
  });

  it("preserves cross-realm Map entries in Arrow Map columns, query.select, and table.update", async () => {
    const mapInt32Schema = new Schema([
      new Field(
        "m",
        new Map_(
          new Field(
            "entries",
            new Struct<{ key: Utf8; value: Int32 }>([
              new Field("key", new Utf8(), false),
              new Field("value", new Int32(), true),
            ]),
            false,
          ),
        ),
        true,
      ),
    ]);
    const crossRealmInt32Map = vm.runInNewContext(
      "new Map([['a', 1], ['b', 2]])",
    ) as Map<string, number>;
    expect(crossRealmInt32Map instanceof Map).toBe(false);

    const arrowInt32 = makeArrowTable([{ m: crossRealmInt32Map }], {
      schema: mapInt32Schema,
    });
    expect(arrowInt32.getChild("m")?.get(0)?.toJSON()).toEqual({ a: 1, b: 2 });

    const mapInt64Schema = new Schema([
      new Field(
        "m",
        new Map_(
          new Field(
            "entries",
            new Struct<{ key: Utf8; value: Int64 }>([
              new Field("key", new Utf8(), false),
              new Field("value", new Int64(), true),
            ]),
            false,
          ),
        ),
        true,
      ),
    ]);
    const crossRealmInt64Map = vm.runInNewContext(
      "new Map([['k', 42]])",
    ) as Map<string, number>;
    const arrowInt64 = makeArrowTable([{ m: crossRealmInt64Map }], {
      schema: mapInt64Schema,
    });
    expect(arrowInt64.getChild("m")?.get(0)?.toJSON()).toEqual({ k: 42n });

    // QueryBase.select and LocalTable.update with cross-realm Maps
    const db = await connect(tmpDir);
    const table = await db.createTable("items", [
      { id: 1, value: 10 },
      { id: 2, value: 20 },
    ]);

    const selectMap = vm.runInNewContext(
      "new Map([['aliased_id', 'id']])",
    ) as Map<string, string>;
    const selected = await table.query().select(selectMap).toArray();
    expect(selected.map((row) => row.aliased_id).sort()).toEqual([1, 2]);

    const updateValuesMap = vm.runInNewContext("new Map([['value', 99]])") as
      | Map<string, number>
      | Record<string, number>;
    await table.update({ where: "id = 1", values: updateValuesMap });

    const updateSqlMap = vm.runInNewContext(
      "new Map([['value', 'value + 5']])",
    ) as Map<string, string>;
    await table.update(updateSqlMap, { where: "id = 2" });

    const updated = await table.query().toArray();
    updated.sort((a, b) => a.id - b.id);
    expect(updated.map((r) => ({ id: r.id, value: r.value }))).toEqual([
      { id: 1, value: 99 },
      { id: 2, value: 25 },
    ]);
  });

  it("preserves cross-realm Map values used for Struct columns, including inside lists and maps", async () => {
    const structType = new Struct<{ name: Utf8 }>([
      new Field("name", new Utf8(), true),
    ]);
    const listStructSchema = new Schema([
      new Field("item", structType, true),
      new Field("items", new List(new Field("item", structType, true)), true),
      new Field(
        "byKey",
        new Map_(
          new Field(
            "entries",
            new Struct<{ key: Utf8; value: typeof structType }>([
              new Field("key", new Utf8(), false),
              new Field("value", structType, true),
            ]),
            false,
          ),
        ),
        true,
      ),
    ]);

    const topStruct = vm.runInNewContext(
      "new Map([['name', 'top-level']])",
    ) as Map<string, string>;
    const listStruct = vm.runInNewContext(
      "new Map([['name', 'preserve-me']])",
    ) as Map<string, string>;
    const mapOfStruct = vm.runInNewContext(
      "new Map([['k', new Map([['name', 'nested-in-map']])]])",
    ) as Map<string, Map<string, string>>;

    const tableData = makeArrowTable(
      [{ item: topStruct, items: [listStruct], byKey: mapOfStruct }],
      { schema: listStructSchema },
    );
    const rows = tableData.toArray();
    expect(rows[0].item.name).toBe("top-level");
    expect(rows[0].items.get(0).name).toBe("preserve-me");
    expect(rows[0].byKey.k.name).toBe("nested-in-map");

    // End-to-end persistence check via createTable + query
    const db = await connect(tmpDir);
    const persisted = await db.createTable(
      "struct_maps",
      [{ item: topStruct, items: [listStruct], byKey: mapOfStruct }],
      { schema: listStructSchema },
    );
    const fetched = await persisted.query().toArray();
    expect(fetched[0].item.name).toBe("top-level");
    expect(fetched[0].items.get(0).name).toBe("preserve-me");
    expect(fetched[0].byKey.k.name).toBe("nested-in-map");
  });

  it("validates unknown fields, preserves sibling struct fields, and normalizes positional structs for cross-realm Maps", () => {
    // Unknown direct field on a Map used as a struct
    const singleFieldSchema = new Schema([
      new Field(
        "item",
        new Struct<{ name: Utf8 }>([new Field("name", new Utf8(), true)]),
        true,
      ),
    ]);
    const mapWithExtra = vm.runInNewContext(
      "new Map([['name', 'kept'], ['extra', 'lost']])",
    ) as Map<string, string>;
    expect(() =>
      makeArrowTable([{ item: mapWithExtra }], { schema: singleFieldSchema }),
    ).toThrow("Found field not in schema: item.extra");

    // Unknown field in a collection beneath a Map used as a struct
    const childStruct = new Struct<{ name: Utf8 }>([
      new Field("name", new Utf8(), true),
    ]);
    const nestedCollectionSchema = new Schema([
      new Field(
        "item",
        new Struct<{ children: List<typeof childStruct> }>([
          new Field(
            "children",
            new List(new Field("item", childStruct, true)),
            true,
          ),
        ]),
        true,
      ),
    ]);
    const mapWithBadChild = vm.runInNewContext(
      "new Map([['children', [{ name: 'kept', extra: 'lost' }]]])",
    ) as Map<string, unknown>;
    expect(() =>
      makeArrowTable([{ item: mapWithBadChild }], {
        schema: nestedCollectionSchema,
      }),
    ).toThrow("Found field not in schema: item.children[0].extra");

    // Declared struct field supplied only via a cross-realm Map in a later row
    const twoFieldStruct = new Struct<{ a: Utf8; b: Utf8 }>([
      new Field("a", new Utf8(), true),
      new Field("b", new Utf8(), true),
    ]);
    const twoFieldSchema = new Schema([
      new Field("item", twoFieldStruct, true),
    ]);
    const secondRowMap = vm.runInNewContext("new Map([['b', 'B']])") as Map<
      string,
      string
    >;
    const mixedRows = makeArrowTable(
      [{ item: { a: "A" } }, { item: secondRowMap }],
      { schema: twoFieldSchema },
    );
    expect(mixedRows.get(0)?.item.a).toBe("A");
    expect(mixedRows.get(0)?.item.b).toBeNull();
    expect(mixedRows.get(1)?.item.a).toBeNull();
    expect(mixedRows.get(1)?.item.b).toBe("B");

    // Positional struct array containing a cross-realm Map
    const outerStruct = new Struct<{ child: typeof childStruct }>([
      new Field("child", childStruct, true),
    ]);
    const positionalSchema = new Schema([
      new Field(
        "items",
        new List(new Field("element", outerStruct, true)),
        true,
      ),
    ]);
    const foreignInnerMap = vm.runInNewContext(
      "new Map([['name', 'keep']])",
    ) as Map<string, string>;
    const positionalTable = makeArrowTable([{ items: [[foreignInnerMap]] }], {
      schema: positionalSchema,
    });
    expect(positionalTable.get(0)?.items.get(0).child.name).toBe("keep");

    // Non-string Map key must not coerce to a string field name in a Struct
    const numericFieldNameSchema = new Schema([
      new Field(
        "item",
        new Struct<{ "1": Utf8 }>([new Field("1", new Utf8(), true)]),
        true,
      ),
    ]);
    const numericKeyMap = vm.runInNewContext(
      "new Map([[1, 'preserve-me']])",
    ) as Map<unknown, string>;
    expect(() =>
      makeArrowTable([{ item: numericKeyMap }], {
        schema: numericFieldNameSchema,
      }),
    ).toThrow("Found field not in schema: item.1");
  });

  it("fills missing struct fields and converts blobs in a cross-realm Map", async () => {
    const meta = vm.runInNewContext(
      "new Map([['img', Uint8Array.from([72, 73])], ['tag', undefined]])",
    ) as Map<string, unknown>;
    const type = new Struct([
      blob("img"),
      new Field("tag", new Utf8(), true),
      new Field("size", new Int32(), true),
    ]);
    const db = await connect(tmpDir);
    const table = await db.createTable("blob_map", [{ meta }], {
      schema: new Schema([new Field("meta", type, true)]),
    });

    expect([...meta.keys()]).toEqual(["img", "tag"]);
    await table.add([{ meta }]);
    const rows = await table.query().toArray({ blobMode: "bytes" });
    expect(rows).toHaveLength(2);
    for (const row of rows) {
      expect(Buffer.from(row.meta.img).toString()).toBe("HI");
      expect(row.meta.tag).toBeNull();
      expect(row.meta.size).toBeNull();
    }
  });
});

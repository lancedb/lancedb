// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

// Writing an Arrow table whose record batches carry different dictionaries.
// `query().toArrow()` returns such tables: every batch has its own
// dictionary.  The Arrow IPC writer runs in the user's apache-arrow, so
// LanceDB is loaded here on top of every supported release.

import type * as ArrowNs from "apache-arrow";
import * as tmp from "tmp";
import type { Connection, Table } from "../lancedb";

type Lancedb = typeof import("../lancedb");
type Sdk = typeof import("../lancedb/arrow");

const MAJORS = ["15", "16", "17", "18", "19", "20", "21"];

jest.setTimeout(60_000);

function loadLancedb(major: string): {
  arrow: typeof ArrowNs;
  lancedb: Lancedb;
  sdk: Sdk;
} {
  jest.resetModules();
  for (const sub of ["", "/data", "/type"]) {
    jest.doMock(`apache-arrow${sub}`, () =>
      jest.requireActual(`apache-arrow-${major}${sub}`),
    );
  }
  return {
    arrow: require("apache-arrow"),
    lancedb: require("../lancedb"),
    sdk: require("../lancedb/arrow"),
  };
}

describe.each(MAJORS)("apache-arrow %s", (major) => {
  let arrow: typeof ArrowNs;
  let lancedb: Lancedb;
  let sdk: Sdk;
  let tmpDir: tmp.DirResult;
  let db: Connection;

  // Only apache-arrow 21 has record batch metadata and view types.
  const itArrow21 = Number(major) >= 21 ? it : it.skip;

  beforeAll(() => {
    ({ arrow, lancedb, sdk } = loadLancedb(major));
  });
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await lancedb.connect(tmpDir.name);
  });
  afterEach(() => tmpDir.removeCallback());

  const utf8 = (words: (string | null)[]) =>
    arrow.vectorFromArray(words, new arrow.Utf8());
  const words = (count: number, prefix = "w") =>
    Array.from({ length: count }, (_, i) => `${prefix}${i}`);
  const upTo = (count: number) => Array.from({ length: count }, (_, i) => i);

  describe("query().toArrow() results", () => {
    const groups = [
      ["red", "green", "blue"],
      ["cat", "dog", "bird", "fish"],
      ["x", "red", null],
    ];

    function schema(): ArrowNs.Schema {
      const word = () =>
        new arrow.Dictionary(new arrow.Utf8(), new arrow.Int32());
      const code = new arrow.Dictionary(new arrow.Int32(), new arrow.Int16());
      const label = new arrow.Field("label", word(), true);
      const item = new arrow.Field("item", word(), true);
      return new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("word", word(), true),
        new arrow.Field("code", code, true),
        new arrow.Field("meta", new arrow.Struct([label]), true),
        new arrow.Field("tags", new arrow.List(item), true),
      ]);
    }

    function rows(group: number) {
      return Array.from({ length: 12 }, (_, i) => {
        const word = groups[group][i % groups[group].length];
        return {
          id: group * 100 + i,
          word,
          code: word === null ? null : (group + 1) * 1000 + (i % 4),
          meta: { label: word === null ? null : `${word}-${group}` },
          tags: word === null ? null : [word, `g${group}`],
        };
      });
    }

    async function read(table: Table) {
      const all = await table.query().toArray();
      return all
        .map(({ id, word, code, meta, tags }) => ({
          id,
          word,
          code,
          meta: { label: meta.label },
          tags: tags && [...tags],
        }))
        .sort((a, b) => a.id - b.id);
    }

    const expected = [0, 1, 2].flatMap(rows);

    // Three appends with different words: the result has one batch, and one
    // dictionary per column, for each fragment.
    async function source(): Promise<ArrowNs.Table> {
      const src = await db.createTable("src", rows(0), { schema: schema() });
      await src.add(rows(1));
      await src.add(rows(2));
      const all = await src.query().toArrow();
      expect(all.batches.length).toBeGreaterThan(1);
      return all;
    }

    it("are stored by createTable", async () => {
      const created = await db.createTable("created", await source());
      expect(await read(created)).toEqual(expected);
      const type = (await created.schema()).fields[1].type;
      expect(arrow.DataType.isDictionary(type)).toBe(true);
    });

    it("are stored by add", async () => {
      const all = await source();
      const added = await db.createEmptyTable("added", all.schema);
      await added.add(all);
      expect(await read(added)).toEqual(expected);
    });

    it("are stored by mergeInsert", async () => {
      const all = await source();
      const merged = await db.createTable("merged", rows(1).slice(0, 4), {
        schema: schema(),
      });
      await merged
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute(all);
      expect(await read(merged)).toEqual(expected);
    });

    it("are stored after slicing their batches", async () => {
      const all = await source();
      const sliced = new arrow.Table(all.batches.map((b) => b.slice(2)));
      const ids = [...sliced.getChild("id")!];
      const copy = await db.createTable("copy", sliced);
      expect(await read(copy)).toEqual(
        expected.filter((row) => ids.includes(row.id)),
      );
    });

    it.each([
      ["Utf8", 30, words(100)],
      ["Bool", 2, upTo(32).map((i) => i % 2 === 0)],
    ] as const)(
      "are stored when equal %s dictionaries only fit the index type once",
      async (kind, maxBatchLength, values) => {
        const type = new arrow.Dictionary(new arrow[kind](), new arrow.Int8());
        const src = await db.createTable(
          "src",
          values.map((v) => ({ v })),
          { schema: new arrow.Schema([new arrow.Field("v", type, true)]) },
        );
        const all = await src.query().toArrow({ maxBatchLength });
        expect(all.batches.length).toBeGreaterThan(1);
        const copy = await db.createTable("copy", all);
        const stored = (await copy.query().toArray()).map((row) => row.v);
        expect(stored).toEqual(values);
      },
    );
  });

  it("stores concatenated tables", async () => {
    const table = arrow
      .tableFromArrays({ s: ["a", "b"] })
      .concat(arrow.tableFromArrays({ s: ["c", "a", "d"] }));
    expect(arrow.DataType.isDictionary(table.schema.fields[0].type)).toBe(true);
    const created = await db.createTable("concat", table);
    const stored = (await created.query().toArray()).map((row) => row.s);
    expect(stored).toEqual(["a", "b", "c", "a", "d"]);
  });

  // The children of an empty batch built from vectors are `Vector`s.
  it.each([
    ["first", [[], ["a"], ["b"]]],
    ["middle", [["a"], [], ["b"]]],
    ["last", [["a"], ["b"], []]],
  ])("stores tables whose %s batch is empty", async (_, batches) => {
    const word = new arrow.Dictionary(new arrow.Utf8(), new arrow.Int32());
    const meta = new arrow.Struct([
      new arrow.Field("x", new arrow.Int32(), true),
    ]);
    const [first, ...rest] = (batches as string[][]).map(
      (list) =>
        new arrow.Table({
          word: arrow.vectorFromArray(list, word),
          meta: arrow.vectorFromArray(
            list.map(() => ({ x: 1 })),
            meta,
          ),
        }),
    );
    const table = await db.createTable("t", first.concat(...rest));
    const stored = await table.query().toArray();
    expect(stored.map((row) => [row.word, row.meta.x])).toEqual([
      ["a", 1],
      ["b", 1],
    ]);
  });

  type Part = {
    values: ArrowNs.Vector;
    indices: (number | bigint)[];
    /** Rows that are null, whatever their index is. */
    nulls?: number[];
  };

  // One batch per part.  Every column has the part's dictionary and indices.
  function dictionaryTable(
    types: ArrowNs.Dictionary[],
    parts: Part[],
  ): ArrowNs.Table {
    const schema = new arrow.Schema(
      types.map((type, i) => new arrow.Field(`c${i}`, type, true)),
    );
    const batches = parts.map(({ values, indices, nulls = [] }) => {
      const length = indices.length;
      const nullBitmap = new Uint8Array(Math.ceil(length / 8)).fill(255);
      for (const row of nulls) {
        nullBitmap[row >> 3] &= ~(1 << (row & 7));
      }
      const children = types.map((type) =>
        arrow.makeData({
          type,
          length,
          nullCount: nulls.length,
          nullBitmap,
          data: new type.indices.ArrayType(indices as never),
          dictionary: values,
        } as never),
      );
      const type = new arrow.Struct(schema.fields);
      return new arrow.RecordBatch(
        schema,
        arrow.makeData({ type, length, nullCount: 0, children }),
      );
    });
    return new arrow.Table(schema, batches);
  }

  // The stored bytes of each row of a column.  Decoded values would hide, for
  // example, a lost byte order mark.
  function rawRows(table: ArrowNs.Table, column = 0): (number[] | null)[] {
    return table.batches.flatMap((batch) => {
      const data = batch.data.children[column];
      const entries = data.dictionary!.data.flatMap((chunk) => {
        const { values, valueOffsets, stride } = chunk;
        const bytes = Buffer.from(
          values.buffer,
          values.byteOffset,
          values.byteLength,
        );
        const start = (i: number) =>
          valueOffsets
            ? Number(valueOffsets[i])
            : i * stride * values.BYTES_PER_ELEMENT;
        return upTo(chunk.length).map((i) =>
          chunk.getValid(i)
            ? [...bytes.subarray(start(i), start(i + 1))]
            : null,
        );
      });
      return upTo(data.length).map((i) =>
        data.getValid(i) ? entries[Number(data.values[i])] : null,
      );
    });
  }

  async function expectStored(table: ArrowNs.Table) {
    const created = await db.createTable("t", table, { mode: "overwrite" });
    const stored = await created.query().toArrow();
    table.schema.fields.forEach((_, column) => {
      expect(rawRows(stored, column)).toEqual(rawRows(table, column));
    });
  }

  function utf8Dictionary(indices: ArrowNs.DataType = new arrow.Int32()) {
    return new arrow.Dictionary(new arrow.Utf8(), indices as ArrowNs.Int32);
  }

  it("stores dictionaries that share chunks", async () => {
    const chunks = ["a", "b", "c"].map((word) => utf8([word]).data[0]);
    // One batch per list of chunks, with one row for each dictionary entry.
    const table = (lists: number[][]) =>
      dictionaryTable(
        [utf8Dictionary()],
        lists.map((list) => ({
          values: new arrow.Vector(list.map((i) => chunks[i])),
          indices: upTo(list.length),
        })),
      );
    await expectStored(
      table([
        [0, 1],
        [0, 2],
      ]),
    );
    await expectStored(
      table([
        [0, 1],
        [1, 2],
      ]),
    );
    // The Arrow writers can extend a dictionary, so this needs no merge.
    const growing = table([[0], [0, 1], [0, 1], [0, 1, 2]]);
    expect(sdk.shareDictionaries(growing)).toBe(growing);
    // Arrow JS 17 and later lose count of the chunks if one is shorter.
    await expectStored(table([[0, 1], [0], [0, 1, 2]]));
  });

  it("tells copies of a dictionary from ones that share some bytes", async () => {
    const lists = [
      ["ab", "c"],
      ["ab", "c"],
      ["a", "bc"], // the same text with other offsets
      ["a", ""],
      ["a", null], // the same text and offsets with a null
      ["a", null],
    ];
    await expectStored(
      dictionaryTable(
        [utf8Dictionary()],
        lists.map((list) => ({ values: utf8(list), indices: upTo(2) })),
      ),
    );
  });

  it("tells dictionaries with the same bytes but other nulls apart", async () => {
    // Slices share their bitmap, but each one keeps its own null count
    const source = arrow.vectorFromArray([11, 22, null], new arrow.Int32());
    const slices = [source.slice(0, 2), source.slice(0, 2)];
    expect(slices.map((slice) => slice.nullCount)).toEqual([0, 0]);
    slices[1].set(1, null);
    await expectStored(
      dictionaryTable(
        [new arrow.Dictionary(new arrow.Int32(), new arrow.Int32())],
        slices.map((values) => ({ values, indices: upTo(2) })),
      ),
    );
  });

  it("stores batches whose dictionaries are all empty", async () => {
    const part = { indices: [0], nulls: [0] };
    await expectStored(
      dictionaryTable(
        [utf8Dictionary()],
        [
          { values: utf8([]), ...part },
          { values: utf8([]), ...part },
        ],
      ),
    );
  });

  // `.get()` does not tell the two values of any of these apart.  Lance stores
  // no timestamp or decimal dictionaries, so this checks the IPC file.
  it.each(["byte order mark", "signed zero", "timestamp", "decimal"])(
    "keeps values apart that differ in their bytes only: %s",
    (name) => {
      const fixed = (type: ArrowNs.DataType, data: unknown) =>
        arrow.makeVector(arrow.makeData({ type, length: 1, data } as never));
      const ns = new arrow.TimestampNanosecond();
      const decimal = new arrow.Decimal(0, 38, 128);
      const values = {
        "byte order mark": () => [utf8(["a"]), utf8(["\uFEFFa"])],
        "signed zero": () =>
          [0, -0].map((v) => fixed(new arrow.Float64(), Float64Array.of(v))),
        timestamp: () =>
          [1767225600000000000n, 1767225600000000100n].map((v) =>
            fixed(ns, BigInt64Array.of(v)),
          ),
        decimal: () =>
          [0, 1].map((v) => fixed(decimal, Uint32Array.of(v, 0x20_0000, 0, 0))),
      }[name]!();
      const table = dictionaryTable(
        [new arrow.Dictionary(values[0].type, new arrow.Int32())],
        values.map((dictionary) => ({ values: dictionary, indices: [0] })),
      );
      const file = arrow.RecordBatchFileWriter.writeAll(
        sdk.shareDictionaries(table),
      ).toUint8Array(true);
      const [first, second] = rawRows(arrow.tableFromIPC(file));
      expect([first, second]).toEqual(rawRows(table));
      expect(first).not.toEqual(second);
    },
  );

  it.each(["LargeUtf8", "LargeBinary"] as const)(
    "stores sliced %s dictionaries",
    async (kind) => {
      const type = new arrow[kind]();
      const slice = (list: (string | null)[], end?: number) =>
        arrow
          .vectorFromArray(
            list.map((word) =>
              word === null || kind === "LargeUtf8" ? word : Buffer.from(word),
            ),
            type,
          )
          .slice(1, end);
      const column = new arrow.Dictionary(type, new arrow.Int32());
      await expectStored(
        dictionaryTable(
          [column],
          [
            { values: slice(["drop", "a", null, "b"]), indices: [0, 1, 2] },
            { values: slice(["dropped", "c", "a"]), indices: [0, 1] },
          ],
        ),
      );
      const empty = { indices: [0], nulls: [0] };
      const created = await db.createTable(
        "empty",
        dictionaryTable(
          [column],
          [
            { values: slice(["drop", "a"], 1), ...empty },
            { values: slice(["dropped", "b"], 1), ...empty },
          ],
        ),
      );
      expect(await created.countRows("c0 IS NULL")).toBe(2);
    },
  );

  it("rejects a merged dictionary that does not fit the index type", async () => {
    // Both columns have one dictionary id, so also one merged dictionary.
    const type = new arrow.Utf8();
    const shared = (last: number) =>
      dictionaryTable(
        [new arrow.Int32(), new arrow.Int8()].map(
          (indices) => new arrow.Dictionary(type, indices, 77),
        ),
        [
          { values: utf8(words(64, "a")), indices: upTo(64) },
          { values: utf8(words(last, "b")), indices: upTo(last) },
        ],
      );
    await expectStored(shared(64));
    await expect(db.createTable("over", shared(65))).rejects.toThrow(
      "Merged dictionary has 129 entries, more than Int8 indices can address",
    );
    // Every entry of a dictionary that adds a value counts.
    const overlapping = dictionaryTable(
      [utf8Dictionary(new arrow.Int8())],
      [80, 100].map((n) => ({ values: utf8(words(n)), indices: upTo(n) })),
    );
    await expect(db.createTable("over", overlapping)).rejects.toThrow(
      "Merged dictionary has 180 entries, more than Int8 indices can address",
    );
  });

  it("rejects invalid indices of rows that are not null", async () => {
    const table = (
      indexType: ArrowNs.DataType,
      indices: (number | bigint)[],
      nulls?: number[],
    ) =>
      dictionaryTable(
        [utf8Dictionary(indexType)],
        [
          {
            values: utf8(["a"]),
            indices: indices.map((i) => (typeof i === "bigint" ? 0n : 0)),
          },
          { values: utf8(["b"]), indices, nulls },
        ],
      );
    const int32 = new arrow.Int32();
    const int64 = new arrow.Int64();
    for (const invalid of [
      table(int32, [-1]),
      table(int32, [1]),
      table(int64, [-1n]),
      table(int64, [1n << 60n]),
      table(int32, [9, 0, -1], [0]).slice(2),
    ]) {
      expect(() => sdk.shareDictionaries(invalid)).toThrow(RangeError);
      await expect(db.createTable("invalid", invalid)).rejects.toThrow(
        "Invalid dictionary index",
      );
    }
    // The index of a null row does not matter.
    const nulls = table(int32, [7, 99, -1, 0], [0, 1, 2]);
    await expectStored(
      new arrow.Table(nulls.batches.map((batch) => batch.slice(1))),
    );
    const nulls64 = table(int64, [1n << 60n, 0n], [0]);
    expect(rawRows(sdk.shareDictionaries(nulls64)).slice(2)).toEqual([
      null,
      [98],
    ]);
  });

  it("merges ordered dictionaries only if that keeps their order", async () => {
    const type = new arrow.Dictionary(
      new arrow.Utf8(),
      new arrow.Int32(),
      78,
      true,
    );
    const table = (second: string) =>
      dictionaryTable(
        [type],
        [
          { values: utf8(["a", "b"]), indices: [0, 1] },
          { values: utf8([second]), indices: [0] },
        ],
      );
    await expectStored(table("b"));
    // Not supported: https://github.com/lancedb/lancedb/issues/7061.
    const unmergeable = table("c");
    expect(sdk.shareDictionaries(unmergeable)).toBe(unmergeable);
  });

  itArrow21("stores dictionaries of view values", async () => {
    const { Utf8View } = arrow as unknown as Record<
      string,
      new () => ArrowNs.DataType
    >;
    const view = new Utf8View();
    // Longer than the 12 bytes a view holds itself, with the same prefix.
    const values = ["aaaaaaaaaaaaa1", "aaaaaaaaaaaaa2"];
    const table = dictionaryTable(
      [new arrow.Dictionary(view, new arrow.Int32())],
      values.map((word) => ({
        values: arrow.vectorFromArray([word], view),
        indices: [0],
      })),
    );
    const created = await db.createTable("t", table);
    const stored = (await created.query().toArray()).map((row) => row.c0);
    expect(stored).toEqual(values);
  });

  itArrow21("keeps record batch metadata", () => {
    const table = arrow
      .tableFromArrays({ s: ["a"] })
      .concat(arrow.tableFromArrays({ s: ["b"] }));
    const metadataOf = (batch: ArrowNs.RecordBatch) =>
      (batch as unknown as { metadata: Map<string, string> }).metadata;
    for (const batch of table.batches) {
      metadataOf(batch).set("origin", "test");
    }
    const shared = sdk.shareDictionaries(table);
    expect(shared).not.toBe(table);
    for (const batch of shared.batches) {
      expect(metadataOf(batch).get("origin")).toBe("test");
    }
  });
});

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

  beforeAll(() => {
    ({ arrow, lancedb, sdk } = loadLancedb(major));
  });
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  const groups = [
    ["red", "green", "blue"],
    ["cat", "dog", "bird", "fish"],
    ["x", "red", null],
  ];

  function schema(nested: boolean): ArrowNs.Schema {
    const words = () =>
      new arrow.Dictionary(new arrow.Utf8(), new arrow.Int32());
    const fields = [
      new arrow.Field("id", new arrow.Int32(), true),
      new arrow.Field("word", words(), true),
    ];
    if (!nested) {
      return new arrow.Schema(fields);
    }
    return new arrow.Schema([
      ...fields,
      new arrow.Field(
        "code",
        new arrow.Dictionary(new arrow.Int32(), new arrow.Int16()),
        true,
      ),
      new arrow.Field(
        "meta",
        new arrow.Struct([new arrow.Field("label", words(), true)]),
        true,
      ),
      new arrow.Field(
        "tags",
        new arrow.List(new arrow.Field("item", words(), true)),
        true,
      ),
    ]);
  }

  function rows(group: number, nested: boolean) {
    const words = groups[group];
    return Array.from({ length: 12 }, (_, i) => {
      const id = group * 100 + i;
      const word = words[i % words.length];
      if (!nested) {
        return { id, word };
      }
      return {
        id,
        word,
        code: word === null ? null : (group + 1) * 1000 + (i % words.length),
        meta: { label: word === null ? null : `${word}-${group}` },
        tags: word === null ? null : [word, `g${group}`],
      };
    });
  }

  async function read(table: Table) {
    const all = await table.query().toArray();
    return all
      .map((row) => ({
        id: row.id,
        word: row.word,
        code: row.code,
        label: row.meta?.label,
        tags: row.tags ? [...row.tags] : row.tags,
      }))
      .sort((a, b) => a.id - b.id);
  }

  // Three appends with different words: the query result has one batch,
  // and one dictionary, per fragment.
  async function source(db: Connection, nested: boolean) {
    const src = await db.createTable("src", rows(0, nested), {
      schema: schema(nested),
    });
    await src.add(rows(1, nested));
    await src.add(rows(2, nested));
    const all = await src.query().toArrow();
    expect(all.batches.length).toBeGreaterThan(1);
    return { all, expected: await read(src) };
  }

  it("createTable stores a toArrow() result", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const { all, expected } = await source(db, false);
    expect(expected.map((r) => r.word)).toContain("bird");
    const created = await db.createTable("created", all);
    expect(await read(created)).toEqual(expected);
    const type = (await created.schema()).fields[1].type;
    expect(arrow.DataType.isDictionary(type)).toBe(true);
  });

  it("add stores a toArrow() result", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const { all, expected } = await source(db, false);
    const added = await db.createEmptyTable("added", all.schema);
    await added.add(all);
    expect(await read(added)).toEqual(expected);
  });

  it("mergeInsert stores a toArrow() result", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const { all, expected } = await source(db, false);
    const merged = await db.createTable("merged", rows(1, false).slice(0, 4), {
      schema: schema(false),
    });
    await merged
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute(all);
    expect(await read(merged)).toEqual(expected);
  });

  it("keeps nested and non-string dictionary values", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const { all, expected } = await source(db, true);
    const created = await db.createTable("created", all);
    expect(await read(created)).toEqual(expected);
  });

  it("stores concatenated tables with their own dictionaries", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const table = arrow
      .tableFromArrays({ s: ["a", "b"] })
      .concat(arrow.tableFromArrays({ s: ["c", "a", "d"] }));
    expect(arrow.DataType.isDictionary(table.schema.fields[0].type)).toBe(true);
    const created = await db.createTable("concat", table);
    const stored = (await created.query().toArray()).map((row) => row.s);
    expect(stored).toEqual(["a", "b", "c", "a", "d"]);
  });

  it("writes equal dictionaries with a narrow index type once", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const type = new arrow.Dictionary(new arrow.Utf8(), new arrow.Int8());
    const words = Array.from({ length: 100 }, (_, i) => `w${i}`);
    const src = await db.createTable(
      "src",
      words.map((w) => ({ w })),
      { schema: new arrow.Schema([new arrow.Field("w", type, true)]) },
    );
    // One fragment, so every batch has a dictionary with the same values.
    const all = await src.query().toArrow({ maxBatchLength: 30 });
    expect(all.batches.length).toBeGreaterThan(1);
    const copy = await db.createTable("copy", all);
    expect((await copy.query().toArray()).map((row) => row.w)).toEqual(words);
  });

  it("does not copy tables whose batches share their dictionaries", () => {
    const one = arrow.tableFromArrays({ s: ["a", "b"] });
    const shared = new arrow.Table([one.batches[0], one.batches[0].slice(1)]);
    const plain = arrow
      .tableFromArrays({ n: new Int32Array([1]) })
      .concat(arrow.tableFromArrays({ n: new Int32Array([2]) }));
    expect(sdk.shareDictionaries(shared)).toBe(shared);
    expect(sdk.shareDictionaries(plain)).toBe(plain);
  });

  it("rejects dictionaries that do not fit the index type together", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const type = new arrow.Dictionary(new arrow.Utf8(), new arrow.Int8());
    const schema = new arrow.Schema([new arrow.Field("w", type, true)]);
    const words = (k: number) =>
      Array.from({ length: 100 }, (_, i) => ({ w: `w${k}-${i}` }));
    const src = await db.createTable("src", words(0), { schema });
    await src.add(words(1));
    const all = await src.query().toArrow();
    await expect(db.createTable("copy", all)).rejects.toThrow(
      "more than Int8 indices can address",
    );
  });

  it("stores batches whose dictionaries are all empty", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const src = await db.createTable("src", [{ id: 1, word: null }], {
      schema: schema(false),
    });
    await src.add([{ id: 2, word: null }]);
    const all = await src.query().toArrow();
    expect(all.batches.length).toBeGreaterThan(1);
    const copy = await db.createTable("copy", all);
    expect(await read(copy)).toEqual(await read(src));
  });

  it("stores sliced batches", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const { all } = await source(db, true);
    const sliced = new arrow.Table(all.batches.map((batch) => batch.slice(2)));
    const ids = [...sliced.getChild("id")!];
    const copy = await db.createTable("copy", sliced);
    const stored = await read(copy);
    const src = await read(await db.openTable("src"));
    expect(stored).toEqual(src.filter((row) => ids.includes(row.id)));
    expect(stored.length).toBe(sliced.numRows);
  });

  // Distinct values fit Int8 (100), entries of both dictionaries do not (180).
  it("stores an Int8 dictionary that a later batch extends", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const type = new arrow.Dictionary(new arrow.Utf8(), new arrow.Int8());
    const words = (n: number) => Array.from({ length: n }, (_, i) => `w${i}`);
    const table = new arrow.Table({
      w: arrow.vectorFromArray(words(80), type),
    }).concat(new arrow.Table({ w: arrow.vectorFromArray(words(100), type) }));
    const copy = await db.createTable("copy", table);
    const stored = (await copy.query().toArray()).map((row) => row.w);
    expect(stored).toEqual([...words(80), ...words(100)]);
  });

  // Two columns share one dictionary id but have Int32 and Int8 indices.
  function sharedDictionaryTable(perBatch: number) {
    const utf8 = new arrow.Utf8();
    const wide = new arrow.Dictionary(utf8, new arrow.Int32(), 77);
    const narrow = new arrow.Dictionary(utf8, new arrow.Int8(), 77);
    const schema = new arrow.Schema([
      new arrow.Field("wide", wide, true),
      new arrow.Field("narrow", narrow, true),
    ]);
    const batches = [0, 1, 2].map((k) => {
      const words = Array.from({ length: perBatch }, (_, i) => `b${k}-${i}`);
      const dictionary = arrow.vectorFromArray(words, utf8);
      const column = (
        type: ArrowNs.Dictionary,
        indices: Int32Array | Int8Array,
      ) =>
        arrow.makeData({ type, length: perBatch, data: indices, dictionary });
      const order = words.map((_, i) => perBatch - 1 - i);
      const data = arrow.makeData({
        type: new arrow.Struct(schema.fields),
        length: perBatch,
        nullCount: 0,
        children: [
          column(wide, Int32Array.from(order)),
          column(narrow, Int8Array.from(order)),
        ],
      });
      return new arrow.RecordBatch(schema, data);
    });
    return new arrow.Table(schema, batches);
  }

  it("checks a shared dictionary against its narrowest index type", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const fits = sharedDictionaryTable(40);
    const copy = await db.createTable("fits", fits);
    const stored = await copy.query().toArray();
    expect(stored.map((row) => row.narrow)).toEqual([
      ...fits.getChild("wide")!,
    ]);
    expect(stored.map((row) => row.wide)).toEqual([...fits.getChild("wide")!]);
    await expect(
      db.createTable("overflow", sharedDictionaryTable(50)),
    ).rejects.toThrow("more than Int8 indices can address");
  });

  type Part = {
    values: ArrowNs.Vector;
    indices: Int8Array | Int32Array | BigInt64Array;
    length?: number;
    nullBitmap?: Uint8Array;
    nullCount?: number;
  };

  // A table of one dictionary column "v", one batch per part.
  function dictionaryTable(
    type: ArrowNs.Dictionary,
    parts: Part[],
    metadata?: Map<string, string>,
  ): ArrowNs.Table {
    const schema = new arrow.Schema([new arrow.Field("v", type, true)]);
    const RecordBatch = arrow.RecordBatch as unknown as new (
      ...args: unknown[]
    ) => ArrowNs.RecordBatch;
    const batches = parts.map((part) => {
      const length = part.length ?? part.indices.length;
      const child = arrow.makeData({
        type,
        length,
        nullCount: part.nullCount ?? 0,
        nullBitmap: part.nullBitmap,
        data: part.indices,
        dictionary: part.values,
      } as never) as ArrowNs.Data;
      const data = arrow.makeData({
        type: new arrow.Struct(schema.fields),
        length,
        nullCount: 0,
        children: [child],
      });
      // apache-arrow 15 to 20 take no third argument.
      return metadata === undefined
        ? new RecordBatch(schema, data)
        : new RecordBatch(schema, data, metadata);
    });
    return new arrow.Table(schema, batches);
  }

  function int64Vector(type: ArrowNs.DataType, values: bigint[]) {
    return arrow.makeVector(
      arrow.makeData({
        type,
        length: values.length,
        data: BigInt64Array.from(values),
      } as never),
    );
  }

  // The 64-bit values of column "v" as the IPC writer sees them, read from
  // the buffers after round-tripping through Arrow IPC file format.  Lance
  // cannot store dictionaries of timestamps, so these cases check the IPC
  // output rather than createTable.
  function writtenInt64(table: ArrowNs.Table): bigint[] {
    const shared = sdk.shareDictionaries(table);
    const bytes =
      arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true);
    const roundtrip = arrow.tableFromIPC(bytes);
    return roundtrip.batches.flatMap((batch) => {
      const data = batch.getChild("v")!.data[0];
      // apache-arrow 15 and 16 hold 64-bit values as pairs of Int32, and IPC
      // buffers may be padded past `data.length`.
      const dictionary = data.dictionary!.data.flatMap(({ values, length }) => [
        ...new BigInt64Array(values.buffer, values.byteOffset, length),
      ]);
      const indices = data.values as Int8Array | Int32Array;
      return Array.from(
        { length: data.length },
        (_, i) => dictionary[indices[i]],
      );
    });
  }

  it("keeps timestamps that differ below a millisecond apart", () => {
    const ns = new arrow.TimestampNanosecond();
    const values = [1767225600000000000n, 1767225600000000100n];
    const table = dictionaryTable(
      new arrow.Dictionary(ns, new arrow.Int32()),
      values.map((value) => ({
        values: int64Vector(ns, [value]),
        indices: new Int32Array([0]),
      })),
    );
    expect(writtenInt64(table)).toEqual(values);
  });

  // 100 distinct epoch nanosecond values, 180 entries: Int8 needs the distinct
  // values only, and `.get()` collapses them all to float milliseconds.
  it("merges nanosecond timestamps by their stored value", () => {
    const ns = new arrow.TimestampNanosecond();
    const base = 1767225600000000000n;
    const range = (n: number) =>
      Array.from({ length: n }, (_, i) => base + BigInt(i));
    const table = dictionaryTable(
      new arrow.Dictionary(ns, new arrow.Int8()),
      [80, 100].map((n) => ({
        values: int64Vector(ns, range(n)),
        indices: Int8Array.from(range(n), (_, i) => i),
      })),
    );
    expect(writtenInt64(table)).toEqual([...range(80), ...range(100)]);
  });

  it("stores an all-null batch with an empty 64-bit index buffer", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const type = new arrow.Dictionary(
      new arrow.Utf8(),
      // The typings leave out 64-bit indices, which Arrow allows.
      new arrow.Int64() as never,
    );
    const words = (list: string[]) =>
      arrow.vectorFromArray(list, new arrow.Utf8());
    const table = dictionaryTable(type, [
      { values: words(["a", "b"]), indices: new BigInt64Array([1n, 0n]) },
      {
        values: words(["c"]),
        indices: new BigInt64Array(0),
        length: 5,
        nullBitmap: new Uint8Array(1),
        nullCount: 5,
      },
    ]);
    const copy = await db.createTable("copy", table);
    // Arrow JS cannot read a dictionary with 64-bit indices by row, so the
    // indices are resolved here.
    const result = await copy.query().toArrow();
    const stored = result.batches.flatMap((batch) => {
      const data = batch.getChild("v")!.data[0];
      const words = [...data.dictionary!];
      return Array.from({ length: data.length }, (_, i) =>
        data.getValid(i) ? words[Number(data.values[i])] : null,
      );
    });
    expect(stored).toEqual(["b", "a", null, null, null, null, null]);
  });

  it("leaves a dictionary alone when any column orders it", () => {
    const utf8 = new arrow.Utf8();
    const plain = new arrow.Dictionary(utf8, new arrow.Int32(), 78, false);
    const ordered = new arrow.Dictionary(utf8, new arrow.Int32(), 78, true);
    const schema = new arrow.Schema([
      new arrow.Field("plain", plain, true),
      new arrow.Field("ordered", ordered, true),
    ]);
    const batches = [["a", "b"], ["c"]].map((words) => {
      const dictionary = arrow.vectorFromArray(words, utf8);
      const column = (type: ArrowNs.Dictionary, dataType = type) =>
        arrow.makeData({
          type: dataType,
          length: 1,
          data: new Int32Array([0]),
          dictionary,
        });
      const data = arrow.makeData({
        type: new arrow.Struct(schema.fields),
        length: 1,
        nullCount: 0,
        children: [column(plain), column(ordered, plain)],
      });
      return new arrow.RecordBatch(schema, data);
    });
    const table = new arrow.Table(schema, batches);
    expect(sdk.shareDictionaries(table)).toBe(table);
  });

  it("does not treat a zero-chunk dictionary as shared with a populated one", () => {
    const utf8 = new arrow.Utf8();
    const type = new arrow.Dictionary(utf8, new arrow.Int32());
    const emptyDict = Object.assign(Object.create(arrow.Vector.prototype), {
      type: utf8,
      data: [],
      length: 0,
      stride: 1,
      numChildren: 0,
      _offsets: [0],
    }) as ArrowNs.Vector;
    const populatedDict = arrow.vectorFromArray(["a", "b"], utf8);
    const table = dictionaryTable(type, [
      {
        values: emptyDict,
        indices: new Int32Array([0]),
        length: 1,
        nullBitmap: new Uint8Array([0]),
        nullCount: 1,
      },
      { values: populatedDict, indices: new Int32Array([1]) },
    ]);
    const shared = sdk.shareDictionaries(table);
    expect(shared).not.toBe(table);
    expect(shared.batches[0].getChild("v")!.data[0].dictionary).toBe(
      shared.batches[1].getChild("v")!.data[0].dictionary,
    );
  });

  // Raw bytes of the merged dictionary and resolved rows after Arrow IPC file
  // round-trip.  Reading strings via `.get()` runs TextDecoder without
  // `ignoreBOM: true`, which hides stripped or collapsed leading UTF-8 BOMs.
  function writtenDictionaryBytes(table: ArrowNs.Table): {
    dictionary: (number[] | null)[];
    values: (number[] | null)[];
  } {
    const shared = sdk.shareDictionaries(table);
    const bytes =
      arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true);
    const roundtrip = arrow.tableFromIPC(bytes);
    const firstDict = roundtrip.batches[0].getChild("v")!.data[0].dictionary!;
    const dictionary: (number[] | null)[] = [];
    for (const chunk of firstDict.data) {
      const offsets = chunk.valueOffsets as Int32Array | BigInt64Array;
      const raw = chunk.values as Uint8Array;
      for (let i = 0; i < chunk.length; i++) {
        if (!chunk.getValid(i)) {
          dictionary.push(null);
        } else {
          const start = Number(offsets[i]);
          const end = Number(offsets[i + 1]);
          dictionary.push([...raw.subarray(start, end)]);
        }
      }
    }
    const values = roundtrip.batches.flatMap((batch) => {
      const data = batch.getChild("v")!.data[0];
      const indices = data.values as Int8Array | Int32Array;
      return Array.from({ length: data.length }, (_, i) =>
        data.getValid(i) ? dictionary[indices[i]] : null,
      );
    });
    return { dictionary, values };
  }

  const bomA = [0xef, 0xbb, 0xbf, 0x61];
  const plainA = [0x61];

  it.each(["Utf8", "LargeUtf8"] as const)(
    "keeps BOM-prefixed %s dictionary entries distinct in non-compacting merge",
    (kind) => {
      const valueType =
        kind === "Utf8" ? new arrow.Utf8() : new arrow.LargeUtf8();
      const type = new arrow.Dictionary(valueType, new arrow.Int32());
      const table = dictionaryTable(type, [
        {
          values: arrow.vectorFromArray(["a"], valueType),
          indices: new Int32Array([0]),
        },
        {
          values: arrow.vectorFromArray(["\uFEFFa"], valueType),
          indices: new Int32Array([0]),
        },
      ]);
      const { dictionary, values } = writtenDictionaryBytes(table);
      expect(dictionary).toEqual([plainA, bomA]);
      expect(values).toEqual([plainA, bomA]);
    },
  );

  it.each(["Utf8", "LargeUtf8"] as const)(
    "preserves raw UTF-8 BOM bytes in %s Int8 compacting rebuild",
    (kind) => {
      const valueType =
        kind === "Utf8" ? new arrow.Utf8() : new arrow.LargeUtf8();
      const type = new arrow.Dictionary(valueType, new arrow.Int8());
      const tail = (start: number, count: number) =>
        Array.from({ length: count }, (_, i) => `w${start + i}`);
      const batch0Words = ["a", "\uFEFFa", null, ...tail(3, 77)];
      const batch1Words = ["\uFEFFa", "a", null, ...tail(3, 97)];
      // 180 total entries exceed Int8 (max 127), 100 distinct entries fit.
      const table = dictionaryTable(type, [
        {
          values: arrow.vectorFromArray(batch0Words, valueType),
          indices: Int8Array.from(batch0Words, (_, i) => i),
        },
        {
          values: arrow.vectorFromArray(batch1Words, valueType),
          indices: Int8Array.from(batch1Words, (_, i) => i),
        },
      ]);
      const { dictionary, values } = writtenDictionaryBytes(table);
      expect(dictionary.length).toBe(100);
      expect(dictionary[0]).toEqual(plainA);
      expect(dictionary[1]).toEqual(bomA);
      expect(dictionary[2]).toBeNull();
      expect(values.length).toBe(180);
      expect(values.slice(0, 3)).toEqual([plainA, bomA, null]);
      expect(values.slice(80, 83)).toEqual([bomA, plainA, null]);
      expect(values[179]).toEqual([...new TextEncoder().encode("w99")]);
    },
  );

  // Only apache-arrow 21 and later have record batch metadata and view types.
  const itArrow21 = Number(major) >= 21 ? it : it.skip;

  it.each(["LargeUtf8", "LargeBinary"] as const)(
    "normalizes sliced %s dictionary chunks in non-compacting merge",
    (kind) => {
      const valueType =
        kind === "LargeUtf8" ? new arrow.LargeUtf8() : new arrow.LargeBinary();
      const enc = new TextEncoder();
      const asVal = (value: string | null) =>
        value === null
          ? null
          : kind === "LargeUtf8"
            ? value
            : enc.encode(value);
      const bytesOf = (value: string) => [...enc.encode(value)];
      const dict0 = arrow
        .vectorFromArray(
          [asVal("drop"), asVal("alpha"), null, asVal("beta")],
          valueType,
        )
        .slice(1);
      const dict1 = arrow
        .vectorFromArray(
          [asVal("drop2"), asVal("gamma"), asVal("alpha")],
          valueType,
        )
        .slice(1);
      for (const dict of [dict0, dict1]) {
        const chunk = dict.data[0];
        expect(chunk.offset).toBe(1);
        expect((chunk.valueOffsets as BigInt64Array)[0]).toBeGreaterThan(0n);
      }
      const table = dictionaryTable(
        new arrow.Dictionary(valueType, new arrow.Int32()),
        [
          { values: dict0, indices: new Int32Array([0, 1, 2]) },
          { values: dict1, indices: new Int32Array([0, 1]) },
        ],
      );
      const shared = sdk.shareDictionaries(table);
      const bytes =
        arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true);
      const sharedDict = shared.batches[0].getChild("v")!.data[0].dictionary!;
      for (const chunk of sharedDict.data) {
        expect(chunk.offset).toBe(0);
        expect((chunk.valueOffsets as BigInt64Array)[0]).toBe(0n);
      }
      const roundtrip = arrow.tableFromIPC(bytes);
      const firstDict = roundtrip.batches[0].getChild("v")!.data[0].dictionary!;
      const dictionary: (number[] | null)[] = [];
      for (const chunk of firstDict.data) {
        const offsets = chunk.valueOffsets as BigInt64Array;
        const raw = chunk.values as Uint8Array;
        for (let i = 0; i < chunk.length; i++) {
          if (!chunk.getValid(i)) {
            dictionary.push(null);
          } else {
            dictionary.push([
              ...raw.subarray(Number(offsets[i]), Number(offsets[i + 1])),
            ]);
          }
        }
      }
      const expectedBytes = [
        bytesOf("alpha"),
        null,
        bytesOf("beta"),
        bytesOf("gamma"),
        bytesOf("alpha"),
      ];
      expect(dictionary).toEqual(expectedBytes);
      const rawValues = roundtrip.batches.flatMap((batch) => {
        const data = batch.getChild("v")!.data[0];
        const indices = data.values as Int32Array;
        return Array.from({ length: data.length }, (_, i) =>
          data.getValid(i) ? dictionary[indices[i]] : null,
        );
      });
      expect(rawValues).toEqual(expectedBytes);
      const decoded = [...roundtrip.getChild("v")!].map((value) =>
        value === null
          ? null
          : kind === "LargeUtf8"
            ? value
            : [...(value as Uint8Array)],
      );
      expect(decoded).toEqual(
        kind === "LargeUtf8"
          ? ["alpha", null, "beta", "gamma", "alpha"]
          : expectedBytes,
      );
    },
  );

  it.each(["LargeUtf8", "LargeBinary"] as const)(
    "normalizes empty sliced %s dictionary chunks when no dictionary is kept",
    (kind) => {
      const valueType =
        kind === "LargeUtf8" ? new arrow.LargeUtf8() : new arrow.LargeBinary();
      const enc = new TextEncoder();
      const asVal = (value: string) =>
        kind === "LargeUtf8" ? value : enc.encode(value);
      const dict0 = arrow
        .vectorFromArray([asVal("drop"), asVal("x")], valueType)
        .slice(1, 1);
      const dict1 = arrow
        .vectorFromArray([asVal("drop2"), asVal("y")], valueType)
        .slice(1, 1);
      for (const dict of [dict0, dict1]) {
        expect(dict.length).toBe(0);
        expect((dict.data[0].valueOffsets as BigInt64Array)[0]).toBeGreaterThan(
          0n,
        );
      }
      const table = dictionaryTable(
        new arrow.Dictionary(valueType, new arrow.Int32()),
        [
          {
            values: dict0,
            indices: new Int32Array([0]),
            length: 1,
            nullBitmap: new Uint8Array([0]),
            nullCount: 1,
          },
          {
            values: dict1,
            indices: new Int32Array([0]),
            length: 1,
            nullBitmap: new Uint8Array([0]),
            nullCount: 1,
          },
        ],
      );
      const shared = sdk.shareDictionaries(table);
      const bytes =
        arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true);
      const sharedDict = shared.batches[0].getChild("v")!.data[0].dictionary!;
      for (const chunk of sharedDict.data) {
        expect(chunk.offset).toBe(0);
        expect((chunk.valueOffsets as BigInt64Array)[0]).toBe(0n);
      }
      const roundtrip = arrow.tableFromIPC(bytes);
      expect([...roundtrip.getChild("v")!]).toEqual([null, null]);
    },
  );

  it.each(["Utf8", "Binary"] as const)(
    "rejects merged %s dictionaries exceeding the 32-bit byte offset limit",
    (kind) => {
      const valueType = kind === "Utf8" ? new arrow.Utf8() : new arrow.Binary();
      const enc = new TextEncoder();
      const hugeChunk = (byte: number, span: number) =>
        arrow.makeData({
          type: valueType,
          length: 1,
          nullCount: 0,
          valueOffsets: new Int32Array([0, span]),
          data: new Uint8Array([byte]),
        } as never) as ArrowNs.Data;
      const fillerChunk = (count: number) =>
        arrow.vectorFromArray(
          Array.from({ length: count }, (_, i) => {
            const word = `w${i}`;
            return kind === "Utf8" ? word : enc.encode(word);
          }),
          valueType,
        ).data[0];
      // Total entries 80 + 100 = 180 > 127 (Int8) triggers compacting rebuild;
      // distinct entries 2 + 99 = 101 <= 127 fits Int8 indices; total byte span
      // exceeds 0x7fff_ffff without allocating 2+ GiB for source buffers.
      const dict0 = new arrow.Vector([
        hugeChunk(0x61, 0x4000_0000),
        fillerChunk(79),
      ]);
      const dict1 = new arrow.Vector([
        hugeChunk(0x62, 0x4000_0001),
        fillerChunk(99),
      ]);
      const table = dictionaryTable(
        new arrow.Dictionary(valueType, new arrow.Int8()),
        [
          {
            values: dict0,
            indices: Int8Array.from({ length: 80 }, (_, i) => i),
          },
          {
            values: dict1,
            indices: Int8Array.from({ length: 100 }, (_, i) => i),
          },
        ],
      );
      let caught: unknown;
      try {
        sdk.shareDictionaries(table);
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(RangeError);
      expect((caught as Error).message).toMatch(/32-bit offset limit/);
    },
  );

  it("rejects out-of-range dictionary indices on valid slots while keeping null placeholders", () => {
    const utf8 = new arrow.Utf8();
    const words = (list: string[]) => arrow.vectorFromArray(list, utf8);
    const i32 = new arrow.Dictionary(utf8, new arrow.Int32());
    for (const bad of [-1, 1]) {
      const invalid = dictionaryTable(i32, [
        { values: words(["a"]), indices: new Int32Array([0]) },
        { values: words(["b"]), indices: new Int32Array([bad]) },
      ]);
      expect(() => sdk.shareDictionaries(invalid)).toThrow(RangeError);
    }
    const i64 = new arrow.Dictionary(utf8, new arrow.Int64() as never);
    for (const bad of [-1n, 1n << 60n]) {
      const invalid = dictionaryTable(i64, [
        { values: words(["a"]), indices: new BigInt64Array([0n]) },
        { values: words(["b"]), indices: new BigInt64Array([bad]) },
      ]);
      expect(() => sdk.shareDictionaries(invalid)).toThrow(RangeError);
    }
    const withNulls = dictionaryTable(i32, [
      { values: words(["a"]), indices: new Int32Array([0]) },
      {
        values: words(["b"]),
        indices: new Int32Array([99, -1, 0]),
        nullBitmap: new Uint8Array([0b100]),
        nullCount: 2,
      },
    ]);
    const slicedOk = new arrow.Table(withNulls.schema, [
      withNulls.batches[0],
      withNulls.batches[1].slice(1, 3),
    ]);
    const shared = sdk.shareDictionaries(slicedOk);
    const roundtrip = arrow.tableFromIPC(
      arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true),
    );
    expect([...roundtrip.getChild("v")!]).toEqual(["a", null, "b"]);

    const badSliceSource = dictionaryTable(i32, [
      { values: words(["a"]), indices: new Int32Array([0]) },
      {
        values: words(["b"]),
        indices: new Int32Array([0, -1]),
        nullBitmap: new Uint8Array([0b10]),
        nullCount: 1,
      },
    ]);
    const slicedBad = new arrow.Table(badSliceSource.schema, [
      badSliceSource.batches[0],
      badSliceSource.batches[1].slice(1, 2),
    ]);
    expect(() => sdk.shareDictionaries(slicedBad)).toThrow(RangeError);
  });

  itArrow21("keeps record batch metadata", () => {
    const words = (list: string[]) =>
      arrow.vectorFromArray(list, new arrow.Utf8());
    const metadata = new Map([["origin", "test"]]);
    const table = dictionaryTable(
      new arrow.Dictionary(new arrow.Utf8(), new arrow.Int32()),
      [
        { values: words(["a"]), indices: new Int32Array([0]) },
        { values: words(["b"]), indices: new Int32Array([0]) },
      ],
      metadata,
    );
    const { metadata: before } = table.batches[0] as { metadata?: unknown };
    const shared = sdk.shareDictionaries(table);
    expect(shared).not.toBe(table);
    for (const batch of shared.batches) {
      expect((batch as { metadata?: unknown }).metadata).toEqual(before);
    }
  });

  const viewType = (name: "Utf8View" | "BinaryView"): ArrowNs.DataType => {
    const ctor = (
      arrow as unknown as Record<string, new () => ArrowNs.DataType>
    )[name];
    return new ctor();
  };

  itArrow21("keeps Utf8View dictionary values sharing a view prefix", () => {
    const view = viewType("Utf8View");
    const values = ["aaaaaaaaaaaaa1", "aaaaaaaaaaaaa2"];
    const table = dictionaryTable(
      new arrow.Dictionary(view, new arrow.Int32()),
      values.map((word) => ({
        values: arrow.vectorFromArray([word], view),
        indices: new Int32Array([0]),
      })),
    );
    const shared = sdk.shareDictionaries(table);
    const bytes =
      arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true);
    const roundtrip = arrow.tableFromIPC(bytes);
    expect([...roundtrip.getChild("v")!]).toEqual(values);
  });

  itArrow21("keeps BinaryView dictionary values sharing a view prefix", () => {
    const view = viewType("BinaryView");
    const enc = new TextEncoder();
    const dec = new TextDecoder();
    const values = ["aaaaaaaaaaaaa1", "aaaaaaaaaaaaa2"];
    const table = dictionaryTable(
      new arrow.Dictionary(view, new arrow.Int32()),
      values.map((word) => ({
        values: arrow.vectorFromArray([enc.encode(word)], view),
        indices: new Int32Array([0]),
      })),
    );
    const shared = sdk.shareDictionaries(table);
    const bytes =
      arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true);
    const roundtrip = arrow.tableFromIPC(bytes);
    expect(
      [...roundtrip.getChild("v")!].map((value) =>
        dec.decode(value as Uint8Array),
      ),
    ).toEqual(values);
  });

  itArrow21("handles Utf8View dictionaries with Int8 indices", () => {
    const view = viewType("Utf8View");
    const words = (batch: number, count: number) =>
      Array.from(
        { length: count },
        (_, i) => `aaaaaaaaaaaa-${batch}-${String(i).padStart(3, "0")}`,
      );
    const build = (count: number) =>
      dictionaryTable(
        new arrow.Dictionary(view, new arrow.Int8()),
        [0, 1].map((batch) => {
          const list = words(batch, count);
          return {
            values: arrow.vectorFromArray(list, view),
            indices: Int8Array.from(list, (_, i) => i),
          };
        }),
      );

    const fits = build(40);
    const shared = sdk.shareDictionaries(fits);
    const bytes =
      arrow.RecordBatchFileWriter.writeAll(shared).toUint8Array(true);
    const roundtrip = arrow.tableFromIPC(bytes);
    expect([...roundtrip.getChild("v")!]).toEqual([
      ...words(0, 40),
      ...words(1, 40),
    ]);

    expect(() => sdk.shareDictionaries(build(80))).toThrow(
      "more than Int8 indices can address",
    );
  });

  it("writes concatenated vector-built tables with an empty batch", async () => {
    const db = await lancedb.connect(tmpDir.name);
    const dictType = new arrow.Dictionary(new arrow.Utf8(), new arrow.Int32());
    const structType = new arrow.Struct([
      new arrow.Field("x", new arrow.Int32(), true),
    ]);
    const make = (words: string[]) =>
      new arrow.Table({
        word: arrow.vectorFromArray(words, dictType),
        meta: arrow.vectorFromArray(
          words.map(() => ({ x: 1 })),
          structType,
        ),
      });

    const table = await db.createTable("t", make(["a"]).concat(make([])));
    const out = await table.query().toArray();
    expect(out.map((r) => ({ word: r.word, meta: { x: r.meta?.x } }))).toEqual([
      { word: "a", meta: { x: 1 } },
    ]);

    const makeWithId = (words: string[], ids: number[]) =>
      new arrow.Table({
        id: arrow.vectorFromArray(ids, new arrow.Int32()),
        word: arrow.vectorFromArray(words, dictType),
      });

    const table2 = await db.createTable(
      "t2",
      makeWithId(["a"], [1])
        .concat(makeWithId([], []))
        .concat(makeWithId(["b"], [2])),
    );
    const out2 = (await table2.query().toArray())
      .map((r) => ({ id: r.id, word: r.word }))
      .sort((a, b) => a.id - b.id);
    expect(out2).toEqual([
      { id: 1, word: "a" },
      { id: 2, word: "b" },
    ]);
  });
});

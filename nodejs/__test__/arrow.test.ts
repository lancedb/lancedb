// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
import { spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as path from "node:path";
import * as vm from "node:vm";
import {
  Bool as PinnedBool,
  DateDay as PinnedDateDay,
  Decimal as PinnedDecimal,
  Field as PinnedField,
  FixedSizeList as PinnedFixedSizeList,
  Float32 as PinnedFloat32,
  IntervalYearMonth as PinnedIntervalYearMonth,
  LargeUtf8 as PinnedLargeUtf8,
  TimeSecond as PinnedTimeSecond,
  Union as PinnedUnion,
  UnionMode as PinnedUnionMode,
  vectorFromArray as pinnedVectorFromArray,
} from "apache-arrow";

import {
  type ApacheArrow,
  arrow15,
  arrowVersions,
  latestArrow,
} from "./arrow_versions";

import {
  Duration as CurrentDuration,
  Field as CurrentField,
  FixedSizeBinary as CurrentFixedSizeBinary,
  FixedSizeList as CurrentFixedSizeList,
  Float64 as CurrentFloat64,
  LargeBinary as CurrentLargeBinary,
  List as CurrentList,
  Schema as CurrentSchema,
  Struct as CurrentStruct,
  TimeMicrosecond as CurrentTimeMicrosecond,
  TimeMillisecond as CurrentTimeMillisecond,
  TimeNanosecond as CurrentTimeNanosecond,
  TimeSecond as CurrentTimeSecond,
  TimeUnit as CurrentTimeUnit,
  Timestamp as CurrentTimestamp,
  Type as CurrentType,
  Utf8 as CurrentUtf8,
  Vector as CurrentVector,
  convertToTable,
  tableFromIPC as currentTableFromIPC,
  dataTypeToJson,
  ensureNestedFieldsExist,
  extractVectorBuffer,
  fromBufferToRecordBatch,
  fromDataToBuffer,
  fromRecordBatchToBuffer,
  fromRecordBatchToStreamBuffer,
  fromTableToBuffer,
  fromTableToStreamBuffer,
  isBool,
  isDate,
  isDecimal,
  isDuration,
  isInterval,
  isIntoVector,
  isLargeUtf8,
  isMultiVector,
  isStruct,
  isTime,
  isTimestamp,
  isUnion,
  isUtf8,
  makeArrowTable,
  makeArrowTableInternal,
  makeEmptyTable,
  makeJsonField,
  materializeViewColumns,
} from "../lancedb/arrow";
import {
  EmbeddingFunction,
  FunctionOptions,
} from "../lancedb/embedding/embedding_function";
import { EmbeddingFunctionConfig } from "../lancedb/embedding/registry";
import { sanitizeTable } from "../lancedb/sanitize";

it("aligns integer-like column names in schema order", () => {
  const schema = new CurrentSchema(
    ["label", "10", "2"].map(
      (name) => new CurrentField(name, new CurrentUtf8()),
    ),
  );
  const table = makeArrowTable(
    [
      { "2": "a", "10": "b", label: "first" },
      { "2": "c", "10": "d", label: "second" },
    ],
    { schema },
  );
  expect(table.schema.fields.map((field) => field.name)).toEqual([
    "label",
    "10",
    "2",
  ]);
  expect(table.getChildAt(0)?.get(0)).toBe("first");
  expect(table.getChildAt(1)?.get(1)).toBe("d");
  expect(table.getChildAt(2)?.get(0)).toBe("a");
});

it("creates a nullable JSON field with the Arrow extension metadata", () => {
  const field = makeJsonField("metadata");

  expect(field.name).toBe("metadata");
  expect(field.type).toEqual(new arrow15.Utf8());
  expect(field.nullable).toBe(true);
  expect(field.metadata).toEqual(
    new Map([["ARROW:extension:name", "arrow.json"]]),
  );
});

it("serializes timestamp and duration units the way Lance parses them", () => {
  expect(dataTypeToJson(new CurrentTimestamp(CurrentTimeUnit.SECOND))).toEqual({
    type: "timestamp:s:-",
  });
  expect(
    dataTypeToJson(new CurrentTimestamp(CurrentTimeUnit.MILLISECOND, "UTC")),
  ).toEqual({ type: "timestamp:ms:UTC" });
  expect(
    dataTypeToJson(new CurrentTimestamp(CurrentTimeUnit.MICROSECOND, "+08:00")),
  ).toEqual({ type: "timestamp:us:+08:00" });
  expect(
    dataTypeToJson(new CurrentTimestamp(CurrentTimeUnit.NANOSECOND)),
  ).toEqual({ type: "timestamp:ns:-" });

  expect(dataTypeToJson(new CurrentDuration(CurrentTimeUnit.SECOND))).toEqual({
    type: "duration:s",
  });
  expect(
    dataTypeToJson(new CurrentDuration(CurrentTimeUnit.MILLISECOND)),
  ).toEqual({ type: "duration:ms" });
  expect(
    dataTypeToJson(new CurrentDuration(CurrentTimeUnit.MICROSECOND)),
  ).toEqual({ type: "duration:us" });
  expect(
    dataTypeToJson(new CurrentDuration(CurrentTimeUnit.NANOSECOND)),
  ).toEqual({ type: "duration:ns" });
});

it("serializes FixedSizeBinary, Time, LargeList, and view types for Lance", () => {
  expect(dataTypeToJson(new CurrentFixedSizeBinary(4))).toEqual({
    type: "fixed_size_binary",
    length: 4,
  });
  expect(dataTypeToJson(new CurrentTimeSecond())).toEqual({
    type: "time32:s",
  });
  expect(dataTypeToJson(new CurrentTimeMillisecond())).toEqual({
    type: "time32:ms",
  });
  expect(dataTypeToJson(new CurrentTimeMicrosecond())).toEqual({
    type: "time64:us",
  });
  expect(dataTypeToJson(new CurrentTimeNanosecond())).toEqual({
    type: "time64:ns",
  });

  if ("LargeList" in CurrentType) {
    const largeList = new latestArrow.LargeList(
      new latestArrow.Field("item", new latestArrow.Int32(), true),
    );
    expect(dataTypeToJson(largeList as unknown as CurrentList)).toEqual({
      type: "large_list",
      fields: [
        {
          name: "item",
          type: { type: "int32" },
          nullable: true,
          metadata: {},
        },
      ],
    });
  }
  expect(
    dataTypeToJson(new latestArrow.Utf8View() as unknown as CurrentUtf8),
  ).toEqual({ type: "string_view" });
  expect(
    dataTypeToJson(
      new latestArrow.BinaryView() as unknown as CurrentLargeBinary,
    ),
  ).toEqual({ type: "binary_view" });
});

it("serializes nested field metadata as plain objects in dataTypeToJson", () => {
  const listType = new CurrentList(
    new CurrentField(
      "item",
      new CurrentFloat64(),
      true,
      new Map([
        ["unit", "meters"],
        ["__proto__", "literal-key"],
      ]),
    ),
  );
  const structType = new CurrentStruct([
    new CurrentField(
      "nested",
      new CurrentFixedSizeList(
        2,
        new CurrentField(
          "element",
          new CurrentFloat64(),
          false,
          new Map([["scale", "1.0"]]),
        ),
      ),
      true,
      new Map([["role", "coords"]]),
    ),
    new CurrentField("plain", new CurrentUtf8(), true),
  ]);

  const serializedList = JSON.parse(JSON.stringify(dataTypeToJson(listType)));
  expect(serializedList).toEqual({
    type: "list",
    fields: [
      {
        name: "item",
        type: { type: "double" },
        nullable: true,
        metadata: Object.fromEntries([
          ["unit", "meters"],
          ["__proto__", "literal-key"],
        ]),
      },
    ],
  });
  expect(
    Object.prototype.hasOwnProperty.call(
      serializedList.fields[0].metadata,
      "__proto__",
    ),
  ).toBe(true);

  const serializedStruct = JSON.parse(
    JSON.stringify(dataTypeToJson(structType)),
  );
  expect(serializedStruct).toEqual({
    type: "struct",
    fields: [
      {
        name: "nested",
        type: {
          type: "fixed_size_list",
          length: 2,
          fields: [
            {
              name: "element",
              type: { type: "double" },
              nullable: false,
              metadata: { scale: "1.0" },
            },
          ],
        },
        nullable: true,
        metadata: { role: "coords" },
      },
      {
        name: "plain",
        type: { type: "string" },
        nullable: true,
        metadata: {},
      },
    ],
  });

  const invalidMetadataList = new CurrentList(
    new CurrentField(
      "item",
      new CurrentFloat64(),
      true,
      new Map([["bad", 123 as unknown as string]]),
    ),
  );
  expect(() => dataTypeToJson(invalidMetadataList)).toThrow(
    "Expected metadata, if present, to be a Map<string, string> but it had non-string keys or values",
  );
});

it("allows JSON fields to be non-nullable", () => {
  expect(makeJsonField("metadata", false).nullable).toBe(false);
});

it("classifies single and multi-vector inputs including promised vectors", () => {
  const promised = Promise.resolve([1, 2]);
  const typed = new Float32Array([1, 2]);

  expect(isIntoVector([1, 2])).toBe(true);
  expect(isIntoVector([])).toBe(true);
  expect(isIntoVector(typed)).toBe(true);
  expect(isIntoVector(promised)).toBe(true);

  expect(isMultiVector([1, 2])).toBe(false);
  expect(isMultiVector([])).toBe(false);
  expect(isMultiVector(typed)).toBe(false);
  expect(isMultiVector(promised)).toBe(false);

  expect(
    isMultiVector([
      [1, 2],
      [3, 4],
    ]),
  ).toBe(true);
  expect(
    isIntoVector([
      [1, 2],
      [3, 4],
    ]),
  ).toBe(false);

  expect(isMultiVector([typed, new Float32Array([3, 4])])).toBe(true);
  expect(isIntoVector([typed, new Float32Array([3, 4])])).toBe(false);

  expect(isMultiVector([promised, Promise.resolve([3, 4])])).toBe(true);
  expect(isIntoVector([promised, Promise.resolve([3, 4])])).toBe(false);

  const foreignPromise = vm.runInNewContext("Promise.resolve([1, 2])");
  expect(isIntoVector(foreignPromise)).toBe(true);
  expect(isMultiVector([foreignPromise, [3, 4]])).toBe(true);
  expect(isIntoVector([foreignPromise, [3, 4]])).toBe(false);

  const foreignF32 = vm.runInNewContext("new Float32Array([1, 2])");
  const foreignF64 = vm.runInNewContext("new Float64Array([1.5, 2.5])");
  const foreignU8 = vm.runInNewContext("new Uint8Array([1, 2])");
  expect(isIntoVector(foreignF32)).toBe(true);
  expect(isIntoVector(foreignF64)).toBe(true);
  expect(isIntoVector(foreignU8)).toBe(true);
  expect(isMultiVector([foreignF32, foreignF32])).toBe(true);
  expect(isIntoVector([foreignF32, foreignF32])).toBe(false);
  expect(isIntoVector({ [Symbol.toStringTag]: "Float32Array" })).toBe(false);

  expect(extractVectorBuffer(foreignF32)).toBeNull();
  const extractedF64 = extractVectorBuffer(foreignF64);
  expect(extractedF64?.dtype).toBe("float64");
  expect(extractedF64?.data).toBeInstanceOf(Uint8Array);
  expect(
    new Float64Array(
      extractedF64!.data.buffer,
      extractedF64!.data.byteOffset,
      extractedF64!.data.byteLength / 8,
    ),
  ).toEqual(new Float64Array([1.5, 2.5]));

  const extractedU8 = extractVectorBuffer(foreignU8);
  expect(extractedU8?.dtype).toBe("uint8");
  expect(extractedU8?.data).toBeInstanceOf(Uint8Array);
  expect(Array.from(extractedU8!.data)).toEqual([1, 2]);

  if (
    typeof (globalThis as Record<string, unknown>).Float16Array === "function"
  ) {
    const foreignF16 = vm.runInNewContext("new Float16Array([1.0, 2.0])");
    expect(isIntoVector(foreignF16)).toBe(true);
    expect(isMultiVector([foreignF16, foreignF16])).toBe(true);
    const extractedF16 = extractVectorBuffer(foreignF16);
    expect(extractedF16?.dtype).toBe("float16");
    expect(extractedF16?.data).toBeInstanceOf(Uint8Array);
    expect(extractedF16?.data.byteLength).toBe(4);
  }
});

it("matches only the intended Arrow DataType in exported type guards", () => {
  const utf8 = new CurrentUtf8();
  const structType = new CurrentStruct([]);

  expect(isUtf8(utf8)).toBe(true);
  expect(isStruct(structType)).toBe(true);

  const guards: Array<[string, (v: unknown) => boolean, unknown]> = [
    ["isLargeUtf8", isLargeUtf8, new PinnedLargeUtf8()],
    ["isBool", isBool, new PinnedBool()],
    ["isDecimal", isDecimal, new PinnedDecimal(2, 10)],
    ["isDate", isDate, new PinnedDateDay()],
    ["isTime", isTime, new PinnedTimeSecond()],
    ["isTimestamp", isTimestamp, new CurrentTimestamp(CurrentTimeUnit.SECOND)],
    ["isInterval", isInterval, new PinnedIntervalYearMonth()],
    ["isDuration", isDuration, new CurrentDuration(CurrentTimeUnit.SECOND)],
    [
      "isUnion",
      isUnion,
      new PinnedUnion(
        PinnedUnionMode.Dense,
        [0],
        [new PinnedField("a", utf8, true)],
      ),
    ],
  ];

  for (const [, guard, sample] of guards) {
    expect(guard(sample)).toBe(true);
    expect(guard(utf8)).toBe(false);
    expect(guard(structType)).toBe(false);
  }

  // Trailing-null FixedSizeList<Utf8> exercises fillerValue(new Utf8()), which
  // previously misclassified Utf8 as Bool and filled with `false` instead of `null`.
  const schema = new CurrentSchema([
    new CurrentField(
      "tags",
      new CurrentFixedSizeList(2, new CurrentField("item", utf8, true)),
      true,
    ),
  ]);
  const table = makeArrowTable([{ tags: ["a", "b"] }, { tags: null }], {
    schema,
  });
  expect(table.numRows).toBe(2);
  expect(Array.from(table.getChild("tags")!.get(0)!)).toEqual(["a", "b"]);
  expect(table.getChild("tags")!.get(1)).toBeNull();
});

// biome-ignore lint/suspicious/noExplicitAny: skip
function sampleRecords(): Array<Record<string, any>> {
  return [
    {
      binary: Buffer.alloc(5),
      boolean: false,
      number: 7,
      string: "hello",
      struct: { x: 0, y: 0 },
      list: ["anime", "action", "comedy"],
    },
  ];
}

it("serializes an Arrow Table created in another JavaScript realm", async () => {
  const context = vm.createContext({
    TextDecoder,
    TextEncoder,
    console,
    setTimeout,
    clearTimeout,
  });
  vm.runInContext(
    fs.readFileSync(
      require.resolve("apache-arrow-15/Arrow.es2015.min"),
      "utf8",
    ),
    context,
  );
  const foreignTable: unknown = vm.runInContext(
    "Arrow.tableFromArrays({ id: new Int32Array([1, 2, 3]), text: ['foo', 'bar', 'baz'] })",
    context,
  );

  const foreignMetadata = (
    foreignTable as { schema: { metadata: Map<string, string> } }
  ).schema.metadata;
  expect(foreignMetadata).not.toBeInstanceOf(Map);

  const buf = await fromDataToBuffer(
    foreignTable as Parameters<typeof fromDataToBuffer>[0],
  );
  const actual = currentTableFromIPC(buf);

  expect(actual.numRows).toBe(3);
  expect(actual.getChild("id")?.toJSON()).toEqual([1, 2, 3]);
  expect(actual.getChild("text")?.toJSON()).toEqual(["foo", "bar", "baz"]);
});

it("preserves field metadata from a provided schema", async function () {
  const jsonMetadata = new Map([["ARROW:extension:name", "lance.json"]]);
  const schema = new CurrentSchema([
    new CurrentField("meta", new CurrentLargeBinary(), true, jsonMetadata),
  ]);

  const table = makeArrowTable(
    [{ meta: Buffer.from(JSON.stringify({ source: "test" })) }],
    { schema },
  );

  expect(table.schema.fields[0].metadata).toEqual(jsonMetadata);

  const roundTripped = currentTableFromIPC(await fromTableToBuffer(table));
  expect(roundTripped.schema.fields[0].metadata).toEqual(jsonMetadata);
});

it("merges 200k leading nulls in linear time", () => {
  const child = path.join(__dirname, "fixtures/infer_schema_child.js");
  const result = spawnSync(
    process.execPath,
    [child, path.join(__dirname, ".."), "200000"],
    { timeout: 30_000, encoding: "utf8" },
  );
  expect(result.signal).toBeNull();
  expect(result.status).toBe(0);
  const { ms, type } = JSON.parse(result.stdout);
  expect(type).toBe("Float64");
  expect(ms).toBeLessThan(2_000);
}, 60_000);

describe.each(arrowVersions)("Arrow %#", (arrow: ApacheArrow) => {
  const {
    Schema,
    Field,
    Binary,
    Bool,
    Utf8,
    Float64,
    Struct,
    List,
    Map_,
    Int16,
    Int32,
    Int64,
    Float,
    Float16,
    Float32,
    FixedSizeList,
    Precision,
    Timestamp,
    TimestampMillisecond,
    TimeUnit,
    DateDay,
    DateMillisecond,
    tableFromIPC,
    DataType,
    Dictionary,
    RecordBatch: ArrowRecordBatch,
    Table: ArrowTable,
    Uint8: ArrowUint8,
    makeData: arrowMakeData,
    vectorFromArray,
    // biome-ignore lint/suspicious/noExplicitAny: <explanation>
  } = <any>arrow;
  type Schema = ApacheArrow["Schema"];
  type Table = ApacheArrow["Table"];

  function expectValidMapField(
    // biome-ignore lint/suspicious/noExplicitAny: Arrow Field types vary across supported versions
    field: any,
  ): void {
    expect(DataType.isMap(field.type)).toBe(true);
    expect(field.type.keysSorted).toBe(true);
    expect(field.type.children).toHaveLength(1);

    const entries = field.type.children[0];
    expect(entries.name).toBe("entries");
    expect(entries.nullable).toBe(false);
    expect(DataType.isStruct(entries.type)).toBe(true);
    expect(entries.type.children).toHaveLength(2);

    const [key, value] = entries.type.children;
    expect([key.name, value.name]).toEqual(["key", "value"]);
    expect(key.nullable).toBe(false);
    expect(DataType.isUtf8(key.type)).toBe(true);
    expect(value.nullable).toBe(true);
    expect(DataType.isInt(value.type)).toBe(true);
    expect(value.type.bitWidth).toBe(32);
    expect(value.type.isSigned).toBe(true);
  }

  // Helper method to verify various ways to create a table
  async function checkTableCreation(
    tableCreationMethod: (
      records: Record<string, unknown>[],
      recordsReversed: Record<string, unknown>[],
      schema: Schema,
    ) => Promise<Table>,
    infersTypes: boolean,
  ): Promise<void> {
    const records = sampleRecords();
    const recordsReversed = [
      {
        list: ["anime", "action", "comedy"],
        struct: { x: 0, y: 0 },
        string: "hello",
        number: 7,
        boolean: false,
        binary: Buffer.alloc(5),
      },
    ];
    const schema = new Schema([
      new Field("binary", new Binary(), false),
      new Field("boolean", new Bool(), false),
      new Field("number", new Float64(), false),
      new Field("string", new Utf8(), false),
      new Field(
        "struct",
        new Struct([
          new Field("x", new Float64(), false),
          new Field("y", new Float64(), false),
        ]),
      ),
      new Field("list", new List(new Field("item", new Utf8(), false)), false),
    ]);
    const table = (await tableCreationMethod(
      records,
      recordsReversed,
      schema,
      // biome-ignore lint/suspicious/noExplicitAny: <explanation>
    )) as any;

    // We expect deterministic ordering of the fields
    expect(table.schema.names).toEqual(schema.names);

    schema.fields.forEach(
      (
        // biome-ignore lint/suspicious/noExplicitAny: <explanation>
        field: { name: any; type: { toString: () => any } },
        idx: string | number,
      ) => {
        const actualField = table.schema.fields[idx];
        // Type inference always assumes nullable=true
        if (infersTypes) {
          expect(actualField.nullable).toBe(true);
        } else {
          expect(actualField.nullable).toBe(false);
        }
        expect(table.getChild(field.name)?.type.toString()).toEqual(
          field.type.toString(),
        );
        expect(table.getChildAt(idx)?.type.toString()).toEqual(
          field.type.toString(),
        );
      },
    );
  }

  describe("The function makeArrowTable", function () {
    it("accepts snake_case embedding metadata like camelCase", function () {
      const spellings = [
        // biome-ignore lint/style/useNamingConvention: the Python wire spelling
        { source_column: "text", vector_column: "vector" },
        { sourceColumn: "text", vectorColumn: "vector" },
      ];
      for (const columns of spellings) {
        const schema = new Schema(
          [
            new Field("text", new Utf8(), false),
            new Field(
              "vector",
              new FixedSizeList(3, new Field("item", new Float32(), true)),
              false,
            ),
          ],
          new Map([
            [
              "embedding_functions",
              JSON.stringify([{ name: "mock", model: {}, ...columns }]),
            ],
          ]),
        );
        // The vector field is non-nullable and absent from the data; only a
        // recognized embedding config makes that acceptable.
        const table = makeArrowTable([{ text: "hello" }], { schema });
        expect(table.numRows).toBe(1);
      }
    });

    it("will use data types from a provided schema instead of inference", async function () {
      const schema = new Schema([
        new Field("a", new Int32(), false),
        new Field("b", new Float32(), true),
        new Field("c", new FixedSizeList(3, new Field("item", new Float16()))),
        new Field("d", new Int64(), true),
      ]);
      const table = makeArrowTable(
        [
          { a: 1, b: 2, c: [1, 2, 3], d: 9 },
          { a: 4, b: 5, c: [4, 5, 6], d: 10 },
          { a: 7, b: 8, c: [7, 8, 9], d: null },
        ],
        { schema },
      );

      const buf = await fromTableToBuffer(table);
      expect(buf.byteLength).toBeGreaterThan(0);

      const actual = tableFromIPC(buf);
      expect(actual.numRows).toBe(3);
      const actualSchema = actual.schema;
      expect(actualSchema).toEqual(schema);
      expect(table.getChild("a")?.toJSON()).toEqual([1, 4, 7]);
      expect(table.getChild("b")?.toJSON()).toEqual([2, 5, 8]);
      expect(table.getChild("d")?.toJSON()).toEqual([9n, 10n, null]);
    });

    it("will use a provided FixedSizeList schema with typed array values", function () {
      const schema = new Schema([
        new Field("text", new Utf8(), false),
        new Field(
          "vector",
          new FixedSizeList(3, new Field("item", new Float32(), false)),
          false,
        ),
      ]);

      const table = makeArrowTable(
        [
          {
            text: "foo",
            vector: new Float32Array([1, 2, 3]),
          },
        ],
        { schema },
      );

      expect(table.getChild("text")?.toJSON()).toEqual(["foo"]);
      expect(
        table
          .getChild("vector")
          ?.toJSON()
          .map((value) => value.toJSON()),
      ).toEqual([[1, 2, 3]]);
    });

    it("will assume the column `vector` is FixedSizeList<Float32> by default", async function () {
      const schema = new Schema([
        new Field("a", new Float(Precision.DOUBLE), true),
        new Field("b", new Int64(), true),
        new Field(
          "vector",
          new FixedSizeList(
            3,
            new Field("item", new Float(Precision.SINGLE), true),
          ),
          true,
        ),
      ]);
      const table = makeArrowTable([
        { a: 1, b: 2n, vector: [1, 2, 3] },
        { a: 4, b: 5n, vector: [4, 5, 6] },
        { a: 7, b: 8n, vector: [7, 8, 9] },
      ]);

      const buf = await fromTableToBuffer(table);
      expect(buf.byteLength).toBeGreaterThan(0);

      const actual = tableFromIPC(buf);
      expect(actual.numRows).toBe(3);
      const actualSchema = actual.schema;
      expect(actualSchema).toEqual(schema);

      expect(table.getChild("a")?.toJSON()).toEqual([1, 4, 7]);
      expect(table.getChild("b")?.toJSON()).toEqual([2n, 5n, 8n]);
      expect(
        table
          .getChild("vector")
          ?.toJSON()
          .map((v) => v.toJSON()),
      ).toEqual([
        [1, 2, 3],
        [4, 5, 6],
        [7, 8, 9],
      ]);
    });

    it("can support multiple vector columns", async function () {
      const schema = new Schema([
        new Field("a", new Float(Precision.DOUBLE), true),
        new Field("b", new Float(Precision.DOUBLE), true),
        new Field(
          "vec1",
          new FixedSizeList(3, new Field("item", new Float16(), true)),
          true,
        ),
        new Field(
          "vec2",
          new FixedSizeList(3, new Field("item", new Float64(), true)),
          true,
        ),
      ]);
      const table = makeArrowTable(
        [
          { a: 1, b: 2, vec1: [1, 2, 3], vec2: [2, 4, 6] },
          { a: 4, b: 5, vec1: [4, 5, 6], vec2: [8, 10, 12] },
          { a: 7, b: 8, vec1: [7, 8, 9], vec2: [14, 16, 18] },
        ],
        {
          vectorColumns: {
            vec1: { type: new Float16() },
            vec2: { type: new Float64() },
          },
        },
      );

      const buf = await fromTableToBuffer(table);
      expect(buf.byteLength).toBeGreaterThan(0);

      const actual = tableFromIPC(buf);
      expect(actual.numRows).toBe(3);
      const actualSchema = actual.schema;
      expect(actualSchema).toEqual(schema);
    });

    it("will detect vector columns when name contains 'vector' or 'embedding'", async function () {
      // Test various naming patterns that should be detected as vector columns
      const floatVectorTable = makeArrowTable([
        {
          // Float vectors (use decimal values to ensure they're treated as floats)
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          user_vector: [1.1, 2.2],
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          text_embedding: [3.3, 4.4],
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          doc_embeddings: [5.5, 6.6],
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          my_vector_field: [7.7, 8.8],
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          embedding_model: [9.9, 10.1],
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          VECTOR_COL: [11.1, 12.2], // uppercase
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          Vector_Mixed: [13.3, 14.4], // mixed case
        },
      ]);

      // Check that columns with 'vector' or 'embedding' in name are converted to FixedSizeList
      const floatVectorColumns = [
        "user_vector",
        "text_embedding",
        "doc_embeddings",
        "my_vector_field",
        "embedding_model",
        "VECTOR_COL",
        "Vector_Mixed",
      ];

      for (const columnName of floatVectorColumns) {
        expect(
          DataType.isFixedSizeList(floatVectorTable.getChild(columnName)?.type),
        ).toBe(true);
        // Check that float vectors use Float32 by default
        expect(
          floatVectorTable
            .getChild(columnName)
            ?.type.children[0].type.toString(),
        ).toEqual(new Float32().toString());
      }

      // Test that regular integer arrays still get treated as float vectors
      // (since JavaScript doesn't distinguish integers from floats at runtime)
      const integerArrayTable = makeArrowTable([
        {
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          vector_int: [1, 2], // Regular array with integers - should be Float32
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          embedding_int: [3, 4], // Regular array with integers - should be Float32
        },
      ]);

      const integerArrayColumns = ["vector_int", "embedding_int"];

      for (const columnName of integerArrayColumns) {
        expect(
          DataType.isFixedSizeList(
            integerArrayTable.getChild(columnName)?.type,
          ),
        ).toBe(true);
        // Regular integer arrays should use Float32 (avoiding false positives)
        expect(
          integerArrayTable
            .getChild(columnName)
            ?.type.children[0].type.toString(),
        ).toEqual(new Float32().toString());
      }

      // Test normal list should NOT be converted to FixedSizeList
      const normalListTable = makeArrowTable([
        {
          // biome-ignore lint/style/useNamingConvention: Testing vector column detection patterns
          normal_list: [15.5, 16.6], // should NOT be detected as vector
        },
      ]);

      expect(
        DataType.isFixedSizeList(normalListTable.getChild("normal_list")?.type),
      ).toBe(false);
      expect(
        DataType.isList(normalListTable.getChild("normal_list")?.type),
      ).toBe(true);
    });

    it("will allow different vector column types", async function () {
      const table = makeArrowTable([{ fp16: [1], fp32: [1], fp64: [1] }], {
        vectorColumns: {
          fp16: { type: new Float16() },
          fp32: { type: new Float32() },
          fp64: { type: new Float64() },
        },
      });

      expect(table.getChild("fp16")?.type.children[0].type.toString()).toEqual(
        new Float16().toString(),
      );
      expect(table.getChild("fp32")?.type.children[0].type.toString()).toEqual(
        new Float32().toString(),
      );
      expect(table.getChild("fp64")?.type.children[0].type.toString()).toEqual(
        new Float64().toString(),
      );
    });

    it("will infer FixedSizeList<Float32> from Float32Array values", async function () {
      const table = makeArrowTable([
        { id: "a", vector: new Float32Array([0.1, 0.2, 0.3]) },
        { id: "b", vector: new Float32Array([0.4, 0.5, 0.6]) },
      ]);

      expect(DataType.isFixedSizeList(table.getChild("vector")?.type)).toBe(
        true,
      );
      const vectorType = table.getChild("vector")?.type;
      expect(vectorType.listSize).toBe(3);
      expect(vectorType.children[0].type.toString()).toEqual(
        new Float32().toString(),
      );
    });

    it("will infer Timestamp<MILLISECOND> from Date values", function () {
      const first = new Date("2024-01-02T03:04:05.678Z");
      const table = makeArrowTable([
        { id: "a", created: first },
        { id: "b", created: null },
        { id: "c", created: new Date(0) },
      ]);

      const created = table.getChild("created");
      expect(created?.type.toString()).toEqual(
        new TimestampMillisecond().toString(),
      );
      expect(Number(created?.get(0))).toBe(first.getTime());
      expect(created?.get(1)).toBeNull();
      expect(Number(created?.get(2))).toBe(0);
      expect(() =>
        makeArrowTable([{ created: first }, { created: "yesterday" }]),
      ).toThrow("Failed to infer schema for data.");
    });

    // Arrow 15 rounds the high 32 bits of a negative timestamp toward zero, so
    // it comes back 2^32 ms late.  CI resolves `apache-arrow` to 19 and later;
    // swap in 15 to see these fail without the workaround.
    it("preserves dates before 1970 through IPC", async function () {
      const dates = [
        new Date(-1),
        null,
        new Date("1890-06-15T12:00:00.000Z"),
        new Date("2024-01-02T03:04:05.678Z"),
      ];
      const millis = dates.map((d) => (d === null ? null : d.getTime()));
      const read = (table: Awaited<ReturnType<typeof currentTableFromIPC>>) =>
        dates.map((_, i) => {
          const value = table.getChild("created")?.get(i);
          return value === null ? null : Number(value);
        });

      const inferred = currentTableFromIPC(
        await fromDataToBuffer(dates.map((created) => ({ created }))),
      );
      expect(read(inferred)).toEqual(millis);

      const schema = new Schema([
        new Field("created", new TimestampMillisecond(), true),
      ]);
      const withSchema = currentTableFromIPC(
        await fromDataToBuffer(
          dates.map((created) => ({ created })),
          undefined,
          schema,
        ),
      );
      expect(read(withSchema)).toEqual(millis);
    });

    it("preserves dates before 1970 inside lists and structs through IPC", async function () {
      const early = new Date(-1);
      const older = new Date("1890-06-15T12:00:00.000Z");
      const late = new Date("2024-01-02T03:04:05.678Z");
      const rows = [
        {
          events: [early, null, late],
          nested: [[older], [], [early, late]],
          info: { at: older, history: [early] },
        },
        {
          events: null,
          nested: [[late]],
          info: { at: null, history: [] },
        },
        {
          events: [],
          nested: null,
          info: { at: late, history: [older, late] },
        },
      ];
      // biome-ignore lint/suspicious/noExplicitAny: nested Arrow values
      const plain = (value: any): unknown => {
        if (value === null || value === undefined) return null;
        if (typeof value === "bigint" || typeof value === "number") {
          return Number(value);
        }
        if (value instanceof Date) return value.getTime();
        if (Array.isArray(value)) return value.map(plain);
        // Arrow lists and struct rows both turn into plain JS with toJSON.
        if (typeof value.toJSON === "function") return plain(value.toJSON());
        return Object.fromEntries(
          Object.entries(value).map(([key, item]) => [key, plain(item)]),
        );
      };

      const result = currentTableFromIPC(await fromDataToBuffer(rows));
      for (const column of ["events", "nested", "info"] as const) {
        expect(
          rows.map((_, i) => plain(result.getChild(column)?.get(i))),
        ).toEqual(rows.map((row) => plain(row[column])));
      }
    });

    // On every Arrow version this also fails if a Date-bearing shape stops
    // going through the signed timestamp writer.
    it("rejects an Invalid Date instead of storing a wrong timestamp", function () {
      const invalid = new Date("not a date");
      const message = "Cannot store an Invalid Date in a timestamp column";
      for (const row of [
        { created: invalid },
        { events: [invalid] },
        { nested: [[invalid]] },
        { info: { at: invalid } },
        { info: { history: [invalid] } },
      ]) {
        expect(() => makeArrowTable([row])).toThrow(message);
      }
      const schema = new Schema([
        new Field("created", new TimestampMillisecond(), true),
        new Field(
          "events",
          new List(new Field("item", new TimestampMillisecond(), true)),
          true,
        ),
      ]);
      expect(() => makeArrowTable([{ created: invalid }], { schema })).toThrow(
        message,
      );
      expect(() => makeArrowTable([{ events: [invalid] }], { schema })).toThrow(
        message,
      );
    });

    it("will infer a list, not a vector, for dates in a vector-named column", function () {
      const date = new Date("2024-01-02T03:04:05.678Z");
      const table = makeArrowTable([{ ["embedding_dates"]: [date, date] }]);
      const column = table.getChild("embedding_dates");
      expect(DataType.isList(column?.type)).toBe(true);
      expect(Number(column?.get(0).get(1))).toBe(date.getTime());
    });

    it("keeps epoch numbers and typed arrays working in timestamp columns", async function () {
      const schema = new Schema([
        new Field("at", new TimestampMillisecond(), true),
        new Field(
          "stamps",
          new List(new Field("item", new TimestampMillisecond(), true)),
          true,
        ),
      ]);
      const rows = [
        { at: new Date(-1), stamps: [0, -1, new Date(-2), null] },
        { at: -3, stamps: Float64Array.from([5, -6]) },
        { at: -4n, stamps: null },
        { at: null, stamps: [] },
      ];
      const result = currentTableFromIPC(
        await fromDataToBuffer(rows, undefined, schema),
      );
      const numbers = (column: string) =>
        rows.map((_, i) => {
          const value = result.getChild(column)?.get(i);
          if (value === null) return null;
          return typeof value === "bigint" || typeof value === "number"
            ? Number(value)
            : [...value].map((item) => (item === null ? null : Number(item)));
        });
      expect(numbers("at")).toEqual([-1, -3, -4, null]);
      expect(numbers("stamps")).toEqual([[0, -1, -2, null], [5, -6], null, []]);
    });

    it("stores dates exactly in every timestamp unit", async function () {
      const iso = [
        "2026-12-11T10:00:00.123Z",
        "2024-01-02T03:04:05.000Z",
        "1969-12-31T23:59:59.999Z",
        "1890-06-15T12:00:00.500Z",
      ];
      const dates = iso.map((text) => new Date(text));
      const millis = dates.map((date) => BigInt(date.getTime()));
      const expected = {
        // Rounded down, also before 1970
        [TimeUnit.SECOND]: [1796983200n, 1704164645n, -1n, -2510222400n],
        [TimeUnit.MILLISECOND]: millis,
        [TimeUnit.MICROSECOND]: millis.map((value) => value * 1_000n),
        [TimeUnit.NANOSECOND]: millis.map((value) => value * 1_000_000n),
      };
      // The 64-bit values as written, since reading a row converts them back
      // to (imprecise) milliseconds. Arrow 15 and 16 expose them as Int32Array.
      // biome-ignore lint/suspicious/noExplicitAny: Arrow Data
      const stored = (data: any) => {
        const { buffer, byteOffset, byteLength } = data.values;
        const bytes = new Uint8Array(buffer, byteOffset, byteLength).slice();
        return [...new BigInt64Array(bytes.buffer)].slice(0, data.length);
      };

      for (const [unit, values] of Object.entries(expected)) {
        for (const timezone of [null, "UTC"]) {
          const type = new Timestamp(Number(unit), timezone);
          const schema = new Schema([
            new Field("at", type, true),
            new Field("list", new List(new Field("item", type, true)), true),
            new Field(
              "fixed",
              new FixedSizeList(2, new Field("item", type, true)),
              true,
            ),
            new Field(
              "info",
              new Struct([new Field("number", type, true)]),
              true,
            ),
          ]);
          const fixedRows = [
            dates.slice(0, 2),
            null,
            dates.slice(2),
            [undefined, null],
          ];
          const rows = dates.map((at, i) => ({
            at,
            list: [at],
            fixed: fixedRows[i],
            info: { number: at.getTime() },
          }));
          const result = currentTableFromIPC(
            await fromDataToBuffer(rows, undefined, schema),
          );
          const [at, list, fixed, info] = result.batches[0].data.children;
          expect(stored(at)).toEqual(values);
          expect(stored(list.children[0])).toEqual(values);
          expect(fixed.nullCount).toBe(1);
          expect(fixed.children[0].length).toBe(8);
          expect(fixed.children[0].getValid(6)).toBe(false);
          expect(fixed.children[0].getValid(7)).toBe(false);
          const ticks = stored(fixed.children[0]);
          expect([...ticks.slice(0, 2), ...ticks.slice(4, 6)]).toEqual(values);
          expect(stored(info.children[0])).toEqual(values);
          expect(() =>
            makeArrowTable([{ at: new Date("not a date") }], { schema }),
          ).toThrow("Cannot store an Invalid Date in a timestamp column");
        }
      }
    });

    it.each([
      { value: new Date("2500-01-01T00:00:00Z"), unit: TimeUnit.NANOSECOND },
      { value: -9_223_372_036_855, unit: TimeUnit.NANOSECOND },
      { value: 1n << 63n, unit: TimeUnit.MILLISECOND },
    ])("rejects out-of-range timestamp values ($value)", ({ value, unit }) => {
      const schema = new Schema([new Field("at", new Timestamp(unit), true)]);
      expect(() => makeArrowTable([{ at: value }], { schema })).toThrow(
        /out of range/,
      );
    });

    it("keeps exact nanoseconds when a list also contains fractional milliseconds", () => {
      const type = new Timestamp(TimeUnit.NANOSECOND, "UTC");
      const schema = new Schema([
        new Field("times", new List(new Field("item", type, true)), true),
      ]);
      const ms = 1_700_000_000_123;
      const fraction = ms + 0.5;
      const child = (values: (number | Date | null)[]) =>
        makeArrowTable([{ times: values }], { schema }).batches[0].data
          .children[0].children[0];
      const ticks = (data: ReturnType<typeof child>, i: number) =>
        new DataView(data.values.buffer, data.values.byteOffset).getBigInt64(
          i * 8,
          true,
        );
      const fractionalTicks = ticks(child([fraction]), 0);
      const mixed = child([fraction, ms, null, new Date(-ms), fraction]);
      expect(mixed.getValid(2)).toBe(false);
      expect(ticks(mixed, 0)).toBe(fractionalTicks);
      expect(ticks(mixed, 1)).toBe(BigInt(ms) * 1_000_000n);
      expect(ticks(mixed, 3)).toBe(BigInt(-ms) * 1_000_000n);
      expect(ticks(mixed, 4)).toBe(fractionalTicks);
    });

    it("keeps missing timestamps null on the fractional builder path", () => {
      const item = new Field("item", new Timestamp(TimeUnit.NANOSECOND), false);
      const schema = new Schema([
        new Field("dates", new FixedSizeList(2, item), true),
      ]);
      const table = makeArrowTable([{ dates: [undefined, 0.5] }], { schema });
      const child = table.batches[0].data.children[0].children[0];
      expect(child.getValid(0)).toBe(false);
      expect(child.getValid(1)).toBe(true);
    });

    it("checks fixed timestamp widths before flattening nested lists", () => {
      const item = new Field("item", new Timestamp(TimeUnit.SECOND), true);
      const pairs = new List(
        new Field("pair", new FixedSizeList(2, item), true),
      );
      const schema = new Schema([new Field("dates", pairs, true)]);
      expect(() =>
        makeArrowTable([{ dates: [[0], [1, 2, 3]] }], { schema }),
      ).toThrow(/length 2.*column 'dates'.*length 1 at row 0/);
    });

    it("rejects overflowing timestamps even when other values use Arrow's builder", () => {
      const schema = new Schema([
        new Field("at", new Timestamp(TimeUnit.NANOSECOND), true),
      ]);
      const rows = [{ at: 0.5 }, { at: new Date("2500-01-01T00:00:00Z") }];
      expect(() => makeArrowTable(rows, { schema })).toThrow(/out of range/);
    });

    it("rejects overflowing timestamps in maps and nested map values", () => {
      const timestamp = new Timestamp(TimeUnit.NANOSECOND);
      const mapOf = (type: unknown) =>
        new Map_(
          new Field(
            "entries",
            new Struct([
              new Field("key", new Utf8(), false),
              new Field("value", type, true),
            ]),
            false,
          ),
          false,
        );
      const outOfRange = new Date("2500-01-01T00:00:00Z");
      const cases = [
        { type: mapOf(timestamp), value: new Map([["event", outOfRange]]) },
        {
          type: mapOf(timestamp),
          value: new Map([["event", 9_223_372_036_854.777]]),
        },
        {
          type: mapOf(new Struct([new Field("at", timestamp, true)])),
          value: new Map([["event", { at: outOfRange }]]),
        },
        {
          type: new List(new Field("item", mapOf(timestamp), true)),
          value: [new Map([["event", outOfRange]])],
        },
      ];
      for (const { type, value } of cases) {
        const schema = new Schema([new Field("timestamps", type, true)]);
        expect(() =>
          makeArrowTable([{ timestamps: value }], { schema }),
        ).toThrow(/out of range/);
      }
    });

    it("rejects invalid and out-of-range dates in map values", () => {
      const mapOf = (type: unknown) =>
        new Map_(
          new Field(
            "entries",
            new Struct([
              new Field("key", new Utf8(), false),
              new Field("value", type, true),
            ]),
            false,
          ),
          false,
        );
      const date32 = new DateDay();
      const date64 = new DateMillisecond();
      const cases = [
        {
          type: mapOf(date32),
          value: new Date("invalid"),
          error: /Invalid Date/,
        },
        { type: mapOf(date32), value: "2025-01-02", error: /expected a Date/ },
        {
          type: mapOf(date32),
          value: 86_400_000 * 2 ** 31,
          error: /out of range for a date32/,
        },
        {
          type: mapOf(date64),
          value: 1n << 63n,
          error: /out of range for a date64/,
        },
        {
          type: mapOf(
            new Struct([
              new Field(
                "days",
                new List(new Field("item", date32, true)),
                true,
              ),
            ]),
          ),
          value: { days: [new Date("invalid")] },
          error: /Invalid Date/,
        },
      ];
      for (const { type, value, error } of cases) {
        const schema = new Schema([new Field("days", type, true)]);
        expect(() =>
          makeArrowTable([{ days: new Map([["a", value]]) }], { schema }),
        ).toThrow(error);
      }
    });

    // Arrow's builder stores these in a date32 column as 1970-01-01, and
    // Arrow 15 rounds dates before 1970 toward zero (a date32 one day late,
    // a date64 2^32 ms late).  CI resolves `apache-arrow` to 19 and later;
    // swap in 15 to see the date64 values fail without the fix.
    it("stores dates exactly in date32 and date64 columns", async function () {
      const dates = [
        new Date("2024-01-02T03:04:05.678Z"),
        new Date("1969-12-31T23:59:59.999Z"),
        new Date("1890-06-15T12:00:00.500Z"),
        new Date("1960-03-04T00:00:00.000Z"),
      ];
      const expected = {
        days: [19724, -1, -29054, -3590],
        millis: dates.map((date) => BigInt(date.getTime())),
      };
      // biome-ignore lint/suspicious/noExplicitAny: Arrow Data
      const stored = (data: any, bigints: boolean) => {
        const { buffer, byteOffset, byteLength } = data.values;
        const bytes = new Uint8Array(buffer, byteOffset, byteLength).slice();
        const values = bigints
          ? new BigInt64Array(bytes.buffer)
          : new Int32Array(bytes.buffer);
        return [...values].slice(0, data.length);
      };

      for (const [type, values] of [
        [new DateDay(), expected.days],
        [new DateMillisecond(), expected.millis],
      ] as const) {
        const schema = new Schema([
          new Field("at", type, true),
          new Field("list", new List(new Field("item", type, true)), true),
          new Field(
            "info",
            new Struct([new Field("number", type, true)]),
            true,
          ),
        ]);
        const rows = dates.map((at) => ({
          at,
          list: [at],
          info: { number: at.getTime() },
        }));
        const result = currentTableFromIPC(
          await fromDataToBuffer(rows, undefined, schema),
        );
        const [at, list, info] = result.batches[0].data.children;
        const bigints = type instanceof DateMillisecond;
        expect(stored(at, bigints)).toEqual(values);
        expect(stored(list.children[0], bigints)).toEqual(values);
        expect(stored(info.children[0], bigints)).toEqual(values);

        for (const [value, message] of [
          [
            new Date("not a date"),
            "Cannot store an Invalid Date in a date column",
          ],
          ["2024-01-02", 'Cannot store "2024-01-02" in a date column'],
          [Number.NaN, "Cannot store NaN in a date column"],
          [1.5, "Cannot store 1.5 in a date column"],
        ] as const) {
          for (const row of [
            { at: value },
            { list: [value] },
            { info: { number: value } },
          ]) {
            expect(() => makeArrowTable([row], { schema })).toThrow(message);
          }
        }
      }
    });

    it("converts numbers, strings and bigints to exact decimals", function () {
      const convert = (
        value: unknown,
        scale: number,
        precision: number,
        bitWidth: number,
      ) => {
        const type = new arrow.Decimal(scale, precision, bitWidth);
        const words = makeArrowTable([{ d: value }], {
          schema: new Schema([new Field("d", type, true)]),
        })
          .getChild("d")
          ?.get(0);
        // Arrow's own toString() is wrong for more than 128 bits.
        const bits = Array.from(words as Uint32Array).reduceRight(
          (high, word) => (high << 32n) | BigInt(word),
          0n,
        );
        return BigInt.asIntN(bitWidth, bits);
      };

      const max256 = 10n ** 76n - 1n;
      const stored: [unknown, number, number, number, bigint][] = [
        [-1.25, 2, 10, 128, -125n],
        // Scaling the binary value would give 100 and a wrong last digit.
        [1.005, 2, 10, 128, 101n],
        [0.1 + 0.2, 17, 38, 128, 30000000000000004n],
        [1e-7, 7, 38, 128, 1n],
        [1e21, 0, 38, 128, 10n ** 21n],
        [125n, 2, 10, 128, 12500n],
        // Half is rounded away from zero.
        ["1.255", 2, 10, 128, 126n],
        ["-1.255", 2, 10, 128, -126n],
        ["1.2549", 2, 10, 128, 125n],
        ["0.04", 0, 10, 128, 0n],
        [" +.5 ", 0, 10, 128, 1n],
        [1250, -2, 5, 128, 13n],
        ["1.5e2", 2, 10, 128, 15000n],
        ["1e-999999999", 2, 10, 128, 0n],
        // The limits of each width.
        [`-${max256}`, 0, 76, 256, -max256],
        [max256, 0, 76, 256, max256],
        ["-9999999999999999.99", 2, 18, 64, -(10n ** 18n - 1n)],
        ["-9999999.99", 2, 9, 32, -999999999n],
      ];
      for (const [value, scale, precision, bitWidth, expected] of stored) {
        expect([value, convert(value, scale, precision, bitWidth)]).toEqual([
          value,
          expected,
        ]);
      }

      for (const value of [1e8, "99999999.995", -100000000n, "1e999999999"]) {
        expect(() => convert(value, 2, 10, 128)).toThrow(
          "does not fit in Decimal128(10, 2)",
        );
      }
      // More digits than 128 bits hold: this would wrap around.
      expect(() => convert(1n << 127n, 0, 50, 128)).toThrow("does not fit");
      for (const value of [NaN, Infinity, "NaN", "", "0x10", "1,5", true, []]) {
        expect(() => convert(value, 2, 10, 128)).toThrow("Cannot convert");
      }
    });

    it("does not store the words of one decimal as a list", function () {
      const type = new arrow.Decimal(2, 10, 128);
      const item = new Field("item", type, true);
      const words = new Uint32Array(4).fill(0xffffffff); // -0.01
      const decimal = makeArrowTable([{ d: -0.01 }], {
        schema: new Schema([new Field("d", type, true)]),
      })
        .getChild("d")
        ?.get(0);
      for (const list of [new List(item), new FixedSizeList(4, item)]) {
        const schema = new Schema([new Field("d", list, true)]);
        for (const d of [decimal, words]) {
          expect(() => makeArrowTable([{ d }], { schema })).toThrow(
            "Cannot use a single decimal as a list of decimals",
          );
        }
        // Inside an array it is one item.
        const d = [decimal, words, -0.01, "-0.01"];
        const stored = makeArrowTable([{ d }], { schema }).getChild("d");
        expect(Array.from(stored?.get(0), String)).toEqual(Array(4).fill("-1"));
      }
    });

    // Arrow's list builder reads any value by length and index: it would
    // store "abc" as ["a", "b", "c"] and a number or boolean as [].
    it("rejects a string, number or boolean given for a list", async function () {
      const item = (type: unknown) => new Field("item", type, true);
      const schema = new Schema([
        new Field("tags", new List(item(new Utf8())), true),
        new Field("ids", new List(item(new Int32())), true),
        new Field("pair", new FixedSizeList(2, item(new Int32())), true),
        new Field("nested", new List(item(new List(item(new Int32())))), true),
        new Field("times", new List(item(new TimestampMillisecond())), true),
        new Field(
          "info",
          new Struct([new Field("ids", new List(item(new Int32())), true)]),
          true,
        ),
      ]);

      const valid = makeArrowTable(
        [
          {
            tags: ["a", "bc"],
            ids: new Int32Array([1, 2]),
            pair: [1, 2],
            nested: [[1], null, []],
            times: [new Date(0)],
            info: { ids: [3] },
          },
          { tags: null, ids: undefined, pair: null, nested: null, info: null },
        ],
        { schema },
      );
      expect(valid.getChild("tags")?.get(0)?.toArray()).toEqual(["a", "bc"]);
      expect(Array.from(valid.getChild("ids")?.get(0) ?? [])).toEqual([1, 2]);
      expect(valid.getChild("nested")?.get(0)?.get(1)).toBeNull();
      expect(valid.getChild("tags")?.get(1)).toBeNull();

      for (const [row, message] of [
        [
          { tags: "abc" },
          `Expected a list for column 'tags' but found string "abc" at row 0`,
        ],
        [
          { ids: 5 },
          "Expected a list for column 'ids' but found number 5 at row 0",
        ],
        [
          { ids: true },
          "Expected a list for column 'ids' but found boolean true at row 0",
        ],
        [
          { ids: BigInt(5) },
          "Expected a list for column 'ids' but found bigint 5n at row 0",
        ],
        [
          { pair: "ab" },
          `Expected a list for column 'pair' but found string "ab" at row 0`,
        ],
        [
          { nested: [[1], 5] },
          "Expected a list for column 'nested' but found number 5 at row 0",
        ],
        [
          { nested: new Int32Array([1, 2]) },
          "Expected a list for column 'nested' but found number 1 at row 0",
        ],
        [
          { times: "abc" },
          `Expected a list for column 'times' but found string "abc" at row 0`,
        ],
        [
          { info: { ids: "abc" } },
          `Expected a list for column 'info.ids' but found string "abc" at row 0`,
        ],
      ] as const) {
        expect(() => makeArrowTable([row], { schema })).toThrow(message);
      }
    });

    it("rejects a DataView given for a list", function () {
      const item = (type: unknown) => new Field("item", type, true);
      const schema = new Schema([
        new Field("values", new List(item(new Int32())), true),
        new Field("nested", new List(item(new List(item(new Int32())))), true),
      ]);

      const valid = makeArrowTable(
        [
          {
            values: new Int32Array([11, 22]),
            nested: [[1, 2]],
          },
        ],
        { schema },
      );
      expect(Array.from(valid.getChild("values")?.get(0) ?? [])).toEqual([
        11, 22,
      ]);
      expect(
        Array.from(valid.getChild("nested")?.get(0)?.get(0) ?? []),
      ).toEqual([1, 2]);

      const mainRealm = new DataView(new Uint8Array([11, 22]).buffer);
      const crossRealm = vm.runInNewContext(
        "new DataView(new Uint8Array([11, 22]).buffer)",
      ) as DataView;
      expect(crossRealm instanceof DataView).toBe(false);

      for (const [row, message] of [
        [
          { values: mainRealm },
          "Expected a list for column 'values' but found DataView at row 0",
        ],
        [
          { values: crossRealm },
          "Expected a list for column 'values' but found DataView at row 0",
        ],
        [
          { nested: mainRealm },
          "Expected a list for column 'nested' but found DataView at row 0",
        ],
        [
          { nested: [mainRealm] },
          "Expected a list for column 'nested' but found DataView at row 0",
        ],
        [
          { nested: [crossRealm] },
          "Expected a list for column 'nested' but found DataView at row 0",
        ],
      ] as const) {
        expect(() => makeArrowTable([row], { schema })).toThrow(message);
      }
    });

    // Arrow's Bool builder stores every string, "true" included, as false.
    it("rejects a string given for a boolean", async function () {
      const item = (type: unknown) => new Field("item", type, true);
      const schema = new Schema([
        new Field("flag", new Bool(), true),
        new Field("flags", new List(item(new Bool())), true),
        new Field(
          "info",
          new Struct([new Field("flag", new Bool(), true)]),
          true,
        ),
        new Field(
          "byName",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field("value", new Bool(), true),
              ]),
              false,
            ),
            true,
          ),
          true,
        ),
      ]);

      const valid = makeArrowTable(
        [
          {
            flag: true,
            flags: [false, null, true],
            info: { flag: false },
            byName: new Map([["a", true]]),
          },
          { flag: null, flags: null, info: null, byName: null },
        ],
        { schema },
      );
      expect(valid.getChild("flag")?.toArray()).toEqual([true, null]);
      expect(valid.getChild("flags")?.get(0)?.toArray()).toEqual([
        false,
        null,
        true,
      ]);
      expect(valid.getChild("info")?.get(0)?.toJSON()).toEqual({
        flag: false,
      });
      expect(valid.getChild("byName")?.get(0)?.toJSON()).toEqual({ a: true });

      for (const [row, message] of [
        [
          { flag: "true" },
          `Expected a boolean for column 'flag' but found string "true" at row 0`,
        ],
        [
          { flag: "false" },
          `Expected a boolean for column 'flag' but found string "false" at row 0`,
        ],
        [
          { flags: [true, "true"] },
          `Expected a boolean for column 'flags' but found string "true" at row 0`,
        ],
        [
          { info: { flag: "yes" } },
          `Expected a boolean for column 'info.flag' but found string "yes" at row 0`,
        ],
        [
          { byName: new Map([["a", "no"]]) },
          `Expected a boolean for column 'byName' but found string "no" at row 0`,
        ],
      ] as const) {
        expect(() => makeArrowTable([row], { schema })).toThrow(message);
      }
    });

    it("will infer FixedSizeList<Uint8> from Uint8Array values", async function () {
      const table = makeArrowTable([
        { id: "a", vector: new Uint8Array([1, 2, 3]) },
        { id: "b", vector: new Uint8Array([4, 5, 6]) },
      ]);

      expect(DataType.isFixedSizeList(table.getChild("vector")?.type)).toBe(
        true,
      );
      const vectorType = table.getChild("vector")?.type;
      expect(vectorType.listSize).toBe(3);
      expect(vectorType.children[0].type.toString()).toEqual(
        new ArrowUint8().toString(),
      );
    });

    it("will use dictionary encoded strings if asked", async function () {
      const table = makeArrowTable([{ str: "hello" }]);
      expect(DataType.isUtf8(table.getChild("str")?.type)).toBe(true);

      const tableWithDict = makeArrowTable([{ str: "hello" }], {
        dictionaryEncodeStrings: true,
      });
      expect(DataType.isDictionary(tableWithDict.getChild("str")?.type)).toBe(
        true,
      );

      const schema = new Schema([
        new Field("str", new Dictionary(new Utf8(), new Int32())),
      ]);

      const tableWithDict2 = makeArrowTable([{ str: "hello" }], { schema });
      expect(DataType.isDictionary(tableWithDict2.getChild("str")?.type)).toBe(
        true,
      );
    });

    it("will infer data types correctly", async function () {
      await checkTableCreation(
        // biome-ignore lint/suspicious/noExplicitAny: <explanation>
        async (records) => (<any>makeArrowTable)(records),
        true,
      );
    });

    it("will allow matching inferred types across records", function () {
      expect(() => makeArrowTable([{ value: 1 }, { value: 2 }])).not.toThrow();
    });

    it("will reject mismatched inferred types across records", function () {
      expect(() => makeArrowTable([{ value: 1 }, { value: "two" }])).toThrow(
        "Failed to infer schema for data. Previously inferred type Float64 but found Utf8 for field value at row 1. Consider providing an explicit schema.",
      );
    });

    it.each([
      ["ArrayBuffer", new Uint8Array([104]).buffer],
      ["URL", new URL("https://example.com/")],
      ["empty object", {}],
      [
        "class instance with enumerable fields",
        Object.assign(new Blob(["x"]), { position: 0 }),
      ],
    ])("rejects %s values without a schema", (_name, value) => {
      expect(() => makeArrowTable([{ id: 1, value }])).toThrow(
        /field value at row 0/,
      );
      expect(() => makeArrowTable([{ value }])).toThrow(/field value at row 0/);
    });

    it.each([
      ["Binary", new Binary(), new URL("https://example.com/")],
      ["Utf8", new Utf8(), new URL("https://example.com/")],
    ])("rejects %s values with a schema", (_name, type, value) => {
      const schema = new Schema([new Field("value", type, true)]);
      expect(() => makeArrowTable([{ value }], { schema })).toThrow(
        /field value at row 0/,
      );
    });

    it("rejects unsupported values in nested struct fields", () => {
      const schema = new Schema([
        new Field(
          "metadata",
          new Struct([new Field("bytes", new Binary(), true)]),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable(
          [{ metadata: { bytes: new URL("https://example.com/") } }],
          { schema },
        ),
      ).toThrow(/field metadata\.bytes at row 0/);
    });

    it("rejects unsupported objects in list elements", () => {
      const schema = new Schema([
        new Field(
          "images",
          new List(new Field("item", new Binary(), true)),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable([{ images: [new Blob(["abc"])] }], { schema }),
      ).toThrow(/field images\[0\] at row 0/);
    });

    it("rejects unsupported objects in nested lists", () => {
      const schema = new Schema([
        new Field(
          "images",
          new List(
            new Field(
              "item",
              new List(new Field("item", new Binary(), true)),
              true,
            ),
          ),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable([{ images: [[new Blob(["abc"])]] }], { schema }),
      ).toThrow(/field images\[0\]\[0\] at row 0/);
    });

    it("rejects unsupported nested struct fields in lists", () => {
      const schema = new Schema([
        new Field(
          "items",
          new List(
            new Field(
              "item",
              new Struct([new Field("bytes", new Binary(), true)]),
              true,
            ),
          ),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable(
          [{ items: [{ bytes: new URL("https://example.com/") }] }],
          {
            schema,
          },
        ),
      ).toThrow(/field items\[0\]\.bytes at row 0/);
    });

    it("will accept the rows of an Arrow table as records", async function () {
      const doc = new Struct([
        new Field("title", new Utf8(), true),
        new Field(
          "pages",
          new List(new Field("item", new Int64(), true)),
          true,
        ),
      ]);
      const entries = new Struct([
        new Field("key", new Utf8(), false),
        new Field("value", doc, true),
      ]);
      const schema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          true,
        ),
        new Field("doc", doc, true),
        new Field("docs", new List(new Field("item", doc, true)), true),
        new Field(
          "byName",
          new Map_(new Field("entries", entries, false)),
          true,
        ),
      ]);
      const value = { title: "a", pages: [1n, null] };
      const table = makeArrowTable(
        [
          {
            vector: [1.5, 2],
            doc: value,
            docs: [value, null],
            byName: new Map([["x", value]]),
          },
          { vector: null, doc: null, docs: [], byName: null },
        ],
        { schema },
      );
      const plain = (rows: unknown) =>
        JSON.parse(
          JSON.stringify(rows, (_key, item) =>
            typeof item === "bigint" ? `${item}n` : item,
          ),
        );
      const expected = plain(table.toArray());
      expect(expected[0].docs[0]).toEqual({ title: "a", pages: ["1n", null] });

      // Rows made by the version of Arrow under test, also after a spread.
      const rows = tableFromIPC(await fromTableToBuffer(table)).toArray();
      for (const records of [
        rows,
        rows.map((row: Record<string, unknown>) => ({ ...row })),
      ]) {
        expect(plain(makeArrowTable(records, { schema }).toArray())).toEqual(
          expected,
        );
      }

      const [first] = rows;
      const inferred = makeArrowTable([
        { vector: first.vector, doc: first.doc },
      ]);
      expect(inferred.getChild("vector")?.type.toString()).toBe(
        "FixedSizeList[2]<Float32>",
      );
      expect(plain(inferred.toArray())).toEqual([
        { vector: [1.5, 2], doc: { title: "a", pages: ["1n", null] } },
      ]);
    });

    it("will convert Arrow vectors and rows nested inside plain Maps", async function () {
      const doc = new Struct([
        new Field("title", new Utf8(), true),
        new Field(
          "pages",
          new List(new Field("item", new Int64(), true)),
          true,
        ),
      ]);
      const sourceSchema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          true,
        ),
        new Field("doc", doc, true),
      ]);
      const source = makeArrowTable(
        [{ vector: [1.5, 2], doc: { title: "a", pages: [1n, null] } }],
        { schema: sourceSchema },
      );
      const [first] = tableFromIPC(await fromTableToBuffer(source)).toArray();

      const mapSchema = new Schema([
        new Field(
          "vectors",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field(
                  "value",
                  new List(new Field("item", new Float32(), true)),
                  true,
                ),
              ]),
              false,
            ),
          ),
          true,
        ),
        new Field(
          "docs",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field("value", doc, true),
              ]),
              false,
            ),
          ),
          true,
        ),
      ]);
      const plain = (rows: unknown) =>
        JSON.parse(
          JSON.stringify(rows, (_key, item) =>
            typeof item === "bigint" ? `${item}n` : item,
          ),
        );

      const roundTripped = makeArrowTable(
        [
          {
            vectors: new Map([["v", first.vector]]),
            docs: new Map([["d", first.doc]]),
          },
        ],
        { schema: mapSchema },
      );
      expect(plain(roundTripped.toArray())).toEqual([
        {
          vectors: { v: [1.5, 2] },
          docs: { d: { title: "a", pages: ["1n", null] } },
        },
      ]);

      // Plain maps without Arrow values continue to pass through unchanged.
      const plainInput = new Map([["v", [1.5, 2]]]);
      const unchanged = makeArrowTable(
        [
          {
            vectors: plainInput,
            docs: new Map([["d", { title: "a", pages: [1n, null] }]]),
          },
        ],
        { schema: mapSchema },
      );
      expect(plain(unchanged.toArray())).toEqual([
        {
          vectors: { v: [1.5, 2] },
          docs: { d: { title: "a", pages: ["1n", null] } },
        },
      ]);
      expect(plainInput.get("v")).toEqual([1.5, 2]);
    });

    it("will reject Arrow map rows with a duplicate key", function () {
      const entries = vectorFromArray(
        [
          { key: "x", value: 1 },
          { key: "x", value: 2 },
        ],
        new Struct([
          new Field("key", new Utf8(), false),
          new Field("value", new Int32(), true),
        ]),
      );
      const map = arrowMakeData({
        type: new Map_(new Field("entries", entries.type, false)),
        length: 1,
        nullCount: 0,
        valueOffsets: Int32Array.of(0, 2),
        child: entries.data[0],
      });
      const nested = arrowMakeData({
        type: new Struct([new Field("map", map.type, true)]),
        length: 1,
        nullCount: 0,
        children: [map],
      });

      for (const [name, data] of Object.entries({ map, nested })) {
        const schema = new Schema([new Field(name, data.type, true)]);
        const source = new ArrowTable(
          schema,
          new ArrowRecordBatch(
            schema,
            arrowMakeData({
              type: new Struct(schema.fields),
              length: 1,
              nullCount: 0,
              children: [data],
            }),
          ),
        );
        const [row] = source.toArray();
        expect([...(name === "map" ? row.map : row.nested.map)]).toEqual([
          ["x", 1],
          ["x", 2],
        ]);
        for (const record of [row, { ...row }]) {
          expect(() => makeArrowTable([record], { schema })).toThrow(
            "Cannot convert an Arrow map with a duplicate key to a Map",
          );
        }
      }
    });

    it("will ignore generated dictionary IDs when comparing inferred types", function () {
      const table = makeArrowTable([{ str: "a" }, { str: "b" }], {
        dictionaryEncodeStrings: true,
      });

      expect(table.getChild("str")?.toJSON()).toEqual(["a", "b"]);
    });

    it("will preserve null values without treating them as type mismatches", function () {
      for (const records of [
        [{ vector: [1, 2, 3] }, { vector: null }],
        [{ vector: null }, { vector: [1, 2, 3] }],
      ]) {
        const table = makeArrowTable(records);

        expect(table.numRows).toBe(2);
        expect(table.getChild("vector")?.nullCount).toBe(1);
      }
    });

    it("will preserve empty variable-size lists", function () {
      for (const records of [
        [{ items: [1] }, { items: [] }],
        [{ items: [] }, { items: [1] }],
      ]) {
        const table = makeArrowTable(records);
        expect(
          table
            .getChild("items")
            ?.toJSON()
            .map((value) => value.toJSON()),
        ).toEqual(records.map((record) => record.items));
      }
    });

    it("will propagate deferred evidence through nested lists", function () {
      for (const records of [
        [{ items: [1] }, { items: [null] }],
        [{ items: [null] }, { items: [1] }],
        [{ items: [null, 1] }, { items: [2, null] }],
      ]) {
        const table = makeArrowTable(records);
        expect(
          table
            .getChild("items")
            ?.toJSON()
            .map((value) => value.toJSON()),
        ).toEqual(records.map((record) => record.items));
      }

      const nestedRecords = [{ items: [[1]] }, { items: [[null]] }];
      const nestedTable = makeArrowTable(nestedRecords);
      expect(
        nestedTable
          .getChild("items")
          ?.toJSON()
          .map((value) =>
            value
              .toJSON()
              .map((nestedValue: { toJSON: () => unknown[] }) =>
                nestedValue.toJSON(),
              ),
          ),
      ).toEqual(nestedRecords.map((record) => record.items));
    });

    it("will reject incompatible deferred evidence within a list", function () {
      for (const items of [
        [[], 1],
        [1, []],
        [[null], 1],
        [1, [null]],
      ]) {
        expect(() => makeArrowTable([{ items }])).toThrow(
          "Failed to infer data type for field items at row 0.",
        );
      }
    });

    it("will infer lists of objects from the items of all records", function () {
      const rows = (records: Record<string, unknown>[]) => {
        const table = makeArrowTable(records);
        return {
          type: table.schema.fields[0].type.toString(),
          values: JSON.parse(JSON.stringify(table.toArray())).map(
            (row: { items: unknown }) => row.items,
          ),
        };
      };

      expect(
        rows([
          { items: [] },
          { items: [null, {}] },
          { items: [{ name: "a", tags: ["x"] }, null, { score: 1 }] },
          { items: null },
          { items: [{ name: "b", size: { width: 2 } }] },
          { items: [{ name: undefined }] },
        ]),
      ).toEqual({
        type: "List<Struct<{name:Utf8, tags:List<Utf8>, score:Float64, size:Struct<{width:Float64}>}>>",
        values: [
          [],
          [null, { name: null, tags: null, score: null, size: null }],
          [
            { name: "a", tags: ["x"], score: null, size: null },
            null,
            { name: null, tags: null, score: 1, size: null },
          ],
          null,
          [{ name: "b", tags: null, score: null, size: { width: 2 } }],
          [{ name: null, tags: null, score: null, size: null }],
        ],
      });

      expect(
        rows([
          { items: [[]] },
          { items: [[{ a: [{ b: 1 }] }], null] },
          { items: [[{ a: [{ c: true }] }]] },
        ]),
      ).toEqual({
        type: "List<List<Struct<{a:List<Struct<{b:Float64, c:Bool}>>}>>>",
        values: [
          [[]],
          [[{ a: [{ b: 1, c: null }] }], null],
          [[{ a: [{ b: null, c: true }] }]],
        ],
      });
    });

    it("will reject lists of objects with conflicting types", function () {
      const inferred = (previous: string, found: string, field = "items") =>
        `Failed to infer schema for data. Previously inferred type ${previous} but found ${found} for field ${field} at row`;
      const object = { a: 1 };
      for (const [records, message] of [
        [[[object, 1]], inferred("Struct", "Float64")],
        [[[1, object]], inferred("Float64", "Struct")],
        [[[object], [{ a: "x" }]], inferred("Float64", "Utf8", "items.a")],
        [[[object], object], inferred("List<Struct>", "Struct")],
        [[[object], {}], inferred("List<Struct>", "Struct")],
        [[[object], 1], inferred("List<Struct>", "Float64")],
        [[object, [object]], inferred("Struct", "List<Struct>")],
        [[{}, [object]], inferred("Struct", "List<Struct>")],
        [[["x"], [object]], inferred("List<Utf8>", "List<Struct>")],
        [[[{ a: null }]], "Failed to infer data type for field items.a at row"],
      ] as [unknown[], string][]) {
        expect(() =>
          makeArrowTable(records.map((items) => ({ items }))),
        ).toThrow(message);
      }
    });

    it("will reject empty fixed-size lists", function () {
      expect(() =>
        makeArrowTable([{ vector: [1, 2, 3] }, { vector: [] }]),
      ).toThrow(
        "Failed to infer schema for data. Previously inferred type FixedSizeList[3]<Float32> but found List[0] for field vector at row 1.",
      );
    });

    it("will reject inferred leaf and branch shape changes", function () {
      expect(() =>
        makeArrowTable([{ value: 1 }, { value: { nested: 2 } }]),
      ).toThrow(
        "Failed to infer schema for data. Previously inferred type Float64 but found Struct for field value at row 1.",
      );
      expect(() =>
        makeArrowTable([{ value: { nested: 1 } }, { value: 2 }]),
      ).toThrow(
        "Failed to infer schema for data. Previously inferred type Struct but found Float64 for field value at row 1.",
      );
    });

    it("will allow null values around inferred struct values", function () {
      for (const { records, nullIndex } of [
        {
          records: [{ value: null }, { value: { nested: 2 } }],
          nullIndex: 0,
        },
        {
          records: [{ value: { nested: 1 } }, { value: null }],
          nullIndex: 1,
        },
      ]) {
        const table = makeArrowTable(records);
        const values = table.getChild("value");

        expect(values?.nullCount).toBe(1);
        expect(values?.get(nullIndex)).toBeNull();
      }
    });

    it("will allow null values around struct values with a schema", function () {
      const schema = new Schema([
        new Field("value", new Struct([new Field("nested", new Int32())])),
      ]);
      for (const { records, nullIndex } of [
        {
          records: [{ value: null }, { value: { nested: 2 } }],
          nullIndex: 0,
        },
        {
          records: [{ value: { nested: 1 } }, { value: null }],
          nullIndex: 1,
        },
      ]) {
        const table = makeArrowTable(records, { schema });
        const values = table.getChild("value");

        expect(values?.nullCount).toBe(1);
        expect(values?.get(nullIndex)).toBeNull();
      }
    });

    it("will store an empty object as a struct with null fields", function () {
      const expected = [{ a: null }, { a: 1 }, null];
      const records = [{ value: {} }, { value: { a: 1 } }, { value: null }];
      const schema = new Schema([
        new Field("value", new Struct([new Field("a", new Float64(), true)])),
      ]);
      for (const options of [undefined, { schema }]) {
        for (const order of [
          [0, 1, 2],
          [1, 0, 2],
          [2, 0, 1],
        ]) {
          const table = makeArrowTable(
            order.map((i) => records[i]),
            options,
          );
          expect(
            table
              .getChild("value")
              ?.toJSON()
              .map((row) => row && row.toJSON()),
          ).toEqual(order.map((i) => expected[i]));
        }
      }
    });

    it("will accept an empty object inside nested structs and lists", function () {
      const inner = new Struct([new Field("a", new Float64(), true)]);
      const schema = new Schema([
        new Field("outer", new Struct([new Field("inner", inner, true)]), true),
        new Field("items", new List(new Field("item", inner, true)), true),
      ]);
      const table = makeArrowTable(
        [{ outer: { inner: {} }, items: [{}, { a: 1 }] }],
        { schema },
      );
      expect(JSON.parse(JSON.stringify(table.toArray()))).toEqual([
        { outer: { inner: { a: null } }, items: [{ a: null }, { a: 1 }] },
      ]);
    });

    it("will reject an empty object for a field that is not a struct", function () {
      const text = new Field("item", new Utf8(), true);
      for (const [type, value, path] of [
        [new Utf8(), {}, "value"],
        [new Binary(), {}, "value"],
        [new List(text), [{}], "value[0]"],
        [new Struct([text]), { item: {} }, "value.item"],
      ] as const) {
        const schema = new Schema([new Field("value", type, true)]);
        expect(() => makeArrowTable([{ value }], { schema })).toThrow(
          `Unsupported object value for field ${path} at row 0`,
        );
      }
      for (const [first, second, types] of [
        ["x", {}, "Utf8 but found Struct"],
        [{}, "x", "Struct but found Utf8"],
        [[{}], ["x"], "List[1] but found List<Utf8>"],
      ] as const) {
        expect(() =>
          makeArrowTable([{ value: first }, { value: second }]),
        ).toThrow(`Previously inferred type ${types} for field value at row 1`);
      }
    });

    it("will check object keys for maps with number keys", async function () {
      const mapOf = (keyType: unknown, valueType: unknown = new Utf8()) =>
        new Map_(
          new Field(
            "entries",
            new Struct([
              new Field("key", keyType, false),
              new Field("value", valueType, true),
            ]),
            false,
          ),
        );
      const list = (type: unknown) => new List(new Field("item", type, true));
      const convert = (type: unknown, m: unknown) =>
        makeArrowTable([{ m }], {
          schema: new Schema([new Field("m", type, true)]),
        }).toArray()[0].m;
      const int8 = new arrow.Int8();

      for (const [keyType, object, keys] of [
        [int8, { 127: "a", "-128": "b" }, [127, -128]],
        [new Int32(), { 1: "a", 2: "b" }, [1, 2]],
        [new Int64(), { "9007199254740993": "a" }, [9007199254740993n]],
        [new Float32(), { "1.5": "a", "-Infinity": "b" }, [1.5, -Infinity]],
        [new Float64(), { [Number.NaN]: "a" }, [Number.NaN]],
        [new arrow.TimeMillisecond(), { 5: "a" }, [5]],
        [new Float64(), { "-0": "a" }, [-0]],
        [new Int64(), { " 0x20000000000001 ": "a" }, [9007199254740993n]],
        [new TimestampMillisecond(), { 5: "a" }, [5]],
        [new arrow.TimestampSecond(), { 5000: "a" }, [5000]],
        [new arrow.TimestampMicrosecond(), { 5000: "a" }, [5000]],
        [new arrow.TimestampNanosecond(), { 5000: "a" }, [5000]],
        [new arrow.DurationSecond(), { 5: "a" }, [5n]],
        [new Dictionary(new Int32(), new Int32()), { 1: "a" }, [1]],
        [
          new Dictionary(new TimestampMillisecond(), new Int32()),
          { 1: "a", "01": "b" },
          [1, 1],
        ],
        [
          new Dictionary(new arrow.TimestampSecond(), new Int32()),
          { 5000: "a" },
          [5000],
        ],
        [new Utf8(), { foo: "a", "": "b" }, ["foo", ""]],
      ] as const) {
        const map = convert(list(mapOf(keyType)), [object]).get(0);
        expect(Array.from(map as Iterable<unknown>)).toEqual(
          Object.values(object).map((value, i) => [keys[i], value]),
        );
      }

      // Arrow would store these as 0, NaN, or a wrapped or cut number.
      for (const [keyType, name] of [
        [int8, "foo"],
        [int8, "300"],
        [int8, "1.5"],
        [int8, ""],
        [new ArrowUint8(), "-1"],
        [new Int64(), "foo"],
        [new Int64(), ""],
        [new Int64(), "9223372036854775808"],
        [new Float16(), "foo"],
        [new Float32(), "foo"],
        [new Float64(), " "],
        [new arrow.TimeMillisecond(), "foo"],
        [new Int64(), "1.0000000000000001"],
        [new Int64(), "1e-400"],
        [new TimestampMillisecond(), ""],
        [new TimestampMillisecond(), "9223372036854775808"],
        [new TimestampMillisecond(), "-9223372036854775809"],
        [new arrow.TimestampSecond(), "foo"],
        [new Dictionary(new Int32(), new Int32()), "foo"],
        [new Dictionary(new TimestampMillisecond(), new Int32()), ""],
      ] as const) {
        expect(() => convert(list(mapOf(keyType)), [{ [name]: "a" }])).toThrow(
          `Cannot use the object key ${JSON.stringify(name)} in a map with`,
        );
      }

      const latest = "9223372036854775807";
      const table = makeArrowTable([{ m: [{ [latest]: "a" }] }], {
        schema: new Schema([
          new Field("m", list(mapOf(new TimestampMillisecond())), true),
        ]),
      });
      const maps = table.getChild("m")?.data[0].children[0];
      expect(maps?.children[0].children[0].values[0]).toBe(BigInt(latest));

      const intMap = mapOf(new Int32());
      const bad = { foo: "a" };
      for (const [type, value] of [
        [new FixedSizeList(1, new Field("item", intMap, true)), [bad]],
        [list(list(intMap)), [[bad]]],
        [list(new Struct([new Field("s", intMap, true)])), [{ s: bad }]],
        [list(mapOf(new Utf8(), intMap)), [{ k: bad }]],
        [mapOf(new Utf8(), intMap), new Map([["k", bad]])],
        [
          list(mapOf(new Int32(), new TimestampMillisecond())),
          [{ foo: new Date(5) }],
        ],
      ]) {
        expect(() => convert(type, value)).toThrow(
          'Cannot use the object key "foo" in a map with Int32 keys',
        );
      }
    });

    it("will accept plain objects for string-keyed map columns", async function () {
      const mapOf = (keyType: unknown, valueType: unknown) =>
        new Map_(
          new Field(
            "entries",
            new Struct([
              new Field("key", keyType, false),
              new Field("value", valueType, true),
            ]),
            false,
          ),
        );
      const readMapEntries = (value: unknown): unknown =>
        value == null
          ? null
          : Array.from(value as Iterable<[unknown, unknown]>);

      const keyTypes: unknown[] = [
        new Utf8(),
        new arrow.LargeUtf8(),
        new Dictionary(new Utf8(), new Int32()),
        ...("Utf8View" in arrow && "Utf8View" in CurrentType
          ? [new arrow.Utf8View()]
          : []),
      ];
      const nullProto = Object.assign(Object.create(null), { c: 3 });
      const emptyNullProto = Object.create(null);
      const crossRealmObj = vm.runInNewContext("({ d: 4 })");
      const crossRealmEmpty = vm.runInNewContext("({})");
      const specialKeys = JSON.parse(
        '{"__proto__": 7, "toString": 8, "constructor": 9}',
      );

      for (const keyType of keyTypes) {
        const schema = new Schema([
          new Field("m", mapOf(keyType, new Int32()), true),
        ]);
        const table = makeArrowTable(
          [
            { m: {} },
            { m: { a: 1, b: 2 } },
            { m: new Map([["e", 5]]) },
            { m: null },
            {},
            { m: nullProto },
            { m: emptyNullProto },
            { m: crossRealmObj },
            { m: crossRealmEmpty },
            { m: specialKeys },
            { m: { u: undefined } },
          ],
          { schema },
        );
        const rows = table.toArray().map((row) => readMapEntries(row.m));
        expect(rows).toEqual([
          [],
          [
            ["a", 1],
            ["b", 2],
          ],
          [["e", 5]],
          null,
          null,
          [["c", 3]],
          [],
          [["d", 4]],
          [],
          [
            ["__proto__", 7],
            ["toString", 8],
            ["constructor", 9],
          ],
          [["u", null]],
        ]);

        const allEmpty = makeArrowTable([{ m: {} }, { m: {} }], { schema });
        expect(allEmpty.toArray().map((row) => readMapEntries(row.m))).toEqual([
          [],
          [],
        ]);
      }

      const nonNullSchema = new Schema([
        new Field("m", mapOf(new Utf8(), new Int32()), false),
      ]);
      const nonNullTable = makeArrowTable([{ m: {} }, { m: { a: 1 } }], {
        schema: nonNullSchema,
      });
      expect(
        nonNullTable.toArray().map((row) => readMapEntries(row.m)),
      ).toEqual([[], [["a", 1]]]);

      // Containers holding string-keyed maps and maps holding structs/maps.
      const intMap = mapOf(new Utf8(), new Int32());
      const valueStruct = new Struct([
        new Field("x", new Int32(), true),
        new Field("y", new Utf8(), true),
      ]);
      const containerSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field("m", intMap, true),
            new Field("x", new Int32(), true),
          ]),
          true,
        ),
        new Field("xs", new List(new Field("item", intMap, true)), true),
        new Field("nested", mapOf(new Utf8(), intMap), true),
        new Field("structs", mapOf(new Utf8(), valueStruct), true),
      ]);
      const containerTable = makeArrowTable(
        [
          {
            s: { m: {}, x: 1 },
            xs: [{ a: 1 }, {}],
            nested: { outer: { inner: 1 }, empty: {} },
            structs: { k: { x: 1 }, empty: {} },
          },
          { s: null, xs: [], nested: {}, structs: {} },
          {
            s: { m: { a: 2 }, x: 3 },
            xs: [{ b: 4 }],
            nested: { more: { z: 5 } },
            structs: { m: { x: 6, y: "ok" } },
          },
          {
            s: new Map<string, unknown>([["m", { a: 7 }]]),
            xs: null,
            nested: null,
            structs: null,
          },
        ],
        { schema: containerSchema },
      );
      const containerRows = containerTable.toArray();
      expect(readMapEntries(containerRows[0].s.m)).toEqual([]);
      expect(containerRows[0].s.x).toBe(1);
      expect(
        Array.from(containerRows[0].xs, (item) => readMapEntries(item)),
      ).toEqual([[["a", 1]], []]);
      expect(
        Array.from(
          containerRows[0].nested as Iterable<[string, unknown]>,
          ([k, v]) => [k, readMapEntries(v)],
        ),
      ).toEqual([
        ["outer", [["inner", 1]]],
        ["empty", []],
      ]);
      expect(
        Array.from(
          containerRows[0].structs as Iterable<
            [string, Record<string, unknown>]
          >,
          ([k, v]) => [k, { x: v.x, y: v.y }],
        ),
      ).toEqual([
        ["k", { x: 1, y: null }],
        ["empty", { x: null, y: null }],
      ]);
      expect(containerRows[1].s).toBeNull();
      expect(readMapEntries(containerRows[2].s.m)).toEqual([["a", 2]]);
      expect(readMapEntries(containerRows[3].s.m)).toEqual([["a", 7]]);

      // Converted value types inside plain-object maps.
      const bytes = [104, 0, 255];
      const buffer = new Uint8Array(bytes).buffer;
      const shared = new SharedArrayBuffer(3);
      new Uint8Array(shared).set(bytes);
      const sec = new Date(1_700_000_000_000);
      const day = new Date("2024-01-02T00:00:00Z");
      const valueSchema = new Schema([
        new Field("i64", mapOf(new Utf8(), new Int64()), true),
        new Field("f16", mapOf(new Utf8(), new Float16()), true),
        new Field(
          "dec",
          mapOf(new Utf8(), new arrow.Decimal(2, 10, 128)),
          true,
        ),
        new Field(
          "ts",
          mapOf(new Utf8(), new Timestamp(TimeUnit.SECOND)),
          true,
        ),
        new Field("day", mapOf(new Utf8(), new DateDay()), true),
        new Field("bin", mapOf(new Utf8(), new Binary()), true),
        new Field(
          "fbin",
          mapOf(new Utf8(), new arrow.FixedSizeBinary(3)),
          true,
        ),
        new Field(
          "fsl",
          mapOf(
            new Utf8(),
            new FixedSizeList(2, new Field("item", new Float32(), true)),
          ),
          true,
        ),
      ]);
      const valueTable = tableFromIPC(
        await fromTableToBuffer(
          makeArrowTable(
            [
              {
                i64: { n: 42 },
                f16: { h: 1.5 },
                dec: { d: "12.34" },
                ts: { t: sec },
                day: { d: day },
                bin: { buf: buffer, sab: shared },
                fbin: { fixed: buffer },
                fsl: { v: [1, 2], z: null },
              },
              {
                i64: {},
                f16: {},
                dec: {},
                ts: {},
                day: {},
                bin: {},
                fbin: {},
                fsl: {},
              },
            ],
            { schema: valueSchema },
          ),
        ),
      );
      const vRow = valueTable.toArray()[0];
      expect(readMapEntries(vRow.i64)).toEqual([["n", 42n]]);
      expect(readMapEntries(vRow.f16)).toEqual([["h", 1.5]]);
      expect(
        new Map(vRow.dec as Iterable<[string, Uint32Array]>).get("d")![0],
      ).toBe(1234);
      expect(readMapEntries(vRow.ts)).toEqual([["t", sec.getTime()]]);
      // Arrow 15-16 return Date objects for DateDay map values; 17+ return ms.
      expect(
        Array.from(vRow.day as Iterable<[string, number | Date]>, ([k, v]) => [
          k,
          v instanceof Date ? v.getTime() : v,
        ]),
      ).toEqual([["d", day.getTime()]]);
      expect(
        Array.from(vRow.bin as Iterable<[string, Uint8Array]>, ([k, v]) => [
          k,
          [...v],
        ]),
      ).toEqual([
        ["buf", bytes],
        ["sab", bytes],
      ]);
      expect(
        Array.from(vRow.fbin as Iterable<[string, Uint8Array]>, ([k, v]) => [
          k,
          [...v],
        ]),
      ).toEqual([["fixed", bytes]]);
      expect(
        Array.from(
          vRow.fsl as Iterable<[string, ArrayLike<number> | null]>,
          ([k, v]) => [k, v === null ? null : Array.from(v)],
        ),
      ).toEqual([
        ["v", [1, 2]],
        ["z", null],
      ]);

      expect(() =>
        makeArrowTable([{ fbin: { bad: new Uint8Array([1, 2]).buffer } }], {
          schema: new Schema([
            new Field(
              "fbin",
              mapOf(new Utf8(), new arrow.FixedSizeBinary(3)),
              true,
            ),
          ]),
        }),
      ).toThrow(
        "Expected a binary value of 3 bytes for column 'fbin' but found 2 bytes at row 0",
      );
      expect(() =>
        makeArrowTable([{ fsl: { bad: [1, 2, 3] } }], {
          schema: new Schema([
            new Field(
              "fsl",
              mapOf(
                new Utf8(),
                new FixedSizeList(2, new Field("item", new Float32(), true)),
              ),
              true,
            ),
          ]),
        }),
      ).toThrow(
        "Expected a vector of length 2 for column 'fsl' but found length 3 at row 0",
      );
    });

    it("will reject plain objects for non-string-keyed maps and mismatched nested values", async function () {
      const mapOf = (keyType: unknown, valueType: unknown) =>
        new Map_(
          new Field(
            "entries",
            new Struct([
              new Field("key", keyType, false),
              new Field("value", valueType, true),
            ]),
            false,
          ),
        );
      const intKeyMap = mapOf(new Int32(), new Utf8());

      for (const [schema, row, message] of [
        [
          new Schema([new Field("m", intKeyMap, true)]),
          { m: { foo: "a" } },
          "Found field not in schema: m.foo at row 0",
        ],
        [
          new Schema([new Field("m", intKeyMap, true)]),
          { m: {} },
          "Unsupported object value for field m at row 0.",
        ],
        [
          new Schema([
            new Field("s", new Struct([new Field("m", intKeyMap, true)]), true),
          ]),
          { s: { m: { foo: "a" } } },
          "Found field not in schema: s.m.foo at row 0",
        ],
        [
          new Schema([
            new Field("s", new Struct([new Field("m", intKeyMap, true)]), true),
          ]),
          { s: { m: {} } },
          "Unsupported object value for field s.m at row 0.",
        ],
        [
          new Schema([
            new Field("xs", new List(new Field("item", intKeyMap, true)), true),
          ]),
          { xs: [{}] },
          "Unsupported object value for field xs[0] at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), intKeyMap), true)]),
          { m: { outer: { foo: "a" } } },
          "Unsupported object value for field m.outer at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), intKeyMap), true)]),
          { m: { outer: {} } },
          "Unsupported object value for field m.outer at row 0.",
        ],
        [
          new Schema([
            new Field(
              "m",
              mapOf(new Utf8(), new List(new Field("item", intKeyMap, true))),
              true,
            ),
          ]),
          { m: { outer: [{ foo: "a" }] } },
          "Unsupported object value for field m.outer[0] at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), new Int32()), true)]),
          { m: { a: { b: 1 } } },
          "Unsupported object value for field m.a at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), new Int32()), true)]),
          { m: { a: {} } },
          "Unsupported object value for field m.a at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), new Int32()), true)]),
          { m: { a: new ArrayBuffer(3) } },
          "Unsupported object value for field m.a at row 0.",
        ],
        [
          new Schema([
            new Field(
              "m",
              mapOf(
                new Utf8(),
                new Struct([new Field("id", new Int32(), true)]),
              ),
              true,
            ),
          ]),
          { m: { k: { id: 1, extra: 2 } } },
          "Found field not in schema: m[k].extra at row 0",
        ],
        [
          new Schema([
            new Field(
              "m",
              mapOf(
                new Utf8(),
                new Struct([new Field("id", new Int32(), true)]),
              ),
              true,
            ),
          ]),
          { m: { k: { id: { bad: 1 } } } },
          "Unsupported object value for field m.k.id at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), new Int32()), true)]),
          { m: { a: new (class Foo {})() } },
          "Unsupported object value for field m.a at row 0.",
        ],
      ] as const) {
        expect(() => makeArrowTable([row], { schema })).toThrow(message);
      }

      // A JS Map works inside a string-keyed map when the inner map has int keys.
      const nestedIntKeySchema = new Schema([
        new Field("m", mapOf(new Utf8(), intKeyMap), true),
      ]);
      const nestedTable = makeArrowTable(
        [{ m: { outer: new Map([[1, "a"]]) } }],
        { schema: nestedIntKeySchema },
      );
      const outer = nestedTable.toArray()[0].m as Iterable<
        [string, Iterable<[number, string]>]
      >;
      expect(Array.from(outer, ([k, v]) => [k, Array.from(v)])).toEqual([
        ["outer", [[1, "a"]]],
      ]);

      // Inside a list, plain objects already accepted on main stay accepted.
      const listNestedSchema = new Schema([
        new Field(
          "m",
          new List(new Field("item", mapOf(new Utf8(), intKeyMap), true)),
          true,
        ),
        new Field(
          "xs",
          new List(
            new Field(
              "item",
              new Struct([new Field("m", mapOf(new Utf8(), intKeyMap), true)]),
              true,
            ),
          ),
          true,
        ),
      ]);
      const listNestedTable = makeArrowTable(
        [{ m: [{ k: { 5: "a" } }], xs: [{ m: { k: { 5: "a" } } }] }],
        { schema: listNestedSchema },
      );
      const listNestedRow = listNestedTable.toArray()[0];
      expect(
        Array.from(
          listNestedRow.m as Iterable<
            Iterable<[string, Iterable<[number, string]>]>
          >,
          (entry) => Array.from(entry, ([k, v]) => [k, Array.from(v)]),
        ),
      ).toEqual([[["k", [[5, "a"]]]]]);
      expect(
        Array.from(
          listNestedRow.xs as Iterable<{
            m: Iterable<[string, Iterable<[number, string]>]>;
          }>,
          (entry) => Array.from(entry.m, ([k, v]) => [k, Array.from(v)]),
        ),
      ).toEqual([[["k", [[5, "a"]]]]]);

      // Nested structs/maps inside a string-keyed map still reject plain objects for int-keyed maps.
      const structWithIntMap = new Struct([new Field("x", intKeyMap, true)]);
      for (const [schema, row, message] of [
        [
          new Schema([
            new Field("m", mapOf(new Utf8(), structWithIntMap), true),
          ]),
          { m: { a: [{ bad: "x" }] } },
          "Unsupported object value for field m.a[0] at row 0.",
        ],
        [
          new Schema([
            new Field("m", mapOf(new Utf8(), structWithIntMap), true),
          ]),
          { m: { a: new Map([["x", { bad: "x" }]]) } },
          "Unsupported object value for field m.a.x at row 0.",
        ],
        [
          new Schema([
            new Field(
              "m",
              mapOf(new Utf8(), mapOf(new Utf8(), intKeyMap)),
              true,
            ),
          ]),
          { m: { a: new Map([["b", { bad: "x" }]]) } },
          "Unsupported object value for field m.a[b] at row 0.",
        ],
        [
          new Schema([
            new Field(
              "m",
              mapOf(new Utf8(), mapOf(new Utf8(), intKeyMap)),
              true,
            ),
          ]),
          { m: { outer: [{ bad: "x", alsoBad: "y" }] } },
          "Unsupported object value for field m.outer at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), intKeyMap), true)]),
          { m: { outer: Object.assign([], { bad: "x" }) } },
          "Unsupported object value for field m.outer at row 0.",
        ],
        [
          new Schema([new Field("m", mapOf(new Utf8(), intKeyMap), true)]),
          { m: { outer: Object.assign(new Set(), { bad: "x" }) } },
          "Unsupported object value for field m.outer at row 0.",
        ],
        [
          new Schema([
            new Field(
              "m",
              mapOf(
                new Utf8(),
                new Dictionary(
                  new List(new Field("item", intKeyMap, true)),
                  new Int32(),
                ),
              ),
              true,
            ),
          ]),
          { m: { a: [{ bad: "x" }] } },
          "Unsupported object value for field m.a[0] at row 0.",
        ],
        [
          new Schema([
            new Field(
              "m",
              mapOf(new Utf8(), new Dictionary(structWithIntMap, new Int32())),
              true,
            ),
          ]),
          { m: { a: new Map([["x", { bad: "x" }]]) } },
          "Unsupported object value for field m.a.x at row 0.",
        ],
      ] as const) {
        expect(() => makeArrowTable([row], { schema })).toThrow(message);
      }

      // TypedArray values still work for FixedSizeList<Float32> inside a plain-object map.
      const fslMapSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new FixedSizeList(2, new Field("item", new Float32(), true)),
          ),
          true,
        ),
      ]);
      const fslMapTable = makeArrowTable(
        [{ m: { a: Float32Array.of(1, 2) } }],
        { schema: fslMapSchema },
      );
      expect(
        Array.from(
          fslMapTable.toArray()[0].m as Iterable<[string, ArrayLike<number>]>,
          ([k, v]) => [k, Array.from(v)],
        ),
      ).toEqual([["a", [1, 2]]]);

      // Valid JS Maps inside a positional or Map-form struct in a string-keyed map.
      const nestedStructMapSchema = new Schema([
        new Field("m", mapOf(new Utf8(), structWithIntMap), true),
      ]);

      // Dynamic getters, Proxies, and overridden Map iterators are read once
      // so validation and conversion observe the same snapshot.
      const nestedIntMapSchema = new Schema([
        new Field("m", mapOf(new Utf8(), intKeyMap), true),
      ]);
      const readNested = (table: ReturnType<typeof makeArrowTable>) =>
        Array.from(
          table.toArray()[0].m as Iterable<
            [string, Iterable<[number, string]>]
          >,
          ([k, v]) => [k, Array.from(v)],
        );

      let goodReads = 0;
      const goodGetterObj = {
        get a() {
          goodReads += 1;
          return goodReads === 1 ? new Map([[7, "ok"]]) : { bad: "x" };
        },
      };
      expect(
        readNested(
          makeArrowTable([{ m: goodGetterObj }], {
            schema: nestedIntMapSchema,
          }),
        ),
      ).toEqual([["a", [[7, "ok"]]]]);
      expect(goodReads).toBe(1);

      let badReads = 0;
      const badGetterObj = {
        get a() {
          badReads += 1;
          return badReads === 1 ? { bad: "x" } : new Map([[7, "ok"]]);
        },
      };
      expect(() =>
        makeArrowTable([{ m: badGetterObj }], { schema: nestedIntMapSchema }),
      ).toThrow("Unsupported object value for field m.a at row 0.");
      expect(badReads).toBe(1);

      const realmState = vm.runInNewContext(
        "({ reads: 0, make() { const self = this; return { get a() { self.reads += 1; return self.reads === 1 ? new Map([[9, 'xr']]) : { bad: 'x' }; } }; } })",
      );
      expect(
        readNested(
          makeArrowTable([{ m: realmState.make() }], {
            schema: nestedIntMapSchema,
          }),
        ),
      ).toEqual([["a", [[9, "xr"]]]]);
      expect(realmState.reads).toBe(1);

      let proxyReads = 0;
      const proxyObj = new Proxy(
        { a: new Map([[11, "px"]]) },
        {
          get(target, prop, receiver) {
            if (prop === "a") {
              proxyReads += 1;
              return proxyReads === 1 ? target.a : { bad: "x" };
            }
            return Reflect.get(target, prop, receiver);
          },
        },
      );
      expect(
        readNested(
          makeArrowTable([{ m: proxyObj }], { schema: nestedIntMapSchema }),
        ),
      ).toEqual([["a", [[11, "px"]]]]);
      expect(proxyReads).toBe(1);

      let rowReads = 0;
      const rowGetter = {
        get m() {
          rowReads += 1;
          return rowReads === 1
            ? { a: new Map([[12, "row"]]) }
            : { a: { bad: "x" } };
        },
      };
      expect(
        readNested(makeArrowTable([rowGetter], { schema: nestedIntMapSchema })),
      ).toEqual([["a", [[12, "row"]]]]);
      expect(rowReads).toBe(1);

      let mapRowReads = 0;
      const mapRowGetter = {
        get a() {
          mapRowReads += 1;
          return mapRowReads === 1 ? new Map([[13, "mr"]]) : { bad: "x" };
        },
      };
      expect(
        readNested(
          makeArrowTable(
            [
              new Map([["m", mapRowGetter]]) as unknown as Record<
                string,
                unknown
              >,
            ],
            {
              schema: nestedIntMapSchema,
            },
          ),
        ),
      ).toEqual([["a", [[13, "mr"]]]]);
      expect(mapRowReads).toBe(1);

      let structReads = 0;
      const structGetter = {
        a: {
          get x() {
            structReads += 1;
            return structReads === 1 ? new Map([[14, "st"]]) : { bad: "x" };
          },
        },
      };
      const structGetterTable = makeArrowTable([{ m: structGetter }], {
        schema: nestedStructMapSchema,
      });
      expect(
        Array.from(
          structGetterTable.toArray()[0].m as Iterable<
            [string, { x: Iterable<[number, string]> }]
          >,
          ([k, v]) => [k, Array.from(v.x)],
        ),
      ).toEqual([["a", [[14, "st"]]]]);
      expect(structReads).toBe(1);

      let arrayReads = 0;
      const arrWithGetter: unknown[] = [];
      Object.defineProperty(arrWithGetter, 0, {
        enumerable: true,
        configurable: true,
        get() {
          arrayReads += 1;
          return arrayReads === 1 ? new Map([[15, "ar"]]) : { bad: "x" };
        },
      });
      const arrayMapSchema = new Schema([
        new Field(
          "m",
          mapOf(new Utf8(), new List(new Field("item", intKeyMap, true))),
          true,
        ),
      ]);
      const arrayGetterTable = makeArrowTable([{ m: { a: arrWithGetter } }], {
        schema: arrayMapSchema,
      });
      expect(
        Array.from(
          arrayGetterTable.toArray()[0].m as Iterable<
            [string, Iterable<Iterable<[number, string]>>]
          >,
          ([k, v]) => [k, Array.from(v, (inner) => Array.from(inner))],
        ),
      ).toEqual([["a", [[[15, "ar"]]]]]);
      expect(arrayReads).toBe(1);

      let iterCalls = 0;
      const customIterMap = new Map<number, string>([[16, "it"]]);
      Object.defineProperty(customIterMap, Symbol.iterator, {
        value() {
          iterCalls += 1;
          const entries: [number, string][] =
            iterCalls === 1
              ? [[16, "it"]]
              : [["bad" as unknown as number, "x"]];
          return entries[Symbol.iterator]();
        },
      });
      expect(
        readNested(
          makeArrowTable([{ m: { a: customIterMap } }], {
            schema: nestedIntMapSchema,
          }),
        ),
      ).toEqual([["a", [[16, "it"]]]]);
      expect(iterCalls).toBe(1);

      // Plain objects with a length getter or strict Proxy are snapshotted
      // before any vector or row probe can read length or Symbol.toStringTag.
      const readMapEntries = (value: unknown): unknown =>
        value == null
          ? null
          : Array.from(value as Iterable<[unknown, unknown]>);
      const simpleIntMapSchema = new Schema([
        new Field("m", mapOf(new Utf8(), new Int32()), true),
      ]);
      let lenReads = 0;
      const lenGetterObj = {
        get length() {
          lenReads += 1;
          return lenReads;
        },
      };
      expect(
        readMapEntries(
          makeArrowTable([{ m: lenGetterObj }], {
            schema: simpleIntMapSchema,
          }).toArray()[0].m,
        ),
      ).toEqual([["length", 1]]);
      expect(lenReads).toBe(1);

      const selfDeletingLenObj: Record<string, unknown> = {};
      Object.defineProperty(selfDeletingLenObj, "length", {
        enumerable: true,
        configurable: true,
        get() {
          delete selfDeletingLenObj.length;
          return 1;
        },
      });
      expect(
        readMapEntries(
          makeArrowTable([{ m: selfDeletingLenObj }], {
            schema: simpleIntMapSchema,
          }).toArray()[0].m,
        ),
      ).toEqual([["length", 1]]);

      const strictProxy = new Proxy(
        { a: 1 },
        {
          get(target, prop, receiver) {
            if (typeof prop === "symbol" || !Object.hasOwn(target, prop)) {
              throw new Error(`Unexpected read: ${String(prop)}`);
            }
            return Reflect.get(target, prop, receiver);
          },
        },
      );
      expect(
        readMapEntries(
          makeArrowTable([{ m: strictProxy }], {
            schema: simpleIntMapSchema,
          }).toArray()[0].m,
        ),
      ).toEqual([["a", 1]]);

      // Iterators that reuse one mutable [key, value] tuple keep every entry.
      const reusedTupleMap = new Map<number, string>();
      Object.defineProperty(reusedTupleMap, Symbol.iterator, {
        value() {
          const pair: [number, string] = [0, ""];
          let step = 0;
          return {
            next() {
              if (step === 0) {
                step += 1;
                pair[0] = 1;
                pair[1] = "one";
                return { done: false, value: pair };
              }
              if (step === 1) {
                step += 1;
                pair[0] = 2;
                pair[1] = "two";
                return { done: false, value: pair };
              }
              return { done: true, value: undefined };
            },
          };
        },
      });
      expect(
        readNested(
          makeArrowTable([{ m: { a: reusedTupleMap } }], {
            schema: nestedIntMapSchema,
          }),
        ),
      ).toEqual([
        [
          "a",
          [
            [1, "one"],
            [2, "two"],
          ],
        ],
      ]);

      // Single-use Symbol.iterator on a Map row or Map struct still preserves
      // repeated rows because Map.prototype.entries reads [[MapData]] directly.
      const singleUseRow = new Map<string, unknown>([
        ["id", 42],
        ["m", new Map([["a", 1]])],
      ]);
      const singleUseRowIter = singleUseRow.entries();
      Object.defineProperty(singleUseRow, Symbol.iterator, {
        value: () => singleUseRowIter,
      });
      const singleUseRowSchema = new Schema([
        new Field("id", new Int32(), true),
        new Field("m", mapOf(new Utf8(), new Int32()), true),
      ]);
      const singleUseRowTable = makeArrowTable(
        [
          singleUseRow as unknown as Record<string, unknown>,
          singleUseRow as unknown as Record<string, unknown>,
        ],
        { schema: singleUseRowSchema },
      );
      expect(
        singleUseRowTable.toArray().map((row) => ({
          id: row.id,
          m: readMapEntries(row.m),
        })),
      ).toEqual([
        { id: 42, m: [["a", 1]] },
        { id: 42, m: [["a", 1]] },
      ]);

      const singleUseStruct = new Map<string, unknown>([
        ["x", 42],
        ["m", new Map([["a", 1]])],
      ]);
      const singleUseStructIter = singleUseStruct.entries();
      Object.defineProperty(singleUseStruct, Symbol.iterator, {
        value: () => singleUseStructIter,
      });
      const singleUseStructSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field("x", new Int32(), true),
            new Field("m", mapOf(new Utf8(), new Int32()), true),
          ]),
          true,
        ),
      ]);
      const singleUseStructTable = makeArrowTable(
        [{ s: singleUseStruct }, { s: singleUseStruct }],
        { schema: singleUseStructSchema },
      );
      expect(
        singleUseStructTable.toArray().map((row) => {
          const s = row.s as { x: number; m: unknown };
          return { x: s.x, m: readMapEntries(s.m) };
        }),
      ).toEqual([
        { x: 42, m: [["a", 1]] },
        { x: 42, m: [["a", 1]] },
      ]);

      // Snapshotting a row or struct with an enumerable getter preserves
      // unrelated non-enumerable own fields and non-Object.prototype fields.
      const rowWithProto = Object.create({ y: 99 }) as Record<string, unknown>;
      Object.defineProperty(rowWithProto, "x", {
        value: 42,
        enumerable: false,
      });
      Object.defineProperty(rowWithProto, "m", {
        enumerable: true,
        get() {
          return new Map([["a", 1]]);
        },
      });
      const rowPreserveSchema = new Schema([
        new Field("x", new Int32(), true),
        new Field("y", new Int32(), true),
        new Field("m", mapOf(new Utf8(), new Int32()), true),
      ]);
      const rowPreserveTable = makeArrowTable(
        [rowWithProto, { x: 1, y: 2, m: new Map() }],
        { schema: rowPreserveSchema },
      );
      expect(rowPreserveTable.toArray()[0].x).toBe(42);
      expect(rowPreserveTable.toArray()[0].y).toBe(99);
      expect(readMapEntries(rowPreserveTable.toArray()[0].m)).toEqual([
        ["a", 1],
      ]);

      const nestedStructWithHidden = Object.create(null) as Record<
        string,
        unknown
      >;
      Object.defineProperty(nestedStructWithHidden, "x", {
        value: 42,
        enumerable: false,
      });
      Object.defineProperty(nestedStructWithHidden, "m", {
        enumerable: true,
        get() {
          return new Map([["a", 1]]);
        },
      });
      const nestedStructPreserveSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field("x", new Int32(), true),
            new Field("m", mapOf(new Utf8(), new Int32()), true),
          ]),
          true,
        ),
      ]);
      const nestedStructPreserveTable = makeArrowTable(
        [{ s: nestedStructWithHidden }, { s: { x: 1, m: new Map() } }],
        { schema: nestedStructPreserveSchema },
      );
      const sRow0 = nestedStructPreserveTable.toArray()[0].s as {
        x: number;
        m: unknown;
      };
      expect(sRow0.x).toBe(42);
      expect(readMapEntries(sRow0.m)).toEqual([["a", 1]]);

      // Transparent Proxy around a row or struct preserves non-enumerable
      // fields for both existing JS Maps and plain-object maps.
      for (const mapVal of [new Map([["a", 1]]), { a: 1 }]) {
        const hiddenRow = {} as Record<string, unknown>;
        Object.defineProperty(hiddenRow, "x", {
          value: 42,
          enumerable: false,
        });
        hiddenRow.m = mapVal;
        const proxiedRow = new Proxy(hiddenRow, {});
        const proxiedRowTbl = makeArrowTable(
          [proxiedRow, { x: 1, m: new Map() }],
          {
            schema: new Schema([
              new Field("x", new Int32(), true),
              new Field("m", mapOf(new Utf8(), new Int32()), true),
            ]),
          },
        );
        expect(proxiedRowTbl.toArray()[0].x).toBe(42);
        expect(readMapEntries(proxiedRowTbl.toArray()[0].m)).toEqual([
          ["a", 1],
        ]);

        const hiddenStruct = {} as Record<string, unknown>;
        Object.defineProperty(hiddenStruct, "x", {
          value: 42,
          enumerable: false,
        });
        hiddenStruct.m = mapVal;
        const proxiedStructTbl = makeArrowTable(
          [{ s: new Proxy(hiddenStruct, {}) }, { s: { x: 1, m: new Map() } }],
          { schema: nestedStructPreserveSchema },
        );
        const ps0 = proxiedStructTbl.toArray()[0].s as {
          x: number;
          m: unknown;
        };
        expect(ps0.x).toBe(42);
        expect(readMapEntries(ps0.m)).toEqual([["a", 1]]);
      }

      // Own enumerable fields shadowing an inherited setter or getter-only
      // prototype keep their own values without invoking prototype accessors.
      let setterCalls = 0;
      const setterProto = Object.defineProperties(Object.create(null), {
        x: {
          set(_v: number) {
            setterCalls += 1;
          },
          get(): number {
            return 88;
          },
          enumerable: true,
          configurable: true,
        },
      });
      const getterOnlyProto = Object.defineProperties(Object.create(null), {
        x: {
          get(): number {
            return 88;
          },
          enumerable: true,
          configurable: true,
        },
      });
      for (const proto of [setterProto, getterOnlyProto]) {
        for (const mapVal of [new Map([["a", 1]]), { a: 1 }]) {
          const shadowRow = Object.create(proto) as Record<string, unknown>;
          Object.defineProperty(shadowRow, "x", {
            value: 42,
            enumerable: true,
            configurable: true,
          });
          shadowRow.m = mapVal;
          const shadowRowTbl = makeArrowTable(
            [shadowRow, { x: 1, m: new Map() }],
            {
              schema: new Schema([
                new Field("x", new Int32(), true),
                new Field("m", mapOf(new Utf8(), new Int32()), true),
              ]),
            },
          );
          expect(shadowRowTbl.toArray()[0].x).toBe(42);
          expect(readMapEntries(shadowRowTbl.toArray()[0].m)).toEqual([
            ["a", 1],
          ]);

          const shadowStruct = Object.create(proto) as Record<string, unknown>;
          Object.defineProperty(shadowStruct, "x", {
            value: 42,
            enumerable: true,
            configurable: true,
          });
          shadowStruct.m = mapVal;
          const shadowStructTbl = makeArrowTable(
            [{ s: shadowStruct }, { s: { x: 1, m: new Map() } }],
            { schema: nestedStructPreserveSchema },
          );
          const ss0 = shadowStructTbl.toArray()[0].s as {
            x: number;
            m: unknown;
          };
          expect(ss0.x).toBe(42);
          expect(readMapEntries(ss0.m)).toEqual([["a", 1]]);
        }
      }
      expect(setterCalls).toBe(0);

      // Cross-realm strict Proxy rejecting symbol and absent-key reads.
      const strictCrossProxy = new Proxy(vm.runInNewContext("({ a: 1 })"), {
        get(target, prop, receiver) {
          if (typeof prop === "symbol" || !Object.hasOwn(target, prop)) {
            throw new Error(`Unexpected read: ${String(prop)}`);
          }
          return Reflect.get(target, prop, receiver);
        },
      });
      expect(
        readMapEntries(
          makeArrowTable([{ m: strictCrossProxy }], {
            schema: simpleIntMapSchema,
          }).toArray()[0].m,
        ),
      ).toEqual([["a", 1]]);

      // Proxy with custom ownKeys order preserves insertion order in the Map.
      const orderedProxy = new Proxy(
        { x: 1, "2": 2, "1": 3 },
        {
          ownKeys() {
            return ["x", "2", "1"];
          },
        },
      );
      expect(
        readMapEntries(
          makeArrowTable([{ m: orderedProxy }], {
            schema: simpleIntMapSchema,
          }).toArray()[0].m,
        ),
      ).toEqual([
        ["x", 1],
        ["2", 2],
        ["1", 3],
      ]);

      // Existing non-map positional List<Struct> validation stays unchanged.
      const listStructSchema = new Schema([
        new Field(
          "xs",
          new List(
            new Field(
              "item",
              new Struct([
                new Field(
                  "s",
                  new Struct([new Field("id", new Int32(), true)]),
                  true,
                ),
                new Field("b", new Binary(), true),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable([{ xs: [[{}, null]] }], { schema: listStructSchema }),
      ).toThrow("Unsupported object value for field xs[0][0] at row 0.");
      expect(() =>
        makeArrowTable([{ xs: [[null, new ArrayBuffer(2)]] }], {
          schema: listStructSchema,
        }),
      ).toThrow("Unsupported object value for field xs[0][1] at row 0.");

      // JS Map rows holding a Map with a single-use iterator keep all entries.
      const makeSingleUseMap = () => {
        const inner = new Map<string, number>([["a", 1]]);
        const single = inner.entries();
        Object.defineProperty(inner, Symbol.iterator, {
          value: () => single,
        });
        return inner;
      };
      expect(
        readMapEntries(
          makeArrowTable(
            [
              new Map([["m", makeSingleUseMap()]]) as unknown as Record<
                string,
                unknown
              >,
            ],
            { schema: simpleIntMapSchema },
          ).toArray()[0].m,
        ),
      ).toEqual([["a", 1]]);
      const twoMapSchema = new Schema([
        new Field("m", mapOf(new Utf8(), new Int32()), true),
        new Field("m2", mapOf(new Utf8(), new Int32()), true),
      ]);
      const twoMapRow = makeArrowTable(
        [
          new Map<string, unknown>([
            ["m", makeSingleUseMap()],
            ["m2", { b: 2 }],
          ]) as unknown as Record<string, unknown>,
        ],
        { schema: twoMapSchema },
      ).toArray()[0];
      expect(readMapEntries(twoMapRow.m)).toEqual([["a", 1]]);
      expect(readMapEntries(twoMapRow.m2)).toEqual([["b", 2]]);

      // Cross-realm objects with Symbol.toStringTag stay rejected as structs,
      // including a transparent Proxy with an inherited Symbol.toStringTag.
      const taggedPlain = vm.runInNewContext(
        "({ [Symbol.toStringTag]: 'Tag', a: 1 })",
      );
      const taggedProxy = new Proxy(taggedPlain, {});
      const inheritedTaggedProxy = new Proxy(
        vm.runInNewContext(
          "Object.create(Object.assign(Object.create(null), { [Symbol.toStringTag]: 'Tag' }), { a: { value: 1, enumerable: true } })",
        ),
        {},
      );
      const protoTaggedProxy = new Proxy(
        vm.runInNewContext(
          "Object.prototype[Symbol.toStringTag] = 'Tag'; ({ a: 1 })",
        ),
        {},
      );
      const taggedSchema = new Schema([
        new Field("s", new Struct([new Field("a", new Int32(), true)]), true),
      ]);
      for (const tagged of [
        taggedPlain,
        taggedProxy,
        inheritedTaggedProxy,
        protoTaggedProxy,
      ]) {
        expect(() =>
          makeArrowTable([{ s: tagged }], { schema: taggedSchema }),
        ).toThrow("Unsupported object value for field s at row 0.");
        expect(() => makeArrowTable([{ s: tagged }])).toThrow(
          "Unsupported object value for field s at row 0.",
        );
      }

      // Cross-realm Proxy rejecting getOwnPropertyDescriptor on symbols still
      // works as a struct and as a plain-object string-keyed map.
      const strictDescProxy = new Proxy(vm.runInNewContext("({ a: 1 })"), {
        getOwnPropertyDescriptor(target, prop) {
          if (typeof prop === "symbol") {
            throw new Error(`Unexpected descriptor read: ${String(prop)}`);
          }
          return Reflect.getOwnPropertyDescriptor(target, prop);
        },
      });
      expect(
        makeArrowTable([{ s: strictDescProxy }], {
          schema: taggedSchema,
        }).toArray()[0].s.a,
      ).toBe(1);
      expect(makeArrowTable([{ s: strictDescProxy }]).toArray()[0].s.a).toBe(1);
      expect(
        readMapEntries(
          makeArrowTable([{ m: strictDescProxy }], {
            schema: simpleIntMapSchema,
          }).toArray()[0].m,
        ),
      ).toEqual([["a", 1]]);

      // Struct getters inside a Map row are not read during map conversion.
      let mapRowStructReads = 0;
      const mapRowStruct = {
        get m() {
          mapRowStructReads += 1;
          if (mapRowStructReads > 2) {
            throw new Error("too many reads");
          }
          return new Map([["a", mapRowStructReads]]);
        },
      };
      const mapRowStructTable = makeArrowTable(
        [new Map([["s", mapRowStruct]]) as unknown as Record<string, unknown>],
        {
          schema: new Schema([
            new Field(
              "s",
              new Struct([
                new Field("m", mapOf(new Utf8(), new Int32()), true),
              ]),
              true,
            ),
          ]),
        },
      );
      expect(
        readMapEntries((mapRowStructTable.toArray()[0].s as { m: unknown }).m),
      ).toEqual([["a", 2]]);
      expect(mapRowStructReads).toBe(2);

      // Plain-object maps inside getter or proxied structs in Map rows are
      // converted and validated once, including strict cross-realm Proxies.
      const mapRowNestedSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field(
              "m",
              mapOf(new Utf8(), mapOf(new Int32(), new Utf8())),
              true,
            ),
          ]),
          true,
        ),
      ]);
      const mapRowSimpleSchema = new Schema([
        new Field(
          "s",
          new Struct([new Field("m", mapOf(new Utf8(), new Int32()), true)]),
          true,
        ),
      ]);
      const makeSingleReadMapObj = () => {
        let reads = 0;
        const obj = {
          get a() {
            reads += 1;
            return reads === 1 ? new Map([[7, "first"]]) : { bad: "second" };
          },
        };
        return { obj, getReads: () => reads };
      };
      for (const wrap of [
        (m: unknown) => ({
          get m() {
            return m;
          },
        }),
        (m: unknown) => new Proxy({ m }, {}),
      ]) {
        const single = makeSingleReadMapObj();
        const nestedRowTable = makeArrowTable(
          [
            new Map([["s", wrap(single.obj)]]) as unknown as Record<
              string,
              unknown
            >,
          ],
          { schema: mapRowNestedSchema },
        );
        const nestedEntries = Array.from(
          (nestedRowTable.toArray()[0].s as { m: Iterable<[string, unknown]> })
            .m,
          ([k, v]) => [k, readMapEntries(v)],
        );
        expect(nestedEntries).toEqual([["a", [[7, "first"]]]]);
        expect(single.getReads()).toBe(1);

        const proxyRowTable = makeArrowTable(
          [
            new Map([["s", wrap(strictCrossProxy)]]) as unknown as Record<
              string,
              unknown
            >,
          ],
          { schema: mapRowSimpleSchema },
        );
        expect(
          readMapEntries((proxyRowTable.toArray()[0].s as { m: unknown }).m),
        ).toEqual([["a", 1]]);
      }

      let mapRowUnknownReads = 0;
      const mapRowUnknownSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field(
              "m",
              mapOf(
                new Utf8(),
                new Struct([new Field("id", new Int32(), true)]),
              ),
              true,
            ),
          ]),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable(
          [
            new Map([
              [
                "s",
                {
                  get m() {
                    mapRowUnknownReads += 1;
                    return { k: { id: 1, extra: 2 } };
                  },
                },
              ],
            ]) as unknown as Record<string, unknown>,
          ],
          { schema: mapRowUnknownSchema },
        ),
      ).toThrow("Found field not in schema: s.m[k].extra at row 0");
      expect(mapRowUnknownReads).toBe(1);

      // Nested nullable parent getters in Map rows are read once and keep
      // their siblings and child maps consistent.
      const nestedParentSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field(
              "t",
              new Struct([
                new Field("m", mapOf(new Utf8(), new Int32()), true),
              ]),
              true,
            ),
          ]),
          true,
        ),
      ]);
      let nestedParentReads = 0;
      const nestedParentTable = makeArrowTable(
        [
          new Map([
            [
              "s",
              {
                get t() {
                  nestedParentReads += 1;
                  return nestedParentReads === 1 ? { m: { a: 7 } } : null;
                },
              },
            ],
          ]) as unknown as Record<string, unknown>,
        ],
        { schema: nestedParentSchema },
      );
      expect(nestedParentReads).toBe(1);
      expect(
        readMapEntries(
          (nestedParentTable.toArray()[0].s as { t: { m: unknown } }).t.m,
        ),
      ).toEqual([["a", 7]]);

      const nestedSiblingSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field(
              "t",
              new Struct([
                new Field("id", new Int32(), true),
                new Field("m", mapOf(new Utf8(), new Int32()), true),
              ]),
              true,
            ),
          ]),
          true,
        ),
      ]);
      let nestedSiblingReads = 0;
      const nestedSiblingTable = makeArrowTable(
        [
          new Map([
            [
              "s",
              {
                get t() {
                  nestedSiblingReads += 1;
                  return nestedSiblingReads === 1
                    ? { id: 1, m: { a: 1 } }
                    : { id: 3, m: { a: 2 } };
                },
              },
            ],
          ]) as unknown as Record<string, unknown>,
        ],
        { schema: nestedSiblingSchema },
      );
      expect(nestedSiblingReads).toBe(1);
      const siblingRow = nestedSiblingTable.toArray()[0].s as {
        t: { id: number; m: unknown };
      };
      expect(siblingRow.t.id).toBe(1);
      expect(readMapEntries(siblingRow.t.m)).toEqual([["a", 1]]);

      // Hidden and inherited struct fields inside plain-object maps are
      // materialized onto the snapshot so validation and unknown-field checks
      // see every field Arrow reads, without leaking Object.prototype builtins.
      const hiddenMapSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([
              new Field("id", new Int32(), true),
              new Field("inner", mapOf(new Int32(), new Utf8()), true),
            ]),
          ),
          true,
        ),
      ]);
      const hiddenInner = { id: 1 };
      Object.defineProperty(hiddenInner, "inner", { value: { bad: "abc" } });
      const emptyHiddenInner = {};
      Object.defineProperty(emptyHiddenInner, "inner", {
        value: { bad: "abc" },
      });
      const inheritedInner = Object.create(
        Object.assign(Object.create(null), { inner: { bad: "abc" } }),
      );
      inheritedInner.id = 1;
      const crossProtoInner = vm.runInNewContext(
        "Object.prototype.inner = { bad: 'abc' }; ({ id: 1 })",
      );
      for (const badValue of [
        hiddenInner,
        emptyHiddenInner,
        inheritedInner,
        crossProtoInner,
      ]) {
        for (const row of [
          { m: { a: badValue } },
          new Map([["m", { a: badValue }]]) as unknown as Record<
            string,
            unknown
          >,
        ]) {
          expect(() =>
            makeArrowTable([row], { schema: hiddenMapSchema }),
          ).toThrow("Unsupported object value for field m.a.inner at row 0.");
        }
      }

      const hiddenUnknownSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([
              new Field("id", new Int32(), true),
              new Field(
                "inner",
                mapOf(
                  new Utf8(),
                  new Struct([new Field("x", new Int32(), true)]),
                ),
                true,
              ),
            ]),
          ),
          true,
        ),
      ]);
      const hiddenUnknown = { id: 1 };
      Object.defineProperty(hiddenUnknown, "inner", {
        value: { k: { x: 1, extra: 2 } },
      });
      const inheritedUnknown = Object.create(
        Object.assign(Object.create(null), {
          inner: { k: { x: 1, extra: 2 } },
        }),
      );
      inheritedUnknown.id = 1;
      for (const badUnknown of [hiddenUnknown, inheritedUnknown]) {
        for (const row of [
          { m: { a: badUnknown } },
          new Map([["m", { a: badUnknown }]]) as unknown as Record<
            string,
            unknown
          >,
        ]) {
          expect(() =>
            makeArrowTable([row], { schema: hiddenUnknownSchema }),
          ).toThrow("Found field not in schema: m[a].inner[k].extra at row 0");
        }
      }

      for (const wrapRow of [
        (m: unknown) => ({ m }),
        (m: unknown) =>
          new Map([["m", m]]) as unknown as Record<string, unknown>,
      ]) {
        let hiddenGetterReads = 0;
        const validHidden: Record<string, unknown> = {};
        Object.defineProperty(validHidden, "id", {
          get() {
            hiddenGetterReads += 1;
            return 42;
          },
        });
        Object.defineProperty(validHidden, "inner", {
          value: { k: { x: 1 } },
        });
        const validHiddenTable = makeArrowTable([wrapRow({ a: validHidden })], {
          schema: hiddenUnknownSchema,
        });
        const validHiddenEntries = Array.from(
          validHiddenTable.toArray()[0].m as Iterable<
            [string, { id: number; inner: Iterable<[string, { x: number }]> }]
          >,
          ([k, v]) => [k, v.id, Array.from(v.inner, ([ik, iv]) => [ik, iv.x])],
        );
        expect(validHiddenEntries).toEqual([["a", 42, [["k", 1]]]]);
        expect(hiddenGetterReads).toBe(1);
      }

      const toStringSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([new Field("toString", new Utf8(), true)]),
          ),
          true,
        ),
      ]);
      for (const row of [
        { m: { a: vm.runInNewContext("({})") } },
        new Map([
          ["m", { a: vm.runInNewContext("({})") }],
        ]) as unknown as Record<string, unknown>,
      ]) {
        const toStringTable = makeArrowTable([row], { schema: toStringSchema });
        const toStringEntries = Array.from(
          toStringTable.toArray()[0].m as Iterable<
            [string, Iterable<[string, unknown]>]
          >,
          ([k, v]) => [k, new Map(v).get("toString")],
        );
        expect(toStringEntries).toEqual([["a", null]]);
      }

      // Hidden and inherited getters keep their original `this` receiver when
      // a sibling plain-object map triggers snapshotting, without running if
      // the field is never observed.
      const receiverSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field("id", new Int32(), true),
            new Field("m", mapOf(new Utf8(), new Int32()), true),
          ]),
          true,
        ),
      ]);
      const makeOwnGetterStruct = () => {
        const s: Record<string, unknown> = { m: { a: 7 } };
        const ids = new WeakMap<object, number>([[s, 42]]);
        Object.defineProperty(s, "id", {
          get() {
            return ids.get(this);
          },
        });
        return s;
      };
      const makeInheritedGetterStruct = () => {
        const ids = new WeakMap<object, number>();
        const proto = Object.create(null);
        Object.defineProperty(proto, "id", {
          get() {
            return ids.get(this);
          },
        });
        const s: Record<string, unknown> = Object.assign(Object.create(proto), {
          m: { a: 7 },
        });
        ids.set(s, 42);
        return s;
      };
      for (const makeStruct of [
        makeOwnGetterStruct,
        makeInheritedGetterStruct,
      ]) {
        for (const row of [
          new Map([["s", makeStruct()]]) as unknown as Record<string, unknown>,
          { s: makeStruct() },
        ]) {
          const receiverTable = makeArrowTable([row, { s: { id: 1 } }], {
            schema: receiverSchema,
          });
          const first = receiverTable.toArray()[0].s as {
            id: number;
            m: unknown;
          };
          expect(first.id).toBe(42);
          expect(readMapEntries(first.m)).toEqual([["a", 7]]);
        }
      }
      const lazyStruct: Record<string, unknown> = { m: { a: 7 } };
      Object.defineProperty(lazyStruct, "id", {
        get() {
          throw new Error("should not run");
        },
      });
      for (const row of [
        { s: lazyStruct },
        new Map([["s", lazyStruct]]) as unknown as Record<string, unknown>,
      ]) {
        expect(() =>
          makeArrowTable([row], { schema: receiverSchema }),
        ).not.toThrow();
      }

      // Null-prototype user records with `hasOwnProperty` and `toString` are
      // not mistaken for cross-realm Object.prototype.
      const ownSpoofed = Object.create(null);
      Object.defineProperty(ownSpoofed, "hasOwnProperty", { value: 1 });
      Object.defineProperty(ownSpoofed, "toString", { value: "mine" });
      const inheritedSpoofedProto = Object.create(null);
      Object.defineProperty(inheritedSpoofedProto, "hasOwnProperty", {
        value: 1,
      });
      Object.defineProperty(inheritedSpoofedProto, "toString", {
        value: "mine",
      });
      const inheritedSpoofed = Object.create(inheritedSpoofedProto);
      for (const value of [ownSpoofed, inheritedSpoofed]) {
        for (const row of [
          { m: { a: value } },
          new Map([["m", { a: value }]]) as unknown as Record<string, unknown>,
        ]) {
          const spoofedTable = makeArrowTable([row], {
            schema: toStringSchema,
          });
          const entries = Array.from(
            spoofedTable.toArray()[0].m as Iterable<
              [string, Iterable<[string, unknown]>]
            >,
            ([k, v]) => [k, new Map(v).get("toString")],
          );
          expect(entries).toEqual([["a", "mine"]]);
        }
      }

      const toStringMapSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([
              new Field("toString", mapOf(new Int32(), new Utf8()), true),
            ]),
          ),
          true,
        ),
      ]);
      const ownSpoofedBadMap = Object.create(null);
      Object.defineProperty(ownSpoofedBadMap, "hasOwnProperty", { value: 1 });
      Object.defineProperty(ownSpoofedBadMap, "toString", {
        value: { bad: "abc" },
      });
      const inheritedSpoofedBadProto = Object.create(null);
      Object.defineProperty(inheritedSpoofedBadProto, "hasOwnProperty", {
        value: 1,
      });
      Object.defineProperty(inheritedSpoofedBadProto, "toString", {
        value: { bad: "abc" },
      });
      const inheritedSpoofedBadMap = Object.create(inheritedSpoofedBadProto);
      const crossProtoBadMap = vm.runInNewContext(
        "Object.prototype.toString = { bad: 'abc' }; ({})",
      );
      for (const value of [
        ownSpoofedBadMap,
        inheritedSpoofedBadMap,
        crossProtoBadMap,
      ]) {
        for (const row of [
          { m: { a: value } },
          new Map([["m", { a: value }]]) as unknown as Record<string, unknown>,
        ]) {
          expect(() =>
            makeArrowTable([row], { schema: toStringMapSchema }),
          ).toThrow(
            "Unsupported object value for field m.a.toString at row 0.",
          );
        }
      }

      // Proxy-backed own and inherited getters route through the Proxy's get
      // trap rather than invoking target getters directly.
      const makeProxyOwnGetter = () => {
        const target: Record<string, unknown> = { m: { a: 7 } };
        const ids = new WeakMap<object, number>([[target, 42]]);
        Object.defineProperty(target, "id", {
          get() {
            return ids.get(this);
          },
        });
        return new Proxy(target, {
          get(t, key) {
            return Reflect.get(t, key, t);
          },
        });
      };
      const makeProxyInheritedGetter = () => {
        const ids = new WeakMap<object, number>();
        const proto = Object.create(null);
        Object.defineProperty(proto, "id", {
          get() {
            return ids.get(this);
          },
        });
        const target: Record<string, unknown> = Object.assign(
          Object.create(proto),
          { m: { a: 7 } },
        );
        ids.set(target, 42);
        return new Proxy(target, {
          get(t, key) {
            return Reflect.get(t, key, t);
          },
        });
      };
      for (const makeProxy of [makeProxyOwnGetter, makeProxyInheritedGetter]) {
        for (const row of [
          { s: makeProxy() },
          new Map([["s", makeProxy()]]) as unknown as Record<string, unknown>,
        ]) {
          const proxyReceiverTable = makeArrowTable([row, { s: { id: 1 } }], {
            schema: receiverSchema,
          });
          const first = proxyReceiverTable.toArray()[0].s as {
            id: number;
            m: unknown;
          };
          expect(first.id).toBe(42);
          expect(readMapEntries(first.m)).toEqual([["a", 7]]);
        }
      }
      const makeBlockedIdProxy = () => {
        const target: Record<string, unknown> = { m: { a: 7 } };
        Object.defineProperty(target, "id", { value: 1 });
        return new Proxy(target, {
          get(t, key, r) {
            if (key === "id") {
              throw new Error("blocked id");
            }
            return Reflect.get(t, key, r);
          },
        });
      };
      for (const row of [
        { s: makeBlockedIdProxy() },
        new Map([["s", makeBlockedIdProxy()]]) as unknown as Record<
          string,
          unknown
        >,
      ]) {
        expect(() =>
          makeArrowTable([row, { s: { id: 1 } }], { schema: receiverSchema }),
        ).toThrow("blocked id");
      }

      // Replaced cross-realm Object.prototype.__proto__ and toString getters
      // stay preserved and validated rather than skipped as native builtins.
      const protoFieldSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([new Field("__proto__", new Utf8(), true)]),
          ),
          true,
        ),
      ]);
      const crossProtoVal = vm.runInNewContext(
        "Object.defineProperty(Object.prototype, '__proto__', { value: 'mine' }); ({})",
      );
      for (const row of [
        { m: { a: crossProtoVal } },
        new Map([["m", { a: crossProtoVal }]]) as unknown as Record<
          string,
          unknown
        >,
      ]) {
        const tbl = makeArrowTable([row], { schema: protoFieldSchema });
        const entries = Array.from(
          tbl.toArray()[0].m as Iterable<[string, Iterable<[string, unknown]>]>,
          ([k, v]) => [k, new Map(v).get("__proto__")],
        );
        expect(entries).toEqual([["a", "mine"]]);
      }

      const protoMapSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([
              new Field("__proto__", mapOf(new Int32(), new Utf8()), true),
            ]),
          ),
          true,
        ),
      ]);
      const crossProtoBadProtoMap = vm.runInNewContext(
        "Object.defineProperty(Object.prototype, '__proto__', { value: { bad: 'abc' } }); ({})",
      );
      for (const row of [
        { m: { a: crossProtoBadProtoMap } },
        new Map([["m", { a: crossProtoBadProtoMap }]]) as unknown as Record<
          string,
          unknown
        >,
      ]) {
        expect(() => makeArrowTable([row], { schema: protoMapSchema })).toThrow(
          "Unsupported object value for field m.a.__proto__ at row 0.",
        );
      }

      const toStringReceiverSchema = new Schema([
        new Field(
          "s",
          new Struct([
            new Field("toString", new Int32(), true),
            new Field("m", mapOf(new Utf8(), new Int32()), true),
          ]),
          true,
        ),
      ]);
      const makeCrossToStringGetter = () => {
        const ids = new WeakMap<object, number>();
        const ctx = vm.createContext({ ids });
        const s = vm.runInNewContext(
          "Object.defineProperty(Object.prototype, 'toString', { get() { return ids.get(this); } }); ({ m: { a: 7 } })",
          ctx,
        );
        ids.set(s, 42);
        return s;
      };
      for (const row of [
        { s: makeCrossToStringGetter() },
        new Map([["s", makeCrossToStringGetter()]]) as unknown as Record<
          string,
          unknown
        >,
      ]) {
        const tbl = makeArrowTable([row, { s: { toString: 1 } }], {
          schema: toStringReceiverSchema,
        });
        const first = tbl.toArray()[0].s as Iterable<[string, unknown]>;
        const firstMap = new Map(first);
        expect(firstMap.get("toString")).toBe(42);
        expect(readMapEntries(firstMap.get("m"))).toEqual([["a", 7]]);
      }

      // Cross-realm Object.prototype remains recognized when one builtin such
      // as valueOf is replaced.
      const modifiedCrossProxy = new Proxy(
        vm.runInNewContext("Object.prototype.valueOf = 1; ({ a: 1 })"),
        {
          get(target, key, receiver) {
            if (typeof key === "symbol") {
              throw new Error(String(key));
            }
            return Reflect.get(target, key, receiver);
          },
        },
      );
      expect(
        readMapEntries(
          makeArrowTable([{ m: modifiedCrossProxy }], {
            schema: simpleIntMapSchema,
          }).toArray()[0].m,
        ),
      ).toEqual([["a", 1]]);
      const modifiedCrossEmpty = vm.runInNewContext(
        "Object.prototype.valueOf = 1; ({})",
      );
      for (const row of [
        { m: { a: modifiedCrossEmpty } },
        new Map([["m", { a: modifiedCrossEmpty }]]) as unknown as Record<
          string,
          unknown
        >,
      ]) {
        const tbl = makeArrowTable([row], { schema: toStringSchema });
        const entries = Array.from(
          tbl.toArray()[0].m as Iterable<[string, Iterable<[string, unknown]>]>,
          ([k, v]) => [k, new Map(v).get("toString")],
        );
        expect(entries).toEqual([["a", null]]);
      }

      // Proxy overlay preserves inherited shadowing, prototype Proxy traps,
      // hidden configurable keys omitted by ownKeys, getters with overridden
      // `.call`, and tolerates revoked/throwing callable Proxies on prototypes.
      const shadowBase = Object.defineProperty(Object.create(null), "id", {
        get() {
          return 5;
        },
      });
      const nearData = Object.defineProperty(Object.create(shadowBase), "id", {
        value: 42,
      });
      const nearSetter = Object.defineProperty(
        Object.create(shadowBase),
        "id",
        {
          set() {
            // setter-only descriptor shadows deeper getter
          },
        },
      );
      const protoOverride = new Proxy(shadowBase, {
        get(t, k, rec) {
          if (k === "id") {
            return 42;
          }
          return Reflect.get(t, k, rec);
        },
      });
      const protoThrow = new Proxy(shadowBase, {
        get(t, k, rec) {
          if (k === "id") {
            throw new Error("blocked proto id");
          }
          return Reflect.get(t, k, rec);
        },
      });
      const makeOmittedHidden = () => {
        const target: Record<string, unknown> = { m: { a: 7 } };
        Object.defineProperty(target, "id", { value: 42, configurable: true });
        return new Proxy(target, { ownKeys: () => ["m"] });
      };
      const makeOverriddenCallGetter = () => {
        const getter = () => 42;
        (getter as unknown as Record<string, unknown>).call = () => 5;
        const r: Record<string, unknown> = { m: { a: 7 } };
        Object.defineProperty(r, "id", { get: getter });
        return r;
      };
      const { proxy: revokedFn, revoke: revokeFn } = Proxy.revocable(
        Object.prototype.hasOwnProperty,
        {},
      );
      revokeFn();
      const throwingProtoFn = new Proxy(Object.prototype.hasOwnProperty, {
        getPrototypeOf() {
          throw new Error("blocked proto");
        },
      });
      const idAndMapSchema = new Schema([
        new Field("id", new Int32(), true),
        new Field("m", mapOf(new Utf8(), new Int32()), true),
      ]);
      for (const [makeRow, expectedId, testNested] of [
        [
          () => Object.assign(Object.create(nearData), { m: { a: 7 } }),
          42,
          false,
        ],
        [
          () => Object.assign(Object.create(nearSetter), { m: { a: 7 } }),
          null,
          false,
        ],
        [
          () => Object.assign(Object.create(protoOverride), { m: { a: 7 } }),
          42,
          true,
        ],
        [makeOmittedHidden, 42, true],
        [makeOverriddenCallGetter, 42, true],
        [
          () =>
            Object.assign(
              Object.create(
                Object.defineProperty(Object.create(null), "hasOwnProperty", {
                  value: revokedFn,
                }),
              ),
              { id: 42, m: { a: 7 } },
            ),
          42,
          true,
        ],
      ] as const) {
        const topTable = makeArrowTable([makeRow(), { id: 1 }], {
          schema: idAndMapSchema,
        });
        const topRow = topTable.toArray()[0];
        expect(topRow.id).toBe(expectedId);
        expect(readMapEntries(topRow.m)).toEqual([["a", 7]]);

        if (testNested) {
          const nestedTable = makeArrowTable(
            [
              new Map([["s", makeRow()]]) as unknown as Record<string, unknown>,
              { s: { id: 1 } },
            ],
            { schema: receiverSchema },
          );
          const nestedRow = nestedTable.toArray()[0].s as {
            id: number | null;
            m: unknown;
          };
          expect(nestedRow.id).toBe(expectedId);
          expect(readMapEntries(nestedRow.m)).toEqual([["a", 7]]);
        }
      }
      expect(() =>
        makeArrowTable(
          [
            Object.assign(Object.create(protoThrow), { m: { a: 7 } }),
            { id: 1 },
          ],
          { schema: idAndMapSchema },
        ),
      ).toThrow("blocked proto id");
      expect(() =>
        makeArrowTable(
          [
            new Map([
              ["s", Object.assign(Object.create(protoThrow), { m: { a: 7 } })],
            ]) as unknown as Record<string, unknown>,
            { s: { id: 1 } },
          ],
          { schema: receiverSchema },
        ),
      ).toThrow("blocked proto id");
      const mapIdStructSchema = new Schema([
        new Field(
          "m",
          mapOf(new Utf8(), new Struct([new Field("id", new Int32(), true)])),
          true,
        ),
      ]);
      for (const fn of [revokedFn, throwingProtoFn]) {
        const protoWithFn = Object.create(null);
        Object.defineProperty(protoWithFn, "hasOwnProperty", { value: fn });
        Object.defineProperty(protoWithFn, "id", { value: 42 });
        const structVal = Object.create(protoWithFn);
        for (const row of [
          { m: { a: structVal } },
          new Map([["m", { a: structVal }]]) as unknown as Record<
            string,
            unknown
          >,
        ]) {
          const tbl = makeArrowTable([row], { schema: mapIdStructSchema });
          const entries = Array.from(
            tbl.toArray()[0].m as Iterable<[string, { id: number }]>,
            ([k, v]) => [k, v.id],
          );
          expect(entries).toEqual([["a", 42]]);
        }
      }

      // Proxy-provided virtual struct fields inside plain-object maps are read
      // once and validated without leaking untouched Object.prototype builtins.
      const virtualIdSchema = new Schema([
        new Field(
          "m",
          mapOf(new Utf8(), new Struct([new Field("id", new Utf8(), true)])),
          true,
        ),
      ]);
      const virtualWithHas = new Proxy(
        {},
        {
          get(t, k, r) {
            return k === "id" ? "hello" : Reflect.get(t, k, r);
          },
          has(t, k) {
            return k === "id" || Reflect.has(t, k);
          },
        },
      );
      const virtualGetOnly = new Proxy(
        {},
        {
          get(t, k, r) {
            return k === "id" ? "hello" : Reflect.get(t, k, r);
          },
        },
      );
      const virtualProtoProxy = Object.create(
        new Proxy(Object.create(null), {
          get(t, k, r) {
            return k === "id" ? "hello" : Reflect.get(t, k, r);
          },
        }),
      );
      for (const item of [virtualWithHas, virtualGetOnly, virtualProtoProxy]) {
        for (const row of [
          { m: { a: item } },
          new Map([["m", { a: item }]]) as unknown as Record<string, unknown>,
        ]) {
          const tbl = makeArrowTable([row], { schema: virtualIdSchema });
          const entries = Array.from(
            tbl.toArray()[0].m as Iterable<[string, { id: string }]>,
            ([k, v]) => [k, v.id],
          );
          expect(entries).toEqual([["a", "hello"]]);
        }
      }

      const virtualBuiltinsSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([
              new Field("toString", new Utf8(), true),
              new Field("__proto__", new Utf8(), true),
            ]),
          ),
          true,
        ),
      ]);
      for (const item of [
        new Proxy({}, {}),
        new Proxy(vm.runInNewContext("({})"), {}),
      ]) {
        for (const row of [
          { m: { a: item } },
          new Map([["m", { a: item }]]) as unknown as Record<string, unknown>,
        ]) {
          const tbl = makeArrowTable([row], { schema: virtualBuiltinsSchema });
          const entries = Array.from(
            tbl.toArray()[0].m as Iterable<
              [string, Iterable<[string, unknown]>]
            >,
            ([k, v]) => {
              const fm = new Map(v);
              return [k, fm.get("toString"), fm.get("__proto__")];
            },
          );
          expect(entries).toEqual([["a", null, null]]);
        }
      }
      const virtualOverriddenBuiltins = new Proxy(
        {},
        {
          get(t, k, r) {
            if (k === "toString" || k === "__proto__") {
              return "mine";
            }
            return Reflect.get(t, k, r);
          },
        },
      );
      for (const row of [
        { m: { a: virtualOverriddenBuiltins } },
        new Map([["m", { a: virtualOverriddenBuiltins }]]) as unknown as Record<
          string,
          unknown
        >,
      ]) {
        const tbl = makeArrowTable([row], { schema: virtualBuiltinsSchema });
        const entries = Array.from(
          tbl.toArray()[0].m as Iterable<[string, Iterable<[string, unknown]>]>,
          ([k, v]) => {
            const fm = new Map(v);
            return [k, fm.get("toString"), fm.get("__proto__")];
          },
        );
        expect(entries).toEqual([["a", "mine", "mine"]]);
      }

      const virtualInnerMapSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([
              new Field("inner", mapOf(new Int32(), new Utf8()), true),
            ]),
          ),
          true,
        ),
      ]);
      const virtualBadInner = new Proxy(
        {},
        {
          get(t, k, r) {
            return k === "inner" ? { bad: "abc" } : Reflect.get(t, k, r);
          },
        },
      );
      for (const row of [
        { m: { a: virtualBadInner } },
        new Map([["m", { a: virtualBadInner }]]) as unknown as Record<
          string,
          unknown
        >,
      ]) {
        expect(() =>
          makeArrowTable([row], { schema: virtualInnerMapSchema }),
        ).toThrow("Unsupported object value for field m.a.inner at row 0.");
      }
      for (const wrapRow of [
        (m: unknown) => ({ m }),
        (m: unknown) =>
          new Map([["m", m]]) as unknown as Record<string, unknown>,
      ]) {
        let innerReads = 0;
        const virtualSingleRead = new Proxy(
          {},
          {
            get(t, k, r) {
              if (k === "inner") {
                innerReads += 1;
                return innerReads === 1
                  ? new Map([[7, "first"]])
                  : { bad: "second" };
              }
              return Reflect.get(t, k, r);
            },
          },
        );
        const tbl = makeArrowTable([wrapRow({ a: virtualSingleRead })], {
          schema: virtualInnerMapSchema,
        });
        const entries = Array.from(
          tbl.toArray()[0].m as Iterable<[string, { inner: unknown }]>,
          ([k, v]) => [k, readMapEntries(v.inner)],
        );
        expect(entries).toEqual([["a", [[7, "first"]]]]);
        expect(innerReads).toBe(1);
      }

      // Inherited array getters inside plain-object maps are snapshotted and
      // read once so dynamic elements cannot bypass nested map validation.
      const inheritedArrayGetterSchema = new Schema([
        new Field(
          "m",
          mapOf(
            new Utf8(),
            new Struct([new Field("n", mapOf(new Int32(), new Utf8()), true)]),
          ),
          true,
        ),
      ]);
      for (const wrapRow of [
        (m: unknown) => ({ m }),
        (m: unknown) =>
          new Map([["m", m]]) as unknown as Record<string, unknown>,
      ]) {
        let reads = 0;
        const arr = new Array(1);
        Object.setPrototypeOf(
          arr,
          Object.create(Array.prototype, {
            0: {
              get() {
                reads += 1;
                return reads <= 2 ? null : { bad: "x" };
              },
            },
          }),
        );
        const tbl = makeArrowTable([wrapRow({ a: arr })], {
          schema: inheritedArrayGetterSchema,
        });
        const entries = Array.from(
          tbl.toArray()[0].m as Iterable<[string, { n: unknown }]>,
          ([k, v]) => [k, v.n],
        );
        expect(entries).toEqual([["a", null]]);
        expect(reads).toBe(1);
      }
      for (const value of [
        { m: { a: [new Map([[1, "ok"]])] } },
        { m: { a: new Map([["x", new Map([[1, "ok"]])]]) } },
      ]) {
        const tbl = makeArrowTable([value], { schema: nestedStructMapSchema });
        const entries = Array.from(
          tbl.toArray()[0].m as Iterable<
            [string, { x: Iterable<[number, string]> }]
          >,
          ([k, v]) => [k, Array.from(v.x)],
        );
        expect(entries).toEqual([["a", [[1, "ok"]]]]);
      }

      // Reject map keys that collide after type conversion instead of dropping
      // an earlier entry during Map reconstruction.
      const nestedInt64MapSchema = new Schema([
        new Field("m", mapOf(new Utf8(), mapOf(new Int64(), new Utf8())), true),
      ]);
      const topInt64MapSchema = new Schema([
        new Field("m", mapOf(new Int64(), new Utf8()), true),
      ]);
      for (const innerEntries of [
        [
          [1, "first"],
          [1n, "second"],
        ],
        [
          [1n, "first"],
          [1, "second"],
        ],
      ] as [number | bigint, string][][]) {
        const inner = new Map<number | bigint, string>(innerEntries);
        for (const row of [
          { m: { outer: inner } },
          { m: new Map([["outer", inner]]) },
        ]) {
          expect(() =>
            makeArrowTable([row], { schema: nestedInt64MapSchema }),
          ).toThrow(
            "Cannot convert a map whose keys collide after type conversion",
          );
        }
        expect(() =>
          makeArrowTable([{ m: inner }], { schema: topInt64MapSchema }),
        ).toThrow(
          "Cannot convert a map whose keys collide after type conversion",
        );
      }

      const distinctInner = new Map<number | bigint, string>([
        [1, "first"],
        [2n, "second"],
      ]);
      const distinctTable = tableFromIPC(
        await fromTableToBuffer(
          makeArrowTable([{ m: { outer: distinctInner } }], {
            schema: nestedInt64MapSchema,
          }),
        ),
      );
      expect(
        Array.from(
          distinctTable.toArray()[0].m as Iterable<
            [string, Iterable<[bigint, string]>]
          >,
          ([k, v]) => [k, Array.from(v)],
        ),
      ).toEqual([
        [
          "outer",
          [
            [1n, "first"],
            [2n, "second"],
          ],
        ],
      ]);

      for (const { keyType, entries } of [
        {
          keyType: new Int32(),
          entries: [
            [1, "first"],
            [1n, "second"],
          ],
        },
        {
          keyType: new Float64(),
          entries: [
            [1, "first"],
            [1n, "second"],
          ],
        },
        {
          keyType: new Float64(),
          entries: [
            [9007199254740992n, "first"],
            [9007199254740993n, "second"],
          ],
        },
        {
          keyType: new Float16(),
          entries: [
            [1.0, "first"],
            [1.0001, "second"],
          ],
        },
        {
          keyType: new Dictionary(new Int64(), new Int32()),
          entries: [
            [1, "first"],
            [1n, "second"],
          ],
        },
      ]) {
        const collisionSchema = new Schema([
          new Field("m", mapOf(new Utf8(), mapOf(keyType, new Utf8())), true),
        ]);
        expect(() =>
          makeArrowTable(
            [
              {
                m: {
                  outer: new Map<unknown, unknown>(
                    entries as [unknown, unknown][],
                  ),
                },
              },
            ],
            { schema: collisionSchema },
          ),
        ).toThrow(
          "Cannot convert a map whose keys collide after type conversion",
        );
      }

      const crossRealmColliding = vm.runInNewContext(
        "new Map([[1, 'first'], [1n, 'second']])",
      );
      expect(() =>
        makeArrowTable([{ m: { outer: crossRealmColliding } }], {
          schema: nestedInt64MapSchema,
        }),
      ).toThrow(
        "Cannot convert a map whose keys collide after type conversion",
      );

      // Custom iterator yielding duplicate keys on a nested Map inside a plain-object
      // outer map is rejected during conversion instead of overwriting.
      const nestedUtf8MapSchema = new Schema([
        new Field("m", mapOf(new Utf8(), mapOf(new Utf8(), new Int32())), true),
      ]);
      const dupIterMap = new Map<string, number>();
      Object.defineProperty(dupIterMap, Symbol.iterator, {
        value: function* () {
          yield ["k", 1];
          yield ["k", 2];
        },
      });
      expect(() =>
        makeArrowTable([{ m: { outer: dupIterMap } }], {
          schema: nestedUtf8MapSchema,
        }),
      ).toThrow("Cannot convert a map with a duplicate key to a Map");

      // Cross-realm Map with no key/value converter whose custom iterator yields
      // duplicate keys is rejected during numberConverter copying.
      const topUtf8MapSchema = new Schema([
        new Field("m", mapOf(new Utf8(), new Utf8()), true),
      ]);
      const crossRealmDupUtf8Map = vm.runInNewContext(`(() => {
        const m = new Map();
        Object.defineProperty(m, Symbol.iterator, {
          value: function* () {
            yield ["k", "first"];
            yield ["k", "second"];
          },
        });
        return m;
      })()`);
      expect(() =>
        makeArrowTable([{ m: crossRealmDupUtf8Map }], {
          schema: topUtf8MapSchema,
        }),
      ).toThrow("Cannot convert a map with a duplicate key to a Map");

      // Timestamp maps bypass numberConverter and preserve both entries directly.
      const tsMapSchema = new Schema([
        new Field(
          "m",
          mapOf(new Utf8(), mapOf(new Int64(), new TimestampMillisecond())),
          true,
        ),
      ]);
      const tsInner = new Map<number | bigint, Date>([
        [1, new Date(1000)],
        [1n, new Date(2000)],
      ]);
      const tsTable = makeArrowTable([{ m: { outer: tsInner } }], {
        schema: tsMapSchema,
      });
      expect(
        Array.from(
          tsTable.toArray()[0].m as Iterable<
            [string, Iterable<[bigint, unknown]>]
          >,
          ([k, v]) => [k, Array.from(v)],
        ),
      ).toEqual([
        [
          "outer",
          [
            [1n, 1000],
            [1n, 2000],
          ],
        ],
      ]);

      // Without a schema, plain objects still infer Struct rather than Map.
      const inferred = makeArrowTable([{ m: { a: 1 } }]);
      expect(DataType.isStruct(inferred.schema.fields[0].type)).toBe(true);
    });

    it("will accept an ArrayBuffer for a binary field", async function () {
      const bytes = [104, 0, 255];
      const buffer = new Uint8Array(bytes).buffer;
      const shared = new SharedArrayBuffer(3);
      new Uint8Array(shared).set(bytes);
      const foreign = vm.runInNewContext(
        "new Uint8Array([104, 0, 255]).buffer",
      );
      const item = new Field("item", new Binary(), true);
      const entries = new Struct([
        new Field("key", new Utf8(), false),
        new Field("value", new Binary(), true),
      ]);
      const types = [
        new Binary(),
        new arrow.FixedSizeBinary(3),
        // biome-ignore lint/suspicious/noExplicitAny: missing in Arrow 15
        ...((arrow as any).LargeBinary ? [new arrow.LargeBinary()] : []),
      ];
      const schema = new Schema([
        ...types.map((type, i) => new Field(`bytes${i}`, type, true)),
        new Field("dictionary", new Dictionary(new Binary(), new Int32())),
        new Field("list", new List(item), true),
        new Field("struct", new Struct([item]), true),
        new Field("structs", new List(new Field("s", new Struct([item])))),
        new Field("map", new Map_(new Field("entries", entries, false))),
      ]);
      for (const value of [buffer, shared, foreign]) {
        const row = {
          ...Object.fromEntries(types.map((_, i) => [`bytes${i}`, value])),
          dictionary: value,
          list: [value, null],
          struct: { item: value },
          structs: [{ item: value }],
          map: new Map([["key", value]]),
        };
        const table = tableFromIPC(
          await fromTableToBuffer(makeArrowTable([row, row], { schema })),
        );
        for (const read of table.toArray()) {
          for (const i of types.keys()) {
            expect([...read[`bytes${i}`]]).toEqual(bytes);
          }
          expect([...read.dictionary]).toEqual(bytes);
          expect([...read.list.get(0)]).toEqual(bytes);
          expect(read.list.get(1)).toBeNull();
          expect([...read.struct.item]).toEqual(bytes);
          expect([...read.structs.get(0).item]).toEqual(bytes);
          expect([...read.map.toJSON().key]).toEqual(bytes);
        }
      }
    });

    it("will reject an ArrayBuffer that does not fit the field", function () {
      const buffer = new Uint8Array([104, 0, 255]).buffer;
      for (const type of [new Utf8(), new Int32(), new Float64()]) {
        const text = new Field("item", type, true);
        for (const [outer, value, path] of [
          [type, buffer, "value"],
          [new List(text), [buffer], "value[0]"],
          [new Struct([text]), { item: buffer }, "value.item"],
        ] as const) {
          const schema = new Schema([new Field("value", outer, true)]);
          expect(() => makeArrowTable([{ value }], { schema })).toThrow(
            `Unsupported object value for field ${path} at row 0`,
          );
        }
      }
    });

    it("will reject binary values of the wrong width", function () {
      const fixed = new arrow.FixedSizeBinary(3);
      for (const type of [fixed, new Dictionary(fixed, new Int32())]) {
        const item = new Field("item", type, true);
        const entries = new Struct([
          new Field("key", new Utf8(), false),
          new Field("value", type, true),
        ]);
        const makeWith = (outer: unknown, value: unknown) => {
          const schema = new Schema([new Field("value", outer, true)]);
          return () => makeArrowTable([{ value }], { schema });
        };
        for (const bytes of [
          [1, 2],
          [1, 2, 3],
          [1, 2, 3, 4],
        ]) {
          const view = Uint8Array.from(bytes);
          for (const value of [view.buffer, view, Buffer.from(bytes)]) {
            for (const [makeTable, column] of [
              [makeWith(type, value), "value"],
              [makeWith(new List(item), [value]), "value"],
              [makeWith(new Struct([item]), { item: value }), "value.item"],
              [
                makeWith(
                  new Map_(new Field("entries", entries, false)),
                  new Map([["key", value]]),
                ),
                "value",
              ],
            ] as const) {
              if (bytes.length === 3) {
                expect(makeTable).not.toThrow();
              } else {
                expect(makeTable).toThrow(
                  `Expected a binary value of 3 bytes for column '${column}' but found ${bytes.length} bytes at row 0`,
                );
              }
            }
          }
        }
      }
    });

    it("will reject non-object values for struct fields in a schema", function () {
      const schema = new Schema([
        new Field("value", new Struct([new Field("nested", new Int32())])),
      ]);
      for (const records of [
        [{ value: 5 }],
        [{ value: 5 }, { value: { nested: 1 } }],
        [{ value: { nested: 1 } }, { value: "oops" }],
      ]) {
        expect(() => makeArrowTable(records, { schema })).toThrow(
          /Expected a struct value for field value at row \d, got/,
        );
      }
    });

    it("will allow a schema to be provided", async function () {
      await checkTableCreation(
        async (records, _, schema) =>
          // biome-ignore lint/suspicious/noExplicitAny: <explanation>
          (<any>makeArrowTable)(records, { schema }),
        false,
      );
    });

    it("will use the field order of any provided schema", async function () {
      await checkTableCreation(
        async (_, recordsReversed, schema) =>
          // biome-ignore lint/suspicious/noExplicitAny: <explanation>
          (<any>makeArrowTable)(recordsReversed, { schema }),
        false,
      );
    });

    it("will make an empty table", async function () {
      await checkTableCreation(
        // biome-ignore lint/suspicious/noExplicitAny: <explanation>
        async (_, __, schema) => (<any>makeArrowTable)([], { schema }),
        false,
      );
    });

    it("will allow subsets of columns if nullable", async function () {
      const schema = new Schema([
        new Field("a", new Int64(), true),
        new Field(
          "s",
          new Struct([
            new Field("x", new Int32(), true),
            new Field("y", new Int32(), true),
          ]),
          true,
        ),
        new Field("d", new Int16(), true),
      ]);

      const table = makeArrowTable([{ a: 1n }], { schema });
      expect(table.numCols).toBe(1);
      expect(table.numRows).toBe(1);

      const table2 = makeArrowTable([{ a: 1n, d: 2 }], { schema });
      expect(table2.numCols).toBe(2);

      const table3 = makeArrowTable([{ s: { y: 3 } }], { schema });
      expect(table3.numCols).toBe(1);
      const expectedSchema = new Schema([
        new Field("s", new Struct([new Field("y", new Int32(), true)]), true),
      ]);
      expect(table3.schema).toEqual(expectedSchema);
    });

    it("will work even if columns are sparsely provided", async function () {
      const sparseRecords = [{ a: 1n }, { b: 2n }, { c: 3n }, { d: 4n }];
      const table = makeArrowTable(sparseRecords);
      expect(table.numCols).toBe(4);
      expect(table.numRows).toBe(4);

      const schema = new Schema([
        new Field("a", new Int64(), true),
        new Field("b", new Int32(), true),
        new Field("c", new Int64(), true),
        new Field("d", new Int16(), true),
      ]);
      const table2 = makeArrowTable(sparseRecords, { schema });
      expect(table2.numCols).toBe(4);
      expect(table2.numRows).toBe(4);
      expect(table2.schema).toEqual(schema);
    });

    it("will store null for missing fields named like Object.prototype members", function () {
      const table = makeArrowTable([
        { id: 1, constructor: "a", valueOf: 2 },
        { id: 2 },
      ]);
      expect(table.getChild("constructor")?.toArray()).toEqual(["a", null]);
      expect(table.getChild("valueOf")?.get(1)).toBeNull();

      class Row {
        [key: string]: unknown;
        id = 3;
        get valueOf() {
          return 4;
        }
      }
      const withGetter = makeArrowTable([{ id: 1, valueOf: 2 }, new Row()]);
      expect(withGetter.getChild("valueOf")?.get(1)).toBe(4);

      const schema = new Schema([
        new Field("id", new Int32(), false),
        new Field("constructor", new Utf8(), true),
        new Field(
          "meta",
          new Struct([
            new Field("a", new Int32(), true),
            new Field("toString", new Utf8(), true),
          ]),
          true,
        ),
      ]);
      const table2 = makeArrowTable(
        [
          { id: 1, constructor: "a", meta: { a: 1, toString: "b" } },
          { id: 2, meta: { a: 2 } },
        ],
        { schema },
      );
      expect(table2.getChild("constructor")?.toArray()).toEqual(["a", null]);
      expect(table2.getChild("meta")?.getChild("toString")?.toArray()).toEqual([
        "b",
        null,
      ]);
    });

    it("will handle missing columns in schema alignment when using embeddings", async function () {
      const schema = new Schema(
        [
          new Field("domain", new Utf8(), true),
          new Field("name", new Utf8(), true),
          new Field("description", new Utf8(), true),
        ],
        new Map([["embedding_functions", JSON.stringify([])]]),
      );

      const data = [
        { domain: "google.com", name: "Google" },
        { domain: "facebook.com", name: "Facebook" },
      ];

      const table = await convertToTable(data, undefined, { schema });

      expect(table.numCols).toBe(3);
      expect(table.numRows).toBe(2);

      const descriptionColumn = table.getChild("description");
      expect(descriptionColumn).toBeDefined();
      expect(descriptionColumn?.nullCount).toBe(2);
      expect(descriptionColumn?.toArray()).toEqual([null, null]);

      expect(table.getChild("domain")?.toArray()).toEqual([
        "google.com",
        "facebook.com",
      ]);
      expect(table.getChild("name")?.toArray()).toEqual(["Google", "Facebook"]);
    });

    it("will handle completely missing nested struct columns", async function () {
      const schema = new Schema(
        [
          new Field("id", new Utf8(), true),
          new Field("name", new Utf8(), true),
          new Field(
            "metadata",
            new Struct([
              new Field("version", new Int32(), true),
              new Field("author", new Utf8(), true),
              new Field(
                "tags",
                new List(new Field("item", new Utf8(), true)),
                true,
              ),
            ]),
            true,
          ),
        ],
        new Map([["embedding_functions", JSON.stringify([])]]),
      );

      const data = [
        { id: "doc1", name: "Document 1" },
        { id: "doc2", name: "Document 2" },
      ];

      const table = await convertToTable(data, undefined, { schema });

      expect(table.numCols).toBe(3);
      expect(table.numRows).toBe(2);

      const buf = await fromTableToBuffer(table);
      const retrievedTable = tableFromIPC(buf);

      const rows = [];
      for (let i = 0; i < retrievedTable.numRows; i++) {
        rows.push(retrievedTable.get(i));
      }

      expect(rows[0].metadata.version).toBe(null);
      expect(rows[0].metadata.author).toBe(null);
      expect(rows[0].metadata.tags).toBe(null);
      expect(rows[0].id).toBe("doc1");
      expect(rows[0].name).toBe("Document 1");
    });

    it("will handle partially missing nested struct fields", async function () {
      const schema = new Schema(
        [
          new Field("id", new Utf8(), true),
          new Field(
            "metadata",
            new Struct([
              new Field("version", new Int32(), true),
              new Field("author", new Utf8(), true),
              new Field("created_at", new Utf8(), true),
            ]),
            true,
          ),
        ],
        new Map([["embedding_functions", JSON.stringify([])]]),
      );

      const data = [
        { id: "doc1", metadata: { version: 1, author: "Alice" } },
        { id: "doc2", metadata: { version: 2 } },
      ];

      const table = await convertToTable(data, undefined, { schema });

      expect(table.numCols).toBe(2);
      expect(table.numRows).toBe(2);

      const metadataColumn = table.getChild("metadata");
      expect(metadataColumn).toBeDefined();
      expect(metadataColumn?.type.toString()).toBe(
        "Struct<{version:Int32, author:Utf8, created_at:Utf8}>",
      );
    });

    it("will fill missing fields named like Object.prototype members with null when using embeddings", async function () {
      const schema = new Schema(
        [
          new Field("id", new Utf8(), true),
          new Field("constructor", new Utf8(), true),
          new Field(
            "metadata",
            new Struct([
              new Field("version", new Int32(), true),
              new Field("toString", new Utf8(), true),
            ]),
            true,
          ),
        ],
        new Map([["embedding_functions", JSON.stringify([])]]),
      );

      const data: Array<Record<string, unknown>> = [
        {
          id: "doc1",
          constructor: "a",
          metadata: { version: 1, toString: "b" },
        },
        { id: "doc2", metadata: { version: 2 } },
      ];

      const table = await convertToTable(data, undefined, { schema });

      expect(table.getChild("constructor")?.toArray()).toEqual(["a", null]);
      expect(
        table.getChild("metadata")?.getChild("toString")?.toArray(),
      ).toEqual(["b", null]);
    });

    it("will handle multiple levels of nested structures", async function () {
      const schema = new Schema(
        [
          new Field("id", new Utf8(), true),
          new Field(
            "config",
            new Struct([
              new Field("database", new Utf8(), true),
              new Field(
                "connection",
                new Struct([
                  new Field("host", new Utf8(), true),
                  new Field("port", new Int32(), true),
                  new Field(
                    "ssl",
                    new Struct([
                      new Field("enabled", new Bool(), true),
                      new Field("cert_path", new Utf8(), true),
                    ]),
                    true,
                  ),
                ]),
                true,
              ),
            ]),
            true,
          ),
        ],
        new Map([["embedding_functions", JSON.stringify([])]]),
      );

      const data = [
        {
          id: "config1",
          config: {
            database: "postgres",
            connection: { host: "localhost" },
          },
        },
        {
          id: "config2",
          config: { database: "mysql" },
        },
        {
          id: "config3",
        },
      ];

      const table = await convertToTable(data, undefined, { schema });

      expect(table.numCols).toBe(2);
      expect(table.numRows).toBe(3);

      const configColumn = table.getChild("config");
      expect(configColumn).toBeDefined();
      expect(configColumn?.type.toString()).toBe(
        "Struct<{database:Utf8, connection:Struct<{host:Utf8, port:Int32, ssl:Struct<{enabled:Bool, cert_path:Utf8}>}>}>",
      );
    });

    it("will handle missing columns in Arrow table input when using embeddings", async function () {
      const incompleteTable = makeArrowTable([
        { domain: "google.com", name: "Google" },
        { domain: "facebook.com", name: "Facebook" },
      ]);

      const schema = new Schema(
        [
          new Field("domain", new Utf8(), true),
          new Field("name", new Utf8(), true),
          new Field("description", new Utf8(), true),
        ],
        new Map([["embedding_functions", JSON.stringify([])]]),
      );

      const buf = await fromDataToBuffer(incompleteTable, undefined, schema);

      expect(buf.byteLength).toBeGreaterThan(0);

      const retrievedTable = tableFromIPC(buf);
      expect(retrievedTable.numCols).toBe(3);
      expect(retrievedTable.numRows).toBe(2);

      const descriptionColumn = retrievedTable.getChild("description");
      expect(descriptionColumn).toBeDefined();
      expect(descriptionColumn?.nullCount).toBe(2);
      expect(descriptionColumn?.toArray()).toEqual([null, null]);

      expect(retrievedTable.getChild("domain")?.toArray()).toEqual([
        "google.com",
        "facebook.com",
      ]);
      expect(retrievedTable.getChild("name")?.toArray()).toEqual([
        "Google",
        "Facebook",
      ]);
    });

    it("should correctly retain values in nested struct fields", async function () {
      const testData = [
        {
          id: "doc1",
          vector: [1, 2, 3],
          metadata: {
            filePath: "/path/to/file1.ts",
            startLine: 10,
            endLine: 20,
            text: "function test() { return true; }",
          },
        },
        {
          id: "doc2",
          vector: [4, 5, 6],
          metadata: {
            filePath: "/path/to/file2.ts",
            startLine: 30,
            endLine: 40,
            text: "function test2() { return false; }",
          },
        },
      ];

      const table = makeArrowTable(testData);

      const metadataField = table.schema.fields.find(
        (f) => f.name === "metadata",
      );
      expect(metadataField).toBeDefined();
      // biome-ignore lint/suspicious/noExplicitAny: accessing fields in different Arrow versions
      const childNames = metadataField?.type.children.map((c: any) => c.name);
      expect(childNames).toEqual(["filePath", "startLine", "endLine", "text"]);

      const buf = await fromTableToBuffer(table);
      const retrievedTable = tableFromIPC(buf);

      const rows = [];
      for (let i = 0; i < retrievedTable.numRows; i++) {
        rows.push(retrievedTable.get(i));
      }

      const firstRow = rows[0];
      expect(firstRow.id).toBe("doc1");
      expect(firstRow.vector.toJSON()).toEqual([1, 2, 3]);
      expect(firstRow.metadata.filePath).toBe("/path/to/file1.ts");
      expect(firstRow.metadata.startLine).toBe(10);
      expect(firstRow.metadata.endLine).toBe(20);
      expect(firstRow.metadata.text).toBe("function test() { return true; }");
    });

    it("names the offending index for an unsupported object in a list", () => {
      const binaryListSchema = new Schema([
        new Field(
          "images",
          new List(new Field("item", new Binary(), true)),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable(
          [
            {
              images: [Buffer.from("a"), Buffer.from("b"), new Blob(["x"])],
            },
          ],
          { schema: binaryListSchema },
        ),
      ).toThrow(/field images\[2\] at row 0/);

      const floatListSchema = new Schema([
        new Field(
          "images",
          new List(new Field("item", new Float64(), true)),
          true,
        ),
      ]);
      const longList: unknown[] = Array.from({ length: 1600 }, (_, i) => i);
      longList[1599] = new Blob(["x"]);
      expect(() =>
        makeArrowTable([{ images: longList }], { schema: floatListSchema }),
      ).toThrow(/field images\[1599\] at row 0/);
    });

    it("accepts a 1536-d number array with a provided schema", () => {
      const schema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(1536, new Field("item", new Float32(), true)),
          true,
        ),
      ]);
      const vector = Array.from({ length: 1536 }, (_, i) => i * 0.5);
      const table = makeArrowTable([{ vector }], { schema });

      expect(table.numRows).toBe(1);
      const actual = table.getChild("vector")?.get(0);
      expect(actual).toHaveLength(1536);
      expect(Array.from(actual)).toEqual(Array.from(Float32Array.from(vector)));
    });

    it("infers Float64 after leading nulls without a schema", () => {
      const table = makeArrowTable([
        { v: null },
        { v: null },
        { v: null },
        { v: 1.5 },
      ]);
      const column = table.getChild("v");
      expect(column?.type.toString()).toEqual(new Float64().toString());
      expect(column?.nullCount).toBe(3);
      expect(column?.get(3)).toBe(1.5);
    });

    it("reports List[0] when a null row is followed by an empty list and a conflicting type", () => {
      expect(() =>
        makeArrowTable([{ items: null }, { items: [] }, { items: 1 }]),
      ).toThrow(
        "Failed to infer schema for data. Previously inferred type List[0] but found Float64 for field items at row 2. Consider providing an explicit schema.",
      );
    });

    it("infers homogeneous lists and rejects mixed primitive arrays", () => {
      const embeddingTable = makeArrowTable([
        { embedding: Array.from({ length: 1536 }, (_, i) => i) },
      ]);
      const embeddingType = embeddingTable.getChild("embedding")?.type;
      expect(DataType.isFixedSizeList(embeddingType)).toBe(true);
      expect(embeddingType.listSize).toBe(1536);
      expect(embeddingType.children[0].type.toString()).toEqual(
        new Float32().toString(),
      );

      const tagsTable = makeArrowTable([{ tags: ["a", "b"] }]);
      const tagsType = tagsTable.getChild("tags")?.type;
      expect(DataType.isList(tagsType)).toBe(true);
      expect(tagsType.children[0].type.toString()).toEqual(
        new Utf8().toString(),
      );

      expect(() => makeArrowTable([{ mixed: [1, "a"] }])).toThrow(
        "Failed to infer data type for field mixed at row 0. Consider providing an explicit schema.",
      );
    });

    it("rejects mixed typed-array and plain-array list elements without a schema", () => {
      expect(() =>
        makeArrowTable([{ items: [Float32Array.of(1, 2), [3, 4]] }]),
      ).toThrow(
        "Failed to infer data type for field items at row 0. Consider providing an explicit schema.",
      );
      expect(() =>
        makeArrowTable([{ items: [[1, 2], Float32Array.of(3, 4)] }]),
      ).toThrow(
        "Failed to infer data type for field items at row 0. Consider providing an explicit schema.",
      );
    });

    it("preserves dictionary ID spacing when dictionaryEncodeStrings is enabled", async () => {
      const table = makeArrowTable([{ tags: ["a", "b"], status: "ok" }], {
        dictionaryEncodeStrings: true,
      });
      const tagsType = table.getChild("tags")?.type;
      const statusType = table.getChild("status")?.type;
      expect(DataType.isList(tagsType)).toBe(true);
      expect(DataType.isDictionary(tagsType.children[0].type)).toBe(true);
      expect(DataType.isDictionary(statusType)).toBe(true);
      expect(statusType.id - tagsType.children[0].type.id).toBe(2);

      const buf = await fromTableToBuffer(table);
      const actual = tableFromIPC(buf);
      expect(actual.getChild("tags")?.get(0)?.toJSON()).toEqual(["a", "b"]);
      expect(actual.getChild("status")?.get(0)).toBe("ok");
    });

    it("follows an Array subclass's entries() and iterator during validation", () => {
      class One extends Array<unknown> {
        *entries(): IterableIterator<[number, unknown]> {
          yield [0, this[0]];
        }

        *[Symbol.iterator](): IterableIterator<unknown> {
          yield this[0];
        }
      }

      const schema = new Schema([
        new Field(
          "ts",
          new List(new Field("item", new TimestampMillisecond(), true)),
          true,
        ),
      ]);
      const ts = new One(new Date(0), new URL("https://example.com"));
      const table = makeArrowTable([{ ts }], { schema });
      const values = [...table.getChild("ts")!.get(0)].map((v) => Number(v));
      expect(values).toEqual([0]);
    });

    it("rejects a revoked callable proxy element during validation", () => {
      const { proxy, revoke } = Proxy.revocable(() => 0, {});
      revoke();
      const schema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          true,
        ),
      ]);
      expect(() =>
        makeArrowTable([{ vector: [1, 2, proxy] }], { schema }),
      ).toThrow(TypeError);
      expect(() =>
        makeArrowTable([{ vector: [1, 2, proxy] }], { schema }),
      ).toThrow("Cannot perform 'IsArray' on a proxy that has been revoked");
    });
  });

  class DummyEmbedding extends EmbeddingFunction<string> {
    toJSON(): Partial<FunctionOptions> {
      return {};
    }

    async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
      return data.map(() => [0.0, 0.0]);
    }

    ndims(): number {
      return 2;
    }

    embeddingDataType() {
      return new Float16();
    }
  }

  class DummyEmbeddingWithNoDimension extends EmbeddingFunction<string> {
    toJSON(): Partial<FunctionOptions> {
      return {};
    }

    embeddingDataType() {
      return new Float16();
    }

    async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
      return data.map(() => [0.0, 0.0]);
    }
  }
  const dummyEmbeddingConfig: EmbeddingFunctionConfig = {
    sourceColumn: "string",
    function: new DummyEmbedding(),
  };

  const dummyEmbeddingConfigWithNoDimension: EmbeddingFunctionConfig = {
    sourceColumn: "string",
    function: new DummyEmbeddingWithNoDimension(),
  };

  describe("convertToTable", function () {
    it("will infer data types correctly", async function () {
      await checkTableCreation(
        // biome-ignore lint/suspicious/noExplicitAny: <explanation>
        async (records) => await (<any>convertToTable)(records),
        true,
      );
    });

    it("will allow a schema to be provided", async function () {
      await checkTableCreation(
        async (records, _, schema) =>
          // biome-ignore lint/suspicious/noExplicitAny: <explanation>
          await (<any>convertToTable)(records, undefined, { schema }),
        false,
      );
    });

    it("will use the field order of any provided schema", async function () {
      await checkTableCreation(
        async (_, recordsReversed, schema) =>
          // biome-ignore lint/suspicious/noExplicitAny: <explanation>
          await (<any>convertToTable)(recordsReversed, undefined, { schema }),
        false,
      );
    });

    it("will make an empty table", async function () {
      await checkTableCreation(
        async (_, __, schema) =>
          // biome-ignore lint/suspicious/noExplicitAny: <explanation>
          await (<any>convertToTable)([], undefined, { schema }),
        false,
      );
    });

    it("will apply embeddings", async function () {
      const records = sampleRecords();
      const table = await convertToTable(records, dummyEmbeddingConfig);
      expect(DataType.isFixedSizeList(table.getChild("vector")?.type)).toBe(
        true,
      );
      expect(
        table.getChild("vector")?.type.children[0].type.toString(),
      ).toEqual(new Float16().toString());
    });

    it("will fail if missing the embedding source column", async function () {
      await expect(
        convertToTable([{ id: 1 }], dummyEmbeddingConfig),
      ).rejects.toThrow("'string' was not present");
    });

    it("use embeddingDimension if embedding missing from table", async function () {
      const schema = new Schema([new Field("string", new Utf8(), false)]);
      // Simulate getting an empty Arrow table (minus embedding) from some other source
      // In other words, we aren't starting with records
      const table = makeEmptyTable(schema);

      // If the embedding specifies the dimension we are fine
      await fromTableToBuffer(table, dummyEmbeddingConfig);

      // We can also supply a schema and should be ok
      const schemaWithEmbedding = new Schema([
        new Field("string", new Utf8(), false),
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float16(), false)),
          false,
        ),
      ]);
      await fromTableToBuffer(
        table,
        dummyEmbeddingConfigWithNoDimension,
        schemaWithEmbedding,
      );

      // Otherwise we will get an error
      await expect(
        fromTableToBuffer(table, dummyEmbeddingConfigWithNoDimension),
      ).rejects.toThrow("does not specify `embeddingDimension`");
    });

    it("will apply embeddings to an empty table", async function () {
      const schema = new Schema([
        new Field("string", new Utf8(), false),
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float16(), false)),
          false,
        ),
      ]);
      const table = await convertToTable([], dummyEmbeddingConfig, {
        schema,
      });
      expect(DataType.isFixedSizeList(table.getChild("vector")?.type)).toBe(
        true,
      );
      expect(
        table.getChild("vector")?.type.children[0].type.toString(),
      ).toEqual(new Float16().toString());
    });

    it("will complain if embeddings present but schema missing embedding column", async function () {
      const schema = new Schema([new Field("string", new Utf8(), false)]);
      await expect(
        convertToTable([], dummyEmbeddingConfig, { schema }),
      ).rejects.toThrow("column vector was missing");
    });

    it("will skip embedding application if already applied", async function () {
      const records = sampleRecords();
      const table = await convertToTable(records, dummyEmbeddingConfig);

      // fromTableToBuffer will try and apply the embeddings again
      // but should skip since the column already has non-null values
      const result = await fromTableToBuffer(table, dummyEmbeddingConfig);
      expect(result.byteLength).toBeGreaterThan(0);
    });
  });

  describe("makeEmptyTable", function () {
    it("will make an empty table", async function () {
      await checkTableCreation(
        // biome-ignore lint/suspicious/noExplicitAny: <explanation>
        async (_, __, schema) => (<any>makeEmptyTable)(schema),
        false,
      );
    });

    it("will make an empty table with a Map field", async function () {
      const schema = new Schema([
        new Field(
          "attributes",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field("value", new Int32(), true),
              ]),
              false,
            ),
            true,
          ),
        ),
      ]);

      const table = makeEmptyTable(schema);

      expectValidMapField(table.schema.fields[0]);

      const buffer = await fromTableToBuffer(table);
      const roundTripped = tableFromIPC(buffer);

      expectValidMapField(roundTripped.schema.fields[0]);
    });

    it("preserves string schema metadata", function () {
      const metadata = new Map([["source", "fixture"]]);
      const schema = new Schema(
        [new Field("value", new Int32(), true)],
        metadata,
      );

      expect(makeEmptyTable(schema).schema.metadata.get("source")).toBe(
        "fixture",
      );
    });

    it.each([
      ["non-string keys", new Map<unknown, unknown>([[42, "fixture"]])],
      ["non-string values", new Map<unknown, unknown>([["source", 42]])],
      ["non-string keys and values", new Map<unknown, unknown>([[42, false]])],
    ])("rejects schema metadata with %s", function (_, metadataLike) {
      const metadata = metadataLike as unknown as Map<string, string>;
      const schema = new Schema(
        [new Field("value", new Int32(), true)],
        metadata,
      );

      expect(() => makeEmptyTable(schema)).toThrow(
        "Expected metadata, if present, to be a Map<string, string> but it had non-string keys or values",
      );
    });
  });

  describe("when using two versions of arrow", function () {
    it("preserves a dictionary shared by multiple fields", async function () {
      const values = ["alpha", "beta", "alpha"];
      const dictionaryVector = vectorFromArray(values);
      const batch = new ArrowRecordBatch({
        first: dictionaryVector.data[0],
        second: dictionaryVector.data[0],
      });
      const table = new ArrowTable([batch]);

      const sanitized = sanitizeTable(table);
      expect([...sanitized.getChild("first")!]).toEqual(values);
      expect([...sanitized.getChild("second")!]).toEqual(values);
      const firstType = sanitized.schema.fields[0].type as {
        dictionary: unknown;
      };
      const secondType = sanitized.schema.fields[1].type as {
        dictionary: unknown;
      };
      expect(secondType.dictionary).toBe(firstType.dictionary);
      expect(sanitized.batches[0].data.children[1].dictionary).toBe(
        sanitized.batches[0].data.children[0].dictionary,
      );

      const buf = await fromDataToBuffer(table);
      const actual = currentTableFromIPC(buf);
      expect([...actual.getChild("first")!]).toEqual(values);
      expect([...actual.getChild("second")!]).toEqual(values);
    });

    it("preserves shared dictionary data from another Arrow version", async function () {
      const values = ["alpha", "beta", "alpha"];
      const dictionaryVector = vectorFromArray(values);
      const firstBatch = new ArrowRecordBatch({
        label: dictionaryVector.slice(0, 2).data[0],
      });
      const secondBatch = new ArrowRecordBatch({
        label: dictionaryVector.slice(2).data[0],
      });
      const table = new ArrowTable([firstBatch, secondBatch]);

      const sanitized = sanitizeTable(table);
      expect([...sanitized.getChild("label")!]).toEqual(values);

      const dictionaries = sanitized.batches.map(
        (batch) => batch.data.children[0].dictionary,
      );
      expect(dictionaries[0]).toBeInstanceOf(CurrentVector);
      expect(dictionaries[1]).toBe(dictionaries[0]);

      const buf = await fromDataToBuffer(table);
      const actual = currentTableFromIPC(buf);
      expect([...actual.getChild("label")!]).toEqual(values);
    });

    it("preserves shared chunks in growing dictionaries", async function () {
      const type = new Dictionary(new Utf8(), new Int32(), 42, false);
      const firstDictionary = vectorFromArray(["alpha", "beta"], new Utf8());
      const secondDictionary = firstDictionary.concat(
        vectorFromArray(["gamma"], new Utf8()),
      );
      const firstData = arrowMakeData({
        type,
        data: Int32Array.from([0, 1]),
        dictionary: firstDictionary,
      });
      const secondData = arrowMakeData({
        type,
        data: Int32Array.from([2]),
        dictionary: secondDictionary,
      });
      const table = new ArrowTable([
        new ArrowRecordBatch({ label: firstData }),
        new ArrowRecordBatch({ label: secondData }),
      ]);

      const sanitized = sanitizeTable(table);
      const expected = ["alpha", "beta", "gamma"];
      expect([...sanitized.getChild("label")!]).toEqual(expected);
      const firstLocalDictionary =
        sanitized.batches[0].data.children[0].dictionary!;
      const secondLocalDictionary =
        sanitized.batches[1].data.children[0].dictionary!;
      expect(secondLocalDictionary.data[0]).toBe(firstLocalDictionary.data[0]);

      const buf = await fromTableToBuffer(sanitized);
      const actual = currentTableFromIPC(buf);
      expect([...actual.getChild("label")!]).toEqual(expected);
    });

    it("can serialize list data from another Arrow version", async function () {
      const values = [["anime", "action"], [], null];
      const vector = vectorFromArray(
        values,
        new List(new Field("item", new Utf8(), true)),
      );
      const table = new ArrowTable({ tags: vector });

      const buf = await fromDataToBuffer(table);
      const actual = currentTableFromIPC(buf);
      const actualTags = actual.getChild("tags");

      expect(actualTags?.get(0)?.toJSON()).toEqual(values[0]);
      expect(actualTags?.get(1)?.toJSON()).toEqual(values[1]);
      expect(actualTags?.get(2)).toBeNull();
    });

    it("can still import data", async function () {
      const schema = new arrow15.Schema([
        new arrow15.Field("id", new arrow15.Int32()),
        new arrow15.Field(
          "vector",
          new arrow15.FixedSizeList(
            1024,
            new arrow15.Field("item", new arrow15.Float32(), true),
          ),
        ),
        new arrow15.Field(
          "struct",
          new arrow15.Struct([
            new arrow15.Field(
              "nested",
              new arrow15.Dictionary(
                new arrow15.Utf8(),
                new arrow15.Int32(),
                1,
                true,
              ),
            ),
            new arrow15.Field(
              "ts_with_tz",
              new arrow15.TimestampNanosecond("some_tz"),
            ),
            new arrow15.Field(
              "ts_no_tz",
              new arrow15.TimestampNanosecond(null),
            ),
          ]),
        ),
        // biome-ignore lint/suspicious/noExplicitAny: skip
      ]) as any;
      schema.metadataVersion = arrow15.MetadataVersion.V5;
      const table = makeArrowTable([], { schema });

      const buf = await fromTableToBuffer(table);
      expect(buf.byteLength).toBeGreaterThan(0);
      const actual = tableFromIPC(buf);
      const actualSchema = actual.schema;
      expect(actualSchema.fields.length).toBe(3);

      // Deep equality gets hung up on some very minor unimportant differences
      // between arrow version 13 and 15 which isn't really what we're testing for
      // and so we do our own comparison that just checks name/type/nullability
      function compareFields(lhs: arrow15.Field, rhs: arrow15.Field) {
        expect(lhs.name).toEqual(rhs.name);
        expect(lhs.nullable).toEqual(rhs.nullable);
        expect(lhs.typeId).toEqual(rhs.typeId);
        if ("children" in lhs.type && lhs.type.children !== null) {
          const lhsChildren = lhs.type.children as arrow15.Field[];
          lhsChildren.forEach((child: arrow15.Field, idx) => {
            compareFields(child, rhs.type.children[idx]);
          });
        }
      }
      // biome-ignore lint/suspicious/noExplicitAny: <explanation>
      actualSchema.fields.forEach((field: any, idx: string | number) => {
        compareFields(field, actualSchema.fields[idx]);
      });
    });
  });

  describe("converting record batches to buffers", function () {
    it("can convert to buffered record batch and back again", async function () {
      const records = [
        { text: "dog", vector: [0.1, 0.2] },
        { text: "cat", vector: [0.3, 0.4] },
        { text: null, vector: null },
      ];
      const table = arrow.tableFromArrays({
        text: records.map((row) => row.text),
        vector: records.map((row) => row.vector),
      });
      const batch = table.batches[0];

      const buffer = await fromRecordBatchToBuffer(
        batch as Parameters<typeof fromRecordBatchToBuffer>[0],
      );
      const result = await fromBufferToRecordBatch(buffer);

      expect(JSON.stringify(batch.toArray())).toEqual(
        JSON.stringify(result?.toArray()),
      );
    });

    it("converting from buffer returns null if buffer has no record batches", async function () {
      const result = await fromBufferToRecordBatch(Buffer.from([0x01, 0x02])); // bad data
      expect(result).toEqual(null);
    });

    it("sanitizes cross-copy tables and batches for stream and file buffers", async function () {
      const table = arrow.tableFromArrays({
        id: [1, 2],
        text: ["alpha", "beta"],
      });
      const batch = table.batches[0];

      const batchStream = await fromRecordBatchToStreamBuffer(
        batch as Parameters<typeof fromRecordBatchToStreamBuffer>[0],
      );
      expect(
        currentTableFromIPC(batchStream)
          .toArray()
          .map((row) => row.toJSON()),
      ).toEqual([
        { id: 1, text: "alpha" },
        { id: 2, text: "beta" },
      ]);

      const tableStream = await fromTableToStreamBuffer(
        table as Parameters<typeof fromTableToStreamBuffer>[0],
      );
      expect(
        currentTableFromIPC(tableStream)
          .toArray()
          .map((row) => row.toJSON()),
      ).toEqual([
        { id: 1, text: "alpha" },
        { id: 2, text: "beta" },
      ]);

      const tableBuf = await fromTableToBuffer(
        table as Parameters<typeof fromTableToBuffer>[0],
      );
      expect(
        currentTableFromIPC(tableBuf)
          .toArray()
          .map((row) => row.toJSON()),
      ).toEqual([
        { id: 1, text: "alpha" },
        { id: 2, text: "beta" },
      ]);
    });

    // View types were introduced in Arrow JS 21; older host Arrow rejects Utf8View in sanitizeTable.
    ("Utf8View" in CurrentType ? it : it.skip)(
      "materializes sliced Utf8View batches in fromRecordBatchToBuffer",
      async function () {
        const arrowWithViews = arrow as unknown as {
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Utf8View?: new () => unknown;
          vectorFromArray: (values: unknown[], type: unknown) => unknown;
          tableFromArrays: (cols: Record<string, unknown>) => {
            slice: (begin: number) => {
              batches: Parameters<typeof fromRecordBatchToBuffer>[0][];
            };
          };
        };
        if (typeof arrowWithViews.Utf8View !== "function") {
          return;
        }
        const longText = "a string longer than twelve inline bytes";
        const table = arrowWithViews.tableFromArrays({
          text: arrowWithViews.vectorFromArray(
            ["prefix", longText, "tail"],
            new arrowWithViews.Utf8View(),
          ),
        });
        const slicedBatch = table.slice(1).batches[0];
        const buffer = await fromRecordBatchToBuffer(slicedBatch);
        const decoded = currentTableFromIPC(buffer);
        expect(decoded.schema.fields[0].type.toString()).toBe("Utf8");
        expect(decoded.getChild("text")?.toArray()).toEqual([longText, "tail"]);
      },
    );

    ("Utf8View" in CurrentType ? it : it.skip)(
      "materializes sliced FixedSizeList<Utf8View> batches in fromRecordBatchToBuffer",
      async function () {
        const arrowWithViews = arrow as unknown as {
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Utf8View?: new () => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          FixedSizeList: new (
            listSize: number,
            child: unknown,
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Field: new (
            name: string,
            type: unknown,
            nullable?: boolean,
          ) => unknown;
          vectorFromArray: (values: unknown[], type: unknown) => unknown;
          tableFromArrays: (cols: Record<string, unknown>) => {
            slice: (begin: number) => {
              batches: Parameters<typeof fromRecordBatchToBuffer>[0][];
            };
          };
        };
        if (typeof arrowWithViews.Utf8View !== "function") {
          return;
        }
        const longText = "a fixed-size-list string longer than twelve bytes";
        const fslType = new arrowWithViews.FixedSizeList(
          2,
          new arrowWithViews.Field("item", new arrowWithViews.Utf8View(), true),
        );
        const table = arrowWithViews.tableFromArrays({
          pairs: arrowWithViews.vectorFromArray(
            [
              ["drop0", "drop1"],
              [longText, "ok"],
              ["tail0", "tail1"],
            ],
            fslType,
          ),
        });
        const slicedBatch = table.slice(1).batches[0];
        const buffer = await fromRecordBatchToBuffer(slicedBatch);
        const decoded = currentTableFromIPC(buffer);
        expect(decoded.schema.fields[0].type.toString()).toBe(
          "FixedSizeList[2]<Utf8>",
        );
        expect(
          Array.from(decoded.getChild("pairs") ?? [], (v) =>
            Array.from(v as Iterable<string>),
          ),
        ).toEqual([
          [longText, "ok"],
          ["tail0", "tail1"],
        ]);
      },
    );

    ("Utf8View" in CurrentType ? it : it.skip)(
      "preserves leading UTF-8 BOM bytes and shared Utf8View dictionaries across fields and batches",
      async function () {
        const arrowWithViews = arrow as unknown as {
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Utf8View?: new () => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Struct: new (
            children: unknown[],
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Field: new (
            name: string,
            type: unknown,
            nullable?: boolean,
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Dictionary: new (
            dict: unknown,
            indices: unknown,
            id?: number,
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Int32: new () => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Table: new (
            ...args: unknown[]
          ) => Parameters<typeof fromTableToBuffer>[0] & {
            schema: unknown;
            slice: (begin: number, end?: number) => { batches: unknown[] };
          };
          vectorFromArray: (values: unknown[], type: unknown) => unknown;
        };
        if (typeof arrowWithViews.Utf8View !== "function") {
          return;
        }

        // 1) Leading UTF-8 BOM (U+FEFF) in both inline (<=12B) and out-of-line (>12B) Utf8View
        const longBom = `\uFEFF${"x".repeat(20)}`;
        const bomTable = new arrowWithViews.Table({
          rec: arrowWithViews.vectorFromArray(
            [{ s: "\uFEFFa" }, null, { s: longBom }],
            new arrowWithViews.Struct([
              new arrowWithViews.Field(
                "s",
                new arrowWithViews.Utf8View(),
                true,
              ),
            ]),
          ),
        });
        const decodedBom = currentTableFromIPC(
          await fromTableToBuffer(bomTable),
        );
        const structChild = decodedBom.getChild("rec")!.getChild("s")!.data[0];
        const row0Bytes = Array.from(
          structChild.values.subarray(
            structChild.valueOffsets[0],
            structChild.valueOffsets[1],
          ),
        );
        expect(row0Bytes).toEqual([0xef, 0xbb, 0xbf, 0x61]);
        const row2Bytes = Array.from(
          structChild.values.subarray(
            structChild.valueOffsets[2],
            structChild.valueOffsets[3],
          ),
        );
        expect(row2Bytes.slice(0, 4)).toEqual([0xef, 0xbb, 0xbf, 0x78]);
        expect(row2Bytes.length).toBe(23);

        // 2) Shared Utf8View dictionary across two fields with same dictionary ID
        const sharedVec = arrowWithViews.vectorFromArray(
          ["first dictionary value", "second dictionary value"],
          new arrowWithViews.Dictionary(
            new arrowWithViews.Utf8View(),
            new arrowWithViews.Int32(),
            10,
          ),
        );
        const twoFieldTable = new arrowWithViews.Table({
          a: sharedVec,
          b: sharedVec,
        });
        const materializedTwoField = materializeViewColumns(twoFieldTable);
        expect(materializedTwoField.schema.fields[0].type).toBe(
          materializedTwoField.schema.fields[1].type,
        );
        expect(
          materializedTwoField.batches[0].data.children[0].dictionary,
        ).toBe(materializedTwoField.batches[0].data.children[1].dictionary);
        expect(materializedTwoField.getChild("a")?.toArray()).toEqual([
          "first dictionary value",
          "second dictionary value",
        ]);
        expect(materializedTwoField.getChild("b")?.toArray()).toEqual([
          "first dictionary value",
          "second dictionary value",
        ]);
        const twoFieldBuf = await fromTableToBuffer(twoFieldTable);
        expect(twoFieldBuf.byteLength).toBeGreaterThan(0);

        // 3) Shared Utf8View dictionary across multiple batches
        const singleColTable = new arrowWithViews.Table({ a: sharedVec });
        const multiBatch = new arrowWithViews.Table(singleColTable.schema, [
          ...singleColTable.slice(0, 1).batches,
          ...singleColTable.slice(1).batches,
        ]);
        const decodedMultiBatch = currentTableFromIPC(
          await fromTableToBuffer(multiBatch),
        );
        expect(decodedMultiBatch.getChild("a")?.toArray()).toEqual([
          "first dictionary value",
          "second dictionary value",
        ]);
      },
    );

    ("Utf8View" in CurrentType ? it : it.skip)(
      "rejects negative size and out-of-bounds variadic view slices",
      async () => {
        const arrowWithViews = arrow as unknown as {
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Utf8View?: new () => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Field: new (
            name: string,
            type: unknown,
            nullable?: boolean,
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Schema: new (
            fields: unknown[],
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Struct: new (
            children: unknown[],
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          RecordBatch: new (
            schema: unknown,
            data: unknown,
          ) => unknown;
          // biome-ignore lint/style/useNamingConvention: Arrow constructor name
          Table: new (
            ...args: unknown[]
          ) => Parameters<typeof fromTableToBuffer>[0];
          makeData: (props: unknown) => unknown;
          vectorFromArray: (
            values: unknown[],
            type: unknown,
          ) => { data: unknown[] };
        };
        const Utf8ViewCtor = arrowWithViews.Utf8View;
        if (typeof Utf8ViewCtor !== "function") {
          return;
        }

        const makeRawViewTable = (
          size: number,
          bufferIndex: number,
          bufOffset: number,
        ) => {
          const baseVec = arrowWithViews.vectorFromArray(
            ["a string longer than twelve inline bytes"],
            new Utf8ViewCtor(),
          );
          const baseData = baseVec.data[0] as unknown as {
            values: Uint8Array;
            variadicBuffers: Uint8Array[];
          };
          const valuesCopy = baseData.values.slice();
          const dv = new DataView(
            valuesCopy.buffer,
            valuesCopy.byteOffset,
            valuesCopy.byteLength,
          );
          dv.setInt32(0, size, true);
          dv.setInt32(8, bufferIndex, true);
          dv.setInt32(12, bufOffset, true);
          baseData.values = valuesCopy;
          const field = new arrowWithViews.Field("v", new Utf8ViewCtor(), true);
          const schema = new arrowWithViews.Schema([field]);
          const structData = arrowWithViews.makeData({
            type: new arrowWithViews.Struct([field]),
            length: 1,
            children: [baseVec.data[0]],
          });
          return new arrowWithViews.Table(
            new arrowWithViews.RecordBatch(schema, structData),
          );
        };

        await expect(
          fromTableToBuffer(makeRawViewTable(-1, 0, 0)),
        ).rejects.toThrow("BinaryView size must be non-negative");

        await expect(
          fromTableToBuffer(makeRawViewTable(20, -1, 0)),
        ).rejects.toThrow("variadic buffer index -1 is out of bounds");

        await expect(
          fromTableToBuffer(makeRawViewTable(20, 0, 32)),
        ).rejects.toThrow("out of bounds for buffer 0 of length");

        await expect(
          fromTableToBuffer(makeRawViewTable(20, 0, -2)),
        ).rejects.toThrow("out of bounds for buffer 0 of length");
      },
    );
  });

  describe("boolean null handling", function () {
    it("should handle null values in nullable boolean fields", () => {
      const { makeArrowTable } = require("../lancedb/arrow");
      const schema = new Schema([new Field("test", new arrow.Bool(), true)]);

      // Test with all null values
      const data = [{ test: null }];
      const table = makeArrowTable(data, { schema });

      expect(table.numRows).toBe(1);
      expect(table.schema.names).toEqual(["test"]);
      expect(table.getChild("test")!.get(0)).toBeNull();
    });

    it("should handle mixed null and non-null boolean values", () => {
      const { makeArrowTable } = require("../lancedb/arrow");
      const schema = new Schema([new Field("test", new Bool(), true)]);

      // Test with mixed values
      const data = [{ test: true }, { test: null }, { test: false }];
      const table = makeArrowTable(data, { schema });

      expect(table.numRows).toBe(3);
      expect(table.getChild("test")!.get(0)).toBe(true);
      expect(table.getChild("test")!.get(1)).toBeNull();
      expect(table.getChild("test")!.get(2)).toBe(false);
    });
  });

  // Test for the undefined values bug fix
  describe("undefined values handling", () => {
    it("should handle mixed undefined and actual values", () => {
      const schema = new Schema([
        new Field("text", new Utf8(), true), // nullable
        new Field("number", new Int32(), true), // nullable
        new Field("bool", new Bool(), true), // nullable
      ]);

      const data = [
        { text: undefined, number: 42, bool: true },
        { text: "hello", number: undefined, bool: false },
        { text: "world", number: 123, bool: undefined },
      ];
      const table = makeArrowTable(data, { schema });

      const result = table.toArray();
      expect(result).toHaveLength(3);
      expect(result[0].text).toBe(null);
      expect(result[0].number).toBe(42);
      expect(result[0].bool).toBe(true);
      expect(result[1].text).toBe("hello");
      expect(result[1].number).toBe(null);
      expect(result[1].bool).toBe(false);
      expect(result[2].text).toBe("world");
      expect(result[2].number).toBe(123);
      expect(result[2].bool).toBe(null);
    });
  });

  describe("float vector fast path precision and non-nullable validation", () => {
    it("preserves Float32, Float64, typed-array, and Float16 vector values", async () => {
      const specialRow = [Number.NaN, -0, 1e-45, 3.4e38];
      const expectedF32 = Float32Array.from(specialRow);

      // Inferred Float32 vector column (fast path on fixed-stride runtimes)
      const inferredTable = makeArrowTable([{ vector: specialRow }]);
      const inferredRow = inferredTable.getChild("vector")!.get(0)!;
      for (let i = 0; i < expectedF32.length; i++) {
        expect(Object.is(inferredRow.get(i), expectedF32[i])).toBe(true);
      }

      // Schema-provided Float32 and Float64 children with typed-array rows
      const f32Schema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(4, new Field("item", new Float32(), true)),
          true,
        ),
      ]);
      const f64Schema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(4, new Field("item", new Float64(), true)),
          true,
        ),
      ]);

      type Float16ArrayCtor = new (
        values: Iterable<number>,
      ) => ArrayLike<number>;
      const float16Ctor = (globalThis as unknown as Record<string, unknown>)
        .Float16Array as Float16ArrayCtor | undefined;

      const typedRows: ArrayLike<number>[] = [
        new Float64Array(specialRow),
        new Int8Array([-128, -1, 0, 127]),
      ];
      if (float16Ctor !== undefined) {
        typedRows.push(new float16Ctor([Number.NaN, -0, 0.5, 65504]));
      }

      for (const row of typedRows) {
        const expected32 = Float32Array.from(row);
        const expected64 = Float64Array.from(row);

        for (const trusted of [false, true]) {
          const t32 = trusted
            ? makeArrowTableInternal(
                [{ vector: row }],
                { schema: f32Schema },
                undefined,
                { schemaTrusted: true },
              )
            : makeArrowTable([{ vector: row }], { schema: f32Schema });
          const actual32 = t32.getChild("vector")!.get(0)!;
          for (let i = 0; i < expected32.length; i++) {
            expect(Object.is(actual32.get(i), expected32[i])).toBe(true);
          }

          const t64 = trusted
            ? makeArrowTableInternal(
                [{ vector: row }],
                { schema: f64Schema },
                undefined,
                { schemaTrusted: true },
              )
            : makeArrowTable([{ vector: row }], { schema: f64Schema });
          const actual64 = t64.getChild("vector")!.get(0)!;
          for (let i = 0; i < expected64.length; i++) {
            expect(Object.is(actual64.get(i), expected64[i])).toBe(true);
          }
        }

        // Inferred Float64Array column reaches the fast path as FixedSizeList<Float64>
        if (row instanceof Float64Array) {
          const tInferred64 = makeArrowTable([{ emb: row }]);
          const actualInferred64 = tInferred64.getChild("emb")!.get(0)!;
          for (let i = 0; i < expected64.length; i++) {
            expect(Object.is(actualInferred64.get(i), expected64[i])).toBe(
              true,
            );
          }
        }
      }

      // Float16 child still round-trips through Arrow's builder
      const f16Schema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(4, new Field("item", new Float16(), true)),
          true,
        ),
      ]);
      const f16Input = [0.5, -1.25, 0, 65504];
      const f16Table = makeArrowTable([{ vector: f16Input }], {
        schema: f16Schema,
      });
      const roundTripped = tableFromIPC(await fromTableToBuffer(f16Table));
      const actual16 = roundTripped.getChild("vector")!.get(0)!;
      expect(Array.from(actual16)).toEqual(f16Input);
    });

    it("throws the pinned runtime TypeError for a non-nullable undefined vector after a valid record", () => {
      const schema = new Schema([
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          false,
        ),
      ]);
      const pinnedType = new PinnedFixedSizeList(
        2,
        new PinnedField("item", new PinnedFloat32(), true),
      );
      let oracleError: unknown;
      try {
        pinnedVectorFromArray([[1, 2], undefined, [0, 0]], pinnedType);
      } catch (err) {
        oracleError = err;
      }
      expect(oracleError).toBeInstanceOf(TypeError);

      for (const trusted of [false, true]) {
        let actualError: unknown;
        try {
          if (trusted) {
            makeArrowTableInternal(
              [{ vector: [1, 2] }, { vector: undefined }],
              { schema },
              undefined,
              { schemaTrusted: true },
            );
          } else {
            makeArrowTable([{ vector: [1, 2] }, { vector: undefined }], {
              schema,
            });
          }
        } catch (err) {
          actualError = err;
        }
        expect(actualError).toBeInstanceOf(TypeError);
        expect((actualError as Error).message).toBe(
          (oracleError as Error).message,
        );
      }
    });

    it("preserves exact timestamp and date conversions inside LargeList, Struct, and Map containers", () => {
      const fractional = new Date("2025-01-01T00:00:00.123Z");
      const preEpoch = new Date("1969-12-31T23:59:59.999Z");
      const expectedSecFrac = 1735689600n;
      const expectedSecPre = -1n;
      const expectedNsFrac = 1735689600123000000n;
      const expectedNsPre = -1000000n;

      // 1. List<Struct<...>> with plain objects, Map, positional array, null
      const listStructSchema = new Schema([
        new Field(
          "events",
          new List(
            new Field(
              "item",
              new Struct([
                new Field("label", new Utf8(), true),
                new Field("sec", new Timestamp(TimeUnit.SECOND), true),
                new Field("ns", new Timestamp(TimeUnit.NANOSECOND), true),
                new Field("day", new DateDay(), true),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);
      const nonEnumEvent: Record<string, unknown> = {
        sec: fractional,
        ns: fractional,
        day: preEpoch,
      };
      Object.defineProperty(nonEnumEvent, "label", {
        value: "non-enum",
        enumerable: false,
      });
      const listStructTable = makeArrowTable(
        [
          {
            events: [
              nonEnumEvent,
              new Map<string, unknown>([
                ["label", "from-map"],
                ["sec", preEpoch],
                ["ns", preEpoch],
                ["day", preEpoch],
              ]),
              ["from-array", fractional, fractional, preEpoch],
              null,
            ],
          },
          { events: [] },
          { events: null },
        ],
        { schema: listStructSchema },
      );
      const eventsCol = listStructTable.getChild("events")!;
      const firstList = eventsCol.get(0)!;
      expect(firstList.getChildAt(0)!.toArray()).toEqual([
        "non-enum",
        "from-map",
        "from-array",
        null,
      ]);
      const secData = firstList.getChildAt(1)!.data[0].values as BigInt64Array;
      const nsData = firstList.getChildAt(2)!.data[0].values as BigInt64Array;
      const dayData = firstList.getChildAt(3)!.data[0].values as Int32Array;
      expect(secData[0]).toBe(expectedSecFrac);
      expect(secData[1]).toBe(expectedSecPre);
      expect(secData[2]).toBe(expectedSecFrac);
      expect(firstList.getChildAt(1)!.get(3)).toBeNull();
      expect(nsData[0]).toBe(expectedNsFrac);
      expect(nsData[1]).toBe(expectedNsPre);
      expect(nsData[2]).toBe(expectedNsFrac);
      expect(dayData[0]).toBe(-1);
      expect(dayData[1]).toBe(-1);
      expect(dayData[2]).toBe(-1);
      expect(eventsCol.get(1)!.length).toBe(0);
      expect(eventsCol.get(2)).toBeNull();

      // 2. Map_<Utf8, TimestampSecond / TimestampNanosecond / DateDay / Struct>
      const mapSchema = new Schema([
        new Field(
          "secMap",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field("value", new Timestamp(TimeUnit.SECOND), true),
              ]),
              false,
            ),
          ),
          true,
        ),
        new Field(
          "nsMap",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field("value", new Timestamp(TimeUnit.NANOSECOND), true),
              ]),
              false,
            ),
          ),
          true,
        ),
        new Field(
          "dayMap",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field("value", new DateDay(), true),
              ]),
              false,
            ),
          ),
          true,
        ),
        new Field(
          "nestedMap",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field(
                  "value",
                  new Struct([
                    new Field("sec", new Timestamp(TimeUnit.SECOND), true),
                  ]),
                  true,
                ),
              ]),
              false,
            ),
          ),
          true,
        ),
      ]);
      const mapTable = makeArrowTable(
        [
          {
            secMap: new Map([
              ["a", fractional],
              ["b", preEpoch],
            ]),
            nsMap: new Map([
              ["a", fractional],
              ["b", preEpoch],
            ]),
            dayMap: new Map([["pre", preEpoch]]),
            nestedMap: new Map([["x", { sec: fractional }]]),
          },
          {
            secMap: new Map(),
            nsMap: new Map(),
            dayMap: new Map(),
            nestedMap: new Map(),
          },
          {
            secMap: null,
            nsMap: null,
            dayMap: null,
            nestedMap: null,
          },
        ],
        { schema: mapSchema },
      );
      const secEntries = mapTable.getChild("secMap")!.data[0].children[0];
      expect(
        Array.from(secEntries.children[1].values as BigInt64Array),
      ).toEqual([expectedSecFrac, expectedSecPre]);
      const nsEntries = mapTable.getChild("nsMap")!.data[0].children[0];
      expect(Array.from(nsEntries.children[1].values as BigInt64Array)).toEqual(
        [expectedNsFrac, expectedNsPre],
      );
      const dayEntries = mapTable.getChild("dayMap")!.data[0].children[0];
      expect(Array.from(dayEntries.children[1].values as Int32Array)).toEqual([
        -1,
      ]);
      const nestedEntries = mapTable.getChild("nestedMap")!.data[0].children[0];
      expect(
        Array.from(
          nestedEntries.children[1].children[0].values as BigInt64Array,
        ),
      ).toEqual([expectedSecFrac]);
      expect(mapTable.getChild("secMap")!.get(2)).toBeNull();

      // 3. LargeList<TimestampSecond> and LargeList<TimestampNanosecond>
      if ("LargeList" in CurrentType) {
        const largeSchema = new latestArrow.Schema([
          new latestArrow.Field(
            "sec",
            new latestArrow.LargeList(
              new latestArrow.Field(
                "item",
                new latestArrow.TimestampSecond(),
                true,
              ),
            ),
            true,
          ),
          new latestArrow.Field(
            "ns",
            new latestArrow.LargeList(
              new latestArrow.Field(
                "item",
                new latestArrow.TimestampNanosecond(),
                true,
              ),
            ),
            true,
          ),
        ]);
        const largeTable = makeArrowTable(
          [
            { sec: [fractional, preEpoch], ns: [fractional, preEpoch] },
            { sec: [], ns: [] },
            { sec: null, ns: null },
          ],
          { schema: largeSchema as unknown as CurrentSchema },
        );
        const largeSec = largeTable.getChild("sec")!;
        expect(
          Array.from(largeSec.data[0].children[0].values as BigInt64Array),
        ).toEqual([expectedSecFrac, expectedSecPre]);
        expect(largeSec.get(1)!.length).toBe(0);
        expect(largeSec.get(2)).toBeNull();
        const largeNs = largeTable.getChild("ns")!;
        expect(
          Array.from(largeNs.data[0].children[0].values as BigInt64Array),
        ).toEqual([expectedNsFrac, expectedNsPre]);
      }

      // 4. Existing validation checks remain enforced on container paths.
      expect(() =>
        makeArrowTable([{ events: [{ sec: fractional, extraUnknown: 1 }] }], {
          schema: listStructSchema,
        }),
      ).toThrow(/Found field not in schema/);
      expect(() =>
        makeArrowTable(
          [
            {
              secMap: new Map([["bad", new Date(Number.NaN)]]),
              nsMap: new Map(),
              dayMap: new Map(),
              nestedMap: new Map(),
            },
          ],
          { schema: mapSchema },
        ),
      ).toThrow(/Invalid Date/);
    });

    it("stores null for fields left out of a struct next to a timestamp or date inside a list or map", () => {
      const meta = new Struct([
        new Field("score", new Int32(), true),
        new Field("price", new Float64(), true),
        new Field("ok", new Bool(), true),
        new Field("note", new Utf8(), true),
        new Field("tag", new Struct([new Field("name", new Utf8(), true)])),
      ]);
      const [event, dayEvent] = [new TimestampMillisecond(), new DateDay()].map(
        (time) =>
          new Field(
            "item",
            new Struct([new Field("at", time), new Field("meta", meta)]),
          ),
      );
      const schema = new Schema([
        new Field("list", new List(event)),
        new Field("days", new List(dayEvent)),
        new Field("fixed", new FixedSizeList(2, event)),
        new Field(
          "map",
          new Map_(
            new Field(
              "entries",
              new Struct([
                new Field("key", new Utf8(), false),
                new Field("value", event.type, true),
              ]),
              false,
            ),
          ),
        ),
      ]);
      const at = new Date("2025-01-01T00:00:00Z");
      const events = [
        { at, meta: { score: 7, tag: {} } },
        { at, meta: { note: "n", ok: undefined, tag: { name: "t" } } },
      ];
      const table = makeArrowTable(
        [
          {
            list: events,
            days: events,
            fixed: events,
            map: new Map(events.map((value, i) => [`k${i}`, value])),
          },
        ],
        { schema },
      );

      const expected = [
        { score: 7, price: null, ok: null, note: null, tag: { name: null } },
        { score: null, price: null, ok: null, note: "n", tag: { name: "t" } },
      ];
      const row = table.get(0)!;
      for (const items of [
        row.list,
        row.days,
        row.fixed,
        Array.from(row.map, ([, value]) => value),
      ]) {
        const metas = Array.from(
          items as Iterable<{ meta: { tag: object } }>,
          ({ meta }) => ({ ...meta, tag: { ...meta.tag } }),
        );
        expect(metas).toEqual(expected);
      }
    });

    it("handles __proto__ and Object.prototype column names across makeArrowTable, ensureNestedFieldsExist, and embeddings", async () => {
      // 1. makeArrowTable with __proto__, toString, constructor columns.
      const protoSchema = new Schema([
        new Field("__proto__", new Utf8(), true),
        new Field("toString", new Utf8(), true),
        new Field("constructor", new Int32(), true),
      ]);
      const row1: Record<string, unknown> = Object.create(null);
      row1.__proto__ = "first";
      Object.assign(row1, { toString: "s1", constructor: 1 });
      const row2: Record<string, unknown> = {
        toString: "s2",
        constructor: 2,
      };
      Object.defineProperty(row2, "__proto__", {
        value: "second",
        enumerable: true,
        writable: true,
        configurable: true,
      });

      const table = makeArrowTable([row1, row2], { schema: protoSchema });
      expect(table.schema.fields.map((f) => f.name)).toEqual([
        "__proto__",
        "toString",
        "constructor",
      ]);
      expect(table.getChild("__proto__")?.toArray()).toEqual([
        "first",
        "second",
      ]);
      expect(table.getChild("toString")?.toArray()).toEqual(["s1", "s2"]);
      expect(Array.from(table.getChild("constructor")!.toArray())).toEqual([
        1, 2,
      ]);

      // 2. ensureNestedFieldsExist keeps __proto__ as an own property for
      //    omitted scalar and struct fields.
      const nestedProtoSchema = new Schema([
        new Field("__proto__", new Utf8(), true),
        new Field(
          "nested",
          new Struct([new Field("__proto__", new Utf8(), true)]),
          true,
        ),
      ]);
      const [filled] = ensureNestedFieldsExist([{}], nestedProtoSchema);
      expect(Object.hasOwn(filled, "__proto__")).toBe(true);
      expect(filled.__proto__).toBeNull();
      const filledNested = filled.nested as Record<string, unknown>;
      expect(Object.hasOwn(filledNested, "__proto__")).toBe(true);
      expect(filledNested.__proto__).toBeNull();

      // 3. applyEmbeddings / applyEmbeddingsFromMetadata must not collide with
      //    Object.prototype properties ("toString", "constructor", "__proto__").
      class DummyProtoEmbed extends EmbeddingFunction<string> {
        ndims(): number {
          return 2;
        }
        embeddingDataType(): PinnedFloat32 {
          return new PinnedFloat32();
        }
        async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
          return data.map((s) => [s.length, 1]);
        }
        async computeQueryEmbeddings(data: string): Promise<number[]> {
          return [data.length, 1];
        }
        toJSON(): Record<string, unknown> {
          return {};
        }
      }

      const missingSourceTable = makeArrowTable([{ id: 1 }]);
      await expect(
        fromTableToBuffer(missingSourceTable, {
          sourceColumn: "toString",
          vectorColumn: "vec",
          function: new DummyProtoEmbed(),
        }),
      ).rejects.toThrow("source column 'toString' was not present");

      const embSchema = new Schema([
        new Field("text", new Utf8(), true),
        new Field(
          "__proto__",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          true,
        ),
      ]);
      const embTable = await convertToTable(
        [{ text: "hi" }],
        {
          sourceColumn: "text",
          vectorColumn: "__proto__",
          function: new DummyProtoEmbed(),
        },
        { schema: embSchema },
      );
      expect(embTable.schema.fields.map((f) => f.name)).toEqual([
        "text",
        "__proto__",
      ]);
      expect(Array.from(embTable.getChild("__proto__")!.get(0)!)).toEqual([
        2, 1,
      ]);

      // Metadata-driven path with missing optional "toString" & "constructor"
      // columns and missing "__proto__" column.
      const metaSchema = new Schema(
        [
          new Field("text", new Utf8(), true),
          new Field("toString", new Utf8(), true),
          new Field("constructor", new Utf8(), true),
          new Field("__proto__", new Utf8(), true),
          new Field(
            "vec",
            new FixedSizeList(2, new Field("item", new Float32(), true)),
            true,
          ),
        ],
        new Map([
          [
            "embedding_functions",
            JSON.stringify([
              {
                name: "dummy-proto",
                sourceColumn: "text",
                vectorColumn: "vec",
                model: {},
              },
            ]),
          ],
        ]),
      );
      const partialTableWithVec = makeArrowTable(
        [
          { text: "abc", vec: [1, 2] },
          { text: "de", vec: [3, 4] },
        ],
        {
          schema: new Schema([
            new Field("text", new Utf8(), true),
            new Field(
              "vec",
              new FixedSizeList(2, new Field("item", new Float32(), true)),
              true,
            ),
          ]),
        },
      );
      const filledFromMeta = tableFromIPC(
        await fromTableToBuffer(partialTableWithVec, undefined, metaSchema),
      );
      expect(
        filledFromMeta.schema.fields.map((f: { name: string }) => f.name),
      ).toEqual(["text", "toString", "constructor", "__proto__", "vec"]);
      expect(filledFromMeta.getChild("toString")?.toArray()).toEqual([
        null,
        null,
      ]);
      expect(filledFromMeta.getChild("constructor")?.toArray()).toEqual([
        null,
        null,
      ]);
      expect(filledFromMeta.getChild("__proto__")?.toArray()).toEqual([
        null,
        null,
      ]);

      const missingMetaSourceSchema = new Schema(
        [
          new Field("id", new Int32(), true),
          new Field("toString", new Utf8(), true),
          new Field(
            "vec",
            new FixedSizeList(2, new Field("item", new Float32(), true)),
            true,
          ),
        ],
        new Map([
          [
            "embedding_functions",
            JSON.stringify([
              {
                name: "dummy-proto",
                sourceColumn: "toString",
                vectorColumn: "vec",
                model: {},
              },
            ]),
          ],
        ]),
      );
      await expect(
        fromTableToBuffer(
          makeArrowTable([{ id: 1 }]),
          undefined,
          missingMetaSourceSchema,
        ),
      ).rejects.toThrow("source column 'toString' was not present");

      // Empty-row metadata path hits the missing-column loop directly without
      // invoking the embedding function registry.
      const emptyWithMeta = tableFromIPC(
        await fromTableToBuffer(
          makeArrowTable([], {
            schema: new Schema([new Field("text", new Utf8(), true)]),
          }),
          undefined,
          metaSchema,
        ),
      );
      expect(
        emptyWithMeta.schema.fields.map((f: { name: string }) => f.name),
      ).toEqual(["text", "toString", "constructor", "__proto__", "vec"]);
    });

    it("treats explicit undefined properties as missing in ensureNestedFieldsExist", async () => {
      const schema = new Schema([
        new Field("id", new Int32(), false),
        new Field("name", new Utf8(), true),
        new Field(
          "meta",
          new Struct([
            new Field("a", new Int32(), true),
            new Field("b", new Utf8(), true),
            new Field(
              "deep",
              new Struct([new Field("x", new Int32(), true)]),
              true,
            ),
          ]),
          true,
        ),
        new Field(
          "blob",
          new Struct([
            new Field("data", new Binary(), true),
            new Field("position", new Int32(), true),
          ]),
          true,
          new Map([["ARROW:extension:name", "lance.blob.v2"]]),
        ),
      ]);

      const filled = ensureNestedFieldsExist(
        [
          {
            id: 1,
            name: undefined,
            meta: { a: 10, b: undefined, deep: undefined },
            blob: undefined,
          },
          { id: 2, meta: undefined },
          { id: 3, meta: null },
        ],
        schema,
      );

      expect(filled).toEqual([
        {
          id: 1,
          name: null,
          meta: { a: 10, b: null, deep: { x: null } },
          blob: null,
        },
        {
          id: 2,
          name: null,
          meta: { a: null, b: null, deep: { x: null } },
          blob: null,
        },
        {
          id: 3,
          name: null,
          meta: null,
          blob: null,
        },
      ]);

      // Round-trip through ensureNestedFieldsExist -> makeArrowTable (the
      // path used by createTable with an explicit schema).
      const tableSchema = new Schema(schema.fields.slice(0, 3));
      const table = makeArrowTable(
        ensureNestedFieldsExist(
          [
            {
              id: 1,
              name: undefined,
              meta: { a: 10, b: undefined, deep: undefined },
            },
            { id: 2, meta: undefined },
            { id: 3, meta: null },
          ],
          tableSchema,
        ),
        { schema: tableSchema },
      );
      expect(table.getChild("name")?.toArray()).toEqual([null, null, null]);
      expect(
        JSON.parse(JSON.stringify(table.getChild("meta")?.get(0))),
      ).toEqual({
        a: 10,
        b: null,
        deep: { x: null },
      });
      expect(
        JSON.parse(JSON.stringify(table.getChild("meta")?.get(1))),
      ).toEqual({
        a: null,
        b: null,
        deep: { x: null },
      });
      expect(table.getChild("meta")?.get(2)).toBeNull();
    });

    it("does not leak Object.prototype properties into nested Struct fields or vectorColumns inference", () => {
      // 1. Schema inference for a numeric array column named like an
      //    Object.prototype property must not collide with vectorColumns.
      const inferred = makeArrowTable([{ toString: [1, 2, 3] }]);
      expect(inferred.schema.fields[0].name).toBe("toString");
      expect(inferred.schema.fields[0].type.toString()).toBe("List<Float64>");
      expect(Array.from(inferred.getChild("toString")!.get(0)!)).toEqual([
        1, 2, 3,
      ]);

      // 2. Omitted Object.prototype-named fields inside List<Struct<...>>
      //    across Utf8, Int64, DateDay, FixedSizeBinary, and FixedSizeList
      //    must become null rather than inheriting Object.prototype functions.
      const nestedSchema = new Schema([
        new Field(
          "utf8Items",
          new List(
            new Field(
              "item",
              new Struct([
                new Field("toString", new Utf8(), true),
                new Field("constructor", new Utf8(), true),
              ]),
              true,
            ),
          ),
          true,
        ),
        new Field(
          "int64Items",
          new List(
            new Field(
              "item",
              new Struct([
                new Field("toString", new Int64(), true),
                new Field("constructor", new Int64(), true),
              ]),
              true,
            ),
          ),
          true,
        ),
        new Field(
          "dateItems",
          new List(
            new Field(
              "item",
              new Struct([new Field("toString", new DateDay(), true)]),
              true,
            ),
          ),
          true,
        ),
        new Field(
          "binItems",
          new List(
            new Field(
              "item",
              new Struct([
                new Field("toString", new arrow.FixedSizeBinary(4), true),
              ]),
              true,
            ),
          ),
          true,
        ),
        new Field(
          "vecItems",
          new List(
            new Field(
              "item",
              new Struct([
                new Field(
                  "toString",
                  new FixedSizeList(2, new Field("item", new Float32(), true)),
                  true,
                ),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);

      const nested = makeArrowTable(
        [
          {
            utf8Items: [{}, { toString: "ok", constructor: "ctor" }],
            int64Items: [{}, { toString: 7n, constructor: 9 }],
            dateItems: [{}, { toString: new Date("2025-01-02T00:00:00.000Z") }],
            binItems: [{}, { toString: new Uint8Array([1, 2, 3, 4]) }],
            vecItems: [{}, { toString: [1.5, 2.5] }],
          },
        ],
        { schema: nestedSchema },
      );

      // Read struct elements via StructRow.toArray() because StructRow itself
      // defines prototype methods named `toString` and `constructor`.
      expect(nested.getChild("utf8Items")!.get(0)!.get(0)!.toArray()).toEqual([
        null,
        null,
      ]);
      expect(nested.getChild("utf8Items")!.get(0)!.get(1)!.toArray()).toEqual([
        "ok",
        "ctor",
      ]);

      expect(nested.getChild("int64Items")!.get(0)!.get(0)!.toArray()).toEqual([
        null,
        null,
      ]);
      expect(nested.getChild("int64Items")!.get(0)!.get(1)!.toArray()).toEqual([
        7n,
        9n,
      ]);

      expect(nested.getChild("dateItems")!.get(0)!.get(0)!.toArray()).toEqual([
        null,
      ]);
      expect(nested.getChild("dateItems")!.get(0)!.get(1)!.toArray()).toEqual([
        Date.UTC(2025, 0, 2),
      ]);

      expect(nested.getChild("binItems")!.get(0)!.get(0)!.toArray()).toEqual([
        null,
      ]);
      expect(
        Array.from(
          nested
            .getChild("binItems")!
            .get(0)!
            .get(1)!
            .toArray()[0] as Uint8Array,
        ),
      ).toEqual([1, 2, 3, 4]);

      expect(nested.getChild("vecItems")!.get(0)!.get(0)!.toArray()).toEqual([
        null,
      ]);
      expect(
        Array.from(
          nested
            .getChild("vecItems")!
            .get(0)!
            .get(1)!
            .toArray()[0] as ArrayLike<number>,
        ),
      ).toEqual([1.5, 2.5]);
    });

    it("converts plain numbers, bigints, and decimals for Dictionary columns", async () => {
      const schema = new Schema([
        new Field("i64", new Dictionary(new Int64(), new Int32()), true),
        new Field("u64", new Dictionary(new arrow.Uint64(), new Int32()), true),
        new Field("i32", new Dictionary(new Int32(), new Int32()), true),
        new Field("f32", new Dictionary(new Float32(), new Int32()), true),
        new Field("f64", new Dictionary(new Float64(), new Int32()), true),
        new Field(
          "dur",
          new Dictionary(new arrow.DurationMillisecond(), new Int32()),
          true,
        ),
        new Field(
          "t64",
          new Dictionary(new arrow.TimeMicrosecond(), new Int32()),
          true,
        ),
        new Field(
          "dec",
          new Dictionary(new arrow.Decimal(2, 10, 128), new Int32()),
          true,
        ),
        new Field(
          "nested",
          new Struct([
            new Field("d64", new Dictionary(new Int64(), new Int32()), true),
          ]),
          true,
        ),
        new Field(
          "listDict",
          new List(
            new Field("item", new Dictionary(new Int64(), new Int32()), true),
          ),
          true,
        ),
      ]);

      const table = makeArrowTable(
        [
          {
            i64: 1,
            u64: 2,
            i32: 3n,
            f32: 4n,
            f64: 5n,
            dur: 10,
            t64: 20,
            dec: "1.25",
            nested: { d64: 42 },
            listDict: [7, 8, 7],
          },
          {
            i64: 1,
            u64: 2,
            i32: 3n,
            f32: 4n,
            f64: 5n,
            dur: 10,
            t64: 20,
            dec: 1.25,
            nested: { d64: 42 },
            listDict: [8],
          },
          {
            i64: null,
            u64: null,
            i32: null,
            f32: null,
            f64: null,
            dur: null,
            t64: null,
            dec: null,
            nested: null,
            listDict: null,
          },
        ],
        { schema },
      );

      expect(Array.from(table.getChild("i64")!)).toEqual([1n, 1n, null]);
      expect(Array.from(table.getChild("u64")!)).toEqual([2n, 2n, null]);
      expect(Array.from(table.getChild("i32")!)).toEqual([3, 3, null]);
      expect(Array.from(table.getChild("f32")!)).toEqual([4, 4, null]);
      expect(Array.from(table.getChild("f64")!)).toEqual([5, 5, null]);
      expect(Array.from(table.getChild("dur")!)).toEqual([10n, 10n, null]);
      expect(Array.from(table.getChild("t64")!)).toEqual([20n, 20n, null]);
      expect(table.getChild("dec")!.get(0)).toEqual(
        table.getChild("dec")!.get(1),
      );
      expect(table.getChild("dec")!.get(2)).toBeNull();
      expect(table.getChild("nested")!.get(0)!.d64).toBe(42n);
      expect(table.getChild("nested")!.get(1)!.d64).toBe(42n);
      expect(table.getChild("nested")!.get(2)).toBeNull();
      expect(Array.from(table.getChild("listDict")!.get(0)!)).toEqual([
        7n,
        8n,
        7n,
      ]);
      expect(Array.from(table.getChild("listDict")!.get(1)!)).toEqual([8n]);
      expect(table.getChild("listDict")!.get(2)).toBeNull();

      // Dictionary deduplication: repeated values occupy a single entry.
      expect(table.getChild("i64")!.data[0].dictionary!.length).toBe(1);

      // IPC serialization round-trip works across Arrow versions.
      const decoded = tableFromIPC(await fromTableToBuffer(table));
      expect(Array.from(decoded.getChild("i64")!)).toEqual([1n, 1n, null]);
      expect(Array.from(decoded.getChild("i32")!)).toEqual([3, 3, null]);

      // A single Decimal scalar (Uint32Array of words) must still be rejected
      // for List / FixedSizeList of Dictionary<Decimal> rather than split into
      // separate word numbers.
      const decType = new arrow.Decimal(2, 10, 128);
      const scalar = makeArrowTable([{ d: 1.25 }], {
        schema: new Schema([new Field("d", decType, true)]),
      })
        .getChild("d")!
        .get(0);
      const dictDecItem = new Field(
        "item",
        new Dictionary(decType, new Int32()),
        true,
      );
      for (const listType of [
        new List(dictDecItem),
        new FixedSizeList(4, dictDecItem),
      ]) {
        expect(() =>
          makeArrowTable([{ d: scalar }], {
            schema: new Schema([new Field("d", listType, true)]),
          }),
        ).toThrow(TypeError);
      }
    });
  });
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { runInNewContext } from "node:vm";
import {
  Field,
  Int32,
  List,
  Struct,
  TimestampMillisecond,
  type Vector,
} from "apache-arrow";
import { parseFieldPath } from "../lancedb/schema";
import { IntoSql, needsDestinationType, toSQL } from "../lancedb/util";
import { arrowVersions } from "./arrow_versions";
test.each([
  ["string", "'string'"],
  [123, "123"],
  [1.11, "1.11"],
  [-0, "-0.0"],
  [[0, -0], "[0, -0.0]"],
  [true, "TRUE"],
  [false, "FALSE"],
  [null, "NULL"],
  [new Date("2021-01-01T00:00:00.000Z"), "'2021-01-01T00:00:00.000Z'"],
  [[1, 2, 3], "[1, 2, 3]"],
  [[], "[]"],
  [[1, null, -2], "[1, NULL, -2]"],
  [["NaN", "O'Reilly"], "['NaN', 'O''Reilly']"],
  [[NaN, 1], "make_array(CAST('NaN' AS DOUBLE), 1)"],
  [
    [Infinity, -Infinity],
    "make_array(CAST('Infinity' AS DOUBLE), CAST('-Infinity' AS DOUBLE))",
  ],
  [[[1], [2, 3]], "make_array([1], [2, 3])"],
  [new ArrayBuffer(8), "X'0000000000000000'"],
  [Buffer.from("hello"), "X'68656c6c6f'"],
  [new Uint8Array([0, 128, 255]), "X'0080ff'"],
  [new Uint8Array(), "X''"],
  [[new Uint8Array([1])], "[X'01']"],
  [[Buffer.from("a"), Buffer.from("b")], "[X'61', X'62']"],
  [[null], "[NULL]"],
  [["X'61'", null], "['X''61''', NULL]"],
  [[Buffer.from("a"), null], "make_array(X'61', arrow_cast(NULL, 'Binary'))"],
  [
    [null, new Uint8Array([1])],
    "make_array(arrow_cast(NULL, 'Binary'), X'01')",
  ],
  [
    [new ArrayBuffer(2), null],
    "make_array(X'0000', arrow_cast(NULL, 'Binary'))",
  ],
  [
    [[Buffer.from("a"), null]],
    "make_array(make_array(X'61', arrow_cast(NULL, 'Binary')))",
  ],
  ["Hello 'world'", "'Hello ''world'''"],
  [NaN, "CAST('NaN' AS DOUBLE)"],
  [Infinity, "CAST('Infinity' AS DOUBLE)"],
  [-Infinity, "CAST('-Infinity' AS DOUBLE)"],
])("toSQL(%p) === %p", (value, expected) => {
  expect(toSQL(value)).toBe(expected);
});

test("toSQL serializes an ArrayBuffer from another realm", () => {
  const buffer: ArrayBuffer = runInNewContext(
    "Uint8Array.of(0, 128, 255).buffer",
  );
  expect(toSQL(buffer)).toBe("X'0080ff'");
});

test("toSQL serializes only the bytes in a Uint8Array subarray", () => {
  const bytes = new Uint8Array([10, 20, 30, 40]);
  expect(toSQL(bytes.subarray(1, 3))).toBe("X'141e'");
});

test("toSQL serializes a Uint8Array from another realm", () => {
  const bytes: Uint8Array = runInNewContext("Uint8Array.of(0, 128, 255)");
  expect(toSQL(bytes)).toBe("X'0080ff'");
});

test("toSQL rejects other typed arrays", () => {
  expect(() => toSQL(new Int16Array([1]) as unknown as IntoSql)).toThrow(
    "Unsupported value type",
  );
});

test("toSQL({}) throws on unsupported value type", () => {
  expect(() => toSQL({} as unknown as IntoSql)).toThrow(
    "Unsupported value type: object value: ([object Object])",
  );
  expect(() => toSQL(Object.create(null) as unknown as IntoSql)).toThrow(
    "Unsupported value type: object value: ([object Object])",
  );
});

test("toSQL checks struct fields recursively against the destination", () => {
  const point = new Struct([new Field("x", new Int32(), true)]);
  const type = new Struct([new Field("point", point, true)]);
  expect(() => toSQL({ typo: null }, type)).toThrow(
    "Unknown struct field 'typo'",
  );
  expect(() => toSQL({ point: { y: undefined } }, type)).toThrow(
    "Unknown struct field 'y'",
  );
  expect(toSQL({ point: null }, type)).toBe("named_struct('point', NULL)");
});

test("toSQL serializes plain objects as named_struct", () => {
  expect(toSQL({ a: 1, b: "it's", c: true, d: null })).toBe(
    "named_struct('a', 1, 'b', 'it''s', 'c', TRUE, 'd', NULL)",
  );
  expect(toSQL({ "o'k": { nested: 2, undef: undefined } })).toBe(
    "named_struct('o''k', named_struct('nested', 2, 'undef', NULL))",
  );
  expect(toSQL([{ x: 1 }, { x: 2 }])).toBe(
    "make_array(named_struct('x', 1), named_struct('x', 2))",
  );
  expect(toSQL([{ k: "b", v: 2 }, { k: "c" }])).toBe(
    "make_array(named_struct('k', 'b', 'v', 2), named_struct('k', 'c', 'v', NULL))",
  );
  expect(
    toSQL([
      { k: "b", v: 2 },
      { v: 3, k: "c" },
    ]),
  ).toBe(
    "make_array(named_struct('k', 'b', 'v', 2), named_struct('k', 'c', 'v', 3))",
  );
  expect(toSQL([{ k: "b", v: 2 }, null, { k: "c" }])).toBe(
    "make_array(named_struct('k', 'b', 'v', 2), NULL, named_struct('k', 'c', 'v', NULL))",
  );
  expect(toSQL([{ a: { x: 1 } }, { a: { x: 1, y: 2 } }])).toBe(
    "make_array(named_struct('a', named_struct('x', 1, 'y', NULL)), named_struct('a', named_struct('x', 1, 'y', 2)))",
  );
  expect(toSQL([[{ k: "a" }], [{ k: "b", v: 1 }]])).toBe(
    "make_array(make_array(named_struct('k', 'a', 'v', NULL)), make_array(named_struct('k', 'b', 'v', 1)))",
  );
  expect(toSQL([{ a: [{ k: "x" }] }, { a: [{ k: "y", v: 2 }] }])).toBe(
    "make_array(named_struct('a', make_array(named_struct('k', 'x', 'v', NULL))), named_struct('a', make_array(named_struct('k', 'y', 'v', 2))))",
  );
  const nullProto = Object.assign(Object.create(null), { x: 1 });
  expect(toSQL(nullProto)).toBe("named_struct('x', 1)");
  const otherRealm: IntoSql = runInNewContext("({ x: 1, y: 'a' })");
  expect(toSQL(otherRealm)).toBe("named_struct('x', 1, 'y', 'a')");
});

test("toSQL passes child types into named_struct for extended dates", () => {
  const extended = new Date("+010000-01-01T00:00:00.000Z");
  const structType = new Struct([
    new Field("id", new Int32(), true),
    new Field("ts", new TimestampMillisecond("UTC"), true),
  ]);
  expect(needsDestinationType({ id: 1, ts: extended })).toBe(true);
  expect(needsDestinationType([{ id: 1 }])).toBe(true);
  expect(needsDestinationType(new Date("2024-01-01T00:00:00.000Z"))).toBe(
    false,
  );
  expect(needsDestinationType([])).toBe(false);
  expect(needsDestinationType(null)).toBe(false);
  expect(toSQL({ id: 1, ts: extended }, structType)).toBe(
    `named_struct('id', 1, 'ts', arrow_cast(${extended.getTime()}, 'Timestamp(Millisecond, Some("UTC"))'))`,
  );
  const listOfStructType = new List(new Field("item", structType, true));
  expect(
    toSQL(
      [
        { id: 1, ts: extended },
        { id: 2, ts: "2024-01-01T00:00:00.000Z" },
      ],
      listOfStructType,
    ),
  ).toBe(
    `make_array(named_struct('id', 1, 'ts', arrow_cast(arrow_cast(${extended.getTime()}, 'Timestamp(Millisecond, Some("UTC"))'), 'Timestamp(Millisecond, Some("UTC"))')), named_struct('id', 2, 'ts', arrow_cast('2024-01-01T00:00:00.000Z', 'Timestamp(Millisecond, Some("UTC"))')))`,
  );
});

test.each<[string, string[] | undefined]>([
  ["meta", ["meta"]],
  ["meta.links", ["meta", "links"]],
  ["`meta`.links", ["meta", "links"]],
  ["meta.`with.dot`.x", ["meta", "with.dot", "x"]],
  ["`a``b`.````", ["a`b", "`"]],
  ["user id.é", ["user id", "é"]],
  ["", undefined],
  [".meta", undefined],
  ["meta.", undefined],
  ["meta..links", undefined],
  ["``", undefined],
  ["`meta", undefined],
  ["`meta``", undefined],
  ["me`ta`", undefined],
  ["`meta`links", undefined],
])("parseFieldPath(%j) is %j", (column, expected) => {
  expect(parseFieldPath(column)).toEqual(expected);
});

test("toSQL rejects non-plain objects such as Map and class instances", () => {
  class Box {
    x = 1;
  }
  expect(() => toSQL(new Box() as unknown as IntoSql)).toThrow(
    "Unsupported value type",
  );
  expect(() => toSQL(new Map([["x", 1]]) as unknown as IntoSql)).toThrow(
    "Unsupported value type",
  );
});
test("toSQL() throws on unsupported value type", () => {
  // biome-ignore lint/suspicious/noExplicitAny: <explanation>
  expect(() => (<any>toSQL)()).toThrow(
    "Unsupported value type: undefined value: (undefined)",
  );
});

test("toSQL serializes a Date from another realm", () => {
  const date: Date = runInNewContext("new Date('2021-01-01T00:00:00.000Z')");
  expect(toSQL(date)).toBe("'2021-01-01T00:00:00.000Z'");
});

test("toSQL serializes a Date from another realm inside an array", () => {
  const date: Date = runInNewContext("new Date('2021-01-01T00:00:00.000Z')");
  expect(toSQL([date])).toBe("['2021-01-01T00:00:00.000Z']");
});

test("toSQL throws RangeError on invalid cross-realm Date", () => {
  const date: Date = runInNewContext("new Date('invalid')");
  expect(() => toSQL(date)).toThrow(RangeError);
});

// biome-ignore lint/suspicious/noExplicitAny: each Arrow version has its own types
describe.each(arrowVersions as any[])("toSQL with an Arrow vector", (arrow) => {
  const vector = (values: unknown[], type: unknown): Vector =>
    arrow.vectorFromArray(values, type);
  const list = (type: unknown) =>
    new arrow.List(new arrow.Field("item", type, true));

  test("serializes its elements by type", () => {
    expect(toSQL(vector([0.5, -0, null], new arrow.Float32()))).toBe(
      "[5e-1, -0.0, NULL]",
    );
    expect(toSQL(vector([NaN, 1], new arrow.Float64()))).toBe(
      "make_array(CAST('NaN' AS DOUBLE), 1e+0)",
    );
    expect(toSQL(vector([1, -2], new arrow.Int32()))).toBe("[1, -2]");
    expect(toSQL(vector([1n], new arrow.Int64()))).toBe(
      "make_array(CAST('1' AS BIGINT))",
    );
    expect(toSQL(vector([1n], new arrow.Uint64()))).toBe(
      "make_array(CAST('1' AS BIGINT UNSIGNED))",
    );
    expect(toSQL(vector(["it's"], new arrow.Utf8()))).toBe("['it''s']");
    expect(
      toSQL(
        vector(
          ["a"],
          new arrow.Dictionary(new arrow.Utf8(), new arrow.Int32()),
        ),
      ),
    ).toBe("['a']");
    expect(toSQL(vector([[1], []], list(new arrow.Int32())))).toBe(
      "make_array([1], [])",
    );
    expect(
      toSQL(vector([Uint8Array.of(1), Uint8Array.of(2)], new arrow.Binary())),
    ).toBe("[X'01', X'02']");
    expect(toSQL(vector([null, null], new arrow.Binary()))).toBe(
      "[NULL, NULL]",
    );
    expect(
      toSQL(vector([[Uint8Array.of(0x61), null]], list(new arrow.Binary()))),
    ).toBe("make_array(make_array(X'61', arrow_cast(NULL, 'Binary')))");
    expect(
      toSQL(
        vector([[null, Uint8Array.of(0x62)]], list(new arrow.LargeBinary())),
      ),
    ).toBe("make_array(make_array(arrow_cast(NULL, 'Binary'), X'62'))");
    expect(
      toSQL(
        vector(
          [[Uint8Array.of(1, 2, 3, 4), null]],
          list(new arrow.FixedSizeBinary(4)),
        ),
      ),
    ).toBe("make_array(make_array(X'01020304', arrow_cast(NULL, 'Binary')))");
  });

  test("rejects elements whose unit or type the literal would lose", () => {
    const date = new Date(0);
    const struct = new arrow.Struct([
      new arrow.Field("a", new arrow.Int32(), true),
    ]);
    for (const [values, type] of [
      [[date], new arrow.DateDay()],
      [[date], new arrow.TimestampMicrosecond()],
      [[1], new arrow.TimeSecond()],
      [[1n], new arrow.TimeMicrosecond()],
      [[1n], new arrow.DurationSecond()],
      [[{ a: 1 }], struct],
    ] as [unknown[], unknown][]) {
      // Also when there is no value to look at.
      for (const items of [values, [], [null]]) {
        expect(() => toSQL(vector(items, type))).toThrow(
          `Cannot update a column from an Arrow vector of ${type}`,
        );
        expect(() => toSQL(vector([items], list(type)))).toThrow(
          `Cannot update a column from an Arrow vector of ${list(type)}`,
        );
      }
      expect(() => toSQL(vector([], list(type)))).toThrow(
        "Cannot update a column from an Arrow vector of",
      );
    }
  });
});

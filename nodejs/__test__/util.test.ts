// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { runInNewContext } from "node:vm";
import { Field, List, TimeUnit, Timestamp, type Vector } from "apache-arrow";
import { IntoSql, needsUpdateSchema, toSQL } from "../lancedb/util";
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

test("needsUpdateSchema is true for timestamp numbers from a query", () => {
  expect(needsUpdateSchema(1_767_322_245_000)).toBe(true);
  expect(needsUpdateSchema([1_767_322_245_000, null])).toBe(true);
  expect(needsUpdateSchema("2026-01-02T03:04:05Z")).toBe(false);
  expect(needsUpdateSchema(null)).toBe(false);
});

test.each([
  TimeUnit.SECOND,
  TimeUnit.MILLISECOND,
  TimeUnit.MICROSECOND,
  TimeUnit.NANOSECOND,
])("toSQL reads a timestamp number as epoch milliseconds (%s)", (unit) => {
  const millis = Date.parse("2026-01-02T03:04:05.000Z");
  const type = new Timestamp(unit);
  const expected =
    unit === TimeUnit.SECOND
      ? `arrow_cast(${Math.floor(millis / 1000)}, 'Timestamp(Second, Some("UTC"))')`
      : unit === TimeUnit.MILLISECOND
        ? `arrow_cast(${millis}, 'Timestamp(Millisecond, Some("UTC"))')`
        : unit === TimeUnit.MICROSECOND
          ? `arrow_cast(${BigInt(millis) * 1_000n}, 'Timestamp(Microsecond, Some("UTC"))')`
          : `arrow_cast(${BigInt(millis) * 1_000_000n}, 'Timestamp(Nanosecond, Some("UTC"))')`;
  expect(toSQL(millis, type)).toBe(expected);
  expect(toSQL(millis)).toBe(String(millis));
  expect(
    toSQL([millis, null], new List(new Field("item", type, true))),
  ).toContain(expected);
});

test.each([
  [TimeUnit.MICROSECOND, "1500", "Microsecond"],
  [TimeUnit.NANOSECOND, "1500000", "Nanosecond"],
])(
  "toSQL preserves fractional epoch milliseconds at %s precision",
  (unit, ticks, unitName) => {
    const type = new Timestamp(unit);
    expect(toSQL(1.5, type)).toBe(
      `arrow_cast(${ticks}, 'Timestamp(${unitName}, Some("UTC"))')`,
    );
    expect(toSQL(-1.5, type)).toBe(
      `arrow_cast(-${ticks}, 'Timestamp(${unitName}, Some("UTC"))')`,
    );
  },
);

test("toSQL floors fractional seconds, including before the epoch", () => {
  const type = new Timestamp(TimeUnit.SECOND);
  expect(toSQL(1500, type)).toBe(
    `arrow_cast(1, 'Timestamp(Second, Some("UTC"))')`,
  );
  expect(toSQL(-1500, type)).toBe(
    `arrow_cast(-2, 'Timestamp(Second, Some("UTC"))')`,
  );
});

test("toSQL rejects a non-finite timestamp number", () => {
  const type = new Timestamp(TimeUnit.MICROSECOND);
  expect(() => toSQL(Number.NaN, type)).toThrow(
    "Timestamp update values must be finite epoch milliseconds",
  );
  expect(() => toSQL(Number.POSITIVE_INFINITY, type)).toThrow(RangeError);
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

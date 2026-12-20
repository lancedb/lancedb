// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { runInNewContext } from "node:vm";
import { IntoSql, toSQL } from "../lancedb/util";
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

test("toSQL throws RangeError on invalid cross-realm Date", () => {
  const date: Date = runInNewContext("new Date('invalid')");
  expect(() => toSQL(date)).toThrow(RangeError);
});

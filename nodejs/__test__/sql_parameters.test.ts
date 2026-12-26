// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { runInNewContext } from "node:vm";
import {
  Bool,
  Float64,
  Int32,
  Table,
  Type,
  tableFromIPC,
  vectorFromArray,
} from "../lancedb/arrow";
import { toParameterBuffer } from "../lancedb/sql";
import { LocalTable } from "../lancedb/table";
import { arrow21 } from "./arrow_versions";

describe("SQL parameter encoding", () => {
  test.each([false, true])(
    "prewarm submission and preview forward typed bindings (named: %s)",
    async (named) => {
      const attack = "training' OR TRUE; DROP TABLE items; --";
      const parameters = named ? { minimum: 42n, tag: attack } : [42n, attack];
      const filter = named
        ? "id >= $minimum AND tag = $tag"
        : "id >= $1 AND tag = $2";
      const submission = jest.fn().mockResolvedValue({});
      const preview = jest.fn().mockResolvedValue(
        JSON.parse(`{
        "table_version": 42,
        "plan": "metadata preview",
        "pruning": {
          "mode": "zonemap_ranges",
          "input_fragments": 3,
          "selected_fragments": 1,
          "pruned_fragments": 2,
          "selected_row_ranges": 2
        }
      }`),
      );
      const table = new LocalTable({
        prewarmDataAsync: submission,
        explainPrewarmData: preview,
      } as never);
      await table.prewarmDataAsync({ filter, parameters });
      const plan = await table.explainPrewarmData({ filter, parameters });
      expect(plan.tableVersion).toBe(42);
      expect(plan.pruning.selectedFragments).toBe(1);
      for (const call of [submission, preview]) {
        expect(call).toHaveBeenCalledTimes(1);
        const options = call.mock.calls[0][0];
        expect(options.filter).toBe(filter);
        expect(options.filter).not.toContain(attack);
        expect(Buffer.isBuffer(options.parameters)).toBe(true);
        const batch = tableFromIPC(options.parameters);
        expect(batch.schema.fields.map((field) => field.name)).toEqual(
          named ? ["minimum", "tag"] : ["1", "2"],
        );
        expect(batch.getChildAt(0)?.get(0)).toBe(42n);
        expect(batch.getChildAt(1)?.get(0)).toBe(attack);
      }
    },
  );

  test("positional and named bindings preserve values without SQL interpolation", async () => {
    const attack = "training' OR TRUE; DROP TABLE items; --";
    const date = new Date("2026-01-02T00:00:00Z");
    const batch = tableFromIPC(
      await toParameterBuffer([
        42n,
        attack,
        null,
        true,
        date,
        0.7,
        new Uint8Array([1, 2]),
      ]),
    );
    expect(batch.schema.fields.map((field) => field.name)).toEqual([
      "1",
      "2",
      "3",
      "4",
      "5",
      "6",
      "7",
    ]);
    expect(batch.getChildAt(0)?.get(0)).toBe(42n);
    expect(batch.getChildAt(1)?.get(0)).toBe(attack);
    expect(batch.getChildAt(2)?.get(0)).toBeNull();
    expect(batch.getChildAt(4)?.get(0)).toBe(date.getTime());
    const named = tableFromIPC(
      await toParameterBuffer({ minimum: 42n, tag: attack }),
    );
    expect(named.schema.fields.map((field) => field.name)).toEqual([
      "minimum",
      "tag",
    ]);
    expect(named.getChild("tag")?.get(0)).toBe(attack);
  });

  test("explicit Arrow input preserves its types", async () => {
    const input = new Table({ minimum: vectorFromArray([42], new Int32()) });
    for (const parameters of [input, input.batches[0]]) {
      const decoded = tableFromIPC(await toParameterBuffer(parameters));
      expect(decoded.schema.fields[0].type.toString()).toBe("Int32");
      expect(decoded.getChildAt(0)?.get(0)).toBe(42);
    }
  });

  // View types were introduced in Arrow JS 21; older host Arrow rejects Utf8View in sanitizeTable.
  ("Utf8View" in Type ? test : test.skip)(
    "materializes sliced Utf8View Arrow parameters",
    async () => {
      const longValue = "a parameter longer than twelve inline bytes";
      const full = new arrow21.Table({
        tag: arrow21.vectorFromArray(
          ["skip", longValue],
          new arrow21.Utf8View(),
        ),
      });
      const sliced = full.slice(1, 2);
      for (const parameters of [sliced, sliced.batches[0]]) {
        const decoded = tableFromIPC(await toParameterBuffer(parameters));
        expect(decoded.schema.fields[0].type.toString()).toBe("Utf8");
        expect(decoded.getChildAt(0)?.get(0)).toBe(longValue);
      }
    },
  );

  test.each([
    [],
    { value: undefined },
    { value: 2 ** 53 },
    { value: 1n << 63n },
    { value: {} },
    { value: new Date("invalid") },
  ])("invalid parameters fail before submission: %p", async (parameters) => {
    await expect(toParameterBuffer(parameters as never)).rejects.toThrow();
  });

  test("cross-realm Date and Uint8Array views encode identically to same-realm values", async () => {
    const iso = "2026-01-02T03:04:05.678Z";
    const sameDate = new Date(iso);
    const sameBytes = new Uint8Array([1, 2, 3]);
    const sameSubarray = new Uint8Array([10, 20, 30, 40]).subarray(1, 3);
    const sameBufferSubarray = Buffer.from([10, 20, 30, 40]).subarray(1, 3);

    const crossDate: Date = runInNewContext(`new Date('${iso}')`);
    const crossBytes: Uint8Array = runInNewContext("new Uint8Array([1, 2, 3])");
    const crossSubarray: Uint8Array = runInNewContext(
      "new Uint8Array([10, 20, 30, 40]).subarray(1, 3)",
    );

    expect(crossDate instanceof Date).toBe(false);
    expect(crossBytes instanceof Uint8Array).toBe(false);
    expect(crossSubarray instanceof Uint8Array).toBe(false);
    expect(crossSubarray.byteOffset).toBe(1);

    const sameEncoded = await toParameterBuffer([
      sameDate,
      sameBytes,
      sameSubarray,
    ]);
    const crossEncoded = await toParameterBuffer([
      crossDate,
      crossBytes,
      crossSubarray,
    ]);
    const bufferEncoded = await toParameterBuffer([
      sameDate,
      sameBytes,
      sameBufferSubarray,
    ]);

    expect(crossEncoded).toEqual(sameEncoded);
    expect(bufferEncoded).toEqual(sameEncoded);

    const decoded = tableFromIPC(crossEncoded);
    expect(decoded.getChildAt(0)?.get(0)).toBe(sameDate.getTime());
    expect(Array.from(decoded.getChildAt(1)?.get(0) as Uint8Array)).toEqual([
      1, 2, 3,
    ]);
    expect(Array.from(decoded.getChildAt(2)?.get(0) as Uint8Array)).toEqual([
      20, 30,
    ]);

    const previewResponse = JSON.parse(`{
      "table_version": 42,
      "plan": "metadata preview",
      "pruning": {
        "mode": "zonemap_ranges",
        "input_fragments": 3,
        "selected_fragments": 1,
        "pruned_fragments": 2,
        "selected_row_ranges": 2
      }
    }`);
    const preview = jest.fn().mockResolvedValue(previewResponse);
    const table = new LocalTable({
      explainPrewarmData: preview,
    } as never);

    const filter = "ts >= $1 AND payload = $2 AND slice = $3";
    await table.explainPrewarmData({
      filter,
      parameters: [sameDate, sameBytes, sameSubarray],
    });
    await table.explainPrewarmData({
      filter,
      parameters: [crossDate, crossBytes, crossSubarray],
    });

    expect(preview).toHaveBeenCalledTimes(2);
    expect(preview.mock.calls[1][0].parameters).toEqual(
      preview.mock.calls[0][0].parameters,
    );
  });

  test("cross-realm invalid Date is rejected", async () => {
    const invalidCrossDate: Date = runInNewContext("new Date('invalid')");
    expect(invalidCrossDate instanceof Date).toBe(false);
    await expect(
      toParameterBuffer({ value: invalidCrossDate }),
    ).rejects.toThrow(
      "Query parameters must be scalar values or a one-row Arrow table",
    );
  });

  test.each([null, 42, "str", true])(
    "null and primitive parameters fail with a clear error: %p",
    async (parameters) => {
      const rejection = toParameterBuffer(parameters as never);
      await expect(rejection).rejects.toThrow(
        "Query parameters must be scalar values or a one-row Arrow table",
      );
      await expect(rejection).rejects.not.toThrow(TypeError);
    },
  );

  test("preserves pre-1970 Date parameters", async () => {
    const preEpoch = new Date("1969-12-31T23:59:59.000Z");
    const crossRealmPreEpoch: Date = runInNewContext(
      "new Date('1969-12-31T23:59:59.000Z')",
    );
    expect(preEpoch.getTime()).toBe(-1000);

    for (const parameters of [
      [preEpoch],
      { cutoff: preEpoch },
      [crossRealmPreEpoch],
    ]) {
      const decoded = tableFromIPC(await toParameterBuffer(parameters));
      expect(decoded.getChildAt(0)?.get(0)).toBe(-1000);
    }
  });

  test("serializes all-null Bool Arrow parameters with a non-empty values buffer", async () => {
    const input = new Table({
      flag: vectorFromArray([null], new Bool()),
    });
    for (const parameters of [input, input.batches[0]]) {
      const decoded = tableFromIPC(await toParameterBuffer(parameters));
      expect(decoded.schema.fields[0].type.toString()).toBe("Bool");
      expect(decoded.getChild("flag")?.get(0)).toBeNull();
      expect(
        decoded.batches[0].data.children[0].values.byteLength,
      ).toBeGreaterThan(0);
    }
  });

  test("keeps parameters that share memory apart", async () => {
    const value = vectorFromArray([1.5], new Float64());
    const decoded = tableFromIPC(
      await toParameterBuffer(new Table({ a: value, b: value })),
    );
    expect(decoded.toArray().map((row) => row.toJSON())).toEqual([
      { a: 1.5, b: 1.5 },
    ]);
  });

  test.each([
    new Uint8Array([1, 2]),
    Buffer.from([1, 2]),
    new Int32Array([1, 2]),
    new ArrayBuffer(4),
    new Date("2026-01-01T00:00:00.000Z"),
    new Map([["a", 1]]),
    new Set([1]),
    /abc/,
    Object("ab"),
    Object(1),
    Object(true),
    runInNewContext("new Uint8Array([1, 2])"),
    runInNewContext("new Date('2026-01-01T00:00:00.000Z')"),
  ])("rejects non-plain parameter object: %p", async (parameters) => {
    await expect(toParameterBuffer(parameters as never)).rejects.toThrow(
      "Query parameters must be scalar values or a one-row Arrow table",
    );
  });

  test("accepts null-prototype and cross-realm plain parameter objects", async () => {
    const nullProto = Object.assign(Object.create(null), { min: 7 });
    const crossPlain = runInNewContext("({ min: 9 })");

    const decodedNullProto = tableFromIPC(await toParameterBuffer(nullProto));
    expect(decodedNullProto.getChild("min")?.get(0)).toBe(7n);

    const decodedCrossPlain = tableFromIPC(await toParameterBuffer(crossPlain));
    expect(decodedCrossPlain.getChild("min")?.get(0)).toBe(9n);
  });
});

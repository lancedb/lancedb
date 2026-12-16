// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as vm from "node:vm";
import {
  Binary,
  type DataType,
  FixedSizeList,
  Float32,
  Float64,
  Int8,
  Int16,
  Int32,
  Uint8,
  Uint16,
  Uint32,
  makeArrowTable,
} from "../lancedb/arrow";
import { typedArrayToArrowType } from "../lancedb/arrow_type";

const SUPPORTED_CASES: ReadonlyArray<
  readonly [
    name: string,
    expr: string,
    create: () => ArrayBufferView,
    expectedType: new () => DataType,
    expectedLength: number,
  ]
> = [
  [
    "Float32Array",
    "new Float32Array([1, 2, 3])",
    () => new Float32Array([1, 2, 3]),
    Float32,
    3,
  ],
  [
    "Float64Array",
    "new Float64Array([1, 2])",
    () => new Float64Array([1, 2]),
    Float64,
    2,
  ],
  [
    "Uint8Array",
    "new Uint8Array([1, 2, 3, 4])",
    () => new Uint8Array([1, 2, 3, 4]),
    Uint8,
    4,
  ],
  [
    "Uint16Array",
    "new Uint16Array([10, 20])",
    () => new Uint16Array([10, 20]),
    Uint16,
    2,
  ],
  [
    "Uint32Array",
    "new Uint32Array([100])",
    () => new Uint32Array([100]),
    Uint32,
    1,
  ],
  [
    "Int8Array",
    "new Int8Array([-1, 0, 1])",
    () => new Int8Array([-1, 0, 1]),
    Int8,
    3,
  ],
  [
    "Int16Array",
    "new Int16Array([-10, 10])",
    () => new Int16Array([-10, 10]),
    Int16,
    2,
  ],
  [
    "Int32Array",
    "new Int32Array([-100, 100, 0])",
    () => new Int32Array([-100, 100, 0]),
    Int32,
    3,
  ],
];

describe("typedArrayToArrowType", () => {
  it.each(SUPPORTED_CASES)(
    "maps in-realm %s to its Arrow element type and length",
    (_name, _expr, create, expectedType, expectedLength) => {
      const result = typedArrayToArrowType(create());
      expect(result).toBeDefined();
      expect(result?.elementType).toBeInstanceOf(expectedType);
      expect(result?.length).toBe(expectedLength);
    },
  );

  it.each(SUPPORTED_CASES)(
    "maps cross-realm %s to its Arrow element type and length",
    (name, expr, _create, expectedType, expectedLength) => {
      const foreign = vm.runInNewContext(expr) as ArrayBufferView;
      const ctor = (globalThis as Record<string, unknown>)[name] as new (
        ...args: never[]
      ) => unknown;
      expect(foreign instanceof ctor).toBe(false);

      const result = typedArrayToArrowType(foreign);
      expect(result).toBeDefined();
      expect(result?.elementType).toBeInstanceOf(expectedType);
      expect(result?.length).toBe(expectedLength);
    },
  );

  it("handles empty and subarray TypedArrays across realms", () => {
    const empty = vm.runInNewContext("new Float32Array(0)") as ArrayBufferView;
    const emptyResult = typedArrayToArrowType(empty);
    expect(emptyResult?.elementType).toBeInstanceOf(Float32);
    expect(emptyResult?.length).toBe(0);

    const sub = vm.runInNewContext(
      "new Uint16Array([1, 2, 3, 4]).subarray(1, 3)",
    ) as ArrayBufferView;
    const subResult = typedArrayToArrowType(sub);
    expect(subResult?.elementType).toBeInstanceOf(Uint16);
    expect(subResult?.length).toBe(2);
  });

  it("returns undefined for Node Buffer", () => {
    expect(typedArrayToArrowType(Buffer.from([1, 2, 3]))).toBeUndefined();
    expect(typedArrayToArrowType(Buffer.alloc(0))).toBeUndefined();
    expect(
      typedArrayToArrowType(Buffer.from([1, 2, 3, 4]).subarray(1, 3)),
    ).toBeUndefined();
  });

  it("returns undefined for DataView, BigInt typed arrays, and Uint8ClampedArray", () => {
    expect(
      typedArrayToArrowType(new DataView(new ArrayBuffer(8))),
    ).toBeUndefined();
    expect(
      typedArrayToArrowType(
        vm.runInNewContext(
          "new DataView(new ArrayBuffer(8))",
        ) as ArrayBufferView,
      ),
    ).toBeUndefined();
    expect(typedArrayToArrowType(new BigInt64Array(2))).toBeUndefined();
    expect(typedArrayToArrowType(new BigUint64Array(2))).toBeUndefined();
    expect(
      typedArrayToArrowType(
        vm.runInNewContext("new BigInt64Array(2)") as ArrayBufferView,
      ),
    ).toBeUndefined();
    expect(
      typedArrayToArrowType(
        vm.runInNewContext("new BigUint64Array(2)") as ArrayBufferView,
      ),
    ).toBeUndefined();
    expect(typedArrayToArrowType(new Uint8ClampedArray(2))).toBeUndefined();
  });

  it("returns undefined for plain and spoofed objects", () => {
    expect(typedArrayToArrowType({} as ArrayBufferView)).toBeUndefined();
    const spoofed = {
      [Symbol.toStringTag]: "Float32Array",
      length: 2,
    };
    const intrinsicTagGetter = Object.getOwnPropertyDescriptor(
      Object.getPrototypeOf(Int8Array.prototype),
      Symbol.toStringTag,
    )?.get;
    expect(intrinsicTagGetter?.call(spoofed)).toBeUndefined();
    expect(
      typedArrayToArrowType(spoofed as unknown as ArrayBufferView),
    ).toBeUndefined();
    expect(
      typedArrayToArrowType(
        Object.create(Float32Array.prototype, {
          length: { value: 2 },
        }) as ArrayBufferView,
      ),
    ).toBeUndefined();
    const mutatedDataView = new DataView(new ArrayBuffer(8));
    Object.setPrototypeOf(mutatedDataView, Float32Array.prototype);
    expect(typedArrayToArrowType(mutatedDataView)).toBeUndefined();
    expect(
      typedArrayToArrowType(null as unknown as ArrayBufferView),
    ).toBeUndefined();
    expect(
      typedArrayToArrowType(undefined as unknown as ArrayBufferView),
    ).toBeUndefined();
  });

  it("ignores spoofed Symbol.toStringTag and length properties on real TypedArrays", () => {
    const arr = new Uint8Array([1, 2]);
    Object.defineProperty(arr, Symbol.toStringTag, { value: "Float32Array" });
    Object.defineProperty(arr, "length", { value: 99 });

    const result = typedArrayToArrowType(arr);
    expect(result?.elementType).toBeInstanceOf(Uint8);
    expect(result?.length).toBe(2);
  });

  it("infers FixedSizeList for cross-realm TypedArrays and Binary for Buffer in makeArrowTable", () => {
    const foreignVec = vm.runInNewContext(
      "new Float32Array([1.5, 2.5])",
    ) as ArrayBufferView;
    const buf = Buffer.from([1, 2, 3]);

    const table = makeArrowTable([{ vec: foreignVec, payload: buf }]);
    const vecField = table.schema.fields.find((f) => f.name === "vec");
    const payloadField = table.schema.fields.find((f) => f.name === "payload");

    expect(vecField?.type).toBeInstanceOf(FixedSizeList);
    expect((vecField?.type as FixedSizeList).listSize).toBe(2);
    expect((vecField?.type as FixedSizeList).children[0]?.type).toBeInstanceOf(
      Float32,
    );
    expect(payloadField?.type).toBeInstanceOf(Binary);
  });
});

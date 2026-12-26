// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as vm from "node:vm";
import {
  Binary,
  DataType,
  FixedSizeList,
  Float16,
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

type Float16View = ArrayBufferView &
  ArrayLike<number> & {
    readonly [Symbol.toStringTag]: "Float16Array";
    subarray(begin?: number, end?: number): Float16View;
  };
type Float16Ctor = new (values: number | ArrayLike<number>) => Float16View;

const globalFloat16 = (globalThis as Record<string, unknown>).Float16Array;
const float16ArrayCtor = globalFloat16 as Float16Ctor | undefined;
const f16it = typeof float16ArrayCtor === "function" ? it : it.skip;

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

  f16it(
    "maps in-realm, cross-realm, empty, and subarray Float16Array to Float16",
    () => {
      const ctor = float16ArrayCtor!;
      const inRealm = typedArrayToArrowType(new ctor([1.5, -2.5]));
      expect(inRealm?.elementType).toBeInstanceOf(Float16);
      expect(inRealm?.length).toBe(2);

      const foreign = vm.runInNewContext(
        "new Float16Array([1.5, -2.5, 3.25])",
      ) as ArrayBufferView;
      expect(foreign instanceof ctor).toBe(false);
      const foreignResult = typedArrayToArrowType(foreign);
      expect(foreignResult?.elementType).toBeInstanceOf(Float16);
      expect(foreignResult?.length).toBe(3);

      const emptyResult = typedArrayToArrowType(new ctor(0));
      expect(emptyResult?.elementType).toBeInstanceOf(Float16);
      expect(emptyResult?.length).toBe(0);

      const sub = new ctor([9, 1.5, -2.5, 8]).subarray(1, 3);
      expect(sub.byteOffset).toBe(2);
      const subResult = typedArrayToArrowType(sub);
      expect(subResult?.elementType).toBeInstanceOf(Float16);
      expect(subResult?.length).toBe(2);

      expect(
        typedArrayToArrowType({
          [Symbol.toStringTag]: "Float16Array",
          length: 2,
        } as unknown as ArrayBufferView),
      ).toBeUndefined();
      const spoofed = new Uint8Array([1, 2]);
      Object.defineProperty(spoofed, Symbol.toStringTag, {
        value: "Float16Array",
      });
      expect(typedArrayToArrowType(spoofed)?.elementType).toBeInstanceOf(Uint8);
    },
  );

  f16it(
    "infers FixedSizeList<Float16> with exact values, subarrays, nulls, lists, and structs",
    () => {
      const ctor = float16ArrayCtor!;
      const special = new ctor([
        0,
        -0,
        1.5,
        -2.5,
        65504,
        -65504,
        2 ** -14,
        2 ** -24,
        Number.POSITIVE_INFINITY,
        Number.NEGATIVE_INFINITY,
        Number.NaN,
      ]);
      const backing = new ctor([99, 1.5, -2.5, 0.25, 2 ** -14, -99]);
      const sub1 = backing.subarray(1, 3);
      const sub2 = backing.subarray(3, 5);
      const foreign = vm.runInNewContext(
        "new Float16Array([3.5, -4.5])",
      ) as Float16View;

      const specialTable = makeArrowTable([{ special }]);
      const specialType = specialTable.getChild("special")?.type;
      expect(DataType.isFixedSizeList(specialType)).toBe(true);
      expect((specialType as FixedSizeList).listSize).toBe(special.length);
      expect((specialType as FixedSizeList).children[0].type).toBeInstanceOf(
        Float16,
      );
      const gotSpecial = Array.from(
        specialTable.getChild("special")!.get(0) as Iterable<number>,
      );
      for (let i = 0; i < special.length; i++) {
        expect(Object.is(gotSpecial[i], special[i])).toBe(true);
      }

      const table = makeArrowTable([
        { id: 1, vector: null, mv: null, meta: null },
        { id: 2, vector: sub1, mv: [sub1, sub2], meta: { vec: sub1 } },
        { id: 3, vector: foreign, mv: [sub2, null], meta: { vec: null } },
        { id: 4, vector: null, mv: [], meta: { vec: sub2 } },
      ]);

      const vecType = table.getChild("vector")?.type;
      expect(DataType.isFixedSizeList(vecType)).toBe(true);
      expect((vecType as FixedSizeList).listSize).toBe(2);
      expect((vecType as FixedSizeList).children[0].type).toBeInstanceOf(
        Float16,
      );

      const mvType = table.getChild("mv")?.type;
      expect(DataType.isList(mvType)).toBe(true);
      const mvInner = mvType?.children[0].type;
      expect(DataType.isFixedSizeList(mvInner)).toBe(true);
      expect((mvInner as FixedSizeList).children[0].type).toBeInstanceOf(
        Float16,
      );

      const metaType = table.getChild("meta")?.type;
      expect(DataType.isStruct(metaType)).toBe(true);
      const metaVecType = metaType?.children[0].type;
      expect(DataType.isFixedSizeList(metaVecType)).toBe(true);
      expect((metaVecType as FixedSizeList).children[0].type).toBeInstanceOf(
        Float16,
      );

      const vecCol = table.getChild("vector")!;
      expect(vecCol.get(0)).toBeNull();
      expect(Array.from(vecCol.get(1) as Iterable<number>)).toEqual([
        1.5, -2.5,
      ]);
      expect(Array.from(vecCol.get(2) as Iterable<number>)).toEqual([
        3.5, -4.5,
      ]);
      expect(vecCol.get(3)).toBeNull();

      const mvCol = table.getChild("mv")!;
      expect(mvCol.get(0)).toBeNull();
      expect(
        [...(mvCol.get(1) as Iterable<Iterable<number>>)].map((v) =>
          Array.from(v),
        ),
      ).toEqual([
        [1.5, -2.5],
        [0.25, 2 ** -14],
      ]);
      expect(
        [...(mvCol.get(2) as Iterable<Iterable<number> | null>)].map((v) =>
          v === null ? null : Array.from(v),
        ),
      ).toEqual([[0.25, 2 ** -14], null]);
      expect([...(mvCol.get(3) as Iterable<unknown>)]).toEqual([]);

      const metaCol = table.getChild("meta")!;
      expect(metaCol.get(0)).toBeNull();
      expect(Array.from(metaCol.get(1).vec as Iterable<number>)).toEqual([
        1.5, -2.5,
      ]);
      expect(metaCol.get(2).vec).toBeNull();
      expect(Array.from(metaCol.get(3).vec as Iterable<number>)).toEqual([
        0.25,
        2 ** -14,
      ]);

      expect(() =>
        makeArrowTable([
          { vec: new ctor([1, 2]) },
          { vec: new Float32Array([1, 2]) },
        ]),
      ).toThrow(/Failed to infer schema/);
    },
  );
});

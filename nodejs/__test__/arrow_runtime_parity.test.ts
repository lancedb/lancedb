// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as fs from "node:fs";
import * as path from "node:path";
import * as vm from "node:vm";

import type * as ArrowNs from "apache-arrow";

const FIXED_STRIDE = ["20", "21"] as const;
const LEGACY = ["15", "16", "17", "18", "19"] as const;

type ResizableArrayBufferCtor = new (
  byteLength: number,
  options?: { maxByteLength?: number },
) => ArrayBuffer;
type GrowableSabCtor = new (
  byteLength: number,
  options?: { maxByteLength?: number },
) => SharedArrayBuffer;

const resizableArrayBuffer = ArrayBuffer as unknown as ResizableArrayBufferCtor;
const growableSharedArrayBuffer =
  SharedArrayBuffer as unknown as GrowableSabCtor;
const transferBuffer = (buf: ArrayBufferLike): ArrayBuffer =>
  (buf as ArrayBuffer & { transfer(): ArrayBuffer }).transfer();

type LoadedSdk = {
  arrow: typeof ArrowNs;
  fallback: jest.Mock;
  sdk: typeof import("../lancedb/arrow");
  fslFallbackCalls: () => number;
};

function loadRuntime(major: string): LoadedSdk {
  let fallback!: jest.Mock;
  jest.resetModules();
  jest.doMock(
    "../lancedb/native",
    () => ({
      // biome-ignore lint/style/useNamingConvention: native module export name
      BlobFile: class {},
      // Native extension validation is covered in embedding.test.ts.
      validateArrowExtensionSchemas: jest.fn(),
    }),
    {
      virtual: true,
    },
  );
  jest.doMock("apache-arrow", () => {
    const actual = jest.requireActual(`apache-arrow-${major}`);
    fallback = jest.fn(actual.vectorFromArray);
    return { ...actual, vectorFromArray: fallback };
  });
  jest.doMock("apache-arrow/data", () =>
    jest.requireActual(`apache-arrow-${major}/data`),
  );
  const arrow = require("apache-arrow") as typeof ArrowNs;
  const sdk = require("../lancedb/arrow") as typeof import("../lancedb/arrow");
  sdk.isFixedStrideRuntime();
  fallback.mockClear();
  const fslFallbackCalls = () =>
    fallback.mock.calls.filter(([, type]) =>
      arrow.DataType.isFixedSizeList(type),
    ).length;
  return { arrow, fallback, sdk, fslFallbackCalls };
}

function makeVectorSchema(
  arrow: typeof ArrowNs,
  dim: number,
  precision: "f32" | "f64" | "f16",
  nullable = true,
  name = "vector",
): ArrowNs.Schema {
  const child =
    precision === "f64"
      ? new arrow.Float64()
      : precision === "f16"
        ? new arrow.Float16()
        : new arrow.Float32();
  return new arrow.Schema([
    new arrow.Field(
      name,
      new arrow.FixedSizeList(dim, new arrow.Field("item", child, true)),
      nullable,
    ),
  ]);
}

function cellsEqual(a: unknown, b: unknown): boolean {
  if (typeof a === "number" && typeof b === "number") {
    return (Number.isNaN(a) && Number.isNaN(b)) || Object.is(a, b);
  }
  return Object.is(a, b);
}

function vectorHasNaN(arrow: typeof ArrowNs, vec: ArrowNs.Vector): boolean {
  for (const data of vec.data) {
    const child = data.children?.[0];
    if (child?.values) {
      const childVec = arrow.makeVector(child);
      for (let i = 0; i < child.length; i++) {
        if (childVec.isValid(i) && Number.isNaN(child.values[i])) {
          return true;
        }
      }
    }
  }
  return false;
}

function compareTables(
  arrow: typeof ArrowNs,
  actual: ArrowNs.Table,
  expected: ArrowNs.Table,
  columns: string[] = ["vector"],
): void {
  expect(actual.numRows).toBe(expected.numRows);
  let anyNaN = false;
  for (const name of columns) {
    const actualCol = actual.getChild(name)!;
    const expectedCol = expected.getChild(name)!;
    expect(actualCol.length).toBe(expectedCol.length);
    expect(actualCol.nullCount).toBe(expectedCol.nullCount);

    for (let r = 0; r < expected.numRows; r++) {
      expect(actualCol.isValid(r)).toBe(expectedCol.isValid(r));
      const aRow = actualCol.get(r);
      const eRow = expectedCol.get(r);
      if (eRow === null || eRow === undefined) {
        expect(aRow).toBe(eRow);
      } else if (typeof eRow === "object" && "length" in eRow) {
        expect(aRow.length).toBe(eRow.length);
        for (let j = 0; j < eRow.length; j++) {
          const av = typeof aRow.get === "function" ? aRow.get(j) : aRow[j];
          const ev = typeof eRow.get === "function" ? eRow.get(j) : eRow[j];
          expect(cellsEqual(av, ev)).toBe(true);
        }
      } else {
        expect(cellsEqual(aRow, eRow)).toBe(true);
      }
    }

    if (arrow.DataType.isFixedSizeList(expectedCol.type)) {
      const aData = actualCol.data[0];
      const eData = expectedCol.data[0];
      expect(aData.nullCount).toBe(eData.nullCount);
      const aChild = aData.children[0];
      const eChild = eData.children[0];
      expect(aChild.length).toBe(eChild.length);
      expect(aChild.nullCount).toBe(eChild.nullCount);
      const aChildVec = arrow.makeVector(aChild);
      const eChildVec = arrow.makeVector(eChild);
      for (let i = 0; i < eChild.length; i++) {
        expect(aChildVec.isValid(i)).toBe(eChildVec.isValid(i));
      }
      if (vectorHasNaN(arrow, expectedCol)) {
        anyNaN = true;
      }
    }
  }

  if (!anyNaN) {
    const pick = (tbl: ArrowNs.Table) =>
      new arrow.Table(
        Object.fromEntries(columns.map((c) => [c, tbl.getChild(c)!])),
      );
    const actualIpc = arrow.tableToIPC(pick(actual), "file");
    const expectedIpc = arrow.tableToIPC(pick(expected), "file");
    expect(Buffer.from(actualIpc).equals(Buffer.from(expectedIpc))).toBe(true);
  }
}

function captureError(run: () => unknown): Error {
  try {
    run();
  } catch (err) {
    return err as Error;
  }
  throw new Error("Expected call to throw");
}

function makePackedWideRows(
  dim: number,
  includeNullPlain: boolean,
): Record<string, unknown>[] {
  // Allocate one packed ArrayBuffer with nonzero, aligned byte offsets for each view.
  const buf = new ArrayBuffer(4096);
  const f32 = new Float32Array(buf, 16, dim);
  const f64 = new Float64Array(buf, 512, dim);
  const i16 = new Int16Array(buf, 1280, dim);
  const u8 = new Uint8Array(buf, 1536, dim);
  const i32 = new Int32Array(buf, 2048, dim);
  const plainA: number[] = [];
  const plainB: (number | null)[] = [];
  for (let j = 0; j < dim; j++) {
    f32[j] = j * 0.25 - 4;
    f64[j] = j * 0.5 + 0.125;
    i16[j] = j * 3 - 50;
    u8[j] = (j * 7) & 0xff;
    i32[j] = j * 11 - 100;
    plainA.push(j * 0.125 - 1);
    plainB.push(includeNullPlain && j === dim - 2 ? null : j + 0.5);
  }
  return [
    { vector: f32 },
    { vector: plainA },
    { vector: f64 },
    { vector: i16 },
    { vector: plainB },
    { vector: u8 },
    { vector: i32 },
  ];
}

function makeMutatingArrayType(
  base: typeof Float32Array | typeof Float64Array,
  targetRow: number[],
) {
  return class MutatingArray extends base {
    // biome-ignore lint/suspicious/noExplicitAny: TypedArray constructor overload forwarding
    constructor(...args: any[]) {
      super(...(args as [number]));
      if (args.length === 1 && typeof args[0] === "number" && args[0] > 0) {
        targetRow[1] = 9;
      }
    }
  };
}

describe.each(LEGACY)("routing on Arrow %s", (major) => {
  let rt: LoadedSdk;

  beforeAll(() => {
    rt = loadRuntime(major);
  });

  beforeEach(() => {
    rt.fallback.mockClear();
  });

  const runRef = <T>(fn: () => T): T => {
    rt.sdk.setVectorFastPathEnabled(false);
    try {
      return fn();
    } finally {
      rt.sdk.setVectorFastPathEnabled(true);
      rt.fallback.mockClear();
    }
  };

  it("loads the requested runtime and disables the fast path", () => {
    const actual = jest.requireActual(`apache-arrow-${major}`);
    expect(rt.sdk.makeArrowTable([{ vector: [1, 2] }])).toBeInstanceOf(
      actual.Table,
    );
    const pkg = path.join(
      path.dirname(require.resolve(`apache-arrow-${major}`)),
      "package.json",
    );
    expect(JSON.parse(fs.readFileSync(pkg, "utf8")).version.split(".")[0]).toBe(
      major,
    );
    expect(rt.sdk.isFixedStrideRuntime()).toBe(false);
  });

  it.each([
    [
      "plain arrays",
      () => [{ vector: [1.5, -2.5] }, { vector: [0, 3.25] }],
      "f32" as const,
    ],
    [
      "Float32Array rows",
      () => [
        { vector: new Float32Array([1.5, -2.5]) },
        { vector: new Float32Array([0, 3.25]) },
      ],
      "f32" as const,
    ],
    [
      "Float16 child",
      () => [{ vector: [0.5, -1.25] }, { vector: [2, 4] }],
      "f16" as const,
    ],
  ])(
    "routes %s to Arrow builder with equal output",
    (_label, makeRows, prec) => {
      const expected = runRef(() =>
        rt.sdk.makeArrowTableInternal(
          makeRows(),
          { schema: makeVectorSchema(rt.arrow, 2, prec) },
          undefined,
          { schemaTrusted: true },
        ),
      );
      const actual = rt.sdk.makeArrowTableInternal(
        makeRows(),
        { schema: makeVectorSchema(rt.arrow, 2, prec) },
        undefined,
        { schemaTrusted: true },
      );
      expect(rt.fslFallbackCalls()).toBe(1);
      compareTables(rt.arrow, actual, expected);
    },
  );
});

describe.each(FIXED_STRIDE)("SDK running on Arrow %s", (major) => {
  let rt: LoadedSdk;

  beforeAll(() => {
    rt = loadRuntime(major);
  });

  beforeEach(() => {
    rt.fallback.mockClear();
  });

  const trustedTable = (
    records: Record<string, unknown>[],
    schema: ArrowNs.Schema,
  ) =>
    rt.sdk.makeArrowTableInternal(records, { schema }, undefined, {
      schemaTrusted: true,
    });

  const reference = <T>(run: () => T): T => {
    rt.sdk.setVectorFastPathEnabled(false);
    try {
      return run();
    } finally {
      rt.sdk.setVectorFastPathEnabled(true);
      rt.fallback.mockClear();
    }
  };

  it("loads the requested runtime and detects fixed-stride builder (case 17)", () => {
    const actual = jest.requireActual(`apache-arrow-${major}`);
    expect(rt.sdk.makeArrowTable([{ vector: [1, 2] }])).toBeInstanceOf(
      actual.Table,
    );
    const pkg = path.join(
      path.dirname(require.resolve(`apache-arrow-${major}`)),
      "package.json",
    );
    expect(JSON.parse(fs.readFileSync(pkg, "utf8")).version.split(".")[0]).toBe(
      major,
    );
    expect(rt.sdk.isFixedStrideRuntime()).toBe(true);
  });

  // Case 1: precisions and trust sources
  describe("case 1: precisions and trust sources", () => {
    it.each([
      ["f32" as const, 0],
      ["f64" as const, 0],
      ["f16" as const, 1],
    ])("child precision %s routes with %i fallback calls", (prec, calls) => {
      const rows = () => [{ vector: [0.5, -1.25] }, { vector: [2, 4] }];
      const expected = reference(() =>
        trustedTable(rows(), makeVectorSchema(rt.arrow, 2, prec)),
      );
      const actual = trustedTable(rows(), makeVectorSchema(rt.arrow, 2, prec));
      expect(rt.fslFallbackCalls()).toBe(calls);
      compareTables(rt.arrow, actual, expected);
    });

    it.each([
      [
        "default vector column (no options)",
        0,
        "vector",
        () => rt.sdk.makeArrowTable([{ vector: [1, 2] }, { vector: [3, 4] }]),
      ],
      [
        "name-heuristic embedding column (no options)",
        0,
        "embedding",
        () =>
          rt.sdk.makeArrowTable([{ embedding: [1, 2] }, { embedding: [3, 4] }]),
      ],
      [
        "inferred Float32Array column (no options)",
        0,
        "coords",
        () =>
          rt.sdk.makeArrowTable([
            { coords: new Float32Array([1, 2]) },
            { coords: new Float32Array([3, 4]) },
          ]),
      ],
      [
        "caller schema",
        1,
        "vector",
        () =>
          rt.sdk.makeArrowTable([{ vector: [1, 2] }, { vector: [3, 4] }], {
            schema: makeVectorSchema(rt.arrow, 2, "f32"),
          }),
      ],
      [
        "caller vectorColumns option",
        1,
        "vector",
        () =>
          rt.sdk.makeArrowTable([{ vector: [1, 2] }, { vector: [3, 4] }], {
            vectorColumns: { vector: new rt.sdk.VectorColumnOptions() },
          }),
      ],
      [
        "caller-built MakeArrowTableOptions instance",
        1,
        "vector",
        () =>
          rt.sdk.makeArrowTable(
            [{ vector: [1, 2] }, { vector: [3, 4] }],
            new rt.sdk.MakeArrowTableOptions(),
          ),
      ],
    ])("%s routes with %i fallback calls", (_label, calls, col, run) => {
      const expected = reference(run);
      const actual = run();
      expect(rt.fslFallbackCalls()).toBe(calls);
      compareTables(rt.arrow, actual, expected, [col]);
    });
  });

  // Case 2: packed wide subarrays (R17-3)
  it.each([
    [33, "f32" as const, false],
    [33, "f64" as const, false],
    [64, "f32" as const, false],
    [64, "f64" as const, false],
    [64, "f32" as const, true],
    [64, "f64" as const, true],
  ])(
    "case 2: packed wide subarrays dim=%i prec=%s nullElem=%s",
    (dim, prec, includeNull) => {
      const expected = reference(() =>
        trustedTable(
          makePackedWideRows(dim, includeNull),
          makeVectorSchema(rt.arrow, dim, prec),
        ),
      );
      const actual = trustedTable(
        makePackedWideRows(dim, includeNull),
        makeVectorSchema(rt.arrow, dim, prec),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      compareTables(rt.arrow, actual, expected);
    },
  );

  // Case 3: null rows -> B
  it.each([
    ["leading", () => [{ vector: null }, { vector: [1, 2] }]],
    [
      "middle",
      () => [{ vector: [1, 2] }, { vector: null }, { vector: [3, 4] }],
    ],
    ["trailing", () => [{ vector: [1, 2] }, { vector: null }]],
    ["all null", () => [{ vector: null }, { vector: null }]],
  ])("case 3: %s null row falls back to Arrow", (_label, makeRows) => {
    for (const prec of ["f32", "f64"] as const) {
      rt.fallback.mockClear();
      const expected = reference(() =>
        trustedTable(makeRows(), makeVectorSchema(rt.arrow, 2, prec)),
      );
      const actual = trustedTable(
        makeRows(),
        makeVectorSchema(rt.arrow, 2, prec),
      );
      expect(rt.fslFallbackCalls()).toBe(1);
      compareTables(rt.arrow, actual, expected);
    }
  });

  // Case 4: wrong widths (overlong and short, plain and typed) -> error
  it.each(["f32" as const, "f64" as const])(
    "case 4: wrong widths (%s) are rejected with and without the fast path",
    (prec) => {
      const ownLength = new Float32Array([1]);
      Object.defineProperty(ownLength, "length", { value: 2 });
      const detached = new Float32Array([3, 4]);
      transferBuffer(detached.buffer);
      for (const [vector, length] of [
        [[1, 2, 3, 4], 4],
        [[5], 1],
        [new Float32Array([6, 7, 8]), 3],
        [new Float32Array([9]), 1],
        [ownLength, 1],
        [detached, 0],
      ] as const) {
        const convert = () =>
          trustedTable(
            [{ vector: [1, 2] }, { vector }],
            makeVectorSchema(rt.arrow, 2, prec),
          );
        const message = `Expected a vector of length 2 for column 'vector' but found length ${length} at row 1`;
        expect(() => reference(convert)).toThrow(message);
        expect(convert).toThrow(message);
      }
    },
  );

  // Case 5: element values (coercibles, valueOf, counting getters, null elements, BigInt)
  describe.each(["f32" as const, "f64" as const])(
    "case 5: element values (%s)",
    (prec) => {
      it("converts coercibles, undefined, and element holes inline", () => {
        const makeRows = () => {
          const holeRow = new Array(4);
          holeRow[0] = "1.5";
          holeRow[1] = true;
          holeRow[2] = undefined;
          return [{ vector: holeRow }, { vector: [false, "2.5", -0, 4] }];
        };
        const expected = reference(() =>
          trustedTable(makeRows(), makeVectorSchema(rt.arrow, 4, prec)),
        );
        const actual = trustedTable(
          makeRows(),
          makeVectorSchema(rt.arrow, 4, prec),
        );
        expect(rt.fslFallbackCalls()).toBe(0);
        compareTables(rt.arrow, actual, expected);
      });

      it("evaluates valueOf in Arrow read-then-convert order", () => {
        const makeRows = () => {
          const row: unknown[] = [null, 2];
          row[0] = {
            valueOf() {
              row[1] = 7;
              return 1;
            },
          };
          return [{ vector: row }];
        };
        const expected = reference(() =>
          trustedTable(makeRows(), makeVectorSchema(rt.arrow, 2, prec)),
        );
        const actual = trustedTable(
          makeRows(),
          makeVectorSchema(rt.arrow, 2, prec),
        );
        expect(rt.fslFallbackCalls()).toBe(0);
        compareTables(rt.arrow, actual, expected);
        expect(Array.from(actual.getChild("vector")!.get(0)!)).toEqual([1, 7]);
      });

      it("preserves counting getter read count before late string and late null", () => {
        for (const tail of ["0.5", null]) {
          rt.fallback.mockClear();
          const makeCase = () => {
            let reads = 0;
            const row1: unknown[] = [0, 10];
            Object.defineProperty(row1, 0, {
              enumerable: true,
              get() {
                return ++reads;
              },
            });
            return {
              rows: [
                { vector: [1, 2] },
                { vector: row1 },
                { vector: [3, tail] },
              ],
              getReads: () => reads,
            };
          };
          const refCase = makeCase();
          const expected = reference(() =>
            trustedTable(refCase.rows, makeVectorSchema(rt.arrow, 2, prec)),
          );
          const actCase = makeCase();
          const actual = trustedTable(
            actCase.rows,
            makeVectorSchema(rt.arrow, 2, prec),
          );
          expect(rt.fslFallbackCalls()).toBe(0);
          expect(actCase.getReads()).toBe(2);
          expect(actCase.getReads()).toBe(refCase.getReads());
          expect(actual.getChild("vector")!.get(1)!.get(0)).toBe(2);
          compareTables(rt.arrow, actual, expected);
        }
      });

      it.each([
        ["first", () => [{ vector: [null, 2] }, { vector: [3, 4] }]],
        [
          "middle",
          () => [{ vector: [1, 2] }, { vector: [3, null] }, { vector: [5, 6] }],
        ],
        ["last", () => [{ vector: [1, 2] }, { vector: [3, null] }]],
        ["all-null row", () => [{ vector: [1, 2] }, { vector: [null, null] }]],
        [
          "scattered",
          () =>
            Array.from({ length: 20 }, (_, i) => ({
              vector: [i % 3 === 0 ? null : i, i % 5 === 0 ? null : i + 0.5],
            })),
        ],
        [
          "every element null",
          () => [{ vector: [null, null] }, { vector: [null, null] }],
        ],
      ])("handles %s null elements inline with matching bitmap", (_lbl, mk) => {
        const expected = reference(() =>
          trustedTable(mk(), makeVectorSchema(rt.arrow, 2, prec)),
        );
        const actual = trustedTable(mk(), makeVectorSchema(rt.arrow, 2, prec));
        expect(rt.fslFallbackCalls()).toBe(0);
        compareTables(rt.arrow, actual, expected);
      });

      it("handles null followed by mutating valueOf in the same row", () => {
        const makeRows = () => {
          const row: unknown[] = [null, null, 2];
          row[1] = {
            valueOf() {
              row[2] = 9;
              return 3;
            },
          };
          return [{ vector: row }];
        };
        const expected = reference(() =>
          trustedTable(makeRows(), makeVectorSchema(rt.arrow, 3, prec)),
        );
        const actual = trustedTable(
          makeRows(),
          makeVectorSchema(rt.arrow, 3, prec),
        );
        expect(rt.fslFallbackCalls()).toBe(0);
        compareTables(rt.arrow, actual, expected);
        const out = actual.getChild("vector")!.get(0)!;
        expect([out.get(0), out.get(1), out.get(2)]).toEqual([null, 3, 9]);
      });

      it("throws the reference TypeError for a BigInt element without fallback", () => {
        const refErr = reference(() =>
          captureError(() =>
            trustedTable(
              [{ vector: [1n, 2] }],
              makeVectorSchema(rt.arrow, 2, prec),
            ),
          ),
        );
        const actErr = captureError(() =>
          trustedTable(
            [{ vector: [1n, 2] }],
            makeVectorSchema(rt.arrow, 2, prec),
          ),
        );
        expect(rt.fslFallbackCalls()).toBe(0);
        expect(actErr).toBeInstanceOf(TypeError);
        expect(actErr.constructor).toBe(refErr.constructor);
        expect(actErr.message).toBe(refErr.message);
      });
    },
  );

  // Case 6: non-plain typed rows and 64-wide SharedArrayBuffer rows
  it("case 6: non-plain typed rows and 64-wide shared buffers take fast path", () => {
    class ThrowLenFloat32 extends Float32Array {
      override get length(): number {
        throw new Error("length must not be read");
      }
    }
    class SubSab extends SharedArrayBuffer {}

    const makeRows = () => {
      const ownLenShort = new Float32Array([7, 8]);
      Object.defineProperty(ownLenShort, "length", { value: 1 });
      const resizable = new resizableArrayBuffer(16, { maxByteLength: 32 });
      const resizableView = new Float32Array(resizable, 0, 2);
      resizableView.set([5, 6]);
      const growable = new growableSharedArrayBuffer(16, {
        maxByteLength: 32,
      });
      const growableView = new Float32Array(growable, 0, 2);
      growableView.set([9, 10]);
      const subSab = new Float32Array(new SubSab(8));
      subSab.set([11, 12]);
      const foreignSab = new Float32Array(
        vm.runInNewContext("new SharedArrayBuffer(8)") as SharedArrayBuffer,
      );
      foreignSab.set([13, 14]);
      const dv = new DataView(new ArrayBuffer(8));
      return [
        { vector: ownLenShort },
        { vector: new ThrowLenFloat32([15, 16]) },
        { vector: resizableView },
        { vector: growableView },
        { vector: subSab },
        { vector: foreignSab },
        { vector: dv },
      ];
    };

    for (const prec of ["f32", "f64"] as const) {
      rt.fallback.mockClear();
      const expected = reference(() =>
        trustedTable(makeRows(), makeVectorSchema(rt.arrow, 2, prec)),
      );
      const actual = trustedTable(
        makeRows(),
        makeVectorSchema(rt.arrow, 2, prec),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      compareTables(rt.arrow, actual, expected);
    }

    // 64-wide SharedArrayBuffer + length-tracking growable view (R16-3)
    const makeWideShared = () => {
      const fixedSab = new Float32Array(new SharedArrayBuffer(64 * 4));
      const growSab = new growableSharedArrayBuffer(64 * 4, {
        maxByteLength: 64 * 8,
      });
      const lengthTracking = new Float32Array(growSab);
      for (let i = 0; i < 64; i++) {
        fixedSab[i] = i + 0.25;
        lengthTracking[i] = i * 2 - 1;
      }
      return [{ vector: fixedSab }, { vector: lengthTracking }];
    };
    for (const prec of ["f32", "f64"] as const) {
      rt.fallback.mockClear();
      const expected = reference(() =>
        trustedTable(makeWideShared(), makeVectorSchema(rt.arrow, 64, prec)),
      );
      const actual = trustedTable(
        makeWideShared(),
        makeVectorSchema(rt.arrow, 64, prec),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      compareTables(rt.arrow, actual, expected);
    }
  });

  // Case 7: read counts
  it("case 7: element getter is read twice and outer column index getter once", () => {
    const makeElemCase = () => {
      let elemReads = 0;
      const row = [0, 2];
      Object.defineProperty(row, 0, {
        enumerable: true,
        get() {
          elemReads++;
          return 1.5;
        },
      });
      return {
        rows: [{ vector: [3, 4] }, { vector: row }],
        getReads: () => elemReads,
      };
    };
    const refElem = makeElemCase();
    const expected = reference(() =>
      trustedTable(refElem.rows, makeVectorSchema(rt.arrow, 2, "f32")),
    );
    const actElem = makeElemCase();
    const actual = trustedTable(
      actElem.rows,
      makeVectorSchema(rt.arrow, 2, "f32"),
    );
    expect(rt.fslFallbackCalls()).toBe(0);
    expect(actElem.getReads()).toBe(2);
    expect(actElem.getReads()).toBe(refElem.getReads());
    compareTables(rt.arrow, actual, expected);

    // Outer index getter on the mapped vector column is read once by the spread.
    const makeOuterCase = () => {
      let outerReads = 0;
      const attachGetter = (arr: unknown[]) => {
        const v0 = arr[0];
        Object.defineProperty(arr, 0, {
          enumerable: true,
          configurable: true,
          get() {
            outerReads++;
            return v0;
          },
        });
      };
      class SpyRows extends Array<Record<string, unknown>> {
        override map<U>(
          fn: (
            v: Record<string, unknown>,
            i: number,
            a: Record<string, unknown>[],
          ) => U,
        ): U[] {
          const out = Array.prototype.map.call(this, fn) as U[];
          attachGetter(out);
          return out;
        }
      }
      const rows = new SpyRows({ vector: [1, 2] }, { vector: [3, 4] });
      return { rows, getReads: () => outerReads };
    };
    const refOuter = makeOuterCase();
    const expOuter = reference(() =>
      trustedTable(refOuter.rows, makeVectorSchema(rt.arrow, 2, "f32", false)),
    );
    const actOuter = makeOuterCase();
    const gotOuter = trustedTable(
      actOuter.rows,
      makeVectorSchema(rt.arrow, 2, "f32", false),
    );
    expect(rt.fslFallbackCalls()).toBe(0);
    expect(actOuter.getReads()).toBe(1);
    expect(actOuter.getReads()).toBe(refOuter.getReads());
    compareTables(rt.arrow, gotOuter, expOuter);
  });

  // Case 8: nested struct vector stays on Arrow
  it("case 8: nested struct vector field stays on Arrow", () => {
    const makeNestedSchema = () =>
      new rt.arrow.Schema([
        new rt.arrow.Field(
          "meta",
          new rt.arrow.Struct([
            new rt.arrow.Field(
              "vector",
              new rt.arrow.FixedSizeList(
                2,
                new rt.arrow.Field("item", new rt.arrow.Float32(), true),
              ),
              true,
            ),
          ]),
          true,
        ),
      ]);
    const rows = () => [
      { meta: { vector: [1, 2] } },
      { meta: { vector: [3, 4] } },
    ];
    const expected = reference(() => trustedTable(rows(), makeNestedSchema()));
    const actual = trustedTable(rows(), makeNestedSchema());
    expect(rt.fslFallbackCalls()).toBe(1);
    const actualIpc = rt.arrow.tableToIPC(actual, "file");
    const expectedIpc = rt.arrow.tableToIPC(expected, "file");
    expect(Buffer.from(actualIpc).equals(Buffer.from(expectedIpc))).toBe(true);
  });

  // Case 9: proxies, subclasses, and non-object rows
  describe("case 9: proxies, subclasses, and non-object rows", () => {
    it("live proxy row takes fast path with identical get-trap log", () => {
      const makeCase = () => {
        const log: (string | symbol)[] = [];
        const proxy = new Proxy([1.5, 2.5], {
          get(target, prop, receiver) {
            log.push(prop);
            return Reflect.get(target, prop, receiver);
          },
        });
        return { rows: [{ vector: proxy }], log };
      };
      const ref = makeCase();
      const expected = reference(() =>
        trustedTable(ref.rows, makeVectorSchema(rt.arrow, 2, "f32")),
      );
      const act = makeCase();
      const actual = trustedTable(
        act.rows,
        makeVectorSchema(rt.arrow, 2, "f32"),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      expect(act.log).toEqual(ref.log);
      compareTables(rt.arrow, actual, expected);
    });

    it("revoked proxy row and BigInt64Array row match reference errors without fallback", () => {
      // Keep row 1 live through inferSchema and pass 1, then revoke it during pass 2
      // so the revoked proxy reaches buildFloatFixedSizeList / fillFloat32.
      const makeRevoked = () => {
        const { proxy, revoke } = Proxy.revocable([3, 4], {});
        const row0: unknown[] = [
          {
            valueOf() {
              revoke();
              return 1;
            },
          },
          2,
        ];
        return [{ vector: row0 }, { vector: proxy }];
      };
      const refRevoked = reference(() =>
        captureError(() =>
          trustedTable(makeRevoked(), makeVectorSchema(rt.arrow, 2, "f32")),
        ),
      );
      const actRevoked = captureError(() =>
        trustedTable(makeRevoked(), makeVectorSchema(rt.arrow, 2, "f32")),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      expect(actRevoked.constructor).toBe(refRevoked.constructor);
      expect(actRevoked.message).toBe(refRevoked.message);
      expect(actRevoked.message).toMatch(/Cannot perform 'get'/);

      rt.fallback.mockClear();
      const makeBigIntRow = () => [{ vector: new BigInt64Array([1n, 2n]) }];
      const refBig = reference(() =>
        captureError(() =>
          trustedTable(makeBigIntRow(), makeVectorSchema(rt.arrow, 2, "f32")),
        ),
      );
      const actBig = captureError(() =>
        trustedTable(makeBigIntRow(), makeVectorSchema(rt.arrow, 2, "f32")),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      expect(actBig).toBeInstanceOf(TypeError);
      expect(actBig.constructor).toBe(refBig.constructor);
      expect(actBig.message).toBe(refBig.message);
    });

    it("Array subclass row takes fast path; string and undefined rows fall back", () => {
      class SubArray extends Array<number> {}
      const subRows = () => [
        { vector: new SubArray(1, 2) },
        { vector: new SubArray(3, 4) },
      ];
      const expSub = reference(() =>
        trustedTable(subRows(), makeVectorSchema(rt.arrow, 2, "f32")),
      );
      const actSub = trustedTable(
        subRows(),
        makeVectorSchema(rt.arrow, 2, "f32"),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      compareTables(rt.arrow, actSub, expSub);

      rt.fallback.mockClear();
      const strRows = () => [{ vector: "ab" }];
      const expStr = reference(() =>
        trustedTable(strRows(), makeVectorSchema(rt.arrow, 2, "f32")),
      );
      const actStr = trustedTable(
        strRows(),
        makeVectorSchema(rt.arrow, 2, "f32"),
      );
      expect(rt.fslFallbackCalls()).toBe(1);
      compareTables(rt.arrow, actStr, expStr);

      rt.fallback.mockClear();
      const undefRows = () => [{ vector: [1, 2] }, { vector: undefined }];
      const refUndefErr = reference(() =>
        captureError(() =>
          trustedTable(
            undefRows(),
            makeVectorSchema(rt.arrow, 2, "f32", false),
          ),
        ),
      );
      const actUndefErr = captureError(() =>
        trustedTable(undefRows(), makeVectorSchema(rt.arrow, 2, "f32", false)),
      );
      expect(rt.fslFallbackCalls()).toBe(1);
      expect(actUndefErr.constructor).toBe(refUndefErr.constructor);
      expect(actUndefErr.message).toBe(refUndefErr.message);
    });
  });

  // Case 10: FixedSizeList(0) -> B
  it("case 10: FixedSizeList(0) stays on Arrow", () => {
    const rows = () => [{ vector: [] }, { vector: [] }];
    const expected = reference(() =>
      trustedTable(rows(), makeVectorSchema(rt.arrow, 0, "f32")),
    );
    const actual = trustedTable(rows(), makeVectorSchema(rt.arrow, 0, "f32"));
    expect(rt.fslFallbackCalls()).toBe(1);
    compareTables(rt.arrow, actual, expected);
  });

  // Case 13: mid-fill row changes at fixed stride (R14-0)
  describe("case 13: mid-fill row mutations at fixed stride", () => {
    it("shortening a later row via row-0 element getter matches reference", () => {
      const makeCase = () => {
        let calls = 0;
        const row2 = [5, 6, 7];
        const row0 = [1, 2, 3];
        Object.defineProperty(row0, 0, {
          enumerable: true,
          get() {
            calls++;
            // Inference reads row 0 twice; the third read is the fill.
            if (calls === 3) row2.length = 2;
            return 1;
          },
        });
        return {
          rows: [{ vector: row0 }, { vector: [4, 4, 4] }, { vector: row2 }],
          getCalls: () => calls,
        };
      };
      const ref = makeCase();
      const expected = reference(() =>
        trustedTable(ref.rows, makeVectorSchema(rt.arrow, 3, "f32")),
      );
      const act = makeCase();
      const actual = trustedTable(
        act.rows,
        makeVectorSchema(rt.arrow, 3, "f32"),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      expect(act.getCalls()).toBe(ref.getCalls());
      compareTables(rt.arrow, actual, expected);
      expect(Number.isNaN(actual.getChild("vector")!.get(2)!.get(2))).toBe(
        true,
      );
    });

    it("growing the last row via row-0 valueOf ignores extra values", () => {
      const makeCase = () => {
        const last = [3, 4];
        const row0: unknown[] = [
          {
            valueOf() {
              last.push(99);
              return 1;
            },
          },
          2,
        ];
        return [{ vector: row0 }, { vector: last }];
      };
      const expected = reference(() =>
        trustedTable(makeCase(), makeVectorSchema(rt.arrow, 2, "f32")),
      );
      const actual = trustedTable(
        makeCase(),
        makeVectorSchema(rt.arrow, 2, "f32"),
      );
      expect(rt.fslFallbackCalls()).toBe(0);
      compareTables(rt.arrow, actual, expected);
    });

    it.each([2, 64])(
      "detaching a later Float32Array row mid-fill (dim=%i) yields NaN slots",
      (dim) => {
        const makeCase = () => {
          const later = new Float32Array(dim);
          later.fill(5);
          const row0: unknown[] = new Array(dim).fill(1);
          row0[0] = {
            valueOf() {
              transferBuffer(later.buffer);
              return 1;
            },
          };
          return [{ vector: row0 }, { vector: later }];
        };
        const expected = reference(() =>
          trustedTable(makeCase(), makeVectorSchema(rt.arrow, dim, "f32")),
        );
        const actual = trustedTable(
          makeCase(),
          makeVectorSchema(rt.arrow, dim, "f32"),
        );
        expect(rt.fslFallbackCalls()).toBe(0);
        compareTables(rt.arrow, actual, expected);
        expect(Number.isNaN(actual.getChild("vector")!.get(1)!.get(0))).toBe(
          true,
        );
      },
    );
  });

  // Case 14: row pairing (R11-0, R12-0)
  describe("case 14: row pairing on custom array subclasses", () => {
    const makePairSchema = (nullable: boolean) =>
      new rt.arrow.Schema([
        new rt.arrow.Field("id", new rt.arrow.Int32(), false),
        new rt.arrow.Field(
          "vector",
          new rt.arrow.FixedSizeList(
            2,
            new rt.arrow.Field("item", new rt.arrow.Float32(), true),
          ),
          nullable,
        ),
      ]);

    it("keeps (id, vector) pairs for reverse-iterator Array subclass", () => {
      class Rev extends Array<Record<string, unknown>> {
        override *[Symbol.iterator](): IterableIterator<
          Record<string, unknown>
        > {
          for (let i = this.length - 1; i >= 0; i--) {
            yield this[i];
          }
        }
      }
      const makeRows = () =>
        new Rev({ id: 1, vector: [1, 1] }, { id: 2, vector: [2, 2] });
      const expected = reference(() =>
        trustedTable(makeRows(), makePairSchema(true)),
      );
      const actual = trustedTable(makeRows(), makePairSchema(true));
      expect(rt.fslFallbackCalls()).toBe(0);
      compareTables(rt.arrow, actual, expected, ["id", "vector"]);
      expect(actual.getChild("id")!.get(0)).toBe(2);
      expect(Array.from(actual.getChild("vector")!.get(0)!)).toEqual([2, 2]);
      expect(actual.getChild("id")!.get(1)).toBe(1);
      expect(Array.from(actual.getChild("vector")!.get(1)!)).toEqual([1, 1]);
    });

    it("keeps snapshotted row when species retains the mapped column", () => {
      const makeRows = () => {
        let kept: unknown[] | undefined;
        class Retained extends Array<Record<string, unknown>> {
          static get [Symbol.species](): ArrayConstructor {
            return function SpeciesArray(len: number) {
              const arr = new Array(len);
              kept = arr;
              return arr;
            } as unknown as ArrayConstructor;
          }
        }
        const row0: unknown[] = [
          {
            valueOf() {
              if (kept) kept[1] = [9, 9];
              return 1;
            },
          },
          1,
        ];
        return new Retained({ id: 1, vector: row0 }, { id: 2, vector: [2, 2] });
      };
      const expected = reference(() =>
        trustedTable(makeRows(), makePairSchema(false)),
      );
      const actual = trustedTable(makeRows(), makePairSchema(false));
      expect(rt.fslFallbackCalls()).toBe(0);
      compareTables(rt.arrow, actual, expected, ["id", "vector"]);
      expect(actual.getChild("id")!.get(1)).toBe(2);
      expect(Array.from(actual.getChild("vector")!.get(1)!)).toEqual([2, 2]);
    });
  });

  // Case 15: untrusted layouts (R14-1, R16-1)
  describe("case 15: untrusted layouts stay on Arrow", () => {
    it.each([
      ["f32" as const, Float32Array],
      ["f64" as const, Float64Array],
    ])("honors own ArrayType subclass on caller %s schema", (prec, base) => {
      const makeCase = () => {
        const row = [1, 2];
        const schema = makeVectorSchema(rt.arrow, 2, prec);
        const childType = (schema.fields[0].type as ArrowNs.FixedSizeList)
          .children[0].type;
        Object.defineProperty(childType, "ArrayType", {
          value: makeMutatingArrayType(base, row),
          configurable: true,
        });
        return { rows: [{ vector: row }], schema };
      };
      const refCase = makeCase();
      const expected = reference(() =>
        rt.sdk.makeArrowTable(refCase.rows, { schema: refCase.schema }),
      );
      const actCase = makeCase();
      const actual = rt.sdk.makeArrowTable(actCase.rows, {
        schema: actCase.schema,
      });
      expect(rt.fslFallbackCalls()).toBe(1);
      compareTables(rt.arrow, actual, expected);
      expect(Array.from(actual.getChild("vector")!.get(0)!)).toEqual([1, 9]);
    });

    it("honors listSize accessor on caller schema", () => {
      const makeCase = () => {
        const row0 = [1, 2];
        let reads = 0;
        const schema = makeVectorSchema(rt.arrow, 2, "f32");
        const fsl = schema.fields[0].type as ArrowNs.FixedSizeList;
        Object.defineProperty(fsl, "listSize", {
          configurable: true,
          get() {
            reads++;
            if (reads === 2) row0[0] = 7;
            if (reads === 3) row0[0] = 9;
            return 2;
          },
        });
        return { rows: [{ vector: row0 }], schema };
      };
      const refCase = makeCase();
      const expected = reference(() =>
        rt.sdk.makeArrowTable(refCase.rows, { schema: refCase.schema }),
      );
      const actCase = makeCase();
      const actual = rt.sdk.makeArrowTable(actCase.rows, {
        schema: actCase.schema,
      });
      expect(rt.fslFallbackCalls()).toBe(1);
      compareTables(rt.arrow, actual, expected);
      expect(Array.from(actual.getChild("vector")!.get(0)!)).toEqual([7, 2]);
    });

    it("does not trust a schema returned by an earlier makeArrowTable call", () => {
      rt.sdk.makeArrowTable([{ vector: [1, 2] }]);
      expect(rt.fslFallbackCalls()).toBe(0);
      rt.fallback.mockClear();

      const runReuse = () => {
        const row = [1, 2];
        const freshFirst = rt.sdk.makeArrowTable([{ vector: [1, 2] }]);
        const childType = (
          freshFirst.schema.fields[0].type as ArrowNs.FixedSizeList
        ).children[0].type;
        Object.defineProperty(childType, "ArrayType", {
          value: makeMutatingArrayType(Float32Array, row),
          configurable: true,
        });
        rt.fallback.mockClear();
        return rt.sdk.makeArrowTable([{ vector: row }], {
          schema: freshFirst.schema,
        });
      };

      const expected = reference(runReuse);
      const actual = runReuse();
      expect(rt.fslFallbackCalls()).toBe(1);
      compareTables(rt.arrow, actual, expected);
      expect(Array.from(actual.getChild("vector")!.get(0)!)).toEqual([1, 9]);
    });

    it("does not trust a schema after an embedding provider handoff", async () => {
      const makeProviderCase = async (fastEnabled: boolean) => {
        rt.sdk.setVectorFastPathEnabled(fastEnabled);
        try {
          const schema = new rt.arrow.Schema([
            new rt.arrow.Field(
              "src",
              new rt.arrow.FixedSizeList(
                2,
                new rt.arrow.Field("item", new rt.arrow.Float32(), true),
              ),
              true,
            ),
            new rt.arrow.Field(
              "dest",
              new rt.arrow.FixedSizeList(
                2,
                new rt.arrow.Field("item", new rt.arrow.Float32(), true),
              ),
              true,
            ),
          ]);
          const secondRow = [1, 2];
          const embeddings = {
            sourceColumn: "src",
            vectorColumn: "dest",
            function: {
              ndims: () => 2,
              embeddingDataType: () => new rt.arrow.Float32(),
              toJSON: () => ({}),
              computeSourceEmbeddings: async (values: unknown[]) => {
                const firstVec = values[0] as { type: ArrowNs.DataType };
                Object.defineProperty(firstVec.type, "ArrayType", {
                  value: makeMutatingArrayType(Float32Array, secondRow),
                  configurable: true,
                });
                return values.map(() => [0.5, 0.5]);
              },
            },
          };
          await rt.sdk.convertToTable(
            [{ src: [1, 2] }],
            embeddings as unknown as Parameters<
              typeof rt.sdk.convertToTable
            >[1],
            { schema },
            { schemaTrusted: true },
          );
          rt.fallback.mockClear();
          return rt.sdk.makeArrowTable([{ src: secondRow }], { schema });
        } finally {
          rt.sdk.setVectorFastPathEnabled(true);
        }
      };

      const expected = await makeProviderCase(false);
      rt.fallback.mockClear();
      const actual = await makeProviderCase(true);
      expect(rt.fslFallbackCalls()).toBe(1);
      compareTables(rt.arrow, actual, expected, ["src"]);
      expect(Array.from(actual.getChild("src")!.get(0)!)).toEqual([1, 9]);
    });
  });

  // Case 16: bitmap arithmetic (R13-3)
  it("case 16: validityByteLayout and fitsBitmapIndexRange avoid int32 overflow", () => {
    for (const total of [2 ** 31 - 1, 2 ** 31 - 8, 2 ** 31, 2 ** 31 + 7]) {
      const layout = rt.sdk.validityByteLayout(total);
      expect(layout.fullBytes).toBe(Math.floor(total / 8));
      expect(layout.tailBits).toBe(total % 8);
      expect(layout.fullBytes).toBeGreaterThanOrEqual(0);
      expect(layout.tailBits).toBeGreaterThanOrEqual(0);
      expect(layout.byteLength).toBeGreaterThanOrEqual(Math.ceil(total / 8));
      expect(layout.byteLength % 64).toBe(0);
    }
    expect(rt.sdk.fitsBitmapIndexRange(1, 2 ** 31 - 1)).toBe(true);
    expect(rt.sdk.fitsBitmapIndexRange(1, 2 ** 31)).toBe(false);
    expect(rt.sdk.fitsBitmapIndexRange(2 ** 20, 2047)).toBe(true);
    expect(rt.sdk.fitsBitmapIndexRange(2 ** 20, 2048)).toBe(false);
  });
});

describe.each([...LEGACY, ...FIXED_STRIDE])(
  "Float16 values on Arrow %s",
  (major) => {
    it("rounds to the nearest value, ties to even", () => {
      const { arrow, sdk } = loadRuntime(major);
      // All positive Float16 values, then 2 ** 16, which stands for infinity.
      const exact = Array.from({ length: 0x7c01 }, (_, bits) => {
        const exponent = bits >> 10;
        const fraction = bits & 0x3ff;
        return exponent === 0
          ? fraction * 2 ** -24
          : (1024 + fraction) * 2 ** (exponent - 25);
      });
      const inputs: number[] = [];
      const expected: number[] = [];
      for (let bits = 0; bits < 0x7c00; bits++) {
        const half = (exact[bits] + exact[bits + 1]) / 2;
        inputs.push(
          exact[bits],
          half * (1 - Number.EPSILON),
          half,
          half * (1 + Number.EPSILON),
        );
        expected.push(bits, bits, bits + (bits & 1), bits + 1);
      }
      inputs.push(1e300, Infinity, Number.MIN_VALUE);
      expected.push(0x7c00, 0x7c00, 0);

      const item = new arrow.Field("item", new arrow.Float16(), true);
      const schema = new arrow.Schema([
        new arrow.Field("x", new arrow.List(item), true),
      ]);
      const store = (x: number[]) =>
        Array.from(
          sdk.makeArrowTable([{ x }], { schema }).getChild("x")!.data[0]
            .children[0].values as Uint16Array,
        ).slice(0, x.length);
      const firstDifference = (actual: number[], wanted: number[]) =>
        actual.findIndex((bits, i) => bits !== wanted[i]);
      expect(firstDifference(store(inputs), expected)).toBe(-1);
      expect(
        firstDifference(
          store(inputs.map((x) => -x)),
          expected.map((bits) => bits | 0x8000),
        ),
      ).toBe(-1);
      expect(store([Number.NaN])).toEqual([0x7e00]);
    });
  },
);

describe.each([...LEGACY, ...FIXED_STRIDE])(
  "null vectors inside other containers on Arrow %s",
  (major) => {
    // Longer than the padding of Arrow buffers, which would hide missing values.
    const listSize = 32;
    const vector = (value: number) => new Array(listSize).fill(value);

    // Rust rejects a fixed-size list with fewer child values than this.
    const expectAllChildValues = (
      data: ArrowNs.Data,
      arrow: typeof ArrowNs,
    ) => {
      if (arrow.DataType.isFixedSizeList(data.type)) {
        const childLength = data.length * data.type.listSize;
        const [child] = data.children;
        expect(child.length).toBe(childLength);
        if (child.values !== undefined) {
          expect(child.values.length).toBeGreaterThanOrEqual(childLength);
        }
      }
      for (const child of data.children) {
        expectAllChildValues(child, arrow);
      }
    };

    const toPlain = (value: unknown) =>
      JSON.parse(
        JSON.stringify(value, (_key, v) =>
          v instanceof Map ? Object.fromEntries(v) : v,
        ),
      );

    it.each<
      [
        string,
        (
          arrow: typeof ArrowNs,
          vectorType: ArrowNs.DataType,
        ) => ArrowNs.DataType,
        unknown[],
      ]
    >([
      [
        "a list",
        (arrow, vectorType) =>
          new arrow.List(new arrow.Field("item", vectorType, true)),
        [[vector(1), null], [null], null],
      ],
      [
        "a list of structs",
        (arrow, vectorType) =>
          new arrow.List(
            new arrow.Field(
              "item",
              new arrow.Struct([
                new arrow.Field("text", new arrow.Utf8(), false),
                new arrow.Field("vector", vectorType, true),
              ]),
              true,
            ),
          ),
        [
          [
            { text: "a", vector: vector(1) },
            { text: "b", vector: null },
          ],
          [null],
          [],
        ],
      ],
      [
        "a map",
        (arrow, vectorType) =>
          new arrow.Map_(
            new arrow.Field(
              "entries",
              new arrow.Struct<{ key: ArrowNs.Utf8; value: ArrowNs.DataType }>([
                new arrow.Field("key", new arrow.Utf8(), false),
                new arrow.Field("value", vectorType, true),
              ]),
              false,
            ),
          ),
        [
          new Map([
            ["a", vector(1)],
            ["b", null],
          ]),
        ],
      ],
      [
        "a fixed-size list",
        (arrow, vectorType) =>
          new arrow.FixedSizeList(2, new arrow.Field("item", vectorType, true)),
        [[vector(1), vector(2)], null, [vector(3), null]],
      ],
    ])("keeps the child values in %s", (_name, makeType, values) => {
      const { arrow, sdk } = loadRuntime(major);
      for (const item of [new arrow.Float32(), new arrow.Int32()]) {
        const vectorType = new arrow.FixedSizeList(
          listSize,
          new arrow.Field<ArrowNs.DataType>("item", item, true),
        );
        const schema = new arrow.Schema([
          new arrow.Field("x", makeType(arrow, vectorType), true),
        ]);
        const table = arrow.tableFromIPC(
          arrow.tableToIPC(
            sdk.makeArrowTable(
              values.map((x) => ({ x })),
              { schema },
            ),
          ),
        );

        const column = table.getChild("x")!;
        expectAllChildValues(column.data[0], arrow);
        expect(toPlain(column)).toEqual(toPlain(values));
      }
    });

    it("keeps plain objects in string-keyed map columns", () => {
      const { arrow, sdk } = loadRuntime(major);
      const mapOf = (valueType: ArrowNs.DataType) =>
        new arrow.Map_(
          new arrow.Field(
            "entries",
            new arrow.Struct<{ key: ArrowNs.Utf8; value: ArrowNs.DataType }>([
              new arrow.Field("key", new arrow.Utf8(), false),
              new arrow.Field("value", valueType, true),
            ]),
            false,
          ),
        );
      const sec = new Date(1_700_000_000_000);
      const schema = new arrow.Schema([
        new arrow.Field(
          "vecs",
          mapOf(
            new arrow.FixedSizeList(
              listSize,
              new arrow.Field<ArrowNs.DataType>(
                "item",
                new arrow.Float32(),
                true,
              ),
            ),
          ),
          true,
        ),
        new arrow.Field(
          "times",
          mapOf(new arrow.Timestamp(arrow.TimeUnit.SECOND)),
          true,
        ),
      ]);
      const table = arrow.tableFromIPC(
        arrow.tableToIPC(
          sdk.makeArrowTable(
            [
              { vecs: { a: vector(1) }, times: { t: sec } },
              { vecs: { b: null }, times: {} },
              { vecs: {}, times: { u: null } },
              { vecs: null, times: null },
            ],
            { schema },
          ),
        ),
      );
      const vecs = table.getChild("vecs")!;
      expectAllChildValues(vecs.data[0], arrow);
      expect(toPlain(vecs)).toEqual([{ a: vector(1) }, { b: null }, {}, null]);
      const times = table.getChild("times")!;
      expect(toPlain(times)).toEqual([
        { t: sec.getTime() },
        {},
        { u: null },
        null,
      ]);
    });
  },
);

describe.each(["15", "16", "17", "18", "19", "20", "21"])(
  "fractional timestamp writes with Arrow %s",
  (major) => {
    it("keeps exact timestamps next to values Arrow coerces", () => {
      const { arrow, sdk } = loadRuntime(major);
      const schema = new arrow.Schema([
        new arrow.Field("millis", new arrow.TimestampMillisecond(), true),
        new arrow.Field("nanos", new arrow.TimestampNanosecond(), true),
      ]);
      const table = sdk.makeArrowTable(
        [
          { millis: new Date(-1), nanos: 1_700_000_001_234.5 },
          { millis: "0", nanos: "0" },
          { millis: null, nanos: null },
        ],
        { schema },
      );
      for (const [name, ticks] of [
        ["millis", -1n],
        ["nanos", 1_700_000_001_234_500_000n],
      ] as const) {
        const column = table.getChild(name)!;
        const { buffer, byteOffset } = column.data[0].values;
        const data = new DataView(buffer, byteOffset);
        expect([data.getBigInt64(0, true), data.getBigInt64(8, true)]).toEqual([
          ticks,
          0n,
        ]);
        expect(column.get(2)).toBeNull();
      }
      if (Number(major) >= 17) {
        expect(() =>
          sdk.makeArrowTable([{ millis: "bad", nanos: 0 }], { schema }),
        ).toThrow(SyntaxError);
        expect(() =>
          sdk.makeArrowTable([{ millis: 0, nanos: NaN }], { schema }),
        ).toThrow(RangeError);
      }
    });

    it("preserves signed fractional timestamps and Arrow validation", () => {
      const { arrow, sdk } = loadRuntime(major);
      const type = new arrow.TimestampMicrosecond();
      // 1112000001234.567 * 1000 is not an integer in float64; Arrow 17+ reads
      // 1118n via split division as 1.1179999999999999.
      const ticks = [
        -1_000_500n,
        1_700_000_001_234_567n,
        1_112_000_001_234_567n,
        1_118n,
      ];
      // Arrow 15 and 16 read pre-1970 microseconds with extra rounding error.
      if (Number(major) >= 17) ticks.push(-1_112_000_001_234_567n, -1_118n);
      const data = new BigInt64Array(ticks);
      const input = new arrow.Table({
        at: arrow.makeVector(
          arrow.makeData({
            type,
            length: data.length,
            data: data as unknown as ArrowNs.TimestampMicrosecond["TArray"],
          }),
        ),
      });
      const output = sdk.makeArrowTable(input.toArray(), {
        schema: input.schema,
      });
      const at = output.getChild("at")!;
      expect(at.type.toString()).toBe(type.toString());
      const values = at.data[0].values;
      expect([
        ...new BigInt64Array(values.buffer, values.byteOffset, at.length),
      ]).toEqual(ticks);

      for (const [type, value, truncated, floored] of [
        [new arrow.TimestampSecond(), -1500.5, -1n, -2n],
        [new arrow.TimestampMillisecond(), -1.5, -1n, -2n],
        [new arrow.TimestampMicrosecond(), -1.0005, -1000n, -1001n],
      ] as const) {
        const schema = new arrow.Schema([new arrow.Field("at", type, true)]);
        const write = () => sdk.makeArrowTable([{ at: value }], { schema });
        if (Number(major) >= 17) {
          expect(write).toThrow(RangeError);
        } else {
          const at = write().getChild("at")!;
          expect(at.type.toString()).toBe(type.toString());
          const values = at.data[0].values;
          const data = new DataView(values.buffer, values.byteOffset);
          expect(data.getBigInt64(0, true)).toBe(
            major === "15" ? truncated : floored,
          );
        }
      }
    });

    it("preserves fractional nanoseconds inside lists, structs, and maps", () => {
      const { arrow, sdk } = loadRuntime(major);
      const type = new arrow.TimestampNanosecond("UTC");
      const field = new arrow.Field("at", type, true);
      const map = new arrow.Map_(
        new arrow.Field(
          "entries",
          new arrow.Struct<{
            key: ArrowNs.Utf8;
            value: ArrowNs.TimestampNanosecond;
          }>([
            new arrow.Field("key", new arrow.Utf8(), false),
            new arrow.Field("value", type, true),
          ]),
          false,
        ),
        false,
      );
      const schema = new arrow.Schema([
        new arrow.Field("list", new arrow.List(field), true),
        new arrow.Field("struct", new arrow.Struct([field]), true),
        new arrow.Field("map", map, true),
      ]);
      const ms = 1_700_000_001_234.5;
      const table = sdk.makeArrowTable(
        [ms, -ms].map((at) => ({
          list: [at],
          struct: { at },
          map: new Map([["key", at]]),
        })),
        { schema },
      );
      const [list, struct, entries] = table.batches[0].data.children;
      for (const leaf of [
        list.children[0],
        struct.children[0],
        entries.children[0].children[1],
      ]) {
        expect(leaf.type.toString()).toBe(type.toString());
        const data = new DataView(leaf.values.buffer, leaf.values.byteOffset);
        expect(data.getBigInt64(0, true)).toBe(1_700_000_001_234_500_000n);
        expect(data.getBigInt64(8, true)).toBe(-1_700_000_001_234_500_000n);
      }
    });
  },
);

it.each(["15", "16", "17", "21"])(
  "treats decimal timestamp object keys like Arrow %s",
  (major) => {
    const { arrow, sdk } = loadRuntime(major);
    const map = new arrow.Map_(
      new arrow.Field(
        "entries",
        new arrow.Struct<{
          key: ArrowNs.TimestampMillisecond;
          value: ArrowNs.Utf8;
        }>([
          new arrow.Field("key", new arrow.TimestampMillisecond(), false),
          new arrow.Field("value", new arrow.Utf8(), true),
        ]),
        false,
      ),
    );
    const list = new arrow.List<ArrowNs.DataType>(
      new arrow.Field("item", map, true),
    );
    const schema = new arrow.Schema([new arrow.Field("m", list, true)]);
    const convert = (item: Record<string, string>) =>
      sdk
        .makeArrowTable([{ m: [item] }], { schema })
        .toArray()[0]
        .m.get(0);

    const decimals = { "1e3": "a", "1.0": "b" };
    if (Number(major) < 17) {
      expect([...convert(decimals)]).toEqual([
        [1000, "a"],
        [1, "b"],
      ]);
    } else {
      expect(() => convert(decimals)).toThrow(SyntaxError);
    }
    for (const name of ["foo", "1.5", "1e30"]) {
      expect(() => convert({ [name]: "a" })).toThrow(
        `Cannot use the object key "${name}"`,
      );
    }
  },
);

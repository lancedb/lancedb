// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  Binary,
  Bool,
  DataType,
  type FixedSizeList,
  Float16,
  Float32,
  Float64,
  Int64,
  TimestampMillisecond,
  Utf8,
  makeArrowTable,
} from "../lancedb/arrow";

describe("SchemaInferrer vector column inference", () => {
  it("only coerces 1D float arrays to FixedSizeList in vector-named columns", () => {
    const table = makeArrowTable([
      {
        ["embedding_models"]: ["a", "b"],
        ["vector_flags"]: [true, false],
        ["vector_ids"]: [1n, 2n],
        ["embedding_blobs"]: [Buffer.from([1, 2]), Buffer.from([3, 4])],
        ["embedding_dates"]: [
          new Date("2024-01-02T03:04:05.678Z"),
          new Date("2024-01-03T03:04:05.678Z"),
        ],
        vector: [
          [1, 2],
          [3, 4],
        ],
        ["embedding_multi"]: [
          new Float32Array([1.5, 2.5]),
          new Float32Array([3.5, 4.5]),
        ],
        ["vector_1d"]: [1, 2],
        ["embedding_1d"]: new Float32Array([3, 4]),
        ["embedding_f64"]: new Float64Array([5, 6]),
      },
      {
        ["embedding_models"]: ["c"],
        ["vector_flags"]: [true],
        ["vector_ids"]: [3n],
        ["embedding_blobs"]: [Buffer.from([5])],
        ["embedding_dates"]: [new Date("2024-01-04T03:04:05.678Z")],
        vector: [[5, 6]],
        ["embedding_multi"]: [new Float32Array([5.5, 6.5])],
        ["vector_1d"]: [7, 8],
        ["embedding_1d"]: new Float32Array([9, 10]),
        ["embedding_f64"]: new Float64Array([11, 12]),
      },
    ]);

    for (const [col, expectedItem] of [
      ["embedding_models", Utf8],
      ["vector_flags", Bool],
      ["vector_ids", Int64],
      ["embedding_blobs", Binary],
      ["embedding_dates", TimestampMillisecond],
    ] as const) {
      const colType = table.getChild(col)?.type;
      expect(DataType.isList(colType)).toBe(true);
      expect(DataType.isFixedSizeList(colType)).toBe(false);
      expect(colType?.children[0].type.toString()).toEqual(
        new expectedItem().toString(),
      );
    }

    expect(table.getChild("embedding_models")?.get(0)?.toJSON()).toEqual([
      "a",
      "b",
    ]);
    expect(table.getChild("vector_flags")?.get(0)?.toJSON()).toEqual([
      true,
      false,
    ]);
    expect(Array.from(table.getChild("vector_ids")!.get(0)!, Number)).toEqual([
      1, 2,
    ]);

    for (const multiCol of ["vector", "embedding_multi"]) {
      const multiType = table.getChild(multiCol)?.type;
      expect(DataType.isList(multiType)).toBe(true);
      expect(DataType.isFixedSizeList(multiType)).toBe(false);
      const innerType = multiType?.children[0].type;
      expect(DataType.isFixedSizeList(innerType)).toBe(true);
      expect((innerType as FixedSizeList).listSize).toBe(2);
      expect(innerType?.children[0].type.toString()).toEqual(
        new Float32().toString(),
      );
    }

    expect(
      [...table.getChild("vector")!.get(0)!].map((v) => Array.from(v)),
    ).toEqual([
      [1, 2],
      [3, 4],
    ]);
    expect(
      [...table.getChild("embedding_multi")!.get(1)!].map((v) => Array.from(v)),
    ).toEqual([[5.5, 6.5]]);

    for (const [vecCol, expectedElem] of [
      ["vector_1d", Float32],
      ["embedding_1d", Float32],
      ["embedding_f64", Float64],
    ] as const) {
      const vecType = table.getChild(vecCol)?.type;
      expect(DataType.isFixedSizeList(vecType)).toBe(true);
      expect((vecType as FixedSizeList).listSize).toBe(2);
      expect(vecType?.children[0].type.toString()).toEqual(
        new expectedElem().toString(),
      );
    }

    const dictTable = makeArrowTable([{ ["embedding_models"]: ["a", "b"] }], {
      dictionaryEncodeStrings: true,
    });
    const dictColType = dictTable.getChild("embedding_models")?.type;
    expect(DataType.isList(dictColType)).toBe(true);
    expect(DataType.isDictionary(dictColType?.children[0].type)).toBe(true);

    const strVecTable = makeArrowTable([{ vector: ["a", "b"] }]);
    expect(DataType.isList(strVecTable.getChild("vector")?.type)).toBe(true);
    expect(
      strVecTable.getChild("vector")?.type.children[0].type.toString(),
    ).toEqual(new Utf8().toString());

    const configuredTable = makeArrowTable(
      [
        {
          vec1: [1, 2],
          vec2: [
            [1, 2],
            [3, 4],
          ],
        },
      ],
      {
        vectorColumns: {
          vec1: { type: new Float16() },
          vec2: { type: new Float16() },
        },
      },
    );
    expect(
      DataType.isFixedSizeList(configuredTable.getChild("vec1")?.type),
    ).toBe(true);
    expect(
      configuredTable.getChild("vec1")?.type.children[0].type.toString(),
    ).toEqual(new Float16().toString());
    expect(DataType.isList(configuredTable.getChild("vec2")?.type)).toBe(true);
    expect(
      DataType.isFixedSizeList(
        configuredTable.getChild("vec2")?.type.children[0].type,
      ),
    ).toBe(true);
    expect(
      configuredTable
        .getChild("vec2")
        ?.type.children[0].type.children[0].type.toString(),
    ).toEqual(new Float16().toString());
  });

  it("preserves configured vector columns for all-null 1D arrays", () => {
    const defaultNullVecTable = makeArrowTable([{ vector: [null, null] }]);
    const defaultNullVecType = defaultNullVecTable.getChild("vector")?.type;
    expect(DataType.isFixedSizeList(defaultNullVecType)).toBe(true);
    expect((defaultNullVecType as FixedSizeList).listSize).toBe(2);
    expect(defaultNullVecType?.children[0].nullable).toBe(true);
    expect(defaultNullVecType?.children[0].type.toString()).toEqual(
      new Float32().toString(),
    );

    const customNullVecTable = makeArrowTable(
      [{ customVec: [null, null], customF16: [null, null, null] }],
      {
        vectorColumns: {
          customVec: { type: new Float32() },
          customF16: { type: new Float16() },
        },
      },
    );
    const customVecType = customNullVecTable.getChild("customVec")?.type;
    expect(DataType.isFixedSizeList(customVecType)).toBe(true);
    expect((customVecType as FixedSizeList).listSize).toBe(2);
    expect(customVecType?.children[0].nullable).toBe(true);
    expect(customVecType?.children[0].type.toString()).toEqual(
      new Float32().toString(),
    );

    const customF16Type = customNullVecTable.getChild("customF16")?.type;
    expect(DataType.isFixedSizeList(customF16Type)).toBe(true);
    expect((customF16Type as FixedSizeList).listSize).toBe(3);
    expect(customF16Type?.children[0].nullable).toBe(true);
    expect(customF16Type?.children[0].type.toString()).toEqual(
      new Float16().toString(),
    );

    const nestedMultiWithNull = makeArrowTable([
      {
        vector: [
          [null, null],
          [1, 2],
        ],
      },
    ]);
    const nestedMultiType = nestedMultiWithNull.getChild("vector")?.type;
    expect(DataType.isList(nestedMultiType)).toBe(true);
    expect(DataType.isFixedSizeList(nestedMultiType)).toBe(false);
    const innerFixed = nestedMultiType?.children[0].type;
    expect(DataType.isFixedSizeList(innerFixed)).toBe(true);
    expect((innerFixed as FixedSizeList).listSize).toBe(2);
    expect(innerFixed?.children[0].type.toString()).toEqual(
      new Float32().toString(),
    );

    const deferredNestedEmptyTable = makeArrowTable([
      { vector: [[], []] },
      { vector: [["a"], ["b"]] },
    ]);
    const deferredNestedType =
      deferredNestedEmptyTable.getChild("vector")?.type;
    expect(DataType.isList(deferredNestedType)).toBe(true);
    expect(DataType.isFixedSizeList(deferredNestedType)).toBe(false);
    expect(DataType.isList(deferredNestedType?.children[0].type)).toBe(true);
    expect(
      deferredNestedType?.children[0].type.children[0].type.toString(),
    ).toEqual(new Utf8().toString());
    expect(
      [...deferredNestedEmptyTable.getChild("vector")!.get(0)!].map((v) =>
        Array.from(v),
      ),
    ).toEqual([[], []]);
    expect(
      [...deferredNestedEmptyTable.getChild("vector")!.get(1)!].map((v) =>
        Array.from(v),
      ),
    ).toEqual([["a"], ["b"]]);
  });
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as apacheArrow from "apache-arrow";
import * as arrow from "../lancedb/arrow";
import {
  sanitizeField,
  sanitizeMap,
  sanitizeSchema,
  sanitizeTable,
  sanitizeType,
} from "../lancedb/sanitize";
import { arrow21 } from "./arrow_versions";

describe("sanitize", function () {
  describe("sanitizeType function", function () {
    it("should handle type objects", function () {
      const type = new arrow.Int32();
      const result = sanitizeType(type);

      expect(result.typeId).toBe(arrow.Type.Int);
      expect((result as arrow.Int).bitWidth).toBe(32);
      expect((result as arrow.Int).isSigned).toBe(true);

      const floatType = {
        typeId: 3, // Type.Float = 3
        precision: 2,
        toString: () => "Float",
        isFloat: true,
        isFixedWidth: true,
      };

      const floatResult = sanitizeType(floatType);
      expect(floatResult).toBeInstanceOf(arrow.DataType);
      expect(floatResult.typeId).toBe(arrow.Type.Float);

      const floatResult2 = sanitizeType({ ...floatType, typeId: () => 3 });
      expect(floatResult2).toBeInstanceOf(arrow.DataType);
      expect(floatResult2.typeId).toBe(arrow.Type.Float);
    });

    const allTypeNameTestCases = [
      ["null", new arrow.Null()],
      ["binary", new arrow.Binary()],
      ["utf8", new arrow.Utf8()],
      ["bool", new arrow.Bool()],
      ["int8", new arrow.Int8()],
      ["int16", new arrow.Int16()],
      ["int32", new arrow.Int32()],
      ["int64", new arrow.Int64()],
      ["uint8", new arrow.Uint8()],
      ["uint16", new arrow.Uint16()],
      ["uint32", new arrow.Uint32()],
      ["uint64", new arrow.Uint64()],
      ["float16", new arrow.Float16()],
      ["float32", new arrow.Float32()],
      ["float64", new arrow.Float64()],
      ["datemillisecond", new arrow.DateMillisecond()],
      ["dateday", new arrow.DateDay()],
      ["timenanosecond", new arrow.TimeNanosecond()],
      ["timemicrosecond", new arrow.TimeMicrosecond()],
      ["timemillisecond", new arrow.TimeMillisecond()],
      ["timesecond", new arrow.TimeSecond()],
      ["intervaldaytime", new arrow.IntervalDayTime()],
      ["intervalyearmonth", new arrow.IntervalYearMonth()],
      ["durationnanosecond", new arrow.DurationNanosecond()],
      ["durationmicrosecond", new arrow.DurationMicrosecond()],
      ["durationmillisecond", new arrow.DurationMillisecond()],
      ["durationsecond", new arrow.DurationSecond()],
      ["largebinary", new arrow.LargeBinary()],
      ["largeutf8", new arrow.LargeUtf8()],
    ] as const;

    it.each(allTypeNameTestCases)(
      'should map type name "%s" to %s',
      function (name, expected) {
        const result = sanitizeType(name);
        expect(result).toBeInstanceOf(expected.constructor);
      },
    );

    const caseVariationTestCases = [
      ["NULL", new arrow.Null()],
      ["Utf8", new arrow.Utf8()],
      ["FLOAT32", new arrow.Float32()],
      ["DaTedAy", new arrow.DateDay()],
    ] as const;

    it.each(caseVariationTestCases)(
      'should be case insensitive for type name "%s" mapped to %s',
      function (name, expected) {
        const result = sanitizeType(name);
        expect(result).toBeInstanceOf(expected.constructor);
      },
    );

    it("should throw error for unrecognized type name", function () {
      expect(() => sanitizeType("invalid_type")).toThrow(
        "Unrecognized type name in schema: invalid_type",
      );
    });

    it.each(["constructor", "__proto__"])(
      'should reject prototype property name "%s" as unrecognized type name',
      function (name) {
        expect(() => sanitizeType(name)).toThrow(
          `Unrecognized type name in schema: ${name}`,
        );
      },
    );

    // These types only exist in Arrow 20 (IntervalMonthDayNano) and 21 (the
    // rest), so the objects come from a second copy of the newest release.  The
    // library itself may be running on an older Arrow (see the CI matrix), in
    // which case sanitizing them has to fail with a clear message instead.
    const hostArrow = arrow as unknown as Record<string, unknown>;
    const hostSupportsNewerTypes = typeof hostArrow.Utf8View === "function";
    const whenSupported = hostSupportsNewerTypes ? describe : describe.skip;
    const whenUnsupported = hostSupportsNewerTypes ? describe.skip : describe;

    const newerTypeTestCases = [
      ["Utf8View", () => new arrow21.Utf8View()],
      ["BinaryView", () => new arrow21.BinaryView()],
      ["IntervalMonthDayNano", () => new arrow21.IntervalMonthDayNano()],
      [
        "LargeList",
        () =>
          new arrow21.LargeList(new arrow21.Field("item", new arrow21.Utf8())),
      ],
    ] as const;

    whenSupported("types added in Arrow 20 and 21", function () {
      it.each(newerTypeTestCases)(
        "should sanitize a %s type from another copy of Arrow",
        function (name, makeForeign) {
          const foreign = makeForeign();
          const result = sanitizeType(foreign);
          // Interval subclasses share `Type.Interval`, so the sanitized type
          // is the generic `Interval` carrying the same unit, as for the
          // other units.
          const expected = name === "IntervalMonthDayNano" ? "Interval" : name;
          expect(result).toBeInstanceOf(hostArrow[expected] as () => unknown);
          expect(result.typeId).toBe(foreign.typeId);
          expect(result.toString()).toBe(foreign.toString());
        },
      );

      it.each([
        ["binaryview", "BinaryView"],
        ["utf8view", "Utf8View"],
        ["intervalmonthdaynano", "Interval"],
      ])('should map type name "%s" to %s', function (name, expected) {
        expect(sanitizeType(name)).toBeInstanceOf(
          hostArrow[expected] as () => unknown,
        );
      });

      it("should sanitize the child field of a LargeList", function () {
        const foreign = new arrow21.LargeList(
          new arrow21.Field("item", new arrow21.Int32(), false),
        );
        const result = sanitizeType(foreign) as arrow.List;
        expect(result.children[0]).toBeInstanceOf(arrow.Field);
        expect(result.children[0].name).toBe("item");
        expect(result.children[0].nullable).toBe(false);
        const child = result.children[0].type;
        expect(arrow.DataType.isInt(child)).toBe(true);
        expect((child as arrow.Int).bitWidth).toBe(32);
        expect((child as arrow.Int).isSigned).toBe(true);
      });
    });

    whenUnsupported("types newer than the installed Arrow", function () {
      it.each(
        newerTypeTestCases.filter(([name]) => name !== "IntervalMonthDayNano"),
      )(
        "should explain that %s needs a newer apache-arrow",
        function (name, makeForeign) {
          expect(() => sanitizeType(makeForeign())).toThrow(
            `The Arrow type ${name} requires apache-arrow`,
          );
        },
      );

      it("should sanitize IntervalMonthDayNano to a generic Interval", () => {
        // The subclass shares `Type.Interval`, which every supported Arrow
        // release has; only the unit is new.
        const result = sanitizeType(new arrow21.IntervalMonthDayNano());
        expect(result).toBeInstanceOf(arrow.Interval);
        expect((result as arrow.Interval).unit).toBe(
          arrow21.IntervalUnit.MONTH_DAY_NANO,
        );
      });
    });

    it("should rebuild a schema from a second copy of the same Arrow version", function () {
      // Arrow 21 makes `instanceof Schema` succeed across copies of the library
      // but not `instanceof <DataType>`; the schema must still be rebuilt.
      const foreign = new arrow21.Schema([
        new arrow21.Field("x", new arrow21.Float32(), true),
      ]);
      // Only Arrow 21+ overrides `Symbol.hasInstance` this way.
      const crossCopyInstanceof = Object.getOwnPropertySymbols(
        arrow.Schema,
      ).includes(Symbol.hasInstance);
      expect(foreign instanceof arrow.Schema).toBe(crossCopyInstanceof);
      const result = sanitizeSchema(foreign);
      expect(result).not.toBe(foreign);
      const type = result.fields[0].type;
      expect(type).toBeInstanceOf(arrow.DataType);
      expect(arrow.DataType.isFloat(type)).toBe(true);
      expect((type as arrow.Float).precision).toBe(arrow.Precision.SINGLE);
      expect(() => arrow.makeBuilder({ type })).not.toThrow();
    });

    it("should rebuild an own Schema wrapping a foreign Field and an own Field wrapping a foreign DataType", function () {
      const foreignField = new arrow21.Field(
        "x",
        new arrow21.Float64(),
        true,
      ) as unknown as arrow.Field;
      const mixedSchema = new arrow.Schema([foreignField]);
      const sanitizedSchema = sanitizeSchema(mixedSchema);
      expect(sanitizedSchema).not.toBe(mixedSchema);
      expect(sanitizedSchema.fields[0].type).toBeInstanceOf(arrow.DataType);
      expect(() =>
        arrow.makeBuilder({ type: sanitizedSchema.fields[0].type }),
      ).not.toThrow();

      const mixedField = new arrow.Field(
        "y",
        new arrow21.Int32() as unknown as arrow.DataType,
        true,
      );
      const sanitizedField = sanitizeField(mixedField);
      expect(sanitizedField).not.toBe(mixedField);
      expect(sanitizedField.type).toBeInstanceOf(arrow.DataType);
      expect(() =>
        arrow.makeBuilder({ type: sanitizedField.type }),
      ).not.toThrow();
    });

    it("should rebuild an own Schema or Field wrapping a Dictionary with foreign inner DataTypes", function () {
      const foreignValueDictField = new arrow.Field(
        "dict_foreign_value",
        new arrow.Dictionary(
          new arrow21.Utf8() as unknown as arrow.DataType,
          new arrow.Int32(),
          1,
          true,
        ),
        true,
      );
      const sanitizedValueField = sanitizeField(foreignValueDictField);
      expect(sanitizedValueField).not.toBe(foreignValueDictField);
      const sanitizedValueDict = sanitizedValueField.type as arrow.Dictionary;
      expect(sanitizedValueDict).toBeInstanceOf(arrow.Dictionary);
      expect(sanitizedValueDict.dictionary).toBeInstanceOf(arrow.DataType);
      expect(sanitizedValueDict.indices).toBeInstanceOf(arrow.DataType);
      expect(sanitizedValueDict.id).toBe(1);
      expect(sanitizedValueDict.isOrdered).toBe(true);
      expect(() =>
        arrow.makeBuilder({ type: sanitizedValueDict }),
      ).not.toThrow();

      const foreignIndicesDictField = new arrow.Field(
        "dict_foreign_indices",
        new arrow.Dictionary(
          new arrow.Utf8(),
          new arrow21.Int32() as unknown as arrow.Int32,
          2,
          false,
        ),
        true,
      );
      const sanitizedIndicesField = sanitizeField(foreignIndicesDictField);
      expect(sanitizedIndicesField).not.toBe(foreignIndicesDictField);
      const sanitizedIndicesDict =
        sanitizedIndicesField.type as arrow.Dictionary;
      expect(sanitizedIndicesDict.dictionary).toBeInstanceOf(arrow.DataType);
      expect(sanitizedIndicesDict.indices).toBeInstanceOf(arrow.DataType);
      expect(() =>
        arrow.makeBuilder({ type: sanitizedIndicesDict }),
      ).not.toThrow();

      const foreignNestedStructDictSchema = new arrow.Schema([
        new arrow.Field(
          "dict_nested_struct",
          new arrow.Dictionary(
            new arrow.Struct([
              new arrow21.Field(
                "label",
                new arrow21.Utf8(),
                true,
              ) as unknown as arrow.Field,
            ]),
            new arrow.Int32(),
          ),
          true,
        ),
      ]);
      const sanitizedSchema = sanitizeSchema(foreignNestedStructDictSchema);
      expect(sanitizedSchema).not.toBe(foreignNestedStructDictSchema);
      const schemaDict = sanitizedSchema.fields[0].type as arrow.Dictionary;
      expect(schemaDict.dictionary).toBeInstanceOf(arrow.Struct);
      expect(
        (schemaDict.dictionary as arrow.Struct).children[0].type,
      ).toBeInstanceOf(arrow.DataType);

      const foreignDict = new arrow21.Dictionary(
        new arrow21.Utf8(),
        new arrow21.Int32(),
        7,
        true,
      );
      const sanitizedForeignDict = sanitizeType(
        foreignDict,
      ) as arrow.Dictionary;
      expect(sanitizedForeignDict).toBeInstanceOf(arrow.Dictionary);
      expect(sanitizedForeignDict.dictionary).toBeInstanceOf(arrow.DataType);
      expect(sanitizedForeignDict.indices).toBeInstanceOf(arrow.DataType);
      expect(sanitizedForeignDict.id).toBe(7);
      expect(sanitizedForeignDict.isOrdered).toBe(true);
      expect(() =>
        arrow.makeBuilder({ type: sanitizedForeignDict }),
      ).not.toThrow();

      const sharedValueType = new arrow.Utf8();
      const firstDictField = new arrow.Field(
        "dict_shared_first",
        new arrow.Dictionary(sharedValueType, new arrow.Int32(), 0, false),
        true,
      );
      const secondDictField = new arrow.Field(
        "dict_shared_second",
        new arrow.Dictionary(
          sharedValueType,
          new arrow21.Int32() as unknown as arrow.Int32,
          0,
          false,
        ),
        true,
      );
      const sharedDictSchema = new arrow.Schema([
        firstDictField,
        secondDictField,
      ]);
      const sanitizedSharedSchema = sanitizeSchema(sharedDictSchema);
      expect(sanitizedSharedSchema.fields[0]).toBe(firstDictField);
      const secondSanitizedDict = sanitizedSharedSchema.fields[1]
        .type as arrow.Dictionary;
      expect(secondSanitizedDict).toBeInstanceOf(arrow.Dictionary);
      expect(secondSanitizedDict.dictionary).toBe(sharedValueType);
      expect(secondSanitizedDict.indices).toBeInstanceOf(arrow.DataType);
      expect(arrow.DataType.isInt(secondSanitizedDict.indices)).toBe(true);
      expect((secondSanitizedDict.indices as arrow.Int).bitWidth).toBe(32);
      expect((secondSanitizedDict.indices as arrow.Int).isSigned).toBe(true);
      expect(() =>
        arrow.makeBuilder({ type: secondSanitizedDict }),
      ).not.toThrow();
    });
  });

  describe("sanitizeField function", function () {
    it("should handle field with string type name", function () {
      const field = sanitizeField({
        name: "string_field",
        type: "utf8",
        nullable: true,
        metadata: new Map([["key", "value"]]),
      });

      expect(field).toBeInstanceOf(arrow.Field);
      expect(field.name).toBe("string_field");
      expect(field.type).toBeInstanceOf(arrow.Utf8);
      expect(field.nullable).toBe(true);
      expect(field.metadata?.get("key")).toBe("value");
    });

    it("should handle field with type object", function () {
      const floatType = {
        typeId: 3, // Float
        precision: 32,
      };

      const field = sanitizeField({
        name: "float_field",
        type: floatType,
        nullable: false,
      });

      expect(field).toBeInstanceOf(arrow.Field);
      expect(field.name).toBe("float_field");
      expect(field.type).toBeInstanceOf(arrow.DataType);
      expect(field.type.typeId).toBe(arrow.Type.Float);
      expect((field.type as arrow.Float64).precision).toBe(32);
      expect(field.nullable).toBe(false);
    });

    it("should handle field with direct Type instance", function () {
      const field = sanitizeField({
        name: "bool_field",
        type: new arrow.Bool(),
        nullable: true,
      });

      expect(field).toBeInstanceOf(arrow.Field);
      expect(field.name).toBe("bool_field");
      expect(field.type).toBeInstanceOf(arrow.Bool);
      expect(field.nullable).toBe(true);
    });

    it("should throw error for invalid field object", function () {
      expect(() =>
        sanitizeField({
          type: "int32",
          nullable: true,
        }),
      ).toThrow(
        "The field passed in is missing a `type`/`name`/`nullable` property",
      );

      // Invalid type
      expect(() =>
        sanitizeField({
          name: "invalid",
          type: { invalid: true },
          nullable: true,
        }),
      ).toThrow("Expected a Type to have a typeId property");

      // Invalid nullable
      expect(() =>
        sanitizeField({
          name: "invalid_nullable",
          type: "int32",
          nullable: "not a boolean",
        }),
      ).toThrow("The field passed in had a non-boolean `nullable` property");
    });

    it("should report error for invalid type name", function () {
      expect(() =>
        sanitizeField({
          name: "invalid_field",
          type: "invalid_type",
          nullable: true,
        }),
      ).toThrow(
        "Unable to sanitize type for field: invalid_field due to error: Error: Unrecognized type name in schema: invalid_type",
      );
    });
  });

  describe("sanitizeMap function", function () {
    it.each([
      ["no children", []],
      ["two children", [{}, {}]],
    ])("should reject a Map type with %s", function (_, children) {
      expect(() => sanitizeMap({ children, keysSorted: false })).toThrow(
        "Expected a Map type to have exactly one child",
      );
    });
  });

  describe("sanitizeTable function", function () {
    it("sanitizes foreign Field instances nested inside an own Table schema", function () {
      const foreignField = new arrow21.Field(
        "x",
        new arrow21.Float64(),
        true,
      ) as unknown as arrow.Field;
      const ownSchemaWithForeignField = new arrow.Schema([foreignField]);
      const table = new arrow.Table(ownSchemaWithForeignField);

      const sanitized = sanitizeTable(table);
      expect(sanitized).not.toBe(table);
      expect(sanitized.schema.fields[0]).toBeInstanceOf(arrow.Field);
      expect(sanitized.schema.fields[0].type).toBeInstanceOf(arrow.DataType);
      expect(() =>
        arrow.makeBuilder({ type: sanitized.schema.fields[0].type }),
      ).not.toThrow();
    });

    it("sanitizes foreign Data and Dictionary instances nested inside an own Table", function () {
      // 1. Own Table + own Schema + own Struct Data wrapping foreign child Data.
      const ownSchema = new arrow.Schema([
        new arrow.Field("a", new arrow.Int32(), true),
      ]);
      const foreignVec = arrow21.vectorFromArray(
        [1, 2, 3],
        new arrow21.Int32(),
      );
      const foreignChildData = foreignVec
        .data[0] as unknown as apacheArrow.Data;
      const mixedStructData = apacheArrow.makeData({
        type: new arrow.Struct(ownSchema.fields),
        length: 3,
        nullCount: 0,
        children: [foreignChildData],
      });
      const mixedBatch = new arrow.RecordBatch(ownSchema, mixedStructData);
      const mixedTable = new arrow.Table(ownSchema, [mixedBatch]);

      const sanitized = sanitizeTable(mixedTable);
      expect(sanitized).not.toBe(mixedTable);
      const childData = sanitized.batches[0].data.children[0];
      expect(childData).not.toBe(foreignChildData);
      expect(Object.getPrototypeOf(childData)).toBe(apacheArrow.Data.prototype);
      expect(childData.type).not.toBe(foreignChildData.type);
      expect(childData.type).toBeInstanceOf(arrow.DataType);
      expect(arrow.DataType.isInt(childData.type)).toBe(true);
      expect(
        arrow.RecordBatchFileWriter.writeAll(sanitized).toUint8Array(true)
          .byteLength,
      ).toBeGreaterThan(0);

      // 2. Own Dictionary Data wrapping a foreign Dictionary Vector.
      const dictType = new arrow.Dictionary(
        new arrow.Utf8(),
        new arrow.Int32(),
        1,
        false,
      );
      const dictSchema = new arrow.Schema([
        new arrow.Field("tag", dictType, true),
      ]);
      const foreignDictVec = arrow21.vectorFromArray(
        ["alpha", "beta"],
        new arrow21.Utf8(),
      ) as unknown as arrow.Vector<arrow.Utf8>;
      const mixedDictData = apacheArrow.makeData({
        type: dictType,
        length: 2,
        nullCount: 0,
        data: new Int32Array([0, 1]),
        dictionary: foreignDictVec,
      });
      const dictStructData = apacheArrow.makeData({
        type: new arrow.Struct(dictSchema.fields),
        length: 2,
        nullCount: 0,
        children: [mixedDictData],
      });
      const mixedDictTable = new arrow.Table(dictSchema, [
        new arrow.RecordBatch(dictSchema, dictStructData),
      ]);

      const sanitizedDict = sanitizeTable(mixedDictTable);
      expect(sanitizedDict).not.toBe(mixedDictTable);
      const sanitizedDictCol = sanitizedDict.batches[0].data.children[0];
      expect(Object.getPrototypeOf(sanitizedDictCol.dictionary)).toBe(
        arrow.Vector.prototype,
      );
      expect(Object.getPrototypeOf(sanitizedDictCol.dictionary!.data[0])).toBe(
        apacheArrow.Data.prototype,
      );
      expect(
        arrow.RecordBatchFileWriter.writeAll(sanitizedDict).toUint8Array(true)
          .byteLength,
      ).toBeGreaterThan(0);

      // 3. Truly own table keeps the zero-copy fast path.
      const ownTable = arrow.makeArrowTable([{ a: 1 }, { a: 2 }]);
      expect(sanitizeTable(ownTable)).toBe(ownTable);

      // 4. Empty tables created via `tableFromArrays` (whose batch.data.children
      //    hold Vector instances in Arrow JS) work for both own and foreign tables.
      const ownEmpty = apacheArrow.tableFromArrays({
        id: new Int32Array([]),
      });
      expect(sanitizeTable(ownEmpty)).toBe(ownEmpty);

      const foreignEmpty = arrow21.tableFromArrays({
        id: new Int32Array([]),
      });
      const sanitizedEmpty = sanitizeTable(foreignEmpty);
      expect(sanitizedEmpty).not.toBe(foreignEmpty);
      expect(sanitizedEmpty.numRows).toBe(0);
      expect(
        arrow.RecordBatchFileWriter.writeAll(sanitizedEmpty).toUint8Array(true)
          .byteLength,
      ).toBeGreaterThan(0);

      // 5. Populated multi-chunk Vector children inside a RecordBatch must be
      //    rejected explicitly instead of silently synthesizing empty/null data.
      const foreignMultiChunk = arrow21
        .vectorFromArray([true, false], new arrow21.Bool())
        .concat(arrow21.vectorFromArray([false, true], new arrow21.Bool()));
      const foreignMultiChunkTable = new arrow21.Table(
        new arrow21.RecordBatch({
          flag: foreignMultiChunk as unknown as arrow21.Data<arrow21.Bool>,
        }),
      );
      expect(() => sanitizeTable(foreignMultiChunkTable)).toThrow(
        /multi-chunk Vector child/,
      );

      const ownMultiChunk = apacheArrow
        .vectorFromArray([true, false], new apacheArrow.Bool())
        .concat(
          apacheArrow.vectorFromArray([false, true], new apacheArrow.Bool()),
        );
      const ownMultiChunkTable = new apacheArrow.Table(
        new apacheArrow.RecordBatch({
          flag: ownMultiChunk as unknown as apacheArrow.Data<apacheArrow.Bool>,
        }),
      );
      expect(() => sanitizeTable(ownMultiChunkTable)).toThrow(
        /multi-chunk Vector child/,
      );
    });
  });
});
